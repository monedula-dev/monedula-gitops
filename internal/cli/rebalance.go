package cli

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"github.com/monedula-dev/monedula-gitops/internal/api/v1alpha1"
	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	"github.com/monedula-dev/monedula-gitops/internal/leaderdist"
	"github.com/monedula-dev/monedula-gitops/internal/operations"
	"github.com/monedula-dev/monedula-gitops/internal/pipeline"
)

func newRebalanceLeadersCmd() *cobra.Command {
	var f sharedFlags
	var dryRun bool
	var only []string
	cmd := &cobra.Command{
		Use:   "rebalance-leaders",
		Short: "Spread the preferred leaders of the declared topics across the racks of the cluster",
		Long: `Spread the preferred leaders of the declared topics across the racks the
cluster lists under defaults.replicaPlacement.leaderDistribution.racks.

For each declared topic whose preferred leaders are skewed, the replicas within
a partition are reordered and a preferred leader election is run. The brokers
that hold a partition never change, so no data moves. A topic with a
reassignment in flight is deferred; run the command again when it has finished.

apply does this for the topics it creates or grows, and the operator does it
continuously. This command is for topics that already exist.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if f.output != "human" {
				return &ExitError{Code: 2, Msg: "rebalance-leaders prints human output only (-o " + f.output + " is not supported)"}
			}
			opts, err := f.options(true)
			if err != nil {
				return err
			}
			plan, err := pipeline.Build(opts)
			if err != nil {
				return &ExitError{Code: 2, Msg: err.Error()}
			}
			racks, targets, err := rebalanceTargets(plan, only)
			if err != nil {
				return err
			}
			client, cleanup, err := liveClientBuilder(plan, f.clusterConfigFiles)
			if cleanup != nil {
				defer cleanup()
			}
			if err != nil {
				return err
			}
			if !rebalanceLeaders(cmd.Context(), cmd.OutOrStdout(), client, racks, targets, dryRun) {
				// Empty Msg: every failure is already on its topic's line.
				return &ExitError{Code: 2}
			}
			return nil
		},
	}
	f.register(cmd)
	// The shared flag offers yaml and json; this command prints human output only.
	cmd.Flags().Lookup("output").Usage = "output format: human is the only one supported"
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "show what would be corrected without changing anything")
	cmd.Flags().StringArrayVar(&only, "topic", nil, "limit the run to this declared Kafka topic (repeatable; default: every declared topic)")
	return cmd
}

// rebalanceTarget is one declared topic of the run. skip, when set, is why the
// topic is left alone without looking at the cluster.
type rebalanceTarget struct {
	name string
	skip string
}

// rebalanceTargets returns the racks of the selected cluster and the declared
// topics the run covers, sorted by Kafka topic name. It reads nothing from the
// cluster, so a mistake in the flags is reported before any connection.
func rebalanceTargets(plan *pipeline.Plan, only []string) ([]string, []rebalanceTarget, error) {
	if plan.SelectedCluster == "" {
		return nil, nil, &ExitError{Code: 2, Msg: errNoClusterSelected}
	}
	cl := plan.Clusters[plan.SelectedCluster]
	if cl == nil {
		return nil, nil, &ExitError{Code: 2, Msg: fmt.Sprintf("cluster %q is not loaded", plan.SelectedCluster)}
	}
	racks := cl.Spec.Defaults.LeaderDistributionRacks()
	if len(racks) == 0 {
		return nil, nil, &ExitError{Code: 2, Msg: fmt.Sprintf(
			"cluster %q lists no racks under defaults.replicaPlacement.leaderDistribution.racks, so there is nothing to spread the leaders across",
			plan.SelectedCluster)}
	}
	var targets []rebalanceTarget
	declared := map[string]bool{}
	for _, t := range plan.Topics {
		name := t.ResolvedTopicName()
		declared[name] = true
		if len(only) > 0 && !slices.Contains(only, name) {
			continue
		}
		tg := rebalanceTarget{name: name}
		switch {
		case !t.LeaderDistributionEnabled():
			tg.skip = "leaderDistribution.enabled is false"
		case !topicEnforced(t):
			tg.skip = "reconciliation mode is " + string(t.Spec.Reconciliation.Mode)
		}
		targets = append(targets, tg)
	}
	var unknown []string
	for _, name := range only {
		if !declared[name] {
			unknown = append(unknown, fmt.Sprintf("%q", name))
		}
	}
	if len(unknown) > 0 {
		return nil, nil, &ExitError{Code: 2, Msg: fmt.Sprintf(
			"--topic %s: not a topic declared for cluster %q", strings.Join(unknown, ", "), plan.SelectedCluster)}
	}
	slices.SortFunc(targets, func(a, b rebalanceTarget) int { return strings.Compare(a.name, b.name) })
	return racks, targets, nil
}

// topicEnforced reports whether the topic's reconciliation mode lets the tool
// change the cluster. An absent or empty mode is Enforce.
func topicEnforced(t *v1alpha1.KafkaTopic) bool {
	return t.Spec.Reconciliation == nil || t.Spec.Reconciliation.Mode == "" ||
		t.Spec.Reconciliation.Mode == operations.ModeEnforce
}

// rebalanceLeaders handles each target in turn and prints one line per topic
// and a summary to w. It reports whether the run succeeded: false when a
// topic failed, an election failed, or the run was cut short.
func rebalanceLeaders(ctx context.Context, w io.Writer, admin kafka.AdminClient, racks []string, targets []rebalanceTarget, dryRun bool) bool {
	line := func(topic, format string, args ...any) {
		_, _ = fmt.Fprintf(w, "leader distribution: topic %s: %s\n", topic, fmt.Sprintf(format, args...))
	}
	adm, ok := admin.(leaderdist.Admin)
	if !ok {
		_, _ = fmt.Fprintln(w, "leader distribution: not supported by this Kafka client")
		return false
	}
	if len(targets) == 0 {
		_, _ = fmt.Fprintln(w, "leader distribution: no declared topics")
		return true
	}
	live, err := admin.ListTopics(ctx)
	if err != nil {
		_, _ = fmt.Fprintf(w, "leader distribution: failed: listing topics: %v\n", err)
		return false
	}
	// A topic listed without its config has no known constraint: the
	// observation reads it.
	constraints := make(map[string]*string, len(live))
	exists := make(map[string]bool, len(live))
	for _, lt := range live {
		exists[lt.Name] = true
		if lt.Config != nil {
			c := lt.Config[leaderdist.ConstraintKey]
			constraints[lt.Name] = &c
		}
	}
	// Broker racks and cluster-wide leader counts, read once for all topics.
	state, err := leaderdist.ReadClusterState(ctx, adm)
	if err != nil {
		_, _ = fmt.Fprintf(w, "leader distribution: failed: %v\n", err)
		return false
	}
	opt := leaderDistributionOptions
	opt.Cluster = state

	var corrected, balanced, skipped, deferred, failed int
	stopped := false
	for i, tg := range targets {
		if err := ctx.Err(); err != nil {
			_, _ = fmt.Fprintf(w, "leader distribution: stopped: %v; %d topic(s) not attempted\n", err, len(targets)-i)
			failed += len(targets) - i
			stopped = true
			break
		}
		switch {
		case tg.skip != "":
			line(tg.name, "skipped (%s)", tg.skip)
			skipped++
			continue
		case !exists[tg.name]:
			line(tg.name, "skipped (the topic does not exist on the cluster; apply creates it)")
			skipped++
			continue
		}
		if dryRun {
			obs, err := leaderdist.ObserveWith(ctx, adm, tg.name, racks, leaderdist.Known{BrokerRacks: state.BrokerRacks, Constraint: constraints[tg.name]})
			if err != nil {
				line(tg.name, "failed: %v", err)
				failed++
				continue
			}
			text, kind := describeLeaderObservation(obs, racks)
			line(tg.name, "%s", text)
			switch kind {
			case leaderdist.OutcomeCorrected:
				corrected++
			case leaderdist.OutcomeSkipped:
				skipped++
			case leaderdist.OutcomeDeferred:
				deferred++
			default:
				balanced++
			}
			continue
		}
		res, err := leaderdist.Correct(ctx, adm, tg.name, racks, opt)
		if err != nil {
			line(tg.name, "failed: %v", err)
			failed++
			continue
		}
		line(tg.name, "%s", describeLeaderResult(res, racks))
		switch {
		case res.ElectionError != "":
			// The replica order is right but leadership has not followed it.
			failed++
		case res.Outcome == leaderdist.OutcomeCorrected:
			corrected++
		case res.Outcome == leaderdist.OutcomeSkipped:
			skipped++
		case res.Outcome == leaderdist.OutcomeDeferred:
			deferred++
		default:
			balanced++
		}
	}
	if err := ctx.Err(); err != nil && !stopped {
		// Cancelled while the last topic was handled: whatever that topic's
		// line says, the run was cut short.
		_, _ = fmt.Fprintf(w, "leader distribution: stopped: %v\n", err)
		stopped = true
	}
	verb := "corrected"
	if dryRun {
		verb = "would be corrected"
	}
	_, _ = fmt.Fprintf(w, "leader distribution: %d %s, %d balanced, %d skipped, %d deferred, %d failed\n",
		corrected, verb, balanced, skipped, deferred, failed)
	return failed == 0 && !stopped
}

// describeLeaderObservation is the dry-run counterpart of describeLeaderResult.
// kind is the outcome a real run would be counted under.
func describeLeaderObservation(obs leaderdist.Observation, racks []string) (text, kind string) {
	spread := "(" + rackCountsText(racks, obs.Assessment.PreferredByRack) + ")"
	switch {
	case obs.InFlight:
		return "deferred (" + leaderdist.InFlightDetail + ")", leaderdist.OutcomeDeferred
	case obs.Assessment.SkipReason != "":
		return fmt.Sprintf("skipped (%s: %s)", obs.Assessment.SkipReason, obs.Assessment.SkipDetail), leaderdist.OutcomeSkipped
	case obs.Flips > 0:
		return fmt.Sprintf("would correct %d partition(s) %s", obs.Flips, spread), leaderdist.OutcomeCorrected
	case len(obs.Drifted) > 0:
		return fmt.Sprintf("balanced %s; would elect the preferred leader of %d partition(s)", spread, len(obs.Drifted)), leaderdist.OutcomeBalanced
	}
	return "balanced " + spread, leaderdist.OutcomeBalanced
}
