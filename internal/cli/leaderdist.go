package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/monedula-dev/monedula-gitops/internal/executor"
	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	"github.com/monedula-dev/monedula-gitops/internal/leaderdist"
	"github.com/monedula-dev/monedula-gitops/internal/operations"
	"github.com/monedula-dev/monedula-gitops/internal/pipeline"
)

// leaderDistributionOptions is overridden by tests that must not sleep.
var leaderDistributionOptions = leaderdist.Options{Backoff: time.Second}

// leaderDistributionTimeout bounds the whole pass, however many topics it
// covers. Tests shorten it.
var leaderDistributionTimeout = 2 * time.Minute

// correctLeaderDistribution spreads the preferred leaders of every topic this
// apply run created or grew, on a cluster that declares leaderDistribution.
// The tool itself caused that skew (new partitions all land in the first
// rack), so no settle time applies. Outcomes go to w, one line per topic. A
// failure is reported and never fails the run: the pass has its own deadline
// (leaderDistributionTimeout) and a panic in it ends the pass, not the command.
// Broker racks and cluster-wide leader counts are read once for all topics.
func correctLeaderDistribution(ctx context.Context, w io.Writer, plan *pipeline.Plan, admin kafka.AdminClient, res executor.Result) {
	defer func() {
		if r := recover(); r != nil {
			_, _ = fmt.Fprintf(w, "leader distribution: failed: panic: %v\n", r)
		}
	}()
	cl := plan.Clusters[plan.SelectedCluster]
	if cl == nil {
		return
	}
	racks := cl.Spec.Defaults.LeaderDistributionRacks()
	if len(racks) == 0 {
		return
	}
	optedOut := map[string]bool{}
	for _, t := range plan.Topics {
		if !t.LeaderDistributionEnabled() {
			optedOut[t.ResolvedTopicName()] = true
		}
	}

	// Topic -> partition count the run asked for, in result order.
	var topics []string
	want := map[string]int{}
	for _, r := range res.Results {
		if r.Status != executor.Succeeded {
			continue
		}
		if r.Op.Action != operations.CreateTopic && r.Op.Action != operations.IncreasePartitions {
			continue
		}
		if optedOut[r.Op.Target] {
			continue
		}
		if !slices.Contains(topics, r.Op.Target) {
			topics = append(topics, r.Op.Target)
		}
		want[r.Op.Target] = max(want[r.Op.Target], r.Op.Partitions)
	}
	if len(topics) == 0 {
		return
	}

	adm, ok := admin.(leaderdist.Admin)
	if !ok {
		_, _ = fmt.Fprintln(w, "leader distribution: not supported by this Kafka client; skipped")
		return
	}
	ctx, cancel := context.WithTimeout(ctx, leaderDistributionTimeout)
	defer cancel()
	opt := leaderDistributionOptions
	state, err := leaderdist.ReadClusterState(ctx, adm)
	if err != nil {
		_, _ = fmt.Fprintf(w, "leader distribution: failed: %v; %d topic(s) not attempted\n", err, len(topics))
		return
	}
	opt.Cluster = state
	for i, topic := range topics {
		if err := ctx.Err(); err != nil {
			why := err.Error()
			if errors.Is(err, context.DeadlineExceeded) {
				why = fmt.Sprintf("the %s time limit was reached", leaderDistributionTimeout)
			}
			_, _ = fmt.Fprintf(w, "leader distribution: failed: %s; %d topic(s) not attempted\n", why, len(topics)-i)
			return
		}
		opt.MinPartitions = want[topic]
		out, err := leaderdist.Correct(ctx, adm, topic, racks, opt)
		if err != nil {
			_, _ = fmt.Fprintf(w, "leader distribution: topic %s: failed: %v\n", topic, err)
			continue
		}
		_, _ = fmt.Fprintf(w, "leader distribution: topic %s: %s\n", topic, describeLeaderResult(out, racks))
	}
}

func describeLeaderResult(r leaderdist.Result, racks []string) string {
	var counts []string
	for _, rack := range racks {
		counts = append(counts, fmt.Sprintf("%s=%d", rack, r.After.PreferredByRack[rack]))
	}
	spread := "(" + strings.Join(counts, " ") + ")"

	var s string
	switch r.Outcome {
	case leaderdist.OutcomeCorrected:
		s = fmt.Sprintf("corrected %d partition(s)", len(r.Moved))
		if r.RereadError == "" {
			// Without the re-read, After still holds the counts from before.
			s += " " + spread
		}
	case leaderdist.OutcomeBalanced:
		s = "balanced " + spread
	case leaderdist.OutcomeSkipped:
		s = fmt.Sprintf("skipped (%s: %s)", r.Reason, r.Detail)
	case leaderdist.OutcomeDeferred:
		s = fmt.Sprintf("deferred (%s)", r.Detail)
	case leaderdist.OutcomeFailed:
		// Correct returns an error with this outcome and the caller prints
		// that instead; this keeps the switch complete.
		s = "failed"
	default:
		s = r.Outcome
	}
	if r.ElectionError != "" {
		s += "; preferred leader election failed, the broker will retry it: " + r.ElectionError
	}
	if r.RereadError != "" {
		s += "; the new layout could not be read back: " + r.RereadError
	}
	return s
}
