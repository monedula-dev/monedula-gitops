package cli

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	"github.com/monedula-dev/monedula-gitops/internal/leaderdist"
	"github.com/monedula-dev/monedula-gitops/internal/operations"
	"github.com/monedula-dev/monedula-gitops/internal/pipeline"
)

func rackCountsText(racks []string, counts map[string]int) string {
	parts := make([]string, len(racks))
	for i, r := range racks {
		parts[i] = fmt.Sprintf("%s=%d", r, counts[r])
	}
	return strings.Join(parts, " ")
}

// leaderReportTimeout bounds the whole leader skew report. It is a variable so
// tests can shorten it.
var leaderReportTimeout = 2 * time.Minute

// leaderDistributionFindings returns one informational finding per declared
// topic whose preferred leaders are skewed across the racks of the selected
// cluster. It only reads. A topic that cannot be judged (skipped, a
// reassignment in flight, a failed read) yields no finding: this report must
// never fail a diff or a verify.
//
// ops are the operations the plan already holds. A topic one of them creates
// or grows gets no finding: apply corrects such a topic itself afterwards, so
// a finding would be stale by the time the run ends. That holds only for an
// operation apply will carry out; one held back by a DetectOnly or ObserveOnly
// mode leaves the finding in place.
//
// The cluster-wide reads (broker racks, reassignments in flight) are made once
// and the live topics' configs are reused, so a topic costs one layout read.
// The whole report has a deadline; when it runs out, the findings gathered so
// far are returned. A failed cluster-wide read ends the report with one
// warning: every topic would fail the same way.
func leaderDistributionFindings(ctx context.Context, plan *pipeline.Plan, admin kafka.AdminClient, live []kafka.TopicState, ops []operations.Operation) (findings []operations.Operation) {
	// The report must never fail a diff, verify or apply: a panic in it is one
	// warning and no findings.
	defer func() {
		if p := recover(); p != nil {
			logger.Warn("leader distribution is not reported: the report failed", "error", fmt.Sprint(p))
			findings = nil
		}
	}()
	cl := plan.Clusters[plan.SelectedCluster]
	if cl == nil {
		return nil
	}
	racks := cl.Spec.Defaults.LeaderDistributionRacks()
	if len(racks) == 0 {
		return nil
	}
	adm, ok := admin.(leaderdist.Admin)
	if !ok {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, leaderReportTimeout)
	defer cancel()

	liveByName := map[string]kafka.TopicState{}
	for _, t := range live {
		liveByName[t.Name] = t
	}
	corrected := map[string]bool{}
	for _, o := range ops {
		// A create or grow held back by the topic's mode is not applied, so
		// nothing corrects the topic afterwards and the finding stays.
		if (o.Action == operations.CreateTopic || o.Action == operations.IncreasePartitions) && !o.ReportOnly() {
			corrected[o.Target] = true
		}
	}
	expired := func() bool {
		if ctx.Err() == nil {
			return false
		}
		logger.Warn("leader distribution report stopped before every topic was read: deadline reached", "deadline", leaderReportTimeout.String(), "error", ctx.Err())
		return true
	}

	brokerRacks, err := adm.BrokerRacks(ctx)
	if err != nil {
		if !expired() {
			logger.Warn("leader distribution is not reported: broker racks could not be read", "error", err)
		}
		return nil
	}
	inFlight, err := adm.TopicsWithReassignmentInFlight(ctx)
	if err != nil {
		if !expired() {
			logger.Warn("leader distribution is not reported: reassignments in flight could not be listed", "error", err)
		}
		return nil
	}

	var out []operations.Operation
	for _, t := range plan.Topics {
		name := t.ResolvedTopicName()
		lt, exists := liveByName[name]
		if !t.LeaderDistributionEnabled() || !exists || corrected[name] {
			continue
		}
		if expired() {
			break
		}
		busy := inFlight[name]
		known := leaderdist.Known{BrokerRacks: brokerRacks, InFlight: &busy}
		if lt.Config != nil {
			c := lt.Config[leaderdist.ConstraintKey]
			known.Constraint = &c
		}
		obs, err := leaderdist.ObserveWith(ctx, adm, name, racks, known)
		if err != nil {
			if expired() {
				break
			}
			logger.Warn("leader distribution is not reported for a topic", "topic", name, "error", err)
			continue
		}
		if obs.InFlight || obs.Assessment.SkipReason != "" || obs.Flips == 0 {
			continue
		}
		counts := rackCountsText(racks, obs.Assessment.PreferredByRack)
		op := operations.New(operations.LeaderDistributionSkewed)
		op.Kind, op.Namespace, op.Name, op.Target = "KafkaTopic", t.Namespace, t.Name, name
		if t.Spec.Reconciliation != nil {
			op.Mode = t.Spec.Reconciliation.Mode
		}
		// No Field, From or To: like the mirror findings, this one carries its
		// facts in the message, and the renderers print a field as
		// "[field=... from -> to]".
		op.Message = fmt.Sprintf("preferred leaders are not spread evenly across the racks (%s); %d partition(s) to flip; the operator corrects this, while the CLI corrects only topics it creates or grows",
			counts, obs.Flips)
		out = append(out, op)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Target < out[j].Target })
	return out
}
