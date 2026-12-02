package cli

import (
	"context"
	"fmt"
	"sort"
	"strings"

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

// leaderDistributionFindings returns one informational finding per declared
// topic whose preferred leaders are skewed across the racks of the selected
// cluster. It only reads. A topic that cannot be judged (skipped, a
// reassignment in flight, a failed read) yields no finding: this report must
// never fail a diff or a verify.
func leaderDistributionFindings(ctx context.Context, plan *pipeline.Plan, admin kafka.AdminClient, live []kafka.TopicState) []operations.Operation {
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
	exists := map[string]bool{}
	for _, t := range live {
		exists[t.Name] = true
	}
	brokerRacks, err := adm.BrokerRacks(ctx)
	if err != nil {
		logger.Warn("leader distribution is not reported: broker racks could not be read", "error", err)
		return nil
	}

	var ops []operations.Operation
	for _, t := range plan.Topics {
		name := t.ResolvedTopicName()
		if !t.LeaderDistributionEnabled() || !exists[name] {
			continue
		}
		obs, err := leaderdist.Observe(ctx, adm, name, racks, brokerRacks)
		if err != nil {
			logger.Warn("leader distribution is not reported for a topic", "topic", name, "error", err)
			continue
		}
		if obs.InFlight || obs.Assessment.SkipReason != "" || obs.Flips == 0 {
			continue
		}
		counts := rackCountsText(racks, obs.Assessment.PreferredByRack)
		op := operations.New(operations.LeaderDistributionSkewed)
		op.Kind, op.Namespace, op.Name, op.Target = "KafkaTopic", t.Namespace, t.Name, name
		op.Field = "preferredLeadersByRack"
		op.From = counts
		if t.Spec.Reconciliation != nil {
			op.Mode = t.Spec.Reconciliation.Mode
		}
		op.Message = fmt.Sprintf("preferred leaders are not spread evenly across the racks (%s); %d partition(s) to flip. The operator corrects this; apply does so only for topics it creates or grows",
			counts, obs.Flips)
		ops = append(ops, op)
	}
	sort.SliceStable(ops, func(i, j int) bool { return ops[i].Target < ops[j].Target })
	return ops
}
