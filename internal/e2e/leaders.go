package e2e

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
)

// LeaderDistributionExpect asserts how a topic's leaders are spread over
// racks. Each rack map is compared exactly for the racks it lists.
type LeaderDistributionExpect struct {
	Topic string `json:"topic"`
	// PreferredLeadersByRack counts first replicas per rack.
	PreferredLeadersByRack map[string]int `json:"preferredLeadersByRack,omitempty"`
	// LeadersByRack counts current leaders per rack.
	LeadersByRack map[string]int `json:"leadersByRack,omitempty"`
	// ObserversPerPartition, when set, asserts that the broker reports exactly
	// this many observers for every partition, that they are the trailing
	// replicas, and that none of them is the preferred leader.
	ObserversPerPartition *int `json:"observersPerPartition,omitempty"`
}

// LeaderProber reads broker racks and partition layouts. The franz client and
// the mock satisfy it.
type LeaderProber interface {
	BrokerRacks(ctx context.Context) (map[int32]string, error)
	TopicLayout(ctx context.Context, topic string) ([]kafka.PartitionLayout, error)
}

func rackCounts(m map[string]int, racks []string) string {
	var parts []string
	for _, r := range racks {
		parts = append(parts, fmt.Sprintf("%s=%d", r, m[r]))
	}
	return strings.Join(parts, " ")
}

func compareRacks(name string, want, live map[string]int) CheckResult {
	racks := make([]string, 0, len(want))
	for r := range want {
		racks = append(racks, r)
	}
	sort.Strings(racks)
	for _, r := range racks {
		if want[r] != live[r] {
			return CheckResult{Name: name, Detail: fmt.Sprintf("want %s, live %s", rackCounts(want, racks), rackCounts(live, racks))}
		}
	}
	return CheckResult{Name: name, Pass: true}
}

// CheckLeaderDistribution asserts each expectation against the live cluster.
func CheckLeaderDistribution(ctx context.Context, p LeaderProber, want []LeaderDistributionExpect) Report {
	var rep Report
	racks, err := p.BrokerRacks(ctx)
	if err != nil {
		for _, w := range want {
			rep.Add(CheckResult{Name: "leader distribution " + w.Topic, Detail: fmt.Sprintf("reading broker racks: %v", err)})
		}
		return rep
	}
	for _, w := range want {
		layout, err := p.TopicLayout(ctx, w.Topic)
		if err != nil {
			rep.Add(CheckResult{Name: "leader distribution " + w.Topic, Detail: fmt.Sprintf("reading layout: %v", err)})
			continue
		}
		preferred, leaders := map[string]int{}, map[string]int{}
		for _, part := range layout {
			if len(part.Replicas) > 0 {
				preferred[racks[part.Replicas[0]]]++
			}
			if part.Leader >= 0 {
				leaders[racks[part.Leader]]++
			}
		}
		if w.PreferredLeadersByRack != nil {
			rep.Add(compareRacks("preferred leaders of "+w.Topic, w.PreferredLeadersByRack, preferred))
		}
		if w.LeadersByRack != nil {
			rep.Add(compareRacks("leaders of "+w.Topic, w.LeadersByRack, leaders))
		}
		if w.ObserversPerPartition != nil {
			rep.Add(checkObservers(w.Topic, *w.ObserversPerPartition, layout))
		}
	}
	return rep
}

func checkObservers(topic string, want int, layout []kafka.PartitionLayout) CheckResult {
	name := fmt.Sprintf("observers of %s (%d per partition)", topic, want)
	for _, p := range layout {
		if !p.ObserversReported {
			return CheckResult{Name: name, Detail: fmt.Sprintf(
				"partition %d: the broker's metadata carries no observers field. The product reads it from Confluent's tagged field 10000 on MetadataResponse; this broker version may have moved or removed it",
				p.Partition)}
		}
		if len(p.Observers) != want {
			return CheckResult{Name: name, Detail: fmt.Sprintf("partition %d: want %d observer(s), live %v", p.Partition, want, p.Observers)}
		}
		if slices.Contains(p.Observers, p.Replicas[0]) {
			return CheckResult{Name: name, Detail: fmt.Sprintf("partition %d: preferred leader %d is an observer", p.Partition, p.Replicas[0])}
		}
		tail := p.Replicas[len(p.Replicas)-len(p.Observers):]
		if !slices.Equal(slices.Sorted(slices.Values(tail)), slices.Sorted(slices.Values(p.Observers))) {
			return CheckResult{Name: name, Detail: fmt.Sprintf("partition %d: observers %v are not the trailing replicas of %v", p.Partition, p.Observers, p.Replicas)}
		}
	}
	return CheckResult{Name: name, Pass: true}
}
