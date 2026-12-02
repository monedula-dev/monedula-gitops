package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
)

// LeaderDistributionExpect asserts how a topic's leaders are spread over
// racks. A rack map must account for every partition: the listed racks are
// compared exactly, and a leader in a rack it does not list fails the check.
// An entry must assert something; unknown keys are rejected on load.
type LeaderDistributionExpect struct {
	Topic string `json:"topic"`
	// PreferredLeadersByRack counts first replicas per rack.
	PreferredLeadersByRack map[string]int `json:"preferredLeadersByRack,omitempty"`
	// LeadersByRack counts current leaders per rack.
	LeadersByRack map[string]int `json:"leadersByRack,omitempty"`
	// ObserversPerPartition, when set, asserts that the broker reports exactly
	// this many observers for every partition, that they are the trailing
	// replicas in the reported order, and that none of them is the preferred
	// leader. 0 also passes on a broker that reports no observers field.
	ObserversPerPartition *int `json:"observersPerPartition,omitempty"`
}

// UnmarshalJSON rejects keys the struct does not know. A misspelt key would
// otherwise silently drop its assertion.
func (l *LeaderDistributionExpect) UnmarshalJSON(b []byte) error {
	type plain LeaderDistributionExpect
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var p plain
	if err := dec.Decode(&p); err != nil {
		return fmt.Errorf("leaderDistribution entry: %w", err)
	}
	*l = LeaderDistributionExpect(p)
	return nil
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

// compareRacks compares the listed racks exactly. The map must account for
// every partition: a leader in a rack it does not list fails the check, and
// so do counts that do not add up to the partition count.
func compareRacks(name string, want, live map[string]int, partitions int) CheckResult {
	racks := make([]string, 0, len(want))
	sum := 0
	for r, n := range want {
		racks = append(racks, r)
		sum += n
	}
	sort.Strings(racks)
	for _, r := range racks {
		if want[r] != live[r] {
			return CheckResult{Name: name, Detail: fmt.Sprintf("want %s, live %s", rackCounts(want, racks), rackCounts(live, racks))}
		}
	}
	others := make([]string, 0, len(live))
	for r := range live {
		if _, listed := want[r]; !listed {
			others = append(others, r)
		}
	}
	sort.Strings(others)
	for _, r := range others {
		if live[r] > 0 {
			return CheckResult{Name: name, Detail: fmt.Sprintf("%d in rack %q, which the expectation does not list (want %s)", live[r], r, rackCounts(want, racks))}
		}
	}
	if sum != partitions {
		return CheckResult{Name: name, Detail: fmt.Sprintf("the expected counts (%s) sum to %d, the topic has %d partition(s)", rackCounts(want, racks), sum, partitions)}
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
		if w.PreferredLeadersByRack == nil && w.LeadersByRack == nil && w.ObserversPerPartition == nil {
			rep.Add(CheckResult{Name: "leader distribution " + w.Topic,
				Detail: "the entry asserts nothing: set preferredLeadersByRack, leadersByRack or observersPerPartition"})
			continue
		}
		if w.PreferredLeadersByRack != nil {
			rep.Add(compareRacks("preferred leaders of "+w.Topic, w.PreferredLeadersByRack, preferred, len(layout)))
		}
		if w.LeadersByRack != nil {
			rep.Add(compareRacks("leaders of "+w.Topic, w.LeadersByRack, leaders, len(layout)))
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
		if len(p.Replicas) == 0 {
			return CheckResult{Name: name, Detail: fmt.Sprintf("partition %d has no replicas", p.Partition)}
		}
		// A broker that reports no observers field has no observers, which is
		// what an expectation of 0 asks for.
		if !p.ObserversReported && want > 0 {
			return CheckResult{Name: name, Detail: fmt.Sprintf(
				"partition %d: the broker's metadata carries no observers field. The product reads it from Confluent's tagged field 10000 on MetadataResponse; this broker version may have moved or removed it",
				p.Partition)}
		}
		if len(p.Observers) != want {
			return CheckResult{Name: name, Detail: fmt.Sprintf("partition %d: want %d observer(s), live %v", p.Partition, want, p.Observers)}
		}
		if len(p.Observers) > len(p.Replicas) {
			return CheckResult{Name: name, Detail: fmt.Sprintf("partition %d: %d observer(s) %v but only %d replica(s) %v",
				p.Partition, len(p.Observers), p.Observers, len(p.Replicas), p.Replicas)}
		}
		if slices.Contains(p.Observers, p.Replicas[0]) {
			return CheckResult{Name: name, Detail: fmt.Sprintf("partition %d: preferred leader %d is an observer", p.Partition, p.Replicas[0])}
		}
		// In order: the planner sends the observers back exactly as reported.
		if !slices.Equal(p.Replicas[len(p.Replicas)-len(p.Observers):], p.Observers) {
			return CheckResult{Name: name, Detail: fmt.Sprintf("partition %d: observers %v are not the trailing replicas of %v", p.Partition, p.Observers, p.Replicas)}
		}
	}
	return CheckResult{Name: name, Pass: true}
}
