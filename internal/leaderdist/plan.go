// Package leaderdist spreads the preferred leaders of a topic across racks by
// reordering replicas. It never changes a partition's replica set.
package leaderdist

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sort"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
)

// ConstraintKey is the topic config holding the placement constraint. The
// broker stamps the broker-level default onto every topic created under it.
const ConstraintKey = "confluent.placement.constraints"

// Reasons a topic is left alone.
const (
	SkipNoConstraint         = "NoPlacementConstraint"
	SkipInvalidConstraint    = "InvalidPlacementConstraint"
	SkipObserversNotReported = "ObserversNotReported"
	SkipNoReplicaInRack      = "NoReplicaInRack"
)

// Input is everything the planner looks at.
type Input struct {
	// Racks are the declared racks that share leadership, in declared order.
	Racks []string
	// BrokerRacks is broker id -> rack.
	BrokerRacks map[int32]string
	// Partitions is the topic's layout.
	Partitions []kafka.PartitionLayout
	// BrokerLeaders is broker id -> partitions led cluster-wide. Optional;
	// used only to choose between replicas of the same rack.
	BrokerLeaders map[int32]int
	// Constraint is the topic's confluent.placement.constraints value, or "".
	Constraint string
}

// Assessment is what the planner concluded about a topic.
type Assessment struct {
	// PreferredByRack counts first replicas per declared rack.
	PreferredByRack map[string]int
	// LeadersByRack counts current leaders per declared rack.
	LeadersByRack map[string]int
	// Balanced is true when every preferred leader is in a declared rack and
	// the per-rack counts differ by at most one.
	Balanced bool
	// SkipReason is one of the Skip constants, or "" when the topic qualifies.
	SkipReason string
	SkipDetail string
}

// constraintObservers returns how many observers the constraint asks for.
func constraintObservers(constraint string) (int, error) {
	var c struct {
		Observers []struct {
			Count int `json:"count"`
		} `json:"observers"`
	}
	if err := json.Unmarshal([]byte(constraint), &c); err != nil {
		return 0, err
	}
	n := 0
	for _, o := range c.Observers {
		n += o.Count
	}
	return n, nil
}

// candidates returns the replicas of p that may become preferred leader in
// rack: those in the rack that are not observers.
func candidates(p kafka.PartitionLayout, brokerRacks map[int32]string, rack string) []int32 {
	var out []int32
	for _, r := range p.Replicas {
		if brokerRacks[r] == rack && !slices.Contains(p.Observers, r) {
			out = append(out, r)
		}
	}
	return out
}

func skip(a Assessment, reason, format string, args ...any) Assessment {
	a.SkipReason, a.SkipDetail = reason, fmt.Sprintf(format, args...)
	return a
}

// Assess counts leaders per rack and applies the skip rules.
func Assess(in Input) Assessment {
	a := Assessment{PreferredByRack: map[string]int{}, LeadersByRack: map[string]int{}}
	for _, r := range in.Racks {
		a.PreferredByRack[r], a.LeadersByRack[r] = 0, 0
	}

	if in.Constraint == "" {
		return skip(a, SkipNoConstraint, "the topic has no %s; it was created with an explicit replication factor", ConstraintKey)
	}
	wantObservers, err := constraintObservers(in.Constraint)
	if err != nil {
		return skip(a, SkipInvalidConstraint, "%s is not valid JSON: %v", ConstraintKey, err)
	}
	for _, p := range in.Partitions {
		if wantObservers > 0 && !p.ObserversReported {
			return skip(a, SkipObserversNotReported,
				"partition %d: the constraint lists observers but the broker did not report which replicas they are", p.Partition)
		}
		for _, rack := range in.Racks {
			if len(candidates(p, in.BrokerRacks, rack)) == 0 {
				return skip(a, SkipNoReplicaInRack, "partition %d has no in-sync-eligible replica in rack %q", p.Partition, rack)
			}
		}
	}

	outside := 0
	for _, p := range in.Partitions {
		if rack := in.BrokerRacks[p.Replicas[0]]; slices.Contains(in.Racks, rack) {
			a.PreferredByRack[rack]++
		} else {
			outside++
		}
		if p.Leader >= 0 {
			if rack := in.BrokerRacks[p.Leader]; slices.Contains(in.Racks, rack) {
				a.LeadersByRack[rack]++
			}
		}
	}
	lo, hi := extremes(in.Racks, a.PreferredByRack)
	a.Balanced = outside == 0 && a.PreferredByRack[hi]-a.PreferredByRack[lo] <= 1
	return a
}

// extremes returns the racks with the fewest and the most preferred leaders,
// the earlier declared rack winning ties.
func extremes(racks []string, counts map[string]int) (lo, hi string) {
	lo, hi = racks[0], racks[0]
	for _, r := range racks[1:] {
		if counts[r] < counts[lo] {
			lo = r
		}
		if counts[r] > counts[hi] {
			hi = r
		}
	}
	return lo, hi
}

// reorder puts first at the front, keeps the other non-observers in their
// order, and keeps the observers last in their order. It returns the new
// replica list and its trailing observers.
func reorder(p kafka.PartitionLayout, first int32) (replicas, observers []int32) {
	replicas = []int32{first}
	for _, r := range p.Replicas {
		if r != first && !slices.Contains(p.Observers, r) {
			replicas = append(replicas, r)
		}
	}
	for _, r := range p.Replicas {
		if slices.Contains(p.Observers, r) {
			observers = append(observers, r)
		}
	}
	return append(replicas, observers...), observers
}

// Plan returns the reorders that balance the topic with the fewest flips, or
// nil when the topic is balanced or skipped.
func Plan(in Input) []kafka.PartitionAssignment {
	a := Assess(in)
	if a.SkipReason != "" || a.Balanced {
		return nil
	}

	parts := make([]kafka.PartitionLayout, len(in.Partitions))
	copy(parts, in.Partitions)
	sort.Slice(parts, func(i, j int) bool { return parts[i].Partition < parts[j].Partition })

	counts := maps.Clone(a.PreferredByRack)
	leaders := maps.Clone(in.BrokerLeaders)
	if leaders == nil {
		leaders = map[int32]int{}
	}
	// rackOf is the declared rack of each partition's preferred leader, or ""
	// when it sits outside the declared racks.
	rackOf := func(p kafka.PartitionLayout) string {
		if r := in.BrokerRacks[p.Replicas[0]]; slices.Contains(in.Racks, r) {
			return r
		}
		return ""
	}
	changed := map[int32][]int32{} // partition -> trailing observers of the new list

	for {
		to, from := extremes(in.Racks, counts)
		donor := slices.IndexFunc(parts, func(p kafka.PartitionLayout) bool { return rackOf(p) == "" })
		if donor < 0 {
			if counts[from]-counts[to] <= 1 {
				break
			}
			donor = slices.IndexFunc(parts, func(p kafka.PartitionLayout) bool { return rackOf(p) == from })
		}
		p := parts[donor]

		cands := candidates(p, in.BrokerRacks, to)
		chosen := cands[0]
		for _, c := range cands[1:] {
			if leaders[c] < leaders[chosen] || (leaders[c] == leaders[chosen] && c < chosen) {
				chosen = c
			}
		}

		if old := rackOf(p); old != "" {
			counts[old]--
		}
		counts[to]++
		if leaders[p.Replicas[0]] > 0 {
			leaders[p.Replicas[0]]--
		}
		leaders[chosen]++

		replicas, observers := reorder(p, chosen)
		parts[donor].Replicas = replicas
		changed[p.Partition] = observers
	}

	var out []kafka.PartitionAssignment
	for _, p := range parts {
		if observers, ok := changed[p.Partition]; ok {
			out = append(out, kafka.PartitionAssignment{Partition: p.Partition, Replicas: p.Replicas, Observers: observers})
		}
	}
	return out
}
