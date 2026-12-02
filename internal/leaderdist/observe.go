package leaderdist

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
)

// Observation is what a read-only look at one topic found.
type Observation struct {
	// InFlight is true when the topic has a reassignment in flight. Nothing
	// else is read then: a layout read alongside it may be a transient one.
	InFlight bool
	// Assessment is the planner's view of the layout.
	Assessment Assessment
	// Flips is how many partitions a correction would reorder. Zero when the
	// topic is balanced or skipped.
	Flips int
	// Drifted lists the partitions whose leader is not their preferred
	// replica, in partition order. Partitions without a leader are left out:
	// an election cannot succeed there.
	Drifted []int32
}

// Known is what a caller that looks at many topics has already read. A nil
// field is read by ObserveWith.
type Known struct {
	// BrokerRacks is broker id -> rack.
	BrokerRacks map[int32]string
	// Constraint is the value of the topic's placement constraint config,
	// "" when the topic has none.
	Constraint *string
	// InFlight is whether the topic has a reassignment in flight.
	InFlight *bool
}

// Observe reads the state of one topic and changes nothing. brokerRacks may
// carry the broker racks a caller already read; nil makes Observe read them.
// Cluster-wide leader counts are never read: they only break ties between
// brokers of one rack, which does not change how many partitions flip.
func Observe(ctx context.Context, adm Admin, topic string, racks []string, brokerRacks map[int32]string) (Observation, error) {
	return ObserveWith(ctx, adm, topic, racks, Known{BrokerRacks: brokerRacks})
}

// ObserveWith is Observe for a caller that already holds some of what it
// reads: it reads only what known leaves nil.
func ObserveWith(ctx context.Context, adm Admin, topic string, racks []string, known Known) (Observation, error) {
	busy := false
	if known.InFlight != nil {
		busy = *known.InFlight
	} else {
		var err error
		if busy, err = adm.HasReassignmentInFlight(ctx, topic); err != nil {
			return Observation{}, fmt.Errorf("checking reassignments of topic %q: %w", topic, err)
		}
	}
	if busy {
		return Observation{InFlight: true}, nil
	}
	var cluster *ClusterState
	if known.BrokerRacks != nil {
		cluster = &ClusterState{BrokerRacks: known.BrokerRacks, BrokerLeaders: map[int32]int{}}
	}
	in, err := observeTopic(ctx, adm, topic, racks, cluster, false, known.Constraint)
	if err != nil {
		return Observation{}, fmt.Errorf("reading the layout of topic %q: %w", topic, err)
	}
	if len(in.Partitions) == 0 {
		return Observation{}, fmt.Errorf("metadata shows no partitions for topic %q", topic)
	}
	slices.SortFunc(in.Partitions, func(a, b kafka.PartitionLayout) int { return cmp.Compare(a.Partition, b.Partition) })
	obs := Observation{Assessment: Assess(in)}
	if obs.Assessment.SkipReason != "" {
		return obs, nil
	}
	obs.Flips = len(Plan(in))
	for _, p := range in.Partitions {
		if len(p.Replicas) > 0 && p.Leader >= 0 && p.Leader != p.Replicas[0] {
			obs.Drifted = append(obs.Drifted, p.Partition)
		}
	}
	return obs, nil
}
