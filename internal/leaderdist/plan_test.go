package leaderdist

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
)

const (
	plainConstraint    = `{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":2,"constraints":{"rack":"dc2"}}],"observers":[]}`
	observerConstraint = `{"observerPromotionPolicy":"under-min-isr","version":2,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":2,"constraints":{"rack":"dc2"}}],"observers":[{"count":1,"constraints":{"rack":"dc1"}},{"count":1,"constraints":{"rack":"dc2"}}]}`
)

var twoRacks = map[int32]string{1: "dc1", 2: "dc1", 3: "dc1", 4: "dc2", 5: "dc2", 6: "dc2"}

func part(id int32, replicas ...int32) kafka.PartitionLayout {
	return kafka.PartitionLayout{Partition: id, Leader: replicas[0], Replicas: replicas, ISR: replicas}
}

func obsPart(id int32, observers []int32, replicas ...int32) kafka.PartitionLayout {
	p := part(id, replicas...)
	p.ISR = replicas[:len(replicas)-len(observers)]
	p.Observers, p.ObserversReported = observers, true
	return p
}

func input(constraint string, parts ...kafka.PartitionLayout) Input {
	return Input{Racks: []string{"dc1", "dc2"}, BrokerRacks: twoRacks, Constraint: constraint, Partitions: parts}
}

// apply returns the layout after the plan, to assert on the outcome rather
// than on which partitions the planner happened to choose.
func apply(in Input, plan []kafka.PartitionAssignment) Input {
	out := in
	out.Partitions = slices.Clone(in.Partitions)
	for _, a := range plan {
		for i := range out.Partitions {
			if out.Partitions[i].Partition == a.Partition {
				out.Partitions[i].Replicas = a.Replicas
				out.Partitions[i].Leader = a.Replicas[0]
			}
		}
	}
	return out
}

func sorted(v []int32) []int32 { s := slices.Clone(v); slices.Sort(s); return s }

func TestAssessAllLeadersInFirstRack(t *testing.T) {
	a := Assess(input(plainConstraint, part(0, 1, 2, 4, 5), part(1, 2, 3, 5, 6), part(2, 3, 1, 6, 4)))
	assert.Empty(t, a.SkipReason)
	assert.False(t, a.Balanced)
	assert.Equal(t, map[string]int{"dc1": 3, "dc2": 0}, a.PreferredByRack)
	assert.Equal(t, map[string]int{"dc1": 3, "dc2": 0}, a.LeadersByRack)
}

func TestPlanBalancesAnEvenTopic(t *testing.T) {
	in := input(plainConstraint,
		part(0, 1, 2, 4, 5), part(1, 2, 3, 5, 6), part(2, 3, 1, 6, 4),
		part(3, 1, 2, 4, 5), part(4, 2, 3, 5, 6), part(5, 3, 1, 6, 4))
	plan := Plan(in)
	require.Len(t, plan, 3, "the fewest flips for 6/0 is three")

	for _, a := range plan {
		orig := in.Partitions[a.Partition]
		assert.Equal(t, sorted(orig.Replicas), sorted(a.Replicas), "p%d: the replica set must not change", a.Partition)
		assert.Equal(t, "dc2", twoRacks[a.Replicas[0]], "p%d: new preferred leader must be in dc2", a.Partition)
		assert.Empty(t, a.Observers)
	}
	after := Assess(apply(in, plan))
	assert.True(t, after.Balanced)
	assert.Equal(t, map[string]int{"dc1": 3, "dc2": 3}, after.PreferredByRack)
	assert.Empty(t, Plan(apply(in, plan)), "a balanced topic needs no plan")
}

func TestPlanKeepsTheRestOfTheOrder(t *testing.T) {
	plan := Plan(input(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5)))
	require.Len(t, plan, 1)
	assert.Equal(t, int32(0), plan[0].Partition)
	assert.Equal(t, []int32{4, 1, 2, 5}, plan[0].Replicas)
}

func TestPlanOddPartitionCount(t *testing.T) {
	in := input(plainConstraint,
		part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5), part(2, 1, 2, 4, 5), part(3, 1, 2, 4, 5), part(4, 1, 2, 4, 5))
	plan := Plan(in)
	require.Len(t, plan, 2)
	assert.Equal(t, map[string]int{"dc1": 3, "dc2": 2}, Assess(apply(in, plan)).PreferredByRack)
}

func TestPlanFlipsOnlyWhatIsNeeded(t *testing.T) {
	in := input(plainConstraint,
		part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5), part(2, 1, 2, 4, 5), part(3, 1, 2, 4, 5),
		part(4, 4, 5, 1, 2), part(5, 5, 4, 1, 2))
	require.Len(t, Plan(in), 1, "4/2 needs one flip")
}

func TestPlanAlreadyWithinOne(t *testing.T) {
	in := input(plainConstraint, part(0, 1, 2, 4, 5), part(1, 4, 5, 1, 2), part(2, 1, 2, 4, 5))
	assert.True(t, Assess(in).Balanced)
	assert.Empty(t, Plan(in))
}

func TestPlanThreeRacks(t *testing.T) {
	racks := map[int32]string{1: "a", 2: "b", 3: "c"}
	c := `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"a"}},{"count":1,"constraints":{"rack":"b"}},{"count":1,"constraints":{"rack":"c"}}]}`
	in := Input{Racks: []string{"a", "b", "c"}, BrokerRacks: racks, Constraint: c}
	for i := int32(0); i < 6; i++ {
		in.Partitions = append(in.Partitions, part(i, 1, 2, 3))
	}
	plan := Plan(in)
	require.Len(t, plan, 4)
	assert.Equal(t, map[string]int{"a": 2, "b": 2, "c": 2}, Assess(apply(in, plan)).PreferredByRack)
}

func TestPlanNeverPromotesOrMovesAnObserver(t *testing.T) {
	in := input(observerConstraint,
		obsPart(0, []int32{3, 6}, 1, 2, 4, 5, 3, 6),
		obsPart(1, []int32{3, 6}, 1, 2, 4, 5, 3, 6))
	plan := Plan(in)
	require.Len(t, plan, 1)
	a := plan[0]
	assert.Contains(t, []int32{4, 5}, a.Replicas[0], "the new leader must be an in-sync dc2 replica, never observer 6")
	assert.Equal(t, []int32{3, 6}, a.Observers)
	assert.Equal(t, []int32{3, 6}, a.Replicas[len(a.Replicas)-2:], "observers must stay the trailing entries")
	assert.Equal(t, sorted([]int32{1, 2, 3, 4, 5, 6}), sorted(a.Replicas))
}

func TestPlanSendsObserversInReplicaOrder(t *testing.T) {
	// The broker reported the observers in a different order than they appear
	// in the replica list. The request must use the replica-list order, since
	// the broker compares the trailing replicas with the observers.
	p := obsPart(0, []int32{6, 3}, 1, 2, 4, 5, 3, 6)
	plan := Plan(input(observerConstraint, p, obsPart(1, []int32{3, 6}, 1, 2, 4, 5, 3, 6)))
	require.Len(t, plan, 1)
	assert.Equal(t, []int32{3, 6}, plan[0].Observers)
}

func TestPlanSpreadsAcrossBrokers(t *testing.T) {
	in := input(plainConstraint,
		part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5), part(2, 1, 2, 4, 5), part(3, 1, 2, 4, 5))
	plan := Plan(in)
	require.Len(t, plan, 2)
	assert.ElementsMatch(t, []int32{4, 5}, []int32{plan[0].Replicas[0], plan[1].Replicas[0]},
		"two flips must land on two different dc2 brokers")

	in.BrokerLeaders = map[int32]int{4: 7, 5: 0}
	plan = Plan(in)
	assert.Equal(t, int32(5), plan[0].Replicas[0], "the broker leading fewer partitions is chosen first")
}

func TestPlanMovesALeaderFromAnUndeclaredRack(t *testing.T) {
	racks := map[int32]string{1: "dc1", 2: "dc1", 4: "dc2", 5: "dc2", 7: "dc3"}
	in := Input{Racks: []string{"dc1", "dc2"}, BrokerRacks: racks, Constraint: plainConstraint,
		Partitions: []kafka.PartitionLayout{part(0, 7, 1, 4), part(1, 1, 2, 4)}}
	assert.False(t, Assess(in).Balanced)
	plan := Plan(in)
	require.Len(t, plan, 1)
	assert.Equal(t, int32(0), plan[0].Partition)
	assert.Equal(t, []int32{4, 7, 1}, plan[0].Replicas)
}

func TestSkipRules(t *testing.T) {
	tests := []struct {
		name string
		in   Input
		want string
	}{
		{"no constraint on the topic", input("", part(0, 1, 2, 4, 5)), SkipNoConstraint},
		{"constraint is not JSON", input("{", part(0, 1, 2, 4, 5)), SkipInvalidConstraint},
		{"observers declared but not reported", input(observerConstraint, part(0, 1, 2, 4, 5, 3, 6)), SkipObserversNotReported},
		{"no replica in a declared rack", input(plainConstraint, part(0, 1, 2, 3)), SkipNoReplicaInRack},
		{"only an observer in a declared rack", input(observerConstraint, obsPart(0, []int32{6}, 1, 2, 6)), SkipNoReplicaInRack},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a := Assess(tc.in)
			assert.Equal(t, tc.want, a.SkipReason)
			assert.NotEmpty(t, a.SkipDetail)
			assert.Empty(t, Plan(tc.in))
		})
	}
}
