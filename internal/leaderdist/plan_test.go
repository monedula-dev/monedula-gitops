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

var twoRacks = map[int32]string{1: "dc1", 2: "dc1", 3: "dc1", 4: "dc2", 5: "dc2", 6: "dc2", 8: "", 9: ""}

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
	assert.Equal(t, int32(1), plan[0].Partition)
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

func TestPlanSpreadsAcrossBrokers(t *testing.T) {
	in := input(plainConstraint,
		part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5), part(2, 1, 2, 4, 5), part(3, 1, 2, 4, 5))
	assert.Equal(t, []kafka.PartitionAssignment{
		{Partition: 2, Replicas: []int32{5, 1, 2, 4}},
		{Partition: 3, Replicas: []int32{4, 1, 2, 5}},
	}, Plan(in), "two flips must land on two different dc2 brokers")

	in.BrokerLeaders = map[int32]int{4: 7, 5: 0}
	assert.Equal(t, []kafka.PartitionAssignment{
		{Partition: 2, Replicas: []int32{5, 1, 2, 4}},
		{Partition: 3, Replicas: []int32{5, 1, 2, 4}},
	}, Plan(in), "the broker leading fewer partitions is chosen, both times: 1 is still fewer than 7")
}

func TestPlanPrefersAnInSyncReplica(t *testing.T) {
	// Broker 4 leads fewer partitions but is out of sync: electing it would
	// fail, so the in-sync broker 5 is chosen.
	lagging := part(1, 1, 2, 4, 5)
	lagging.ISR = []int32{1, 2, 5}
	in := input(plainConstraint, part(0, 1, 2, 4, 5), lagging)
	in.BrokerLeaders = map[int32]int{4: 0, 5: 7}
	plan := Plan(in)
	require.Len(t, plan, 1)
	assert.Equal(t, []int32{5, 1, 2, 4}, plan[0].Replicas)

	// Nothing of dc2 is in sync: fall back to any non-observer, fewest leaders
	// first.
	lagging.ISR = []int32{1, 2}
	in = input(plainConstraint, part(0, 1, 2, 4, 5), lagging)
	in.BrokerLeaders = map[int32]int{4: 7, 5: 0}
	plan = Plan(in)
	require.Len(t, plan, 1)
	assert.Equal(t, []int32{5, 1, 2, 4}, plan[0].Replicas)
}

func cloneInput(in Input) Input {
	out := in
	out.Racks = slices.Clone(in.Racks)
	out.Partitions = slices.Clone(in.Partitions)
	for i, p := range out.Partitions {
		out.Partitions[i].Replicas = slices.Clone(p.Replicas)
		out.Partitions[i].ISR = slices.Clone(p.ISR)
		out.Partitions[i].Observers = slices.Clone(p.Observers)
	}
	return out
}

func TestPlanDoesNotMutateItsInput(t *testing.T) {
	in := input(observerConstraint,
		obsPart(1, []int32{3, 6}, 1, 2, 4, 5, 3, 6),
		obsPart(0, []int32{3, 6}, 1, 2, 4, 5, 3, 6))
	in.BrokerLeaders = map[int32]int{1: 2}
	want := cloneInput(in)
	require.NotEmpty(t, Plan(in))
	assert.Equal(t, want, in)
	assert.Equal(t, map[int32]int{1: 2}, in.BrokerLeaders)
}

func TestPlanIgnoresTheOrderOfItsInput(t *testing.T) {
	ordered := input(plainConstraint,
		part(0, 1, 2, 4, 5), part(1, 2, 3, 5, 6), part(2, 3, 1, 6, 4),
		part(3, 1, 2, 4, 5), part(4, 2, 3, 5, 6), part(5, 3, 1, 6, 4))
	shuffled := cloneInput(ordered)
	slices.Reverse(shuffled.Partitions)
	shuffled.Partitions[0], shuffled.Partitions[3] = shuffled.Partitions[3], shuffled.Partitions[0]

	want := Plan(ordered)
	require.Len(t, want, 3)
	assert.Equal(t, want, Plan(shuffled))
}

func TestPlanThreeRacksUnequalStart(t *testing.T) {
	racks := map[int32]string{1: "a", 2: "b", 3: "c"}
	c := `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"a"}},{"count":1,"constraints":{"rack":"b"}},{"count":1,"constraints":{"rack":"c"}}]}`
	in := Input{Racks: []string{"a", "b", "c"}, BrokerRacks: racks, Constraint: c, Partitions: []kafka.PartitionLayout{
		part(0, 1, 2, 3), part(1, 1, 2, 3), part(2, 1, 2, 3), part(3, 1, 2, 3), part(4, 1, 2, 3),
		part(5, 2, 1, 3), part(6, 3, 1, 2)}}
	require.Equal(t, map[string]int{"a": 5, "b": 1, "c": 1}, Assess(in).PreferredByRack)

	plan := Plan(in)
	require.Len(t, plan, 2, "5/1/1 needs two flips")
	after := Assess(apply(in, plan))
	assert.True(t, after.Balanced)
	assert.Equal(t, map[string]int{"a": 3, "b": 2, "c": 2}, after.PreferredByRack)
}

func TestPlanMovesALeaderFromAnUndeclaredRack(t *testing.T) {
	racks := map[int32]string{1: "dc1", 2: "dc1", 4: "dc2", 5: "dc2", 7: "dc3"}
	c := `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"dc1"}},{"count":1,"constraints":{"rack":"dc2"}},{"count":1,"constraints":{"rack":"dc3"}}],"observers":[]}`
	in := Input{Racks: []string{"dc1", "dc2"}, BrokerRacks: racks, Constraint: c,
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
		{"constraint with a negative count",
			input(`{"version":1,"replicas":[{"count":6}],"observers":[{"count":-2}]}`, part(0, 1, 2, 4, 5)), SkipInvalidConstraint},
		{"observers declared but not reported", input(observerConstraint, part(0, 1, 2, 4, 5, 3, 6)), SkipObserversNotReported},
		// Brokers 8 and 9 have no rack.
		{"no replica in a declared rack", input(plainConstraint, part(0, 1, 2, 3, 9)), SkipNoReplicaInRack},
		{"only an observer in a declared rack", input(observerConstraint, obsPart(0, []int32{3, 6}, 1, 2, 8, 9, 3, 6)), SkipNoReplicaInRack},
		{"fewer observers reported than the constraint lists",
			input(observerConstraint, obsPart(0, []int32{3}, 1, 2, 4, 5, 3, 6)), SkipLayoutMismatch},
		{"more observers reported than the constraint lists",
			input(plainConstraint, obsPart(0, []int32{5}, 1, 2, 4, 5)), SkipLayoutMismatch},
		{"observers are not the trailing replicas",
			input(observerConstraint, obsPart(0, []int32{3, 6}, 1, 3, 4, 5, 2, 6)), SkipLayoutMismatch},
		{"observers reported in another order than the replica list",
			input(observerConstraint, obsPart(0, []int32{6, 3}, 1, 2, 4, 5, 3, 6)), SkipLayoutMismatch},
		{"more replicas than the constraint places (a reassignment's union set)",
			input(plainConstraint, part(0, 1, 2, 4, 5, 3)), SkipLayoutMismatch},
		{"fewer replicas than the constraint places", input(plainConstraint, part(0, 1, 2, 4)), SkipLayoutMismatch},
		{"a replica sits on a broker that is not registered", func() Input {
			in := input(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
			in.BrokerRacks = map[int32]string{1: "dc1", 2: "dc1", 4: "dc2"} // broker 5 is gone
			return in
		}(), SkipBrokerOffline},
		{"one bad partition among good ones",
			input(observerConstraint, obsPart(0, []int32{3, 6}, 1, 2, 4, 5, 3, 6), obsPart(1, []int32{3}, 1, 2, 4, 5, 3, 6)), SkipLayoutMismatch},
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

func TestBrokerWithoutARackIsNotOffline(t *testing.T) {
	in := input(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	in.BrokerRacks = map[int32]string{1: "dc1", 2: "", 4: "dc2", 5: "dc2"}
	assert.NotEqual(t, SkipBrokerOffline, Assess(in).SkipReason)
}

func TestSkipsUnusableRacks(t *testing.T) {
	for name, racks := range map[string][]string{
		"none":            nil,
		"one":             {"dc1"},
		"an empty name":   {"dc1", ""},
		"the same twice":  {"dc1", "dc1"},
		"empty and alone": {""},
	} {
		t.Run(name, func(t *testing.T) {
			in := input(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
			in.Racks = racks
			a := Assess(in)
			assert.Equal(t, SkipInvalidRacks, a.SkipReason)
			assert.NotEmpty(t, a.SkipDetail)
			assert.Empty(t, Plan(in))
		})
	}
}

func TestTopicsWithoutObserversQualify(t *testing.T) {
	// Confluent Server reports an empty observers field; Apache Kafka reports
	// none. The constraint may carry an empty observers list or leave it out.
	reported := part(0, 1, 2, 4, 5)
	reported.Observers, reported.ObserversReported = []int32{}, true
	noKey := `{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":2,"constraints":{"rack":"dc2"}}]}`
	for _, c := range []string{plainConstraint, noKey} {
		for _, p := range []kafka.PartitionLayout{reported, part(0, 1, 2, 4, 5)} {
			in := input(c, p, part(1, 1, 2, 4, 5))
			assert.Empty(t, Assess(in).SkipReason)
			assert.Len(t, Plan(in), 1)
		}
	}
}

// A partition increase adds partitions at the end, all led from the first
// rack. The planner flips the newest partitions, which hold no data yet, and
// leaves the leaders of the older, live ones where they are.
func TestPlanFlipsTheNewestPartitions(t *testing.T) {
	in := input(plainConstraint,
		part(0, 4, 5, 1, 2), part(1, 5, 4, 1, 2), part(2, 1, 2, 4, 5), part(3, 2, 1, 4, 5),
		part(4, 1, 2, 4, 5), part(5, 2, 1, 4, 5))
	plan := Plan(in)
	require.Len(t, plan, 1, "4/2 needs one flip")
	assert.Equal(t, int32(5), plan[0].Partition, "the newest partition of the fullest rack is the one to flip")

	fresh := input(plainConstraint,
		part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5), part(2, 1, 2, 4, 5), part(3, 1, 2, 4, 5))
	plan = Plan(fresh)
	require.Len(t, plan, 2)
	assert.Equal(t, []int32{2, 3}, []int32{plan[0].Partition, plan[1].Partition})
}
