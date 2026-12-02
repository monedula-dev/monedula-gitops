package leaderdist

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestObserveReportsASkewWithoutChangingAnything(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	obs, err := Observe(context.Background(), c, "orders", racks, nil)
	require.NoError(t, err)
	assert.False(t, obs.InFlight)
	assert.Empty(t, obs.Assessment.SkipReason)
	assert.False(t, obs.Assessment.Balanced)
	assert.Equal(t, map[string]int{"dc1": 2, "dc2": 0}, obs.Assessment.PreferredByRack)
	assert.Equal(t, 1, obs.Flips, "2/0 needs one flip")
	assert.Empty(t, obs.Drifted)
	assert.Empty(t, c.Calls(), "Observe never writes")
}

func TestObserveReportsDriftedLeaders(t *testing.T) {
	drifted := part(1, 4, 5, 1, 2)
	drifted.Leader = 1 // preferred is 4
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), drifted)
	obs, err := Observe(context.Background(), c, "orders", racks, nil)
	require.NoError(t, err)
	assert.True(t, obs.Assessment.Balanced)
	assert.Zero(t, obs.Flips)
	assert.Equal(t, []int32{1}, obs.Drifted)
}

func TestObserveStopsAtAReassignmentInFlight(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	c.SetReassignmentInFlight("orders", true)
	w := watch(c)
	obs, err := Observe(context.Background(), w, "orders", racks, nil)
	require.NoError(t, err)
	assert.True(t, obs.InFlight)
	assert.Zero(t, w.reads["TopicLayout"], "a layout read alongside a reassignment cannot be trusted, so it is not read")
}

func TestObserveUsesTheRacksItIsGiven(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	w := watch(c)
	_, err := Observe(context.Background(), w, "orders", racks, twoRacks)
	require.NoError(t, err)
	assert.Zero(t, w.reads["BrokerRacks"])
	assert.Zero(t, w.reads["LeaderCounts"], "Observe never lists the cluster")
}

func TestObserveReturnsReadErrors(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5))
	c.FailOn("TopicLayout", "orders", errors.New("REQUEST_TIMED_OUT"))
	_, err := Observe(context.Background(), c, "orders", racks, nil)
	require.ErrorContains(t, err, "REQUEST_TIMED_OUT")
}

func TestObserveListsDriftedPartitionsInOrder(t *testing.T) {
	d3, d1 := part(3, 4, 5, 1, 2), part(1, 1, 2, 4, 5)
	d3.Leader, d1.Leader = 1, 2
	c := cluster(plainConstraint, d3, part(2, 4, 5, 1, 2), d1, part(0, 1, 2, 4, 5))
	obs, err := Observe(context.Background(), c, "orders", racks, nil)
	require.NoError(t, err)
	assert.Equal(t, []int32{1, 3}, obs.Drifted)
}

func TestObserveIgnoresPartitionsWithoutALeader(t *testing.T) {
	headless := part(1, 4, 5, 1, 2)
	headless.Leader = -1
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), headless)
	obs, err := Observe(context.Background(), c, "orders", racks, nil)
	require.NoError(t, err)
	assert.Empty(t, obs.Drifted, "an election cannot succeed without a leader")
}

func TestObserveOfASkippedTopicReportsNoFlipsOrDrift(t *testing.T) {
	drifted := part(1, 1, 2, 4, 5)
	drifted.Leader = 2
	c := cluster("", part(0, 1, 2, 4, 5), drifted)
	obs, err := Observe(context.Background(), c, "orders", racks, nil)
	require.NoError(t, err)
	require.NotEmpty(t, obs.Assessment.SkipReason)
	assert.Zero(t, obs.Flips)
	assert.Nil(t, obs.Drifted)
}

func TestObserveReadsRacksItselfButNeverTheClusterLeaders(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	w := watch(c)
	_, err := Observe(context.Background(), w, "orders", racks, nil)
	require.NoError(t, err)
	assert.Equal(t, 1, w.reads["BrokerRacks"])
	assert.Zero(t, w.reads["LeaderCounts"])
}

func TestObserveWithUsesWhatTheCallerKnows(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	w := watch(c)
	constraint, inFlight := plainConstraint, false
	obs, err := ObserveWith(context.Background(), w, "orders", racks,
		Known{BrokerRacks: twoRacks, Constraint: &constraint, InFlight: &inFlight})
	require.NoError(t, err)
	assert.Equal(t, 1, obs.Flips)
	assert.Zero(t, w.reads["BrokerRacks"])
	assert.Zero(t, w.reads["HasReassignmentInFlight"])
	assert.Zero(t, w.reads["DescribeTopicConfigs"])
	assert.Zero(t, w.reads["LeaderCounts"])
	assert.Equal(t, 1, w.reads["TopicLayout"])
}

func TestObserveWithReadsWhatItIsNotGiven(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	w := watch(c)
	obs, err := ObserveWith(context.Background(), w, "orders", racks, Known{})
	require.NoError(t, err)
	assert.Equal(t, 1, obs.Flips)
	assert.Equal(t, 1, w.reads["BrokerRacks"])
	assert.Equal(t, 1, w.reads["HasReassignmentInFlight"])
	assert.Equal(t, 1, w.reads["DescribeTopicConfigs"])
}

func TestObserveWithKnownInFlightStopsBeforeAnyRead(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	w := watch(c)
	busy := true
	obs, err := ObserveWith(context.Background(), w, "orders", racks, Known{InFlight: &busy})
	require.NoError(t, err)
	assert.True(t, obs.InFlight)
	assert.Zero(t, w.reads["TopicLayout"])
}

func TestObserveWithAKnownEmptyConstraintIsNotReadAgain(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	w := watch(c)
	none := ""
	obs, err := ObserveWith(context.Background(), w, "orders", racks, Known{BrokerRacks: twoRacks, Constraint: &none})
	require.NoError(t, err)
	assert.Equal(t, SkipNoConstraint, obs.Assessment.SkipReason)
	assert.Zero(t, w.reads["DescribeTopicConfigs"])
}

func TestObserveRefusesALayoutWithNoPartitions(t *testing.T) {
	c := cluster(plainConstraint)
	_, err := Observe(context.Background(), c, "orders", racks, nil)
	require.ErrorContains(t, err, `metadata shows no partitions for topic "orders"`)
}
