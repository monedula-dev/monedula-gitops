package leaderdist

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	"github.com/monedula-dev/monedula-gitops/internal/kafka/mock"
)

var racks = []string{"dc1", "dc2"}

func fast() Options {
	return Options{Sleep: func(context.Context, time.Duration) error { return nil }}
}

func cluster(constraint string, layout ...kafka.PartitionLayout) *mock.Client {
	c := mock.New([]kafka.TopicState{{Name: "orders", Partitions: len(layout),
		Config: map[string]string{ConstraintKey: constraint}}}, nil)
	if constraint == "" {
		c = mock.New([]kafka.TopicState{{Name: "orders", Partitions: len(layout)}}, nil)
	}
	c.SetBrokerRacks(twoRacks)
	c.SetTopicLayout("orders", layout)
	return c
}

func TestCorrectReordersAndElects(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 2, 3, 5, 6), part(2, 3, 1, 6, 4), part(3, 1, 2, 4, 5))
	res, err := Correct(context.Background(), c, "orders", racks, fast())
	require.NoError(t, err)

	assert.Equal(t, OutcomeCorrected, res.Outcome)
	assert.Len(t, res.Moved, 2)
	assert.Equal(t, map[string]int{"dc1": 4, "dc2": 0}, res.Before.PreferredByRack)
	assert.Equal(t, map[string]int{"dc1": 2, "dc2": 2}, res.After.PreferredByRack)
	assert.Equal(t, map[string]int{"dc1": 2, "dc2": 2}, res.After.LeadersByRack)
	assert.Equal(t, []string{"ReassignPartitions orders", "ElectPreferredLeaders orders"}, c.Calls())
}

func TestCorrectBalancedTopicIsLeftAlone(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 4, 5, 1, 2))
	res, err := Correct(context.Background(), c, "orders", racks, fast())
	require.NoError(t, err)
	assert.Equal(t, OutcomeBalanced, res.Outcome)
	assert.Empty(t, c.Calls())
}

func TestCorrectElectsWhenOnlyTheLeaderIsOff(t *testing.T) {
	// Preferred leaders are balanced, but partition 1 is led by a dc1 broker.
	off := part(1, 4, 5, 1, 2)
	off.Leader = 1
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), off)
	res, err := Correct(context.Background(), c, "orders", racks, fast())
	require.NoError(t, err)
	assert.Equal(t, OutcomeBalanced, res.Outcome)
	assert.Equal(t, []string{"ElectPreferredLeaders orders"}, c.Calls())
	assert.Equal(t, map[string]int{"dc1": 1, "dc2": 1}, res.After.LeadersByRack)
}

func TestCorrectSkips(t *testing.T) {
	c := cluster("", part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	res, err := Correct(context.Background(), c, "orders", racks, fast())
	require.NoError(t, err)
	assert.Equal(t, OutcomeSkipped, res.Outcome)
	assert.Equal(t, SkipNoConstraint, res.Reason)
	assert.Empty(t, c.Calls())
}

func TestCorrectDefersWhileAReassignmentIsInFlight(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	c.SetReassignmentInFlight("orders", true)
	res, err := Correct(context.Background(), c, "orders", racks, fast())
	require.NoError(t, err)
	assert.Equal(t, OutcomeDeferred, res.Outcome)
	assert.Empty(t, c.Calls())
}

func TestCorrectKeepsObserversUntouched(t *testing.T) {
	c := cluster(observerConstraint,
		obsPart(0, []int32{3, 6}, 1, 2, 4, 5, 3, 6),
		obsPart(1, []int32{3, 6}, 1, 2, 4, 5, 3, 6))
	res, err := Correct(context.Background(), c, "orders", racks, fast())
	require.NoError(t, err)
	assert.Equal(t, OutcomeCorrected, res.Outcome)

	layout, _ := c.TopicLayout(context.Background(), "orders")
	for _, p := range layout {
		assert.Equal(t, []int32{3, 6}, p.Observers)
		assert.Equal(t, []int32{3, 6}, p.Replicas[4:])
	}
}

func TestCorrectReportsARejectedReassignment(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	c.FailOn("ReassignPartitions", "orders", errors.New("INVALID_REPLICA_ASSIGNMENT"))
	_, err := Correct(context.Background(), c, "orders", racks, fast())
	require.ErrorContains(t, err, "INVALID_REPLICA_ASSIGNMENT")
	assert.Equal(t, []string{"ReassignPartitions orders"}, c.Calls(), "no election after a rejected reorder")
}

func TestCorrectElectionFailureKeepsTheReorder(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	c.FailOn("ElectPreferredLeaders", "orders", errors.New("PREFERRED_LEADER_NOT_AVAILABLE"))
	opt := fast()
	opt.Attempts = 3
	res, err := Correct(context.Background(), c, "orders", racks, opt)
	require.NoError(t, err, "a failed election is reported, not returned: the reorder already holds")
	assert.Equal(t, OutcomeCorrected, res.Outcome)
	assert.Contains(t, res.ElectionError, "PREFERRED_LEADER_NOT_AVAILABLE")
	assert.Equal(t, map[string]int{"dc1": 1, "dc2": 1}, res.After.PreferredByRack)
	assert.Len(t, c.Calls(), 4, "one reassignment and three election attempts")
}

func TestCorrectWaitsForNewPartitions(t *testing.T) {
	// Metadata still shows 2 of the 4 partitions the caller just created.
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 4, 5, 1, 2))
	opt := fast()
	opt.Attempts = 2
	opt.MinPartitions = 4
	_, err := Correct(context.Background(), c, "orders", racks, opt)
	require.ErrorContains(t, err, "2 of 4 partition(s)")
	assert.Empty(t, c.Calls())
}
