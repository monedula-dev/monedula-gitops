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
