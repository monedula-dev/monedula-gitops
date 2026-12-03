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

// watched wraps the mock to count the reads Correct makes and to change what
// a read returns from its nth call on.
type watched struct {
	*mock.Client
	reads map[string]int
	// inFlightFrom makes HasReassignmentInFlight report true from that call on.
	inFlightFrom int
	// layoutFailsFrom makes TopicLayout fail from that call on.
	layoutFailsFrom int
	// layoutFailsOn makes that one TopicLayout call fail, like a broker that
	// does not know the topic yet.
	layoutFailsOn int
	// staleLayoutUntil makes TopicLayout calls 2..staleLayoutUntil return what
	// the first call returned, like a broker whose metadata cache lags.
	staleLayoutUntil int
	firstLayout      []kafka.PartitionLayout
}

func watch(c *mock.Client) *watched { return &watched{Client: c, reads: map[string]int{}} }

func (w *watched) BrokerRacks(ctx context.Context) (map[int32]string, error) {
	w.reads["BrokerRacks"]++
	return w.Client.BrokerRacks(ctx)
}

func (w *watched) LeaderCounts(ctx context.Context) (map[int32]int, error) {
	w.reads["LeaderCounts"]++
	return w.Client.LeaderCounts(ctx)
}

func (w *watched) DescribeTopicConfigs(ctx context.Context, topic string) ([]kafka.ConfigEntry, error) {
	w.reads["DescribeTopicConfigs"]++
	return w.Client.DescribeTopicConfigs(ctx, topic)
}

func (w *watched) TopicLayout(ctx context.Context, topic string) ([]kafka.PartitionLayout, error) {
	w.reads["TopicLayout"]++
	if w.layoutFailsFrom > 0 && w.reads["TopicLayout"] >= w.layoutFailsFrom {
		return nil, errors.New("REQUEST_TIMED_OUT")
	}
	if w.layoutFailsOn > 0 && w.reads["TopicLayout"] == w.layoutFailsOn {
		return nil, errors.New("UNKNOWN_TOPIC_OR_PARTITION")
	}
	if n := w.reads["TopicLayout"]; n > 1 && n <= w.staleLayoutUntil {
		return w.firstLayout, nil
	}
	l, err := w.Client.TopicLayout(ctx, topic)
	if w.reads["TopicLayout"] == 1 {
		w.firstLayout = l
	}
	return l, err
}

func (w *watched) HasReassignmentInFlight(ctx context.Context, topic string) (bool, error) {
	w.reads["HasReassignmentInFlight"]++
	if w.inFlightFrom > 0 && w.reads["HasReassignmentInFlight"] >= w.inFlightFrom {
		return true, nil
	}
	return w.Client.HasReassignmentInFlight(ctx, topic)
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

func TestCorrectChecksInFlightBeforeReadingTheLayout(t *testing.T) {
	// A layout read while a reassignment runs cannot be trusted, whatever it
	// looks like: here it looks balanced, and is still deferred.
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 4, 5, 1, 2))
	c.SetReassignmentInFlight("orders", true)
	w := watch(c)
	res, err := Correct(context.Background(), w, "orders", racks, fast())
	require.NoError(t, err)
	assert.Equal(t, OutcomeDeferred, res.Outcome)
	assert.NotEmpty(t, res.Detail)
	assert.Zero(t, w.reads["TopicLayout"], "the in-flight check comes before the layout is read")
	assert.Empty(t, c.Calls())
}

func TestCorrectDefersWhenAReassignmentStartsBeforeTheSubmit(t *testing.T) {
	// Nothing in flight when the layout is read; something is by the time the
	// reorder would be submitted. The layout is stale: submit nothing.
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	w := watch(c)
	w.inFlightFrom = 2
	res, err := Correct(context.Background(), w, "orders", racks, fast())
	require.NoError(t, err)
	assert.Equal(t, OutcomeDeferred, res.Outcome)
	assert.NotEmpty(t, res.Detail)
	assert.Empty(t, res.Moved)
	assert.Equal(t, 2, w.reads["HasReassignmentInFlight"])
	assert.Empty(t, c.Calls(), "neither a reorder nor an election")
}

func TestCorrectBalancedTopicChecksInFlightOnce(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 4, 5, 1, 2))
	w := watch(c)
	w.inFlightFrom = 2 // would defer if a second check were made with nothing to submit
	res, err := Correct(context.Background(), w, "orders", racks, fast())
	require.NoError(t, err)
	assert.Equal(t, OutcomeBalanced, res.Outcome)
	assert.Equal(t, 1, w.reads["HasReassignmentInFlight"])
}

func TestCorrectRereadFailureKeepsTheCorrection(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	w := watch(c)
	w.layoutFailsFrom = 2
	res, err := Correct(context.Background(), w, "orders", racks, fast())
	require.NoError(t, err, "the reorder holds; an error would report it as a failed correction")
	assert.Equal(t, OutcomeCorrected, res.Outcome)
	assert.Equal(t, []int32{1}, res.Moved)
	assert.Contains(t, res.RereadError, "REQUEST_TIMED_OUT")
	assert.Empty(t, res.ElectionError)
	assert.Equal(t, res.Before, res.After, "After is not known")
	assert.Equal(t, []string{"ReassignPartitions orders", "ElectPreferredLeaders orders"}, c.Calls())
}

// Right after a topic is created, the read-back may land on a broker that does
// not know the topic yet. That passes; one failed read is not the outcome.
func TestCorrectRereadsAgainAfterAFailedRead(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	w := watch(c)
	w.layoutFailsOn = 2
	res, err := Correct(context.Background(), w, "orders", racks, fast())
	require.NoError(t, err)
	assert.Equal(t, OutcomeCorrected, res.Outcome)
	assert.Empty(t, res.RereadError)
	assert.Equal(t, map[string]int{"dc1": 1, "dc2": 1}, res.After.PreferredByRack)
	assert.Equal(t, 3, w.reads["TopicLayout"])
}

func TestCorrectRereadsOnlyTheLayout(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	w := watch(c)
	res, err := Correct(context.Background(), w, "orders", racks, fast())
	require.NoError(t, err)
	assert.Empty(t, res.RereadError)
	assert.Equal(t, map[string]int{"dc1": 1, "dc2": 1}, res.After.PreferredByRack)
	assert.Equal(t, map[string]int{"BrokerRacks": 1, "LeaderCounts": 1, "DescribeTopicConfigs": 1,
		"TopicLayout": 2, "HasReassignmentInFlight": 2}, w.reads)
}

func TestCorrectSkipsUnusableRacks(t *testing.T) {
	for _, racks := range [][]string{nil, {"dc1"}, {"dc1", ""}} {
		c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
		res, err := Correct(context.Background(), c, "orders", racks, fast())
		require.NoError(t, err)
		assert.Equal(t, OutcomeSkipped, res.Outcome)
		assert.Equal(t, SkipInvalidRacks, res.Reason)
		assert.Empty(t, c.Calls())
	}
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
	res, err := Correct(context.Background(), c, "orders", racks, fast())
	require.ErrorContains(t, err, "INVALID_REPLICA_ASSIGNMENT")
	assert.Equal(t, OutcomeFailed, res.Outcome, "a rejected reorder must not read as balanced or corrected")
	assert.Empty(t, res.Moved)
	assert.Equal(t, res.Before, res.After)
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
	res, err := Correct(context.Background(), c, "orders", racks, opt)
	require.ErrorContains(t, err, "2 of 4 partition(s)")
	assert.Equal(t, OutcomeFailed, res.Outcome)
	assert.Empty(t, c.Calls())
}

func TestCorrectSharesClusterStateAcrossTopics(t *testing.T) {
	// Two topics with the same skewed layout, corrected in one pass. Racks and
	// leader counts are read once; the second topic's plan sees that the
	// first one already gave a leader to broker 4, and picks broker 5.
	layout := []kafka.PartitionLayout{part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5)}
	c := mock.New([]kafka.TopicState{
		{Name: "orders", Partitions: 2, Config: map[string]string{ConstraintKey: plainConstraint}},
		{Name: "payments", Partitions: 2, Config: map[string]string{ConstraintKey: plainConstraint}},
	}, nil)
	c.SetBrokerRacks(twoRacks)
	c.SetTopicLayout("orders", layout)
	c.SetTopicLayout("payments", layout)
	w := watch(c)

	state, err := ReadClusterState(context.Background(), w)
	require.NoError(t, err)
	opt := fast()
	opt.Cluster = state
	for _, topic := range []string{"orders", "payments"} {
		res, err := Correct(context.Background(), w, topic, racks, opt)
		require.NoError(t, err)
		assert.Equal(t, OutcomeCorrected, res.Outcome)
		assert.Equal(t, []int32{1}, res.Moved)
	}

	assert.Equal(t, 1, w.reads["BrokerRacks"])
	assert.Equal(t, 1, w.reads["LeaderCounts"])
	first, _ := c.TopicLayout(context.Background(), "orders")
	second, _ := c.TopicLayout(context.Background(), "payments")
	assert.Equal(t, []int32{4, 1, 2, 5}, first[1].Replicas)
	assert.Equal(t, []int32{5, 1, 2, 4}, second[1].Replicas, "the first topic's move counts against broker 4")
	assert.Equal(t, map[int32]int{1: 2, 4: 1, 5: 1}, state.BrokerLeaders)
}

func TestCorrectLeavesSharedLeaderCountsAloneWhenTheReorderIsRejected(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	c.FailOn("ReassignPartitions", "orders", errors.New("INVALID_REPLICA_ASSIGNMENT"))
	state, err := ReadClusterState(context.Background(), c)
	require.NoError(t, err)
	opt := fast()
	opt.Cluster = state
	_, err = Correct(context.Background(), c, "orders", racks, opt)
	require.Error(t, err)
	assert.Equal(t, map[int32]int{1: 2}, state.BrokerLeaders)
}

// Metadata reaches the brokers a moment after the controller accepts a
// reorder, and the read-back may land on a broker that has not caught up.
func TestCorrectWaitsForTheNewLayoutToShowInMetadata(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	w := watch(c)
	w.staleLayoutUntil = 3
	res, err := Correct(context.Background(), w, "orders", racks, fast())
	require.NoError(t, err)
	assert.Equal(t, OutcomeCorrected, res.Outcome)
	assert.Empty(t, res.RereadError)
	assert.Equal(t, map[string]int{"dc1": 1, "dc2": 1}, res.After.PreferredByRack)
	assert.Equal(t, map[string]int{"dc1": 1, "dc2": 1}, res.After.LeadersByRack)
	assert.Equal(t, 4, w.reads["TopicLayout"])
}

func TestCorrectDoesNotReportAStaleLayoutAsTheResult(t *testing.T) {
	c := cluster(plainConstraint, part(0, 1, 2, 4, 5), part(1, 1, 2, 4, 5))
	w := watch(c)
	w.staleLayoutUntil = 1000
	opt := fast()
	opt.Attempts = 3
	res, err := Correct(context.Background(), w, "orders", racks, opt)
	require.NoError(t, err, "the reorder holds")
	assert.Equal(t, OutcomeCorrected, res.Outcome)
	assert.Contains(t, res.RereadError, "not visible in metadata yet")
	assert.Equal(t, res.Before, res.After, "stale counts are not presented as the outcome")
	assert.Equal(t, 1+3, w.reads["TopicLayout"])
}
