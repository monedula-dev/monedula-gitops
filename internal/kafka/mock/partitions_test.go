package mock

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
)

var _ kafka.PartitionAdmin = (*Client)(nil)

func layoutClient() *Client {
	c := New(nil, nil)
	c.SetBrokerRacks(map[int32]string{1: "dc1", 2: "dc1", 3: "dc1", 4: "dc2", 5: "dc2", 6: "dc2"})
	c.SetTopicLayout("orders", []kafka.PartitionLayout{
		{Partition: 0, Leader: 1, Replicas: []int32{1, 2, 4, 5}, ISR: []int32{1, 2, 4, 5}},
		{Partition: 1, Leader: 1, Replicas: []int32{1, 2, 4, 5, 3, 6}, ISR: []int32{1, 2, 4, 5},
			Observers: []int32{3, 6}, ObserversReported: true},
	})
	return c
}

func TestMockReassignReordersAndElects(t *testing.T) {
	c := layoutClient()
	ctx := context.Background()

	require.NoError(t, c.ReassignPartitions(ctx, "orders", []kafka.PartitionAssignment{
		{Partition: 0, Replicas: []int32{4, 1, 2, 5}},
	}))
	l, err := c.TopicLayout(ctx, "orders")
	require.NoError(t, err)
	assert.Equal(t, []int32{4, 1, 2, 5}, l[0].Replicas)
	assert.Equal(t, int32(1), l[0].Leader, "a reorder alone does not move leadership")

	require.NoError(t, c.ElectPreferredLeaders(ctx, "orders", []int32{0}))
	l, _ = c.TopicLayout(ctx, "orders")
	assert.Equal(t, int32(4), l[0].Leader)

	assert.Equal(t, []string{"ReassignPartitions orders", "ElectPreferredLeaders orders"}, c.Calls())
}

func TestMockReassignRejectsLikeTheBroker(t *testing.T) {
	c := layoutClient()
	ctx := context.Background()

	// A different replica set.
	err := c.ReassignPartitions(ctx, "orders", []kafka.PartitionAssignment{{Partition: 0, Replicas: []int32{4, 1, 2, 6}}})
	require.ErrorContains(t, err, "INVALID_REPLICA_ASSIGNMENT")

	// Observers topic, request without observers.
	err = c.ReassignPartitions(ctx, "orders", []kafka.PartitionAssignment{{Partition: 1, Replicas: []int32{4, 1, 2, 5, 3, 6}}})
	require.ErrorContains(t, err, "INVALID_REPLICA_ASSIGNMENT")

	// Observers not at the end.
	err = c.ReassignPartitions(ctx, "orders", []kafka.PartitionAssignment{
		{Partition: 1, Replicas: []int32{3, 1, 2, 4, 5, 6}, Observers: []int32{3, 6}}})
	require.ErrorContains(t, err, "INVALID_REPLICA_ASSIGNMENT")

	// The right number of observers at the end, but not the same replicas:
	// in-sync replica 5 and observer 6 swapped roles. The real broker accepts
	// this; the mock does not, so a test catches the product doing it.
	err = c.ReassignPartitions(ctx, "orders", []kafka.PartitionAssignment{
		{Partition: 1, Replicas: []int32{4, 1, 2, 6, 3, 5}, Observers: []int32{3, 5}}})
	require.ErrorContains(t, err, "INVALID_REPLICA_ASSIGNMENT")
	l, _ := c.TopicLayout(ctx, "orders")
	assert.Equal(t, []int32{3, 6}, l[1].Observers)

	// Correct.
	require.NoError(t, c.ReassignPartitions(ctx, "orders", []kafka.PartitionAssignment{
		{Partition: 1, Replicas: []int32{4, 1, 2, 5, 3, 6}, Observers: []int32{3, 6}}}))
}

func TestMockElectRejectsUnknownTopicsAndPartitions(t *testing.T) {
	c := layoutClient()
	ctx := context.Background()
	require.ErrorContains(t, c.ElectPreferredLeaders(ctx, "missing", []int32{0}), "UNKNOWN_TOPIC_OR_PARTITION")

	err := c.ElectPreferredLeaders(ctx, "orders", []int32{0, 7})
	require.ErrorContains(t, err, "partition 7")
	require.ErrorContains(t, err, "UNKNOWN_TOPIC_OR_PARTITION")
}

func TestMockLayoutReadsAreCopies(t *testing.T) {
	c := layoutClient()
	l, _ := c.TopicLayout(context.Background(), "orders")
	l[0].Replicas[0] = 99
	again, _ := c.TopicLayout(context.Background(), "orders")
	assert.Equal(t, int32(1), again[0].Replicas[0])

	_, err := c.TopicLayout(context.Background(), "missing")
	require.Error(t, err)
}

func TestMockLeaderCountsAndInFlight(t *testing.T) {
	c := layoutClient()
	counts, err := c.LeaderCounts(context.Background())
	require.NoError(t, err)
	assert.Equal(t, map[int32]int{1: 2}, counts)

	busy, _ := c.HasReassignmentInFlight(context.Background(), "orders")
	assert.False(t, busy)
	c.SetReassignmentInFlight("orders", true)
	busy, _ = c.HasReassignmentInFlight(context.Background(), "orders")
	assert.True(t, busy)
}

func TestMockPartitionFailureInjection(t *testing.T) {
	c := layoutClient()
	c.FailOn("ReassignPartitions", "orders", errors.New("boom"))
	err := c.ReassignPartitions(context.Background(), "orders", []kafka.PartitionAssignment{{Partition: 0, Replicas: []int32{4, 1, 2, 5}}})
	require.EqualError(t, err, "boom")
	l, _ := c.TopicLayout(context.Background(), "orders")
	assert.Equal(t, []int32{1, 2, 4, 5}, l[0].Replicas, "a failed call must not mutate state")
}

var _ kafka.ClusterAuthorizer = (*Client)(nil)

func TestTopicsWithReassignmentInFlight(t *testing.T) {
	c := New(nil, nil)
	got, err := c.TopicsWithReassignmentInFlight(context.Background())
	require.NoError(t, err)
	assert.Empty(t, got)

	c.SetReassignmentInFlight("orders", true)
	c.SetReassignmentInFlight("ledger", false)
	got, err = c.TopicsWithReassignmentInFlight(context.Background())
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"orders": true}, got)

	c.FailOn("TopicsWithReassignmentInFlight", "", errors.New("CLUSTER_AUTHORIZATION_FAILED"))
	_, err = c.TopicsWithReassignmentInFlight(context.Background())
	require.ErrorContains(t, err, "CLUSTER_AUTHORIZATION_FAILED")
}
