package e2e

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	"github.com/monedula-dev/monedula-gitops/internal/kafka/mock"
)

func leaderMock() *mock.Client {
	c := mock.New(nil, nil)
	c.SetBrokerRacks(map[int32]string{1: "dc1", 2: "dc1", 3: "dc2", 4: "dc2"})
	c.SetTopicLayout("ledger", []kafka.PartitionLayout{
		{Partition: 0, Leader: 1, Replicas: []int32{1, 3, 2, 4}, ISR: []int32{1, 3}, Observers: []int32{2, 4}, ObserversReported: true},
		{Partition: 1, Leader: 3, Replicas: []int32{3, 1, 2, 4}, ISR: []int32{1, 3}, Observers: []int32{2, 4}, ObserversReported: true},
	})
	c.SetTopicLayout("plain", []kafka.PartitionLayout{
		{Partition: 0, Leader: 1, Replicas: []int32{1, 3}, ISR: []int32{1, 3}},
	})
	return c
}

func two() *int { n := 2; return &n }

func TestCheckLeaderDistributionPasses(t *testing.T) {
	rep := CheckLeaderDistribution(context.Background(), leaderMock(), []LeaderDistributionExpect{{
		Topic:                  "ledger",
		PreferredLeadersByRack: map[string]int{"dc1": 1, "dc2": 1},
		LeadersByRack:          map[string]int{"dc1": 1, "dc2": 1},
		ObserversPerPartition:  two(),
	}})
	require.False(t, rep.Failed(), rep.String())
	assert.Len(t, rep.Results, 3)
}

func TestCheckLeaderDistributionFails(t *testing.T) {
	rep := CheckLeaderDistribution(context.Background(), leaderMock(), []LeaderDistributionExpect{
		{Topic: "ledger", PreferredLeadersByRack: map[string]int{"dc1": 2, "dc2": 0}},
		{Topic: "plain", ObserversPerPartition: two()},
		{Topic: "missing", LeadersByRack: map[string]int{"dc1": 1}},
	})
	require.True(t, rep.Failed())
	s := rep.String()
	assert.Contains(t, s, "want dc1=2 dc2=0, live dc1=1 dc2=1")
	assert.Contains(t, s, "tagged field 10000")
	assert.Contains(t, s, "UNKNOWN_TOPIC_OR_PARTITION")
}

func TestCheckLeaderDistributionRejectsAnObserverLeader(t *testing.T) {
	c := leaderMock()
	c.SetTopicLayout("ledger", []kafka.PartitionLayout{
		{Partition: 0, Leader: 2, Replicas: []int32{2, 3, 1, 4}, ISR: []int32{1, 3}, Observers: []int32{2, 4}, ObserversReported: true},
	})
	rep := CheckLeaderDistribution(context.Background(), c, []LeaderDistributionExpect{{Topic: "ledger", ObserversPerPartition: two()}})
	require.True(t, rep.Failed())
	assert.Contains(t, rep.String(), "preferred leader 2 is an observer")
}
