package e2e

import (
	"context"
	"os"
	"path/filepath"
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

func zero() *int { n := 0; return &n }

func TestCheckLeaderDistributionRejectsAnEntryThatAssertsNothing(t *testing.T) {
	rep := CheckLeaderDistribution(context.Background(), leaderMock(), []LeaderDistributionExpect{{Topic: "ledger"}})
	require.True(t, rep.Failed(), "an entry with only a topic checks nothing and must not pass")
	assert.Contains(t, rep.String(), "asserts nothing")
}

func TestLoadExpectRejectsUnknownLeaderDistributionKeys(t *testing.T) {
	// A misspelt key would otherwise leave an entry that asserts nothing.
	path := filepath.Join(t.TempDir(), "expect.yaml")
	require.NoError(t, os.WriteFile(path, []byte(`liveState:
  leaderDistribution:
    - topic: ledger
      preferedLeadersByRack: { dc1: 1, dc2: 1 }
`), 0o600))
	_, err := LoadExpect(path)
	require.ErrorContains(t, err, "preferedLeadersByRack")

	require.NoError(t, os.WriteFile(path, []byte(`liveState:
  leaderDistribution:
    - topic: ledger
      preferredLeadersByRack: { dc1: 1, dc2: 1 }
      leadersByRack: { dc1: 1, dc2: 1 }
      observersPerPartition: 2
`), 0o600))
	e, err := LoadExpect(path)
	require.NoError(t, err)
	require.Len(t, e.LiveState.LeaderDistribution, 1)
	assert.Equal(t, 2, *e.LiveState.LeaderDistribution[0].ObserversPerPartition)
	assert.Equal(t, map[string]int{"dc1": 1, "dc2": 1}, e.LiveState.LeaderDistribution[0].PreferredLeadersByRack)
}

func TestCheckLeaderDistributionRackMapMustCoverEveryPartition(t *testing.T) {
	// ledger has one leader in each rack. Listing only dc1 matches dc1 and
	// used to pass, saying nothing about the leader in dc2.
	rep := CheckLeaderDistribution(context.Background(), leaderMock(), []LeaderDistributionExpect{
		{Topic: "ledger", PreferredLeadersByRack: map[string]int{"dc1": 1}},
		{Topic: "ledger", LeadersByRack: map[string]int{"dc1": 1}},
	})
	require.Len(t, rep.Results, 2)
	for _, r := range rep.Results {
		assert.False(t, r.Pass, r.Name)
		assert.Contains(t, r.Detail, `rack "dc2"`)
	}

	// A partition without a leader: the listed rack matches and no leader is
	// elsewhere, but the counts do not add up to the two partitions.
	c := leaderMock()
	c.SetTopicLayout("plain", []kafka.PartitionLayout{
		{Partition: 0, Leader: 1, Replicas: []int32{1, 3}, ISR: []int32{1, 3}},
		{Partition: 1, Leader: -1, Replicas: []int32{3, 1}},
	})
	rep = CheckLeaderDistribution(context.Background(), c, []LeaderDistributionExpect{
		{Topic: "plain", LeadersByRack: map[string]int{"dc1": 1}},
	})
	require.True(t, rep.Failed())
	assert.Contains(t, rep.String(), "sum to 1, the topic has 2 partition(s)")
}

func TestCheckLeaderDistributionObserverChecks(t *testing.T) {
	obs := func(replicas, observers []int32) []kafka.PartitionLayout {
		return []kafka.PartitionLayout{{Partition: 0, Leader: 1, Replicas: replicas, ISR: []int32{1, 3},
			Observers: observers, ObserversReported: true}}
	}
	tests := []struct {
		name   string
		layout []kafka.PartitionLayout
		want   *int
		detail string // "" means the check passes
	}{
		{"trailing, in order", obs([]int32{1, 3, 2, 4}, []int32{2, 4}), two(), ""},
		{"count mismatch", obs([]int32{1, 3, 2, 4}, []int32{4}), two(), "want 2 observer(s), live [4]"},
		{"not the trailing replicas", obs([]int32{1, 2, 3, 4}, []int32{2, 4}), two(), "observers [2 4] are not the trailing replicas of [1 2 3 4]"},
		{"trailing, out of order", obs([]int32{1, 3, 4, 2}, []int32{2, 4}), two(), "observers [2 4] are not the trailing replicas of [1 3 4 2]"},
		{"no replicas", obs(nil, nil), zero(), "partition 0 has no replicas"},
		{"more observers than replicas", obs([]int32{1}, []int32{2, 4}), two(), "2 observer(s) [2 4] but only 1 replica(s) [1]"},
		{"no observers wanted, none reported", obs([]int32{1, 3}, nil), zero(), ""},
		{"no observers wanted, no observers field", []kafka.PartitionLayout{
			{Partition: 0, Leader: 1, Replicas: []int32{1, 3}, ISR: []int32{1, 3}}}, zero(), ""},
		{"observers wanted, no observers field", []kafka.PartitionLayout{
			{Partition: 0, Leader: 1, Replicas: []int32{1, 3}, ISR: []int32{1, 3}}}, two(), "tagged field 10000"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := leaderMock()
			c.SetTopicLayout("ledger", tc.layout)
			var rep Report
			require.NotPanics(t, func() {
				rep = CheckLeaderDistribution(context.Background(), c, []LeaderDistributionExpect{{Topic: "ledger", ObserversPerPartition: tc.want}})
			})
			require.Len(t, rep.Results, 1)
			if tc.detail == "" {
				assert.True(t, rep.Results[0].Pass, rep.String())
				return
			}
			assert.False(t, rep.Results[0].Pass)
			assert.Contains(t, rep.Results[0].Detail, tc.detail)
		})
	}
}
