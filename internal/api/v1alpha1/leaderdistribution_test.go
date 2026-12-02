package v1alpha1

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestLeaderDistributionRacksIsNilSafe(t *testing.T) {
	var d *ClusterDefaults
	assert.Nil(t, d.LeaderDistributionRacks())
	assert.Nil(t, (&ClusterDefaults{}).LeaderDistributionRacks())
	assert.Nil(t, (&ClusterDefaults{ReplicaPlacement: &ReplicaPlacement{}}).LeaderDistributionRacks())

	d = &ClusterDefaults{ReplicaPlacement: &ReplicaPlacement{
		Constraints:        ReplicaPlacementBrokerDefault,
		LeaderDistribution: &LeaderDistribution{Racks: []string{"dc1", "dc2"}},
	}}
	assert.Equal(t, []string{"dc1", "dc2"}, d.LeaderDistributionRacks())
}

func TestLeaderDistributionEnabledDefaultsToTrue(t *testing.T) {
	yes, no := true, false
	topic := &KafkaTopic{}
	assert.True(t, topic.LeaderDistributionEnabled())

	topic.Spec.LeaderDistribution = &TopicLeaderDistribution{}
	assert.True(t, topic.LeaderDistributionEnabled())

	topic.Spec.LeaderDistribution.Enabled = &yes
	assert.True(t, topic.LeaderDistributionEnabled())

	topic.Spec.LeaderDistribution.Enabled = &no
	assert.False(t, topic.LeaderDistributionEnabled())
}
