package v1alpha1

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

func TestHasLeaderDistributionIsNilSafe(t *testing.T) {
	var d *ClusterDefaults
	assert.False(t, d.HasLeaderDistribution())
	assert.False(t, (&ClusterDefaults{}).HasLeaderDistribution())
	assert.False(t, (&ClusterDefaults{ReplicaPlacement: &ReplicaPlacement{}}).HasLeaderDistribution())
	assert.True(t, (&ClusterDefaults{ReplicaPlacement: &ReplicaPlacement{
		LeaderDistribution: &LeaderDistribution{},
	}}).HasLeaderDistribution())
}

func TestLeaderDistributionSettleTime(t *testing.T) {
	var none *ClusterDefaults
	assert.Equal(t, 30*time.Minute, none.LeaderDistributionSettleTime(), "nil-safe, default 30m")

	d := &ClusterDefaults{ReplicaPlacement: &ReplicaPlacement{
		Constraints:        ReplicaPlacementBrokerDefault,
		LeaderDistribution: &LeaderDistribution{Racks: []string{"dc1", "dc2"}},
	}}
	assert.Equal(t, 30*time.Minute, d.LeaderDistributionSettleTime(), "omitted means the default")

	d.ReplicaPlacement.LeaderDistribution.SettleTime = &metav1.Duration{Duration: 45 * time.Minute}
	assert.Equal(t, 45*time.Minute, d.LeaderDistributionSettleTime())

	d.ReplicaPlacement.LeaderDistribution.SettleTime = &metav1.Duration{}
	assert.Equal(t, time.Duration(0), d.LeaderDistributionSettleTime(), "an explicit zero is honored")
}

func TestDeclaredConstraint(t *testing.T) {
	var none *ClusterDefaults
	assert.Equal(t, "", none.DeclaredConstraint())
	assert.Equal(t, "", (&ClusterDefaults{}).DeclaredConstraint())
	bd := &ClusterDefaults{ReplicaPlacement: &ReplicaPlacement{Constraints: ReplicaPlacementBrokerDefault}}
	assert.Equal(t, "", bd.DeclaredConstraint())
	js := &ClusterDefaults{ReplicaPlacement: &ReplicaPlacement{Constraints: `{"version":1}`}}
	assert.Equal(t, `{"version":1}`, js.DeclaredConstraint())
}
