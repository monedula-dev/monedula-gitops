package v1alpha1

import "time"

// This method lives in its own file, NOT in types.go, deliberately: types.go
// carries controller-gen CEL markers with a gofmt doc-comment reformatting
// hazard (see the MAINTAINER NOTE there), so it is edited as rarely as
// possible.

// ResolvedTopicName returns the effective Kafka topic name: spec.topicName
// when set, else metadata.name (the spec §4 default). It is THE single
// resolution of topic identity — compilers (access/rbac), the pipeline,
// validation, the importer, the admission webhook, and the controllers'
// duplicate-identity gate must all resolve the name through it so they can
// never disagree.
func (t *KafkaTopic) ResolvedTopicName() string {
	if t.Spec.TopicName != "" {
		return t.Spec.TopicName
	}
	return t.Name
}

// DeclaredConstraint returns the placement constraint the cluster declares as
// JSON, or "" when it declares none or leaves it to the brokers. Nil-safe.
func (d *ClusterDefaults) DeclaredConstraint() string {
	if d == nil || d.ReplicaPlacement == nil || d.ReplicaPlacement.Constraints == ReplicaPlacementBrokerDefault {
		return ""
	}
	return d.ReplicaPlacement.Constraints
}

// LeaderDistributionRacks returns the racks that share leadership on this
// cluster, or nil when the cluster declares no leader distribution. Nil-safe.
func (d *ClusterDefaults) LeaderDistributionRacks() []string {
	if d == nil || d.ReplicaPlacement == nil || d.ReplicaPlacement.LeaderDistribution == nil {
		return nil
	}
	return d.ReplicaPlacement.LeaderDistribution.Racks
}

// HasLeaderDistribution reports whether the cluster declares a leader
// distribution block, whatever its rack list holds. Nil-safe.
func (d *ClusterDefaults) HasLeaderDistribution() bool {
	return d != nil && d.ReplicaPlacement != nil && d.ReplicaPlacement.LeaderDistribution != nil
}

// DefaultLeaderDistributionSettleTime is used when settleTime is omitted. It is
// long enough for a Self-Balancing Clusters operation to finish before the
// operator looks again.
const DefaultLeaderDistributionSettleTime = 30 * time.Minute

// LeaderDistributionSettleTime returns how long a skew must persist before the
// operator corrects it. Nil-safe.
func (d *ClusterDefaults) LeaderDistributionSettleTime() time.Duration {
	if !d.HasLeaderDistribution() || d.ReplicaPlacement.LeaderDistribution.SettleTime == nil {
		return DefaultLeaderDistributionSettleTime
	}
	return d.ReplicaPlacement.LeaderDistribution.SettleTime.Duration
}

// LeaderDistributionEnabled reports whether the cluster leader distribution
// policy applies to this topic. Only an explicit enabled: false opts out.
func (t *KafkaTopic) LeaderDistributionEnabled() bool {
	ld := t.Spec.LeaderDistribution
	return ld == nil || ld.Enabled == nil || *ld.Enabled
}
