package kafka

import "context"

// PartitionLayout is the observed replica layout of one partition.
type PartitionLayout struct {
	Partition int32
	// Leader is the current leader, or -1 when the partition has none.
	Leader int32
	// Replicas is the assignment in order. Replicas[0] is the preferred leader.
	Replicas []int32
	ISR      []int32
	// Observers are the replicas Confluent Server reports as observers.
	Observers []int32
	// ObserversReported is true when the broker included the observers field
	// in its metadata, even an empty one. Apache Kafka never includes it.
	ObserversReported bool
}

// PartitionAssignment is the desired replica order of one partition. Observers
// must be the trailing entries of Replicas, exactly as the broker reported them.
type PartitionAssignment struct {
	Partition int32
	Replicas  []int32
	Observers []int32
}

// PartitionAdmin is the seam for reading partition layouts and reordering
// replicas. It is separate from AdminClient because only leader distribution
// needs it; callers type-assert for it.
type PartitionAdmin interface {
	// BrokerRacks returns broker id -> rack ("" when the broker has none).
	BrokerRacks(ctx context.Context) (map[int32]string, error)
	// TopicLayout returns every partition of the topic, sorted by partition.
	// It never creates the topic; a missing topic is an error.
	TopicLayout(ctx context.Context, topic string) ([]PartitionLayout, error)
	// LeaderCounts returns broker id -> number of partitions it leads,
	// across every topic of the cluster.
	LeaderCounts(ctx context.Context) (map[int32]int, error)
	// ReassignPartitions submits the assignments in one request. An error
	// names every partition the broker rejected.
	ReassignPartitions(ctx context.Context, topic string, assignments []PartitionAssignment) error
	// ElectPreferredLeaders runs a preferred-leader election. A partition
	// whose preferred replica already leads is not an error.
	ElectPreferredLeaders(ctx context.Context, topic string, partitions []int32) error
	// HasReassignmentInFlight reports whether any partition of the topic is
	// being reassigned, whoever started it.
	HasReassignmentInFlight(ctx context.Context, topic string) (bool, error)
	// TopicsWithReassignmentInFlight returns the set of topics that have a
	// partition being reassigned, whoever started it, in one cluster-wide
	// read. A caller that looks at many topics uses it instead of asking
	// HasReassignmentInFlight once per topic.
	TopicsWithReassignmentInFlight(ctx context.Context) (map[string]bool, error)
}

// ClusterAuthorizer reports what the connected principal may do on the
// cluster resource.
type ClusterAuthorizer interface {
	// CanAlterCluster reports whether the principal is authorized for Alter
	// on the cluster, which partition reassignment and leader election need.
	// known is false when the broker did not report authorized operations.
	CanAlterCluster(ctx context.Context) (allowed, known bool, err error)
}
