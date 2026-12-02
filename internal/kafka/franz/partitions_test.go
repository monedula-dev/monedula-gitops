package franz

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
)

func tagBytes(tags kmsg.Tags, key uint32) ([]byte, bool) {
	var out []byte
	found := false
	tags.Each(func(k uint32, v []byte) {
		if k == key {
			out, found = v, true
		}
	})
	return out, found
}

func TestBuildReassignRequestCarriesObserversOnTheWire(t *testing.T) {
	req := buildReassignRequest("orders", []kafka.PartitionAssignment{
		{Partition: 1, Replicas: []int32{4, 1, 2, 5, 3, 6}, Observers: []int32{3, 6}},
		{Partition: 2, Replicas: []int32{2, 3}},
	})
	assert.False(t, req.AllowReplicationFactorChange, "a reorder must never change the replication factor")

	for _, version := range []int16{0, 1} {
		req.SetVersion(version)
		wire := req.AppendTo(nil)

		var got kmsg.AlterPartitionAssignmentsRequest
		got.SetVersion(version)
		require.NoError(t, got.ReadFrom(wire))

		require.Len(t, got.Topics, 1)
		assert.Equal(t, "orders", got.Topics[0].Topic)
		require.Len(t, got.Topics[0].Partitions, 2)

		p1 := got.Topics[0].Partitions[0]
		assert.Equal(t, int32(1), p1.Partition)
		assert.Equal(t, []int32{4, 1, 2, 5, 3, 6}, p1.Replicas)
		raw, ok := tagBytes(p1.UnknownTags, 10000)
		require.True(t, ok, "version %d: observers tag missing from the wire", version)
		assert.Equal(t, []byte{0x03, 0, 0, 0, 3, 0, 0, 0, 6}, raw)

		// No observers: no tag at all, so Apache Kafka sees a plain request.
		assert.Zero(t, got.Topics[0].Partitions[1].UnknownTags.Len())
	}
}

func metadataWith(t *testing.T, topic string, parts ...kmsg.MetadataResponseTopicPartition) *kmsg.MetadataResponse {
	t.Helper()
	resp := kmsg.NewPtrMetadataResponse()
	resp.SetVersion(12)
	rt := kmsg.NewMetadataResponseTopic()
	rt.Topic = kmsg.StringPtr(topic)
	rt.Partitions = parts
	resp.Topics = append(resp.Topics, rt)

	// Through the wire and back, as a real response would arrive.
	decoded := kmsg.NewPtrMetadataResponse()
	decoded.SetVersion(12)
	require.NoError(t, decoded.ReadFrom(resp.AppendTo(nil)))
	return decoded
}

func metaPartition(id, leader int32, replicas, isr []int32) kmsg.MetadataResponseTopicPartition {
	p := kmsg.NewMetadataResponseTopicPartition()
	p.Partition, p.Leader, p.Replicas, p.ISR = id, leader, replicas, isr
	return p
}

func TestLayoutFromMetadataReadsObservers(t *testing.T) {
	withObs := metaPartition(1, 1, []int32{1, 2, 4, 5, 3, 6}, []int32{1, 2, 4, 5})
	withObs.UnknownTags.Set(10000, []byte{0x03, 0, 0, 0, 3, 0, 0, 0, 6})
	emptyObs := metaPartition(0, 3, []int32{3, 1, 6, 4}, []int32{3, 1, 6, 4})
	emptyObs.UnknownTags.Set(10000, []byte{0x01})

	got, err := layoutFromMetadata("orders", metadataWith(t, "orders", withObs, emptyObs))
	require.NoError(t, err)
	require.Len(t, got, 2)

	// Sorted by partition.
	assert.Equal(t, kafka.PartitionLayout{
		Partition: 0, Leader: 3, Replicas: []int32{3, 1, 6, 4}, ISR: []int32{3, 1, 6, 4},
		Observers: []int32{}, ObserversReported: true,
	}, got[0])
	assert.Equal(t, kafka.PartitionLayout{
		Partition: 1, Leader: 1, Replicas: []int32{1, 2, 4, 5, 3, 6}, ISR: []int32{1, 2, 4, 5},
		Observers: []int32{3, 6}, ObserversReported: true,
	}, got[1])
}

func TestLayoutFromMetadataWithoutTag(t *testing.T) {
	got, err := layoutFromMetadata("orders", metadataWith(t, "orders", metaPartition(0, 1, []int32{1, 2}, []int32{1, 2})))
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.False(t, got[0].ObserversReported)
	assert.Empty(t, got[0].Observers)
}

func TestLayoutFromMetadataErrors(t *testing.T) {
	// A malformed observers field is an error, never silently "no observers".
	bad := metaPartition(0, 1, []int32{1, 2}, []int32{1})
	bad.UnknownTags.Set(10000, []byte{0x03, 0, 0})
	_, err := layoutFromMetadata("orders", metadataWith(t, "orders", bad))
	require.ErrorContains(t, err, "observers field")

	// The topic is absent from the response.
	_, err = layoutFromMetadata("ledger", metadataWith(t, "orders", metaPartition(0, 1, []int32{1}, []int32{1})))
	require.ErrorContains(t, err, `topic "ledger"`)

	// The broker reports an error for the topic.
	resp := metadataWith(t, "orders")
	resp.Topics[0].ErrorCode = 3 // UNKNOWN_TOPIC_OR_PARTITION
	_, err = layoutFromMetadata("orders", resp)
	require.ErrorContains(t, err, "UNKNOWN_TOPIC_OR_PARTITION")
}

var _ kafka.PartitionAdmin = (*Client)(nil)
