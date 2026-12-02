package franz

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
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

		if version >= 1 {
			// The field exists from v1 on, where it defaults to true.
			assert.False(t, got.AllowReplicationFactorChange,
				"version %d: the broker must be told to refuse a replication factor change", version)
		}
		assert.Equal(t, int32(adminTimeoutMillis), got.TimeoutMillis)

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

func listReassignmentsResp(code int16, msg *string, topics map[string][]int32) *kmsg.ListPartitionReassignmentsResponse {
	resp := kmsg.NewPtrListPartitionReassignmentsResponse()
	resp.ErrorCode, resp.ErrorMessage = code, msg
	for topic, parts := range topics {
		rt := kmsg.NewListPartitionReassignmentsResponseTopic()
		rt.Topic = topic
		for _, p := range parts {
			rp := kmsg.NewListPartitionReassignmentsResponseTopicPartition()
			rp.Partition = p
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return resp
}

func TestBuildListReassignmentsRequestAsksForEveryTopic(t *testing.T) {
	// Null topics lists every reassignment. An empty, non-null array lists
	// none, and the answer then reads as "nothing in flight".
	req := buildListReassignmentsRequest()
	wire := req.AppendTo(nil)

	var got kmsg.ListPartitionReassignmentsRequest
	got.SetVersion(req.GetVersion())
	require.NoError(t, got.ReadFrom(wire))
	assert.Nil(t, got.Topics, "topics must be null on the wire, not an empty array")
	assert.Equal(t, int32(adminTimeoutMillis), got.TimeoutMillis)

	// The same on the bytes themselves: after the int32 timeout, a compact
	// nullable array of length 0 is null and of length 1 is empty.
	require.Greater(t, len(wire), 4)
	assert.Equal(t, byte(0), wire[4])
}

func TestInFlightFromResponse(t *testing.T) {
	busy, err := inFlightFromResponse("orders", listReassignmentsResp(0, nil, map[string][]int32{"ledger": {0}, "orders": {2}}))
	require.NoError(t, err)
	assert.True(t, busy, "the topic is listed with a partition")

	busy, err = inFlightFromResponse("orders", listReassignmentsResp(0, nil, map[string][]int32{"ledger": {0}}))
	require.NoError(t, err)
	assert.False(t, busy, "only another topic is being reassigned")

	busy, err = inFlightFromResponse("orders", listReassignmentsResp(0, nil, nil))
	require.NoError(t, err)
	assert.False(t, busy, "nothing is being reassigned")

	busy, err = inFlightFromResponse("orders", listReassignmentsResp(0, nil, map[string][]int32{"orders": nil}))
	require.NoError(t, err)
	assert.False(t, busy, "a topic listed with no partitions has nothing in flight")

	_, err = inFlightFromResponse("orders", listReassignmentsResp(kerr.ClusterAuthorizationFailed.Code, kmsg.StringPtr("no DESCRIBE on cluster"), nil))
	require.ErrorIs(t, err, kerr.ClusterAuthorizationFailed)
	require.ErrorContains(t, err, "no DESCRIBE on cluster")
}

func TestInFlightTopicsFromResponse(t *testing.T) {
	got, err := inFlightTopicsFromResponse(listReassignmentsResp(0, nil, map[string][]int32{"ledger": {0}, "orders": {2}, "idle": nil}))
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"ledger": true, "orders": true}, got, "a topic listed with no partitions is not in flight")

	got, err = inFlightTopicsFromResponse(listReassignmentsResp(0, nil, nil))
	require.NoError(t, err)
	assert.Empty(t, got)

	_, err = inFlightTopicsFromResponse(listReassignmentsResp(kerr.ClusterAuthorizationFailed.Code, kmsg.StringPtr("no DESCRIBE on cluster"), nil))
	require.ErrorIs(t, err, kerr.ClusterAuthorizationFailed)
	require.ErrorContains(t, err, "no DESCRIBE on cluster")
}

type partitionResult struct {
	partition int32
	code      int16
	msg       *string
}

func electResp(code int16, topic string, parts ...partitionResult) *kmsg.ElectLeadersResponse {
	resp := kmsg.NewPtrElectLeadersResponse()
	resp.ErrorCode = code
	if topic == "" {
		return resp
	}
	rt := kmsg.NewElectLeadersResponseTopic()
	rt.Topic = topic
	for _, p := range parts {
		rp := kmsg.NewElectLeadersResponseTopicPartition()
		rp.Partition, rp.ErrorCode, rp.ErrorMessage = p.partition, p.code, p.msg
		rt.Partitions = append(rt.Partitions, rp)
	}
	resp.Topics = append(resp.Topics, rt)
	return resp
}

func TestElectionErrFromResponse(t *testing.T) {
	// Elected, and already led by the preferred replica: both success.
	require.NoError(t, electionErrFromResponse("orders", []int32{0, 1}, electResp(0, "orders",
		partitionResult{partition: 0},
		partitionResult{partition: 1, code: kerr.ElectionNotNeeded.Code, msg: kmsg.StringPtr("not needed")},
	)))

	err := electionErrFromResponse("orders", []int32{0, 1}, electResp(0, "orders",
		partitionResult{partition: 0},
		partitionResult{partition: 1, code: kerr.PreferredLeaderNotAvailable.Code, msg: kmsg.StringPtr("replica 4 is not in the ISR")},
	))
	require.ErrorIs(t, err, kerr.PreferredLeaderNotAvailable)
	require.ErrorContains(t, err, "partition 1")
	require.ErrorContains(t, err, "replica 4 is not in the ISR")
	assert.NotContains(t, err.Error(), "partition 0")

	// A top-level error comes with no partition results at all.
	err = electionErrFromResponse("orders", []int32{0, 1}, electResp(kerr.RequestTimedOut.Code, ""))
	require.ErrorIs(t, err, kerr.RequestTimedOut)
	assert.NotContains(t, err.Error(), "missing", "the top-level error is the whole story")

	// A requested partition the broker said nothing about is not a success.
	err = electionErrFromResponse("orders", []int32{0, 1}, electResp(0, "orders", partitionResult{partition: 0}))
	require.ErrorContains(t, err, "partition 1")
	require.ErrorContains(t, err, "missing")
	assert.NotContains(t, err.Error(), "partition 0")

	// Results for another topic do not count.
	err = electionErrFromResponse("orders", []int32{0}, electResp(0, "ledger", partitionResult{partition: 0}))
	require.ErrorContains(t, err, "partition 0")
}

func reassignResp(code int16, msg *string, topic string, parts ...partitionResult) *kmsg.AlterPartitionAssignmentsResponse {
	resp := kmsg.NewPtrAlterPartitionAssignmentsResponse()
	resp.ErrorCode, resp.ErrorMessage = code, msg
	if topic == "" {
		return resp
	}
	rt := kmsg.NewAlterPartitionAssignmentsResponseTopic()
	rt.Topic = topic
	for _, p := range parts {
		rp := kmsg.NewAlterPartitionAssignmentsResponseTopicPartition()
		rp.Partition, rp.ErrorCode, rp.ErrorMessage = p.partition, p.code, p.msg
		rt.Partitions = append(rt.Partitions, rp)
	}
	resp.Topics = append(resp.Topics, rt)
	return resp
}

func TestReassignErrFromResponse(t *testing.T) {
	asked := []kafka.PartitionAssignment{{Partition: 0, Replicas: []int32{1, 2}}, {Partition: 1, Replicas: []int32{2, 1}}}

	require.NoError(t, reassignErrFromResponse("orders", asked, reassignResp(0, nil, "orders",
		partitionResult{partition: 0}, partitionResult{partition: 1})))

	err := reassignErrFromResponse("orders", asked, reassignResp(0, nil, "orders",
		partitionResult{partition: 0},
		partitionResult{partition: 1, code: kerr.InvalidReplicaAssignment.Code, msg: kmsg.StringPtr("violates the placement constraint")},
	))
	require.ErrorIs(t, err, kerr.InvalidReplicaAssignment)
	require.ErrorContains(t, err, "partition 1")
	require.ErrorContains(t, err, "violates the placement constraint")
	assert.NotContains(t, err.Error(), "partition 0")

	err = reassignErrFromResponse("orders", asked, reassignResp(kerr.ClusterAuthorizationFailed.Code, kmsg.StringPtr("no ALTER on cluster"), ""))
	require.ErrorIs(t, err, kerr.ClusterAuthorizationFailed)
	require.ErrorContains(t, err, "no ALTER on cluster")
	assert.NotContains(t, err.Error(), "missing", "the top-level error is the whole story")

	err = reassignErrFromResponse("orders", asked, reassignResp(0, nil, "orders", partitionResult{partition: 0}))
	require.ErrorContains(t, err, "partition 1")
	require.ErrorContains(t, err, "missing")
	assert.NotContains(t, err.Error(), "partition 0")
}

func TestBuildElectRequestIsAPreferredElection(t *testing.T) {
	req := buildElectRequest("orders", []int32{0, 2})
	assert.Equal(t, int8(0), req.ElectionType, "0 is the preferred election; 1 would be unclean")
	assert.Positive(t, req.TimeoutMillis)
	require.Len(t, req.Topics, 1)
	assert.Equal(t, "orders", req.Topics[0].Topic)
	assert.Equal(t, []int32{0, 2}, req.Topics[0].Partitions)
}

func topicDetail(name string, err error, leaders ...int32) kadm.TopicDetail {
	td := kadm.TopicDetail{Topic: name, Err: err, Partitions: kadm.PartitionDetails{}}
	for i, l := range leaders {
		td.Partitions[int32(i)] = kadm.PartitionDetail{Topic: name, Partition: int32(i), Leader: l}
	}
	return td
}

func TestLeaderCountsFromTopics(t *testing.T) {
	got, err := leaderCountsFromTopics(kadm.TopicDetails{
		"orders": topicDetail("orders", nil, 1, 2, 1, -1),
		"ledger": topicDetail("ledger", nil, 2),
		// Deleted between the listing and the answer: it leads nothing.
		"gone": topicDetail("gone", kerr.UnknownTopicOrPartition),
	})
	require.NoError(t, err)
	assert.Equal(t, map[int32]int{1: 2, 2: 2}, got)

	// Any other per-topic error would understate the counts, so it is returned.
	_, err = leaderCountsFromTopics(kadm.TopicDetails{
		"orders": topicDetail("orders", nil, 1),
		"secret": topicDetail("secret", kerr.TopicAuthorizationFailed),
	})
	require.ErrorIs(t, err, kerr.TopicAuthorizationFailed)
	require.ErrorContains(t, err, `"secret"`)
	assert.False(t, errors.Is(err, kerr.UnknownTopicOrPartition))
}

var _ kafka.PartitionAdmin = (*Client)(nil)

var _ kafka.ClusterAuthorizer = (*Client)(nil)
