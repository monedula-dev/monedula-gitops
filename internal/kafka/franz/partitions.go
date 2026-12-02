package franz

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
)

// adminTimeoutMillis is the broker-side timeout of the reassignment, election
// and reassignment-listing requests.
const adminTimeoutMillis = 30000

// BrokerRacks returns broker id -> rack ("" when the broker has none).
func (c *Client) BrokerRacks(ctx context.Context) (map[int32]string, error) {
	brokers, err := c.adm.ListBrokers(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing brokers: %w", err)
	}
	out := make(map[int32]string, len(brokers))
	for _, b := range brokers {
		rack := ""
		if b.Rack != nil {
			rack = *b.Rack
		}
		out[b.NodeID] = rack
	}
	return out, nil
}

// TopicLayout reads the topic's partitions with a raw metadata request rather
// than kadm, because kadm drops the tagged field that carries observers.
func (c *Client) TopicLayout(ctx context.Context, topic string) ([]kafka.PartitionLayout, error) {
	req := kmsg.NewPtrMetadataRequest()
	// The default is true: without this a read of a missing topic creates it
	// on a broker with auto.create.topics.enable.
	req.AllowAutoTopicCreation = false
	rt := kmsg.NewMetadataRequestTopic()
	rt.Topic = kmsg.StringPtr(topic)
	req.Topics = append(req.Topics, rt)

	resp, err := req.RequestWith(ctx, c.kgo)
	if err != nil {
		return nil, fmt.Errorf("reading metadata of topic %q: %w", topic, err)
	}
	return layoutFromMetadata(topic, resp)
}

func layoutFromMetadata(topic string, resp *kmsg.MetadataResponse) ([]kafka.PartitionLayout, error) {
	for _, t := range resp.Topics {
		if t.Topic == nil || *t.Topic != topic {
			continue
		}
		if err := kerr.ErrorForCode(t.ErrorCode); err != nil {
			return nil, fmt.Errorf("reading metadata of topic %q: %w", topic, err)
		}
		out := make([]kafka.PartitionLayout, 0, len(t.Partitions))
		for _, p := range t.Partitions {
			// p.ErrorCode is deliberately ignored: LEADER_NOT_AVAILABLE and the
			// like arrive as Leader -1 with valid replicas, which callers handle.
			l := kafka.PartitionLayout{
				Partition: p.Partition,
				Leader:    p.Leader,
				Replicas:  slices.Clone(p.Replicas),
				ISR:       slices.Clone(p.ISR),
			}
			var decodeErr error
			p.UnknownTags.Each(func(key uint32, val []byte) {
				if key != observersTag {
					return
				}
				l.ObserversReported = true
				l.Observers, decodeErr = decodeObservers(val)
			})
			if decodeErr != nil {
				return nil, fmt.Errorf("topic %q partition %d: %w", topic, p.Partition, decodeErr)
			}
			out = append(out, l)
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Partition < out[j].Partition })
		return out, nil
	}
	return nil, fmt.Errorf("topic %q is missing from the metadata response", topic)
}

// LeaderCounts returns broker id -> number of partitions it leads, across
// every topic including internal ones.
func (c *Client) LeaderCounts(ctx context.Context) (map[int32]int, error) {
	topics, err := c.adm.ListTopicsWithInternal(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing topics: %w", err)
	}
	return leaderCountsFromTopics(topics)
}

// leaderCountsFromTopics counts leaders per broker. A topic the broker no
// longer knows was deleted while it was being listed and leads nothing, so it
// is skipped. Any other per-topic error is returned: skipping that topic would
// understate the counts the caller balances against.
func leaderCountsFromTopics(topics kadm.TopicDetails) (map[int32]int, error) {
	out := map[int32]int{}
	for _, td := range topics.Sorted() {
		if td.Err != nil {
			if isUnknownTopic(td.Err) {
				continue
			}
			return nil, fmt.Errorf("counting leaders: topic %q: %w", td.Topic, td.Err)
		}
		for _, p := range td.Partitions {
			if p.Leader >= 0 {
				out[p.Leader]++
			}
		}
	}
	return out, nil
}

// buildReassignRequest builds one reassignment request. A partition with
// observers carries them in Confluent's tagged field; a partition without
// carries no tag, so the request is a plain Apache Kafka one.
func buildReassignRequest(topic string, assignments []kafka.PartitionAssignment) *kmsg.AlterPartitionAssignmentsRequest {
	req := kmsg.NewPtrAlterPartitionAssignmentsRequest()
	req.TimeoutMillis = adminTimeoutMillis
	// v1+: the broker itself refuses a request that would change the
	// replication factor. Ignored by brokers that only speak v0.
	req.AllowReplicationFactorChange = false

	rt := kmsg.NewAlterPartitionAssignmentsRequestTopic()
	rt.Topic = topic
	for _, a := range assignments {
		rp := kmsg.NewAlterPartitionAssignmentsRequestTopicPartition()
		rp.Partition = a.Partition
		rp.Replicas = slices.Clone(a.Replicas)
		if len(a.Observers) > 0 {
			rp.UnknownTags.Set(observersTag, encodeObservers(a.Observers))
		}
		rt.Partitions = append(rt.Partitions, rp)
	}
	req.Topics = append(req.Topics, rt)
	return req
}

// ReassignPartitions submits the assignments in one request and returns an
// error naming every partition the broker rejected.
func (c *Client) ReassignPartitions(ctx context.Context, topic string, assignments []kafka.PartitionAssignment) error {
	if len(assignments) == 0 {
		return nil
	}
	resp, err := buildReassignRequest(topic, assignments).RequestWith(ctx, c.kgo)
	if err != nil {
		return fmt.Errorf("reassigning partitions of topic %q: %w", topic, err)
	}
	return reassignErrFromResponse(topic, assignments, resp)
}

// reassignErrFromResponse turns a reassignment response into an error naming
// every partition that was rejected. A requested partition the response does
// not mention is an error too: the broker answers for each partition it was
// asked about, so silence is not an acceptance.
func reassignErrFromResponse(topic string, assignments []kafka.PartitionAssignment, resp *kmsg.AlterPartitionAssignmentsResponse) error {
	if err := kerr.ErrorForCode(resp.ErrorCode); err != nil {
		return fmt.Errorf("reassigning partitions of topic %q: %w%s", topic, err, detail(resp.ErrorMessage))
	}
	answered := map[int32]bool{}
	var errs []error
	for _, t := range resp.Topics {
		if t.Topic != topic {
			continue
		}
		for _, p := range t.Partitions {
			answered[p.Partition] = true
			if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
				errs = append(errs, fmt.Errorf("topic %q partition %d: %w%s", topic, p.Partition, err, detail(p.ErrorMessage)))
			}
		}
	}
	for _, a := range assignments {
		if !answered[a.Partition] {
			errs = append(errs, fmt.Errorf("topic %q partition %d: missing from the reassignment response", topic, a.Partition))
		}
	}
	return errors.Join(errs...)
}

func detail(msg *string) string {
	if msg == nil || *msg == "" {
		return ""
	}
	return " (" + *msg + ")"
}

// buildElectRequest builds a preferred-leader election for the partitions.
func buildElectRequest(topic string, partitions []int32) *kmsg.ElectLeadersRequest {
	req := kmsg.NewPtrElectLeadersRequest()
	req.ElectionType = 0 // preferred replica; 1 is an unclean election
	req.TimeoutMillis = adminTimeoutMillis
	rt := kmsg.NewElectLeadersRequestTopic()
	rt.Topic = topic
	rt.Partitions = slices.Clone(partitions)
	req.Topics = append(req.Topics, rt)
	return req
}

// ElectPreferredLeaders runs a preferred-leader election for the partitions.
// ELECTION_NOT_NEEDED (the preferred replica already leads) is success.
//
// The request is sent directly rather than through kadm.ElectLeaders, which
// drops every top-level error that is not an authorization failure: a timed
// out election would come back as an empty, error-free result.
func (c *Client) ElectPreferredLeaders(ctx context.Context, topic string, partitions []int32) error {
	if len(partitions) == 0 {
		return nil
	}
	resp, err := buildElectRequest(topic, partitions).RequestWith(ctx, c.kgo)
	if err != nil {
		return fmt.Errorf("electing preferred leaders of topic %q: %w", topic, err)
	}
	return electionErrFromResponse(topic, partitions, resp)
}

// electionErrFromResponse turns an election response into an error naming
// every partition whose election failed.
//
// A requested partition the response does not mention is an error. For
// explicitly listed partitions the KRaft controller adds a result for every
// one of them, ELECTION_NOT_NEEDED included
// (ReplicationControlManager.electLeaders, Apache Kafka 3.9); it only leaves
// partitions out when the request names none and elects for the whole cluster,
// which this client never does. So silence means the election was not
// attempted, not that it succeeded.
func electionErrFromResponse(topic string, partitions []int32, resp *kmsg.ElectLeadersResponse) error {
	// v0 has no top-level code; it decodes as 0.
	if err := kerr.ErrorForCode(resp.ErrorCode); err != nil {
		return fmt.Errorf("electing preferred leaders of topic %q: %w", topic, err)
	}
	type result struct {
		code int16
		msg  *string
	}
	results := map[int32]result{}
	for _, t := range resp.Topics {
		if t.Topic != topic {
			continue
		}
		for _, p := range t.Partitions {
			results[p.Partition] = result{p.ErrorCode, p.ErrorMessage}
		}
	}
	var errs []error
	for _, p := range partitions {
		r, ok := results[p]
		if !ok {
			errs = append(errs, fmt.Errorf("topic %q partition %d: missing from the election response", topic, p))
			continue
		}
		err := kerr.ErrorForCode(r.code)
		if err == nil || errors.Is(err, kerr.ElectionNotNeeded) {
			continue
		}
		errs = append(errs, fmt.Errorf("topic %q partition %d: %w%s", topic, p, err, detail(r.msg)))
	}
	return errors.Join(errs...)
}

// buildListReassignmentsRequest builds a request for every reassignment on
// the cluster. Topics must stay nil: that is null on the wire. An empty,
// non-nil slice asks about no topic at all, and the broker's empty answer
// would then read as "nothing in flight".
func buildListReassignmentsRequest() *kmsg.ListPartitionReassignmentsRequest {
	req := kmsg.NewPtrListPartitionReassignmentsRequest()
	req.TimeoutMillis = adminTimeoutMillis
	req.Topics = nil
	return req
}

// HasReassignmentInFlight reports whether any partition of the topic is being
// reassigned. It asks for every reassignment on the cluster (null topics) and
// looks for the topic in the answer.
//
// The request is sent directly: kadm.ListPartitionReassignments returns an
// empty result without contacting the broker when it is given no topics, so
// it cannot express "list everything".
func (c *Client) HasReassignmentInFlight(ctx context.Context, topic string) (bool, error) {
	resp, err := buildListReassignmentsRequest().RequestWith(ctx, c.kgo)
	if err != nil {
		return false, fmt.Errorf("listing partition reassignments: %w", err)
	}
	return inFlightFromResponse(topic, resp)
}

// TopicsWithReassignmentInFlight returns every topic with a partition being
// reassigned, from the same cluster-wide request as HasReassignmentInFlight.
func (c *Client) TopicsWithReassignmentInFlight(ctx context.Context) (map[string]bool, error) {
	resp, err := buildListReassignmentsRequest().RequestWith(ctx, c.kgo)
	if err != nil {
		return nil, fmt.Errorf("listing partition reassignments: %w", err)
	}
	return inFlightTopicsFromResponse(resp)
}

// inFlightTopicsFromResponse returns the topics the response lists with at
// least one partition being reassigned.
func inFlightTopicsFromResponse(resp *kmsg.ListPartitionReassignmentsResponse) (map[string]bool, error) {
	if err := kerr.ErrorForCode(resp.ErrorCode); err != nil {
		return nil, fmt.Errorf("listing partition reassignments: %w%s", err, detail(resp.ErrorMessage))
	}
	out := map[string]bool{}
	for _, t := range resp.Topics {
		if len(t.Partitions) > 0 {
			out[t.Topic] = true
		}
	}
	return out, nil
}

// inFlightFromResponse reports whether the response lists the topic with at
// least one partition being reassigned.
func inFlightFromResponse(topic string, resp *kmsg.ListPartitionReassignmentsResponse) (bool, error) {
	topics, err := inFlightTopicsFromResponse(resp)
	if err != nil {
		return false, err
	}
	return topics[topic], nil
}
