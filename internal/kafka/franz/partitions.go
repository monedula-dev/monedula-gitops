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

// reassignTimeoutMillis is the broker-side timeout of a reassignment request.
const reassignTimeoutMillis = 30000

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
	out := map[int32]int{}
	for _, td := range topics {
		if td.Err != nil {
			continue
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
	req.TimeoutMillis = reassignTimeoutMillis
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
	if err := kerr.ErrorForCode(resp.ErrorCode); err != nil {
		return fmt.Errorf("reassigning partitions of topic %q: %w%s", topic, err, detail(resp.ErrorMessage))
	}
	var errs []error
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
				errs = append(errs, fmt.Errorf("topic %q partition %d: %w%s", topic, p.Partition, err, detail(p.ErrorMessage)))
			}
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

// ElectPreferredLeaders runs a preferred-leader election for the partitions.
// ELECTION_NOT_NEEDED (the preferred replica already leads) is success.
func (c *Client) ElectPreferredLeaders(ctx context.Context, topic string, partitions []int32) error {
	if len(partitions) == 0 {
		return nil
	}
	var set kadm.TopicsSet
	for _, p := range partitions {
		set.Add(topic, p)
	}
	results, err := c.adm.ElectLeaders(ctx, kadm.ElectPreferredReplica, set)
	if err != nil {
		return fmt.Errorf("electing preferred leaders of topic %q: %w", topic, err)
	}
	var errs []error
	for _, p := range partitions {
		r, ok := results[topic][p]
		if !ok || r.Err == nil || errors.Is(r.Err, kerr.ElectionNotNeeded) {
			continue
		}
		errs = append(errs, fmt.Errorf("topic %q partition %d: %w", topic, p, r.Err))
	}
	return errors.Join(errs...)
}

// HasReassignmentInFlight reports whether any partition of the topic is being
// reassigned. It lists every reassignment on the cluster and filters, which is
// the form the spike exercised.
func (c *Client) HasReassignmentInFlight(ctx context.Context, topic string) (bool, error) {
	resps, err := c.adm.ListPartitionReassignments(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("listing partition reassignments: %w", err)
	}
	for _, r := range resps.Sorted() {
		if r.Topic == topic {
			return true, nil
		}
	}
	return false, nil
}
