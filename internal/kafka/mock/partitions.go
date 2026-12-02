package mock

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
)

// SetBrokerRacks seeds broker id -> rack.
func (c *Client) SetBrokerRacks(racks map[int32]string) { c.racks = maps.Clone(racks) }

// SetTopicLayout seeds the partition layout of a topic.
func (c *Client) SetTopicLayout(topic string, layout []kafka.PartitionLayout) {
	if c.layouts == nil {
		c.layouts = map[string][]kafka.PartitionLayout{}
	}
	c.layouts[topic] = cloneLayout(layout)
}

// SetReassignmentInFlight marks a topic as having a reassignment in flight.
func (c *Client) SetReassignmentInFlight(topic string, v bool) {
	if c.inFlight == nil {
		c.inFlight = map[string]bool{}
	}
	c.inFlight[topic] = v
}

func cloneLayout(in []kafka.PartitionLayout) []kafka.PartitionLayout {
	out := make([]kafka.PartitionLayout, len(in))
	for i, p := range in {
		out[i] = p
		out[i].Replicas = slices.Clone(p.Replicas)
		out[i].ISR = slices.Clone(p.ISR)
		out[i].Observers = slices.Clone(p.Observers)
	}
	return out
}

// BrokerRacks returns a copy of the seeded racks.
func (c *Client) BrokerRacks(_ context.Context) (map[int32]string, error) {
	if err := c.failures[failKey("BrokerRacks", "")]; err != nil {
		return nil, err
	}
	return maps.Clone(c.racks), nil
}

// TopicLayout returns a copy of the topic's layout. A topic with no seeded
// layout is an error, as a missing topic is on a real broker.
func (c *Client) TopicLayout(_ context.Context, topic string) ([]kafka.PartitionLayout, error) {
	if err := c.failures[failKey("TopicLayout", topic)]; err != nil {
		return nil, err
	}
	l, ok := c.layouts[topic]
	if !ok {
		return nil, fmt.Errorf("topic %q: UNKNOWN_TOPIC_OR_PARTITION", topic)
	}
	return cloneLayout(l), nil
}

// LeaderCounts counts leaders over every seeded layout.
func (c *Client) LeaderCounts(_ context.Context) (map[int32]int, error) {
	if err := c.failures[failKey("LeaderCounts", "")]; err != nil {
		return nil, err
	}
	out := map[int32]int{}
	for _, l := range c.layouts {
		for _, p := range l {
			if p.Leader >= 0 {
				out[p.Leader]++
			}
		}
	}
	return out, nil
}

func sameSet(a, b []int32) bool {
	x, y := slices.Clone(a), slices.Clone(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(x, y)
}

// ReassignPartitions applies the new replica order. It rejects what the broker
// rejects: a changed replica set, and observers that are missing or not the
// trailing entries when the partition has observers. It is stricter than the
// broker in one respect: the observers must be the same replicas as before.
// The broker accepts a request that swaps the roles of two replicas; no caller
// may send one, so here it fails.
func (c *Client) ReassignPartitions(_ context.Context, topic string, assignments []kafka.PartitionAssignment) error {
	if err := c.record("ReassignPartitions " + topic); err != nil {
		return err
	}
	l, ok := c.layouts[topic]
	if !ok {
		return fmt.Errorf("topic %q: UNKNOWN_TOPIC_OR_PARTITION", topic)
	}
	next := cloneLayout(l)
	for _, a := range assignments {
		i := slices.IndexFunc(next, func(p kafka.PartitionLayout) bool { return p.Partition == a.Partition })
		if i < 0 {
			return fmt.Errorf("topic %q partition %d: UNKNOWN_TOPIC_OR_PARTITION", topic, a.Partition)
		}
		invalid := fmt.Errorf("topic %q partition %d: INVALID_REPLICA_ASSIGNMENT", topic, a.Partition)
		if !sameSet(next[i].Replicas, a.Replicas) {
			return invalid
		}
		if len(next[i].Observers) > 0 || len(a.Observers) > 0 {
			n := len(a.Observers)
			if !sameSet(next[i].Observers, a.Observers) || n > len(a.Replicas) ||
				!slices.Equal(a.Replicas[len(a.Replicas)-n:], a.Observers) {
				return invalid
			}
		}
		next[i].Replicas = slices.Clone(a.Replicas)
		next[i].Observers = slices.Clone(a.Observers)
	}
	c.layouts[topic] = next
	return nil
}

// ElectPreferredLeaders makes the first replica the leader of each partition.
// An unknown topic or partition is an error and elects nothing.
func (c *Client) ElectPreferredLeaders(_ context.Context, topic string, partitions []int32) error {
	if err := c.record("ElectPreferredLeaders " + topic); err != nil {
		return err
	}
	l, ok := c.layouts[topic]
	if !ok {
		return fmt.Errorf("topic %q: UNKNOWN_TOPIC_OR_PARTITION", topic)
	}
	for _, p := range partitions {
		if !slices.ContainsFunc(l, func(pl kafka.PartitionLayout) bool { return pl.Partition == p }) {
			return fmt.Errorf("topic %q partition %d: UNKNOWN_TOPIC_OR_PARTITION", topic, p)
		}
	}
	for i := range l {
		if slices.Contains(partitions, l[i].Partition) && len(l[i].Replicas) > 0 {
			l[i].Leader = l[i].Replicas[0]
		}
	}
	return nil
}

// HasReassignmentInFlight returns the seeded flag.
func (c *Client) HasReassignmentInFlight(_ context.Context, topic string) (bool, error) {
	if err := c.failures[failKey("HasReassignmentInFlight", topic)]; err != nil {
		return false, err
	}
	return c.inFlight[topic], nil
}

// TopicsWithReassignmentInFlight returns the topics seeded as having a
// reassignment in flight.
func (c *Client) TopicsWithReassignmentInFlight(_ context.Context) (map[string]bool, error) {
	if err := c.failures[failKey("TopicsWithReassignmentInFlight", "")]; err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for t, v := range c.inFlight {
		if v {
			out[t] = true
		}
	}
	return out, nil
}

// SetClusterAlterAllowed sets what CanAlterCluster reports. The default is
// allowed.
func (c *Client) SetClusterAlterAllowed(v bool) { c.alterDenied = !v }

// SetClusterAlterKnown sets whether CanAlterCluster reports that the broker
// answered with authorized operations. The default is known; false makes it
// report unknown, as a broker that withholds them does.
func (c *Client) SetClusterAlterKnown(v bool) { c.alterUnknown = !v }

// CanAlterCluster reports the seeded authorization. FailOn("CanAlterCluster",
// "", err) makes it return err.
func (c *Client) CanAlterCluster(_ context.Context) (allowed, known bool, err error) {
	if err := c.failures[failKey("CanAlterCluster", "")]; err != nil {
		return false, false, err
	}
	if c.alterUnknown {
		return false, false, nil
	}
	return !c.alterDenied, true, nil
}
