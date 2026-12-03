package leaderdist

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
)

// Admin is what Correct needs from a Kafka client: the partition seam plus
// topic config reads. The franz client and the mock both satisfy it.
type Admin interface {
	kafka.PartitionAdmin
	DescribeTopicConfigs(ctx context.Context, topic string) ([]kafka.ConfigEntry, error)
}

// Outcomes of Correct.
const (
	OutcomeBalanced  = "Balanced"
	OutcomeCorrected = "Corrected"
	OutcomeSkipped   = "Skipped"
	OutcomeDeferred  = "Deferred"
	OutcomeFailed    = "Failed"
)

// Result describes what Correct found and did.
type Result struct {
	Outcome string
	// Reason is the skip reason when Outcome is Skipped.
	Reason string
	// Detail explains a Skipped or Deferred outcome.
	Detail string
	// Before is zero when the outcome was decided before the layout was read.
	Before Assessment
	// After is the assessment of the layout read back after a change. It
	// equals Before when nothing was changed or RereadError is set.
	After Assessment
	// Moved lists the partitions whose replica order was changed.
	Moved []int32
	// ElectionError is set when the reorder succeeded but the election did
	// not. The reorder holds; the broker's automatic leader rebalancing
	// finishes the job once the replica is eligible.
	ElectionError string
	// RereadError is set when the topic was changed but its layout could not
	// be read back afterwards.
	RereadError string
}

// Options tunes Correct. The zero value is ready to use.
type Options struct {
	// MinPartitions makes Correct wait until metadata shows at least this many
	// partitions. Callers that just created or grew the topic set it, because
	// metadata lags the controller for a moment.
	MinPartitions int
	// Attempts bounds the metadata wait and the election retries. Default 5.
	Attempts int
	// Backoff is the pause between attempts. Default one second.
	Backoff time.Duration
	// Sleep replaces the pause in tests.
	Sleep func(ctx context.Context, d time.Duration) error
	// Cluster is the cluster-wide state, read once by a caller that corrects
	// several topics in one pass. When nil, Correct reads it itself. When set,
	// Correct reads nothing cluster-wide and, once a reorder is accepted,
	// moves Cluster.BrokerLeaders as its plan did, so the next topic is
	// planned on them.
	Cluster *ClusterState
}

// ClusterState is what Correct needs to know about the cluster rather than
// about one topic.
type ClusterState struct {
	// BrokerRacks is broker id -> rack.
	BrokerRacks map[int32]string
	// BrokerLeaders is broker id -> partitions led cluster-wide.
	BrokerLeaders map[int32]int
}

// ReadClusterState reads the broker racks and the cluster-wide leader counts.
// The latter lists every topic, which is why a pass does it once.
func ReadClusterState(ctx context.Context, adm kafka.PartitionAdmin) (*ClusterState, error) {
	var s ClusterState
	var err error
	if s.BrokerRacks, err = adm.BrokerRacks(ctx); err != nil {
		return nil, fmt.Errorf("reading broker racks: %w", err)
	}
	if s.BrokerLeaders, err = adm.LeaderCounts(ctx); err != nil {
		return nil, fmt.Errorf("reading leader counts: %w", err)
	}
	if s.BrokerLeaders == nil {
		s.BrokerLeaders = map[int32]int{}
	}
	return &s, nil
}

func (o Options) withDefaults() Options {
	if o.Attempts <= 0 {
		o.Attempts = 5
	}
	if o.Backoff <= 0 {
		o.Backoff = time.Second
	}
	if o.Sleep == nil {
		o.Sleep = func(ctx context.Context, d time.Duration) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(d):
				return nil
			}
		}
	}
	return o
}

// observeTopic reads everything the planner needs. The cluster-wide part
// comes from cluster when the caller supplied it; otherwise the broker racks
// are read, and the leader counts too when withLeaders is set.
//
// constraint is the topic's placement constraint when the caller already
// holds it; nil makes observeTopic read the topic's config.
func observeTopic(ctx context.Context, adm Admin, topic string, racks []string, cluster *ClusterState, withLeaders bool, constraint *string) (Input, error) {
	in := Input{Racks: racks}
	var err error
	if cluster != nil {
		in.BrokerRacks, in.BrokerLeaders = cluster.BrokerRacks, cluster.BrokerLeaders
	} else if in.BrokerRacks, err = adm.BrokerRacks(ctx); err != nil {
		return in, err
	}
	if in.Partitions, err = adm.TopicLayout(ctx, topic); err != nil {
		return in, err
	}
	if cluster == nil && withLeaders {
		if in.BrokerLeaders, err = adm.LeaderCounts(ctx); err != nil {
			return in, err
		}
	}
	if constraint != nil {
		in.Constraint = *constraint
		return in, nil
	}
	entries, err := adm.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		return in, err
	}
	for _, e := range entries {
		if e.Name == ConstraintKey {
			in.Constraint = e.Value
		}
	}
	return in, nil
}

// settled reports whether the layout is complete enough to plan on.
func settled(in Input, minPartitions int) error {
	if len(in.Partitions) < minPartitions {
		return fmt.Errorf("metadata shows %d of %d partition(s)", len(in.Partitions), minPartitions)
	}
	if len(in.Partitions) == 0 {
		return fmt.Errorf("metadata shows no partitions")
	}
	for _, p := range in.Partitions {
		if len(p.Replicas) == 0 {
			return fmt.Errorf("partition %d has no replicas yet", p.Partition)
		}
	}
	return nil
}

// moveLeaders counts each planned move in leaders, the way the planner counts
// it: one leader less for the old first replica, one more for the new.
func moveLeaders(leaders map[int32]int, before []kafka.PartitionLayout, plan []kafka.PartitionAssignment) {
	for _, a := range plan {
		for _, p := range before {
			if p.Partition != a.Partition {
				continue
			}
			if leaders[p.Replicas[0]] > 0 {
				leaders[p.Replicas[0]]--
			}
			leaders[a.Replicas[0]]++
		}
	}
}

// InFlightDetail explains a Deferred outcome. It is the text a dry run and a
// real run both show for a topic with a reassignment in flight.
const InFlightDetail = "a partition reassignment is in flight"

// Correct spreads the preferred leaders of topic across racks and elects
// them. It only ever reorders replicas within a partition.
//
// A non-nil error comes with Outcome Failed and means Correct changed nothing
// on the broker, with one exception: a rejected reorder. The broker applies a
// reassignment request partition by partition, so when it rejects some
// partitions the others may already be reordered. Correct does not undo that;
// the next run plans from whatever the layout then is.
//
// Once the reorder is accepted Correct returns a nil error whatever follows. A
// failed election is reported in Result.ElectionError and a failed read of
// the new layout in Result.RereadError.
//
// A reassignment in flight defers the topic, whoever started it: the layout
// read alongside it may be a transient one. The check is made before the
// layout is read and again right before the reorder is submitted.
func Correct(ctx context.Context, adm Admin, topic string, racks []string, opt Options) (Result, error) {
	opt = opt.withDefaults()
	if opt.Cluster != nil && opt.Cluster.BrokerLeaders == nil {
		opt.Cluster.BrokerLeaders = map[int32]int{}
	}
	failed := func(res Result, err error) (Result, error) {
		res.Outcome = OutcomeFailed
		return res, err
	}

	busy, err := adm.HasReassignmentInFlight(ctx, topic)
	if err != nil {
		return failed(Result{}, fmt.Errorf("checking reassignments of topic %q: %w", topic, err))
	}
	if busy {
		return Result{Outcome: OutcomeDeferred, Detail: InFlightDetail}, nil
	}

	var in Input
	for attempt := 1; ; attempt++ {
		in, err = observeTopic(ctx, adm, topic, racks, opt.Cluster, true, nil)
		if err == nil {
			err = settled(in, opt.MinPartitions)
		}
		if err == nil {
			break
		}
		if attempt >= opt.Attempts {
			return failed(Result{}, fmt.Errorf("reading the layout of topic %q: %w", topic, err))
		}
		if serr := opt.Sleep(ctx, opt.Backoff); serr != nil {
			return failed(Result{}, serr)
		}
	}

	before := Assess(in)
	res := Result{Before: before, After: before}
	if before.SkipReason != "" {
		res.Outcome, res.Reason, res.Detail = OutcomeSkipped, before.SkipReason, before.SkipDetail
		return res, nil
	}

	plan := Plan(in)
	if len(plan) == 0 {
		res.Outcome = OutcomeBalanced
	} else {
		// Again, as late as possible: a reassignment that started since the
		// first check makes the layout the plan was built on stale.
		busy, err := adm.HasReassignmentInFlight(ctx, topic)
		if err != nil {
			return failed(res, fmt.Errorf("checking reassignments of topic %q: %w", topic, err))
		}
		if busy {
			res.Outcome, res.Detail = OutcomeDeferred, InFlightDetail+"; it started while the layout was being read"
			return res, nil
		}
		if err := adm.ReassignPartitions(ctx, topic, plan); err != nil {
			return failed(res, fmt.Errorf("reordering replicas of topic %q: %w", topic, err))
		}
		res.Outcome = OutcomeCorrected
		if opt.Cluster != nil {
			moveLeaders(opt.Cluster.BrokerLeaders, in.Partitions, plan)
		}
	}

	// Elect wherever the leader is not the preferred replica: every reordered
	// partition, and any partition that had already drifted.
	planned := map[int32]bool{}
	for _, a := range plan {
		planned[a.Partition] = true
		res.Moved = append(res.Moved, a.Partition)
	}
	var elect []int32
	for _, p := range in.Partitions {
		if planned[p.Partition] || p.Leader != p.Replicas[0] {
			elect = append(elect, p.Partition)
		}
	}
	if len(elect) > 0 {
		// No in-flight check on the election-only path: an election moves no data.
		var electErr error
		for attempt := 1; ; attempt++ {
			if electErr = adm.ElectPreferredLeaders(ctx, topic, elect); electErr == nil || attempt >= opt.Attempts {
				break
			}
			if serr := opt.Sleep(ctx, opt.Backoff); serr != nil {
				electErr = serr
				break
			}
		}
		if electErr != nil {
			res.ElectionError = electErr.Error()
		}
	}

	if len(plan) > 0 || len(elect) > 0 {
		// Only the layout can have changed; racks and constraint are reused.
		// The controller has the new layout, but the read goes to any broker
		// and that broker's metadata may lag for a moment, so read until the
		// change shows. A layout that still has the old replica order is never
		// reported as the outcome.
		wantLeaders := res.ElectionError == ""
		for attempt := 1; ; attempt++ {
			layout, err := adm.TopicLayout(ctx, topic)
			if err != nil {
				// The broker asked may not know the topic yet, or the read
				// may fail for a moment; only a read that keeps failing is
				// reported.
				res.RereadError = err.Error()
				if attempt >= opt.Attempts {
					break
				}
				if serr := opt.Sleep(ctx, opt.Backoff); serr != nil {
					break
				}
				res.RereadError = ""
				continue
			}
			reordered, led := applied(layout, plan, elect)
			if reordered && (led || !wantLeaders || attempt >= opt.Attempts) {
				in.Partitions = layout
				res.After = Assess(in)
				break
			}
			if attempt >= opt.Attempts {
				res.RereadError = "the new replica order is not visible in metadata yet"
				break
			}
			if serr := opt.Sleep(ctx, opt.Backoff); serr != nil {
				res.RereadError = serr.Error()
				break
			}
		}
	}
	return res, nil
}

// applied reports whether layout shows the planned replica orders, and whether
// every partition in elect is led by its preferred replica.
func applied(layout []kafka.PartitionLayout, plan []kafka.PartitionAssignment, elect []int32) (reordered, led bool) {
	byID := make(map[int32]kafka.PartitionLayout, len(layout))
	for _, p := range layout {
		byID[p.Partition] = p
	}
	reordered, led = true, true
	for _, a := range plan {
		if p, ok := byID[a.Partition]; !ok || !slices.Equal(p.Replicas, a.Replicas) {
			reordered = false
		}
	}
	for _, id := range elect {
		if p, ok := byID[id]; !ok || len(p.Replicas) == 0 || p.Leader != p.Replicas[0] {
			led = false
		}
	}
	return reordered, led
}
