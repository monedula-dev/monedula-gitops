package leaderdist

import (
	"context"
	"fmt"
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
)

// Result describes what Correct found and did.
type Result struct {
	Outcome string
	// Reason is the skip reason when Outcome is Skipped.
	Reason string
	// Detail explains a Skipped or Deferred outcome.
	Detail string
	Before Assessment
	After  Assessment
	// Moved lists the partitions whose replica order was changed.
	Moved []int32
	// ElectionError is set when the reorder succeeded but the election did
	// not. The reorder holds; the broker's automatic leader rebalancing
	// finishes the job once the replica is eligible.
	ElectionError string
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

// observe reads everything the planner needs.
func observe(ctx context.Context, adm Admin, topic string, racks []string) (Input, error) {
	in := Input{Racks: racks}
	var err error
	if in.BrokerRacks, err = adm.BrokerRacks(ctx); err != nil {
		return in, err
	}
	if in.Partitions, err = adm.TopicLayout(ctx, topic); err != nil {
		return in, err
	}
	if in.BrokerLeaders, err = adm.LeaderCounts(ctx); err != nil {
		return in, err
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

// Correct spreads the preferred leaders of topic across racks and elects
// them. It only ever reorders replicas within a partition.
//
// An error means nothing useful was done (the layout could not be read, or the
// broker rejected the reorder). A failed election after a successful reorder
// is reported in Result.ElectionError instead.
func Correct(ctx context.Context, adm Admin, topic string, racks []string, opt Options) (Result, error) {
	opt = opt.withDefaults()

	var in Input
	var err error
	for attempt := 1; ; attempt++ {
		in, err = observe(ctx, adm, topic, racks)
		if err == nil {
			err = settled(in, opt.MinPartitions)
		}
		if err == nil {
			break
		}
		if attempt >= opt.Attempts {
			return Result{}, fmt.Errorf("reading the layout of topic %q: %w", topic, err)
		}
		if serr := opt.Sleep(ctx, opt.Backoff); serr != nil {
			return Result{}, serr
		}
	}

	before := Assess(in)
	res := Result{Before: before, After: before}
	if before.SkipReason != "" {
		res.Outcome, res.Reason, res.Detail = OutcomeSkipped, before.SkipReason, before.SkipDetail
		return res, nil
	}

	busy, err := adm.HasReassignmentInFlight(ctx, topic)
	if err != nil {
		return res, fmt.Errorf("checking reassignments of topic %q: %w", topic, err)
	}
	if busy {
		res.Outcome, res.Detail = OutcomeDeferred, "a partition reassignment is in flight"
		return res, nil
	}

	plan := Plan(in)
	res.Outcome = OutcomeBalanced
	if len(plan) > 0 {
		if err := adm.ReassignPartitions(ctx, topic, plan); err != nil {
			return res, fmt.Errorf("reordering replicas of topic %q: %w", topic, err)
		}
		res.Outcome = OutcomeCorrected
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
		after, err := observe(ctx, adm, topic, racks)
		if err != nil {
			return res, fmt.Errorf("re-reading the layout of topic %q: %w", topic, err)
		}
		res.After = Assess(after)
	}
	return res, nil
}
