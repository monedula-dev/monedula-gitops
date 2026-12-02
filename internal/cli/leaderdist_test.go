package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/monedula-dev/monedula-gitops/internal/api/v1alpha1"
	"github.com/monedula-dev/monedula-gitops/internal/executor"
	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	"github.com/monedula-dev/monedula-gitops/internal/kafka/mock"
	"github.com/monedula-dev/monedula-gitops/internal/leaderdist"
	"github.com/monedula-dev/monedula-gitops/internal/operations"
	"github.com/monedula-dev/monedula-gitops/internal/pipeline"
)

const ldConstraint = `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"dc1"}},{"count":1,"constraints":{"rack":"dc2"}}],"observers":[]}`

func ldPlan(racks []string, topics ...*v1alpha1.KafkaTopic) *pipeline.Plan {
	cl := &v1alpha1.KafkaCluster{ObjectMeta: metav1.ObjectMeta{Name: "racked"}}
	cl.Spec.Defaults = &v1alpha1.ClusterDefaults{ReplicaPlacement: &v1alpha1.ReplicaPlacement{
		Constraints: v1alpha1.ReplicaPlacementBrokerDefault,
	}}
	if racks != nil {
		cl.Spec.Defaults.ReplicaPlacement.LeaderDistribution = &v1alpha1.LeaderDistribution{Racks: racks}
	}
	return &pipeline.Plan{
		Clusters:        map[string]*v1alpha1.KafkaCluster{"racked": cl},
		SelectedCluster: "racked",
		Topics:          topics,
	}
}

func ldTopic(name string) *v1alpha1.KafkaTopic {
	return &v1alpha1.KafkaTopic{ObjectMeta: metav1.ObjectMeta{Name: name}}
}

// ldMock seeds each topic with two partitions, both preferring dc1.
func ldMock(topics ...string) *mock.Client {
	var states []kafka.TopicState
	for _, topic := range topics {
		states = append(states, kafka.TopicState{Name: topic, Partitions: 2,
			Config: map[string]string{leaderdist.ConstraintKey: ldConstraint}})
	}
	c := mock.New(states, nil)
	c.SetBrokerRacks(map[int32]string{1: "dc1", 2: "dc2"})
	for _, topic := range topics {
		c.SetTopicLayout(topic, []kafka.PartitionLayout{
			{Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}},
			{Partition: 1, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}},
		})
	}
	return c
}

// ldBalance makes the topic's two partitions prefer one rack each.
func ldBalance(c *mock.Client, topic string) {
	c.SetTopicLayout(topic, []kafka.PartitionLayout{
		{Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}},
		{Partition: 1, Leader: 2, Replicas: []int32{2, 1}, ISR: []int32{1, 2}},
	})
}

func ldResult(action operations.Action, status executor.Status, topic string, partitions int) executor.Result {
	op := operations.New(action)
	op.Target, op.Name, op.Partitions = topic, topic, partitions
	return executor.Result{Results: []executor.OpResult{{Op: op, Status: status}}}
}

func ldResults(rs ...executor.Result) executor.Result {
	var out executor.Result
	for _, r := range rs {
		out.Results = append(out.Results, r.Results...)
	}
	return out
}

// ldFast makes the pass not wait between attempts, for this test only.
func ldFast(t *testing.T) {
	t.Helper()
	opt, timeout := leaderDistributionOptions, leaderDistributionTimeout
	t.Cleanup(func() { leaderDistributionOptions, leaderDistributionTimeout = opt, timeout })
	leaderDistributionOptions = leaderdist.Options{Attempts: 1}
}

// ldAdmin wraps the mock to count the cluster-wide reads and to misbehave.
type ldAdmin struct {
	*mock.Client
	reads map[string]int
	// hangOn makes the in-flight check of that topic block until the context ends.
	hangOn string
	// panicOn makes the layout read of that topic panic.
	panicOn string
}

func (a *ldAdmin) BrokerRacks(ctx context.Context) (map[int32]string, error) {
	a.reads["BrokerRacks"]++
	return a.Client.BrokerRacks(ctx)
}

func (a *ldAdmin) LeaderCounts(ctx context.Context) (map[int32]int, error) {
	a.reads["LeaderCounts"]++
	return a.Client.LeaderCounts(ctx)
}

func (a *ldAdmin) HasReassignmentInFlight(ctx context.Context, topic string) (bool, error) {
	if topic == a.hangOn {
		<-ctx.Done()
		return false, ctx.Err()
	}
	return a.Client.HasReassignmentInFlight(ctx, topic)
}

func (a *ldAdmin) TopicLayout(ctx context.Context, topic string) ([]kafka.PartitionLayout, error) {
	if topic == a.panicOn {
		panic("index out of range")
	}
	return a.Client.TopicLayout(ctx, topic)
}

func TestApplyCorrectsACreatedTopic(t *testing.T) {
	ldFast(t)
	c := ldMock("orders")
	var out bytes.Buffer
	correctLeaderDistribution(context.Background(), &out, ldPlan([]string{"dc1", "dc2"}, ldTopic("orders")), c,
		ldResult(operations.CreateTopic, executor.Succeeded, "orders", 2))

	assert.Equal(t, "leader distribution: topic orders: corrected 1 partition(s) (dc1=1 dc2=1)\n", out.String())
	assert.Equal(t, []string{"ReassignPartitions orders", "ElectPreferredLeaders orders"}, c.Calls())
}

func TestApplyCorrectsAGrownTopic(t *testing.T) {
	ldFast(t)
	c := ldMock("orders")
	var out bytes.Buffer
	correctLeaderDistribution(context.Background(), &out, ldPlan([]string{"dc1", "dc2"}, ldTopic("orders")), c,
		ldResult(operations.IncreasePartitions, executor.Succeeded, "orders", 2))
	assert.Contains(t, out.String(), "corrected 1 partition(s)")
}

func TestApplyWaitsForThePartitionsItAskedFor(t *testing.T) {
	// The run grew the topic to 4 partitions; metadata still shows the old 2,
	// which happen to be balanced. Without the count the run asked for, the
	// pass would call the topic balanced and leave the new partitions skewed.
	ldFast(t)
	c := ldMock("orders")
	ldBalance(c, "orders")
	var out bytes.Buffer
	correctLeaderDistribution(context.Background(), &out, ldPlan([]string{"dc1", "dc2"}, ldTopic("orders")), c,
		ldResult(operations.IncreasePartitions, executor.Succeeded, "orders", 4))
	assert.Equal(t, "leader distribution: topic orders: failed: reading the layout of topic \"orders\": metadata shows 2 of 4 partition(s)\n", out.String())
	assert.Empty(t, c.Calls())
}

func TestApplyCorrectsATopicOnceWhenTwoOperationsNameIt(t *testing.T) {
	// Created with 2 partitions and grown to 4 in the same result: one line,
	// and the larger count is the one waited for.
	ldFast(t)
	c := ldMock("orders")
	ldBalance(c, "orders")
	var out bytes.Buffer
	correctLeaderDistribution(context.Background(), &out, ldPlan([]string{"dc1", "dc2"}, ldTopic("orders")), c, ldResults(
		ldResult(operations.CreateTopic, executor.Succeeded, "orders", 2),
		ldResult(operations.IncreasePartitions, executor.Succeeded, "orders", 4)))
	assert.Equal(t, 1, strings.Count(out.String(), "\n"), out.String())
	assert.Contains(t, out.String(), "topic orders: failed:")
	assert.Contains(t, out.String(), "2 of 4 partition(s)")
}

func TestApplyCorrectsEveryTopicOfTheRunWithOneClusterRead(t *testing.T) {
	ldFast(t)
	a := &ldAdmin{Client: ldMock("orders", "payments"), reads: map[string]int{}}
	var out bytes.Buffer
	correctLeaderDistribution(context.Background(), &out,
		ldPlan([]string{"dc1", "dc2"}, ldTopic("orders"), ldTopic("payments")), a, ldResults(
			ldResult(operations.CreateTopic, executor.Succeeded, "orders", 2),
			ldResult(operations.CreateTopic, executor.Succeeded, "payments", 2)))
	assert.Equal(t, "leader distribution: topic orders: corrected 1 partition(s) (dc1=1 dc2=1)\n"+
		"leader distribution: topic payments: corrected 1 partition(s) (dc1=1 dc2=1)\n", out.String())
	assert.Equal(t, map[string]int{"BrokerRacks": 1, "LeaderCounts": 1}, a.reads)
}

func TestApplySkipsAClientWithoutPartitionAdmin(t *testing.T) {
	ldFast(t)
	c := ldMock("orders")
	// Only the AdminClient methods are visible through the wrapper.
	plain := struct{ kafka.AdminClient }{c}
	var out bytes.Buffer
	correctLeaderDistribution(context.Background(), &out, ldPlan([]string{"dc1", "dc2"}, ldTopic("orders")), plain,
		ldResult(operations.CreateTopic, executor.Succeeded, "orders", 2))
	assert.Equal(t, "leader distribution: not supported by this Kafka client; skipped\n", out.String())
	assert.Empty(t, c.Calls())
}

func TestApplyReportsADeferredTopic(t *testing.T) {
	ldFast(t)
	c := ldMock("orders")
	c.SetReassignmentInFlight("orders", true)
	var out bytes.Buffer
	correctLeaderDistribution(context.Background(), &out, ldPlan([]string{"dc1", "dc2"}, ldTopic("orders")), c,
		ldResult(operations.CreateTopic, executor.Succeeded, "orders", 2))
	assert.Equal(t, "leader distribution: topic orders: deferred (a partition reassignment is in flight)\n", out.String())
	assert.Empty(t, c.Calls())
}

func TestApplyReportsAFailedElection(t *testing.T) {
	ldFast(t)
	c := ldMock("orders")
	c.FailOn("ElectPreferredLeaders", "orders", errors.New("PREFERRED_LEADER_NOT_AVAILABLE"))
	var out bytes.Buffer
	correctLeaderDistribution(context.Background(), &out, ldPlan([]string{"dc1", "dc2"}, ldTopic("orders")), c,
		ldResult(operations.CreateTopic, executor.Succeeded, "orders", 2))
	assert.Equal(t, "leader distribution: topic orders: corrected 1 partition(s) (dc1=1 dc2=1); "+
		"preferred leader election failed, the broker will retry it: PREFERRED_LEADER_NOT_AVAILABLE\n", out.String())
}

func TestApplyLeaderDistributionStopsAtTheDeadline(t *testing.T) {
	// The first topic hangs. The pass gives up at the deadline, reports that
	// topic as failed and says how many it never got to.
	ldFast(t)
	leaderDistributionTimeout = 50 * time.Millisecond
	a := &ldAdmin{Client: ldMock("orders", "payments", "refunds"), reads: map[string]int{}, hangOn: "orders"}
	var out bytes.Buffer
	done := make(chan struct{})
	go func() {
		defer close(done)
		correctLeaderDistribution(context.Background(), &out,
			ldPlan([]string{"dc1", "dc2"}, ldTopic("orders"), ldTopic("payments"), ldTopic("refunds")), a, ldResults(
				ldResult(operations.CreateTopic, executor.Succeeded, "orders", 2),
				ldResult(operations.CreateTopic, executor.Succeeded, "payments", 2),
				ldResult(operations.CreateTopic, executor.Succeeded, "refunds", 2)))
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the pass did not stop at its deadline")
	}
	assert.Equal(t, "leader distribution: topic orders: failed: checking reassignments of topic \"orders\": context deadline exceeded\n"+
		"leader distribution: failed: the 50ms time limit was reached; 2 topic(s) not attempted\n", out.String())
	assert.Empty(t, a.Calls())
}

func TestApplyLeaderDistributionSurvivesAPanic(t *testing.T) {
	ldFast(t)
	a := &ldAdmin{Client: ldMock("orders"), reads: map[string]int{}, panicOn: "orders"}
	var out bytes.Buffer
	require.NotPanics(t, func() {
		correctLeaderDistribution(context.Background(), &out, ldPlan([]string{"dc1", "dc2"}, ldTopic("orders")), a,
			ldResult(operations.CreateTopic, executor.Succeeded, "orders", 2))
	})
	assert.Equal(t, "leader distribution: failed: panic: index out of range\n", out.String())
}

func TestApplyReportsAFailedClusterRead(t *testing.T) {
	ldFast(t)
	c := ldMock("orders", "payments")
	c.FailOn("LeaderCounts", "", errors.New("REQUEST_TIMED_OUT"))
	var out bytes.Buffer
	correctLeaderDistribution(context.Background(), &out,
		ldPlan([]string{"dc1", "dc2"}, ldTopic("orders"), ldTopic("payments")), c, ldResults(
			ldResult(operations.CreateTopic, executor.Succeeded, "orders", 2),
			ldResult(operations.CreateTopic, executor.Succeeded, "payments", 2)))
	assert.Equal(t, "leader distribution: failed: reading leader counts: REQUEST_TIMED_OUT; 2 topic(s) not attempted\n", out.String())
	assert.Empty(t, c.Calls())
}

func TestApplyLeavesOtherTopicsAlone(t *testing.T) {
	tests := []struct {
		name string
		plan *pipeline.Plan
		res  executor.Result
	}{
		{"cluster declares no racks", ldPlan(nil, ldTopic("orders")),
			ldResult(operations.CreateTopic, executor.Succeeded, "orders", 2)},
		{"only a config change", ldPlan([]string{"dc1", "dc2"}, ldTopic("orders")),
			ldResult(operations.UpdateTopicConfig, executor.Succeeded, "orders", 0)},
		{"the create failed", ldPlan([]string{"dc1", "dc2"}, ldTopic("orders")),
			ldResult(operations.CreateTopic, executor.Failed, "orders", 2)},
		{"report-only mode", ldPlan([]string{"dc1", "dc2"}, ldTopic("orders")),
			ldResult(operations.CreateTopic, executor.ReportOnly, "orders", 2)},
		{"the grow awaits approval", ldPlan([]string{"dc1", "dc2"}, ldTopic("orders")),
			ldResult(operations.IncreasePartitions, executor.Blocked, "orders", 4)},
		{"the create was skipped", ldPlan([]string{"dc1", "dc2"}, ldTopic("orders")),
			ldResult(operations.CreateTopic, executor.Skipped, "orders", 2)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ldFast(t)
			c := ldMock("orders")
			var out bytes.Buffer
			correctLeaderDistribution(context.Background(), &out, tc.plan, c, tc.res)
			assert.Empty(t, out.String())
			assert.Empty(t, c.Calls())
		})
	}
}

func TestApplyHonorsTheTopicOptOut(t *testing.T) {
	no := false
	tp := ldTopic("orders")
	tp.Spec.LeaderDistribution = &v1alpha1.TopicLeaderDistribution{Enabled: &no}
	ldFast(t)
	c := ldMock("orders")
	var out bytes.Buffer
	correctLeaderDistribution(context.Background(), &out, ldPlan([]string{"dc1", "dc2"}, tp), c,
		ldResult(operations.CreateTopic, executor.Succeeded, "orders", 2))
	assert.Empty(t, out.String())
	assert.Empty(t, c.Calls())
}

func TestApplyReportsSkipAndFailure(t *testing.T) {
	ldFast(t)
	// No constraint on the topic: skipped, with the reason.
	c := mock.New([]kafka.TopicState{{Name: "orders", Partitions: 1}}, nil)
	c.SetBrokerRacks(map[int32]string{1: "dc1", 2: "dc2"})
	c.SetTopicLayout("orders", []kafka.PartitionLayout{{Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}}})
	var out bytes.Buffer
	correctLeaderDistribution(context.Background(), &out, ldPlan([]string{"dc1", "dc2"}, ldTopic("orders")), c,
		ldResult(operations.CreateTopic, executor.Succeeded, "orders", 1))
	assert.Contains(t, out.String(), "leader distribution: topic orders: skipped (NoPlacementConstraint")

	// The layout cannot be read: reported as a failure, no panic.
	out.Reset()
	correctLeaderDistribution(context.Background(), &out, ldPlan([]string{"dc1", "dc2"}, ldTopic("ghost")), mock.New(nil, nil),
		ldResult(operations.CreateTopic, executor.Succeeded, "ghost", 1))
	assert.Contains(t, out.String(), "leader distribution: topic ghost: failed:")
}

func TestDescribeLeaderResultAfterAFailedReread(t *testing.T) {
	// The reorder went through but the layout could not be read back: the
	// counts on hand are the ones from before, so they are not printed.
	before := leaderdist.Assessment{PreferredByRack: map[string]int{"dc1": 2, "dc2": 0}}
	got := describeLeaderResult(leaderdist.Result{Outcome: leaderdist.OutcomeCorrected, Moved: []int32{0},
		Before: before, After: before, RereadError: "REQUEST_TIMED_OUT"}, []string{"dc1", "dc2"})
	assert.Equal(t, "corrected 1 partition(s); the new layout could not be read back: REQUEST_TIMED_OUT", got)

	// Only an election ran: the preferred leaders are as they were.
	balanced := leaderdist.Assessment{PreferredByRack: map[string]int{"dc1": 1, "dc2": 1}}
	got = describeLeaderResult(leaderdist.Result{Outcome: leaderdist.OutcomeBalanced,
		Before: balanced, After: balanced, RereadError: "REQUEST_TIMED_OUT"}, []string{"dc1", "dc2"})
	assert.Equal(t, "balanced (dc1=1 dc2=1); the new layout could not be read back: REQUEST_TIMED_OUT", got)
}

// A leader-distribution failure never fails apply (design invariant 4). The
// seeded mock has no partition layouts, so the pass that follows the create
// fails; the result must still be rendered, intact, with exit status 0.
func TestApplyCommandSucceedsWhenLeaderDistributionFails(t *testing.T) {
	ldFast(t)
	stdout, stderr, err := runSplit(t, "apply", "-f", "testdata/leaderdist",
		"--cluster-config-file", "testdata/clusters/racked-cluster.yaml", "-o", "json")
	require.NoError(t, err)

	var doc struct {
		Kind    string
		Summary map[string]int
		Results []struct{ Action, Target, Status string }
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &doc), "stdout must be the JSON result and nothing else: %q", stdout)
	assert.Equal(t, "ApplyResult", doc.Kind)
	assert.Equal(t, map[string]int{"Succeeded": 1}, doc.Summary)
	require.Len(t, doc.Results, 1)
	assert.Equal(t, "CreateTopic", doc.Results[0].Action)
	assert.Equal(t, "orders", doc.Results[0].Target)
	assert.Equal(t, "Succeeded", doc.Results[0].Status)

	assert.Equal(t, "leader distribution: topic orders: failed: reading the layout of topic \"orders\": topic \"orders\": UNKNOWN_TOPIC_OR_PARTITION\n", stderr)
}

// The result is written before the leader-distribution pass starts, so a pass
// that hangs or dies cannot lose it.
func TestApplyCommandRendersTheResultBeforeLeaderDistribution(t *testing.T) {
	ldFast(t)
	out, err := run(t, "apply", "-f", "testdata/leaderdist",
		"--cluster-config-file", "testdata/clusters/racked-cluster.yaml")
	require.NoError(t, err)
	result, pass := strings.Index(out, "CreateTopic"), strings.Index(out, "leader distribution:")
	require.GreaterOrEqual(t, result, 0, out)
	require.GreaterOrEqual(t, pass, 0, out)
	assert.Less(t, result, pass, "the apply result comes first:\n%s", out)
}
