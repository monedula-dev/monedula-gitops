package cli

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/monedula-dev/monedula-gitops/internal/api/v1alpha1"
	"github.com/monedula-dev/monedula-gitops/internal/executor"
	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	kafkamock "github.com/monedula-dev/monedula-gitops/internal/kafka/mock"
	"github.com/monedula-dev/monedula-gitops/internal/leaderdist"
	"github.com/monedula-dev/monedula-gitops/internal/operations"
	"github.com/monedula-dev/monedula-gitops/internal/pipeline"
)

const reportConstraint = `{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":2,"constraints":{"rack":"dc2"}}],"observers":[]}`

func reportPart(id int32, replicas ...int32) kafka.PartitionLayout {
	return kafka.PartitionLayout{Partition: id, Leader: replicas[0], Replicas: replicas, ISR: replicas}
}

// reportFixture: "skewed" has both preferred leaders in dc1, "even" is 1/1,
// "absent" is declared but not live.
func reportFixture() (*pipeline.Plan, *kafkamock.Client, []kafka.TopicState) {
	live := []kafka.TopicState{
		{Name: "skewed", Partitions: 2, Config: map[string]string{leaderdist.ConstraintKey: reportConstraint}},
		{Name: "even", Partitions: 2, Config: map[string]string{leaderdist.ConstraintKey: reportConstraint}},
	}
	k := kafkamock.New(live, nil)
	k.SetBrokerRacks(map[int32]string{1: "dc1", 2: "dc1", 4: "dc2", 5: "dc2"})
	k.SetTopicLayout("skewed", []kafka.PartitionLayout{reportPart(0, 1, 2, 4, 5), reportPart(1, 1, 2, 4, 5)})
	k.SetTopicLayout("even", []kafka.PartitionLayout{reportPart(0, 1, 2, 4, 5), reportPart(1, 4, 5, 1, 2)})

	cl := &v1alpha1.KafkaCluster{}
	cl.Name = "racked"
	cl.Spec.Defaults = &v1alpha1.ClusterDefaults{ReplicaPlacement: &v1alpha1.ReplicaPlacement{
		Constraints:        v1alpha1.ReplicaPlacementBrokerDefault,
		LeaderDistribution: &v1alpha1.LeaderDistribution{Racks: []string{"dc1", "dc2"}},
	}}
	mk := func(name string) *v1alpha1.KafkaTopic {
		t := &v1alpha1.KafkaTopic{}
		t.Name, t.Namespace = name, "default"
		t.Spec.TopicName = name
		return t
	}
	plan := &pipeline.Plan{
		Clusters:        map[string]*v1alpha1.KafkaCluster{"racked": cl},
		SelectedCluster: "racked",
		Topics:          []*v1alpha1.KafkaTopic{mk("skewed"), mk("even"), mk("absent")},
	}
	return plan, k, live
}

func TestLeaderFindingsReportOnlyTheSkewedTopic(t *testing.T) {
	plan, k, live := reportFixture()
	ops := leaderDistributionFindings(context.Background(), plan, k, live, nil)
	require.Len(t, ops, 1)
	op := ops[0]
	assert.Equal(t, operations.LeaderDistributionSkewed, op.Action)
	assert.Equal(t, "KafkaTopic", op.Kind)
	assert.Equal(t, "skewed", op.Name)
	assert.Equal(t, "default", op.Namespace)
	assert.Equal(t, "skewed", op.Target)
	assert.Contains(t, op.Message, "dc1=2 dc2=0")
	assert.Contains(t, op.Message, "1 partition(s) to flip")
	assert.Contains(t, op.Message, "the operator corrects this, while the CLI corrects only topics it creates or grows")
	assert.Empty(t, op.Field, "no field/from/to: the human renderer would print a dangling arrow")
	assert.Empty(t, op.From)
	assert.Empty(t, op.To)
	assert.Empty(t, k.Calls(), "reporting never writes")
}

func TestLeaderFindingsRespectOptOutAndUndeclaredClusters(t *testing.T) {
	plan, k, live := reportFixture()
	no := false
	plan.Topics[0].Spec.LeaderDistribution = &v1alpha1.TopicLeaderDistribution{Enabled: &no}
	assert.Empty(t, leaderDistributionFindings(context.Background(), plan, k, live, nil))

	plan, k, live = reportFixture()
	plan.Clusters["racked"].Spec.Defaults.ReplicaPlacement.LeaderDistribution = nil
	assert.Empty(t, leaderDistributionFindings(context.Background(), plan, k, live, nil))
}

// captureLog swaps the package logger for one writing to the returned buffer.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	old := logger
	buf := &bytes.Buffer{}
	logger = slog.New(slog.NewTextHandler(buf, nil))
	t.Cleanup(func() { logger = old })
	return buf
}

func warnings(buf *bytes.Buffer) int { return strings.Count(buf.String(), "level=WARN") }

// counting counts the reads the report makes. blockLayoutOf makes the layout
// read of one topic wait for the context, like a hung broker.
type counting struct {
	*kafkamock.Client
	reads         map[string]int
	blockLayoutOf string
}

func count(c *kafkamock.Client) *counting { return &counting{Client: c, reads: map[string]int{}} }

func (c *counting) BrokerRacks(ctx context.Context) (map[int32]string, error) {
	c.reads["BrokerRacks"]++
	return c.Client.BrokerRacks(ctx)
}
func (c *counting) LeaderCounts(ctx context.Context) (map[int32]int, error) {
	c.reads["LeaderCounts"]++
	return c.Client.LeaderCounts(ctx)
}
func (c *counting) HasReassignmentInFlight(ctx context.Context, topic string) (bool, error) {
	c.reads["HasReassignmentInFlight"]++
	return c.Client.HasReassignmentInFlight(ctx, topic)
}
func (c *counting) TopicsWithReassignmentInFlight(ctx context.Context) (map[string]bool, error) {
	c.reads["TopicsWithReassignmentInFlight"]++
	return c.Client.TopicsWithReassignmentInFlight(ctx)
}
func (c *counting) DescribeTopicConfigs(ctx context.Context, topic string) ([]kafka.ConfigEntry, error) {
	c.reads["DescribeTopicConfigs"]++
	return c.Client.DescribeTopicConfigs(ctx, topic)
}
func (c *counting) TopicLayout(ctx context.Context, topic string) ([]kafka.PartitionLayout, error) {
	c.reads["TopicLayout"]++
	if topic == c.blockLayoutOf {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return c.Client.TopicLayout(ctx, topic)
}

func TestLeaderFindingsSurviveReadFailures(t *testing.T) {
	plan, k, live := reportFixture()
	k.SetReassignmentInFlight("skewed", true) // transient: not reported
	assert.Empty(t, leaderDistributionFindings(context.Background(), plan, k, live, nil))

	// Every read fails: a mock with no racks and no layouts, and the
	// cluster-wide reads made to fail too.
	for _, method := range []string{"BrokerRacks", "TopicsWithReassignmentInFlight", "TopicLayout"} {
		t.Run(method, func(t *testing.T) {
			plan, k, live := reportFixture()
			if method == "TopicLayout" {
				k.FailOn(method, "skewed", errors.New("REQUEST_TIMED_OUT"))
				k.FailOn(method, "even", errors.New("REQUEST_TIMED_OUT"))
			} else {
				k.FailOn(method, "", errors.New("REQUEST_TIMED_OUT"))
			}
			assert.NotPanics(t, func() {
				assert.Empty(t, leaderDistributionFindings(context.Background(), plan, k, live, nil))
			})
		})
	}

	plan, _, live = reportFixture()
	bare := kafkamock.New(live, nil) // no racks, no layouts
	assert.NotPanics(t, func() {
		assert.Empty(t, leaderDistributionFindings(context.Background(), plan, bare, live, nil))
	})
}

func TestLeaderFindingsReadOnceAndReuseTheLiveConfig(t *testing.T) {
	plan, k, live := reportFixture()
	c := count(k)
	ops := leaderDistributionFindings(context.Background(), plan, c, live, nil)
	require.Len(t, ops, 1)
	// "skewed" and "even" are live and declared; "absent" is not live.
	assert.Equal(t, 1, c.reads["BrokerRacks"])
	assert.Equal(t, 1, c.reads["TopicsWithReassignmentInFlight"])
	assert.Equal(t, 2, c.reads["TopicLayout"])
	assert.Zero(t, c.reads["HasReassignmentInFlight"], "the in-flight read is cluster-wide, once")
	assert.Zero(t, c.reads["DescribeTopicConfigs"], "the live topic already carries the constraint")
	assert.Zero(t, c.reads["LeaderCounts"])
}

func TestLeaderFindingsReadTheConfigWhenTheLiveTopicHasNone(t *testing.T) {
	plan, k, live := reportFixture()
	bare := make([]kafka.TopicState, len(live))
	for i, lt := range live {
		bare[i] = kafka.TopicState{Name: lt.Name, Partitions: lt.Partitions} // a read that carried no config
	}
	c := count(k)
	ops := leaderDistributionFindings(context.Background(), plan, c, bare, nil)
	require.Len(t, ops, 1)
	assert.Equal(t, 2, c.reads["DescribeTopicConfigs"], "falls back to reading it per topic")
}

func TestLeaderFindingsClusterLevelFailureWarnsOnceAndStops(t *testing.T) {
	for _, method := range []string{"BrokerRacks", "TopicsWithReassignmentInFlight"} {
		t.Run(method, func(t *testing.T) {
			buf := captureLog(t)
			plan, k, live := reportFixture()
			k.FailOn(method, "", errors.New("CLUSTER_AUTHORIZATION_FAILED"))
			c := count(k)
			assert.Empty(t, leaderDistributionFindings(context.Background(), plan, c, live, nil))
			assert.Equal(t, 1, warnings(buf), buf.String())
			assert.Zero(t, c.reads["TopicLayout"], "does not go on per topic")
		})
	}
}

func TestLeaderFindingsATopicFailureDoesNotStopTheOthers(t *testing.T) {
	buf := captureLog(t)
	plan, _, live := reportFixture()
	// A second skewed topic after the one that fails.
	live = append(live, kafka.TopicState{Name: "skewed2", Partitions: 2, Config: map[string]string{leaderdist.ConstraintKey: reportConstraint}})
	k := kafkamock.New(live, nil)
	k.SetBrokerRacks(map[int32]string{1: "dc1", 2: "dc1", 4: "dc2", 5: "dc2"})
	k.SetTopicLayout("skewed", []kafka.PartitionLayout{reportPart(0, 1, 2, 4, 5), reportPart(1, 1, 2, 4, 5)})
	k.SetTopicLayout("skewed2", []kafka.PartitionLayout{reportPart(0, 1, 2, 4, 5), reportPart(1, 1, 2, 4, 5)})
	k.SetTopicLayout("even", []kafka.PartitionLayout{reportPart(0, 1, 2, 4, 5), reportPart(1, 4, 5, 1, 2)})
	k.FailOn("TopicLayout", "skewed", errors.New("REQUEST_TIMED_OUT"))
	extra := &v1alpha1.KafkaTopic{}
	extra.Name, extra.Namespace = "skewed2", "default"
	extra.Spec.TopicName = "skewed2"
	plan.Topics = append(plan.Topics, extra)

	ops := leaderDistributionFindings(context.Background(), plan, k, live, nil)
	require.Len(t, ops, 1)
	assert.Equal(t, "skewed2", ops[0].Target)
	assert.Equal(t, 1, warnings(buf), buf.String())
	assert.Contains(t, buf.String(), "topic=skewed ")
}

func TestLeaderFindingsDeadlineReturnsWhatWasGathered(t *testing.T) {
	buf := captureLog(t)
	old := leaderReportTimeout
	leaderReportTimeout = 50 * time.Millisecond
	t.Cleanup(func() { leaderReportTimeout = old })

	plan, k, live := reportFixture()
	c := count(k)
	c.blockLayoutOf = "even" // "skewed" is read first and reported
	start := time.Now()
	ops := leaderDistributionFindings(context.Background(), plan, c, live, nil)
	assert.Less(t, time.Since(start), 5*time.Second)
	require.Len(t, ops, 1)
	assert.Equal(t, "skewed", ops[0].Target)
	assert.Equal(t, 1, warnings(buf), "one warning for the deadline, none for the cut-off topic: %s", buf.String())
	assert.Contains(t, buf.String(), "deadline")
}

func TestLeaderFindingsNeverOutliveAnAlreadyCancelledContext(t *testing.T) {
	buf := captureLog(t)
	plan, k, live := reportFixture()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	assert.Empty(t, leaderDistributionFindings(ctx, plan, count(k), live, nil))
	assert.LessOrEqual(t, warnings(buf), 1)
}

func TestLeaderFindingsSkipTopicsThePlanCreatesOrGrows(t *testing.T) {
	for _, action := range []operations.Action{operations.IncreasePartitions, operations.CreateTopic} {
		t.Run(string(action), func(t *testing.T) {
			plan, k, live := reportFixture()
			grow := operations.New(action)
			grow.Target = "skewed"
			assert.Empty(t, leaderDistributionFindings(context.Background(), plan, k, live, []operations.Operation{grow}),
				"apply corrects this topic itself afterwards")

			other := operations.New(operations.UpdateTopicConfig)
			other.Target = "skewed"
			assert.Len(t, leaderDistributionFindings(context.Background(), plan, k, live, []operations.Operation{other}), 1,
				"other changes do not make the finding stale")
		})
	}
}

func TestApplyExitCodeIgnoresALeaderSkewFinding(t *testing.T) {
	res := executor.Result{Results: []executor.OpResult{{
		Op:     operations.Operation{Action: operations.LeaderDistributionSkewed},
		Status: executor.ReportOnly,
	}}}
	assert.True(t, res.OK())
}

func TestLeaderFindingsKeepTheFindingWhenTheOperationIsNotApplied(t *testing.T) {
	for _, tc := range []struct {
		mode     string
		suppress bool
	}{
		{"", true},
		{operations.ModeEnforce, true},
		{operations.ModeDetectOnly, false},
		{operations.ModeObserveOnly, false},
	} {
		t.Run("mode "+tc.mode, func(t *testing.T) {
			plan, k, live := reportFixture()
			grow := operations.New(operations.IncreasePartitions)
			grow.Target, grow.Mode = "skewed", tc.mode
			got := leaderDistributionFindings(context.Background(), plan, k, live, []operations.Operation{grow})
			if tc.suppress {
				assert.Empty(t, got)
			} else {
				require.Len(t, got, 1)
				assert.Equal(t, "skewed", got[0].Target)
			}
		})
	}
}

// panicking panics on the first cluster-wide read.
type panicking struct{ *kafkamock.Client }

func (panicking) BrokerRacks(context.Context) (map[int32]string, error) { panic("probe panic") }

func TestLeaderFindingsTurnAPanicIntoOneWarning(t *testing.T) {
	buf := captureLog(t)
	plan, k, live := reportFixture()
	var got []operations.Operation
	require.NotPanics(t, func() {
		got = leaderDistributionFindings(context.Background(), plan, panicking{k}, live, nil)
	})
	assert.Empty(t, got)
	assert.Equal(t, 1, warnings(buf))
	assert.Contains(t, buf.String(), "probe panic")
}

func TestLeaderFindingsWarnAndContinueWhenTheMetadataShowsNoPartitions(t *testing.T) {
	buf := captureLog(t)
	plan, k, live := reportFixture()
	live = append(live, kafka.TopicState{Name: "fresh", Partitions: 0, Config: map[string]string{leaderdist.ConstraintKey: reportConstraint}})
	k.SetTopicLayout("fresh", nil)
	fresh := &v1alpha1.KafkaTopic{}
	fresh.Name, fresh.Namespace = "fresh", "default"
	fresh.Spec.TopicName = "fresh"
	plan.Topics = append([]*v1alpha1.KafkaTopic{fresh}, plan.Topics...)

	got := leaderDistributionFindings(context.Background(), plan, k, live, nil)
	require.Len(t, got, 1, "the other topics are still reported")
	assert.Equal(t, "skewed", got[0].Target)
	assert.Equal(t, 1, warnings(buf))
	assert.Contains(t, buf.String(), "no partitions")
}
