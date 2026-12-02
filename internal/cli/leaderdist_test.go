package cli

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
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

func ldMock(topic string) *mock.Client {
	c := mock.New([]kafka.TopicState{{Name: topic, Partitions: 2,
		Config: map[string]string{leaderdist.ConstraintKey: ldConstraint}}}, nil)
	c.SetBrokerRacks(map[int32]string{1: "dc1", 2: "dc2"})
	c.SetTopicLayout(topic, []kafka.PartitionLayout{
		{Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}},
		{Partition: 1, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}},
	})
	return c
}

func ldResult(action operations.Action, status executor.Status, topic string, partitions int) executor.Result {
	op := operations.New(action)
	op.Target, op.Name, op.Partitions = topic, topic, partitions
	return executor.Result{Results: []executor.OpResult{{Op: op, Status: status}}}
}

func TestApplyCorrectsACreatedTopic(t *testing.T) {
	c := ldMock("orders")
	var out bytes.Buffer
	correctLeaderDistribution(context.Background(), &out, ldPlan([]string{"dc1", "dc2"}, ldTopic("orders")), c,
		ldResult(operations.CreateTopic, executor.Succeeded, "orders", 2))

	assert.Equal(t, "leader distribution: topic orders: corrected 1 partition(s) (dc1=1 dc2=1)\n", out.String())
	assert.Equal(t, []string{"ReassignPartitions orders", "ElectPreferredLeaders orders"}, c.Calls())
}

func TestApplyCorrectsAGrownTopic(t *testing.T) {
	c := ldMock("orders")
	var out bytes.Buffer
	correctLeaderDistribution(context.Background(), &out, ldPlan([]string{"dc1", "dc2"}, ldTopic("orders")), c,
		ldResult(operations.IncreasePartitions, executor.Succeeded, "orders", 2))
	assert.Contains(t, out.String(), "corrected 1 partition(s)")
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
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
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
	c := ldMock("orders")
	var out bytes.Buffer
	correctLeaderDistribution(context.Background(), &out, ldPlan([]string{"dc1", "dc2"}, tp), c,
		ldResult(operations.CreateTopic, executor.Succeeded, "orders", 2))
	assert.Empty(t, out.String())
	assert.Empty(t, c.Calls())
}

func TestApplyReportsSkipAndFailure(t *testing.T) {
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

func init() { leaderDistributionOptions = leaderdist.Options{Attempts: 1} }
