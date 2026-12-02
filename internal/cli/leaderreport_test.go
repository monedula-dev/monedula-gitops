package cli

import (
	"context"
	"testing"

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
	ops := leaderDistributionFindings(context.Background(), plan, k, live)
	require.Len(t, ops, 1)
	op := ops[0]
	assert.Equal(t, operations.LeaderDistributionSkewed, op.Action)
	assert.Equal(t, "KafkaTopic", op.Kind)
	assert.Equal(t, "skewed", op.Name)
	assert.Equal(t, "default", op.Namespace)
	assert.Equal(t, "skewed", op.Target)
	assert.Equal(t, "dc1=2 dc2=0", op.From)
	assert.Contains(t, op.Message, "1 partition(s) to flip")
	assert.Empty(t, k.Calls(), "reporting never writes")
}

func TestLeaderFindingsRespectOptOutAndUndeclaredClusters(t *testing.T) {
	plan, k, live := reportFixture()
	no := false
	plan.Topics[0].Spec.LeaderDistribution = &v1alpha1.TopicLeaderDistribution{Enabled: &no}
	assert.Empty(t, leaderDistributionFindings(context.Background(), plan, k, live))

	plan, k, live = reportFixture()
	plan.Clusters["racked"].Spec.Defaults.ReplicaPlacement.LeaderDistribution = nil
	assert.Empty(t, leaderDistributionFindings(context.Background(), plan, k, live))
}

func TestLeaderFindingsSurviveReadFailures(t *testing.T) {
	plan, k, live := reportFixture()
	k.SetReassignmentInFlight("skewed", true) // transient: not reported
	assert.Empty(t, leaderDistributionFindings(context.Background(), plan, k, live))

	plan, _, live = reportFixture()
	bare := kafkamock.New(live, nil) // no racks, no layouts: every read fails
	assert.NotPanics(t, func() {
		assert.Empty(t, leaderDistributionFindings(context.Background(), plan, bare, live))
	})
}

func TestApplyExitCodeIgnoresALeaderSkewFinding(t *testing.T) {
	res := executor.Result{Results: []executor.OpResult{{
		Op:     operations.Operation{Action: operations.LeaderDistributionSkewed},
		Status: executor.ReportOnly,
	}}}
	assert.True(t, res.OK())
}
