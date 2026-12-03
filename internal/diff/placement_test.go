package diff

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	"github.com/monedula-dev/monedula-gitops/internal/operations"
)

const (
	placementKey    = "confluent.placement.constraints"
	placementDesire = `{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":2,"constraints":{"rack":"dc2"}}]}`
	// The broker echoes the same constraint with "observers":[] added.
	placementLive  = `{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":2,"constraints":{"rack":"dc2"}}],"observers":[]}`
	placementOther = `{"version":1,"replicas":[{"count":3,"constraints":{"rack":"dc1"}}]}`
)

func placementTopic(desired, live map[string]string, ignore ...string) (Desired, Live) {
	return Desired{Topics: []DesiredTopic{{Name: "t", Partitions: 3, Config: desired, IgnoreFields: ignore}}},
		Live{Topics: []kafka.TopicState{{Name: "t", Partitions: 3, Config: live}}}
}

func TestPlacementConstraintEqualByMeaningIsNoOperation(t *testing.T) {
	d, l := placementTopic(map[string]string{placementKey: placementDesire}, map[string]string{placementKey: placementLive})
	require.Empty(t, Compute(d, l))
}

func TestPlacementConstraintChangeIsOneUpdateReplicaPlacement(t *testing.T) {
	d, l := placementTopic(map[string]string{placementKey: placementOther}, map[string]string{placementKey: placementLive})
	res := Compute(d, l)
	require.Len(t, res, 1)
	require.Equal(t, operations.UpdateReplicaPlacement, res[0].Action)
	require.Equal(t, placementKey, res[0].Field)
	require.Equal(t, placementLive, res[0].From)
	require.Equal(t, placementOther, res[0].To)
	require.Equal(t, "t", res[0].Target)
	require.Contains(t, res[0].Message, "existing partitions keep their replicas")
}

func TestPlacementConstraintAbsentLiveHasEmptyFrom(t *testing.T) {
	d, l := placementTopic(map[string]string{placementKey: placementDesire}, map[string]string{"retention.ms": "1"})
	res := Compute(d, l)
	require.Len(t, res, 1)
	require.Equal(t, operations.UpdateReplicaPlacement, res[0].Action)
	require.Empty(t, res[0].From)
	require.Equal(t, placementDesire, res[0].To)
}

func TestPlacementConstraintIgnoredFieldYieldsNothing(t *testing.T) {
	d, l := placementTopic(map[string]string{placementKey: placementOther}, map[string]string{placementKey: placementLive},
		"config."+placementKey)
	require.Empty(t, Compute(d, l))
}

func TestPlacementConstraintOnMissingTopicIsCreateWithConfig(t *testing.T) {
	d, _ := placementTopic(map[string]string{placementKey: placementDesire}, nil)
	res := Compute(d, Live{})
	require.Len(t, res, 1)
	require.Equal(t, operations.CreateTopic, res[0].Action)
	require.Equal(t, placementDesire, res[0].Config[placementKey])
}

func TestPlacementConstraintAndOtherConfigYieldSeparateOperations(t *testing.T) {
	d, l := placementTopic(
		map[string]string{placementKey: placementOther, "retention.ms": "2"},
		map[string]string{placementKey: placementLive, "retention.ms": "1"})
	res := Compute(d, l)
	require.Len(t, res, 2)
	byAction := map[operations.Action]operations.Operation{}
	for _, o := range res {
		byAction[o.Action] = o
	}
	require.Equal(t, "retention.ms", byAction[operations.UpdateTopicConfig].Field)
	require.Equal(t, placementKey, byAction[operations.UpdateReplicaPlacement].Field)
}

func TestUpdateReplicaPlacementIsGatedDestructive(t *testing.T) {
	require.Equal(t, operations.GateDestructive, operations.GateOf(operations.UpdateReplicaPlacement))
	require.Equal(t, operations.RiskMedium, operations.RiskOf(operations.UpdateReplicaPlacement))
	op := operations.New(operations.UpdateReplicaPlacement)
	require.True(t, op.RequiresApproval)
}

// A topic guarded as a mirror (or of unknown mirror state) never gets a
// placement change, like every other topic mutation.
func TestFilterTopicOpsDropsPlacementChangeOfGuardedTopic(t *testing.T) {
	change := operations.New(operations.UpdateReplicaPlacement)
	change.Target = "guarded"
	other := operations.New(operations.UpdateReplicaPlacement)
	other.Target = "free"
	got := filterTopicOps([]operations.Operation{change, other}, map[string]operations.Operation{"guarded": {}})
	require.Len(t, got, 1)
	require.Equal(t, "free", got[0].Target)
}

func TestPlacementChangeComesBeforePartitionIncreaseOfTheSameTopic(t *testing.T) {
	d := Desired{Topics: []DesiredTopic{
		{Name: "a", Partitions: 6, Config: map[string]string{placementKey: placementOther}},
		{Name: "b", Partitions: 6, Config: map[string]string{placementKey: placementOther}},
	}}
	l := Live{Topics: []kafka.TopicState{
		{Name: "a", Partitions: 3, Config: map[string]string{placementKey: placementLive}},
		{Name: "b", Partitions: 3, Config: map[string]string{placementKey: placementLive}},
	}}
	var got []string
	for _, op := range Compute(d, l) {
		got = append(got, string(op.Action)+" "+op.Target)
	}
	require.Equal(t, []string{
		"UpdateReplicaPlacement a", "UpdateReplicaPlacement b",
		"IncreasePartitions a", "IncreasePartitions b",
	}, got)
}
