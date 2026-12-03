package cli

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	kafkamock "github.com/monedula-dev/monedula-gitops/internal/kafka/mock"
	"github.com/monedula-dev/monedula-gitops/internal/pipeline"
)

const (
	declaredPlacement = `{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":2,"constraints":{"rack":"dc2"}}]}`
	livePlacementOld  = `{"version":1,"replicas":[{"count":3,"constraints":{"rack":"dc1"}}],"observers":[]}`
)

// placementCmdFixture declares a constraint on the cluster, has one topic that
// sets none (so it inherits the declared one) and a live topic that carries a
// different constraint.
func placementCmdFixture(t *testing.T, liveConstraint string) (manifests, clusterFile string, k *kafkamock.Client) {
	t.Helper()
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, []byte(body), 0o644))
		return p
	}
	clusterFile = write("cluster.yaml", `apiVersion: gitops.monedula.dev/v1alpha1
kind: KafkaCluster
metadata:
  name: placed
spec:
  bootstrapServers: localhost:9092
  defaults:
    replicaPlacement:
      constraints: '`+declaredPlacement+`'
`)
	require.NoError(t, os.Mkdir(filepath.Join(dir, "topics"), 0o755))
	write("topics/orders.yaml", `apiVersion: gitops.monedula.dev/v1alpha1
kind: KafkaTopic
metadata:
  name: orders
spec:
  clusterRef:
    name: placed
  partitions: 2
`)
	cfg := map[string]string{}
	if liveConstraint != "" {
		cfg["confluent.placement.constraints"] = liveConstraint
	}
	k = kafkamock.New([]kafka.TopicState{{Name: "orders", Partitions: 2, Config: cfg}}, nil)
	old := liveClientBuilder
	liveClientBuilder = func(*pipeline.Plan, []string) (kafka.AdminClient, func(), error) { return k, func() {}, nil }
	t.Cleanup(func() { liveClientBuilder = old })
	return filepath.Join(dir, "topics"), clusterFile, k
}

func TestDiffShowsPlacementChangeWithItsConsequence(t *testing.T) {
	manifests, clusterFile, _ := placementCmdFixture(t, livePlacementOld)
	out, err := run(t, "diff", "-f", manifests, "--cluster-config-file", clusterFile)
	require.NoError(t, err)
	assert.Contains(t, out, "UpdateReplicaPlacement KafkaTopic/orders orders [field=confluent.placement.constraints")
	assert.Contains(t, out, "(risk=Medium approval=true)")
	assert.Contains(t, out, "existing partitions keep their replicas")
	assert.NotContains(t, out, "UpdateTopicConfig")

	_, err = run(t, "verify", "-f", manifests, "--cluster-config-file", clusterFile)
	requireExitCode(t, err, 1)
}

func TestDiffIsCleanWhenTheLiveConstraintDiffersOnlyInFormatting(t *testing.T) {
	manifests, clusterFile, _ := placementCmdFixture(t,
		`{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":2,"constraints":{"rack":"dc2"}}],"observers":[]}`)
	out, err := run(t, "verify", "-f", manifests, "--cluster-config-file", clusterFile)
	require.NoError(t, err, out)
}

func TestApplyBlocksPlacementChangeWithoutAllowDestructive(t *testing.T) {
	manifests, clusterFile, k := placementCmdFixture(t, livePlacementOld)
	out, err := run(t, "apply", "-f", manifests, "--cluster-config-file", clusterFile)
	requireExitCode(t, err, 3)
	assert.Contains(t, out, "Blocked UpdateReplicaPlacement KafkaTopic/orders orders")
	assert.Empty(t, k.Calls(), "nothing is sent without the approval")
}

func TestApplyChangesPlacementWithAllowDestructive(t *testing.T) {
	manifests, clusterFile, k := placementCmdFixture(t, livePlacementOld)
	out, err := run(t, "apply", "-f", manifests, "--cluster-config-file", clusterFile, "--allow-destructive")
	require.NoError(t, err, out)
	assert.Contains(t, out, "Succeeded UpdateReplicaPlacement KafkaTopic/orders orders")
	assert.Contains(t, out, "existing partitions keep their replicas")
	assert.Equal(t, []string{"UpdateTopicConfig orders"}, k.Calls())
	st, gerr := k.GetTopic(t.Context(), "orders")
	require.NoError(t, gerr)
	assert.Equal(t, declaredPlacement, st.Config["confluent.placement.constraints"])
}
