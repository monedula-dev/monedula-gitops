package cli

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestImportSummaryPartialJSON(t *testing.T) {
	stdout, stderr, err := runSplit(t, "import", "cluster", "-o", "json",
		"-c", "testdata/clusters/mirror-import-cluster.yaml")
	require.NoError(t, err, stderr)
	require.Contains(t, stdout, "kind: KafkaMirrorTopic")
	require.Contains(t, stdout, "sourceTopicName: payments.orders")
	require.NotContains(t, stdout, "payments.pending")

	var out struct {
		Summary struct {
			Topics  int  `json:"topics"`
			Mirrors int  `json:"mirrors"`
			Partial bool `json:"partial"`
		} `json:"summary"`
		Warnings []string `json:"warnings"`
	}
	require.NoError(t, json.Unmarshal([]byte(stderr), &out), stderr)
	require.True(t, out.Summary.Partial)
	require.Equal(t, 1, out.Summary.Mirrors)
	require.Equal(t, 1, out.Summary.Topics)
	require.Contains(t, stderr, `"partial": true`)
	require.Contains(t, out.Warnings,
		`MirrorImportDeferred: mirror topic "payments.pending" is being promoted (PENDING_STOPPED); re-run import after it finishes`)
}

func TestImportMirrorRESTDownExit2(t *testing.T) {
	_, _, err := runSplit(t, "import", "cluster",
		"-c", "testdata/clusters/mirror-rest-down-cluster.yaml")
	requireExitCode(t, err, 2)
}

// writeImportPlacementCluster writes a mock-state cluster with two topics, one
// whose placement constraint equals the declared one (in the broker's form) and
// one with its own, and returns the cluster file's path.
func writeImportPlacementCluster(t *testing.T, constraints string) string {
	t.Helper()
	dir := t.TempDir()
	state := `topics:
  - name: same
    partitions: 3
    replicationFactor: 4
    config:
      confluent.placement.constraints: '{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":2,"constraints":{"rack":"dc2"}}],"observers":[]}'
  - name: own
    partitions: 3
    replicationFactor: 3
    config:
      confluent.placement.constraints: '{"version":1,"replicas":[{"count":3,"constraints":{"rack":"dc1"}}]}'
acls: []
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "state.yaml"), []byte(state), 0o644))
	cluster := `apiVersion: gitops.monedula.dev/v1alpha1
kind: KafkaCluster
metadata:
  name: placed
  annotations:
    gitops.monedula.dev/mock-state-file: state.yaml
spec:
  bootstrapServers: localhost:9092
  defaults:
    replicaPlacement:
      constraints: ` + constraints + `
`
	path := filepath.Join(dir, "cluster.yaml")
	require.NoError(t, os.WriteFile(path, []byte(cluster), 0o644))
	return path
}

func TestImportLeavesOutTheDeclaredPlacementConstraint(t *testing.T) {
	declared := `'{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":2,"constraints":{"rack":"dc2"}}]}'`
	stdout, stderr, err := runSplit(t, "import", "cluster", "-c", writeImportPlacementCluster(t, declared))
	require.NoError(t, err, stderr)
	require.Equal(t, 1, strings.Count(stdout, "confluent.placement.constraints"), stdout)
	require.Contains(t, stdout, `"count":3`)
	require.NotContains(t, stdout, "replicationFactor")
}

func TestImportKeepsPlacementConstraintsUnderBrokerDefault(t *testing.T) {
	stdout, stderr, err := runSplit(t, "import", "cluster", "-c", writeImportPlacementCluster(t, "BrokerDefault"))
	require.NoError(t, err, stderr)
	require.Equal(t, 2, strings.Count(stdout, "confluent.placement.constraints"), stdout)
	require.NotContains(t, stdout, "replicationFactor")
}

// A topic with no constraint of its own on a cluster that declares one is
// imported without a replication factor, and the import says that applying the
// manifests will set the declared constraint.
func TestImportOmitsReplicationFactorAndWarnsOnADeclaredConstraintCluster(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "state.yaml"), []byte(`topics:
  - name: bare
    partitions: 3
    replicationFactor: 3
acls: []
`), 0o644))
	cluster := `apiVersion: gitops.monedula.dev/v1alpha1
kind: KafkaCluster
metadata:
  name: placed
  annotations:
    gitops.monedula.dev/mock-state-file: state.yaml
spec:
  bootstrapServers: localhost:9092
  defaults:
    replicaPlacement:
      constraints: '{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc1"}}]}'
`
	path := filepath.Join(dir, "cluster.yaml")
	require.NoError(t, os.WriteFile(path, []byte(cluster), 0o644))

	stdout, stderr, err := runSplit(t, "import", "cluster", "-c", path)
	require.NoError(t, err, stderr)
	require.NotContains(t, stdout, "replicationFactor")
	require.NotContains(t, stdout, "confluent.placement.constraints")
	require.Contains(t, stderr, `topic "bare" has no placement constraint`)
	require.Contains(t, stderr, "--allow-destructive")
}
