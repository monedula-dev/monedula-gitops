package cli

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	kafkamock "github.com/monedula-dev/monedula-gitops/internal/kafka/mock"
	"github.com/monedula-dev/monedula-gitops/internal/leaderdist"
	"github.com/monedula-dev/monedula-gitops/internal/pipeline"
)

// leaderCmdFixture writes a racked cluster and three declared topics into a
// temp dir and routes the commands' live client to a mock that holds layouts,
// which the file-seeded mock cannot. "skewed" (Enforce) and "watched"
// (ObserveOnly) have both preferred leaders in dc1; "even" is balanced. The
// declared topics match the live ones, so the leader findings are the only
// operations.
func leaderCmdFixture(t *testing.T) (manifests, clusterFile string, k *kafkamock.Client) {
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
  name: racked
spec:
  bootstrapServers: localhost:9092
  defaults:
    replicaPlacement:
      constraints: BrokerDefault
      leaderDistribution:
        racks: [dc1, dc2]
`)
	topic := func(name, extra string) string {
		return `apiVersion: gitops.monedula.dev/v1alpha1
kind: KafkaTopic
metadata:
  name: ` + name + `
spec:
  clusterRef:
    name: racked
  partitions: 2
` + extra
	}
	require.NoError(t, os.Mkdir(filepath.Join(dir, "topics"), 0o755))
	write("topics/all.yaml", topic("skewed", "")+"---\n"+topic("even", "")+"---\n"+
		topic("watched", "  reconciliation:\n    mode: ObserveOnly\n"))

	live := []kafka.TopicState{}
	for _, n := range []string{"skewed", "even", "watched"} {
		live = append(live, kafka.TopicState{Name: n, Partitions: 2, Config: map[string]string{leaderdist.ConstraintKey: reportConstraint}})
	}
	k = kafkamock.New(live, nil)
	k.SetBrokerRacks(map[int32]string{1: "dc1", 2: "dc1", 4: "dc2", 5: "dc2"})
	k.SetTopicLayout("skewed", []kafka.PartitionLayout{reportPart(0, 1, 2, 4, 5), reportPart(1, 1, 2, 4, 5)})
	k.SetTopicLayout("watched", []kafka.PartitionLayout{reportPart(0, 1, 2, 4, 5), reportPart(1, 1, 2, 4, 5)})
	k.SetTopicLayout("even", []kafka.PartitionLayout{reportPart(0, 1, 2, 4, 5), reportPart(1, 4, 5, 1, 2)})

	old := liveClientBuilder
	liveClientBuilder = func(*pipeline.Plan, []string) (kafka.AdminClient, func(), error) { return k, func() {}, nil }
	t.Cleanup(func() { liveClientBuilder = old })
	return filepath.Join(dir, "topics"), clusterFile, k
}

func TestDiffShowsTheLeaderSkewFinding(t *testing.T) {
	manifests, clusterFile, _ := leaderCmdFixture(t)

	out, err := run(t, "diff", "-f", manifests, "--cluster-config-file", clusterFile)
	require.NoError(t, err)
	assert.Contains(t, out, "LeaderDistributionSkewed KafkaTopic/skewed skewed")
	assert.Contains(t, out, "LeaderDistributionSkewed KafkaTopic/watched watched")
	assert.NotContains(t, out, "KafkaTopic/even", "a balanced topic has no finding")
	assert.Contains(t, out, "dc1=2 dc2=0")
	assert.NotContains(t, out, "->", "no dangling arrow")
	assert.Contains(t, out, "(mode=ObserveOnly, report-only)", "Mode is stamped on the op as for other ops")

	out, err = run(t, "diff", "-f", manifests, "--cluster-config-file", clusterFile, "-o", "json")
	require.NoError(t, err)
	var doc struct {
		Changes []struct {
			Action, Target, Mode, Message string
		}
	}
	require.NoError(t, json.Unmarshal([]byte(out), &doc))
	require.Len(t, doc.Changes, 2)
	assert.Equal(t, "LeaderDistributionSkewed", doc.Changes[0].Action)
	assert.Equal(t, "skewed", doc.Changes[0].Target)
	assert.Empty(t, doc.Changes[0].Mode)
	assert.Equal(t, "watched", doc.Changes[1].Target)
	assert.Equal(t, "ObserveOnly", doc.Changes[1].Mode)
	assert.Contains(t, doc.Changes[0].Message, "dc1=2 dc2=0")
}

func TestVerifyExitsZeroWithALeaderSkewFinding(t *testing.T) {
	manifests, clusterFile, _ := leaderCmdFixture(t)

	out, err := run(t, "verify", "-f", manifests, "--cluster-config-file", clusterFile)
	require.NoError(t, err, "an informational finding is never drift")
	assert.Contains(t, out, "LeaderDistributionSkewed KafkaTopic/skewed skewed")
}
