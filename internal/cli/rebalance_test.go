package cli

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	kafkamock "github.com/monedula-dev/monedula-gitops/internal/kafka/mock"
)

func rebalanceArgs(manifests, clusterFile string, extra ...string) []string {
	return append([]string{"rebalance-leaders", "-f", manifests, "--cluster-config-file", clusterFile}, extra...)
}

// preferred returns the first replica of each partition of topic, in
// partition order.
func preferred(t *testing.T, k *kafkamock.Client, topic string) []int32 {
	t.Helper()
	layout, err := k.TopicLayout(context.Background(), topic)
	require.NoError(t, err)
	var first []int32
	for _, p := range layout {
		first = append(first, p.Replicas[0])
	}
	return first
}

func TestRebalanceLeadersCorrectsSkewedDeclaredTopics(t *testing.T) {
	ldFast(t)
	manifests, clusterFile, k := leaderCmdFixture(t)

	out, err := run(t, rebalanceArgs(manifests, clusterFile)...)
	require.NoError(t, err)

	assert.Contains(t, out, "leader distribution: topic even: balanced (dc1=1 dc2=1)")
	assert.Contains(t, out, "leader distribution: topic skewed: corrected 1 partition(s) (dc1=1 dc2=1)")
	assert.Contains(t, out, "leader distribution: topic watched: skipped (reconciliation mode is ObserveOnly)")
	assert.Contains(t, out, "leader distribution: 1 corrected, 1 balanced, 1 skipped, 0 deferred, 0 failed")
	// One partition of "skewed" now prefers a dc2 broker; "watched" is untouched.
	first := preferred(t, k, "skewed")
	assert.ElementsMatch(t, []bool{true, false}, []bool{first[0] >= 4, first[1] >= 4})
	assert.Equal(t, []int32{1, 1}, preferred(t, k, "watched"))
}

func TestRebalanceLeadersTopicFlagNarrowsTheRun(t *testing.T) {
	ldFast(t)
	manifests, clusterFile, k := leaderCmdFixture(t)

	out, err := run(t, rebalanceArgs(manifests, clusterFile, "--topic", "even")...)
	require.NoError(t, err)

	assert.Contains(t, out, "topic even: balanced")
	assert.NotContains(t, out, "topic skewed")
	assert.Equal(t, []int32{1, 1}, preferred(t, k, "skewed"))
}

func TestRebalanceLeadersRejectsAnUndeclaredTopic(t *testing.T) {
	manifests, clusterFile, k := leaderCmdFixture(t)

	_, err := run(t, rebalanceArgs(manifests, clusterFile, "--topic", "nope", "--topic", "skewed")...)
	requireExitCode(t, err, 2)

	assert.Contains(t, err.Error(), `"nope"`)
	assertNoCall(t, k, "ReassignPartitions")
}

func TestRebalanceLeadersNeedsDeclaredRacks(t *testing.T) {
	manifests, _, _ := leaderCmdFixture(t)
	noRacks := filepath.Join(t.TempDir(), "cluster.yaml")
	require.NoError(t, os.WriteFile(noRacks, []byte(`apiVersion: gitops.monedula.dev/v1alpha1
kind: KafkaCluster
metadata:
  name: racked
spec:
  bootstrapServers: localhost:9092
`), 0o644))

	_, err := run(t, rebalanceArgs(manifests, noRacks)...)
	requireExitCode(t, err, 2)
	assert.Contains(t, err.Error(), "leaderDistribution.racks")
}

func TestRebalanceLeadersDefersATopicUnderReassignment(t *testing.T) {
	ldFast(t)
	manifests, clusterFile, k := leaderCmdFixture(t)
	k.SetReassignmentInFlight("skewed", true)

	out, err := run(t, rebalanceArgs(manifests, clusterFile)...)
	require.NoError(t, err)

	assert.Contains(t, out, "topic skewed: deferred (")
	assert.Contains(t, out, "0 corrected, 1 balanced, 1 skipped, 1 deferred, 0 failed")
}

func TestRebalanceLeadersFailsTheRunWhenATopicFails(t *testing.T) {
	ldFast(t)
	manifests, clusterFile, k := leaderCmdFixture(t)
	k.FailOn("ReassignPartitions", "skewed", errors.New("boom"))

	out, err := run(t, rebalanceArgs(manifests, clusterFile)...)
	requireExitCode(t, err, 2)

	assert.Contains(t, out, "topic skewed: failed: ")
	assert.Contains(t, out, "boom")
	// The other topics were still handled.
	assert.Contains(t, out, "topic even: balanced")
	assert.Contains(t, out, "0 corrected, 1 balanced, 1 skipped, 0 deferred, 1 failed")
}

func TestRebalanceLeadersFailsTheRunWhenTheElectionFails(t *testing.T) {
	ldFast(t)
	manifests, clusterFile, k := leaderCmdFixture(t)
	k.FailOn("ElectPreferredLeaders", "skewed", errors.New("not eligible"))

	out, err := run(t, rebalanceArgs(manifests, clusterFile)...)
	requireExitCode(t, err, 2)

	assert.Contains(t, out, "topic skewed: corrected 1 partition(s)")
	assert.Contains(t, out, "preferred leader election failed")
	assert.Contains(t, out, "1 failed")
}

func TestRebalanceLeadersSkipsOptedOutAndMissingTopics(t *testing.T) {
	ldFast(t)
	manifests, clusterFile, _ := leaderCmdFixture(t)
	extra := `apiVersion: gitops.monedula.dev/v1alpha1
kind: KafkaTopic
metadata:
  name: optedout
spec:
  clusterRef:
    name: racked
  partitions: 2
  leaderDistribution:
    enabled: false
---
apiVersion: gitops.monedula.dev/v1alpha1
kind: KafkaTopic
metadata:
  name: notyet
spec:
  clusterRef:
    name: racked
  partitions: 2
`
	require.NoError(t, os.WriteFile(filepath.Join(manifests, "extra.yaml"), []byte(extra), 0o644))

	out, err := run(t, rebalanceArgs(manifests, clusterFile)...)
	require.NoError(t, err)

	assert.Contains(t, out, "topic optedout: skipped (leaderDistribution.enabled is false)")
	assert.Contains(t, out, "topic notyet: skipped (the topic does not exist on the cluster; apply creates it)")
}

func TestRebalanceLeadersPrintsHumanOutputOnly(t *testing.T) {
	manifests, clusterFile, _ := leaderCmdFixture(t)

	_, err := run(t, rebalanceArgs(manifests, clusterFile, "-o", "json")...)
	requireExitCode(t, err, 2)
	assert.Contains(t, err.Error(), "human")
}

// assertNoCall fails when the mock recorded a call of the given method. The
// mock records "<Method> <topic>", so the method is matched as a prefix.
func assertNoCall(t *testing.T, k *kafkamock.Client, method string) {
	t.Helper()
	for _, c := range k.Calls() {
		assert.False(t, strings.HasPrefix(c, method+" "), "unexpected call %q", c)
	}
}

func TestRebalanceLeadersDryRunChangesNothing(t *testing.T) {
	manifests, clusterFile, k := leaderCmdFixture(t)

	out, err := run(t, rebalanceArgs(manifests, clusterFile, "--dry-run")...)
	require.NoError(t, err)

	assert.Contains(t, out, "topic skewed: would correct 1 partition(s) (dc1=2 dc2=0)")
	assert.Contains(t, out, "topic even: balanced (dc1=1 dc2=1)")
	assert.Contains(t, out, "topic watched: skipped (reconciliation mode is ObserveOnly)")
	assert.Contains(t, out, "leader distribution: 1 would be corrected, 1 balanced, 1 skipped, 0 deferred, 0 failed")
	assertNoCall(t, k, "ReassignPartitions")
	assertNoCall(t, k, "ElectPreferredLeaders")
	assert.Equal(t, []int32{1, 1}, preferred(t, k, "skewed"))
}

func TestRebalanceLeadersDryRunReportsDriftedLeaders(t *testing.T) {
	manifests, clusterFile, k := leaderCmdFixture(t)
	// Balanced preferred leaders, but partition 1 is led by a dc1 broker.
	p0 := reportPart(0, 1, 2, 4, 5)
	p1 := reportPart(1, 4, 5, 1, 2)
	p1.Leader = 1
	k.SetTopicLayout("even", []kafka.PartitionLayout{p0, p1})

	out, err := run(t, rebalanceArgs(manifests, clusterFile, "--dry-run", "--topic", "even")...)
	require.NoError(t, err)

	assert.Contains(t, out, "topic even: balanced (dc1=1 dc2=1); would elect the preferred leader of 1 partition(s)")
}

func TestRebalanceLeadersDryRunReportsADeferredTopic(t *testing.T) {
	manifests, clusterFile, k := leaderCmdFixture(t)
	k.SetReassignmentInFlight("skewed", true)

	out, err := run(t, rebalanceArgs(manifests, clusterFile, "--dry-run")...)
	require.NoError(t, err)

	assert.Contains(t, out, "topic skewed: deferred (a reassignment is in flight for this topic)")
	assert.Contains(t, out, "1 deferred")
}

func TestRebalanceLeadersElectsDriftedLeadersOfABalancedTopic(t *testing.T) {
	ldFast(t)
	manifests, clusterFile, k := leaderCmdFixture(t)
	p0 := reportPart(0, 1, 2, 4, 5)
	p1 := reportPart(1, 4, 5, 1, 2)
	p1.Leader = 1
	k.SetTopicLayout("even", []kafka.PartitionLayout{p0, p1})

	out, err := run(t, rebalanceArgs(manifests, clusterFile, "--topic", "even")...)
	require.NoError(t, err)

	assert.Contains(t, out, "topic even: balanced (dc1=1 dc2=1)")
	layout, lerr := k.TopicLayout(context.Background(), "even")
	require.NoError(t, lerr)
	assert.Equal(t, int32(4), layout[1].Leader)
}
