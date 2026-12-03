package cli

import (
	"bytes"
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
	"github.com/monedula-dev/monedula-gitops/internal/pipeline"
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

func TestRebalanceLeadersHelpNamesOnlyTheHumanOutputFormat(t *testing.T) {
	usage := newRebalanceLeadersCmd().Flags().Lookup("output").Usage
	assert.Contains(t, usage, "human")
	assert.NotContains(t, usage, "yaml")
	assert.NotContains(t, usage, "json")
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

	assert.Contains(t, out, "topic skewed: deferred (a partition reassignment is in flight)")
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

// rebalanceAdmin wraps the mock to misbehave once a preferred leader election
// has been made: it runs afterElect, and then reads of a layout fail with
// layoutErr or, when the context has ended, with the context's error.
type rebalanceAdmin struct {
	*kafkamock.Client
	afterElect func()
	layoutErr  error
	elected    bool
	// strip makes ListTopics return the topics without their config.
	strip bool
}

func (a *rebalanceAdmin) ElectPreferredLeaders(ctx context.Context, topic string, partitions []int32) error {
	err := a.Client.ElectPreferredLeaders(ctx, topic, partitions)
	a.elected = true
	if a.afterElect != nil {
		a.afterElect()
	}
	return err
}

func (a *rebalanceAdmin) TopicLayout(ctx context.Context, topic string) ([]kafka.PartitionLayout, error) {
	if a.elected {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if a.layoutErr != nil {
			return nil, a.layoutErr
		}
	}
	return a.Client.TopicLayout(ctx, topic)
}

func (a *rebalanceAdmin) ListTopics(ctx context.Context) ([]kafka.TopicState, error) {
	live, err := a.Client.ListTopics(ctx)
	if a.strip {
		for i := range live {
			live[i].Config = nil
		}
	}
	return live, err
}

// useRebalanceAdmin makes the commands under test talk to a.
func useRebalanceAdmin(t *testing.T, a kafka.AdminClient) {
	t.Helper()
	old := liveClientBuilder
	liveClientBuilder = func(*pipeline.Plan, []string) (kafka.AdminClient, func(), error) { return a, func() {}, nil }
	t.Cleanup(func() { liveClientBuilder = old })
}

func skewedOnly() []rebalanceTarget { return []rebalanceTarget{{name: "skewed"}} }

func TestRebalanceLeadersStopsWhenTheContextIsAlreadyCancelled(t *testing.T) {
	ldFast(t)
	_, _, k := leaderCmdFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var out bytes.Buffer

	ok := rebalanceLeaders(ctx, &out, k, []string{"dc1", "dc2"},
		[]rebalanceTarget{{name: "even"}, {name: "skewed"}}, false)

	assert.False(t, ok)
	assert.Contains(t, out.String(), "leader distribution: stopped: context canceled; 2 topic(s) not attempted")
	assert.Empty(t, k.Calls(), "nothing may be changed")
}

func TestRebalanceLeadersFailsWhenTheContextIsCancelledDuringTheLastTopic(t *testing.T) {
	ldFast(t)
	_, _, k := leaderCmdFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	adm := &rebalanceAdmin{Client: k, afterElect: cancel}
	var out bytes.Buffer

	ok := rebalanceLeaders(ctx, &out, adm, []string{"dc1", "dc2"}, skewedOnly(), false)

	assert.False(t, ok, "a cancelled run must not succeed")
	assert.Contains(t, out.String(), "leader distribution: stopped: context canceled")
	assert.NotContains(t, out.String(), "not attempted")
	assert.Equal(t, 1, strings.Count(out.String(), "stopped:"))
}

func TestRebalanceLeadersMultipleClustersNeedClusterFlag(t *testing.T) {
	manifests, clusterFile, _ := leaderCmdFixture(t)
	second := filepath.Join(t.TempDir(), "second.yaml")
	require.NoError(t, os.WriteFile(second, []byte(`apiVersion: gitops.monedula.dev/v1alpha1
kind: KafkaCluster
metadata:
  name: other
spec:
  bootstrapServers: localhost:9093
`), 0o644))
	connected := false
	old := liveClientBuilder
	liveClientBuilder = func(*pipeline.Plan, []string) (kafka.AdminClient, func(), error) {
		connected = true
		return nil, func() {}, errors.New("must not connect")
	}
	t.Cleanup(func() { liveClientBuilder = old })

	_, err := run(t, "rebalance-leaders", "-f", manifests, "--cluster-config-file", clusterFile, "--cluster-config-file", second)
	requireExitCode(t, err, 2)

	assert.Equal(t, "multiple clusters loaded; use --cluster to select one", err.Error())
	assert.False(t, connected)
}

func TestRebalanceLeadersDryRunReadsTheConstraintWhenTheListingHasNoConfig(t *testing.T) {
	manifests, clusterFile, k := leaderCmdFixture(t)
	useRebalanceAdmin(t, &rebalanceAdmin{Client: k, strip: true})

	out, err := run(t, rebalanceArgs(manifests, clusterFile, "--dry-run", "--topic", "skewed")...)
	require.NoError(t, err)

	assert.Contains(t, out, "topic skewed: would correct 1 partition(s) (dc1=2 dc2=0)")
}

func TestRebalanceLeadersAnUndeclaredTopicMakesNoClientCall(t *testing.T) {
	manifests, clusterFile, k := leaderCmdFixture(t)
	built := false
	old := liveClientBuilder
	liveClientBuilder = func(*pipeline.Plan, []string) (kafka.AdminClient, func(), error) {
		built = true
		return k, func() {}, nil
	}
	t.Cleanup(func() { liveClientBuilder = old })

	_, err := run(t, rebalanceArgs(manifests, clusterFile, "--topic", "nope")...)
	requireExitCode(t, err, 2)

	assert.False(t, built, "the cluster must not be contacted")
	assert.Empty(t, k.Calls())
}

func TestRebalanceLeadersFailsWhenListingTopicsFails(t *testing.T) {
	manifests, clusterFile, k := leaderCmdFixture(t)
	k.FailOn("ListTopics", "", errors.New("no route"))

	out, err := run(t, rebalanceArgs(manifests, clusterFile)...)
	requireExitCode(t, err, 2)

	assert.Contains(t, out, "listing topics")
	assert.Contains(t, out, "no route")
	assert.Empty(t, k.Calls())
}

func TestRebalanceLeadersFailsWhenTheClusterStateCannotBeRead(t *testing.T) {
	for _, method := range []string{"BrokerRacks", "LeaderCounts"} {
		t.Run(method, func(t *testing.T) {
			manifests, clusterFile, k := leaderCmdFixture(t)
			k.FailOn(method, "", errors.New("unreachable"))

			out, err := run(t, rebalanceArgs(manifests, clusterFile)...)
			requireExitCode(t, err, 2)

			assert.Contains(t, out, "unreachable")
			assert.NotContains(t, out, "topic skewed")
			assert.Empty(t, k.Calls())
		})
	}
}

func TestRebalanceLeadersDryRunReportsAFailedObservationAndGoesOn(t *testing.T) {
	manifests, clusterFile, k := leaderCmdFixture(t)
	k.FailOn("TopicLayout", "skewed", errors.New("metadata timeout"))

	out, err := run(t, rebalanceArgs(manifests, clusterFile, "--dry-run")...)
	requireExitCode(t, err, 2)

	assert.Contains(t, out, "topic skewed: failed: ")
	assert.Contains(t, out, "metadata timeout")
	assert.Contains(t, out, "topic even: balanced")
	assert.Contains(t, out, "0 would be corrected, 1 balanced, 1 skipped, 0 deferred, 1 failed")
}

func TestRebalanceLeadersAFailedReadBackDoesNotFailTheRun(t *testing.T) {
	ldFast(t)
	manifests, clusterFile, k := leaderCmdFixture(t)
	useRebalanceAdmin(t, &rebalanceAdmin{Client: k, layoutErr: errors.New("metadata lag")})

	out, err := run(t, rebalanceArgs(manifests, clusterFile, "--topic", "skewed")...)
	require.NoError(t, err)

	assert.Contains(t, out, "topic skewed: corrected 1 partition(s); the new layout could not be read back: metadata lag")
	assert.Contains(t, out, "1 corrected, 0 balanced, 0 skipped, 0 deferred, 0 failed")
}

func TestRebalanceLeadersPrintsTopicsSortedByName(t *testing.T) {
	ldFast(t)
	manifests, clusterFile, _ := leaderCmdFixture(t)

	out, err := run(t, rebalanceArgs(manifests, clusterFile)...)
	require.NoError(t, err)

	even := strings.Index(out, "topic even:")
	skewed := strings.Index(out, "topic skewed:")
	watched := strings.Index(out, "topic watched:")
	require.True(t, even >= 0 && skewed >= 0 && watched >= 0, out)
	assert.Less(t, even, skewed)
	assert.Less(t, skewed, watched)
}
