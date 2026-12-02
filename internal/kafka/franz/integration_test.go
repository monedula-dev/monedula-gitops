//go:build integration

package franz

// Build-tagged integration tests that round-trip the real franz/kadm adapter
// (internal/kafka/franz) and the executor against a REAL Kafka broker started
// via testcontainers-go. These are EXCLUDED from the default `go test ./...`
// suite (no build tag) so the default run stays hermetic and Docker-free.
//
// Run them with:
//
//	go test -tags integration ./internal/kafka/franz/ -v
//
// They SKIP cleanly (t.Skip) when Docker is unavailable, via
// testcontainers.SkipIfProviderIsNotHealthy plus a fallback check on the
// container-start error, so a Docker-less environment never sees a failure.
//
// A fresh broker container is started PER test (one call to startKafka per
// test). This is slower than a shared broker but trivially isolates each test;
// topic/principal names additionally include t.Name() for extra clarity.

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/monedula-dev/monedula-gitops/internal/access"
	"github.com/monedula-dev/monedula-gitops/internal/api/v1alpha1"
	"github.com/monedula-dev/monedula-gitops/internal/diff"
	"github.com/monedula-dev/monedula-gitops/internal/executor"
	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	"github.com/monedula-dev/monedula-gitops/internal/matrix"
	"github.com/monedula-dev/monedula-gitops/internal/operations"
	"github.com/monedula-dev/monedula-gitops/internal/secrets"
)

// startKafka starts a single-broker Kafka container for the matrix cell
// resolved from MONEDULA_MATRIX_CELL (or the registry default) and returns a
// connected franz Client wired to its bootstrap brokers. The container and
// client are torn down via t.Cleanup. If Docker is unavailable the test is
// skipped (never failed): first via matrix.SkipUnlessDocker, then as a
// belt-and-braces fallback if the container start itself fails for a
// docker-connectivity reason.
func startKafka(t *testing.T) *Client {
	t.Helper()

	// Primary Docker-availability gate.
	matrix.SkipUnlessDocker(t)

	cell, err := matrix.FromEnv()
	if err != nil {
		t.Fatalf("resolving matrix cell: %v", err)
	}
	t.Logf("matrix cell %s (%s)", cell.ID, cell.Image)

	ctx := context.Background()
	broker, err := matrix.StartBroker(ctx, cell)
	if err != nil {
		if matrix.IsDockerUnavailable(err) {
			t.Skipf("Docker not available, skipping integration test: %v", err)
		}
		t.Fatalf("starting kafka container for cell %s: %v", cell.ID, err)
	}
	t.Cleanup(func() {
		if err := testcontainers.TerminateContainer(broker); err != nil {
			t.Logf("terminating kafka container: %v", err)
		}
	})

	brokers := broker.Bootstrap
	require.NotEmpty(t, brokers, "container returned no brokers")

	cluster := &v1alpha1.KafkaCluster{
		Spec: v1alpha1.KafkaClusterSpec{
			BootstrapServers: strings.Join(brokers, ","),
			// No TLS, no Auth: matrix.StartBroker configures every cell's broker
			// with a plaintext listener, regardless of family.
		},
	}

	client, err := New(cluster, secrets.FileEnvResolver{BaseDir: ""})
	require.NoError(t, err, "constructing franz client")
	t.Cleanup(client.Close)
	return client
}

// ctxT returns a per-test context with a generous timeout, tied to t.Cleanup.
func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// --- Topics ---

func TestIntegration_TopicRoundTrip(t *testing.T) {
	client := startKafka(t)
	ctx := ctxT(t)

	name := "rt-" + sanitize(t.Name())
	spec := kafka.TopicSpec{
		Name:              name,
		Partitions:        3,
		ReplicationFactor: 1,
		Config:            map[string]string{"retention.ms": "604800000"},
	}
	require.NoError(t, client.CreateTopic(ctx, spec))

	// Read-back poll, same reason as the other mutate-then-read tests here: the
	// create is answered on controller commit, the describe is served from the
	// broker's metadata image a few tens of milliseconds later. Only the reads
	// are retried; the assertions are unchanged.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		got, err := client.GetTopic(ctx, name)
		if !assert.NoError(c, err) {
			return
		}
		if !assert.NotNil(c, got, "GetTopic returned nil for a topic we just created") {
			return
		}
		assert.Equal(c, 3, got.Partitions)
		assert.Equal(c, 1, got.ReplicationFactor)
		assert.Equal(c, "604800000", got.Config["retention.ms"])

		all, err := client.ListTopics(ctx)
		if !assert.NoError(c, err) {
			return
		}
		assert.True(c, containsTopic(all, name), "ListTopics did not include %q", name)
	}, 30*time.Second, 100*time.Millisecond)
}

func TestIntegration_UpdateTopicConfig(t *testing.T) {
	client := startKafka(t)
	ctx := ctxT(t)

	name := "cfg-" + sanitize(t.Name())
	require.NoError(t, client.CreateTopic(ctx, kafka.TopicSpec{
		Name:              name,
		Partitions:        1,
		ReplicationFactor: 1,
		Config:            map[string]string{"retention.ms": "604800000"},
	}))

	require.NoError(t, client.UpdateTopicConfig(ctx, name, map[string]string{"retention.ms": "1209600000"}))

	// Poll: same asynchronous metadata image as everywhere else in this file
	// (see the note in TestIntegration_QuotaRoundTrip). This read-back was
	// observed failing once on apache/kafka 4.3.1 and passing 4/4 on a rerun,
	// i.e. flaky for exactly that reason. The assertion is unchanged.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		got, err := client.GetTopic(ctx, name)
		assert.NoError(c, err)
		if !assert.NotNil(c, got) {
			return
		}
		assert.Equal(c, "1209600000", got.Config["retention.ms"], "UpdateTopicConfig change not reflected by GetTopic")
	}, 30*time.Second, 100*time.Millisecond)
}

func TestIntegration_CreatePartitions(t *testing.T) {
	client := startKafka(t)
	ctx := ctxT(t)

	name := "part-" + sanitize(t.Name())
	require.NoError(t, client.CreateTopic(ctx, kafka.TopicSpec{
		Name: name, Partitions: 3, ReplicationFactor: 1,
	}))

	require.NoError(t, client.CreatePartitions(ctx, name, 6))

	// Poll: the partition count lands in the broker's metadata image
	// asynchronously after the controller commits it (see the note in
	// TestIntegration_QuotaRoundTrip). The assertion is unchanged, only the
	// deadline.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		got, err := client.GetTopic(ctx, name)
		assert.NoError(c, err)
		if !assert.NotNil(c, got) {
			return
		}
		assert.Equal(c, 6, got.Partitions, "CreatePartitions did not raise partition count")
	}, 30*time.Second, 100*time.Millisecond)
}

// TestIntegration_ErrorSurfacing is CRITICAL: it pins that broker-rejected
// mutations surface a non-nil error rather than silently succeeding.
func TestIntegration_ErrorSurfacing(t *testing.T) {
	client := startKafka(t)
	ctx := ctxT(t)

	name := "err-" + sanitize(t.Name())
	require.NoError(t, client.CreateTopic(ctx, kafka.TopicSpec{
		Name: name, Partitions: 3, ReplicationFactor: 1,
	}))

	t.Run("CreateTopic on existing topic errors", func(t *testing.T) {
		err := client.CreateTopic(ctx, kafka.TopicSpec{Name: name, Partitions: 3, ReplicationFactor: 1})
		assert.Error(t, err, "re-creating an existing topic must surface a non-nil error")
	})

	t.Run("CreatePartitions shrink errors", func(t *testing.T) {
		err := client.CreatePartitions(ctx, name, 1) // current is 3
		assert.Error(t, err, "shrinking partitions must surface a non-nil error")
	})

	// DeleteTopic on a non-existent topic is IDEMPOTENT (review I7): kadm
	// surfaces UNKNOWN_TOPIC_OR_PARTITION as a per-topic error, and the adapter
	// filters it to success (deleteTopicErr) because "topic absent" is the
	// desired end state of a delete — matching the mock. This used to assert an
	// error (pinning the old non-idempotent behavior), which made a
	// deletionPolicy=Delete CR whose topic was removed out-of-band impossible to
	// finalize.
	t.Run("DeleteTopic on non-existent topic is idempotent (no error)", func(t *testing.T) {
		err := client.DeleteTopic(ctx, "never-created-"+sanitize(t.Name()))
		assert.NoError(t, err, "deleting a non-existent topic must be an idempotent no-op")
	})
}

func TestIntegration_GetTopicAbsent(t *testing.T) {
	client := startKafka(t)
	ctx := ctxT(t)

	got, err := client.GetTopic(ctx, "never-created-"+sanitize(t.Name()))
	require.NoError(t, err, "GetTopic on an absent topic must not error")
	assert.Nil(t, got, "GetTopic on an absent topic must return (nil, nil)")
}

// TestIntegration_ListTopicsExcludesInternal confirms ListTopics uses the
// non-internal listing (not ListTopicsWithInternal): no topic name starting
// with "__" (e.g. __consumer_offsets) is returned. The created topic must be
// present. The internal-topic exclusion is a soft check in that the container
// may not have materialized __consumer_offsets yet, but the "no __ prefix"
// invariant always holds for ListTopics.
func TestIntegration_ListTopicsExcludesInternal(t *testing.T) {
	client := startKafka(t)
	ctx := ctxT(t)

	name := "vis-" + sanitize(t.Name())
	require.NoError(t, client.CreateTopic(ctx, kafka.TopicSpec{Name: name, Partitions: 1, ReplicationFactor: 1}))

	all, err := client.ListTopics(ctx)
	require.NoError(t, err)
	assert.True(t, containsTopic(all, name), "ListTopics did not include the created topic %q", name)
	for _, ts := range all {
		assert.False(t, strings.HasPrefix(ts.Name, "__"),
			"ListTopics returned an internal topic %q (should use non-internal listing)", ts.Name)
		assert.NotEqual(t, "__consumer_offsets", ts.Name)
	}
}

// TestIntegration_ClusterID confirms the broker reports a non-empty cluster ID.
func TestIntegration_ClusterID(t *testing.T) {
	client := startKafka(t)
	id, err := client.ClusterID(ctxT(t))
	require.NoError(t, err)
	assert.NotEmpty(t, id)
}

// --- ACLs ---

// TestIntegration_ACLRoundTrip is CRITICAL: it exercises Create -> List ->
// Delete -> List across every supported resource type and both permissions,
// asserting the created tuple appears in ListACLs (confirming
// Type.String()/Pattern.String()/Operation.String()/Permission.String()
// re-parse symmetrically) and disappears after delete.
func TestIntegration_ACLRoundTrip(t *testing.T) {
	cell, err := matrix.FromEnv()
	require.NoError(t, err)
	matrix.SkipWithoutCapability(t, cell, matrix.CapACLs)

	client := startKafka(t)
	ctx := ctxT(t)

	resourceTypes := []struct {
		typ  string
		name string
	}{
		{"topic", "acl-topic-" + sanitize(t.Name())},
		{"group", "acl-group-" + sanitize(t.Name())},
		{"cluster", "kafka-cluster"}, // cluster ACLs use the fixed resource name "kafka-cluster"
		{"transactionalId", "acl-txn-" + sanitize(t.Name())},
	}
	permissions := []string{"allow", "deny"}

	for _, rt := range resourceTypes {
		for i, perm := range permissions {
			rt, perm := rt, perm
			// Unique principal per (resourceType, permission) to avoid Allow/Deny
			// collisions on the same subject.
			principal := "User:it-" + sanitize(t.Name()) + "-" + rt.typ + "-" + perm
			acl := kafka.ACLState{
				Principal:    principal,
				Host:         "*",
				ResourceType: rt.typ,
				ResourceName: rt.name,
				PatternType:  "literal",
				Operation:    operationFor(i), // vary operation to keep tuples distinct
				Permission:   perm,
			}

			require.NoError(t, client.CreateACLs(ctx, []kafka.ACLState{acl}),
				"CreateACLs failed for %s/%s", rt.typ, perm)

			// Read-back polls, for the same reason as the topic-config and quota
			// tests: CreateAcls/DeleteAcls are answered when the KRaft controller
			// commits, but DescribeAcls is served from the broker's metadata
			// image, which applies the record a few tens of milliseconds later.
			// Only the read is retried — the mutation above is not — and the
			// assertions are unchanged.
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				list, err := client.ListACLs(ctx)
				if !assert.NoError(c, err) {
					return
				}
				assert.True(c, aclPresent(list, acl),
					"ListACLs did not return the created %s/%s ACL (symmetry failure): %+v\nlisted: %+v",
					rt.typ, perm, acl, list)
			}, 30*time.Second, 100*time.Millisecond)

			require.NoError(t, client.DeleteACLs(ctx, []kafka.ACLState{acl}),
				"DeleteACLs failed for %s/%s", rt.typ, perm)

			require.EventuallyWithT(t, func(c *assert.CollectT) {
				list, err := client.ListACLs(ctx)
				if !assert.NoError(c, err) {
					return
				}
				assert.False(c, aclPresent(list, acl),
					"ListACLs still returned the %s/%s ACL after delete", rt.typ, perm)
			}, 30*time.Second, 100*time.Millisecond)
		}
	}
}

// TestIntegration_ACLHostDefaulting confirms that creating an Allow ACL with an
// empty Host results in the broker default host "*" (the adapter omits the host
// on create when empty), and that a delete using the explicit "*" host removes
// it (the filter path requires an explicit host).
func TestIntegration_ACLHostDefaulting(t *testing.T) {
	cell, err := matrix.FromEnv()
	require.NoError(t, err)
	matrix.SkipWithoutCapability(t, cell, matrix.CapACLs)

	client := startKafka(t)
	ctx := ctxT(t)

	principal := "User:hostdefault-" + sanitize(t.Name())
	created := kafka.ACLState{
		Principal:    principal,
		Host:         "", // empty -> broker should default to "*"
		ResourceType: "topic",
		ResourceName: "hostdefault-" + sanitize(t.Name()),
		PatternType:  "literal",
		Operation:    "read",
		Permission:   "allow",
	}
	require.NoError(t, client.CreateACLs(ctx, []kafka.ACLState{created}))

	// The same tuple but with host "*" — what the broker should report.
	starHost := created
	starHost.Host = "*"

	// Read-back polls: DescribeAcls is served from the broker's metadata image,
	// which lags the controller commit that CreateAcls/DeleteAcls waits on. The
	// delete read-back below is the one that actually failed in CI, on
	// apache/kafka 4.3.1 — "ACL not removed after DeleteACLs" — while passing
	// locally, which is the signature of that race rather than a real defect.
	// Only reads are retried; the assertions are unchanged.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		list, err := client.ListACLs(ctx)
		if !assert.NoError(c, err) {
			return
		}
		assert.True(c, aclPresent(list, starHost),
			"empty-host Allow ACL should be reported with host %q; listed: %+v", "*", list)
	}, 30*time.Second, 100*time.Millisecond)

	// Delete using the explicit "*" host (filter mode requires explicit host).
	require.NoError(t, client.DeleteACLs(ctx, []kafka.ACLState{starHost}))

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		list, err := client.ListACLs(ctx)
		if !assert.NoError(c, err) {
			return
		}
		assert.False(c, aclPresent(list, starHost),
			"ACL not removed after DeleteACLs with host %q", "*")
	}, 30*time.Second, 100*time.Millisecond)
}

// --- End-to-end converge ---

// TestIntegration_Converge builds a desired topic state, computes ops against
// the live container via diff.Compute, applies them via executor.Apply with all
// approvals, then re-computes and asserts the diff is empty (converged).
func TestIntegration_Converge(t *testing.T) {
	client := startKafka(t)
	ctx := ctxT(t)

	topicName := "converge-" + sanitize(t.Name())
	desired := diff.Desired{
		Topics: []diff.DesiredTopic{{
			Kind:              "KafkaTopic",
			Name:              topicName,
			Partitions:        3,
			ReplicationFactor: 1,
			Config:            map[string]string{"retention.ms": "604800000"},
		}},
		Scope: access.BuildScope(nil),
	}

	live := liveState(t, ctx, client)
	ops := diff.Compute(desired, live)
	require.NotEmpty(t, ops, "expected at least a CreateTopic op against an empty cluster")

	res := executor.Apply(ctx, executor.Clients{Kafka: client}, ops, executor.Approvals{Destructive: true, Delete: true})
	require.True(t, res.OK(), "executor.Apply did not fully succeed: %+v", res.Results)

	// Re-read live state and recompute: must be converged (zero ops).
	//
	// Poll: the topic the executor just created reaches the broker's metadata
	// image asynchronously (see the note in TestIntegration_QuotaRoundTrip), so
	// an immediate re-read can still report an empty cluster and recompute the
	// very CreateTopic op that just succeeded. The assertion — zero residual
	// ops — is unchanged.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		live2, err := readLiveState(ctx, client)
		if !assert.NoError(c, err) {
			return
		}
		ops2 := diff.Compute(desired, live2)
		assert.Empty(c, ops2, "cluster did not converge; residual ops: %s", renderOps(ops2))
	}, 30*time.Second, 100*time.Millisecond)
}

// liveState reads topics and ACLs from the live cluster into a diff.Live,
// failing the test on error.
func liveState(t *testing.T, ctx context.Context, client *Client) diff.Live {
	t.Helper()
	live, err := readLiveState(ctx, client)
	require.NoError(t, err)
	return live
}

// readLiveState is the error-returning form of liveState, for use inside a
// polling assertion where a failed read must be retried rather than fatal.
func readLiveState(ctx context.Context, client *Client) (diff.Live, error) {
	topics, err := client.ListTopics(ctx)
	if err != nil {
		return diff.Live{}, err
	}
	aclStates, err := client.ListACLs(ctx)
	if err != nil {
		return diff.Live{}, err
	}
	acls := make([]access.ACL, 0, len(aclStates))
	for _, a := range aclStates {
		acls = append(acls, access.ACL{
			Principal:    a.Principal,
			Host:         a.Host,
			ResourceType: a.ResourceType,
			ResourceName: a.ResourceName,
			PatternType:  a.PatternType,
			Operation:    a.Operation,
			Permission:   a.Permission,
		})
	}
	return diff.Live{Topics: topics, ACLs: acls}, nil
}

// --- helpers ---

// sanitize turns a test name (which may contain '/' and other characters not
// valid in Kafka topic names) into a Kafka-safe slug.
func sanitize(s string) string {
	r := strings.NewReplacer("/", "-", " ", "-", "_", "-")
	return strings.ToLower(r.Replace(s))
}

func containsTopic(ts []kafka.TopicState, name string) bool {
	for _, t := range ts {
		if t.Name == name {
			return true
		}
	}
	return false
}

// operationFor returns a distinct, valid ACL operation per index so that ACLs
// across permission variants do not collide on the same subject key.
func operationFor(i int) string {
	ops := []string{"read", "write", "describe", "alter"}
	return ops[i%len(ops)]
}

// aclPresent reports whether want is present in the listed ACLs, comparing each
// enum field in its CANONICAL parsed form so the comparison is robust to the
// adapter returning kmsg's canonical String() (e.g. "TOPIC", "READ") regardless
// of the case used on input.
func aclPresent(list []kafka.ACLState, want kafka.ACLState) bool {
	for _, got := range list {
		if aclEqual(got, want) {
			return true
		}
	}
	return false
}

func aclEqual(a, b kafka.ACLState) bool {
	return a.Principal == b.Principal &&
		a.Host == b.Host &&
		a.ResourceName == b.ResourceName &&
		canonResourceType(a.ResourceType) == canonResourceType(b.ResourceType) &&
		canonPattern(a.PatternType) == canonPattern(b.PatternType) &&
		canonOperation(a.Operation) == canonOperation(b.Operation) &&
		canonPermission(a.Permission) == canonPermission(b.Permission)
}

func canonResourceType(s string) kmsg.ACLResourceType {
	v, _ := kmsg.ParseACLResourceType(s)
	return v
}
func canonPattern(s string) kmsg.ACLResourcePatternType {
	v, _ := kmsg.ParseACLResourcePatternType(s)
	return v
}
func canonOperation(s string) kmsg.ACLOperation {
	v, _ := kmsg.ParseACLOperation(s)
	return v
}
func canonPermission(s string) kmsg.ACLPermissionType {
	v, _ := kmsg.ParseACLPermissionType(s)
	return v
}

// --- Quotas ---

// TestIntegration_QuotaRoundTrip exercises SetQuota -> ListQuotas -> DeleteQuota
// -> ListQuotas against the real broker for the active matrix cell (skipped via
// SkipWithoutCapability for a cell that lacks CapQuotas), using the standard
// AlterClientQuotas / DescribeClientQuotas APIs.
func TestIntegration_QuotaRoundTrip(t *testing.T) {
	cell, err := matrix.FromEnv()
	require.NoError(t, err)
	matrix.SkipWithoutCapability(t, cell, matrix.CapQuotas)

	client := startKafka(t)
	ctx := ctxT(t)

	entity := []kafka.QuotaEntityComponent{
		{Type: "user", Name: strPtr("itest-quota")},
	}

	// Set producer_byte_rate = 1000 for user=itest-quota.
	require.NoError(t, client.SetQuota(ctx, entity, map[string]float64{
		"producer_byte_rate": 1000,
	}), "SetQuota failed")

	// ListQuotas must include the entry we just set.
	//
	// Poll rather than read once. AlterClientQuotas is answered as soon as the
	// KRaft controller commits the record, but DescribeClientQuotas is served
	// from the broker's own metadata image, which applies that record
	// asynchronously. Measured on cp-8.3: the FIRST quota write against a
	// freshly started broker is invisible to an immediate read-back and lands
	// ~40-70ms later; every later write in the same container is visible at
	// once. (On a cold, still-warming broker the same lag was measured as high
	// as ~2s for topic metadata, hence the generous deadline.) Each test here
	// gets a brand-new container and does exactly one write, so it is always
	// the write that loses that race. The assertion itself is unchanged — only
	// the deadline is — because eventual visibility is the real contract of a
	// KRaft metadata write, not a weaker one.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		list, err := client.ListQuotas(ctx)
		assert.NoError(c, err, "ListQuotas after SetQuota failed")
		assert.True(c, quotaHasLimit(list, "user", "itest-quota", "producer_byte_rate", 1000),
			"ListQuotas did not return the expected producer_byte_rate=1000 for user itest-quota; got: %+v", list)
	}, 30*time.Second, 100*time.Millisecond)

	// DeleteQuota must remove the key.
	require.NoError(t, client.DeleteQuota(ctx, entity, []string{"producer_byte_rate"}),
		"DeleteQuota failed")

	// ListQuotas must no longer carry that entry (entity absent or limit key
	// removed). Same asynchronous metadata image, same bounded wait.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		list2, err := client.ListQuotas(ctx)
		assert.NoError(c, err, "ListQuotas after DeleteQuota failed")
		assert.False(c, quotaHasLimit(list2, "user", "itest-quota", "producer_byte_rate", 1000),
			"ListQuotas still returned producer_byte_rate=1000 for user itest-quota after DeleteQuota; got: %+v", list2)
	}, 30*time.Second, 100*time.Millisecond)
}

// strPtr is a helper that returns a pointer to s, for building QuotaEntityComponent.Name.
func strPtr(s string) *string { return &s }

// quotaHasLimit reports whether the list contains a quota for the given entity
// type+name with the specified limit key at the given value.
func quotaHasLimit(list []kafka.QuotaState, entityType, entityName, limitKey string, value float64) bool {
	for _, q := range list {
		for _, comp := range q.Entity {
			if comp.Type == entityType && comp.Name != nil && *comp.Name == entityName {
				if v, ok := q.Limits[limitKey]; ok && v == value {
					return true
				}
			}
		}
	}
	return false
}

// --- SCRAM credentials ---

// TestIntegration_ScramCredentialRoundTrip exercises
// UpsertScramCredential -> ListScramCredentials -> DeleteScramCredential ->
// ListScramCredentials against the real broker. AlterUserSCRAMCredentials /
// DescribeUserSCRAMCredentials are cluster-management APIs independent of
// which SASL mechanisms (if any) the broker's listeners are configured with,
// so this works against the plaintext, no-SASL testcontainers broker used by
// every other integration test here: the credential is written and read back
// from ZooKeeper-less KRaft metadata, never actually used to authenticate a
// connection.
func TestIntegration_ScramCredentialRoundTrip(t *testing.T) {
	cell, err := matrix.FromEnv()
	require.NoError(t, err)
	matrix.SkipWithoutCapability(t, cell, matrix.CapSCRAM)

	client := startKafka(t)
	ctx := ctxT(t)

	user := "itest-scram-" + sanitize(t.Name())

	// Upsert with Iterations left unset (0): the adapter must apply its
	// default rather than sending 0 to the broker.
	require.NoError(t, client.UpsertScramCredential(ctx, kafka.ScramUpsert{
		User:      user,
		Mechanism: "SCRAM-SHA-512",
		Password:  "s3cr3t-password-value",
	}), "UpsertScramCredential failed")

	// Read-back polls throughout: AlterUserScramCredentials is answered on
	// controller commit, DescribeUserScramCredentials is served from the
	// broker's metadata image slightly later. Only reads are retried; every
	// assertion below is unchanged.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		list, err := client.ListScramCredentials(ctx, user)
		if !assert.NoError(c, err, "ListScramCredentials after upsert failed") {
			return
		}
		if !assert.Len(c, list, 1, "expected exactly one credential for %q", user) {
			return
		}
		assert.Equal(c, user, list[0].User)
		assert.Equal(c, "SCRAM-SHA-512", list[0].Mechanism)
		assert.Greater(c, list[0].Iterations, int32(0), "Iterations must resolve to the adapter's default, not 0")
	}, 30*time.Second, 100*time.Millisecond)

	// A second mechanism for the same user is independent.
	require.NoError(t, client.UpsertScramCredential(ctx, kafka.ScramUpsert{
		User:       user,
		Mechanism:  "SCRAM-SHA-256",
		Iterations: 4096,
		Password:   "another-password-value",
	}), "UpsertScramCredential (second mechanism) failed")

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		list, err := client.ListScramCredentials(ctx, user)
		if !assert.NoError(c, err) {
			return
		}
		assert.Len(c, list, 2, "expected both mechanisms listed for %q", user)
	}, 30*time.Second, 100*time.Millisecond)

	// DeleteScramCredential removes only the targeted mechanism.
	require.NoError(t, client.DeleteScramCredential(ctx, user, "SCRAM-SHA-256"),
		"DeleteScramCredential failed")

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		list, err := client.ListScramCredentials(ctx, user)
		if !assert.NoError(c, err, "ListScramCredentials after delete failed") {
			return
		}
		if !assert.Len(c, list, 1, "expected only SCRAM-SHA-512 to remain for %q", user) {
			return
		}
		assert.Equal(c, "SCRAM-SHA-512", list[0].Mechanism)
	}, 30*time.Second, 100*time.Millisecond)

	// Deleting the remaining mechanism leaves the user with none, so a
	// filtered ListScramCredentials for that user returns empty (absent, not
	// an error).
	require.NoError(t, client.DeleteScramCredential(ctx, user, "SCRAM-SHA-512"))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		list, err := client.ListScramCredentials(ctx, user)
		if !assert.NoError(c, err) {
			return
		}
		assert.Empty(c, list, "user with no remaining SCRAM credentials must not appear in ListScramCredentials")
	}, 30*time.Second, 100*time.Millisecond)
}

// TestIntegration_ScramCredentialUnknownMechanismErrors confirms both
// UpsertScramCredential and DeleteScramCredential reject a non-canonical
// mechanism string loudly rather than silently coercing or ignoring it.
func TestIntegration_ScramCredentialUnknownMechanismErrors(t *testing.T) {
	cell, err := matrix.FromEnv()
	require.NoError(t, err)
	matrix.SkipWithoutCapability(t, cell, matrix.CapSCRAM)

	client := startKafka(t)
	ctx := ctxT(t)
	user := "itest-scram-bad-" + sanitize(t.Name())

	err = client.UpsertScramCredential(ctx, kafka.ScramUpsert{
		User: user, Mechanism: "SCRAM-SHA-1", Password: "whatever",
	})
	assert.Error(t, err, "unsupported mechanism must error on upsert")

	err = client.DeleteScramCredential(ctx, user, "SCRAM-SHA-1")
	assert.Error(t, err, "unsupported mechanism must error on delete")
}

func renderOps(ops []operations.Operation) string {
	var b strings.Builder
	for _, op := range ops {
		b.WriteString("\n  ")
		b.WriteString(string(op.Action))
		b.WriteString(" ")
		b.WriteString(op.Target)
		if op.Field != "" {
			b.WriteString(" field=" + op.Field + " from=" + op.From + " to=" + op.To)
		}
	}
	return b.String()
}

// TestPartitionAdminOnPlainBroker exercises the leader distribution requests
// against a single plain broker of the active matrix cell. There is nothing to
// reorder with one replica; the point is that every request is accepted and
// that a broker without Confluent Server's observers field is read correctly.
func TestPartitionAdminOnPlainBroker(t *testing.T) {
	c := startKafka(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	const topic = "partition-admin"
	require.NoError(t, c.CreateTopic(ctx, kafka.TopicSpec{Name: topic, Partitions: 3, ReplicationFactor: 1}))

	var layout []kafka.PartitionLayout
	require.Eventually(t, func() bool {
		l, err := c.TopicLayout(ctx, topic)
		if err != nil || len(l) != 3 {
			return false
		}
		for _, p := range l {
			if p.Leader < 0 {
				return false
			}
		}
		layout = l
		return true
	}, 30*time.Second, 500*time.Millisecond, "topic layout never settled")

	racks, err := c.BrokerRacks(ctx)
	require.NoError(t, err)
	require.Len(t, racks, 1)

	var identity []kafka.PartitionAssignment
	var all []int32
	for i, p := range layout {
		assert.Equal(t, int32(i), p.Partition, "layout must be sorted by partition")
		require.Len(t, p.Replicas, 1)
		assert.Contains(t, racks, p.Replicas[0])
		assert.Empty(t, p.Observers)
		identity = append(identity, kafka.PartitionAssignment{Partition: p.Partition, Replicas: p.Replicas})
		all = append(all, p.Partition)
	}

	require.NoError(t, c.ReassignPartitions(ctx, topic, identity), "an unchanged assignment must be accepted")
	require.NoError(t, c.ElectPreferredLeaders(ctx, topic, all), "ELECTION_NOT_NEEDED must not be an error")

	busy, err := c.HasReassignmentInFlight(ctx, topic)
	require.NoError(t, err)
	assert.False(t, busy)

	counts, err := c.LeaderCounts(ctx)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, counts[layout[0].Leader], 3)

	// Reading a missing topic must fail and must not create it.
	_, err = c.TopicLayout(ctx, topic+"-missing")
	require.Error(t, err)
	missing, err := c.GetTopic(ctx, topic+"-missing")
	require.NoError(t, err)
	assert.Nil(t, missing, "TopicLayout auto-created the topic")
}

// TestCanAlterCluster: the matrix brokers let the test principal do
// everything, so the answer must be "allowed and known" on every cell. A cell
// where known is false means the broker does not report authorized operations
// and doctor would only warn.
func TestCanAlterCluster(t *testing.T) {
	c := startKafka(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	allowed, known, err := c.CanAlterCluster(ctx)
	require.NoError(t, err)
	assert.True(t, known)
	assert.True(t, allowed)
}

// TestHasReassignmentInFlightLive checks the in-flight guard against a cluster
// that really has a reassignment in flight, which a single-broker matrix cell
// cannot produce. It is skipped unless it is pointed at such a cluster:
//
//	MONEDULA_LIVE_BOOTSTRAP        bootstrap servers (PLAINTEXT, no auth)
//	MONEDULA_LIVE_INFLIGHT_TOPIC   a topic with a reassignment in flight
//	MONEDULA_LIVE_IDLE_TOPIC       a topic with none (optional)
//
// hack/spike/leader-distribution/compose.yaml is such a cluster: stop a broker
// and reassign a partition onto it, and the reassignment never completes.
func TestHasReassignmentInFlightLive(t *testing.T) {
	bootstrap := os.Getenv("MONEDULA_LIVE_BOOTSTRAP")
	inflight := os.Getenv("MONEDULA_LIVE_INFLIGHT_TOPIC")
	if bootstrap == "" || inflight == "" {
		t.Skip("set MONEDULA_LIVE_BOOTSTRAP and MONEDULA_LIVE_INFLIGHT_TOPIC to run against a live cluster")
	}

	cluster := &v1alpha1.KafkaCluster{
		Spec: v1alpha1.KafkaClusterSpec{BootstrapServers: bootstrap},
	}
	c, err := New(cluster, secrets.FileEnvResolver{BaseDir: ""})
	require.NoError(t, err, "constructing franz client")
	t.Cleanup(c.Close)
	ctx := ctxT(t)

	busy, err := c.HasReassignmentInFlight(ctx, inflight)
	require.NoError(t, err)
	assert.True(t, busy, "topic %q has a reassignment in flight", inflight)

	if idle := os.Getenv("MONEDULA_LIVE_IDLE_TOPIC"); idle != "" {
		busy, err = c.HasReassignmentInFlight(ctx, idle)
		require.NoError(t, err)
		assert.False(t, busy, "topic %q has no reassignment in flight", idle)
	}
}
