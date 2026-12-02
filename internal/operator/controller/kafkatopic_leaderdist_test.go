package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/monedula-dev/monedula-gitops/internal/api/v1alpha1"
	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	kafkamock "github.com/monedula-dev/monedula-gitops/internal/kafka/mock"
	"github.com/monedula-dev/monedula-gitops/internal/leaderdist"
)

const ldTestConstraint = `{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":2,"constraints":{"rack":"dc2"}}],"observers":[]}`

// ldTopicFixture is a racked cluster whose topic has six preferred leaders all
// in dc1, a KafkaCluster declaring leader distribution over dc1 and dc2, and a
// KafkaTopic that already carries the finalizer so the first Reconcile reaches
// the leader distribution engine.
func ldTopicFixture(settle *metav1.Duration) (*kafkamock.Client, *v1alpha1.KafkaTopic, *v1alpha1.KafkaCluster) {
	k := kafkamock.New([]kafka.TopicState{
		{Name: "payments.orders", Partitions: 6, Config: map[string]string{leaderdist.ConstraintKey: ldTestConstraint}},
	}, nil)
	k.SetBrokerRacks(map[int32]string{1: "dc1", 2: "dc1", 4: "dc2", 5: "dc2"})
	var layout []kafka.PartitionLayout
	for i := int32(0); i < 6; i++ {
		layout = append(layout, kafka.PartitionLayout{Partition: i, Leader: 1, Replicas: []int32{1, 2, 4, 5}, ISR: []int32{1, 2, 4, 5}})
	}
	k.SetTopicLayout("payments.orders", layout)

	tp := topicObj("Enforce")
	tp.Spec.Partitions = 6
	controllerutil.AddFinalizer(tp, FinalizerName)
	c := topicCluster()
	c.Spec.Defaults = &v1alpha1.ClusterDefaults{ReplicaPlacement: &v1alpha1.ReplicaPlacement{
		Constraints:        v1alpha1.ReplicaPlacementBrokerDefault,
		LeaderDistribution: &v1alpha1.LeaderDistribution{Racks: []string{"dc1", "dc2"}, SettleTime: settle},
	}}
	return k, tp, c
}

func TestTopicReconcile_LeaderDistributionStatusAndRequeue(t *testing.T) {
	s := topicScheme(t)
	k, tp, c := ldTopicFixture(nil)
	cl := newTopicFakeClient(t, s, tp, c)
	r := &KafkaTopicReconciler{Client: cl, Scheme: s, Recorder: events.NewFakeRecorder(8), Clients: stubFactory{k: k}}
	ctx := context.Background()

	res, err := r.Reconcile(ctx, topicReq())
	require.NoError(t, err)

	var got v1alpha1.KafkaTopic
	require.NoError(t, cl.Get(ctx, topicReq().NamespacedName, &got))
	cond := meta.FindStatusCondition(got.Status.Conditions, v1alpha1.CondLeaderDistribution)
	require.NotNil(t, cond)
	assert.Equal(t, "Skewed", cond.Reason)
	require.NotNil(t, got.Status.LeaderDistribution)
	assert.Equal(t, map[string]int32{"dc1": 6, "dc2": 0}, got.Status.LeaderDistribution.PreferredLeadersByRack)
	assert.NotNil(t, got.Status.LeaderDistribution.SkewedSince)

	// The skew does not make the topic unready or drifted.
	assert.True(t, meta.IsStatusConditionTrue(got.Status.Conditions, v1alpha1.CondReady))
	assert.Equal(t, v1alpha1.PhaseReady, got.Status.Phase)

	// The settle time (30m) is longer than the resync interval (5m), so the
	// normal cadence wins.
	assert.Equal(t, resyncInterval(r.ResyncInterval), res.RequeueAfter)

	// A second pass keeps the clock.
	since := got.Status.LeaderDistribution.SkewedSince.DeepCopy()
	_, err = r.Reconcile(ctx, topicReq())
	require.NoError(t, err)
	require.NoError(t, cl.Get(ctx, topicReq().NamespacedName, &got))
	assert.True(t, since.Equal(got.Status.LeaderDistribution.SkewedSince))
}

func TestTopicReconcile_LeaderDistributionShortRequeue(t *testing.T) {
	s := topicScheme(t)
	k, tp, c := ldTopicFixture(&metav1.Duration{Duration: time.Minute})
	cl := newTopicFakeClient(t, s, tp, c)
	r := &KafkaTopicReconciler{Client: cl, Scheme: s, Clients: stubFactory{k: k}}

	res, err := r.Reconcile(context.Background(), topicReq())
	require.NoError(t, err)
	assert.Greater(t, res.RequeueAfter, time.Duration(0))
	assert.LessOrEqual(t, res.RequeueAfter, time.Minute)
}

func TestTopicReconcile_LeaderDistributionFailureDoesNotFailTheReconcile(t *testing.T) {
	s := topicScheme(t)
	k, tp, c := ldTopicFixture(nil)
	k.FailOn("HasReassignmentInFlight", "payments.orders", errors.New("boom"))
	cl := newTopicFakeClient(t, s, tp, c)
	r := &KafkaTopicReconciler{Client: cl, Scheme: s, Recorder: events.NewFakeRecorder(8), Clients: stubFactory{k: k}}
	ctx := context.Background()

	_, err := r.Reconcile(ctx, topicReq())
	require.NoError(t, err)

	var got v1alpha1.KafkaTopic
	require.NoError(t, cl.Get(ctx, topicReq().NamespacedName, &got))
	assert.True(t, meta.IsStatusConditionTrue(got.Status.Conditions, v1alpha1.CondReady))
	assert.Equal(t, v1alpha1.PhaseReady, got.Status.Phase)
	cond := meta.FindStatusCondition(got.Status.Conditions, v1alpha1.CondLeaderDistribution)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, "Failed", cond.Reason)
	assert.Contains(t, cond.Message, "boom")
}

// A pass in which the engine does not run (here: the spec fails validation)
// must carry the persisted settle clock and correction history over untouched.
func TestTopicReconcile_LeaderDistributionStateSurvivesAPassWithoutTheEngine(t *testing.T) {
	s := topicScheme(t)
	k, tp, c := ldTopicFixture(nil)
	tp.Spec.Partitions = -1 // fails validation, so the engine does not run
	since := metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
	corrected := metav1.NewTime(time.Now().Add(-48 * time.Hour).Truncate(time.Second))
	tp.Status = &v1alpha1.KafkaTopicStatus{LeaderDistribution: &v1alpha1.TopicLeaderDistributionStatus{
		ObservedPolicy: "fp", SkewedSince: &since, Corrections: []metav1.Time{corrected},
		PreferredLeadersByRack: map[string]int32{"dc1": 6},
	}}
	cl := newTopicFakeClient(t, s, tp, c)
	r := &KafkaTopicReconciler{Client: cl, Scheme: s, Clients: stubFactory{k: k}}
	ctx := context.Background()

	_, _ = r.Reconcile(ctx, topicReq())

	var got v1alpha1.KafkaTopic
	require.NoError(t, cl.Get(ctx, topicReq().NamespacedName, &got))
	require.NotNil(t, got.Status)
	assert.True(t, meta.IsStatusConditionTrue(got.Status.Conditions, v1alpha1.CondValidationFailed), "the engine must not have run")
	require.NotNil(t, got.Status.LeaderDistribution)
	assert.Equal(t, "fp", got.Status.LeaderDistribution.ObservedPolicy)
	require.NotNil(t, got.Status.LeaderDistribution.SkewedSince)
	assert.True(t, since.Equal(got.Status.LeaderDistribution.SkewedSince))
	require.Len(t, got.Status.LeaderDistribution.Corrections, 1)
	assert.True(t, corrected.Equal(&got.Status.LeaderDistribution.Corrections[0]))
	assert.Empty(t, k.Calls())
}

// A topic whose spec fails validation never reaches the engine.
func TestTopicReconcile_LeaderDistributionDoesNotRunWhenTheSpecFailsValidation(t *testing.T) {
	s := topicScheme(t)
	k, tp, c := ldTopicFixture(&metav1.Duration{})
	tp.Spec.Partitions = -1
	block := ldPersistedBlock(time.Now().Add(-time.Hour))
	tp.Status = &v1alpha1.KafkaTopicStatus{LeaderDistribution: block}
	cl := newTopicFakeClient(t, s, tp, c)
	probe := &ldProbeClient{Client: k}
	r := &KafkaTopicReconciler{Client: cl, Scheme: s, Clients: stubFactory{k: probe}}

	_, _ = r.Reconcile(context.Background(), topicReq())
	got := ldGet(t, cl)
	require.True(t, meta.IsStatusConditionTrue(got.Status.Conditions, v1alpha1.CondValidationFailed))
	assert.Zero(t, probe.reads, "the engine did not run")
	assert.True(t, apiequality.Semantic.DeepEqual(block, got.Status.LeaderDistribution), "the block is kept")
}

func TestLeaderDistributionRunsOnlyForAReconcileThatSucceededWithoutValidationFailure(t *testing.T) {
	seen := func(conds ...metav1.Condition) *v1alpha1.KafkaTopicStatus {
		return &v1alpha1.KafkaTopicStatus{ObservedTopic: &v1alpha1.ObservedTopic{}, Conditions: conds}
	}
	failed := metav1.Condition{Type: v1alpha1.CondValidationFailed, Status: metav1.ConditionTrue}
	assert.True(t, ldShouldRun(nil, seen()))
	assert.False(t, ldShouldRun(errors.New("boom"), seen()), "a failed reconcile")
	assert.False(t, ldShouldRun(nil, &v1alpha1.KafkaTopicStatus{}), "no observed topic")
	assert.False(t, ldShouldRun(nil, seen(failed)), "validation failed even though the topic was observed")
}

// The in-memory record of a topic is dropped when the topic is deleted, so a
// topic created again under the same name starts with no history.
func TestTopicReconcile_TheMemoryOfATopicIsForgottenWhenItIsDeleted(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	key := "ns1/orders"
	remember := func(r *KafkaTopicReconciler) *v1alpha1.TopicLeaderDistributionStatus {
		before := ldPersistedBlock(now.Add(-2 * time.Hour))
		next := ldPersistedBlock(now.Add(-2*time.Hour), now.Add(-time.Hour))
		r.ldMem.remember(key, before, next, now)
		require.Len(t, r.ldMem.merge(key, before, now).Corrections, 1, "the record is in place")
		return before
	}

	t.Run("finalizer path", func(t *testing.T) {
		k := kafkamock.New(seededTopics("payments.orders"), nil)
		cl, s := deleteSetup(t, "Orphan", nil, k)
		r := &KafkaTopicReconciler{Client: cl, Scheme: s, Clients: stubFactory{k: k}}
		before := remember(r)
		_, err := r.Reconcile(context.Background(), topicReq())
		require.NoError(t, err)
		var got v1alpha1.KafkaTopic
		require.Error(t, cl.Get(context.Background(), topicReq().NamespacedName, &got), "the object is gone")
		assert.Equal(t, before, r.ldMem.merge(key, before, now), "a topic created again starts with no history")
	})

	t.Run("object not found", func(t *testing.T) {
		s := topicScheme(t)
		cl := newTopicFakeClient(t, s)
		r := &KafkaTopicReconciler{Client: cl, Scheme: s, Clients: stubFactory{k: kafkamock.New(nil, nil)}}
		before := remember(r)
		_, err := r.Reconcile(context.Background(), topicReq())
		require.NoError(t, err)
		assert.Equal(t, before, r.ldMem.merge(key, before, now), "a topic created again starts with no history")
	})
}

// ldProbeClient wraps the mock to observe and perturb what the engine does:
// it counts the engine's reads, panics on demand, and can insist on a live
// context.
type ldProbeClient struct {
	*kafkamock.Client
	reads         int
	panicOnRead   bool
	requireLiveCx bool
}

func (p *ldProbeClient) HasReassignmentInFlight(ctx context.Context, topic string) (bool, error) {
	p.reads++
	if p.panicOnRead {
		panic("probe panic")
	}
	if p.requireLiveCx {
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	return p.Client.HasReassignmentInFlight(ctx, topic)
}

func (p *ldProbeClient) TopicLayout(ctx context.Context, topic string) ([]kafka.PartitionLayout, error) {
	if p.requireLiveCx {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	return p.Client.TopicLayout(ctx, topic)
}

func ldSkewLayout(k *kafkamock.Client) {
	var layout []kafka.PartitionLayout
	for i := int32(0); i < 6; i++ {
		layout = append(layout, kafka.PartitionLayout{Partition: i, Leader: 1, Replicas: []int32{1, 2, 4, 5}, ISR: []int32{1, 2, 4, 5}})
	}
	k.SetTopicLayout("payments.orders", layout)
}

var ldTestPolicy = leaderdist.Fingerprint([]string{"dc1", "dc2"}, 30*time.Minute)

func ldSecs(t time.Time) metav1.Time { return metav1.NewTime(t.Truncate(time.Second)) }

// ldPersistedBlock is a block with a running clock and the given corrections,
// under the policy of the default fixture.
func ldPersistedBlock(since time.Time, corrections ...time.Time) *v1alpha1.TopicLeaderDistributionStatus {
	b := &v1alpha1.TopicLeaderDistributionStatus{
		ObservedPolicy:         ldTestPolicy,
		PreferredLeadersByRack: map[string]int32{"dc1": 6, "dc2": 0},
	}
	st := ldSecs(since)
	b.SkewedSince = &st
	for _, c := range corrections {
		b.Corrections = append(b.Corrections, ldSecs(c))
	}
	return b
}

func ldGet(t *testing.T, cl client.Client) v1alpha1.KafkaTopic {
	t.Helper()
	var got v1alpha1.KafkaTopic
	require.NoError(t, cl.Get(context.Background(), topicReq().NamespacedName, &got))
	return got
}

func ldMutations(k *kafkamock.Client) int {
	n := 0
	for _, c := range k.Calls() {
		if strings.HasPrefix(c, "ReassignPartitions") {
			n++
		}
	}
	return n
}

func ldEvents(rec *events.FakeRecorder) []string {
	var out []string
	for _, e := range drainEvents(rec) {
		if strings.Contains(e, "LeaderDistribution") {
			out = append(out, e)
		}
	}
	return out
}

// Every early error path rewrites the whole status, so each must carry the
// leader distribution block over untouched: it holds the settle clock and the
// correction history.
func TestTopicReconcile_ErrorPathsKeepTheLeaderDistributionBlock(t *testing.T) {
	now := time.Now()
	block := func() *v1alpha1.TopicLeaderDistributionStatus {
		return ldPersistedBlock(now.Add(-time.Hour), now.Add(-20*time.Hour), now.Add(-10*time.Hour), now.Add(-2*time.Hour))
	}
	cases := []struct {
		name  string
		build func(t *testing.T) (client.Client, *KafkaTopicReconciler, string)
		err   bool
	}{
		{"ClusterNotFound", func(t *testing.T) (client.Client, *KafkaTopicReconciler, string) {
			s := topicScheme(t)
			_, tp, _ := ldTopicFixture(nil)
			tp.Status = &v1alpha1.KafkaTopicStatus{LeaderDistribution: block()}
			cl := newTopicFakeClient(t, s, tp)
			return cl, &KafkaTopicReconciler{Client: cl, Scheme: s, Clients: stubFactory{}}, "ns1/orders"
		}, true},
		{"ClientsBuildFailed", func(t *testing.T) (client.Client, *KafkaTopicReconciler, string) {
			s := topicScheme(t)
			_, tp, c := ldTopicFixture(nil)
			tp.Status = &v1alpha1.KafkaTopicStatus{LeaderDistribution: block()}
			cl := newTopicFakeClient(t, s, tp, c)
			return cl, &KafkaTopicReconciler{Client: cl, Scheme: s, Clients: stubFactory{err: errors.New("secret unreadable")}}, "ns1/orders"
		}, true},
		{"DuplicateIdentity", func(t *testing.T) (client.Client, *KafkaTopicReconciler, string) {
			s := topicScheme(t)
			_, tp, c := ldTopicFixture(nil)
			tp.CreationTimestamp = metav1.NewTime(now)
			tp.UID = "uid-newer"
			tp.Status = &v1alpha1.KafkaTopicStatus{LeaderDistribution: block()}
			older := stampedTopic("ns1", "orders-old", "prod", "payments.orders", metav1.NewTime(now.Add(-time.Hour)))
			cl := dupFakeClient(t, s, tp, older, c)
			return cl, &KafkaTopicReconciler{Client: cl, Scheme: s, Clients: stubFactory{k: kafkamock.New(nil, nil)}}, "ns1/orders"
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cl, r, _ := tc.build(t)
			_, err := r.Reconcile(context.Background(), topicReq())
			assert.Equal(t, tc.err, err != nil)
			got := ldGet(t, cl)
			require.NotNil(t, got.Status)
			assert.Equal(t, v1alpha1.PhaseError, got.Status.Phase, "the error path must have run")
			require.NotNil(t, got.Status.LeaderDistribution, "the block was wiped")
			assert.True(t, apiequality.Semantic.DeepEqual(block(), got.Status.LeaderDistribution),
				"want %+v got %+v", block(), got.Status.LeaderDistribution)
		})
	}
}

func TestTopicReconcile_LeaderDistributionPanicDoesNotFailTheReconcile(t *testing.T) {
	s := topicScheme(t)
	k, tp, c := ldTopicFixture(nil)
	block := ldPersistedBlock(time.Now().Add(-time.Hour), time.Now().Add(-5*time.Hour))
	tp.Status = &v1alpha1.KafkaTopicStatus{LeaderDistribution: block}
	cl := newTopicFakeClient(t, s, tp, c)
	probe := &ldProbeClient{Client: k, panicOnRead: true}
	r := &KafkaTopicReconciler{Client: cl, Scheme: s, Recorder: events.NewFakeRecorder(8), Clients: stubFactory{k: probe}}

	require.NotPanics(t, func() {
		_, err := r.Reconcile(context.Background(), topicReq())
		require.NoError(t, err)
	})
	got := ldGet(t, cl)
	assert.True(t, meta.IsStatusConditionTrue(got.Status.Conditions, v1alpha1.CondReady))
	assert.Equal(t, v1alpha1.PhaseReady, got.Status.Phase)
	cond := meta.FindStatusCondition(got.Status.Conditions, v1alpha1.CondLeaderDistribution)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, "Failed", cond.Reason)
	assert.Contains(t, cond.Message, "probe panic")
	assert.True(t, apiequality.Semantic.DeepEqual(block, got.Status.LeaderDistribution), "the history is kept")
}

// ldUnpersistedFixture is a reconciler whose status writes always fail, over a
// topic whose persisted block is stale by construction: it never changes.
func ldUnpersistedFixture(t *testing.T, clock *time.Time, seed *v1alpha1.TopicLeaderDistributionStatus) (*kafkamock.Client, *KafkaTopicReconciler, *events.FakeRecorder) {
	t.Helper()
	s := topicScheme(t)
	k, tp, c := ldTopicFixture(nil)
	tp.Status = &v1alpha1.KafkaTopicStatus{LeaderDistribution: seed}
	base := newTopicFakeClient(t, s, tp, c)
	cl := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		SubResourceUpdate: func(context.Context, client.Client, string, client.Object, ...client.SubResourceUpdateOption) error {
			return errors.New("injected: status write failed")
		},
	})
	rec := events.NewFakeRecorder(32)
	r := &KafkaTopicReconciler{Client: cl, Scheme: s, Recorder: rec, Clients: stubFactory{k: k}, now: func() time.Time { return *clock }}
	return k, r, rec
}

func TestTopicReconcile_AnUnpersistedCorrectionStillRestartsTheSettleTime(t *testing.T) {
	clock := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	k, r, _ := ldUnpersistedFixture(t, &clock, ldPersistedBlock(clock.Add(-2*time.Hour)))

	_, err := r.Reconcile(context.Background(), topicReq())
	require.Error(t, err, "the status write was meant to fail")
	require.Equal(t, 1, ldMutations(k), "the settled skew is corrected")

	// The skew comes back, and the object still carries the old clock.
	for i := 1; i <= 3; i++ {
		ldSkewLayout(k)
		clock = clock.Add(time.Minute)
		_, _ = r.Reconcile(context.Background(), topicReq())
		assert.Equal(t, 1, ldMutations(k), "pass %d: the correction that was not persisted must still restart the settle time", i)
	}
}

func TestTopicReconcile_AnUnpersistedCorrectionCountsTowardsFlapDetection(t *testing.T) {
	clock := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	seed := ldPersistedBlock(clock.Add(-2*time.Hour), clock.Add(-3*time.Hour), clock.Add(-2*time.Hour))
	k, r, rec := ldUnpersistedFixture(t, &clock, seed)

	_, err := r.Reconcile(context.Background(), topicReq())
	require.Error(t, err)
	require.Equal(t, 1, ldMutations(k), "the third correction in the window is still allowed")
	drainEvents(rec)

	ldSkewLayout(k)
	clock = clock.Add(time.Minute)
	_, _ = r.Reconcile(context.Background(), topicReq())
	assert.Equal(t, 1, ldMutations(k), "three corrections in the window pause the topic")
	assert.True(t, findEvent(ldEvents(rec), "Warning", "LeaderDistributionContested"), "the topic is reported Contested")
}

func TestTopicReconcile_AStaleObjectWithoutTheLastCorrectionDoesNotCorrectAgain(t *testing.T) {
	s := topicScheme(t)
	k, tp, c := ldTopicFixture(nil)
	clock := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	seed := ldPersistedBlock(clock.Add(-2 * time.Hour))
	tp.Status = &v1alpha1.KafkaTopicStatus{LeaderDistribution: seed}
	cl := newTopicFakeClient(t, s, tp, c)
	r := &KafkaTopicReconciler{Client: cl, Scheme: s, Clients: stubFactory{k: k}, now: func() time.Time { return clock }}
	ctx := context.Background()

	_, err := r.Reconcile(ctx, topicReq())
	require.NoError(t, err)
	require.Equal(t, 1, ldMutations(k))
	require.Len(t, ldGet(t, cl).Status.LeaderDistribution.Corrections, 1)

	// The next pass reads an object from before the correction was written.
	got := ldGet(t, cl)
	got.Status.LeaderDistribution = seed.DeepCopy()
	require.NoError(t, cl.Status().Update(ctx, &got))
	ldSkewLayout(k)
	clock = clock.Add(time.Minute)

	_, err = r.Reconcile(ctx, topicReq())
	require.NoError(t, err)
	assert.Equal(t, 1, ldMutations(k), "no second reassignment")
	after := ldGet(t, cl).Status.LeaderDistribution
	require.Len(t, after.Corrections, 1, "the remembered correction is back in the history")
	require.NotNil(t, after.SkewedSince)
	assert.True(t, after.SkewedSince.Time.After(clock.Add(-time.Second)), "the settle clock restarted")
}

func TestTopicReconcile_LeaderDistributionIsNotEnforcedInDetectOnly(t *testing.T) {
	s := topicScheme(t)
	k, tp, c := ldTopicFixture(&metav1.Duration{})
	tp.Spec.Reconciliation = &v1alpha1.Reconciliation{Mode: "DetectOnly"}
	cl := newTopicFakeClient(t, s, tp, c)
	r := &KafkaTopicReconciler{Client: cl, Scheme: s, Clients: stubFactory{k: k}}

	_, err := r.Reconcile(context.Background(), topicReq())
	require.NoError(t, err)
	assert.Empty(t, k.Calls(), "no mutating Kafka call")
	cond := meta.FindStatusCondition(ldGet(t, cl).Status.Conditions, v1alpha1.CondLeaderDistribution)
	require.NotNil(t, cond)
	assert.Equal(t, "Skewed", cond.Reason)
}

func TestTopicReconcile_LeaderDistributionIsNotEnforcedWhenTheTopicIsNotReady(t *testing.T) {
	s := topicScheme(t)
	k, tp, c := ldTopicFixture(&metav1.Duration{})
	tp.Spec.Partitions = 3 // fewer than the 6 live: rejected, Ready False, nil error
	cl := newTopicFakeClient(t, s, tp, c)
	r := &KafkaTopicReconciler{Client: cl, Scheme: s, Clients: stubFactory{k: k}}

	_, err := r.Reconcile(context.Background(), topicReq())
	require.NoError(t, err)
	got := ldGet(t, cl)
	require.True(t, meta.IsStatusConditionFalse(got.Status.Conditions, v1alpha1.CondReady), "the topic must not be ready")
	cond := meta.FindStatusCondition(got.Status.Conditions, v1alpha1.CondLeaderDistribution)
	require.NotNil(t, cond, "the skew is still reported")
	assert.Equal(t, "Skewed", cond.Reason)
	assert.Equal(t, 0, ldMutations(k), "a topic whose own reconcile failed is not corrected")
}

func TestTopicReconcile_LeaderDistributionDoesNotRunWhenTheReconcileFails(t *testing.T) {
	s := topicScheme(t)
	k, tp, c := ldTopicFixture(&metav1.Duration{})
	k.FailOn("ListACLs", "", errors.New("broker down"))
	block := ldPersistedBlock(time.Now().Add(-time.Hour), time.Now().Add(-5*time.Hour))
	tp.Status = &v1alpha1.KafkaTopicStatus{LeaderDistribution: block}
	cl := newTopicFakeClient(t, s, tp, c)
	probe := &ldProbeClient{Client: k}
	r := &KafkaTopicReconciler{Client: cl, Scheme: s, Clients: stubFactory{k: probe}}

	_, err := r.Reconcile(context.Background(), topicReq())
	require.Error(t, err)
	assert.Zero(t, probe.reads, "the engine did not run")
	assert.True(t, apiequality.Semantic.DeepEqual(block, ldGet(t, cl).Status.LeaderDistribution), "the block is kept")
}

func TestTopicReconcile_LeaderDistributionEngineGetsALiveContext(t *testing.T) {
	s := topicScheme(t)
	k, tp, c := ldTopicFixture(nil)
	cl := newTopicFakeClient(t, s, tp, c)
	probe := &ldProbeClient{Client: k, requireLiveCx: true}
	r := &KafkaTopicReconciler{Client: cl, Scheme: s, Clients: stubFactory{k: probe}}

	_, err := r.Reconcile(context.Background(), topicReq())
	require.NoError(t, err)
	assert.Positive(t, probe.reads)
	cond := meta.FindStatusCondition(ldGet(t, cl).Status.Conditions, v1alpha1.CondLeaderDistribution)
	require.NotNil(t, cond)
	assert.Equal(t, "Skewed", cond.Reason, "a cancelled context would have made the read fail")
}

func TestTopicReconcile_LeaderDistributionEventsOnlyOnATransition(t *testing.T) {
	t.Run("Contested warns once", func(t *testing.T) {
		s := topicScheme(t)
		k, tp, c := ldTopicFixture(nil)
		now := time.Now()
		tp.Status = &v1alpha1.KafkaTopicStatus{LeaderDistribution: ldPersistedBlock(now.Add(-time.Hour),
			now.Add(-20*time.Hour), now.Add(-10*time.Hour), now.Add(-2*time.Hour))}
		cl := newTopicFakeClient(t, s, tp, c)
		rec := events.NewFakeRecorder(32)
		r := &KafkaTopicReconciler{Client: cl, Scheme: s, Recorder: rec, Clients: stubFactory{k: k}}

		_, err := r.Reconcile(context.Background(), topicReq())
		require.NoError(t, err)
		evs := ldEvents(rec)
		require.Len(t, evs, 1)
		assert.True(t, findEvent(evs, "Warning", "LeaderDistributionContested"))

		_, err = r.Reconcile(context.Background(), topicReq())
		require.NoError(t, err)
		assert.Empty(t, ldEvents(rec), "the same reason on the next pass is not announced again")
	})
	t.Run("Failed warns once", func(t *testing.T) {
		s := topicScheme(t)
		k, tp, c := ldTopicFixture(nil)
		k.FailOn("HasReassignmentInFlight", "payments.orders", errors.New("boom"))
		cl := newTopicFakeClient(t, s, tp, c)
		rec := events.NewFakeRecorder(32)
		r := &KafkaTopicReconciler{Client: cl, Scheme: s, Recorder: rec, Clients: stubFactory{k: k}}

		_, err := r.Reconcile(context.Background(), topicReq())
		require.NoError(t, err)
		evs := ldEvents(rec)
		require.Len(t, evs, 1)
		assert.True(t, findEvent(evs, "Warning", "LeaderDistributionFailed"))

		_, err = r.Reconcile(context.Background(), topicReq())
		require.NoError(t, err)
		assert.Empty(t, ldEvents(rec))
	})
	t.Run("Corrected is announced once", func(t *testing.T) {
		s := topicScheme(t)
		k, tp, c := ldTopicFixture(&metav1.Duration{})
		cl := newTopicFakeClient(t, s, tp, c)
		rec := events.NewFakeRecorder(32)
		r := &KafkaTopicReconciler{Client: cl, Scheme: s, Recorder: rec, Clients: stubFactory{k: k}}

		_, err := r.Reconcile(context.Background(), topicReq())
		require.NoError(t, err)
		evs := ldEvents(rec)
		require.Len(t, evs, 1)
		assert.True(t, findEvent(evs, "Normal", "LeaderDistributionCorrected"))

		_, err = r.Reconcile(context.Background(), topicReq())
		require.NoError(t, err)
		assert.Empty(t, ldEvents(rec))
	})
}

func TestLeaderDistributionMemoryMergesPrunesAndForgets(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 123, time.UTC)
	var m ldMemory
	old, recent := now.Add(-25*time.Hour), now.Add(-time.Hour)
	before := ldPersistedBlock(now.Add(-2*time.Hour), now.Add(-5*time.Hour))
	next := before.DeepCopy()
	next.Corrections = append(next.Corrections, ldSecs(recent), ldSecs(old))
	m.remember("ns/a", before, next, now)

	got := m.merge("ns/a", before, now)
	require.Len(t, got.Corrections, 2, "the old one is pruned, the known one is not duplicated")
	assert.True(t, got.Corrections[0].Time.Before(got.Corrections[1].Time), "oldest first")
	assert.Nil(t, got.SkewedSince, "the remembered correction is newer than the clock")
	assert.NotNil(t, before.SkewedSince, "the input is not modified")
	assert.Equal(t, got, m.merge("ns/a", got, now), "nothing to add the second time round")

	assert.Equal(t, before, m.merge("ns/b", before, now), "an unknown topic is left alone")
	m.forget("ns/a")
	assert.Equal(t, before, m.merge("ns/a", before, now))

	m.remember("ns/a", before, next, now)
	m.remember("ns/a", next, nil, now)
	assert.Equal(t, before, m.merge("ns/a", before, now), "no block means no record")
}
