package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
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
