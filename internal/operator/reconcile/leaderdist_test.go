package reconcile

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/monedula-dev/monedula-gitops/internal/api/v1alpha1"
	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	kafkamock "github.com/monedula-dev/monedula-gitops/internal/kafka/mock"
	"github.com/monedula-dev/monedula-gitops/internal/leaderdist"
)

const ldConstraint = `{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":2,"constraints":{"rack":"dc2"}}],"observers":[]}`

var ldNow = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

func ldPart(id int32, replicas ...int32) kafka.PartitionLayout {
	return kafka.PartitionLayout{Partition: id, Leader: replicas[0], Replicas: replicas, ISR: replicas}
}

// ldFixture is a racked cluster with one topic whose six preferred leaders
// all sit in dc1.
func ldFixture() (*kafkamock.Client, *v1alpha1.KafkaTopic, *v1alpha1.KafkaCluster) {
	k := kafkamock.New([]kafka.TopicState{
		{Name: "orders", Partitions: 6, Config: map[string]string{leaderdist.ConstraintKey: ldConstraint}},
	}, nil)
	k.SetBrokerRacks(map[int32]string{1: "dc1", 2: "dc1", 4: "dc2", 5: "dc2"})
	var layout []kafka.PartitionLayout
	for i := int32(0); i < 6; i++ {
		layout = append(layout, ldPart(i, 1, 2, 4, 5))
	}
	k.SetTopicLayout("orders", layout)

	topic := &v1alpha1.KafkaTopic{}
	topic.Name, topic.Namespace, topic.Generation = "orders", "default", 3
	topic.Spec.TopicName = "orders"
	cluster := &v1alpha1.KafkaCluster{}
	cluster.Spec.Defaults = &v1alpha1.ClusterDefaults{ReplicaPlacement: &v1alpha1.ReplicaPlacement{
		Constraints:        v1alpha1.ReplicaPlacementBrokerDefault,
		LeaderDistribution: &v1alpha1.LeaderDistribution{Racks: []string{"dc1", "dc2"}},
	}}
	return k, topic, cluster
}

func ldRun(t *testing.T, k kafka.AdminClient, topic *v1alpha1.KafkaTopic, cluster *v1alpha1.KafkaCluster,
	prev *v1alpha1.KafkaTopicStatus, now time.Time, enforce bool) (v1alpha1.KafkaTopicStatus, LeaderDistributionOutcome) {
	t.Helper()
	st := v1alpha1.KafkaTopicStatus{}
	var prevLD *v1alpha1.TopicLeaderDistributionStatus
	if prev != nil {
		st.Conditions = append([]metav1.Condition(nil), prev.Conditions...)
		prevLD = prev.LeaderDistribution
	}
	out := ReconcileLeaderDistribution(context.Background(), &st, prevLD, topic, cluster, k, now, enforce)
	return st, out
}

func ldCond(t *testing.T, st v1alpha1.KafkaTopicStatus) *metav1.Condition {
	t.Helper()
	c := meta.FindStatusCondition(st.Conditions, v1alpha1.CondLeaderDistribution)
	require.NotNil(t, c)
	return c
}

func TestLeaderDistributionWaitsThenCorrectsThenIsBalanced(t *testing.T) {
	k, topic, cluster := ldFixture()

	st1, out1 := ldRun(t, k, topic, cluster, nil, ldNow, true)
	c := ldCond(t, st1)
	assert.Equal(t, metav1.ConditionFalse, c.Status)
	assert.Equal(t, leaderdist.ReasonSkewed, c.Reason)
	assert.Equal(t, int64(3), c.ObservedGeneration)
	assert.Equal(t, map[string]int32{"dc1": 6, "dc2": 0}, st1.LeaderDistribution.PreferredLeadersByRack)
	assert.Equal(t, ldNow, st1.LeaderDistribution.SkewedSince.Time)
	assert.Equal(t, 30*time.Minute, out1.RequeueAfter)
	assert.Empty(t, k.Calls(), "nothing is changed before the settle time is over")

	st2, out2 := ldRun(t, k, topic, cluster, &st1, ldNow.Add(31*time.Minute), true)
	c = ldCond(t, st2)
	assert.Equal(t, metav1.ConditionTrue, c.Status)
	assert.Equal(t, leaderdist.ReasonCorrected, c.Reason)
	assert.True(t, out2.Transitioned)
	assert.Equal(t, map[string]int32{"dc1": 3, "dc2": 3}, st2.LeaderDistribution.PreferredLeadersByRack)
	assert.Equal(t, map[string]int32{"dc1": 3, "dc2": 3}, st2.LeaderDistribution.LeadersByRack)
	assert.Nil(t, st2.LeaderDistribution.SkewedSince)
	require.Len(t, st2.LeaderDistribution.Corrections, 1)
	assert.Equal(t, []string{"ReassignPartitions orders", "ElectPreferredLeaders orders"}, k.Calls())

	st3, out3 := ldRun(t, k, topic, cluster, &st2, ldNow.Add(36*time.Minute), true)
	c = ldCond(t, st3)
	assert.Equal(t, metav1.ConditionTrue, c.Status)
	assert.Equal(t, leaderdist.ReasonBalanced, c.Reason)
	assert.Zero(t, out3.RequeueAfter)
	assert.Len(t, st3.LeaderDistribution.Corrections, 1, "the history is kept")
	assert.Len(t, k.Calls(), 2, "a balanced topic is left alone")
}

func TestLeaderDistributionDetectOnlyNeverCorrects(t *testing.T) {
	k, topic, cluster := ldFixture()
	st1, _ := ldRun(t, k, topic, cluster, nil, ldNow, false)
	st2, _ := ldRun(t, k, topic, cluster, &st1, ldNow.Add(2*time.Hour), false)
	assert.Equal(t, leaderdist.ReasonSkewed, ldCond(t, st2).Reason)
	assert.Equal(t, ldNow, st2.LeaderDistribution.SkewedSince.Time)
	assert.Empty(t, k.Calls())
}

func TestLeaderDistributionPausesAFlappingTopic(t *testing.T) {
	k, topic, cluster := ldFixture()
	prev := v1alpha1.KafkaTopicStatus{LeaderDistribution: &v1alpha1.TopicLeaderDistributionStatus{
		ObservedPolicy: leaderdist.Fingerprint([]string{"dc1", "dc2"}, 30*time.Minute),
		SkewedSince:    &metav1.Time{Time: ldNow.Add(-time.Hour)},
		Corrections: []metav1.Time{
			{Time: ldNow.Add(-20 * time.Hour)}, {Time: ldNow.Add(-10 * time.Hour)}, {Time: ldNow.Add(-2 * time.Hour)},
		},
	}}
	st, out := ldRun(t, k, topic, cluster, &prev, ldNow, true)
	c := ldCond(t, st)
	assert.Equal(t, metav1.ConditionFalse, c.Status)
	assert.Equal(t, leaderdist.ReasonContested, c.Reason)
	assert.Equal(t, 4*time.Hour, out.RequeueAfter)
	assert.Empty(t, k.Calls())
}

func TestLeaderDistributionDefersToAReassignmentInFlightAndRestartsTheSettleTime(t *testing.T) {
	k, topic, cluster := ldFixture()
	k.SetReassignmentInFlight("orders", true)
	prev := v1alpha1.KafkaTopicStatus{LeaderDistribution: &v1alpha1.TopicLeaderDistributionStatus{
		ObservedPolicy: leaderdist.Fingerprint([]string{"dc1", "dc2"}, 30*time.Minute),
		SkewedSince:    &metav1.Time{Time: ldNow.Add(-2 * time.Hour)},
	}}
	st, out := ldRun(t, k, topic, cluster, &prev, ldNow, true)
	assert.Equal(t, leaderdist.ReasonSkewed, ldCond(t, st).Reason)
	assert.Equal(t, leaderdist.InFlightRecheck, out.RequeueAfter)
	assert.Nil(t, st.LeaderDistribution.SkewedSince, "the layout after a reassignment is a new one, so the settle time starts over")
	assert.Empty(t, k.Calls())
}

func TestLeaderDistributionReportsARejectedReassignment(t *testing.T) {
	k, topic, cluster := ldFixture()
	cluster.Spec.Defaults.ReplicaPlacement.LeaderDistribution.SettleTime = &metav1.Duration{}
	k.FailOn("ReassignPartitions", "orders", errors.New("CLUSTER_AUTHORIZATION_FAILED"))
	st, _ := ldRun(t, k, topic, cluster, nil, ldNow, true)
	c := ldCond(t, st)
	assert.Equal(t, metav1.ConditionFalse, c.Status)
	assert.Equal(t, leaderdist.ReasonFailed, c.Reason)
	assert.Contains(t, c.Message, "CLUSTER_AUTHORIZATION_FAILED")
	assert.Contains(t, c.Message, "Alter on the cluster")
	assert.Empty(t, st.LeaderDistribution.Corrections, "a failed attempt is not a correction")
	assert.NotNil(t, st.LeaderDistribution.SkewedSince, "the skew is still there")
}

func TestLeaderDistributionSkipsAndOptsOut(t *testing.T) {
	k, topic, cluster := ldFixture()
	no := false
	topic.Spec.LeaderDistribution = &v1alpha1.TopicLeaderDistribution{Enabled: &no}
	st, _ := ldRun(t, k, topic, cluster, nil, ldNow, true)
	c := ldCond(t, st)
	assert.Equal(t, metav1.ConditionUnknown, c.Status)
	assert.Equal(t, leaderdist.ReasonSkipped, c.Reason)
	assert.Contains(t, c.Message, "opted out")
	assert.Nil(t, st.LeaderDistribution)

	k2 := kafkamock.New([]kafka.TopicState{{Name: "orders", Partitions: 1}}, nil) // no constraint stamped
	k2.SetBrokerRacks(map[int32]string{1: "dc1", 2: "dc1", 4: "dc2", 5: "dc2"})
	k2.SetTopicLayout("orders", []kafka.PartitionLayout{ldPart(0, 1, 2, 4, 5)})
	topic.Spec.LeaderDistribution = nil
	st, _ = ldRun(t, k2, topic, cluster, nil, ldNow, true)
	c = ldCond(t, st)
	assert.Equal(t, metav1.ConditionUnknown, c.Status)
	assert.Contains(t, c.Message, leaderdist.SkipNoConstraint)
}

func TestLeaderDistributionIsRemovedWhenTheClusterDeclaresNone(t *testing.T) {
	k, topic, cluster := ldFixture()
	st1, _ := ldRun(t, k, topic, cluster, nil, ldNow, true)
	cluster.Spec.Defaults.ReplicaPlacement.LeaderDistribution = nil
	st2, out := ldRun(t, k, topic, cluster, &st1, ldNow.Add(time.Minute), true)
	assert.Nil(t, meta.FindStatusCondition(st2.Conditions, v1alpha1.CondLeaderDistribution))
	assert.Nil(t, st2.LeaderDistribution)
	assert.Zero(t, out.RequeueAfter)
}

func TestLeaderDistributionKeepsItsStateWhenTheReadFails(t *testing.T) {
	k, topic, cluster := ldFixture()
	st1, _ := ldRun(t, k, topic, cluster, nil, ldNow, true)
	k.FailOn("HasReassignmentInFlight", "orders", errors.New("REQUEST_TIMED_OUT"))
	st2, _ := ldRun(t, k, topic, cluster, &st1, ldNow.Add(5*time.Minute), true)
	assert.Equal(t, leaderdist.ReasonFailed, ldCond(t, st2).Reason)
	assert.Equal(t, ldNow, st2.LeaderDistribution.SkewedSince.Time, "one failed read must not restart the settle clock")
}

func TestLeaderDistributionKeepsItsStateWhenTheMetadataShowsNoPartitions(t *testing.T) {
	k, topic, cluster := ldFixture()
	st1, _ := ldRun(t, k, topic, cluster, nil, ldNow, true)
	k.SetTopicLayout("orders", nil)
	st2, _ := ldRun(t, k, topic, cluster, &st1, ldNow.Add(5*time.Minute), true)
	c := ldCond(t, st2)
	assert.Equal(t, leaderdist.ReasonFailed, c.Reason)
	assert.Contains(t, c.Message, "no partitions")
	assert.Equal(t, ldNow, st2.LeaderDistribution.SkewedSince.Time, "an empty layout must not clear the settle clock")
	assert.Equal(t, st1.LeaderDistribution.PreferredLeadersByRack, st2.LeaderDistribution.PreferredLeadersByRack)
}

func TestLeaderDistributionElectsDriftedLeadersAtOnce(t *testing.T) {
	k, topic, cluster := ldFixture()
	layout := []kafka.PartitionLayout{ldPart(0, 1, 2, 4, 5), ldPart(1, 4, 5, 1, 2)}
	layout[1].Leader = 1 // preferred is 4
	k.SetTopicLayout("orders", layout)
	st, _ := ldRun(t, k, topic, cluster, nil, ldNow, true)
	assert.Equal(t, leaderdist.ReasonBalanced, ldCond(t, st).Reason)
	assert.Equal(t, []string{"ElectPreferredLeaders orders"}, k.Calls())
	assert.Empty(t, st.LeaderDistribution.Corrections, "an election is not a correction")
}

func ldPrevWithCounts() *v1alpha1.KafkaTopicStatus {
	return &v1alpha1.KafkaTopicStatus{LeaderDistribution: &v1alpha1.TopicLeaderDistributionStatus{
		ObservedPolicy:         leaderdist.Fingerprint([]string{"dc1", "dc2"}, 30*time.Minute),
		SkewedSince:            &metav1.Time{Time: ldNow.Add(-time.Hour)},
		PreferredLeadersByRack: map[string]int32{"dc1": 6, "dc2": 0},
		LeadersByRack:          map[string]int32{"dc1": 6, "dc2": 0},
	}}
}

func TestLeaderDistributionKeepsTheLastCountsWhileAReassignmentIsInFlight(t *testing.T) {
	k, topic, cluster := ldFixture()
	k.SetReassignmentInFlight("orders", true)
	st, _ := ldRun(t, k, topic, cluster, ldPrevWithCounts(), ldNow, true)
	assert.Equal(t, map[string]int32{"dc1": 6, "dc2": 0}, st.LeaderDistribution.PreferredLeadersByRack)
	assert.Equal(t, map[string]int32{"dc1": 6, "dc2": 0}, st.LeaderDistribution.LeadersByRack)
}

func TestLeaderDistributionKeepsTheLastCountsWhenThePassIsSkipped(t *testing.T) {
	k, topic, cluster := ldFixture()
	k.SetBrokerRacks(map[int32]string{1: "dc1", 2: "dc1"}) // no dc2 brokers: skipped
	st, _ := ldRun(t, k, topic, cluster, ldPrevWithCounts(), ldNow, true)
	require.Equal(t, leaderdist.ReasonSkipped, ldCond(t, st).Reason)
	assert.Equal(t, map[string]int32{"dc1": 6, "dc2": 0}, st.LeaderDistribution.PreferredLeadersByRack)
	assert.Equal(t, map[string]int32{"dc1": 6, "dc2": 0}, st.LeaderDistribution.LeadersByRack)
}

func ldCountCalls(k *kafkamock.Client, call string) int {
	n := 0
	for _, c := range k.Calls() {
		if c == call {
			n++
		}
	}
	return n
}

func TestLeaderDistributionTriesAFailingElectionOncePerPass(t *testing.T) {
	k, topic, cluster := ldFixture()
	layout := []kafka.PartitionLayout{ldPart(0, 1, 2, 4, 5), ldPart(1, 4, 5, 1, 2)}
	layout[1].Leader = 1 // preferred is 4
	k.SetTopicLayout("orders", layout)
	k.FailOn("ElectPreferredLeaders", "orders", errors.New("REQUEST_TIMED_OUT"))
	st, _ := ldRun(t, k, topic, cluster, nil, ldNow, true)
	c := ldCond(t, st)
	assert.Equal(t, leaderdist.ReasonBalanced, c.Reason)
	assert.Contains(t, c.Message, "the preferred leader election failed and is left to the broker: REQUEST_TIMED_OUT")
	assert.Equal(t, 1, ldCountCalls(k, "ElectPreferredLeaders orders"), "the next pass retries, so a worker is not held")
}

func TestLeaderDistributionRetriesTheElectionOfACorrection(t *testing.T) {
	k, topic, cluster := ldFixture()
	cluster.Spec.Defaults.ReplicaPlacement.LeaderDistribution.SettleTime = &metav1.Duration{}
	k.FailOn("ElectPreferredLeaders", "orders", errors.New("REQUEST_TIMED_OUT"))
	st, _ := ldRun(t, k, topic, cluster, nil, ldNow, true)
	assert.Equal(t, leaderdist.ReasonCorrected, ldCond(t, st).Reason)
	assert.Equal(t, 2, ldCountCalls(k, "ElectPreferredLeaders orders"), "a correction keeps the configured attempts")
}

// ldHookClient runs onInFlight with the 1-based count of HasReassignmentInFlight
// calls, before answering. Observe makes the first call and Correct the next
// two, so a hook on call 2 changes the cluster between the observation and the
// correction.
type ldHookClient struct {
	*kafkamock.Client
	calls      int
	onInFlight func(n int)
}

func (h *ldHookClient) HasReassignmentInFlight(ctx context.Context, topic string) (bool, error) {
	h.calls++
	if h.onInFlight != nil {
		h.onInFlight(h.calls)
	}
	return h.Client.HasReassignmentInFlight(ctx, topic)
}

// ldSkewedPrev is a persisted block whose skew has outlived the settle time,
// so the next enforcing pass decides to correct.
func ldSkewedPrev(corrections ...time.Time) *v1alpha1.KafkaTopicStatus {
	p := &v1alpha1.TopicLeaderDistributionStatus{
		ObservedPolicy: leaderdist.Fingerprint([]string{"dc1", "dc2"}, 30*time.Minute),
		SkewedSince:    &metav1.Time{Time: ldNow.Add(-2 * time.Hour)},
	}
	for _, c := range corrections {
		p.Corrections = append(p.Corrections, metav1.Time{Time: c})
	}
	return &v1alpha1.KafkaTopicStatus{LeaderDistribution: p}
}

// ldRunCarried is ldRun the way the controller calls the engine: the status
// block is carried over before the call.
func ldRunCarried(t *testing.T, k kafka.AdminClient, topic *v1alpha1.KafkaTopic, cluster *v1alpha1.KafkaCluster,
	prev *v1alpha1.KafkaTopicStatus, now time.Time, enforce bool) (v1alpha1.KafkaTopicStatus, LeaderDistributionOutcome) {
	t.Helper()
	st := v1alpha1.KafkaTopicStatus{LeaderDistribution: prev.LeaderDistribution.DeepCopy()}
	out := ReconcileLeaderDistribution(context.Background(), &st, prev.LeaderDistribution, topic, cluster, k, now, enforce)
	return st, out
}

func ldBalancedLayout() []kafka.PartitionLayout {
	var layout []kafka.PartitionLayout
	for i := int32(0); i < 6; i++ {
		if i%2 == 0 {
			layout = append(layout, ldPart(i, 1, 2, 4, 5))
		} else {
			layout = append(layout, ldPart(i, 4, 5, 1, 2))
		}
	}
	return layout
}

type ldPanicClient struct{ *kafkamock.Client }

func (ldPanicClient) HasReassignmentInFlight(context.Context, string) (bool, error) {
	panic("kaboom")
}

func TestLeaderDistributionAPanicBecomesFailedAndKeepsTheState(t *testing.T) {
	k, topic, cluster := ldFixture()
	prev := ldSkewedPrev(ldNow.Add(-5 * time.Hour))
	prev.LeaderDistribution.PreferredLeadersByRack = map[string]int32{"dc1": 6}
	st, out := ldRunCarried(t, ldPanicClient{k}, topic, cluster, prev, ldNow, true)
	c := ldCond(t, st)
	assert.Equal(t, metav1.ConditionFalse, c.Status)
	assert.Equal(t, leaderdist.ReasonFailed, c.Reason)
	assert.Contains(t, c.Message, "kaboom")
	assert.Equal(t, leaderdist.ReasonFailed, out.Reason)
	assert.Equal(t, prev.LeaderDistribution, st.LeaderDistribution, "the clock and the history are kept")
	assert.Empty(t, k.Calls())
}

func TestLeaderDistributionReportsBalancedWhenTheLayoutBalancedBeforeTheCorrection(t *testing.T) {
	k, topic, cluster := ldFixture()
	h := &ldHookClient{Client: k, onInFlight: func(n int) {
		if n == 2 { // Correct's first look
			k.SetTopicLayout("orders", ldBalancedLayout())
		}
	}}
	st, out := ldRunCarried(t, h, topic, cluster, ldSkewedPrev(), ldNow, true)
	c := ldCond(t, st)
	assert.Equal(t, metav1.ConditionTrue, c.Status)
	assert.Equal(t, leaderdist.ReasonBalanced, c.Reason)
	assert.Equal(t, leaderdist.ReasonBalanced, out.Reason)
	assert.Nil(t, st.LeaderDistribution.SkewedSince, "the skew is gone")
	assert.Empty(t, st.LeaderDistribution.Corrections, "nothing was corrected")
	assert.Empty(t, k.Calls())
}

func TestLeaderDistributionADeferredCorrectionRecordsNothing(t *testing.T) {
	k, topic, cluster := ldFixture()
	h := &ldHookClient{Client: k, onInFlight: func(n int) {
		if n == 2 {
			k.SetReassignmentInFlight("orders", true)
		}
	}}
	prev := ldSkewedPrev()
	st, out := ldRunCarried(t, h, topic, cluster, prev, ldNow, true)
	assert.Equal(t, leaderdist.ReasonSkewed, ldCond(t, st).Reason)
	assert.Equal(t, leaderdist.InFlightRecheck, out.RequeueAfter)
	assert.Empty(t, st.LeaderDistribution.Corrections, "a deferral is not a correction")
	assert.Nil(t, st.LeaderDistribution.SkewedSince, "a reassignment found in flight restarts the settle time")
	assert.Empty(t, k.Calls())
}

func TestLeaderDistributionASkipAfterTheDecisionClearsTheClock(t *testing.T) {
	k, topic, cluster := ldFixture()
	h := &ldHookClient{Client: k, onInFlight: func(n int) {
		if n == 2 {
			k.SetBrokerRacks(map[int32]string{1: "dc1", 2: "dc1"}) // dc2 brokers vanish
		}
	}}
	st, _ := ldRunCarried(t, h, topic, cluster, ldSkewedPrev(), ldNow, true)
	c := ldCond(t, st)
	assert.Equal(t, metav1.ConditionUnknown, c.Status)
	assert.Equal(t, leaderdist.ReasonSkipped, c.Reason)
	assert.Nil(t, st.LeaderDistribution.SkewedSince)
	assert.Empty(t, st.LeaderDistribution.Corrections)
	assert.Empty(t, k.Calls())
}

func TestLeaderDistributionDropsItsBlockOnOptOutOrWhenTheClusterDeclaresNone(t *testing.T) {
	k, topic, cluster := ldFixture()
	prev := ldSkewedPrev(ldNow.Add(-5 * time.Hour))
	require.NotNil(t, prev.LeaderDistribution)

	no := false
	topic.Spec.LeaderDistribution = &v1alpha1.TopicLeaderDistribution{Enabled: &no}
	st, _ := ldRunCarried(t, k, topic, cluster, prev, ldNow, true)
	assert.Equal(t, leaderdist.ReasonSkipped, ldCond(t, st).Reason)
	assert.Nil(t, st.LeaderDistribution, "opting out drops the block")

	topic.Spec.LeaderDistribution = nil
	cluster.Spec.Defaults.ReplicaPlacement.LeaderDistribution = nil
	st, out := ldRunCarried(t, k, topic, cluster, prev, ldNow, true)
	assert.Nil(t, meta.FindStatusCondition(st.Conditions, v1alpha1.CondLeaderDistribution))
	assert.Nil(t, st.LeaderDistribution, "a cluster without leader distribution drops the block")
	assert.Empty(t, out.Reason)
}

func init() {
	leaderDistributionOptions = leaderdist.Options{
		Attempts: 2, Backoff: time.Millisecond,
		Sleep: func(context.Context, time.Duration) error { return nil },
	}
}
