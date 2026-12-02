package reconcile

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/monedula-dev/monedula-gitops/internal/api/v1alpha1"
	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	"github.com/monedula-dev/monedula-gitops/internal/leaderdist"
)

// LeaderDistributionOutcome tells the controller what a pass concluded.
type LeaderDistributionOutcome struct {
	// Reason is the condition reason, or "" when the cluster declares no
	// leader distribution.
	Reason  string
	Message string
	// Transitioned is true when Reason differs from the previous pass.
	Transitioned bool
	// RequeueAfter is when to look again, or zero for the normal cadence.
	RequeueAfter time.Duration
}

// leaderDistributionOptions tunes Correct for the operator. Tests shorten it.
var leaderDistributionOptions = leaderdist.Options{}

func ldStatusFor(reason string) metav1.ConditionStatus {
	switch reason {
	case leaderdist.ReasonBalanced, leaderdist.ReasonCorrected:
		return metav1.ConditionTrue
	case leaderdist.ReasonSkipped:
		return metav1.ConditionUnknown
	default:
		return metav1.ConditionFalse
	}
}

func ldCounts(m map[string]int) map[string]int32 {
	if m == nil {
		return nil
	}
	out := make(map[string]int32, len(m))
	for k, v := range m {
		out[k] = int32(v)
	}
	return out
}

func ldState(prev *v1alpha1.TopicLeaderDistributionStatus) leaderdist.State {
	var s leaderdist.State
	if prev == nil {
		return s
	}
	s.Fingerprint = prev.ObservedPolicy
	if prev.SkewedSince != nil {
		t := prev.SkewedSince.Time
		s.SkewedSince = &t
	}
	for _, c := range prev.Corrections {
		s.Corrections = append(s.Corrections, c.Time)
	}
	return s
}

func ldApplyState(out *v1alpha1.TopicLeaderDistributionStatus, s leaderdist.State) {
	out.ObservedPolicy = s.Fingerprint
	out.SkewedSince = nil
	if s.SkewedSince != nil {
		out.SkewedSince = &metav1.Time{Time: *s.SkewedSince}
	}
	out.Corrections = nil
	for _, c := range s.Corrections {
		out.Corrections = append(out.Corrections, metav1.Time{Time: c})
	}
}

// ldFailure adds a hint to the errors an operator can act on.
func ldFailure(msg string) string {
	if strings.Contains(msg, "CLUSTER_AUTHORIZATION_FAILED") {
		return msg + ". The principal the operator connects with needs Alter on the cluster to reorder replicas and elect leaders"
	}
	return msg
}

// ReconcileLeaderDistribution keeps the preferred leaders of one topic spread
// across the racks its cluster declares. It writes st.LeaderDistribution and
// the LeaderDistribution condition and touches nothing else in st. It returns
// no error: a failure here is reported in the condition and must never fail
// the reconcile of the topic.
//
// prev is the status this function wrote on the previous pass. enforce is true
// in reconciliation mode Enforce; in any other mode the skew is reported and
// never corrected.
//
// A correction re-reads the topic inside leaderdist.Correct, which makes its
// own two in-flight checks. If a skew appears between the observation here and
// that re-read while the decision was only to elect drifted leaders, Correct
// reorders it without waiting for the settle time. The window is two
// consecutive requests and the result is still a reorder within the replica
// set.
func ReconcileLeaderDistribution(ctx context.Context, st *v1alpha1.KafkaTopicStatus, prev *v1alpha1.TopicLeaderDistributionStatus,
	topic *v1alpha1.KafkaTopic, cluster *v1alpha1.KafkaCluster, k kafka.AdminClient, now time.Time, enforce bool) (result LeaderDistributionOutcome) {

	prevReason := ""
	if c := meta.FindStatusCondition(st.Conditions, v1alpha1.CondLeaderDistribution); c != nil {
		prevReason = c.Reason
	}
	finish := func(reason, msg string, requeue time.Duration) LeaderDistributionOutcome {
		setCond(&st.Conditions, v1alpha1.CondLeaderDistribution, ldStatusFor(reason), reason, msg, topic.Generation)
		return LeaderDistributionOutcome{Reason: reason, Message: msg, Transitioned: reason != prevReason, RequeueAfter: requeue}
	}

	// A panic anywhere below is a failure of this feature only: report it and
	// keep what the previous pass recorded, so the reconcile of the topic is
	// not taken down with it.
	defer func() {
		if p := recover(); p != nil {
			st.LeaderDistribution = prev.DeepCopy()
			result = finish(leaderdist.ReasonFailed, fmt.Sprintf("leader distribution panicked: %v", p), 0)
		}
	}()

	var defaults *v1alpha1.ClusterDefaults
	if cluster != nil {
		defaults = cluster.Spec.Defaults
	}
	racks := defaults.LeaderDistributionRacks()
	if len(racks) == 0 {
		st.LeaderDistribution = nil
		meta.RemoveStatusCondition(&st.Conditions, v1alpha1.CondLeaderDistribution)
		return LeaderDistributionOutcome{}
	}
	if !topic.LeaderDistributionEnabled() {
		st.LeaderDistribution = nil
		return finish(leaderdist.ReasonSkipped, "the topic opted out with spec.leaderDistribution.enabled: false", 0)
	}

	// Until something is learned, keep what the previous pass recorded, so a
	// failed read does not restart the settle clock or forget the history.
	st.LeaderDistribution = prev.DeepCopy()

	adm, ok := k.(leaderdist.Admin)
	if !ok {
		return finish(leaderdist.ReasonFailed, "this Kafka client cannot read partition layouts", 0)
	}
	settle := defaults.LeaderDistributionSettleTime()
	name := topic.ResolvedTopicName()

	obs, err := leaderdist.Observe(ctx, adm, name, racks, nil)
	if err != nil {
		return finish(leaderdist.ReasonFailed, ldFailure(err.Error()), 0)
	}
	d := leaderdist.Decide(leaderdist.PolicyInput{
		Observation: obs, State: ldState(prev), Now: now, Enforce: enforce,
		SettleTime: settle, Fingerprint: leaderdist.Fingerprint(racks, settle),
	})

	out := &v1alpha1.TopicLeaderDistributionStatus{}
	if !obs.InFlight && obs.Assessment.SkipReason == "" {
		out.PreferredLeadersByRack = ldCounts(obs.Assessment.PreferredByRack)
		out.LeadersByRack = ldCounts(obs.Assessment.LeadersByRack)
	} else if prev != nil {
		// Nothing trustworthy was read: keep the last counts.
		out.PreferredLeadersByRack, out.LeadersByRack = prev.PreferredLeadersByRack, prev.LeadersByRack
	}
	state, reason, msg, requeue := d.State, d.Reason, d.Message, d.RequeueAfter

	if d.Action != leaderdist.ActionNone {
		opts := leaderDistributionOptions
		if d.Action == leaderdist.ActionElect {
			// Only an election is due: the next pass retries it, so a worker is
			// not held for the pauses between attempts.
			opts.Attempts = 1
		}
		res, cerr := leaderdist.Correct(ctx, adm, name, racks, opts)
		switch {
		case cerr != nil:
			reason, msg = leaderdist.ReasonFailed, ldFailure(cerr.Error())
		case res.Outcome == leaderdist.OutcomeDeferred:
			reason, msg, requeue = leaderdist.ReasonSkewed, res.Detail, leaderdist.InFlightRecheck
			state.SkewedSince = nil // a reassignment is in flight: the settle time starts over
		case res.Outcome == leaderdist.OutcomeSkipped:
			reason, msg = leaderdist.ReasonSkipped, res.Reason+": "+res.Detail
			state.SkewedSince = nil
		default:
			if res.Outcome == leaderdist.OutcomeBalanced && d.Action == leaderdist.ActionCorrect {
				// The layout was balanced by the time Correct looked at it.
				reason, msg = leaderdist.ReasonBalanced, "the layout was already balanced when it was re-read before the correction"
				state.SkewedSince = nil
			}
			if res.Outcome == leaderdist.OutcomeCorrected {
				state = leaderdist.RecordCorrection(state, now)
				reason = leaderdist.ReasonCorrected
				msg = "reordered the replicas of " + plural(len(res.Moved), "partition") + "; before: " + msg
			}
			if res.RereadError == "" {
				out.PreferredLeadersByRack = ldCounts(res.After.PreferredByRack)
				out.LeadersByRack = ldCounts(res.After.LeadersByRack)
			} else {
				msg += "; the new layout could not be read back: " + res.RereadError
			}
			if res.ElectionError != "" {
				msg += "; the preferred leader election failed and is left to the broker: " + res.ElectionError
			}
		}
	}

	ldApplyState(out, state)
	st.LeaderDistribution = out
	return finish(reason, msg, requeue)
}

func plural(n int, noun string) string {
	if n == 1 {
		return "1 " + noun
	}
	return strconv.Itoa(n) + " " + noun + "s"
}
