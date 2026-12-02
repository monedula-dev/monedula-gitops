package controller

import (
	"sort"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/monedula-dev/monedula-gitops/internal/api/v1alpha1"
	"github.com/monedula-dev/monedula-gitops/internal/leaderdist"
)

// ldMemory remembers, per topic, the corrections this process made. The
// status block is the durable record, but a correction can fail to reach it: the
// status write may fail, or the next reconcile may read a cached object from
// before the write. Without this record such a pass would not know it had just
// corrected, and could correct again at once, past the settle time and the flap
// detection. The zero value is ready to use.
type ldMemory struct {
	mu sync.Mutex
	m  map[string]ldRemembered
}

type ldRemembered struct {
	// policy is the ObservedPolicy the times were recorded under.
	policy string
	// times are the correction times, to the second (the precision a
	// metav1.Time keeps), oldest first.
	times []time.Time
}

func ldSecond(t time.Time) time.Time { return t.Truncate(time.Second) }

// ldPrune drops the times that left the correction window.
func ldPrune(times []time.Time, now time.Time) []time.Time {
	var out []time.Time
	for _, t := range times {
		if now.Sub(t) < leaderdist.CorrectionWindow {
			out = append(out, t)
		}
	}
	return out
}

func ldSeen(corrections []metav1.Time) map[int64]bool {
	seen := make(map[int64]bool, len(corrections))
	for _, c := range corrections {
		seen[c.Unix()] = true
	}
	return seen
}

// merge returns prev with the remembered corrections it lacks added, oldest
// first. A remembered correction that is not older than the running settle
// clock ends that skew: the clock is cleared. prev itself is never modified;
// it is returned as is when there is nothing to add.
func (l *ldMemory) merge(key string, prev *v1alpha1.TopicLeaderDistributionStatus, now time.Time) *v1alpha1.TopicLeaderDistributionStatus {
	l.mu.Lock()
	defer l.mu.Unlock()
	e, ok := l.m[key]
	if !ok {
		return prev
	}
	e.times = ldPrune(e.times, now)
	if len(e.times) == 0 {
		delete(l.m, key)
		return prev
	}
	l.m[key] = e
	// Times recorded under another policy are history the engine discards.
	if prev != nil && prev.ObservedPolicy != e.policy {
		return prev
	}
	out := prev.DeepCopy()
	if out == nil {
		out = &v1alpha1.TopicLeaderDistributionStatus{ObservedPolicy: e.policy}
	}
	seen := ldSeen(out.Corrections)
	added := false
	for _, t := range e.times {
		if seen[t.Unix()] {
			continue
		}
		added = true
		out.Corrections = append(out.Corrections, metav1.Time{Time: t})
		if out.SkewedSince != nil && !t.Before(ldSecond(out.SkewedSince.Time)) {
			out.SkewedSince = nil // that skew was corrected
		}
	}
	if !added {
		return prev
	}
	sort.SliceStable(out.Corrections, func(i, j int) bool { return out.Corrections[i].Before(&out.Corrections[j]) })
	return out
}

// remember records the corrections that next has and before lacked. A nil next
// means the topic has no leader distribution block any more, which ends its
// record.
func (l *ldMemory) remember(key string, before, next *v1alpha1.TopicLeaderDistributionStatus, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if next == nil {
		delete(l.m, key)
		return
	}
	e := l.m[key]
	if e.policy != next.ObservedPolicy {
		e = ldRemembered{policy: next.ObservedPolicy}
	}
	var known map[int64]bool
	if before != nil {
		known = ldSeen(before.Corrections)
	}
	have := map[int64]bool{}
	for _, t := range e.times {
		have[t.Unix()] = true
	}
	for _, c := range next.Corrections {
		if known[c.Unix()] || have[c.Unix()] {
			continue
		}
		e.times = append(e.times, ldSecond(c.Time))
		have[c.Unix()] = true
	}
	e.times = ldPrune(e.times, now)
	sort.Slice(e.times, func(i, j int) bool { return e.times[i].Before(e.times[j]) })
	if len(e.times) == 0 {
		delete(l.m, key)
		return
	}
	if l.m == nil {
		l.m = map[string]ldRemembered{}
	}
	l.m[key] = e
}

// forget drops the record of a topic that is deleted or gone.
func (l *ldMemory) forget(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.m, key)
}

// ldShouldRun reports whether leader distribution runs after a reconcile of the
// topic: the reconcile did not fail, the topic exists and its spec was not
// refused.
func ldShouldRun(rerr error, st *v1alpha1.KafkaTopicStatus) bool {
	return rerr == nil && st.ObservedTopic != nil && !meta.IsStatusConditionTrue(st.Conditions, v1alpha1.CondValidationFailed)
}

func (r *KafkaTopicReconciler) clock() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}
