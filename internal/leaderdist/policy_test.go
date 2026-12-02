package leaderdist

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var t0 = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

func skewed() Observation {
	return Observation{Assessment: Assessment{PreferredByRack: map[string]int{"dc1": 6, "dc2": 0}}, Flips: 3}
}

func balanced() Observation {
	return Observation{Assessment: Assessment{Balanced: true, PreferredByRack: map[string]int{"dc1": 3, "dc2": 3}}}
}

func policy(obs Observation, state State) PolicyInput {
	return PolicyInput{
		Observation: obs, State: state, Now: t0, Enforce: true,
		SettleTime: 30 * time.Minute, Fingerprint: "dc1,dc2|30m0s",
	}
}

func at(d time.Duration) *time.Time { v := t0.Add(d); return &v }

func TestDecide(t *testing.T) {
	fp := "dc1,dc2|30m0s"
	three := []time.Time{t0.Add(-20 * time.Hour), t0.Add(-10 * time.Hour), t0.Add(-time.Hour)}

	cases := []struct {
		name        string
		in          PolicyInput
		wantAction  Action
		wantReason  string
		wantSince   *time.Time
		wantRequeue time.Duration
		wantHistory int
	}{
		{
			name:       "balanced",
			in:         policy(balanced(), State{Fingerprint: fp, SkewedSince: at(-time.Hour)}),
			wantAction: ActionNone, wantReason: ReasonBalanced, wantSince: nil,
		},
		{
			name:       "first sight of a skew starts the clock",
			in:         policy(skewed(), State{Fingerprint: fp}),
			wantAction: ActionNone, wantReason: ReasonSkewed, wantSince: at(0), wantRequeue: 30 * time.Minute,
		},
		{
			name:       "settle time not over",
			in:         policy(skewed(), State{Fingerprint: fp, SkewedSince: at(-10 * time.Minute)}),
			wantAction: ActionNone, wantReason: ReasonSkewed, wantSince: at(-10 * time.Minute), wantRequeue: 20 * time.Minute,
		},
		{
			name:       "settle time over",
			in:         policy(skewed(), State{Fingerprint: fp, SkewedSince: at(-30 * time.Minute)}),
			wantAction: ActionCorrect, wantReason: ReasonSkewed, wantSince: at(-30 * time.Minute),
		},
		{
			name: "detect only never corrects",
			in: func() PolicyInput {
				p := policy(skewed(), State{Fingerprint: fp, SkewedSince: at(-2 * time.Hour)})
				p.Enforce = false
				return p
			}(),
			wantAction: ActionNone, wantReason: ReasonSkewed, wantSince: at(-2 * time.Hour),
		},
		{
			name:       "in flight waits and clears the clock",
			in:         policy(Observation{InFlight: true}, State{Fingerprint: fp, SkewedSince: at(-2 * time.Hour)}),
			wantAction: ActionNone, wantReason: ReasonSkewed, wantSince: nil, wantRequeue: InFlightRecheck,
		},
		{
			name:       "in flight without a clock does not start one",
			in:         policy(Observation{InFlight: true}, State{Fingerprint: fp}),
			wantAction: ActionNone, wantReason: ReasonSkewed, wantSince: nil, wantRequeue: InFlightRecheck,
		},
		{
			name: "a correction exactly one window old no longer counts",
			in: policy(skewed(), State{Fingerprint: fp, SkewedSince: at(-2 * time.Hour),
				Corrections: []time.Time{t0.Add(-CorrectionWindow), t0.Add(-10 * time.Hour), t0.Add(-time.Hour)}}),
			wantAction: ActionCorrect, wantReason: ReasonSkewed, wantSince: at(-2 * time.Hour), wantHistory: 2,
		},
		{
			name:       "a clock stepped back does not correct",
			in:         policy(skewed(), State{Fingerprint: fp, SkewedSince: at(time.Hour)}),
			wantAction: ActionNone, wantReason: ReasonSkewed, wantSince: at(0), wantRequeue: 30 * time.Minute,
		},
		{
			name: "three corrections with zero settle time are contested",
			in: func() PolicyInput {
				p := policy(skewed(), State{Fingerprint: fp, Corrections: three})
				p.SettleTime = 0
				return p
			}(),
			wantAction: ActionNone, wantReason: ReasonContested, wantSince: at(0),
			wantRequeue: 4 * time.Hour, wantHistory: 3,
		},
		{
			name: "balanced preferred leaders with drifted leaders clear an old clock",
			in: func() PolicyInput {
				o := balanced()
				o.Drifted = []int32{1}
				return policy(o, State{Fingerprint: fp, SkewedSince: at(-3 * time.Hour)})
			}(),
			wantAction: ActionElect, wantReason: ReasonBalanced, wantSince: nil,
		},
		{
			name:       "skipped clears the clock",
			in:         policy(Observation{Assessment: Assessment{SkipReason: SkipNoConstraint}}, State{Fingerprint: fp, SkewedSince: at(-time.Hour)}),
			wantAction: ActionNone, wantReason: ReasonSkipped, wantSince: nil,
		},
		{
			name: "drifted leaders are elected at once",
			in: func() PolicyInput {
				o := balanced()
				o.Drifted = []int32{2}
				return policy(o, State{Fingerprint: fp})
			}(),
			wantAction: ActionElect, wantReason: ReasonBalanced, wantSince: nil,
		},
		{
			name: "drifted leaders are only reported outside Enforce",
			in: func() PolicyInput {
				o := balanced()
				o.Drifted = []int32{2}
				p := policy(o, State{Fingerprint: fp})
				p.Enforce = false
				return p
			}(),
			wantAction: ActionNone, wantReason: ReasonBalanced, wantSince: nil,
		},
		{
			name:       "three corrections in the window pause the topic",
			in:         policy(skewed(), State{Fingerprint: fp, SkewedSince: at(-2 * time.Hour), Corrections: three}),
			wantAction: ActionNone, wantReason: ReasonContested, wantSince: at(-2 * time.Hour),
			wantRequeue: 4 * time.Hour, wantHistory: 3,
		},
		{
			name: "an old correction ages out and correction resumes",
			in: policy(skewed(), State{Fingerprint: fp, SkewedSince: at(-2 * time.Hour),
				Corrections: []time.Time{t0.Add(-25 * time.Hour), t0.Add(-10 * time.Hour), t0.Add(-time.Hour)}}),
			wantAction: ActionCorrect, wantReason: ReasonSkewed, wantSince: at(-2 * time.Hour), wantHistory: 2,
		},
		{
			name:       "a changed policy forgets the history",
			in:         policy(skewed(), State{Fingerprint: "dc1,dc2|1h0m0s", SkewedSince: at(-2 * time.Hour), Corrections: three}),
			wantAction: ActionNone, wantReason: ReasonSkewed, wantSince: at(0), wantRequeue: 30 * time.Minute,
		},
		{
			name: "zero settle time corrects on first sight",
			in: func() PolicyInput {
				p := policy(skewed(), State{Fingerprint: fp})
				p.SettleTime = 0
				return p
			}(),
			wantAction: ActionCorrect, wantReason: ReasonSkewed, wantSince: at(0),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := Decide(tc.in)
			assert.Equal(t, tc.wantAction, d.Action)
			assert.Equal(t, tc.wantReason, d.Reason)
			assert.Equal(t, tc.wantSince, d.State.SkewedSince)
			assert.Equal(t, tc.wantRequeue, d.RequeueAfter)
			assert.Len(t, d.State.Corrections, tc.wantHistory)
			assert.Equal(t, tc.in.Fingerprint, d.State.Fingerprint)
			assert.NotEmpty(t, d.Message)
		})
	}
}

func TestDecideDoesNotMutateItsInput(t *testing.T) {
	hist := []time.Time{t0.Add(-25 * time.Hour), t0.Add(-time.Hour)}
	in := policy(skewed(), State{Fingerprint: "dc1,dc2|30m0s", Corrections: hist})
	Decide(in)
	assert.Len(t, hist, 2)
	assert.Equal(t, t0.Add(-25*time.Hour), hist[0])
}

func TestRecordCorrectionDoesNotWriteIntoTheCallersArray(t *testing.T) {
	backing := make([]time.Time, 1, 4)
	backing[0] = t0.Add(-2 * time.Hour)
	RecordCorrection(State{Corrections: backing}, t0)
	assert.True(t, backing[:2][1].IsZero(), "spare capacity is left untouched")
}

func TestRecordCorrection(t *testing.T) {
	s := RecordCorrection(State{SkewedSince: at(-time.Hour), Corrections: []time.Time{t0.Add(-2 * time.Hour)}}, t0)
	assert.Nil(t, s.SkewedSince)
	assert.Equal(t, []time.Time{t0.Add(-2 * time.Hour), t0}, s.Corrections)
}

func TestDecideInFlightThenSkewedStartsTheClockOnTheSkewedPass(t *testing.T) {
	fp := "dc1,dc2|30m0s"
	first := Decide(policy(Observation{InFlight: true}, State{Fingerprint: fp}))
	require.Nil(t, first.State.SkewedSince)
	in := policy(skewed(), first.State)
	in.Now = t0.Add(5 * time.Minute)
	second := Decide(in)
	assert.Equal(t, ActionNone, second.Action)
	assert.Equal(t, ReasonSkewed, second.Reason)
	require.NotNil(t, second.State.SkewedSince)
	assert.Equal(t, in.Now, *second.State.SkewedSince)
}

func TestDecideSkewedThenInFlightThenSkewedRestartsTheSettleTime(t *testing.T) {
	fp := "dc1,dc2|30m0s"
	busy := Decide(policy(Observation{InFlight: true}, State{Fingerprint: fp, SkewedSince: at(-2 * time.Hour)}))
	require.Nil(t, busy.State.SkewedSince)
	in := policy(skewed(), busy.State)
	in.Now = t0.Add(45 * time.Minute)
	d := Decide(in)
	assert.Equal(t, ActionNone, d.Action)
	assert.Equal(t, ReasonSkewed, d.Reason)
	require.NotNil(t, d.State.SkewedSince)
	assert.Equal(t, in.Now, *d.State.SkewedSince)
}

func TestDecideClampsCorrectionsDatedInTheFuture(t *testing.T) {
	fp := "dc1,dc2|30m0s"
	future := []time.Time{t0.Add(5 * time.Hour), t0.Add(6 * time.Hour), t0.Add(7 * time.Hour)}
	d := Decide(policy(skewed(), State{Fingerprint: fp, SkewedSince: at(-2 * time.Hour), Corrections: future}))
	assert.Equal(t, ReasonContested, d.Reason)
	assert.LessOrEqual(t, d.RequeueAfter, CorrectionWindow)
	require.Len(t, d.State.Corrections, 3)
	for _, c := range d.State.Corrections {
		assert.False(t, c.After(t0), "%v is later than now", c)
	}
}

func TestDecideCapsTheWaitWhenTheClockIsInTheFuture(t *testing.T) {
	d := Decide(policy(skewed(), State{Fingerprint: "dc1,dc2|30m0s", SkewedSince: at(10 * time.Hour)}))
	assert.Equal(t, ActionNone, d.Action)
	assert.Equal(t, 30*time.Minute, d.RequeueAfter)
	require.NotNil(t, d.State.SkewedSince)
	assert.Equal(t, t0, *d.State.SkewedSince)
}

func TestDecideSkippedMessage(t *testing.T) {
	d := Decide(policy(Observation{Assessment: Assessment{SkipReason: SkipNoConstraint}}, State{}))
	assert.Equal(t, SkipNoConstraint, d.Message)
	d = Decide(policy(Observation{Assessment: Assessment{SkipReason: SkipNoConstraint, SkipDetail: "why"}}, State{}))
	assert.Equal(t, SkipNoConstraint+": why", d.Message)
}

func TestFingerprint(t *testing.T) {
	base := Fingerprint([]string{"dc1", "dc2"}, 30*time.Minute)
	assert.Equal(t, base, Fingerprint([]string{"dc1", "dc2"}, 30*time.Minute))
	assert.NotEqual(t, base, Fingerprint([]string{"dc1", "dc2"}, time.Hour))
	assert.NotEqual(t, base, Fingerprint([]string{"dc2", "dc1"}, 30*time.Minute))
	assert.NotEqual(t, Fingerprint([]string{"a,b"}, 0), Fingerprint([]string{"a", "b"}, 0))
}
