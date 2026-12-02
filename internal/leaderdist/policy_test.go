package leaderdist

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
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
			name:       "in flight waits and keeps the clock",
			in:         policy(Observation{InFlight: true}, State{Fingerprint: fp, SkewedSince: at(-2 * time.Hour)}),
			wantAction: ActionNone, wantReason: ReasonSkewed, wantSince: at(-2 * time.Hour), wantRequeue: time.Minute,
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

func TestRecordCorrection(t *testing.T) {
	s := RecordCorrection(State{SkewedSince: at(-time.Hour), Corrections: []time.Time{t0.Add(-2 * time.Hour)}}, t0)
	assert.Nil(t, s.SkewedSince)
	assert.Equal(t, []time.Time{t0.Add(-2 * time.Hour), t0}, s.Corrections)
}
