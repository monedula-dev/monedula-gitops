package leaderdist

import (
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Flap detection: once MaxCorrections corrections lie inside CorrectionWindow
// the next one is refused and the topic is paused until the oldest ages out or
// the policy changes.
const (
	MaxCorrections   = 3
	CorrectionWindow = 24 * time.Hour
	// InFlightRecheck is how soon a topic with a reassignment in flight is
	// looked at again.
	InFlightRecheck = time.Minute
)

// Reasons of the LeaderDistribution condition.
const (
	ReasonBalanced  = "Balanced"
	ReasonSkewed    = "Skewed"
	ReasonCorrected = "Corrected"
	ReasonContested = "Contested"
	ReasonSkipped   = "Skipped"
	ReasonFailed    = "Failed"
)

// Action is what the caller should do after Decide.
type Action string

const (
	ActionNone    Action = ""
	ActionElect   Action = "Elect"
	ActionCorrect Action = "Correct"
)

// State is what is remembered about a topic between passes.
type State struct {
	// SkewedSince is when the current skew was first observed.
	SkewedSince *time.Time
	// Corrections are the times of recent corrections, oldest first.
	Corrections []time.Time
	// Fingerprint identifies the policy the fields above were recorded under.
	Fingerprint string
}

// PolicyInput is everything Decide looks at.
type PolicyInput struct {
	Observation Observation
	State       State
	Now         time.Time
	// Enforce is true in reconciliation mode Enforce. Other modes report.
	Enforce    bool
	SettleTime time.Duration
	// Fingerprint identifies the current policy; see Fingerprint.
	Fingerprint string
}

// Decision is the outcome of Decide.
type Decision struct {
	Action Action
	// Reason and Message describe the state before any action is taken.
	Reason  string
	Message string
	// State is the state to persist. After a successful correction the caller
	// passes it through RecordCorrection.
	State State
	// RequeueAfter is when to look again, or zero for the normal cadence.
	RequeueAfter time.Duration
}

// Fingerprint identifies a policy by its racks and settle time.
func Fingerprint(racks []string, settle time.Duration) string {
	quoted := make([]string, len(racks))
	for i, r := range racks {
		quoted[i] = strconv.Quote(r)
	}
	return strings.Join(quoted, ",") + "|" + settle.String()
}

// RecordCorrection returns the state after a correction made at now.
func RecordCorrection(s State, now time.Time) State {
	s.SkewedSince = nil
	s.Corrections = append(slices.Clone(s.Corrections), now)
	return s
}

func rackCounts(racks map[string]int) string {
	names := make([]string, 0, len(racks))
	for r := range racks {
		names = append(names, r)
	}
	sort.Strings(names)
	parts := make([]string, len(names))
	for i, r := range names {
		parts[i] = fmt.Sprintf("%s=%d", r, racks[r])
	}
	return strings.Join(parts, " ")
}

// Decide applies the leader distribution policy to one observation. It is
// pure: no clock, no cluster.
func Decide(in PolicyInput) Decision {
	st := State{Fingerprint: in.Fingerprint}
	if in.State.Fingerprint == in.Fingerprint {
		st.SkewedSince = in.State.SkewedSince
		for _, c := range in.State.Corrections {
			if in.Now.Sub(c) < CorrectionWindow {
				// A correction dated in the future (the wall clock stepped
				// back) counts from now, so it ages out within the window.
				if c.After(in.Now) {
					c = in.Now
				}
				st.Corrections = append(st.Corrections, c)
			}
		}
	}
	d := Decision{State: st}
	obs := in.Observation
	startClock := func() {
		if d.State.SkewedSince == nil {
			now := in.Now
			d.State.SkewedSince = &now
		}
	}
	// A clock in the future (the wall clock stepped back) counts from now.
	if d.State.SkewedSince != nil && d.State.SkewedSince.After(in.Now) {
		now := in.Now
		d.State.SkewedSince = &now
	}

	switch {
	case obs.InFlight:
		// The layout was not read, and once the reassignment ends the layout
		// is a new one: the settle time counts from the first skewed
		// observation after the topic was last seen under reassignment.
		d.State.SkewedSince = nil
		d.Reason, d.Message = ReasonSkewed, "a reassignment is in flight for this topic; its layout is looked at again when it finishes"
		d.RequeueAfter = InFlightRecheck
		return d
	case obs.Assessment.SkipReason != "":
		d.State.SkewedSince = nil
		d.Reason = ReasonSkipped
		d.Message = obs.Assessment.SkipReason
		if obs.Assessment.SkipDetail != "" {
			d.Message += ": " + obs.Assessment.SkipDetail
		}
		return d
	case obs.Flips == 0:
		d.State.SkewedSince = nil
		d.Reason = ReasonBalanced
		d.Message = "preferred leaders " + rackCounts(obs.Assessment.PreferredByRack)
		if len(obs.Drifted) > 0 {
			d.Message += fmt.Sprintf("; %d partition(s) are not led by their preferred replica", len(obs.Drifted))
			if in.Enforce {
				d.Action = ActionElect
			}
		}
		return d
	}

	startClock()
	d.Reason = ReasonSkewed
	skew := fmt.Sprintf("preferred leaders %s; %d partition(s) to flip", rackCounts(obs.Assessment.PreferredByRack), obs.Flips)
	if !in.Enforce {
		d.Message = skew + "; not corrected in this reconciliation mode"
		return d
	}
	if len(d.State.Corrections) >= MaxCorrections {
		d.Reason = ReasonContested
		d.RequeueAfter = CorrectionWindow - in.Now.Sub(d.State.Corrections[0])
		d.Message = fmt.Sprintf("%s; corrected %d times in the last %s and skewed again, so correction is paused. Something else keeps moving the leaders", skew, len(d.State.Corrections), CorrectionWindow)
		return d
	}
	if waited := in.Now.Sub(*d.State.SkewedSince); waited < in.SettleTime {
		d.RequeueAfter = in.SettleTime - waited
		d.Message = fmt.Sprintf("%s; waiting %s for the skew to settle", skew, d.RequeueAfter.Round(time.Second))
		return d
	}
	d.Action = ActionCorrect
	d.Message = skew
	return d
}
