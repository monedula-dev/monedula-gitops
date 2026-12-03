// Package placement parses and compares Confluent replica placement
// constraints, the JSON value of confluent.placement.constraints.
package placement

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
)

// ConfigKey is the topic config that holds a topic's placement constraint.
const ConfigKey = "confluent.placement.constraints"

// Group is a number of replicas, or observers, and the constraints on where
// they go. A group without a rack constraint may go to any rack.
type Group struct {
	Count       int
	Constraints map[string]string
}

// Rack returns the rack the group is pinned to, or "" when it may go anywhere.
func (g Group) Rack() string { return g.Constraints["rack"] }

// Constraint is a parsed placement constraint. The order of the groups is
// part of it: the broker puts the preferred leader in the first replica group.
type Constraint struct {
	Version                 int
	Replicas                []Group
	Observers               []Group
	ObserverPromotionPolicy string
}

type wireGroup struct {
	Count       int               `json:"count"`
	Constraints map[string]string `json:"constraints"`
}

type wire struct {
	Version                 *int        `json:"version"`
	Replicas                []wireGroup `json:"replicas"`
	Observers               []wireGroup `json:"observers,omitempty"`
	ObserverPromotionPolicy string      `json:"observerPromotionPolicy,omitempty"`
}

// checkKeys rejects a JSON object key that is not exactly one of allowed.
// encoding/json would also match a key in another letter case; the broker does
// not. A value that is not an object is left for the typed decode to report.
func checkKeys(raw json.RawMessage, where string, allowed ...string) (map[string]json.RawMessage, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, nil //nolint:nilerr // the typed decode reports the wrong type
	}
	for k := range m {
		if !slices.Contains(allowed, k) {
			return nil, fmt.Errorf("not a placement constraint: unknown key %q in %s", k, where)
		}
	}
	return m, nil
}

func checkGroupKeys(raw json.RawMessage, field string) error {
	var list []json.RawMessage
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil //nolint:nilerr // the typed decode reports the wrong type
	}
	for i, g := range list {
		if _, err := checkKeys(g, fmt.Sprintf("%s[%d]", field, i), "count", "constraints"); err != nil {
			return err
		}
	}
	return nil
}

// checkWireKeys checks the keys of the constraint and of its groups, and
// reports whether observerPromotionPolicy is present.
func checkWireKeys(s string) (policyPresent bool, err error) {
	top, err := checkKeys(json.RawMessage(s), "the constraint", "version", "replicas", "observers", "observerPromotionPolicy")
	if err != nil {
		return false, err
	}
	for _, f := range []string{"replicas", "observers"} {
		if raw, ok := top[f]; ok {
			if err := checkGroupKeys(raw, f); err != nil {
				return false, err
			}
		}
	}
	_, policyPresent = top["observerPromotionPolicy"]
	return policyPresent, nil
}

// Parse reads a constraint and checks that it is one the tool understands.
func Parse(s string) (Constraint, error) {
	policyPresent, err := checkWireKeys(s)
	if err != nil {
		return Constraint{}, err
	}
	dec := json.NewDecoder(bytes.NewReader([]byte(s)))
	dec.DisallowUnknownFields()
	var w wire
	if err := dec.Decode(&w); err != nil {
		return Constraint{}, fmt.Errorf("not a placement constraint: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return Constraint{}, errors.New("not a placement constraint: data after the JSON object")
	}
	if w.Version == nil || (*w.Version != 1 && *w.Version != 2) {
		return Constraint{}, errors.New("version must be 1 or 2")
	}
	c := Constraint{Version: *w.Version, ObserverPromotionPolicy: w.ObserverPromotionPolicy}
	if c.Replicas, err = groups("replicas", w.Replicas); err != nil {
		return Constraint{}, err
	}
	if len(c.Replicas) == 0 {
		return Constraint{}, errors.New("replicas must list at least one group")
	}
	racks := map[string]bool{}
	for i, g := range c.Replicas {
		if r := g.Rack(); r != "" {
			if racks[r] {
				return Constraint{}, fmt.Errorf("replicas[%d]: rack %q is in more than one replica group", i, r)
			}
			racks[r] = true
		}
	}
	if c.Observers, err = groups("observers", w.Observers); err != nil {
		return Constraint{}, err
	}
	if c.Version == 1 && policyPresent {
		return Constraint{}, errors.New("observerPromotionPolicy needs version 2")
	}
	return c, nil
}

func groups(field string, in []wireGroup) ([]Group, error) {
	var out []Group
	for i, g := range in {
		if g.Count < 1 {
			return nil, fmt.Errorf("%s[%d].count must be at least 1", field, i)
		}
		if rack, ok := g.Constraints["rack"]; ok && rack == "" {
			return nil, fmt.Errorf("%s[%d].constraints.rack must not be empty", field, i)
		}
		cs := map[string]string{}
		maps.Copy(cs, g.Constraints)
		out = append(out, Group{Count: g.Count, Constraints: cs})
	}
	return out, nil
}

// Canonical returns the constraint as JSON in one fixed form.
func (c Constraint) Canonical() string {
	conv := func(in []Group) []wireGroup {
		out := make([]wireGroup, 0, len(in))
		for _, g := range in {
			out = append(out, wireGroup(g))
		}
		return out
	}
	v := c.Version
	w := wire{Version: &v, Replicas: conv(c.Replicas), ObserverPromotionPolicy: c.ObserverPromotionPolicy}
	if len(c.Observers) > 0 {
		w.Observers = conv(c.Observers)
	}
	b, _ := json.Marshal(w)
	return string(b)
}

// Equal reports whether two constraint values mean the same. The broker
// returns a constraint in its own form (an empty observers list added, keys
// reordered), so text comparison would report a difference that is not one.
// A value that cannot be parsed is compared as text.
func Equal(a, b string) bool {
	ca, errA := Parse(a)
	cb, errB := Parse(b)
	if errA != nil || errB != nil {
		return a == b
	}
	return ca.Canonical() == cb.Canonical()
}

// ReplicaRacks returns the racks the replica groups name, in order, each once.
func (c Constraint) ReplicaRacks() []string {
	var out []string
	for _, g := range c.Replicas {
		if r := g.Rack(); r != "" && !slices.Contains(out, r) {
			out = append(out, r)
		}
	}
	return out
}

// AnyRack reports whether some replica group is not pinned to a rack.
func (c Constraint) AnyRack() bool {
	return slices.ContainsFunc(c.Replicas, func(g Group) bool { return g.Rack() == "" })
}

// BrokersNeeded returns, per rack, how many brokers one partition occupies
// there: replicas plus observers. Groups that name no rack are not counted.
func (c Constraint) BrokersNeeded() map[string]int {
	out := map[string]int{}
	for _, g := range slices.Concat(c.Replicas, c.Observers) {
		if r := g.Rack(); r != "" {
			out[r] += g.Count
		}
	}
	return out
}

// TotalBrokersNeeded returns how many brokers one partition occupies in all:
// every replica and observer, whatever its rack.
func (c Constraint) TotalBrokersNeeded() int {
	n := 0
	for _, g := range slices.Concat(c.Replicas, c.Observers) {
		n += g.Count
	}
	return n
}
