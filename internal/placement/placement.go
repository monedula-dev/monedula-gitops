// Package placement parses and compares Confluent replica placement
// constraints, the JSON value of confluent.placement.constraints.
package placement

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
)

// ConfigKey is the topic config that holds a topic's placement constraint.
const ConfigKey = "confluent.placement.constraints"

// Group is a number of replicas, or observers, placed in one rack.
type Group struct {
	Count int
	Rack  string
}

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

// Parse reads a constraint and checks that it is one the tool understands.
func Parse(s string) (Constraint, error) {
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
	var err error
	if c.Replicas, err = groups("replicas", w.Replicas); err != nil {
		return Constraint{}, err
	}
	if len(c.Replicas) == 0 {
		return Constraint{}, errors.New("replicas must list at least one group")
	}
	if c.Observers, err = groups("observers", w.Observers); err != nil {
		return Constraint{}, err
	}
	if c.Version == 1 && c.ObserverPromotionPolicy != "" {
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
		rack := g.Constraints["rack"]
		if rack == "" || len(g.Constraints) != 1 {
			return nil, fmt.Errorf("%s[%d].constraints must hold exactly one key, rack, with a value", field, i)
		}
		out = append(out, Group{Count: g.Count, Rack: rack})
	}
	return out, nil
}

// Canonical returns the constraint as JSON in one fixed form.
func (c Constraint) Canonical() string {
	conv := func(in []Group) []wireGroup {
		out := make([]wireGroup, 0, len(in))
		for _, g := range in {
			out = append(out, wireGroup{Count: g.Count, Constraints: map[string]string{"rack": g.Rack}})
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

// ReplicaRacks returns the racks of the replica groups, in order, each once.
func (c Constraint) ReplicaRacks() []string {
	var out []string
	for _, g := range c.Replicas {
		if !slices.Contains(out, g.Rack) {
			out = append(out, g.Rack)
		}
	}
	return out
}

// BrokersNeeded returns, per rack, how many brokers one partition occupies
// there: replicas plus observers.
func (c Constraint) BrokersNeeded() map[string]int {
	out := map[string]int{}
	for _, g := range slices.Concat(c.Replicas, c.Observers) {
		out[g.Rack] += g.Count
	}
	return out
}
