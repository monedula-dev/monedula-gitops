package placement

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	v1Plain      = `{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":2,"constraints":{"rack":"dc2"}}]}`
	v1Normalised = `{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":2,"constraints":{"rack":"dc2"}}],"observers":[]}`
	v1Spaced     = "{ \"replicas\": [ {\"constraints\": {\"rack\": \"dc1\"}, \"count\": 2}, {\"count\": 2, \"constraints\": {\"rack\": \"dc2\"}} ], \"version\": 1 }"
	v1Swapped    = `{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc2"}},{"count":2,"constraints":{"rack":"dc1"}}]}`
	v1Observers  = `{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc1"}}],"observers":[{"count":1,"constraints":{"rack":"dc2"}}]}`
	v2Observers  = `{"version":2,"replicas":[{"count":1,"constraints":{"rack":"dc1"}}],"observers":[{"count":1,"constraints":{"rack":"dc2"}}],"observerPromotionPolicy":"under-min-isr"}`
	v2Reordered  = `{"observerPromotionPolicy":"under-min-isr","version":2,"replicas":[{"count":1,"constraints":{"rack":"dc1"}}],"observers":[{"count":1,"constraints":{"rack":"dc2"}}]}`
)

func grp(n int, rack string) Group {
	return Group{Count: n, Constraints: map[string]string{"rack": rack}}
}

func TestParseAcceptsVersionOneAndTwo(t *testing.T) {
	c, err := Parse(v1Plain)
	require.NoError(t, err)
	assert.Equal(t, 1, c.Version)
	assert.Equal(t, []Group{grp(2, "dc1"), grp(2, "dc2")}, c.Replicas)
	assert.Empty(t, c.Observers)

	c, err = Parse(v2Observers)
	require.NoError(t, err)
	assert.Equal(t, 2, c.Version)
	assert.Equal(t, []Group{grp(1, "dc2")}, c.Observers)
	assert.Equal(t, "under-min-isr", c.ObserverPromotionPolicy)
}

func TestParseAcceptsObserversInVersionOne(t *testing.T) {
	c, err := Parse(v1Observers)
	require.NoError(t, err)
	assert.Equal(t, 1, c.Version)
	assert.Equal(t, []Group{grp(1, "dc2")}, c.Observers)
}

func TestParseRejects(t *testing.T) {
	for name, in := range map[string]string{
		"not json":                `{"version":1`,
		"trailing data":           v1Plain + ` {}`,
		"version 3":               `{"version":3,"replicas":[{"count":1,"constraints":{"rack":"a"}}]}`,
		"no version":              `{"replicas":[{"count":1,"constraints":{"rack":"a"}}]}`,
		"no replicas":             `{"version":1,"replicas":[]}`,
		"zero count":              `{"version":1,"replicas":[{"count":0,"constraints":{"rack":"a"}}]}`,
		"negative count":          `{"version":1,"replicas":[{"count":-1,"constraints":{"rack":"a"}}]}`,
		"unknown top key":         `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"a"}}],"bogus":1}`,
		"zero observer count":     `{"version":2,"replicas":[{"count":1,"constraints":{"rack":"a"}}],"observers":[{"count":0,"constraints":{"rack":"b"}}]}`,
		"promotion policy in v1":  `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"a"}}],"observerPromotionPolicy":"under-min-isr"}`,
		"empty":                   ``,
		"explicitly empty rack":   `{"version":1,"replicas":[{"count":1,"constraints":{"rack":""}}]}`,
		"non-string constraint":   `{"version":1,"replicas":[{"count":1,"constraints":{"rack":1}}]}`,
		"rack in two groups":      `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"a"}},{"count":1,"constraints":{"rack":"a"}}]}`,
		"top key in other case":   `{"VERSION":1,"Replicas":[{"Count":1,"Constraints":{"rack":"a"}}]}`,
		"version in other case":   `{"Version":1,"replicas":[{"count":1,"constraints":{"rack":"a"}}]}`,
		"group key in other case": `{"version":1,"replicas":[{"Count":1,"constraints":{"rack":"a"}}]}`,
		"constraints other case":  `{"version":1,"replicas":[{"count":1,"Constraints":{"rack":"a"}}]}`,
		"observer group key case": `{"version":1,"replicas":[{"count":1}],"observers":[{"COUNT":1}]}`,
		"unknown group key":       `{"version":1,"replicas":[{"count":1,"bogus":true}]}`,
		"policy case variant":     `{"version":2,"replicas":[{"count":1}],"observerpromotionpolicy":"under-min-isr"}`,
		"empty policy in v1":      `{"version":1,"replicas":[{"count":1}],"observerPromotionPolicy":""}`,
		"null policy in v1":       `{"version":1,"replicas":[{"count":1}],"observerPromotionPolicy":null}`,
		"not an object":           `[]`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse(in)
			assert.Error(t, err)
		})
	}
}

func TestEqualComparesByMeaning(t *testing.T) {
	assert.True(t, Equal(v1Plain, v1Normalised), "an empty observers list is the same as none")
	assert.True(t, Equal(v1Plain, v1Spaced), "whitespace and key order do not matter")
	assert.True(t, Equal(v2Observers, v2Reordered))
	assert.False(t, Equal(v1Plain, v1Swapped), "the order of the groups is part of the constraint")
	assert.False(t, Equal(v1Plain, v2Observers))
	assert.False(t, Equal(v1Plain, ""))
}

func TestEqualFallsBackToTextWhenAValueCannotBeParsed(t *testing.T) {
	assert.True(t, Equal("garbage", "garbage"))
	assert.False(t, Equal("garbage", v1Plain))
	assert.True(t, Equal("", ""))
}

func TestBrokersNeededSumsReplicasAndObserversPerRack(t *testing.T) {
	c, err := Parse(`{"version":2,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":1,"constraints":{"rack":"dc2"}}],"observers":[{"count":1,"constraints":{"rack":"dc2"}},{"count":1,"constraints":{"rack":"dc3"}}]}`)
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"dc1": 2, "dc2": 2, "dc3": 1}, c.BrokersNeeded())
	assert.Equal(t, []string{"dc1", "dc2"}, c.ReplicaRacks())
}

func TestCanonicalIsStable(t *testing.T) {
	a, err := Parse(v1Spaced)
	require.NoError(t, err)
	b, err := Parse(v1Normalised)
	require.NoError(t, err)
	assert.Equal(t, a.Canonical(), b.Canonical())
	_, err = Parse(a.Canonical())
	assert.NoError(t, err, "the canonical form parses")
}

func TestParseAcceptsGroupsWithoutARack(t *testing.T) {
	for name, in := range map[string]string{
		"no constraints key":                  `{"version":2,"replicas":[{"count":3}]}`,
		"empty constraints":                   `{"version":2,"replicas":[{"count":3,"constraints":{}}]}`,
		"other constraint key":                `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"a","zone":"z"}}]}`,
		"v2 without policy":                   `{"version":2,"replicas":[{"count":1,"constraints":{"rack":"a"}}]}`,
		"same rack in observers and replicas": `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"a"}}],"observers":[{"count":1,"constraints":{"rack":"a"}}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse(in)
			assert.NoError(t, err)
		})
	}
	c, err := Parse(`{"version":1,"replicas":[{"count":1,"constraints":{"rack":"a","zone":"z"}}]}`)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"rack": "a", "zone": "z"}, c.Replicas[0].Constraints)
	assert.Equal(t, "a", c.Replicas[0].Rack())
}

func TestEqualTreatsAMissingAndAnEmptyConstraintsAsOne(t *testing.T) {
	assert.True(t, Equal(`{"version":2,"replicas":[{"count":2}]}`, `{"version":2,"replicas":[{"count":2,"constraints":{}}],"observers":[]}`))
	assert.True(t, Equal(
		`{"version":1,"replicas":[{"count":1,"constraints":{"rack":"a","zone":"z"}}]}`,
		`{"version":1,"replicas":[{"count":1,"constraints":{"zone":"z","rack":"a"}}]}`))
	assert.False(t, Equal(
		`{"version":1,"replicas":[{"count":1,"constraints":{"rack":"a","zone":"z"}}]}`,
		`{"version":1,"replicas":[{"count":1,"constraints":{"rack":"a"}}]}`))
	assert.False(t, Equal(
		`{"version":2,"replicas":[{"count":1}]}`,
		`{"version":2,"replicas":[{"count":1}],"observerPromotionPolicy":"under-min-isr"}`),
		"a version 2 constraint without a policy is not one with a policy")
}

func TestAnyRackAndTotals(t *testing.T) {
	c, err := Parse(`{"version":2,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":1}],"observers":[{"count":1,"constraints":{"rack":"dc2"}}]}`)
	require.NoError(t, err)
	assert.True(t, c.AnyRack())
	assert.Equal(t, []string{"dc1"}, c.ReplicaRacks())
	assert.Equal(t, map[string]int{"dc1": 2, "dc2": 1}, c.BrokersNeeded())
	assert.Equal(t, 4, c.TotalBrokersNeeded())

	c, err = Parse(v1Plain)
	require.NoError(t, err)
	assert.False(t, c.AnyRack())
	assert.Equal(t, 4, c.TotalBrokersNeeded())
}

func TestParseKeepsAcceptingNullObserversAndAnEmptyPolicyInVersionTwo(t *testing.T) {
	for name, in := range map[string]string{
		"null observers":    `{"version":1,"replicas":[{"count":1}],"observers":null}`,
		"v2 empty policy":   `{"version":2,"replicas":[{"count":1}],"observerPromotionPolicy":""}`,
		"v2 null policy":    `{"version":2,"replicas":[{"count":1}],"observerPromotionPolicy":null}`,
		"v2 observers only": `{"version":2,"replicas":[{"count":1}],"observers":[{"count":1}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse(in)
			assert.NoError(t, err)
		})
	}
}

func TestEqualIsFalseWhenOnlyTheVersionDiffers(t *testing.T) {
	v1 := `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"a"}}]}`
	v2 := `{"version":2,"replicas":[{"count":1,"constraints":{"rack":"a"}}]}`
	assert.False(t, Equal(v1, v2))
}

func TestEqualIsFalseWhenOnlyTheOrderOfObserverGroupsDiffers(t *testing.T) {
	ab := `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"x"}}],"observers":[{"count":1,"constraints":{"rack":"a"}},{"count":1,"constraints":{"rack":"b"}}]}`
	ba := `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"x"}}],"observers":[{"count":1,"constraints":{"rack":"b"}},{"count":1,"constraints":{"rack":"a"}}]}`
	assert.False(t, Equal(ab, ba))
}
