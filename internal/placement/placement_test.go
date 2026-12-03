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

func TestParseAcceptsVersionOneAndTwo(t *testing.T) {
	c, err := Parse(v1Plain)
	require.NoError(t, err)
	assert.Equal(t, 1, c.Version)
	assert.Equal(t, []Group{{Count: 2, Rack: "dc1"}, {Count: 2, Rack: "dc2"}}, c.Replicas)
	assert.Empty(t, c.Observers)

	c, err = Parse(v2Observers)
	require.NoError(t, err)
	assert.Equal(t, 2, c.Version)
	assert.Equal(t, []Group{{Count: 1, Rack: "dc2"}}, c.Observers)
	assert.Equal(t, "under-min-isr", c.ObserverPromotionPolicy)
}

func TestParseAcceptsObserversInVersionOne(t *testing.T) {
	c, err := Parse(v1Observers)
	require.NoError(t, err)
	assert.Equal(t, 1, c.Version)
	assert.Equal(t, []Group{{Count: 1, Rack: "dc2"}}, c.Observers)
}

func TestParseRejects(t *testing.T) {
	for name, in := range map[string]string{
		"not json":               `{"version":1`,
		"trailing data":          v1Plain + ` {}`,
		"version 3":              `{"version":3,"replicas":[{"count":1,"constraints":{"rack":"a"}}]}`,
		"no version":             `{"replicas":[{"count":1,"constraints":{"rack":"a"}}]}`,
		"no replicas":            `{"version":1,"replicas":[]}`,
		"zero count":             `{"version":1,"replicas":[{"count":0,"constraints":{"rack":"a"}}]}`,
		"negative count":         `{"version":1,"replicas":[{"count":-1,"constraints":{"rack":"a"}}]}`,
		"no rack":                `{"version":1,"replicas":[{"count":1,"constraints":{}}]}`,
		"empty rack":             `{"version":1,"replicas":[{"count":1,"constraints":{"rack":""}}]}`,
		"other constraint key":   `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"a","zone":"z"}}]}`,
		"unknown top key":        `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"a"}}],"bogus":1}`,
		"zero observer count":    `{"version":2,"replicas":[{"count":1,"constraints":{"rack":"a"}}],"observers":[{"count":0,"constraints":{"rack":"b"}}]}`,
		"promotion policy in v1": `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"a"}}],"observerPromotionPolicy":"under-min-isr"}`,
		"empty":                  ``,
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
