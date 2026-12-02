package matrix

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// overlayNamePattern is the safe vocabulary for an Overlays entry: it gets
// interpolated into a filename (compose.<name>.yaml) by the e2e runner, so it
// must not contain path separators, "..", or anything else that could escape
// the profile directory.
var overlayNamePattern = regexp.MustCompile(`^[a-z0-9]+$`)

func TestCellsLoad(t *testing.T) {
	cells := Cells()
	require.NotEmpty(t, cells, "versions.yaml produced no cells")

	seen := map[string]bool{}
	for _, c := range cells {
		assert.NotEmpty(t, c.ID, "cell with empty id")
		assert.False(t, seen[c.ID], "duplicate cell id %q", c.ID)
		seen[c.ID] = true

		assert.Contains(t, []string{FamilyApache, FamilyConfluent}, c.Family,
			"cell %q has unknown family %q", c.ID, c.Family)
		assert.NotEmpty(t, c.Image, "cell %q has no image", c.ID)
		assert.NotEmpty(t, c.Tiers, "cell %q declares no tiers", c.ID)

		for _, tier := range c.Tiers {
			assert.Contains(t, []string{TierIntegration, TierE2E}, tier,
				"cell %q has unknown tier %q", c.ID, tier)
		}
		for _, capability := range c.Capabilities {
			assert.Contains(t,
				[]string{CapTopics, CapACLs, CapQuotas, CapSCRAM, CapSchemaRegistry, CapMDS, CapClusterLinking, CapReplicaPlacement},
				capability, "cell %q has unknown capability %q", c.ID, capability)
		}
		for _, overlay := range c.Overlays {
			assert.NotEmpty(t, overlay, "cell %q declares an empty overlay name", c.ID)
			assert.Regexp(t, overlayNamePattern, overlay,
				"cell %q has overlay name %q outside the safe pattern (lowercase letters and digits only)",
				c.ID, overlay)
		}

		// The e2e runner's profile-gated scenario tests only know about "",
		// "auth-mds" and "cluster-link" (test/e2e/cli/runner_test.go skips on
		// Profile != "", Profile != "auth-mds" or Profile != "cluster-link").
		// Any other value isn't a typo that fails loudly:
		// every one of those tests would just skip, go test would exit 0, and the
		// cell would report a green PASS while running zero of its scenarios.
		assert.Contains(t, []string{"", "auth-mds", "cluster-link", "multi-rack"}, c.Profile,
			"cell %q has profile %q, which no e2e runner test recognises — it would silently skip every profile-gated scenario for this cell instead of failing", c.ID, c.Profile)
	}
}

func TestExactlyOneDefault(t *testing.T) {
	var defaults []string
	for _, c := range Cells() {
		if c.Default {
			defaults = append(defaults, c.ID)
		}
	}
	require.Len(t, defaults, 1, "want exactly one cell with default: true, got %v", defaults)
}

// A cell claiming the schemaregistry capability must say which image provides
// it, and an image without the claim would never be started.
func TestSchemaRegistryImageMatchesCapability(t *testing.T) {
	for _, c := range Cells() {
		assert.Equal(t, c.Supports(CapSchemaRegistry), c.SchemaRegistryImage != "",
			"cell %q: schemaregistry capability and schemaRegistryImage disagree", c.ID)
	}
}

func TestGet(t *testing.T) {
	c, err := Get("cp-8.3")
	require.NoError(t, err)
	assert.Equal(t, "confluentinc/cp-kafka:8.3.3", c.Image)

	_, err = Get("no-such-cell")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no-such-cell")
}

func TestFromEnvUnsetReturnsDefault(t *testing.T) {
	t.Setenv(EnvCell, "")
	c, err := FromEnv()
	require.NoError(t, err)
	assert.True(t, c.Default, "FromEnv with unset %s returned non-default cell %q", EnvCell, c.ID)
	assert.Equal(t, Default().ID, c.ID)
}

func TestFromEnvNamedCell(t *testing.T) {
	t.Setenv(EnvCell, "ak-4.0")
	c, err := FromEnv()
	require.NoError(t, err)
	assert.Equal(t, "ak-4.0", c.ID)
	assert.Equal(t, FamilyApache, c.Family)
}

func TestFromEnvUnknownCellErrors(t *testing.T) {
	t.Setenv(EnvCell, "ak-9.9")
	_, err := FromEnv()
	require.Error(t, err)
}

func TestSupports(t *testing.T) {
	c, err := Get("ak-3.9")
	require.NoError(t, err)
	assert.True(t, c.Supports(CapTopics))
	assert.False(t, c.Supports(CapSchemaRegistry))
	assert.False(t, c.Supports(CapMDS))
}

func TestForTier(t *testing.T) {
	integration := ForTier(TierIntegration)
	e2e := ForTier(TierE2E)

	require.NotEmpty(t, integration)
	require.NotEmpty(t, e2e)

	for _, c := range integration {
		assert.True(t, c.InTier(TierIntegration))
	}
	// Every tier must have at least one cell able to exercise Schema Registry,
	// or the SR code paths silently stop being covered.
	var srCells int
	for _, c := range e2e {
		if c.Supports(CapSchemaRegistry) {
			srCells++
		}
	}
	assert.Positive(t, srCells, "no e2e cell supports schemaregistry")
}

// The MDS profile is reachable only through a cell that names it. If no such
// cell exists in the e2e tier, scenario 22 silently stops running.
func TestMDSProfileHasACell(t *testing.T) {
	var found bool
	for _, c := range ForTier(TierE2E) {
		if c.Profile == "auth-mds" && c.Supports(CapMDS) {
			found = true
		}
	}
	assert.True(t, found, "no e2e cell provides the auth-mds profile")
}

// The cluster-link profile is reachable only through a cell that names it. If
// no such cell exists in the e2e tier, the cluster-linking scenario silently
// stops running.
func TestClusterLinkProfileHasACell(t *testing.T) {
	var found bool
	for _, c := range ForTier(TierE2E) {
		if c.Profile == "cluster-link" && c.Supports(CapClusterLinking) {
			found = true
		}
	}
	assert.True(t, found, "no e2e cell provides the cluster-link profile")
}

// The multi-rack profile is reachable only through a cell that names it.
func TestMultiRackProfileHasCell(t *testing.T) {
	found := false
	for _, c := range ForTier(TierE2E) {
		if c.Profile == "multi-rack" && c.Supports(CapReplicaPlacement) {
			found = true
		}
	}
	assert.True(t, found, "no e2e cell provides the multi-rack profile")
}

func imageTag(image string) string {
	return image[strings.LastIndex(image, ":")+1:]
}

// Leader distribution on topics with observers depends on an undocumented
// Confluent Server wire field (tagged field 10000, see
// internal/kafka/franz/observers.go). Every Confluent Platform version the
// matrix claims to support must therefore also run the multi-rack scenarios on
// the matching cp-server image. Adding a Confluent line without its multi-rack
// cell fails here, so the field is re-verified before the version ships.
func TestEveryConfluentLineHasAMultiRackCell(t *testing.T) {
	for _, c := range Cells() {
		if c.Profile == "multi-rack" {
			assert.True(t, strings.HasPrefix(c.Image, "confluentinc/cp-server:"),
				"cell %q: the multi-rack profile needs a cp-server image, got %q", c.ID, c.Image)
			assert.True(t, c.InTier(TierE2E), "cell %q must be in the e2e tier", c.ID)
		}
	}
	assert.Empty(t, cellsWithoutARackCell(Cells()))
}

// cellsWithoutARackCell describes every Confluent cell whose version no
// multi-rack cell runs. Every Confluent cell counts, the profile-pinned ones
// too: a line the matrix supports only through its MDS or cluster-link cell is
// still a supported line. Only the multi-rack cells themselves are left out.
func cellsWithoutARackCell(cells []Cell) []string {
	rack := map[string]bool{}
	for _, c := range cells {
		if c.Profile == "multi-rack" {
			rack[imageTag(c.Image)] = true
		}
	}
	var missing []string
	for _, c := range cells {
		if c.Family != FamilyConfluent || c.Profile == "multi-rack" || rack[imageTag(c.Image)] {
			continue
		}
		missing = append(missing, "cell "+c.ID+" supports Confluent Platform "+imageTag(c.Image)+
			", but no multi-rack cell runs cp-server:"+imageTag(c.Image))
	}
	return missing
}

func TestCellsWithoutARackCell(t *testing.T) {
	cells := []Cell{
		{ID: "ak-4.4", Family: FamilyApache, Image: "apache/kafka:4.4.0"},
		{ID: "cp-8.3", Family: FamilyConfluent, Image: "confluentinc/cp-kafka:8.3.1"},
		{ID: "cp-8.3-rack", Family: FamilyConfluent, Image: "confluentinc/cp-server:8.3.1", Profile: "multi-rack"},
		// Lines present only as a profile-pinned cell.
		{ID: "cp-7.6-mds", Family: FamilyConfluent, Image: "confluentinc/cp-server:7.6.13", Profile: "auth-mds"},
		{ID: "cp-8.1-link", Family: FamilyConfluent, Image: "confluentinc/cp-server:8.1.2", Profile: "cluster-link"},
	}
	assert.Equal(t, []string{
		"cell cp-7.6-mds supports Confluent Platform 7.6.13, but no multi-rack cell runs cp-server:7.6.13",
		"cell cp-8.1-link supports Confluent Platform 8.1.2, but no multi-rack cell runs cp-server:8.1.2",
	}, cellsWithoutARackCell(cells))
}

// The multi-rack scenarios require the replica-placement capability; a
// multi-rack cell without it would bring the stack up and skip them all.
func TestEveryMultiRackCellDeclaresReplicaPlacement(t *testing.T) {
	assert.Empty(t, rackCellsWithoutReplicaPlacement(Cells()))
}

func rackCellsWithoutReplicaPlacement(cells []Cell) []string {
	var missing []string
	for _, c := range cells {
		if c.Profile == "multi-rack" && !c.Supports(CapReplicaPlacement) {
			missing = append(missing, c.ID)
		}
	}
	return missing
}

func TestRackCellsWithoutReplicaPlacement(t *testing.T) {
	cells := []Cell{
		{ID: "cp-8.3-rack", Profile: "multi-rack", Capabilities: []string{CapTopics, CapReplicaPlacement}},
		{ID: "cp-8.0-rack", Profile: "multi-rack", Capabilities: []string{CapTopics}},
		{ID: "cp-8.3", Capabilities: []string{CapTopics}},
	}
	assert.Equal(t, []string{"cp-8.0-rack"}, rackCellsWithoutReplicaPlacement(cells))
}
