package v1alpha1

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// findSettleTime returns the settleTime schema node found anywhere below n.
func findSettleTime(n any) map[string]any {
	switch v := n.(type) {
	case map[string]any:
		if s, ok := v["settleTime"].(map[string]any); ok {
			return s
		}
		for _, c := range v {
			if s := findSettleTime(c); s != nil {
				return s
			}
		}
	case []any:
		for _, c := range v {
			if s := findSettleTime(c); s != nil {
				return s
			}
		}
	}
	return nil
}

func TestSettleTimePatternOfTheGeneratedCRD(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "config", "crd", "gitops.monedula.dev_kafkaclusters.yaml"))
	require.NoError(t, err)
	var doc any
	require.NoError(t, yaml.Unmarshal(raw, &doc))
	schema := findSettleTime(doc)
	require.NotNil(t, schema, "settleTime is not in the generated CRD")
	pattern, _ := schema["pattern"].(string)
	require.NotEmpty(t, pattern)
	re := regexp.MustCompile(pattern)

	accepted := []string{"0s", "30m", "1h30m", "1.5h", "30m0s", "99999h"}
	rejected := []string{"-5m", "1d", "0", "9999999999h", ""}
	for _, s := range accepted {
		assert.True(t, re.MatchString(s), "%q should match", s)
		_, err := time.ParseDuration(s)
		assert.NoError(t, err, "%q should parse", s)
	}
	for _, s := range rejected {
		assert.False(t, re.MatchString(s), "%q should not match", s)
	}

	// The longest value the field admits must still decode.
	maxLen, ok := schema["maxLength"].(int)
	require.True(t, ok, "settleTime needs a maxLength")
	longest := strings.Repeat("99999h", maxLen/len("99999h"))
	require.LessOrEqual(t, len(longest), maxLen)
	assert.True(t, re.MatchString(longest))
	_, err = time.ParseDuration(longest)
	assert.NoError(t, err, "the longest admitted value must parse")
}
