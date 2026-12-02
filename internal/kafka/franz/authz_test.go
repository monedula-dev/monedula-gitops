package franz

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestAlterFromAuthorizedOperations(t *testing.T) {
	// Kafka's AclOperation codes: READ 3, WRITE 4, CREATE 5, DELETE 6,
	// ALTER 7, DESCRIBE 8, CLUSTER_ACTION 9.
	const alter, describe = 1 << 7, 1 << 8

	allowed, known := alterFromAuthorizedOperations(alter | describe)
	assert.True(t, known)
	assert.True(t, allowed)

	allowed, known = alterFromAuthorizedOperations(describe)
	assert.True(t, known)
	assert.False(t, allowed)

	_, known = alterFromAuthorizedOperations(math.MinInt32)
	assert.False(t, known, "the broker did not report authorized operations")
}

func TestAlterFromAuthorizedOperationsEdges(t *testing.T) {
	allowed, known := alterFromAuthorizedOperations(0)
	assert.True(t, known, "an empty set is an answer: nothing is authorized")
	assert.False(t, allowed)

	allowed, known = alterFromAuthorizedOperations(1 << 7)
	assert.True(t, known)
	assert.True(t, allowed, "bit 7 alone")

	allowed, known = alterFromAuthorizedOperations(-1) // every bit set
	assert.True(t, known)
	assert.True(t, allowed)

	allowed, known = alterFromAuthorizedOperations(math.MaxInt32 &^ (1 << 7))
	assert.True(t, known)
	assert.False(t, allowed, "every bit but ALTER")
}

func TestBuildDescribeClusterRequestAsksForAuthorizedOperations(t *testing.T) {
	assert.True(t, buildDescribeClusterRequest().IncludeClusterAuthorizedOperations)
}

func TestAlterFromDescribeClusterResponse(t *testing.T) {
	resp := kmsg.NewPtrDescribeClusterResponse()
	resp.ClusterAuthorizedOperations = 1 << 7
	allowed, known, err := alterFromDescribeClusterResponse(resp)
	require.NoError(t, err)
	assert.True(t, allowed)
	assert.True(t, known)

	resp.ClusterAuthorizedOperations = math.MinInt32
	allowed, known, err = alterFromDescribeClusterResponse(resp)
	require.NoError(t, err)
	assert.False(t, allowed)
	assert.False(t, known)

	resp.ErrorCode = kerr.ClusterAuthorizationFailed.Code
	_, _, err = alterFromDescribeClusterResponse(resp)
	require.ErrorIs(t, err, kerr.ClusterAuthorizationFailed)
}
