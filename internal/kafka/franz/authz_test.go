package franz

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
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
