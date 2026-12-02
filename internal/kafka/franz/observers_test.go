package franz

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tag number is the whole contract with Confluent Server. It comes from
// common/message/AlterPartitionReassignmentsRequest.json and
// MetadataResponse.json in kafka-clients-*-ce.jar. Changing it is only correct
// if Confluent changed it, and then the multi-rack matrix cells tell you.
func TestObserversTagIsConfluents(t *testing.T) {
	assert.Equal(t, uint32(10000), observersTag)
}

func TestEncodeObservers(t *testing.T) {
	assert.Equal(t, []byte{0x03, 0, 0, 0, 3, 0, 0, 0, 6}, encodeObservers([]int32{3, 6}))
	assert.Equal(t, []byte{0x01}, encodeObservers(nil))
}

func TestDecodeObservers(t *testing.T) {
	got, err := decodeObservers([]byte{0x03, 0, 0, 0, 3, 0, 0, 0, 6})
	require.NoError(t, err)
	assert.Equal(t, []int32{3, 6}, got)

	got, err = decodeObservers([]byte{0x01})
	require.NoError(t, err)
	assert.Empty(t, got)

	// A null compact array (length 0) is also "no observers".
	got, err = decodeObservers([]byte{0x00})
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestDecodeObserversRejectsMalformed(t *testing.T) {
	for name, b := range map[string][]byte{
		"empty":     {},
		"truncated": {0x03, 0, 0, 0, 3, 0, 0},
		"trailing":  {0x02, 0, 0, 0, 3, 0xff},
		// A length whose byte count overflows int: (n-1)*4 wraps to 0 for the
		// first and n-1 is negative as an int for the second.
		"huge":          binary.AppendUvarint(nil, 1<<62+1),
		"huge negative": binary.AppendUvarint(nil, 1<<63+1),
	} {
		assert.NotPanics(t, func() {
			_, err := decodeObservers(b)
			assert.Error(t, err, name)
		}, name)
	}
}

func TestObserversRoundTrip(t *testing.T) {
	in := []int32{1, 200, 70000}
	out, err := decodeObservers(encodeObservers(in))
	require.NoError(t, err)
	assert.Equal(t, in, out)
}
