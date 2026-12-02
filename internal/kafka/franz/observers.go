package franz

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// observersTag is the tagged field in which Confluent Server carries the
// observers of a partition: "Observers", []int32, tag 10000, on each partition
// of MetadataResponse (v9+), AlterPartitionReassignmentsRequest and
// ListPartitionReassignmentsResponse.
//
// It is not a documented interface. The definition is in
// common/message/*.json inside kafka-clients-<version>-ce.jar of the
// confluentinc/cp-server image. The multi-rack matrix cells
// (internal/matrix/versions.yaml, profile multi-rack) verify it against a real
// broker for every supported Confluent Server line.
const observersTag uint32 = 10000

// encodeObservers encodes ids as a compact (flexible-version) int32 array:
// uvarint(len+1), then each id big-endian.
func encodeObservers(ids []int32) []byte {
	b := binary.AppendUvarint(nil, uint64(len(ids))+1)
	for _, id := range ids {
		b = binary.BigEndian.AppendUint32(b, uint32(id))
	}
	return b
}

// decodeObservers is the inverse of encodeObservers. It rejects anything that
// is not exactly one compact int32 array, so a change of the field's type on
// the broker side surfaces as an error instead of as wrong broker ids.
func decodeObservers(b []byte) ([]int32, error) {
	n, w := binary.Uvarint(b)
	if w <= 0 {
		return nil, errors.New("observers field: missing array length")
	}
	b = b[w:]
	if n == 0 {
		n = 1 // null array
	}
	// Bound the length in unsigned space, against the bytes actually present,
	// before it becomes an int: a hostile length would otherwise overflow the
	// multiplication (or turn negative) and reach make.
	ids := n - 1
	if ids > uint64(len(b))/4 || ids*4 != uint64(len(b)) {
		return nil, fmt.Errorf("observers field: length says %d id(s), which does not match %d byte(s)", ids, len(b))
	}
	count := int(ids)
	out := make([]int32, 0, count)
	for i := 0; i < count; i++ {
		out = append(out, int32(binary.BigEndian.Uint32(b[i*4:])))
	}
	return out, nil
}
