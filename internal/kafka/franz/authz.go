package franz

import (
	"context"
	"fmt"
	"math"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// aclOperationAlter is Kafka's AclOperation code for ALTER.
const aclOperationAlter = 7

func alterFromAuthorizedOperations(bits int32) (allowed, known bool) {
	if bits == math.MinInt32 {
		return false, false
	}
	return bits&(1<<aclOperationAlter) != 0, true
}

// CanAlterCluster asks the broker which cluster operations the connected
// principal is authorized for (KIP-430) and reports Alter.
func (c *Client) CanAlterCluster(ctx context.Context) (allowed, known bool, err error) {
	req := kmsg.NewPtrDescribeClusterRequest()
	req.IncludeClusterAuthorizedOperations = true
	resp, err := req.RequestWith(ctx, c.kgo)
	if err != nil {
		return false, false, fmt.Errorf("describing the cluster: %w", err)
	}
	if err := kerr.ErrorForCode(resp.ErrorCode); err != nil {
		return false, false, fmt.Errorf("describing the cluster: %w", err)
	}
	allowed, known = alterFromAuthorizedOperations(resp.ClusterAuthorizedOperations)
	return allowed, known, nil
}
