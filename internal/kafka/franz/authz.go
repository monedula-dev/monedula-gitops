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

func buildDescribeClusterRequest() *kmsg.DescribeClusterRequest {
	req := kmsg.NewPtrDescribeClusterRequest()
	req.IncludeClusterAuthorizedOperations = true
	return req
}

func alterFromDescribeClusterResponse(resp *kmsg.DescribeClusterResponse) (allowed, known bool, err error) {
	if err := kerr.ErrorForCode(resp.ErrorCode); err != nil {
		return false, false, fmt.Errorf("describing the cluster: %w", err)
	}
	allowed, known = alterFromAuthorizedOperations(resp.ClusterAuthorizedOperations)
	return allowed, known, nil
}

// CanAlterCluster asks the broker which cluster operations the connected
// principal is authorized for and reports Alter. It uses the DescribeCluster
// API (KIP-700) with the authorized-operations bitfield of KIP-430. The
// request and response handling are the pure functions above; the round trip
// is covered by the integration test TestCanAlterCluster.
func (c *Client) CanAlterCluster(ctx context.Context) (allowed, known bool, err error) {
	resp, err := buildDescribeClusterRequest().RequestWith(ctx, c.kgo)
	if err != nil {
		return false, false, fmt.Errorf("describing the cluster: %w", err)
	}
	return alterFromDescribeClusterResponse(resp)
}
