package cli

import (
	"os"
	"path/filepath"

	"github.com/monedula-dev/monedula-gitops/internal/access"
	"github.com/monedula-dev/monedula-gitops/internal/cluster"
	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	"github.com/monedula-dev/monedula-gitops/internal/kafka/mock"
	"github.com/monedula-dev/monedula-gitops/internal/kafkarest"
	restmock "github.com/monedula-dev/monedula-gitops/internal/kafkarest/mock"
	"github.com/monedula-dev/monedula-gitops/internal/mds"
	mdsmock "github.com/monedula-dev/monedula-gitops/internal/mds/mock"
	"github.com/monedula-dev/monedula-gitops/internal/pipeline"
	"github.com/monedula-dev/monedula-gitops/internal/rbac"
	"github.com/monedula-dev/monedula-gitops/internal/schemaregistry"
	schemamock "github.com/monedula-dev/monedula-gitops/internal/schemaregistry/mock"
	"github.com/monedula-dev/monedula-gitops/internal/secrets"
)

// mockStateAnnotation names a file holding mock live state for a cluster. It is
// a hermetic test seam: when present on the selected KafkaCluster,
// buildLiveClient returns a mock seeded from that file instead of dialing a real
// broker. Production clusters omit it and get the real franz-go client.
const mockStateAnnotation = "gitops.monedula.dev/mock-state-file"

// mockSchemaAnnotation names a file holding mock Schema Registry state for a
// cluster. It is the hermetic test seam mirroring mockStateAnnotation: when
// present on the selected KafkaCluster, buildSchemaClient returns a mock seeded
// from that file instead of dialing a real registry.
const mockSchemaAnnotation = "gitops.monedula.dev/mock-schema-file"

// mockMDSAnnotation names a file holding mock MDS role-binding state for a
// cluster. It is the hermetic test seam mirroring mockStateAnnotation: when
// present on the selected KafkaCluster, buildMDSClient returns a mock seeded
// from that file instead of dialing a real MDS endpoint.
const mockMDSAnnotation = "gitops.monedula.dev/mock-mds-file"

// mockRESTAnnotation names a file holding mock Kafka REST v3 (cluster link and
// mirror) state for a cluster. It is the hermetic test seam mirroring
// mockStateAnnotation: when present on the selected KafkaCluster,
// buildRESTClient returns a mock seeded from that file instead of dialing a
// real REST endpoint.
const mockRESTAnnotation = "gitops.monedula.dev/mock-rest-file"

// errNoClusterSelected is the message of a command that needs one cluster when
// several are loaded and --cluster does not pick one.
const errNoClusterSelected = "multiple clusters loaded; use --cluster to select one"

// buildLiveClient resolves the live AdminClient for the selected cluster and a
// cleanup func the caller must defer.
//
// If the selected KafkaCluster carries the mock-state annotation
//
//	metadata.annotations["gitops.monedula.dev/mock-state-file"]
//
// live state is seeded from that file (path resolved relative to the first
// --cluster-config-file argument) and cleanup is a no-op. Otherwise a real
// franz-go client is built from the cluster spec and cleanup closes it.
func buildLiveClient(plan *pipeline.Plan, clusterConfigFiles []string) (kafka.AdminClient, func(), error) {
	noop := func() {}
	if plan.SelectedCluster == "" {
		return nil, noop, &ExitError{Code: 2, Msg: errNoClusterSelected}
	}

	cl := plan.Clusters[plan.SelectedCluster]
	var stateFile string
	if cl != nil {
		stateFile = cl.Annotations[mockStateAnnotation]
	}
	if stateFile != "" {
		resolved := filepath.Join(baseDir(clusterConfigFiles), stateFile)
		c, err := mock.FromFile(resolved)
		if err != nil {
			return nil, noop, &ExitError{Code: 2, Msg: err.Error()}
		}
		return c, noop, nil
	}

	client, closeClient, err := cluster.BuildKafkaClient(cl, secrets.FileEnvResolver{BaseDir: baseDir(clusterConfigFiles)})
	if err != nil {
		return nil, noop, &ExitError{Code: 2, Msg: err.Error()}
	}
	return client, closeClient, nil
}

// buildSchemaClient resolves the Schema Registry client for the selected
// cluster, or (nil, nil) when the cluster has no schemaRegistry configured (no
// SR -> empty schema diff, which is fine because validation already gated
// declaring spec.schema against an SR-less cluster).
//
// Hermetic seam: if the selected KafkaCluster carries the mock-schema
// annotation the client is seeded from that file (path resolved like
// mock-state). Otherwise a real confluent client is built from the SR spec,
// resolving basic-auth credentials (if any) via internal/secrets relative to
// the cluster-config directory. Errors are returned plain; the caller wraps
// them as ExitError{2}.
func buildSchemaClient(plan *pipeline.Plan, clusterConfigFiles []string) (schemaregistry.Client, error) {
	if plan.SelectedCluster == "" {
		return nil, &ExitError{Code: 2, Msg: errNoClusterSelected}
	}
	cl := plan.Clusters[plan.SelectedCluster]
	if cl == nil || cl.Spec.SchemaRegistry == nil {
		return nil, nil
	}

	base := baseDir(clusterConfigFiles)

	if sf := cl.Annotations[mockSchemaAnnotation]; sf != "" {
		resolved := filepath.Join(base, sf)
		return schemamock.FromFile(resolved)
	}

	return cluster.BuildSchemaClient(cl, secrets.FileEnvResolver{BaseDir: base})
}

// baseDir is the directory mock-state paths resolve against: the first
// --cluster-config-file arg used directly when it is a directory, else its
// parent directory.
func baseDir(clusterConfigFiles []string) string {
	if len(clusterConfigFiles) == 0 {
		return "."
	}
	first := clusterConfigFiles[0]
	if info, err := os.Stat(first); err == nil && info.IsDir() {
		return first
	}
	return filepath.Dir(first)
}

// buildMDSClient resolves the MDS client for the selected cluster, or (nil, nil)
// when the cluster has no authorization.mds configured and no mock annotation.
//
// Hermetic seam: if the selected KafkaCluster carries the mock-mds annotation
// the client is seeded from that file (path resolved like mock-state). Otherwise
// a real MDS client is built from the cluster spec, resolving credentials via
// internal/secrets relative to the cluster-config directory. Errors are returned
// plain; the caller wraps them as ExitError{2}.
func buildMDSClient(plan *pipeline.Plan, clusterConfigFiles []string) (mds.Client, error) {
	if plan.SelectedCluster == "" {
		return nil, &ExitError{Code: 2, Msg: errNoClusterSelected}
	}
	cl := plan.Clusters[plan.SelectedCluster]

	base := baseDir(clusterConfigFiles)

	// Hermetic mock seam: annotation takes precedence over real client.
	if cl != nil {
		if mf := cl.Annotations[mockMDSAnnotation]; mf != "" {
			resolved := filepath.Join(base, mf)
			return mdsmock.FromFile(resolved)
		}
	}

	// No mock: build the real client (returns nil when MDS not configured).
	return cluster.BuildMDSClient(cl, secrets.FileEnvResolver{BaseDir: base})
}

// buildRESTClient resolves the Kafka REST v3 client for the selected cluster, or
// (nil, nil) when the cluster has no spec.rest and no mock annotation.
//
// Hermetic seam: if the selected KafkaCluster carries the mock-rest annotation
// the client is seeded from that file (path resolved like mock-state).
// Otherwise a real client is built from spec.rest, resolving credentials via
// internal/secrets relative to the cluster-config directory. When several
// clusters are loaded and none is selected the error is already an
// *ExitError{Code: 2}; every other error (mock file, spec.rest or credential
// resolution) is returned plain. Callers pass an *ExitError through unchanged
// and wrap any other error as ExitError{Code: 2}.
func buildRESTClient(plan *pipeline.Plan, clusterConfigFiles []string) (kafkarest.Client, error) {
	if plan.SelectedCluster == "" {
		return nil, &ExitError{Code: 2, Msg: errNoClusterSelected}
	}
	cl := plan.Clusters[plan.SelectedCluster]

	base := baseDir(clusterConfigFiles)

	if cl != nil {
		if rf := cl.Annotations[mockRESTAnnotation]; rf != "" {
			c, err := restmock.FromFile(filepath.Join(base, rf))
			if err != nil {
				return nil, err // no typed-nil *mock.Client in the interface
			}
			return c, nil
		}
	}
	return cluster.BuildKafkaRESTClient(cl, secrets.FileEnvResolver{BaseDir: base})
}

// fromMDSRoleBindings converts mds.RoleBinding (wire type) to rbac.RoleBinding
// (engine type) for feeding diff.Live.RoleBindings. Attribution fields
// (Mode, Source*) are left zero — live bindings carry no owner attribution.
func fromMDSRoleBindings(in []mds.RoleBinding) []rbac.RoleBinding {
	out := make([]rbac.RoleBinding, 0, len(in))
	for _, rb := range in {
		b := rbac.RoleBinding{
			Principal: rb.Principal,
			Role:      rb.Role,
			Scope: rbac.Scope{
				Type:         rb.Scope.Type,
				KafkaCluster: rb.Scope.KafkaCluster,
				SubCluster:   rb.Scope.SubCluster,
			},
		}
		if rb.Resource != nil {
			b.Resource = &rbac.ResourcePattern{
				Type:        rb.Resource.Type,
				Name:        rb.Resource.Name,
				PatternType: rb.Resource.PatternType,
			}
		}
		out = append(out, b)
	}
	return out
}

// liveACLs converts the kafka.ACLState slice from an AdminClient into
// access.ACL for feeding diff.Live.ACLs (identical field shape).
func liveACLs(states []kafka.ACLState) []access.ACL {
	out := make([]access.ACL, 0, len(states))
	for _, s := range states {
		out = append(out, access.ACL{
			Principal:    s.Principal,
			Host:         s.Host,
			ResourceType: s.ResourceType,
			ResourceName: s.ResourceName,
			PatternType:  s.PatternType,
			Operation:    s.Operation,
			Permission:   s.Permission,
		})
	}
	return out
}
