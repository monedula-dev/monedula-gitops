package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/monedula-dev/monedula-gitops/internal/kafka"
	kafkamock "github.com/monedula-dev/monedula-gitops/internal/kafka/mock"
)

// writeDoctorMDSCluster writes a KafkaCluster manifest (plus its mock kafka
// state file) into a temp dir, pointing authorization.mds.endpoint at an MDS
// test server so the real confluent MDS client is exercised (no mock-mds-file
// annotation). Reuses testdata/clusters/dev.yaml's kafka mock-state shape so
// the earlier checks (kafka-connect/kafka-admin/acl-read) pass identically.
func writeDoctorMDSCluster(t *testing.T, mdsEndpoint string) string {
	t.Helper()
	dir := t.TempDir()
	stateYAML := `topics:
  - name: payments.orders
    partitions: 12
    config:
      retention.ms: "86400000"
acls: []
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "state.yaml"), []byte(stateYAML), 0o644))

	clusterYAML := fmt.Sprintf(`apiVersion: gitops.monedula.dev/v1alpha1
kind: KafkaCluster
metadata:
  name: mds-doctor
  annotations:
    gitops.monedula.dev/mock-state-file: state.yaml
spec:
  bootstrapServers: localhost:9092
  authorization:
    mds:
      endpoint: %s
      clusters:
        kafkaCluster: lkc-doctor01
`, mdsEndpoint)
	path := filepath.Join(dir, "cluster.yaml")
	require.NoError(t, os.WriteFile(path, []byte(clusterYAML), 0o644))
	return path
}

// TestDoctorMDSPass: an MDS server that answers GET /security/1.0/roles with
// an empty role list makes ListRoleBindings succeed with zero bindings — a
// legitimate PASS (authenticate + cheap read both worked; nobody holding a
// role in scope is not an error).
func TestDoctorMDSPass(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/security/1.0/roles" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[]`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	clusterPath := writeDoctorMDSCluster(t, srv.URL)
	out, err := run(t, "doctor", "--cluster-config-file", clusterPath)
	require.NoError(t, err)
	require.Contains(t, out, "PASS mds: 0 role binding(s)")
	require.Contains(t, out, "healthy")
}

// TestDoctorMDSFail: a 401 from the roles endpoint (bad credentials) must
// surface as a FAIL, not be swallowed as "no role bindings".
func TestDoctorMDSFail(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error_code":401,"message":"Unauthorized"}`))
	}))
	defer srv.Close()

	clusterPath := writeDoctorMDSCluster(t, srv.URL)
	out, err := run(t, "doctor", "--cluster-config-file", clusterPath)
	requireExitCode(t, err, 2)
	require.Contains(t, out, "FAIL mds:")
	require.Contains(t, out, "401")
}

// TestDoctorMDSNotConfigured: a cluster with no authorization.mds gets no
// live probe; the mds check line is shown as SKIP, mirroring how
// schema-registry behaves when unconfigured (see TestDoctorHealthyNoSchemaRegistry).
func TestDoctorMDSNotConfigured(t *testing.T) {
	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/dev.yaml")
	require.NoError(t, err)
	require.Contains(t, out, "SKIP mds: not configured")
}

func TestDoctorHealthyNoSchemaRegistry(t *testing.T) {
	// dev.yaml: mock-state seam, 1 topic, 1 ACL, no Schema Registry.
	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/dev.yaml")
	require.NoError(t, err)
	require.Contains(t, out, "PASS config:")
	require.Contains(t, out, "PASS kafka-connect:")
	require.Contains(t, out, "PASS kafka-admin: 1 topic(s)")
	require.Contains(t, out, "PASS acl-read: 1 ACL(s)")
	require.Contains(t, out, "SKIP schema-registry: not configured")
	require.Contains(t, out, "healthy")
	// Read-only contract: no secrets in the config summary.
	require.NotContains(t, out, "password")
}

func TestDoctorHealthyWithSchemaRegistry(t *testing.T) {
	// schema-cluster.yaml: mock-state + mock-schema seams, SR configured with
	// zero subjects.
	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/schema-cluster.yaml")
	require.NoError(t, err)
	require.Contains(t, out, "PASS kafka-admin: 1 topic(s)")
	require.Contains(t, out, "PASS schema-registry: 0 subject(s)")
}

func TestDoctorMultipleClustersWithoutSelectorFails(t *testing.T) {
	_, err := run(t, "doctor",
		"--cluster-config-file", "testdata/clusters/dev.yaml",
		"--cluster-config-file", "testdata/clusters/schema-cluster.yaml")
	requireExitCode(t, err, 2)
}

func TestDoctorClusterSelector(t *testing.T) {
	out, err := run(t, "doctor",
		"--cluster-config-file", "testdata/clusters/dev.yaml",
		"--cluster-config-file", "testdata/clusters/schema-cluster.yaml",
		"--cluster", "dev")
	require.NoError(t, err)
	require.Contains(t, out, "SKIP schema-registry: not configured")
}

func TestDoctorUnknownClusterSelectorFails(t *testing.T) {
	_, err := run(t, "doctor",
		"--cluster-config-file", "testdata/clusters/dev.yaml",
		"--cluster", "nope")
	requireExitCode(t, err, 2)
}

func TestDoctorConnectFailureReportsAndExits2(t *testing.T) {
	// The fixture's mock-state annotation points at a missing file, so the
	// client cannot be built: that is the simulated connect failure. Later
	// checks still appear (continue-on-failure) but cannot run.
	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/doctor-broken-cluster.yaml")
	requireExitCode(t, err, 2)
	require.Contains(t, out, "FAIL kafka-connect:")
	require.Contains(t, out, "FAIL kafka-admin:")
	require.Contains(t, out, "FAIL acl-read:")
}

func TestDoctorJSONOutput(t *testing.T) {
	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/dev.yaml", "-o", "json")
	require.NoError(t, err)
	var doc struct {
		Kind    string `json:"kind"`
		Cluster string `json:"cluster"`
		Checks  []struct {
			Name    string `json:"name"`
			Status  string `json:"status"`
			Message string `json:"message"`
		} `json:"checks"`
		Healthy bool `json:"healthy"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &doc))
	require.Equal(t, "DoctorOutput", doc.Kind)
	require.Equal(t, "dev", doc.Cluster)
	require.True(t, doc.Healthy)
	// Deterministic check ordering.
	names := make([]string, 0, len(doc.Checks))
	for _, c := range doc.Checks {
		names = append(names, c.Name)
	}
	require.Equal(t, []string{"config", "kafka-connect", "kafka-admin", "acl-read", "leader-distribution", "replica-placement", "mds", "schema-registry", "rest"}, names)
}

func TestDoctorJSONOutputUnhealthy(t *testing.T) {
	out, err := run(t, "doctor",
		"--cluster-config-file", "testdata/clusters/doctor-broken-cluster.yaml", "-o", "json")
	requireExitCode(t, err, 2)
	var doc struct {
		Kind    string `json:"kind"`
		Healthy bool   `json:"healthy"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &doc))
	require.Equal(t, "DoctorOutput", doc.Kind)
	require.False(t, doc.Healthy)
}

func TestDoctorMissingClusterConfigFails(t *testing.T) {
	_, err := run(t, "doctor")
	requireExitCode(t, err, 2)
}

// TestDoctorOAuthBearerConfigPasses asserts that a cluster configured with
// mechanism: OAUTHBEARER passes the doctor config check and is no longer
// rejected as unsupported. The mock-state seam bypasses the live-broker path so
// no real token fetch or broker connection is needed.
func TestDoctorOAuthBearerConfigPasses(t *testing.T) {
	// Provide stub env vars that the oauth block references; even though the mock
	// seam bypasses buildSASL, having them set avoids any future resolver call.
	t.Setenv("OAUTH_TEST_CLIENT_ID", "test-client-id")
	t.Setenv("OAUTH_TEST_CLIENT_SECRET", "test-client-secret")

	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/oauth-cluster.yaml")
	require.NoError(t, err, "OAUTHBEARER cluster must no longer be rejected: %s", out)
	require.Contains(t, out, "PASS config:")
	require.Contains(t, out, "OAUTHBEARER")
	require.Contains(t, out, "PASS kafka-connect:")
	require.Contains(t, out, "healthy")
	// Security invariant: no secrets in output.
	require.NotContains(t, out, "test-client-secret")
	require.NotContains(t, out, "test-client-id")
}

func TestDoctorRESTSkippedWithoutRest(t *testing.T) {
	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/dev.yaml")
	require.NoError(t, err)
	require.Contains(t, out, "SKIP rest: Kafka REST not configured; mirror topics unavailable and KafkaTopic cannot detect out-of-band mirrors")
	require.NotContains(t, out, "rest-cluster-binding")
}

func TestDoctorRESTHealthy(t *testing.T) {
	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/mirror-cluster.yaml")
	require.NoError(t, err)
	require.Contains(t, out, "PASS rest: dr-cluster-id")
	require.Contains(t, out, "PASS rest-cluster-binding: kafka=dr-cluster-id rest=dr-cluster-id")
	require.Contains(t, out, "PASS rest-mirrors: 0 mirror topics (read-only checks; create/alter permissions not tested)")
	require.Contains(t, out, "PASS link:prod-to-dr: state=ACTIVE prefix=none")
}

func TestDoctorRESTClusterMismatchFails(t *testing.T) {
	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/mirror-idmismatch-cluster.yaml")
	requireExitCode(t, err, 2)
	require.Contains(t, out, "FAIL rest-cluster-binding: ClusterIdentityMismatch: kafka=some-other-cluster-id rest=dr-cluster-id")
}

func TestDoctorRESTDownReportsAllChecks(t *testing.T) {
	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/doctor-rest-allfail-cluster.yaml")
	requireExitCode(t, err, 2)
	require.Contains(t, out, "FAIL rest: ")
	require.Contains(t, out, "FAIL rest-cluster-binding: ")
	require.Contains(t, out, "FAIL rest-mirrors: ")
	require.Contains(t, out, "FAIL links: ")
}

func TestDoctorRESTMirrorsFailure(t *testing.T) {
	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/mirror-rest-down-cluster.yaml")
	requireExitCode(t, err, 2)
	require.Contains(t, out, "PASS rest:")
	require.Contains(t, out, "FAIL rest-mirrors:")
	require.Contains(t, out, "503")
	require.Contains(t, out, "PASS link:prod-to-dr")
}

func TestDoctorLinkAutoCreateWarns(t *testing.T) {
	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/doctor-link-autocreate-cluster.yaml")
	require.NoError(t, err)
	require.Contains(t, out, "WARN link:prod-to-dr: state=ACTIVE prefix=dr. (auto.create.mirror.topics.enable=true; mirrors may be created outside Git)")
	require.Contains(t, out, "healthy")

	js, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/doctor-link-autocreate-cluster.yaml", "-o", "json")
	require.NoError(t, err)
	var doc struct {
		Checks  []struct{ Name, Status string } `json:"checks"`
		Healthy bool                            `json:"healthy"`
	}
	require.NoError(t, json.Unmarshal([]byte(js), &doc))
	require.True(t, doc.Healthy)
	found := false
	for _, c := range doc.Checks {
		if c.Name == "link:prod-to-dr" {
			found = true
			require.Equal(t, "warn", c.Status)
		}
	}
	require.True(t, found)
}

func TestDoctorLinkPausedWarns(t *testing.T) {
	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/doctor-link-paused-cluster.yaml")
	require.NoError(t, err)
	require.Contains(t, out, "WARN link:prod-to-dr: state=PAUSED prefix=none (link is paused)")
}

func TestDoctorLinkNotActiveFailsWithLinkError(t *testing.T) {
	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/doctor-link-failed-cluster.yaml")
	requireExitCode(t, err, 2)
	require.Contains(t, out, "WARN link:legacy-link: state=LINK_PAUSED prefix=none (link is paused)\n")
	require.Contains(t, out, "FAIL link:prod-to-dr: state=FAILED prefix=none: AUTHENTICATION_ERROR\n")
}

func TestDoctorRESTConfiguredClusterIDNotContacted(t *testing.T) {
	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/doctor-rest-clusterid-cluster.yaml")
	require.NoError(t, err)
	require.Contains(t, out, "PASS rest: clusterId dr-cluster-id (configured; reachability checked by rest-mirrors)")
}

// writeDoctorRacksCluster writes a mock-state cluster that declares the given
// leaderDistribution racks (none when racks is empty) and returns its path.
func writeDoctorRacksCluster(t *testing.T, racksYAML string) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "state.yaml"), []byte("topics: []\nacls: []\n"), 0o644))
	clusterYAML := `apiVersion: gitops.monedula.dev/v1alpha1
kind: KafkaCluster
metadata:
  name: racked
  annotations:
    gitops.monedula.dev/mock-state-file: state.yaml
spec:
  bootstrapServers: localhost:9092
` + racksYAML
	path := filepath.Join(dir, "cluster.yaml")
	require.NoError(t, os.WriteFile(path, []byte(clusterYAML), 0o644))
	return path
}

func TestDoctorLeaderDistributionSkippedWhenNotDeclared(t *testing.T) {
	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/dev.yaml")
	require.NoError(t, err)
	require.Contains(t, out, "SKIP leader-distribution: not declared")
}

func TestDoctorLeaderDistributionFailsOnAnUnknownRack(t *testing.T) {
	path := writeDoctorRacksCluster(t, `  defaults:
    replicaPlacement:
      constraints: BrokerDefault
      leaderDistribution:
        racks: [dc1, dc2]
`)
	out, err := run(t, "doctor", "--cluster-config-file", path)
	requireExitCode(t, err, 2)
	require.Contains(t, out, "FAIL leader-distribution:")
	require.Contains(t, out, `rack "dc1"`)
}

func TestDoctorLeaderCheck(t *testing.T) {
	racks := []string{"dc1", "dc2"}
	ctx := context.Background()
	withRacks := func(m map[int32]string) *kafkamock.Client {
		k := kafkamock.New(nil, nil)
		k.SetBrokerRacks(m)
		return k
	}
	both := map[int32]string{1: "dc1", 2: "dc2"}

	t.Run("authorized passes", func(t *testing.T) {
		status, msg := doctorLeaderDistribution(ctx, racks, withRacks(both))
		require.Equal(t, doctorPass, status)
		require.Contains(t, msg, "2 rack(s)")
	})
	t.Run("denied fails and names what to grant", func(t *testing.T) {
		k := withRacks(both)
		k.SetClusterAlterAllowed(false)
		status, msg := doctorLeaderDistribution(ctx, racks, k)
		require.Equal(t, doctorFail, status)
		require.Contains(t, msg, "Alter on the cluster")
		require.Contains(t, msg, "will be rejected")
		require.Contains(t, msg, "kafka-cluster")
		require.Contains(t, msg, "RBAC")
	})
	t.Run("unknown warns", func(t *testing.T) {
		k := withRacks(both)
		k.SetClusterAlterKnown(false)
		status, msg := doctorLeaderDistribution(ctx, racks, k)
		require.Equal(t, doctorWarn, status)
		require.Contains(t, msg, "not verified")
	})
	t.Run("a failed probe warns and says why", func(t *testing.T) {
		k := withRacks(both)
		k.FailOn("CanAlterCluster", "", errors.New("UNSUPPORTED_VERSION"))
		status, msg := doctorLeaderDistribution(ctx, racks, k)
		require.Equal(t, doctorWarn, status)
		require.Contains(t, msg, "could not be verified")
		require.Contains(t, msg, "UNSUPPORTED_VERSION")
	})
	t.Run("a missing rack fails and names every missing rack", func(t *testing.T) {
		status, msg := doctorLeaderDistribution(ctx, []string{"dc1", "dc2", "dc3"}, withRacks(map[int32]string{1: "dc1"}))
		require.Equal(t, doctorFail, status)
		require.Contains(t, msg, `"dc2"`)
		require.Contains(t, msg, `"dc3"`)
		require.NotContains(t, msg, `"dc1"`)
	})
	t.Run("a missing rack fails even when the probe would fail", func(t *testing.T) {
		k := withRacks(map[int32]string{1: "dc1"})
		k.FailOn("CanAlterCluster", "", errors.New("boom"))
		status, _ := doctorLeaderDistribution(ctx, racks, k)
		require.Equal(t, doctorFail, status)
	})
	t.Run("a racks read error fails", func(t *testing.T) {
		k := withRacks(both)
		k.FailOn("BrokerRacks", "", errors.New("REQUEST_TIMED_OUT"))
		status, msg := doctorLeaderDistribution(ctx, racks, k)
		require.Equal(t, doctorFail, status)
		require.Contains(t, msg, "REQUEST_TIMED_OUT")
	})
	t.Run("not declared and no client", func(t *testing.T) {
		status, _ := doctorLeaderDistribution(ctx, nil, withRacks(both))
		require.Equal(t, doctorSkip, status)
		status, _ = doctorLeaderDistribution(ctx, racks, nil)
		require.Equal(t, doctorFail, status)
	})
}

func TestDoctorReplicaPlacementCheck(t *testing.T) {
	ctx := context.Background()
	withRacks := func(m map[int32]string) *kafkamock.Client {
		k := kafkamock.New(nil, nil)
		k.SetBrokerRacks(m)
		return k
	}
	twoAndTwo := `{"version":1,"replicas":[{"count":2,"constraints":{"rack":"dc1"}},{"count":2,"constraints":{"rack":"dc2"}}]}`

	t.Run("not declared is skipped", func(t *testing.T) {
		status, msg := doctorReplicaPlacement(ctx, "", withRacks(nil))
		require.Equal(t, doctorSkip, status)
		require.Equal(t, "not declared", msg)
	})
	t.Run("enough brokers in every rack passes", func(t *testing.T) {
		status, msg := doctorReplicaPlacement(ctx, twoAndTwo, withRacks(map[int32]string{1: "dc1", 2: "dc1", 4: "dc2", 5: "dc2"}))
		require.Equal(t, doctorPass, status)
		require.Equal(t, "dc1: 2 broker(s), 2 needed; dc2: 2 broker(s), 2 needed", msg)
	})
	t.Run("a rack with too few brokers fails and names it", func(t *testing.T) {
		status, msg := doctorReplicaPlacement(ctx, twoAndTwo, withRacks(map[int32]string{1: "dc1", 4: "dc2", 5: "dc2"}))
		require.Equal(t, doctorFail, status)
		require.Contains(t, msg, `rack "dc1"`)
		require.Contains(t, msg, "1 registered broker(s)")
		require.Contains(t, msg, "2 needed")
		require.NotContains(t, msg, `"dc2"`)
	})
	t.Run("a rack without brokers fails", func(t *testing.T) {
		c := `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"dc9"}}]}`
		status, msg := doctorReplicaPlacement(ctx, c, withRacks(map[int32]string{1: "dc1"}))
		require.Equal(t, doctorFail, status)
		require.Contains(t, msg, `rack "dc9"`)
		require.Contains(t, msg, "0 registered broker(s)")
	})
	t.Run("observers count towards the rack", func(t *testing.T) {
		c := `{"version":1,"replicas":[{"count":1,"constraints":{"rack":"dc1"}}],"observers":[{"count":2,"constraints":{"rack":"dc2"}}]}`
		status, msg := doctorReplicaPlacement(ctx, c, withRacks(map[int32]string{1: "dc1", 4: "dc2"}))
		require.Equal(t, doctorFail, status)
		require.Contains(t, msg, `rack "dc2"`)
		require.Contains(t, msg, "1 registered broker(s)")
		require.Contains(t, msg, "2 needed")
	})
	t.Run("a failed racks read warns and says why", func(t *testing.T) {
		k := withRacks(map[int32]string{1: "dc1"})
		k.FailOn("BrokerRacks", "", errors.New("REQUEST_TIMED_OUT"))
		status, msg := doctorReplicaPlacement(ctx, twoAndTwo, k)
		require.Equal(t, doctorWarn, status)
		require.Contains(t, msg, "REQUEST_TIMED_OUT")
	})
	t.Run("a client without partition admin warns", func(t *testing.T) {
		status, _ := doctorReplicaPlacement(ctx, twoAndTwo, struct{ kafka.AdminClient }{})
		require.Equal(t, doctorWarn, status)
	})
	t.Run("an unparsable constraint fails", func(t *testing.T) {
		status, msg := doctorReplicaPlacement(ctx, `{"version":1}`, withRacks(map[int32]string{1: "dc1"}))
		require.Equal(t, doctorFail, status)
		require.Contains(t, msg, "replica")
	})
	t.Run("no client fails", func(t *testing.T) {
		status, _ := doctorReplicaPlacement(ctx, twoAndTwo, nil)
		require.Equal(t, doctorFail, status)
	})
	t.Run("a rack-less group of 3 on 2 brokers fails on the total", func(t *testing.T) {
		c := `{"version":1,"replicas":[{"count":3}]}`
		status, msg := doctorReplicaPlacement(ctx, c, withRacks(map[int32]string{1: "dc1", 2: "dc2"}))
		require.Equal(t, doctorFail, status)
		require.Contains(t, msg, "2 registered broker(s) in all")
		require.Contains(t, msg, "3 needed")
	})
	t.Run("a rack-less group of 3 on 4 brokers passes", func(t *testing.T) {
		c := `{"version":1,"replicas":[{"count":3}]}`
		status, msg := doctorReplicaPlacement(ctx, c, withRacks(map[int32]string{1: "dc1", 2: "dc1", 3: "dc2", 4: "dc2"}))
		require.Equal(t, doctorPass, status)
		require.Contains(t, msg, "4 broker(s), 3 needed")
	})
	t.Run("a rack and a total shortfall are both reported", func(t *testing.T) {
		status, msg := doctorReplicaPlacement(ctx, twoAndTwo, withRacks(map[int32]string{1: "dc1"}))
		require.Equal(t, doctorFail, status)
		require.Contains(t, msg, `rack "dc1"`)
		require.Contains(t, msg, `rack "dc2"`)
		require.Contains(t, msg, "1 registered broker(s) in all")
	})
}

func TestDoctorReplicaPlacementSkippedWhenNotDeclared(t *testing.T) {
	out, err := run(t, "doctor", "--cluster-config-file", "testdata/clusters/dev.yaml")
	require.NoError(t, err)
	require.Contains(t, out, "SKIP replica-placement: not declared")
}

func TestDoctorChecksADeclaredPlacementConstraintEndToEnd(t *testing.T) {
	path := writeDoctorRacksCluster(t, `  defaults:
    replicaPlacement:
      constraints: '{"version":1,"replicas":[{"count":1,"constraints":{"rack":"dc1"}}]}'
`)
	out, _ := run(t, "doctor", "--cluster-config-file", path)
	require.NotContains(t, out, "SKIP replica-placement")
	require.Regexp(t, `(PASS|FAIL) replica-placement:`, out)
}
