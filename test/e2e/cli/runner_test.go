//go:build e2e

// Package clie2e is the CLI scenario orchestrator for the Monedula GitOps
// scenarios/ suite. It brings up Docker Compose cluster-profile stacks,
// runs each cli-mode seed scenario's documented command against the real
// broker, asserts exit code and output (via internal/e2e), checks live state
// (via `monedula-gitops e2e check`), and tears down the stack afterwards.
//
// The suite FAILS when Docker is absent (TestMain exits non-zero), so an
// explicit `-tags e2e` run can't silently do nothing and still report `ok`;
// set MONEDULA_E2E_SKIP_WITHOUT_DOCKER=1 to skip cleanly instead.
// The seven top-level tests run sequentially, gated on the matrix cell — the
// profiles they exercise bind fixed host ports (:9092 among them) so the
// tests must not overlap.
package clie2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/monedula-dev/monedula-gitops/internal/api/v1alpha1"
	"github.com/monedula-dev/monedula-gitops/internal/e2e"
	"github.com/monedula-dev/monedula-gitops/internal/kafka/franz"
	"github.com/monedula-dev/monedula-gitops/internal/leaderdist"
	"github.com/monedula-dev/monedula-gitops/internal/loader"
	"github.com/monedula-dev/monedula-gitops/internal/matrix"
	"github.com/monedula-dev/monedula-gitops/internal/operator/reconcile"
	"github.com/monedula-dev/monedula-gitops/internal/secrets"
)

// binPath holds the compiled monedula-gitops binary path. It is set by
// TestMain before any test runs.
var binPath string

// repoRoot is the absolute path to the repository root, resolved from this
// file's location.
var repoRoot string

// cell is the matrix cell this run exercises, resolved once in TestMain.
var cell matrix.Cell

// credEnv is the set of environment variable KEY=VALUE pairs required by both
// profiles (SCRAM + SR credentials exported from compose.yaml). It is global
// (not per-scenario) since runCLIBinary appends it to every invocation;
// ORDERS_APP_PASSWORD is scenario 25's KafkaUser password source
// (manifests-cli/user.yaml: password.valueFrom.env), harmless to export for
// every other scenario since nothing else reads that variable.
var credEnv = []string{
	"KAFKA_USERNAME=admin",
	"KAFKA_PASSWORD=admin-secret",
	"SR_USERNAME=sr",
	"SR_PASSWORD=sr-secret",
	"ORDERS_APP_PASSWORD=orders-app-secret",
}

// dockerUnavailableReason returns a non-empty human-readable reason when Docker
// cannot be used to run the e2e suite, or "" when Docker is ready.
func dockerUnavailableReason() string {
	if _, err := exec.LookPath("docker"); err != nil {
		return "docker not found in PATH"
	}
	if out, err := exec.Command("docker", "info").CombinedOutput(); err != nil {
		return fmt.Sprintf("docker info failed (%v): %s", err, strings.TrimSpace(string(out)))
	}
	return ""
}

// truthyEnv reports whether an environment-variable value should be treated as
// "on" (anything other than empty/0/false/no/off).
func truthyEnv(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "0", "false", "no", "off":
		return false
	default:
		return true
	}
}

func TestMain(m *testing.M) {
	// This suite stands up real Kafka (and Schema Registry / cp-server / OIDC /
	// LDAP) via Docker Compose, so Docker must be running. When it is not, the
	// suite FAILS by default: an explicit `go test -tags e2e ./test/e2e/cli/`
	// asks to run the scenarios, so reporting a silent `ok` (which `go test`
	// prints for any exit-0 package, hiding a skip) would be misleading. Set
	// MONEDULA_E2E_SKIP_WITHOUT_DOCKER=1 to skip cleanly instead, for environments
	// that intentionally run without Docker. Note: plain `go test ./...` never
	// reaches this code — the suite is behind the `e2e` build tag.
	if reason := dockerUnavailableReason(); reason != "" {
		if truthyEnv(os.Getenv("MONEDULA_E2E_SKIP_WITHOUT_DOCKER")) {
			fmt.Fprintf(os.Stderr,
				"\nSKIPPED: monedula-gitops CLI e2e suite did NOT run: %s.\n"+
					"(MONEDULA_E2E_SKIP_WITHOUT_DOCKER is set; the `ok` below is a skip, not a pass.)\n\n",
				reason)
			os.Exit(0)
		}
		fmt.Fprintf(os.Stderr,
			"\nFAIL: the monedula-gitops CLI e2e suite requires a running Docker daemon.\n"+
				"Reason: %s.\n"+
				"Start Docker and re-run, or set MONEDULA_E2E_SKIP_WITHOUT_DOCKER=1 to skip when Docker is unavailable.\n\n",
			reason)
		os.Exit(1)
	}

	// Resolve the repository root: this file lives at test/e2e/cli/runner_test.go,
	// so the repo root is three directories up from this file's directory.
	_, thisFile, _, _ := runtime.Caller(0)
	repoRoot = filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", "..", ".."))

	var err error
	cell, err = matrix.FromEnv()
	if err != nil {
		fmt.Fprintf(os.Stderr, "resolving matrix cell: %v\n", err)
		os.Exit(1)
	}
	fmt.Fprintf(os.Stderr, "\nmonedula-gitops e2e: cell %s (%s)\n\n", cell.ID, cell.Image)

	// Build the binary once into a temp dir.
	tmpDir, err := os.MkdirTemp("", "monedula-e2e-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to create temp dir: %v\n", err)
		os.Exit(1)
	}
	defer os.RemoveAll(tmpDir)

	// The .exe suffix is required on Windows, not cosmetic: os/exec resolves
	// executables through PATHEXT, so exec.Command on an extensionless PE file
	// fails to start the process. runCLIBinary reports that as exit 127, which
	// made every scenario fail with an empty output and no other clue.
	binPath = filepath.Join(tmpDir, "monedula-gitops")
	if runtime.GOOS == "windows" {
		binPath += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", binPath, "./cmd/monedula-gitops")
	cmd.Dir = repoRoot
	if out, err := cmd.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "build failed: %v\n%s\n", err, out)
		os.Exit(1)
	}

	os.Exit(m.Run())
}

// composeFiles returns the -f arguments for a profile under the active cell:
// the base file, plus the apache overlay when the cell's broker is an Apache
// image. See scenarios/clusters/*/compose.apache.yaml for what the overlay
// changes and why the delta is as narrow as it is.
func composeFiles(profileDir string) []string {
	files := []string{"-f", filepath.Join(profileDir, "compose.yaml")}
	if cell.Family == matrix.FamilyApache {
		overlay := filepath.Join(profileDir, "compose.apache.yaml")
		if _, err := os.Stat(overlay); err == nil {
			files = append(files, "-f", overlay)
		}
	}
	// Declared overlays (internal/matrix Cell.Overlays), applied in
	// declaration order after the family-based apache overlay. Same
	// existence guard: a profile that doesn't need the overlay (e.g. one
	// with no schema-registry service) simply has no compose.<name>.yaml,
	// and the overlay is silently skipped for it.
	for _, name := range cell.Overlays {
		overlay := filepath.Join(profileDir, "compose."+name+".yaml")
		if _, err := os.Stat(overlay); err == nil {
			files = append(files, "-f", overlay)
		}
	}
	return files
}

// composeEnv returns the environment compose needs to resolve the image
// placeholders in the profile files.
func composeEnv() []string {
	env := append(os.Environ(), "MONEDULA_KAFKA_IMAGE="+cell.Image)
	if cell.SchemaRegistryImage != "" {
		env = append(env, "MONEDULA_SR_IMAGE="+cell.SchemaRegistryImage)
	}
	return env
}

// composeUp starts a Docker Compose stack in detached mode, waiting for all
// services to become healthy (--wait) and for the one-shot kafka-init service
// (if the profile has one) to complete. On failure it dumps the compose logs
// and fatals the test. Teardown is registered via t.Cleanup BEFORE the stack
// starts, so a failure inside this function still tears the stack down —
// otherwise a leftover broker holds host :9092 and every later profile fails
// with "port is already allocated".
func composeUp(t *testing.T, profileDir, project string) {
	t.Helper()
	t.Cleanup(func() {
		dumpComposeLogsOnFailure(t, profileDir, project)
		composeDown(profileDir, project)
	})
	args := append([]string{"compose"}, composeFiles(profileDir)...)
	args = append(args, "-p", project, "up", "-d", "--wait")
	cmd := exec.Command("docker", args...)
	cmd.Env = composeEnv()
	out, err := cmd.CombinedOutput()
	if err != nil {
		// Dump logs to help diagnose the failure.
		logsArgs := append([]string{"compose"}, composeFiles(profileDir)...)
		logsArgs = append(logsArgs, "-p", project, "logs")
		logsCmd := exec.Command("docker", logsArgs...)
		logsCmd.Env = composeEnv()
		logsOut, _ := logsCmd.CombinedOutput()
		t.Logf("compose up output:\n%s", out)
		t.Logf("compose logs:\n%s", logsOut)
		t.Fatalf("docker compose up failed: %v", err)
	}

	// `up --wait` returns the moment the broker is healthy — which is exactly
	// when the one-shot kafka-init service (SCRAM user creation) STARTS, not
	// when it finishes. Running a scenario before kafka-init completes fails
	// with SASL_AUTHENTICATION_FAILED (the SCRAM user doesn't exist yet); the
	// race is usually won on an idle machine and reliably lost under load.
	// Poll `compose ps -a` (which, unlike `compose wait`, also reports
	// already-exited containers) until kafka-init has exited 0. Profiles
	// without a kafka-init service (e.g. auth-mtls) report "no such service".
	waitForInit(t, profileDir, project, "kafka-init")
	t.Logf("compose stack %q is up", project)
}

// waitForInit blocks until the named one-shot compose service has exited 0,
// the profile turns out not to define it, or a 90s deadline passes. A nonzero
// exit or a timeout fatals with the service's logs.
func waitForInit(t *testing.T, profileDir, project, service string) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		psArgs := append([]string{"compose"}, composeFiles(profileDir)...)
		psArgs = append(psArgs, "-p", project, "ps", "-a", "--format", "json", service)
		psCmd := exec.Command("docker", psArgs...)
		psCmd.Env = composeEnv()
		psOut, psErr := psCmd.CombinedOutput()
		if psErr != nil && strings.Contains(string(psOut), "no such service") {
			return // profile has no such one-shot — nothing to wait for
		}
		if psErr == nil {
			// NDJSON: one object per container of the service (scale is 1).
			var st struct {
				State    string `json:"State"`
				ExitCode int    `json:"ExitCode"`
			}
			line := strings.TrimSpace(string(psOut))
			if line != "" && json.Unmarshal([]byte(strings.SplitN(line, "\n", 2)[0]), &st) == nil {
				if st.State == "exited" {
					if st.ExitCode != 0 {
						logsArgs := append([]string{"compose"}, composeFiles(profileDir)...)
						logsArgs = append(logsArgs, "-p", project, "logs", service)
						logsCmd := exec.Command("docker", logsArgs...)
						logsCmd.Env = composeEnv()
						logsOut, _ := logsCmd.CombinedOutput()
						t.Fatalf("%s exited with code %d\nlogs:\n%s", service, st.ExitCode, logsOut)
					}
					return
				}
			}
		}
		if time.Now().After(deadline) {
			logsArgs := append([]string{"compose"}, composeFiles(profileDir)...)
			logsArgs = append(logsArgs, "-p", project, "logs", service)
			logsCmd := exec.Command("docker", logsArgs...)
			logsCmd.Env = composeEnv()
			logsOut, _ := logsCmd.CombinedOutput()
			t.Fatalf("timed out waiting for %s to complete\nlast ps output: %s\nlogs:\n%s",
				service, psOut, logsOut)
		}
		time.Sleep(time.Second)
	}
}

// composeDown tears down a Docker Compose stack, removing volumes.
// It is called with best-effort semantics (logged but not fatal on error).
// dumpComposeLogsOnFailure writes the stack's container logs to
// <repoRoot>/compose-logs/<project>.log when the test has failed, before the
// stack is torn down.
//
// This has to happen here, not in CI: the e2e workflow had a "collect compose
// logs" step that shelled out to `docker ps`/`docker logs` after the test
// binary exited, by which time t.Cleanup had already run `compose down -v` and
// removed every container. The step therefore succeeded with zero files on
// every failure, and (with if-no-files-found: ignore) uploaded nothing — so a
// red nightly cell carried no container diagnostics at all.
func dumpComposeLogsOnFailure(t *testing.T, profileDir, project string) {
	t.Helper()
	if !t.Failed() {
		return
	}
	dir := filepath.Join(repoRoot, "compose-logs")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Logf("compose log capture: mkdir: %v", err)
		return
	}
	args := append([]string{"compose"}, composeFiles(profileDir)...)
	args = append(args, "-p", project, "logs", "--no-color")
	cmd := exec.Command("docker", args...)
	cmd.Env = composeEnv()
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Logf("compose log capture: %v", err)
	}
	path := filepath.Join(dir, project+".log")
	if err := os.WriteFile(path, out, 0o644); err != nil {
		t.Logf("compose log capture: write %s: %v", path, err)
		return
	}
	t.Logf("compose logs for %q written to %s (%d bytes)", project, path, len(out))
}

func composeDown(profileDir, project string) {
	args := append([]string{"compose"}, composeFiles(profileDir)...)
	args = append(args, "-p", project, "down", "-v")
	cmd := exec.Command("docker", args...)
	cmd.Env = composeEnv()
	if out, err := cmd.CombinedOutput(); err != nil {
		// Best-effort: log but don't fatal — the test already ran.
		fmt.Fprintf(os.Stderr, "compose down %q warning: %v\n%s\n", project, err, out)
	}
}

// composeUpMDS starts the auth-mds stack in detached mode without --wait
// (which would exit 1 because rbac-bootstrap is a one-shot that exits 0).
// After starting, it polls the MDS /authenticate endpoint until it responds,
// confirming kafka + MDS + rbac-bootstrap all completed successfully.
func composeUpMDS(t *testing.T, profileDir, project string) {
	t.Helper()
	// Teardown registered before start — see composeUp for why.
	t.Cleanup(func() {
		dumpComposeLogsOnFailure(t, profileDir, project)
		composeDown(profileDir, project)
	})

	// Start the stack detached; don't use --wait because compose v2 exits 1
	// whenever any service container exits, even restart:"no" one-shots that
	// completed successfully (like rbac-bootstrap).
	upArgs := append([]string{"compose"}, composeFiles(profileDir)...)
	upArgs = append(upArgs, "-p", project, "up", "-d")
	cmd := exec.Command("docker", upArgs...)
	cmd.Env = composeEnv()
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Logf("compose up output:\n%s", out)
		t.Fatalf("docker compose up (auth-mds) failed: %v", err)
	}
	t.Logf("compose stack %q started (detached)", project)

	// Poll MDS /authenticate (basic-auth with mds/mds-secret) until it returns
	// HTTP 200, signalling that kafka, MDS, and rbac-bootstrap are all ready.
	// MDS is the last component to become healthy (cp-server has a 90s start_period).
	const (
		pollInterval = 5 * time.Second
		deadline     = 600 * time.Second
	)
	client := &http.Client{Timeout: 5 * time.Second}
	req, _ := http.NewRequest(http.MethodGet, "http://localhost:8090/security/1.0/authenticate", nil)
	req.SetBasicAuth("mds", "mds-secret")

	start := time.Now()
	for {
		resp, err := client.Do(req)
		if err == nil && resp.StatusCode == http.StatusOK {
			resp.Body.Close()
			t.Logf("MDS /authenticate healthy after %s", time.Since(start).Round(time.Second))
			return
		}
		if resp != nil {
			resp.Body.Close()
		}
		if time.Since(start) > deadline {
			// Dump logs to help diagnose.
			logsArgs := append([]string{"compose"}, composeFiles(profileDir)...)
			logsArgs = append(logsArgs, "-p", project, "logs")
			logsCmd := exec.Command("docker", logsArgs...)
			logsCmd.Env = composeEnv()
			logsOut, _ := logsCmd.CombinedOutput()
			t.Logf("compose logs:\n%s", logsOut)
			t.Fatalf("auth-mds MDS not healthy after %s", deadline)
		}
		time.Sleep(pollInterval)
	}
}

// composeLogs returns the compose logs of a stack (all services, or only the
// named ones), for failure diagnostics.
func composeLogs(stack composeStack, services ...string) string {
	args := append([]string{"compose"}, composeFiles(stack.profileDir)...)
	args = append(args, "-p", stack.project, "logs", "--no-color")
	args = append(args, services...)
	cmd := exec.Command("docker", args...)
	cmd.Env = composeEnv()
	out, _ := cmd.CombinedOutput()
	return string(out)
}

// composeUpLink starts the cluster-link stack (two cp-server clusters and the
// one-shot link-setup service). Like composeUpMDS it does not use `up --wait`,
// which treats the one-shot's exit as a failure; instead `up -d` starts the
// stack (compose itself holds link-setup back until both brokers are healthy)
// and the runner then blocks until the one-shot has created the topics and the
// src-to-dest link, failing with the logs on a non-zero exit.
func composeUpLink(t *testing.T, stack composeStack) {
	t.Helper()
	// Teardown registered before start — see composeUp for why.
	t.Cleanup(func() {
		dumpComposeLogsOnFailure(t, stack.profileDir, stack.project)
		composeDown(stack.profileDir, stack.project)
	})

	upArgs := append([]string{"compose"}, composeFiles(stack.profileDir)...)
	upArgs = append(upArgs, "-p", stack.project, "up", "-d")
	upCmd := exec.Command("docker", upArgs...)
	upCmd.Env = composeEnv()
	if out, err := upCmd.CombinedOutput(); err != nil {
		t.Logf("compose up output:\n%s", out)
		t.Logf("compose logs:\n%s", composeLogs(stack))
		t.Fatalf("docker compose up (cluster-link) failed: %v", err)
	}

	// Not `compose wait link-setup`: it only sees containers that still exist
	// as running, so when the one-shot has already exited 0 by the time it is
	// called it fails with "no containers for project" (exit 1). waitForInit
	// polls `ps -a`, which also reports exited containers, and fatals with the
	// service's logs on a non-zero exit or after its deadline.
	waitForInit(t, stack.profileDir, stack.project, "link-setup")
	t.Logf("compose stack %q is up; link-setup output:\n%s", stack.project, composeLogs(stack, "link-setup"))
}

// composeStack identifies the running compose stack a scenario executes
// against: the profile directory (whose compose files composeFiles resolves
// for the active cell) and the compose project name. exec steps need both to
// address a service of that stack.
type composeStack struct {
	profileDir string
	project    string
}

// runCLIBinary executes binPath with the given args, injecting the cred env
// (plus the current os.Environ) into the subprocess. Returns combined output
// and the exit code.
func runCLIBinary(args ...string) (string, int) {
	cmd := exec.Command(binPath, args...)
	cmd.Env = append(os.Environ(), credEnv...)
	out, err := cmd.CombinedOutput()
	code := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else {
			// Non-exit error (e.g. process couldn't start); treat as code 127.
			code = 127
		}
	}
	return string(out), code
}

// readOnlyStepRuns are the scenario step commands that only observe the
// cluster and never change it. Their assertions may be retried; a step that
// mutates (apply, import, mutate) must run exactly once.
var readOnlyStepRuns = map[string]bool{"verify": true, "diff": true, "doctor": true}

// stepAssertionsPass reports whether a step's expectations already hold,
// without recording a test failure. It decides only whether a read-only
// command is worth re-running; the authoritative assertions run once
// afterwards, so failure output is identical to a single-shot run.
func stepAssertionsPass(out string, code int, exp *e2e.CommandExpect) bool {
	if exp == nil {
		return code == 0
	}
	if r := e2e.CheckExitCode(code, exp.ExitCode); !r.Pass {
		return false
	}
	if r := e2e.CheckOutput(out, exp.OutputContains, exp.OutputMatches); !r.Pass {
		return false
	}
	return true
}

// retryReadOnly re-runs a read-only CLI invocation until pass reports true or
// the deadline passes, returning the last output and exit code either way.
//
// Kafka answers a mutation once the KRaft controller commits the record, but
// the following read is served from the broker's metadata image, which applies
// it a few tens of milliseconds later. A scenario that mutates and then
// immediately verifies races that window: scenario 11 did exactly that and
// failed on CI with "No changes." where it expected the drift to be reported,
// while passing locally and on four consecutive nightly runs. This is the same
// race already handled in the Go integration tier; here the unit that repeats
// is a whole CLI invocation rather than a single API call.
//
// Only read-only commands reach this. Nothing that mutates is ever repeated,
// and the expectations are untouched — a genuinely wrong result still fails,
// just after the deadline instead of immediately.
func retryReadOnly(run func() (string, int), pass func(string, int) bool) (string, int) {
	const (
		deadline = 30 * time.Second
		interval = 250 * time.Millisecond
	)
	stop := time.Now().Add(deadline)
	for {
		out, code := run()
		if pass(out, code) || time.Now().After(stop) {
			return out, code
		}
		time.Sleep(interval)
	}
}

// fileExists reports whether path names an existing regular file.
func fileExists(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && fi.Mode().IsRegular()
}

// scenarioManifestsDir resolves the manifests directory a mode should apply
// for scenarioDir. Almost every scenario uses one shared manifests/ directory
// for both cli and k8s modes; scenario 25-kafka-user is the sole exception
// (its KafkaUser's password source is mode-exclusive: CLI resolves
// valueFrom.env, the operator resolves valueFrom.secretKeyRef/generate — never
// both from the same manifest, see internal/validation.ValidateUserShape and
// internal/secrets.FileEnvResolver/internal/operator.K8sResolver). When a
// manifests-<mode>/ subdirectory exists it wins; otherwise the flat
// manifests/ directory is used, preserving every other scenario's layout
// unchanged.
func scenarioManifestsDir(scenarioDir, mode string) string {
	modeDir := filepath.Join(scenarioDir, "manifests-"+mode)
	if fi, err := os.Stat(modeDir); err == nil && fi.IsDir() {
		return modeDir
	}
	return filepath.Join(scenarioDir, "manifests")
}

// runCLIScenario loads a scenario's metadata and expect contract, runs the
// appropriate CLI command against the real broker, asserts the exit code and
// output, optionally checks live state, and defers cleanup.sh.
func runCLIScenario(t *testing.T, scenarioDir string, stack composeStack) {
	t.Helper()
	profileDir := stack.profileDir

	// Load scenario metadata.
	sc, err := e2e.LoadScenario(scenarioDir)
	if err != nil {
		t.Fatalf("loading scenario.yaml: %v", err)
	}
	if !sc.HasMode("cli") {
		t.Skipf("scenario %q does not declare cli mode", sc.Title)
	}

	for _, capability := range sc.Requires {
		if !cell.Supports(capability) {
			t.Skipf("scenario %s requires %q; cell %s (%s) does not offer it",
				filepath.Base(scenarioDir), capability, cell.ID, cell.Image)
		}
	}

	// Load expect contract.
	exp, err := e2e.LoadExpect(filepath.Join(scenarioDir, "expect.yaml"))
	if err != nil {
		t.Fatalf("loading expect.yaml: %v", err)
	}

	clusterConfigFile := filepath.Join(profileDir, "cluster.yaml")
	if own := filepath.Join(scenarioDir, "cluster.yaml"); fileExists(own) {
		// A scenario that needs different cluster defaults than its profile
		// declares brings its own cluster file; the brokers are the profile's.
		clusterConfigFile = own
	}

	// Multi-step scenarios: execute the ordered steps, then the liveState check.
	if len(exp.Steps) > 0 {
		// Defer cleanup before running any step so it always runs.
		cleanupScript := filepath.Join(scenarioDir, "cleanup.sh")
		t.Cleanup(func() {
			c := exec.Command("bash", cleanupScript, "cli")
			c.Env = append(os.Environ(), "MONEDULA_BIN="+binPath, "CLUSTER_CONFIG="+clusterConfigFile)
			c.Env = append(c.Env, credEnv...)
			if out, err := c.CombinedOutput(); err != nil {
				t.Logf("cleanup.sh warning: %v\n%s", err, out)
			}
		})
		runSteps(t, scenarioDir, clusterConfigFile, stack, exp.Steps)
		checkLiveState(t, scenarioDir, clusterConfigFile, exp)
		return
	}

	// Determine which CLI command to run and the expected assertions.
	var (
		cliCmd    string
		cmdExpect *e2e.CommandExpect
	)
	if exp.CLI != nil && exp.CLI.Apply != nil {
		cliCmd = "apply"
		cmdExpect = exp.CLI.Apply
	} else if exp.CLI != nil && exp.CLI.Validate != nil {
		cliCmd = "validate"
		cmdExpect = exp.CLI.Validate
	} else {
		t.Skipf("scenario %q has no CLI apply or validate expectation", sc.Title)
	}

	// Defer cleanup.sh before running the command so cleanup always runs.
	cleanupScript := filepath.Join(scenarioDir, "cleanup.sh")
	t.Cleanup(func() {
		cmd := exec.Command("bash", cleanupScript, "cli")
		cmd.Env = append(os.Environ(),
			"MONEDULA_BIN="+binPath,
			"CLUSTER_CONFIG="+clusterConfigFile,
		)
		cmd.Env = append(cmd.Env, credEnv...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Logf("cleanup.sh warning: %v\n%s", err, out)
		}
	})

	// Run the CLI command.
	manifestsDir := scenarioManifestsDir(scenarioDir, "cli")
	args := []string{
		cliCmd,
		"-f", manifestsDir,
		"--cluster-config-file", clusterConfigFile,
	}
	out, code := runCLIBinary(args...)
	t.Logf("=== %s %s output (exit %d) ===\n%s", cliCmd, sc.Title, code, out)

	// Assert exit code.
	if r := e2e.CheckExitCode(code, cmdExpect.ExitCode); !r.Pass {
		t.Errorf("exit code check: %s\n%s", r.Name, r.Detail)
	}

	// Assert output.
	if r := e2e.CheckOutput(out, cmdExpect.OutputContains, cmdExpect.OutputMatches); !r.Pass {
		t.Errorf("output check: %s\n%s", r.Name, r.Detail)
	}

	checkLiveState(t, scenarioDir, clusterConfigFile, exp)
}

// checkLiveState runs `e2e check --mode cli` when the scenario declares any
// live state to assert.
func checkLiveState(t *testing.T, scenarioDir, clusterConfigFile string, exp *e2e.Expect) {
	t.Helper()
	hasLiveState := len(exp.LiveState.Topics) > 0 || len(exp.LiveState.ACLs) > 0 ||
		len(exp.LiveState.Quotas) > 0 || len(exp.LiveState.Subjects) > 0 || len(exp.LiveState.Users) > 0 ||
		len(exp.LiveState.Mirrors) > 0 ||
		len(exp.LiveState.LeaderDistribution) > 0 ||
		(exp.LiveState.Absent != nil && len(exp.LiveState.Absent.Mirrors) > 0)
	if !hasLiveState {
		return
	}
	// `e2e check` only reads live state, so it is retried on the same grounds
	// as the read-only scenario steps: it runs straight after an apply, which
	// is exactly the window where the broker's metadata image still lags the
	// controller commit.
	runCheck := func() (string, int) {
		return runCLIBinary("e2e", "check", "--scenario", scenarioDir, "--mode", "cli", "--cluster-config", clusterConfigFile)
	}
	checkOut, checkCode := runCheck()
	if checkCode != 0 {
		checkOut, checkCode = retryReadOnly(runCheck, func(_ string, c int) bool { return c == 0 })
	}
	t.Logf("=== e2e check output (exit %d) ===\n%s", checkCode, checkOut)
	if checkCode != 0 {
		t.Errorf("e2e check failed (exit %d):\n%s", checkCode, checkOut)
	}
}

// composeExec runs command inside service of the compose stack
// (`docker compose -p <project> -f ... exec -T <service> <command...>`) and
// returns its combined output and exit code. Like runCLIBinary, a command
// that could not be started at all reports exit 127. It is never retried:
// an exec step may change broker state.
func composeExec(stack composeStack, service string, command []string) (string, int) {
	args := []string{"compose", "-p", stack.project}
	args = append(args, composeFiles(stack.profileDir)...)
	args = append(args, "exec", "-T", service)
	args = append(args, command...)
	cmd := exec.Command("docker", args...)
	cmd.Env = composeEnv()
	out, err := cmd.CombinedOutput()
	code := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else {
			code = 127
		}
	}
	return string(out), code
}

// runSteps executes a scenario's ordered steps against the (already-up) cluster.
// stack is the compose stack that cluster runs in; exec steps run inside it.
func runSteps(t *testing.T, scenarioDir, clusterConfigFile string, stack composeStack, steps []e2e.Step) {
	t.Helper()
	var importedDir string // set by an "import" step; referenced via the "@imported" sentinel
	for i, st := range steps {
		switch st.Run {
		case "apply", "verify", "diff", "rebalance-leaders":
			manifests := filepath.Join(scenarioDir, "manifests")
			switch {
			case st.Manifests == "@imported":
				if importedDir == "" {
					t.Fatalf("step %d: manifests %q but no prior import step produced an output dir", i, st.Manifests)
				}
				manifests = importedDir
			case st.Manifests != "":
				manifests = filepath.Join(scenarioDir, st.Manifests)
			}
			args := []string{st.Run, "-f", manifests, "--cluster-config-file", clusterConfigFile}
			args = append(args, st.Flags...)
			run := func() (string, int) { return runCLIBinary(args...) }
			out, code := run()
			if readOnlyStepRuns[st.Run] && !stepAssertionsPass(out, code, st.Expect) {
				out, code = retryReadOnly(run, func(o string, c int) bool {
					return stepAssertionsPass(o, c, st.Expect)
				})
			}
			t.Logf("=== step %d: %s (exit %d) ===\n%s", i, st.Run, code, out)
			if st.Expect != nil {
				if r := e2e.CheckExitCode(code, st.Expect.ExitCode); !r.Pass {
					t.Errorf("step %d exit: %s\n%s", i, r.Name, r.Detail)
				}
				if r := e2e.CheckOutput(out, st.Expect.OutputContains, st.Expect.OutputMatches); !r.Pass {
					t.Errorf("step %d output: %s\n%s", i, r.Name, r.Detail)
				}
			}
		case "import":
			importedDir = t.TempDir()
			args := []string{"import", "cluster", "--cluster-config-file", clusterConfigFile, "--output-dir", importedDir}
			args = append(args, st.Flags...)
			out, code := runCLIBinary(args...)
			t.Logf("=== step %d: import -> %s (exit %d) ===\n%s", i, importedDir, code, out)
			if st.Expect != nil {
				if r := e2e.CheckExitCode(code, st.Expect.ExitCode); !r.Pass {
					t.Errorf("step %d exit: %s\n%s", i, r.Name, r.Detail)
				}
				if r := e2e.CheckOutput(out, st.Expect.OutputContains, st.Expect.OutputMatches); !r.Pass {
					t.Errorf("step %d output: %s\n%s", i, r.Name, r.Detail)
				}
			} else if code != 0 {
				t.Fatalf("step %d: import failed (exit %d):\n%s", i, code, out)
			}
		case "mutate":
			if st.Mutate == nil || st.Mutate.TopicConfig == nil {
				t.Fatalf("step %d: mutate step missing topicConfig", i)
			}
			tc := st.Mutate.TopicConfig
			var pairs []string
			for k, v := range tc.Set {
				pairs = append(pairs, k+"="+v)
			}
			out, code := runCLIBinary("e2e", "mutate", "--cluster-config", clusterConfigFile,
				"--topic", tc.Topic, "--set", strings.Join(pairs, ","))
			t.Logf("=== step %d: mutate %s (exit %d) ===\n%s", i, tc.Topic, code, out)
			if code != 0 {
				t.Fatalf("step %d: mutate failed (exit %d):\n%s", i, code, out)
			}
		case "doctor":
			args := []string{"doctor", "--cluster-config-file", clusterConfigFile}
			args = append(args, st.Flags...)
			run := func() (string, int) { return runCLIBinary(args...) }
			out, code := run()
			if !stepAssertionsPass(out, code, st.Expect) {
				out, code = retryReadOnly(run, func(o string, c int) bool {
					return stepAssertionsPass(o, c, st.Expect)
				})
			}
			t.Logf("=== step %d: doctor (exit %d) ===\n%s", i, code, out)
			if st.Expect != nil {
				if r := e2e.CheckExitCode(code, st.Expect.ExitCode); !r.Pass {
					t.Errorf("step %d exit: %s\n%s", i, r.Name, r.Detail)
				}
				if r := e2e.CheckOutput(out, st.Expect.OutputContains, st.Expect.OutputMatches); !r.Pass {
					t.Errorf("step %d output: %s\n%s", i, r.Name, r.Detail)
				}
			} else if code != 0 {
				t.Fatalf("step %d: doctor failed (exit %d):\n%s", i, code, out)
			}
		case "exec":
			// LoadExpect already rejects an exec step without a service or
			// command; this guards hand-built steps.
			if st.Exec == nil || st.Exec.Service == "" || len(st.Exec.Command) == 0 {
				t.Fatalf("step %d: exec step needs exec.service and exec.command", i)
			}
			out, code := composeExec(stack, st.Exec.Service, st.Exec.Command)
			t.Logf("=== step %d: exec %s: %s (exit %d) ===\n%s", i, st.Exec.Service,
				strings.Join(st.Exec.Command, " "), code, out)
			if st.Expect != nil {
				// An exec step never passes on a non-zero exit unless the
				// scenario says so: default the expected exit code to 0.
				wantCode := st.Expect.ExitCode
				if wantCode == nil {
					zero := 0
					wantCode = &zero
				}
				if r := e2e.CheckExitCode(code, wantCode); !r.Pass {
					t.Errorf("step %d exit: %s\n%s", i, r.Name, r.Detail)
				}
				if r := e2e.CheckOutput(out, st.Expect.OutputContains, st.Expect.OutputMatches); !r.Pass {
					t.Errorf("step %d output: %s\n%s", i, r.Name, r.Detail)
				}
			} else if code != 0 {
				t.Fatalf("step %d: exec failed (exit %d):\n%s", i, code, out)
			}
		default:
			t.Fatalf("step %d: unknown run %q", i, st.Run)
		}
	}
}

// TestSharedSASLScenarios brings up the shared-sasl compose stack, runs
// scenario 01-create-topic (apply) and 02-invalid-manifest (validate), then
// tears down the stack.
func TestSharedSASLScenarios(t *testing.T) {
	if cell.Profile != "" {
		t.Skipf("cell %s is pinned to profile %s", cell.ID, cell.Profile)
	}
	profileDir := filepath.Join(repoRoot, "scenarios", "clusters", "shared-sasl")
	project := "mon-e2e-shared"

	composeUp(t, profileDir, project)

	scenarios := []string{
		filepath.Join(repoRoot, "scenarios", "01-create-topic"),
		filepath.Join(repoRoot, "scenarios", "02-invalid-manifest"),
		filepath.Join(repoRoot, "scenarios", "05-topic-with-access"),
		filepath.Join(repoRoot, "scenarios", "06-access-policy"),
		filepath.Join(repoRoot, "scenarios", "07-user-quota"),
		filepath.Join(repoRoot, "scenarios", "08-ip-quota"),
		filepath.Join(repoRoot, "scenarios", "09-register-schema"),
		filepath.Join(repoRoot, "scenarios", "10-drift-detect-reconcile"),
		filepath.Join(repoRoot, "scenarios", "11-reconciliation-modes"),
		filepath.Join(repoRoot, "scenarios", "12-opt-in-prune"),
		filepath.Join(repoRoot, "scenarios", "16-import-round-trip"),
		filepath.Join(repoRoot, "scenarios", "17-diff-dry-run"),
		filepath.Join(repoRoot, "scenarios", "18-schema-evolution"),
		filepath.Join(repoRoot, "scenarios", "19-drift-ignore-fields"),
		filepath.Join(repoRoot, "scenarios", "23-schema-import-round-trip"),
		filepath.Join(repoRoot, "scenarios", "24-doctor-preflight"),
		filepath.Join(repoRoot, "scenarios", "25-kafka-user"),
	}
	for _, sd := range scenarios {
		sd := sd // capture
		name := filepath.Base(sd)
		t.Run(name, func(t *testing.T) {
			runCLIScenario(t, sd, composeStack{profileDir: profileDir, project: project})
		})
	}
}

// TestAuthSASLSSLScenarios brings up the auth-sasl-ssl compose stack, runs
// scenario 04-sasl-ssl (apply), then tears down the stack.
func TestAuthSASLSSLScenarios(t *testing.T) {
	if cell.Profile != "" {
		t.Skipf("cell %s is pinned to profile %s", cell.ID, cell.Profile)
	}
	profileDir := filepath.Join(repoRoot, "scenarios", "clusters", "auth-sasl-ssl")
	project := "mon-e2e-tls"

	composeUp(t, profileDir, project)

	scenarios := []string{
		filepath.Join(repoRoot, "scenarios", "04-sasl-ssl"),
	}
	for _, sd := range scenarios {
		sd := sd // capture
		name := filepath.Base(sd)
		t.Run(name, func(t *testing.T) {
			runCLIScenario(t, sd, composeStack{profileDir: profileDir, project: project})
		})
	}
}

// TestAuthMTLSScenarios brings up the auth-mtls compose stack and runs the
// mTLS client-cert scenario.
func TestAuthMTLSScenarios(t *testing.T) {
	if cell.Profile != "" {
		t.Skipf("cell %s is pinned to profile %s", cell.ID, cell.Profile)
	}
	profileDir := filepath.Join(repoRoot, "scenarios", "clusters", "auth-mtls")
	project := "mon-e2e-mtls"

	composeUp(t, profileDir, project)

	scenarios := []string{
		filepath.Join(repoRoot, "scenarios", "20-mtls"),
	}
	for _, sd := range scenarios {
		sd := sd
		name := filepath.Base(sd)
		t.Run(name, func(t *testing.T) {
			runCLIScenario(t, sd, composeStack{profileDir: profileDir, project: project})
		})
	}
}

// TestAuthOAuthScenarios brings up the auth-oauth compose stack (broker + mock
// OIDC server) and runs the OAUTHBEARER scenario.
func TestAuthOAuthScenarios(t *testing.T) {
	if cell.Profile != "" {
		t.Skipf("cell %s is pinned to profile %s", cell.ID, cell.Profile)
	}
	profileDir := filepath.Join(repoRoot, "scenarios", "clusters", "auth-oauth")
	project := "mon-e2e-oauth"

	t.Setenv("OAUTH_CLIENT_ID", "monedula")
	t.Setenv("OAUTH_CLIENT_SECRET", "monedula-secret")

	composeUp(t, profileDir, project)

	scenarios := []string{
		filepath.Join(repoRoot, "scenarios", "21-oauthbearer"),
	}
	for _, sd := range scenarios {
		sd := sd
		name := filepath.Base(sd)
		t.Run(name, func(t *testing.T) {
			runCLIScenario(t, sd, composeStack{profileDir: profileDir, project: project})
		})
	}
}

// TestAuthMDSScenarios brings up the auth-mds compose stack (cp-server + LDAP +
// MDS RBAC) and runs the role-binding scenario.
// cp-server is a large image with a slow startup — a generous timeout is required
// (pass -timeout 1200s when invoking go test directly).
func TestAuthMDSScenarios(t *testing.T) {
	if cell.Profile != "auth-mds" {
		t.Skipf("auth-mds runs only under a cell that pins it; active cell is %s", cell.ID)
	}
	profileDir := filepath.Join(repoRoot, "scenarios", "clusters", "auth-mds")
	project := "mon-e2e-mds"

	// Swap credEnv for the duration of this test so that runCLIBinary (which
	// appends credEnv last, overriding os.Environ) carries the MDS/LDAP creds
	// rather than the shared-sasl creds. Tests run sequentially so this is safe.
	origCredEnv := credEnv
	credEnv = []string{
		// Kafka PLAIN credentials (LDAP-validated on the CLIENTHOST listener).
		"KAFKA_USERNAME=kafka-admin",
		"KAFKA_PASSWORD=kafka-admin-secret",
		// MDS basic-auth credentials (LDAP user that holds SystemAdmin after bootstrap).
		"MDS_USER=mds",
		"MDS_PASSWORD=mds-secret",
	}
	t.Cleanup(func() { credEnv = origCredEnv })

	composeUpMDS(t, profileDir, project)

	scenarios := []string{
		filepath.Join(repoRoot, "scenarios", "22-rolebinding"),
	}
	for _, sd := range scenarios {
		sd := sd
		name := filepath.Base(sd)
		t.Run(name, func(t *testing.T) {
			runCLIScenario(t, sd, composeStack{profileDir: profileDir, project: project})
		})
	}
}

// TestClusterLinkScenarios brings up the cluster-link compose stack (a source
// and a destination cp-server cluster joined by the src-to-dest cluster link)
// and runs the mirror-topic scenario against the destination cluster. Like
// auth-mds it runs only under the cell that pins its profile.
func TestClusterLinkScenarios(t *testing.T) {
	if cell.Profile != "cluster-link" {
		t.Skipf("cluster-link runs only under a cell that pins it; active cell is %s", cell.ID)
	}
	stack := composeStack{
		profileDir: filepath.Join(repoRoot, "scenarios", "clusters", "cluster-link"),
		project:    "mon-e2e-link",
	}

	composeUpLink(t, stack)

	scenarios := []string{
		filepath.Join(repoRoot, "scenarios", "26-mirror-topic"),
	}
	for _, sd := range scenarios {
		sd := sd
		name := filepath.Base(sd)
		t.Run(name, func(t *testing.T) {
			runCLIScenario(t, sd, stack)
		})
	}
}

// TestMultiRackScenarios brings up the multi-rack compose stack (Confluent
// Server, two brokers per rack, a broker-level placement constraint) and runs
// the leader distribution scenarios. It runs only under a cell that pins the
// profile; there is one such cell per supported Confluent Server line, because
// scenario 28 depends on an undocumented Confluent wire field.
func TestMultiRackScenarios(t *testing.T) {
	if cell.Profile != "multi-rack" {
		t.Skipf("multi-rack runs only under a cell that pins it; active cell is %s", cell.ID)
	}
	stack := composeStack{
		profileDir: filepath.Join(repoRoot, "scenarios", "clusters", "multi-rack"),
		project:    "mon-e2e-rack",
	}

	composeUp(t, stack.profileDir, stack.project)

	scenarios := []string{
		filepath.Join(repoRoot, "scenarios", "27-leader-distribution"),
		filepath.Join(repoRoot, "scenarios", "28-leader-distribution-observers"),
		filepath.Join(repoRoot, "scenarios", "29-leader-skew-report"),
		filepath.Join(repoRoot, "scenarios", "30-rebalance-leaders"),
		filepath.Join(repoRoot, "scenarios", "31-declared-placement"),
	}
	for _, sd := range scenarios {
		sd := sd
		name := filepath.Base(sd)
		t.Run(name, func(t *testing.T) {
			runCLIScenario(t, sd, stack)
		})
	}

	t.Run("operator-engine", func(t *testing.T) {
		runLeaderDistributionEngine(t, stack)
	})
}

// runLeaderDistributionEngine drives the operator's leader distribution engine
// against the multi-rack cluster with a controlled clock. No Kubernetes is
// involved: the engine takes the previous status and returns the next.
func runLeaderDistributionEngine(t *testing.T, stack composeStack) {
	ctx := context.Background()
	for _, topic := range []string{"engine-enforce", "engine-detect"} {
		out, code := composeExec(stack, "dc1-1", []string{"kafka-topics", "--bootstrap-server", "localhost:9092",
			"--create", "--topic", topic, "--partitions", "6"})
		require.Equalf(t, 0, code, "creating %s: %s", topic, out)
	}

	objs, err := loader.Load(loader.Options{Filenames: []string{filepath.Join(stack.profileDir, "cluster.yaml")}})
	require.NoError(t, err)
	var cluster *v1alpha1.KafkaCluster
	for _, o := range objs {
		if o.Cluster != nil {
			cluster = o.Cluster
		}
	}
	require.NotNil(t, cluster)
	client, err := franz.New(cluster, secrets.FileEnvResolver{})
	require.NoError(t, err)
	defer client.Close()

	mk := func(name string) *v1alpha1.KafkaTopic {
		kt := &v1alpha1.KafkaTopic{}
		kt.Name, kt.Namespace, kt.Generation = name, "default", 1
		kt.Spec.TopicName = name
		return kt
	}
	pass := func(kt *v1alpha1.KafkaTopic, prev *v1alpha1.KafkaTopicStatus, now time.Time, enforce bool) v1alpha1.KafkaTopicStatus {
		st := v1alpha1.KafkaTopicStatus{}
		var prevLD *v1alpha1.TopicLeaderDistributionStatus
		if prev != nil {
			st.Conditions = append([]metav1.Condition(nil), prev.Conditions...)
			prevLD = prev.LeaderDistribution
		}
		reconcile.ReconcileLeaderDistribution(ctx, &st, prevLD, kt, cluster, client, now, enforce)
		return st
	}
	reason := func(st v1alpha1.KafkaTopicStatus) string {
		c := meta.FindStatusCondition(st.Conditions, v1alpha1.CondLeaderDistribution)
		require.NotNil(t, c)
		return c.Reason + ": " + c.Message
	}
	start := time.Now()
	skewed := map[string]int32{"dc1": 6, "dc2": 0}
	even := map[string]int32{"dc1": 3, "dc2": 3}

	// Enforce: wait for the settle time, then correct, then stay balanced.
	kt := mk("engine-enforce")
	var st1 v1alpha1.KafkaTopicStatus
	// Metadata of a topic created a moment ago may lag; the first pass is
	// read-only, so it is retried until it sees the layout.
	require.Eventually(t, func() bool {
		st1 = pass(kt, nil, start, true)
		return strings.HasPrefix(reason(st1), leaderdist.ReasonSkewed)
	}, 30*time.Second, time.Second, "first pass never saw the skew")
	require.NotNil(t, st1.LeaderDistribution)
	assert.Equal(t, skewed, st1.LeaderDistribution.PreferredLeadersByRack)
	require.NotNil(t, st1.LeaderDistribution.SkewedSince)

	st2 := pass(kt, &st1, start.Add(10*time.Minute), true)
	require.Truef(t, strings.HasPrefix(reason(st2), leaderdist.ReasonSkewed), "inside the settle time: %s", reason(st2))
	assert.Equal(t, skewed, st2.LeaderDistribution.PreferredLeadersByRack, "nothing changed inside the settle time")

	st3 := pass(kt, &st2, start.Add(31*time.Minute), true)
	require.Truef(t, strings.HasPrefix(reason(st3), leaderdist.ReasonCorrected), "after the settle time: %s", reason(st3))
	assert.Equal(t, even, st3.LeaderDistribution.PreferredLeadersByRack)
	assert.Len(t, st3.LeaderDistribution.Corrections, 1)
	assert.Nil(t, st3.LeaderDistribution.SkewedSince)

	// Leaders follow the election; give the broker a moment.
	var st4 v1alpha1.KafkaTopicStatus
	require.Eventually(t, func() bool {
		st4 = pass(kt, &st3, start.Add(36*time.Minute), true)
		return strings.HasPrefix(reason(st4), leaderdist.ReasonBalanced) &&
			reflect.DeepEqual(st4.LeaderDistribution.LeadersByRack, even)
	}, 30*time.Second, time.Second, "leaders never followed the preferred replicas")
	assert.Len(t, st4.LeaderDistribution.Corrections, 1, "a balanced pass adds no correction")

	// DetectOnly: reported, never corrected, however long it lasts.
	kd := mk("engine-detect")
	var d1 v1alpha1.KafkaTopicStatus
	require.Eventually(t, func() bool {
		d1 = pass(kd, nil, start, false)
		return strings.HasPrefix(reason(d1), leaderdist.ReasonSkewed)
	}, 30*time.Second, time.Second)
	d2 := pass(kd, &d1, start.Add(3*time.Hour), false)
	require.Truef(t, strings.HasPrefix(reason(d2), leaderdist.ReasonSkewed), "detect only: %s", reason(d2))
	assert.Equal(t, skewed, d2.LeaderDistribution.PreferredLeadersByRack)
	assert.Empty(t, d2.LeaderDistribution.Corrections)
}
