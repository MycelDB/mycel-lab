package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/releasebundle"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
)

const greenClusterOracle = `{"ok":false,"failedReads":198,"assertionsOk":true,"unresolvedGraphCommits":0}`

func TestClusterReleaseGateBindsDaemonProvenanceForEveryMember(t *testing.T) {
	bundle := &releasebundle.Bundle{}
	for _, method := range []string{"docker-buildx-qualification-multiarch", "github-actions-buildx-multiarch"} {
		bundle.Images.Daemon.Provenance.BuildMethod = method
		for _, name := range clusterReleaseGateMembers {
			pin, err := clusterGateDaemonImage(bundle, name)
			if err != nil || pin != &bundle.Images.Daemon {
				t.Fatalf("%s/%s: expected exact bundle pin, got %v (%v)", method, name, pin, err)
			}
		}
	}
	pin, err := clusterGateDaemonImage(bundle, "k3d-graph-usage-upgrade")
	if err != nil || pin != nil {
		t.Fatalf("supplemental upgrade must not use the cluster gate's single-image check: %v (%v)", pin, err)
	}
}

func TestClusterReleaseGateRejectsUnsupportedBuildMethodBeforeRuntime(t *testing.T) {
	for _, method := range []string{"", "invalid", "docker-buildx-qualification-multiarch-extra"} {
		t.Run(method, func(t *testing.T) {
			bundle := &releasebundle.Bundle{}
			bundle.Images.Daemon.Provenance.BuildMethod = method
			var scenario spec.ResolvedScenario
			scenario.Metadata.Name = "compose-cluster-validation"
			result, err := RunScenario(context.Background(), scenario, Options{
				DryRun: true, ArtifactRoot: t.TempDir(), ReleaseBundle: bundle,
			})
			if result.Status != RunFailed || err == nil || !strings.Contains(err.Error(), "daemon build method is not recognized") {
				t.Fatalf("unrecognized provenance did not fail early: status=%q error=%v", result.Status, err)
			}
		})
	}
}

func writeClusterGateTestFile(t *testing.T, root, name string, data []byte) {
	t.Helper()
	path := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func clusterGateTestResults(t *testing.T) []Result {
	t.Helper()
	root := t.TempDir()
	start := time.Date(2026, 11, 29, 2, 51, 0, 12, time.UTC)
	var results []Result
	for _, name := range clusterReleaseGateMembers {
		id := name + "-20261129-025100"
		result := Result{
			RunID: id, ScenarioName: name, Status: RunPassed, DryRun: false,
			StartedAt: start, FinishedAt: start.Add(time.Minute), ArtifactRoot: filepath.Join(root, id),
		}
		data, err := json.Marshal(result)
		if err != nil {
			t.Fatal(err)
		}
		writeClusterGateTestFile(t, result.ArtifactRoot, "result.json", data)
		writeClusterGateTestFile(t, result.ArtifactRoot, "oracle/final-report.json", []byte(greenClusterOracle))
		results = append(results, result)
	}
	return results
}

func TestClusterReleaseGateExplicitZerosPassWithAdvisoryReadFailures(t *testing.T) {
	if err := checkClusterReleaseGateEvidence(clusterGateTestResults(t)); err != nil {
		t.Fatalf("complete zero-unresolved evidence failed: %v", err)
	}
}

func TestClusterReleaseGateRejectsGreenRC1ShapeWithOneUnresolvedCommit(t *testing.T) {
	results := clusterGateTestResults(t)
	// Same acceptance-relevant shape as RC1: required assertions green and
	// counts converged, but the commit observer could not resolve one RPC.
	for _, result := range results {
		if result.ScenarioName == "k3d-cluster-validation" {
			writeClusterGateTestFile(t, result.ArtifactRoot, "oracle/final-report.json",
				[]byte(`{"ok":true,"assertionsOk":true,"acknowledgedTransactions":213,"unresolvedGraphCommits":1}`))
		}
	}
	err := checkClusterReleaseGateEvidence(results)
	if err == nil || err.Error() != "k3d-cluster-validation evidence: unresolvedGraphCommits=1, want 0" {
		t.Fatalf("green RC1-shaped evidence: %v", err)
	}
}

func TestClusterReleaseGateRejectsInvalidOracleEvidence(t *testing.T) {
	tests := []struct {
		name, oracle, want string
	}{
		{"missing report", "", "missing, non-regular, or oversized oracle/final-report.json"},
		{"not JSON", `{"assertionsOk":`, "malformed oracle/final-report.json"},
		{"two reports", greenClusterOracle + greenClusterOracle, "malformed oracle/final-report.json"},
		{"duplicate count", `{"assertionsOk":true,"unresolvedGraphCommits":1,"unresolvedGraphCommits":0}`, "malformed oracle/final-report.json"},
		{"missing count", `{"assertionsOk":true}`, "explicit nonnegative integer"},
		{"null count", `{"assertionsOk":true,"unresolvedGraphCommits":null}`, "explicit nonnegative integer"},
		{"negative count", `{"assertionsOk":true,"unresolvedGraphCommits":-1}`, "explicit nonnegative integer"},
		{"boolean count", `{"assertionsOk":true,"unresolvedGraphCommits":false}`, "explicit nonnegative integer"},
		{"string count", `{"assertionsOk":true,"unresolvedGraphCommits":"0"}`, "explicit nonnegative integer"},
		{"decimal count", `{"assertionsOk":true,"unresolvedGraphCommits":0.0}`, "explicit nonnegative integer"},
		{"oversized count", `{"assertionsOk":true,"unresolvedGraphCommits":999999999999999999999}`, "explicit nonnegative integer"},
		{"assertions skipped", `{"assertionsOk":true,"assertionsSkipped":true,"unresolvedGraphCommits":0}`, "assertions must not be skipped"},
		{"invalid skipped state", `{"assertionsOk":true,"assertionsSkipped":null,"unresolvedGraphCommits":0}`, "assertions must not be skipped"},
		{"required assertions failed", `{"ok":true,"assertionsOk":false,"unresolvedGraphCommits":0}`, "required assertions must pass"},
		{"required assertions missing", `{"ok":true,"unresolvedGraphCommits":0}`, "required assertions must pass"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			results := clusterGateTestResults(t)
			if tt.oracle == "" {
				if err := os.Remove(filepath.Join(results[0].ArtifactRoot, "oracle", "final-report.json")); err != nil {
					t.Fatal(err)
				}
			} else {
				writeClusterGateTestFile(t, results[0].ArtifactRoot, "oracle/final-report.json", []byte(tt.oracle))
			}
			if err := checkClusterReleaseGateEvidence(results); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestClusterReleaseGateRejectsIncompleteOrRepeatedRuns(t *testing.T) {
	tests := []struct {
		name string
		edit func([]Result) []Result
		want string
	}{
		{"missing member", func(r []Result) []Result { return r[:len(r)-1] }, "five canonical scenarios"},
		{"extra report", func(r []Result) []Result { return append(r, r[0]) }, "five canonical scenarios"},
		{"duplicate member", func(r []Result) []Result { r[4] = r[0]; return r }, "five canonical scenarios"},
		{"duplicate root", func(r []Result) []Result { r[4].ArtifactRoot = r[0].ArtifactRoot; return r }, "reuses a run ID or artifact root"},
		{"duplicate run ID", func(r []Result) []Result { r[4].RunID = r[0].RunID; return r }, "reuses a run ID or artifact root"},
		{"dry run", func(r []Result) []Result { r[0].DryRun = true; return r }, "complete passing live scenario result"},
		{"incomplete run", func(r []Result) []Result { r[0].FinishedAt = time.Time{}; return r }, "complete passing live scenario result"},
		{"failed run", func(r []Result) []Result { r[0].Status = RunFailed; return r }, "complete passing live scenario result"},
		{"stale run evidence", func(r []Result) []Result { r[0].FinishedAt = r[0].FinishedAt.Add(time.Minute); return r }, "must match the passing live invocation"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := checkClusterReleaseGateEvidence(tt.edit(clusterGateTestResults(t))); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestClusterReleaseGateRejectsTruncatedLiveSuiteBeforeProvisioning(t *testing.T) {
	root := t.TempDir()
	scenario, err := filepath.Abs(filepath.Join("..", "..", "..", "tests", "reliability", "scenarios", "k3d-cluster-validation", "k3d-cluster-validation.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	writeClusterGateTestFile(t, root, "suite.yaml", []byte(fmt.Sprintf(`apiVersion: myceldb.io/reliability/v1
kind: Suite
metadata:
  name: cluster-release-gate
scenarios:
  - path: %q
execution:
  mode: sequential
  stopOnFailure: true
`, scenario)))
	driver := &recordingDriver{}
	result, err := RunSuiteFile(context.Background(), filepath.Join(root, "suite.yaml"), Options{EnvironmentDriver: driver})
	if err == nil || !strings.Contains(err.Error(), "requires exactly the five canonical scenarios") {
		t.Fatalf("truncated live plan: %+v, %v", result, err)
	}
	if len(result.Results) != 0 || len(driver.order) != 0 {
		t.Fatalf("incomplete plan used the environment driver: %v", driver.order)
	}
}

func TestClusterReleaseGateRejectsNonLiveTerminalArtifact(t *testing.T) {
	for _, state := range []string{`true`, `null`, `"false"`, ``} {
		t.Run("dryRun="+state, func(t *testing.T) {
			results := clusterGateTestResults(t)
			path := filepath.Join(results[0].ArtifactRoot, "result.json")
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(raw, &fields); err != nil {
				t.Fatal(err)
			}
			delete(fields, "dryRun")
			if state != "" {
				fields["dryRun"] = json.RawMessage(state)
			}
			raw, err = json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			writeClusterGateTestFile(t, results[0].ArtifactRoot, "result.json", raw)
			if err := checkClusterReleaseGateEvidence(results); err == nil || !strings.Contains(err.Error(), "must match the passing live invocation") {
				t.Fatalf("non-live terminal artifact: %v", err)
			}
		})
	}
}
