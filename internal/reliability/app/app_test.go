package app

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MycelDB/mycel-lab/internal/reliability/releasebundle"
)

func TestRunHelp(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run([]string{"--help"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("Run(--help) code=%d, want 0", code)
	}
	if !strings.Contains(stdout.String(), "Usage:") || !strings.Contains(stdout.String(), "mycel-lab") {
		t.Fatalf("help output missing usage/name: %q", stdout.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr=%q, want empty", stderr.String())
	}
}

func TestRunPhase5ListReportsOnlyNonDestructiveScenarios(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run([]string{"phase5", "list"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("Run(phase5 list) code=%d stderr=%q", code, stderr.String())
	}
	for _, id := range []string{"SR-RETRIEVAL-INDEX-001", "SR-RETRIEVAL-EXECUTION-001", "SR-RETRIEVAL-RECOVERY-001", "SR-RETRIEVAL-CLIENTS-001"} {
		if !strings.Contains(stdout.String(), id+"\t") {
			t.Fatalf("phase5 list missing %s: %q", id, stdout.String())
		}
	}
	if strings.Count(stdout.String(), "non-destructive") != 4 {
		t.Fatalf("phase5 list is not explicitly non-destructive: %q", stdout.String())
	}
}

func TestRunPhase7ListReportsOnlyNonDestructiveScenarios(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run([]string{"phase7", "list"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("Run(phase7 list) code=%d stderr=%q", code, stderr.String())
	}
	for _, id := range []string{"SR-LEXICAL-TARGET-SEGMENT-001", "SR-LEXICAL-EXACT-RANKING-001", "SR-LEXICAL-GENERATION-RECOVERY-001", "SR-LEXICAL-SHADOW-QUALIFICATION-001"} {
		if !strings.Contains(stdout.String(), id+"\t") {
			t.Fatalf("phase7 list missing %s: %q", id, stdout.String())
		}
	}
	if strings.Count(stdout.String(), "non-destructive") != 4 {
		t.Fatalf("phase7 list is not explicitly non-destructive: %q", stdout.String())
	}
}

func TestRunPhase8ListReportsOnlyNonDestructiveScenarios(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run([]string{"phase8", "list"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("Run(phase8 list) code=%d stderr=%q", code, stderr.String())
	}
	for _, id := range []string{"SR-LEXICAL-DAAT-EXECUTION-001", "SR-LEXICAL-TYPED-RETRIEVAL-001", "SR-LEXICAL-CUTOVER-001", "SR-LEXICAL-CLIENTS-001"} {
		if !strings.Contains(stdout.String(), id+"\t") {
			t.Fatalf("phase8 list missing %s: %q", id, stdout.String())
		}
	}
	if strings.Count(stdout.String(), "non-destructive") != 4 {
		t.Fatalf("phase8 list is not explicitly non-destructive: %q", stdout.String())
	}
}

func TestRunPhase9ListReportsOnlyNonDestructiveScenarios(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run([]string{"phase9", "list"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("Run(phase9 list) code=%d stderr=%q", code, stderr.String())
	}
	for _, id := range []string{"SR-SHARED-QUERY-CORE-001", "SR-GQL-SEARCH-001", "SR-QUERY-CLIENTS-001", "SR-SHARED-RETRIEVAL-QUALIFICATION-001"} {
		if !strings.Contains(stdout.String(), id+"\t") {
			t.Fatalf("phase9 list missing %s: %q", id, stdout.String())
		}
	}
	if strings.Count(stdout.String(), "non-destructive") != 4 {
		t.Fatalf("phase9 list is not explicitly non-destructive: %q", stdout.String())
	}
}

func TestRunPhase10ListReportsOnlyNonDestructiveScenarios(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run([]string{"phase10", "list"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("Run(phase10 list) code=%d stderr=%q", code, stderr.String())
	}
	for _, id := range []string{"SR-PROFILE-CATALOG-001", "SR-PROFILE-EXECUTION-001", "SR-PROFILE-CLIENTS-001", "SR-PROFILE-RESILIENCE-001", "SR-PROFILE-QUALIFICATION-001"} {
		if !strings.Contains(stdout.String(), id+"\t") {
			t.Fatalf("phase10 list missing %s: %q", id, stdout.String())
		}
	}
	if strings.Count(stdout.String(), "non-destructive") != 5 {
		t.Fatalf("phase10 list is not explicitly non-destructive: %q", stdout.String())
	}
}

func TestRunPhase11ListReportsOnlyNonDestructiveScenarios(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run([]string{"phase11", "list"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("Run(phase11 list) code=%d stderr=%q", code, stderr.String())
	}
	for _, id := range []string{"SR-GENERATION-AUTHORITY-001", "SR-STORAGE-GUARDS-001", "SR-MAINTENANCE-OPS-001", "SR-PHASE11-CLIENTS-001", "SR-PHASE11-QUALIFICATION-001"} {
		if !strings.Contains(stdout.String(), id+"\t") {
			t.Fatalf("phase11 list missing %s: %q", id, stdout.String())
		}
	}
	if strings.Count(stdout.String(), "non-destructive") != 5 {
		t.Fatalf("phase11 list is not explicitly non-destructive: %q", stdout.String())
	}
}

func TestRunReleaseEvidenceValidate(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run([]string{"release-evidence", "validate", "../releaseevidence/testdata/valid-correctness.json"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("Run(release-evidence validate) code=%d stderr=%q", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "phase13-ci-1 is valid for profile correctness-ci") {
		t.Fatalf("stdout = %q", stdout.String())
	}
}

func TestRunPhase12ListReportsOnlyNonDestructiveScenarios(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run([]string{"phase12", "list"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("Run(phase12 list) code=%d stderr=%q", code, stderr.String())
	}
	for _, id := range []string{"SR-PHASE12-REMOVED-SURFACES-001", "SR-PHASE12-CLIENTS-CONSOLE-001", "SR-PHASE12-LEGACY-FENCE-001"} {
		if !strings.Contains(stdout.String(), id+"\t") {
			t.Fatalf("phase12 list missing %s: %q", id, stdout.String())
		}
	}
	if strings.Count(stdout.String(), "non-destructive") != 3 {
		t.Fatalf("phase12 list is not explicitly non-destructive: %q", stdout.String())
	}
}

func TestRunPhase13ListReportsOnlyNonDestructiveScenarios(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run([]string{"phase13", "list"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("Run(phase13 list) code=%d stderr=%q", code, stderr.String())
	}
	for _, id := range []string{"SR-PHASE13-EVIDENCE-CONTRACT-001", "SR-PHASE13-METRICS-001", "SR-PHASE13-REFERENCE-WORKLOAD-001", "SR-PHASE13-SDK-INTEROPERABILITY-001", "SR-PHASE13-CONSOLE-DETERMINISTIC-001"} {
		if !strings.Contains(stdout.String(), id+"\t") {
			t.Fatalf("phase13 list missing %s: %q", id, stdout.String())
		}
	}
	if strings.Count(stdout.String(), "non-destructive") != 5 {
		t.Fatalf("phase13 list is not explicitly non-destructive: %q", stdout.String())
	}
}

func TestRunPhase6ListReportsOnlyNonDestructiveScenarios(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run([]string{"phase6", "list"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("Run(phase6 list) code=%d stderr=%q", code, stderr.String())
	}
	for _, id := range []string{"SR-ANN-CORE-001", "SR-ANN-STORAGE-001", "SR-ANN-TUNING-001", "SR-ANN-MATRIX-001", "SR-ANN-GLOBAL-MATRIX-001", "SR-ANN-GLOBAL-TOPOLOGY-001", "SR-ANN-GLOBAL-DENSE-001", "SR-ANN-VAMANA-001", "SR-ANN-VAMANA-DENSE-001", "SR-ANN-IVF-001", "SR-ANN-IVF-PQ-001", "SR-ANN-IVF-PQ-SCALE-001", "SR-ANN-IVF-PQ-SPHERICAL-001", "SR-ANN-IVF-PQ-FORMAT-001", "SR-ANN-EXECUTION-001", "SR-ANN-RECOVERY-001", "SR-ANN-CLIENTS-001"} {
		if !strings.Contains(stdout.String(), id+"\t") {
			t.Fatalf("phase6 list missing %s: %q", id, stdout.String())
		}
	}
	if strings.Count(stdout.String(), "non-destructive") != 17 {
		t.Fatalf("phase6 list is not explicitly non-destructive: %q", stdout.String())
	}
}

func TestApplyCandidateAllocationsUsesDriverSpecificOptions(t *testing.T) {
	bundle := &releasebundle.Bundle{Scenarios: []releasebundle.ScenarioBinding{
		{Name: "compose-gate", Environment: releasebundle.EnvironmentBinding{Driver: "compose", Options: map[string]any{"clusterNamePrefix": "draft"}}},
		{Name: "k3d-gate", Environment: releasebundle.EnvironmentBinding{Driver: "k3d", Options: map[string]any{"projectNamePrefix": "draft"}}},
	}}
	if err := applyCandidateAllocations(bundle, "candidate-21"); err != nil {
		t.Fatal(err)
	}
	if _, exists := bundle.Scenarios[0].Environment.Options["clusterNamePrefix"]; exists {
		t.Fatalf("Compose options=%v", bundle.Scenarios[0].Environment.Options)
	}
	if got := bundle.Scenarios[0].Environment.Options["projectNamePrefix"]; got != "candidate-21-compose-gate" {
		t.Fatalf("Compose allocation=%v", got)
	}
	if _, exists := bundle.Scenarios[1].Environment.Options["projectNamePrefix"]; exists {
		t.Fatalf("k3d options=%v", bundle.Scenarios[1].Environment.Options)
	}
	if got := bundle.Scenarios[1].Environment.Options["clusterNamePrefix"]; got != "candidate-21-k3d-gate" {
		t.Fatalf("k3d allocation=%v", got)
	}
}

func TestApplyReleaseLifecycleOptionsRecordsApprovalControls(t *testing.T) {
	bundle := &releasebundle.Bundle{}
	qualified := strings.Repeat("a", 64)
	if err := applyReleaseLifecycleOptions(bundle, []string{
		"--lifecycle-phase", releasebundle.LifecyclePhaseProtectedAcceptance,
		"--qualified-bundle-sha256", qualified,
		"--approval-scope", releasebundle.ApprovalScopeProtectedReleaseGate,
		"--approval-id", "github-run-123",
		"--approval-reason", "maintainer approved exact digest",
	}); err != nil {
		t.Fatal(err)
	}
	if bundle.Lifecycle == nil || bundle.Lifecycle.Phase != releasebundle.LifecyclePhaseProtectedAcceptance || bundle.Lifecycle.CandidateNumbering != releasebundle.CandidateNumberingNumbered || bundle.Lifecycle.QualifiedBundleSHA256 != qualified {
		t.Fatalf("lifecycle=%+v", bundle.Lifecycle)
	}
	if bundle.Approval == nil || bundle.Approval.Consumption != releasebundle.ApprovalConsumptionOneShot || bundle.Approval.ExternalApprovalID != "github-run-123" || bundle.Approval.Reason == "" {
		t.Fatalf("approval=%+v", bundle.Approval)
	}
	if len(bundle.Approval.RequiredScopes) != 1 || bundle.Approval.RequiredScopes[0] != releasebundle.ApprovalScopeProtectedReleaseGate {
		t.Fatalf("approval scopes=%v", bundle.Approval.RequiredScopes)
	}
}

func TestRunUnknownCommand(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run([]string{"wat"}, &stdout, &stderr)
	if code == 0 {
		t.Fatalf("Run(unknown) code=0, want nonzero")
	}
	if !strings.Contains(stderr.String(), "unknown command") {
		t.Fatalf("stderr missing unknown command: %q", stderr.String())
	}
}

func TestSubcommandSkeletons(t *testing.T) {
	fixtureRoot := filepath.Join("..", "..", "..", "tests", "reliability")
	scenarioPath := filepath.Join(fixtureRoot, "scenarios", "raft-3-node-short-outage.yaml")
	artifactRoot := t.TempDir()
	tests := [][]string{
		{"db", "--help"},
		{"import", "--dry-run", fixtureRoot},
		{"export", "--help"},
		{"list", "--help"},
		{"show", "--help"},
		{"delete", "--help"},
		{"run", "scenario-file", scenarioPath, "--dry-run", "--image", "myceldb/mycel:test", "--artifact-root", artifactRoot},
		{"phase3", "list"},
		{"version"},
	}
	for _, args := range tests {
		var stdout, stderr bytes.Buffer
		if code := Run(args, &stdout, &stderr); code != 0 {
			t.Fatalf("Run(%v) code=%d stderr=%q", args, code, stderr.String())
		}
		if stdout.Len() == 0 {
			t.Fatalf("Run(%v) wrote no stdout", args)
		}
	}
}

func TestRunDryRunWritesResolvedProviderArtifact(t *testing.T) {
	fixtureRoot := filepath.Join("..", "..", "..", "tests", "reliability")
	scenarioPath := filepath.Join(fixtureRoot, "scenarios", "raft-3-node-short-outage.yaml")
	profilePath := filepath.Join(fixtureRoot, "provider-profiles", "deterministic-token-basis-v1.yaml")
	artifactRoot := t.TempDir()
	var stdout, stderr bytes.Buffer
	code := Run([]string{"run", "scenario-file", scenarioPath, "--dry-run", "--provider-profile", profilePath, "--artifact-root", artifactRoot}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("Run() code=%d stderr=%q", code, stderr.String())
	}
	var providerArtifact string
	if err := filepath.WalkDir(artifactRoot, func(path string, entry os.DirEntry, err error) error {
		if err == nil && !entry.IsDir() && filepath.Base(path) == "provider-profile-resolved.json" {
			providerArtifact = path
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if providerArtifact == "" {
		t.Fatal("provider-profile-resolved.json not found")
	}
	raw, err := os.ReadFile(providerArtifact)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"sourceSHA256": "sha256:`) || !strings.Contains(string(raw), `"selection": "cli-override"`) {
		t.Fatalf("unexpected provider artifact: %s", raw)
	}
}

func TestPhase3ListExposesStableScenarioIDs(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run([]string{"phase3", "list"}, &stdout, &stderr)
	if code != 0 || stderr.Len() != 0 {
		t.Fatalf("code=%d stderr=%q", code, stderr.String())
	}
	for _, id := range []string{"SR-CATALOG-001", "SR-CATALOG-RECOVERY-001", "SR-INFERENCE-MIGRATION-001", "SR-CLIENT-OPERABILITY-001"} {
		if !strings.Contains(stdout.String(), id) {
			t.Fatalf("phase3 list missing %s: %q", id, stdout.String())
		}
	}
}

func TestPhase3RunRejectsInvalidTimeout(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run([]string{"phase3", "run", "SR-CATALOG-001", "--timeout", "never"}, &stdout, &stderr)
	if code == 0 || !strings.Contains(stderr.String(), "invalid --timeout") {
		t.Fatalf("code=%d stderr=%q", code, stderr.String())
	}
}

func TestDBRequiresDatabaseURL(t *testing.T) {
	t.Setenv("MYCEL_LAB_DATABASE_URL", "")
	t.Setenv("MYCEL_RELIABILITY_DATABASE_URL", "")
	t.Setenv("DATABASE_URL", "")
	var stdout, stderr bytes.Buffer
	code := Run([]string{"db", "status"}, &stdout, &stderr)
	if code == 0 {
		t.Fatalf("Run(db status) code=0, want nonzero")
	}
	if !strings.Contains(stderr.String(), "database URL is required") {
		t.Fatalf("stderr missing database URL requirement: %q", stderr.String())
	}
}

func TestRunRejectsInvalidConsolePortBase(t *testing.T) {
	fixtureRoot := filepath.Join("..", "..", "..", "tests", "reliability")
	scenarioPath := filepath.Join(fixtureRoot, "scenarios", "raft-3-node-short-outage.yaml")
	var stdout, stderr bytes.Buffer
	code := Run([]string{"run", "scenario-file", scenarioPath, "--dry-run", "--console-port-base", "nope"}, &stdout, &stderr)
	if code == 0 {
		t.Fatalf("Run(invalid console port) code=0, want nonzero")
	}
	if !strings.Contains(stderr.String(), "invalid --console-port-base") {
		t.Fatalf("stderr missing invalid console port: %q", stderr.String())
	}
}

func TestRunRequiresTarget(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := Run([]string{"run", "scenario"}, &stdout, &stderr)
	if code == 0 {
		t.Fatalf("Run(run scenario) code=0, want nonzero")
	}
	if !strings.Contains(stderr.String(), "requires") {
		t.Fatalf("stderr missing requires message: %q", stderr.String())
	}
}

func TestRunOptionsParseEnvironmentOverride(t *testing.T) {
	var stdout, stderr bytes.Buffer
	opts, ok := runOptionsFromArgs([]string{"--image", " myceldb/mycel:candidate ", "--environment-driver", "compose", "--environment-namespace", "lab", "--environment-option", "composeFile=/tmp/compose.yml", "--environment-option", "grpcPorts=19091,19092"}, &stdout, &stderr)
	if !ok {
		t.Fatalf("runOptionsFromArgs ok=false stderr=%q", stderr.String())
	}
	if opts.EnvironmentOverride == nil {
		t.Fatal("EnvironmentOverride=nil")
	}
	if opts.EnvironmentOverride.Driver != "compose" || opts.EnvironmentOverride.Namespace != "lab" {
		t.Fatalf("override=%+v", opts.EnvironmentOverride)
	}
	if opts.EnvironmentOverride.Options["composeFile"] != "/tmp/compose.yml" || opts.EnvironmentOverride.Options["grpcPorts"] != "19091,19092" {
		t.Fatalf("options=%+v", opts.EnvironmentOverride.Options)
	}
	if opts.ImageOverride != "myceldb/mycel:candidate" {
		t.Fatalf("ImageOverride=%q", opts.ImageOverride)
	}
}

func TestProcessCLIRejectsReleaseOptionsBeforeBundleLoad(t *testing.T) {
	for _, tc := range []struct{ flag, value, want string }{
		{"--release-bundle", "missing-bundle.yaml", "process is not supported for release bundles"},
		{"--image", "myceldb/mycel:latest", "process does not support --image"},
	} {
		var stdout, stderr bytes.Buffer
		_, ok := runOptionsFromArgs([]string{"--dry-run", "--environment-driver", "process", tc.flag, tc.value}, &stdout, &stderr)
		if ok || !strings.Contains(stderr.String(), tc.want) {
			t.Fatalf("%s: ok=%t stderr=%q", tc.flag, ok, stderr.String())
		}
	}
}

func TestRunOptionsParseProviderOverride(t *testing.T) {
	var stdout, stderr bytes.Buffer
	opts, ok := runOptionsFromArgs([]string{"--provider-profile", "candidate-profile.yaml"}, &stdout, &stderr)
	if !ok {
		t.Fatalf("runOptionsFromArgs ok=false stderr=%q", stderr.String())
	}
	if opts.ProviderProfileOverride != "candidate-profile.yaml" {
		t.Fatalf("opts=%+v", opts)
	}
}

func TestRunOptionsRejectInvalidImageOverride(t *testing.T) {
	for _, args := range [][]string{{"--image"}, {"--image="}, {"--image", "--dry-run"}, {"--image=--dry-run"}} {
		t.Run(strings.Join(args, "_"), func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			_, ok := runOptionsFromArgs(args, &stdout, &stderr)
			if ok || !strings.Contains(stderr.String(), "invalid --image") {
				t.Fatalf("runOptionsFromArgs(%v) ok=%t stderr=%q", args, ok, stderr.String())
			}
		})
	}
}

func TestRunOptionsRejectInvalidEnvironmentOption(t *testing.T) {
	var stdout, stderr bytes.Buffer
	_, ok := runOptionsFromArgs([]string{"--environment-option", "not-a-pair"}, &stdout, &stderr)
	if ok {
		t.Fatal("runOptionsFromArgs ok=true, want false")
	}
	if !strings.Contains(stderr.String(), "key=value") {
		t.Fatalf("stderr=%q, want key=value", stderr.String())
	}
}
