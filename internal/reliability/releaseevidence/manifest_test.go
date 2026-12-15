package releaseevidence

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadValidCorrectnessEvidence(t *testing.T) {
	manifest, err := Load(filepath.Join("testdata", "valid-correctness.json"))
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Profile.Name != "correctness-ci" || len(manifest.Sources) != 6 {
		t.Fatalf("manifest = %+v", manifest)
	}
	if got := RequiredRepositories(); len(got) != 6 || got[0] != "mycel" || got[5] != "mycel-rust-sdk" {
		t.Fatalf("required repositories = %v", got)
	}
}

func TestLoadAndVerifyChecksReferencedArtifactDigests(t *testing.T) {
	manifest, err := LoadAndVerify(filepath.Join("testdata", "valid-correctness.json"))
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Scenarios[0].ReportSHA256 != manifest.Artifacts[0].SHA256 {
		t.Fatalf("scenario and artifact digests differ: %+v", manifest)
	}
}

func TestVerifyScenarioReportRejectsMixedSourceIdentity(t *testing.T) {
	manifest := loadFixture(t)
	sources := map[string]Source{}
	for _, source := range manifest.Sources {
		sources[source.Repository] = source
	}
	changed := sources["mycel"]
	changed.Revision = strings.Repeat("f", 40)
	sources["mycel"] = changed
	err := verifyScenarioReport("testdata", manifest.Scenarios[0], sources, manifest.Approval)
	if err == nil || !strings.Contains(err.Error(), "report source mycel does not match") {
		t.Fatalf("error = %v", err)
	}
}

func TestVerifyRelativeFileRejectsDigestMismatch(t *testing.T) {
	err := verifyRelativeFile("testdata", "artifacts/phase13/correctness/report.json", strings.Repeat("0", 64))
	if err == nil || !strings.Contains(err.Error(), "SHA-256 mismatch") {
		t.Fatalf("error = %v", err)
	}
}

func TestVerifyRelativeFileAcceptsSymlinkedEvidenceDirectoryWithoutAllowingEscape(t *testing.T) {
	target := t.TempDir()
	contents := []byte("phase13 evidence\n")
	if err := os.WriteFile(filepath.Join(target, "report.json"), contents, 0o600); err != nil {
		t.Fatal(err)
	}
	linkParent := t.TempDir()
	link := filepath.Join(linkParent, "evidence")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	digest := "d97ebe60bc9b70e1d5f840636efce5d921e8a510930b64f31a60d1fcfdc0ddff"
	if err := verifyRelativeFile(link, "report.json", digest); err != nil {
		t.Fatal(err)
	}
}

func TestValidationRejectsDirtyOrMismatchedSources(t *testing.T) {
	manifest := loadFixture(t)
	manifest.Sources[1].Dirty = true
	manifest.APIPins.RustAPIRevision = strings.Repeat("f", 40)
	err := manifest.Validate()
	for _, want := range []string{"source mycel is dirty", "daemon and Rust API pins"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("error %v does not contain %q", err, want)
		}
	}
}

func TestValidationRejectsMixedPackageLinesAndArchivedScenarioIDs(t *testing.T) {
	manifest := loadFixture(t)
	manifest.Packages.Console = "0.27.0"
	manifest.Scenarios[0].ID = "SR-PHASE12-REMOVED-SURFACES-001"
	manifest.Scenarios[0].SourceRevisions = map[string]string{"mycel": manifest.Sources[1].Revision}
	err := manifest.Validate()
	for _, want := range []string{"one coordinated major/minor line", "incomplete report identity", "bind all six coordinated source revisions"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("error %v does not contain %q", err, want)
		}
	}
}

func TestValidationRejectsFloatingImagesAndHistoricalScenarios(t *testing.T) {
	manifest := loadFixture(t)
	manifest.Profile.Name = "distributed-reliability"
	manifest.Images = []Image{{
		Name: "myceld", Reference: "ghcr.io/myceldb/mycel:latest", Digest: "sha256:" + strings.Repeat("a", 64), SourceRevision: strings.Repeat("1", 40),
	}}
	manifest.Scenarios[0].FreshRun = false
	manifest.Scenarios[0].ReplacementContract = false
	err := manifest.Validate()
	for _, want := range []string{"digest-pinned and non-latest", "fresh replacement-contract run", "destructive execution authorization"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("error %v does not contain %q", err, want)
		}
	}
}

func TestValidationRejectsPerformanceClaimsFromCorrectnessCIAndClosedANN(t *testing.T) {
	manifest := loadFixture(t)
	manifest.Claims = []Claim{
		{Category: "latency", Name: "exact-vector-p95", Scope: "ci", Unit: "milliseconds", Value: 12, Comparator: "lte", Threshold: 50, Status: "passed"},
		{Category: "latency", Name: "HNSW ANN discovery p95", Scope: "ci", Unit: "milliseconds", Value: 10, Comparator: "lte", Threshold: 50, Status: "passed"},
	}
	err := manifest.Validate()
	for _, want := range []string{"correctness-only profile cannot establish latency", "closed by the Phase 6 decision"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("error %v does not contain %q", err, want)
		}
	}
}

func TestValidationRequiresAcceptedDedicatedPerformanceProtocol(t *testing.T) {
	manifest := loadFixture(t)
	manifest.Profile.Name = "engine-amd64-avx2"
	manifest.Profile.CorrectnessOnly = false
	manifest.Approval.DedicatedPerformanceAuthorized = true
	manifest.Approval.PerformanceApprovalID = "approval-phase13-engine-amd64"
	err := manifest.Validate()
	if err == nil || !strings.Contains(err.Error(), "accepted isolated five-run") {
		t.Fatalf("error = %v", err)
	}

	manifest.Profile.HostIsolation = true
	manifest.Profile.WarmupSeconds = 120
	manifest.Profile.MeasureSeconds = 600
	manifest.Profile.Repetitions = 5
	manifest.Profile.Concurrency = []int{1, 8, 32}
	if err := manifest.Validate(); err != nil {
		t.Fatalf("accepted performance protocol: %v", err)
	}
}

func loadFixture(t *testing.T) Manifest {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "valid-correctness.json"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest Manifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	return manifest
}
