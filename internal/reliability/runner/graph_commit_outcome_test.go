package runner

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/MycelDB/mycel-lab/internal/reliability/actors"
	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/catalog"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	"github.com/MycelDB/mycel-lab/internal/reliability/releasebundle"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
)

func resolveCommitOutcomeFixture(t *testing.T, name string) spec.ResolvedScenario {
	t.Helper()
	root := filepath.Join("..", "..", "..", "tests", "reliability")
	resolved, err := catalog.ResolveScenarioFile(filepath.Join(root, "scenarios", name, name+".yaml"), catalog.ResolveOptions{
		ProfileDirs: []string{filepath.Join(root, "cluster-profiles"), filepath.Join(root, "actor-profiles")}, ProviderDryRun: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	return resolved
}

func TestCommitOutcomeScenarioIsOptInAndUsesCanonicalWorkload(t *testing.T) {
	diagnostic := resolveCommitOutcomeFixture(t, graphCommitOutcomeScenario)
	canonical := resolveCommitOutcomeFixture(t, "k3d-cluster-validation")
	if !selectsGraphCommitOutcome(diagnostic) || selectsGraphCommitOutcome(canonical) || !hermeticCandidateScenario(graphCommitOutcomeScenario) {
		t.Fatal("outcome must be opt-in and require a hermetic bundle for live runs")
	}
	if err := validateGraphCommitOutcomeScenario(diagnostic, Options{DryRun: true}); err != nil {
		t.Fatal(err)
	}
	for _, opts := range []Options{
		{releaseCandidateGate: true},
		{SuiteSourcePath: "not-a-standalone-scenario"},
		{EnvironmentOverride: &spec.EnvironmentSpec{Driver: "compose"}},
		{ReleaseBundle: &releasebundle.Bundle{Scenarios: []releasebundle.ScenarioBinding{{Name: graphCommitOutcomeScenario}},
			Lifecycle: &releasebundle.LifecycleBinding{Phase: releasebundle.LifecyclePhaseProtectedAcceptance, CandidateNumbering: releasebundle.CandidateNumberingNumbered}}},
	} {
		if err := validateGraphCommitOutcomeScenario(diagnostic, opts); err == nil {
			t.Fatal("unsafe diagnostic options admitted")
		}
	}
	if result, err := RunScenario(context.Background(), diagnostic, Options{ArtifactRoot: t.TempDir(), ConfirmDestructive: true}); err == nil ||
		!strings.Contains(err.Error(), "requires a hermetic release execution bundle") || result.Status != RunFailed {
		t.Fatalf("live diagnostic without a bundle was not refused: status=%v, err=%v", result.Status, err)
	}
	diagnostic.Metadata, diagnostic.Environment = canonical.Metadata, canonical.Environment
	delete(diagnostic.Artifacts, graphCommitOutcomeArtifact)
	if !reflect.DeepEqual(diagnostic, canonical) {
		t.Fatal("diagnostic differs from the canonical workload beyond metadata, environment and the diagnostic artifact")
	}
	canonical.Artifacts[graphCommitOutcomeArtifact] = true
	if err := validateGraphCommitOutcomeScenario(canonical, Options{DryRun: true}); err == nil {
		t.Fatal("cannot enable outcome in the canonical release case")
	}
}

func TestCommitOutcomeEvidenceDoesNotRewriteStrictVerdict(t *testing.T) {
	ctx := context.Background()
	sink, err := artifacts.NewSink(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	recorder := &runRecorder{unresolvedGraphCommits: 1}
	assertions := map[string]any{"final": map[string]any{"requireNoUnresolvedGraphCommits": true}}
	verdictErr := writeFinalOracleReport(ctx, sink, recorder, provision.ScenarioResources{}, assertions, true)
	if verdictErr == nil || !finalOracleRecorded(verdictErr) || finalOracleRecorded(errors.New("could not persist final oracle")) {
		t.Fatalf("wrong verdict classification: %v", verdictErr)
	}
	oraclePath := filepath.Join(sink.Root(), "oracle", "final-report.json")
	original, err := os.ReadFile(oraclePath)
	if err != nil || !bytes.Contains(original, []byte(`"unresolvedGraphCommits": 1`)) {
		t.Fatalf("strict verdict not written: %v", err)
	}
	observeGraphCommitOutcome(ctx, sink, &actors.GraphCommitOutcomeEvidence{}, provision.ScenarioResources{}, nil)
	evidence, err := os.ReadFile(filepath.Join(sink.Root(), "diagnostics", "graph-commit-outcome.json"))
	if err != nil || !bytes.Contains(evidence, []byte(`"status": "not-observed"`)) {
		t.Fatalf("absent ambiguity was not reported: %v", err)
	}
	after, err := os.ReadFile(oraclePath)
	if err != nil || !bytes.Equal(after, original) || recorder.unresolvedGraphCommits != 1 {
		t.Fatalf("the diagnostic modified the strict verdict: %v", err)
	}
}
