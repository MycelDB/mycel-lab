package spec

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestSemanticRefactoringPhase0BaselineManifest(t *testing.T) {
	root := semanticRefactoringBaselineRoot(t)
	schema := compileSemanticSchema(t, filepath.Join(root, "semantic-refactoring-phase-0-v1.schema.json"))
	instance := readJSONValue(t, filepath.Join(root, "semantic-refactoring-phase-0-v1.json"))
	if err := schema.Validate(instance); err != nil {
		t.Fatalf("validate phase 0 baseline: %v", err)
	}

	manifest, ok := instance.(map[string]any)
	if !ok {
		t.Fatal("baseline root is not an object")
	}
	sources, ok := manifest["sources"].([]any)
	if !ok {
		t.Fatal("baseline sources are not an array")
	}
	wantRepositories := map[string]bool{
		"MycelDB/mycel-api":      true,
		"MycelDB/mycel":          true,
		"MycelDB/mycel-go-sdk":   true,
		"MycelDB/mycel-rust-sdk": true,
		"MycelDB/mycel-console":  true,
		"MycelDB/mycel-lab":      true,
	}
	seen := make(map[string]bool, len(sources))
	for _, raw := range sources {
		source, ok := raw.(map[string]any)
		if !ok {
			t.Fatal("baseline source is not an object")
		}
		repository, _ := source["repository"].(string)
		if !wantRepositories[repository] {
			t.Fatalf("unexpected baseline repository %q", repository)
		}
		if seen[repository] {
			t.Fatalf("duplicate baseline repository %q", repository)
		}
		seen[repository] = true
	}
	if len(seen) != len(wantRepositories) {
		t.Fatalf("baseline repositories = %d, want %d", len(seen), len(wantRepositories))
	}
}

func TestSemanticRefactoringPhase0OperationalDryRunManifest(t *testing.T) {
	root := semanticRefactoringBaselineRoot(t)
	schema := compileSemanticSchema(t, filepath.Join(root, "semantic-refactoring-phase-0-operational-dry-run-v1.schema.json"))
	instance := readJSONValue(t, filepath.Join(root, "semantic-refactoring-phase-0-operational-dry-run-v1.json"))
	if err := schema.Validate(instance); err != nil {
		t.Fatalf("validate operational dry-run baseline: %v", err)
	}
	manifest := instance.(map[string]any)
	if manifest["qualification"] != false || manifest["environmentMutated"] != false || manifest["daemonStarted"] != false {
		t.Fatal("operational dry-run must not claim execution or qualification")
	}
	scenarios := manifest["scenarios"].([]any)
	if len(scenarios) != 10 {
		t.Fatalf("operational dry-run scenarios = %d, want 10", len(scenarios))
	}
	seen := make(map[string]bool, len(scenarios))
	for _, raw := range scenarios {
		scenario := raw.(map[string]any)
		name := scenario["scenario"].(string)
		if seen[name] {
			t.Fatalf("duplicate operational dry-run scenario %q", name)
		}
		seen[name] = true
	}
}

func TestSemanticRefactoringPhase0OperationalExecutionManifest(t *testing.T) {
	root := semanticRefactoringBaselineRoot(t)
	schema := compileSemanticSchema(t, filepath.Join(root, "semantic-refactoring-phase-0-operational-execution-v1.schema.json"))
	instance := readJSONValue(t, filepath.Join(root, "semantic-refactoring-phase-0-operational-execution-v1.json"))
	if err := schema.Validate(instance); err != nil {
		t.Fatalf("validate operational execution baseline: %v", err)
	}
	manifest := instance.(map[string]any)
	if manifest["qualification"] != false || manifest["releaseLatencyClaim"] != false || manifest["phase0ExitRecommendation"] != "approved" {
		t.Fatal("operational execution baseline makes an invalid qualification, latency, or exit claim")
	}
	scenarios := manifest["scenarios"].([]any)
	if len(scenarios) != 10 {
		t.Fatalf("operational execution scenarios = %d, want 10", len(scenarios))
	}
	wantEvidence := map[string]int{
		"P0-OPS-RECOVERY-001": 3,
		"P0-OPS-SCALING-001":  2,
		"P0-OPS-RESTART-001":  1,
		"P0-OPS-FAILOVER-001": 3,
		"P0-OPS-BACKUP-001":   1,
	}
	seenScenarios := make(map[string]bool, len(scenarios))
	seenEvidence := make(map[string]int, len(wantEvidence))
	labRoot := filepath.Clean(filepath.Join(root, "..", "..", ".."))
	for _, raw := range scenarios {
		scenario := raw.(map[string]any)
		name := scenario["scenario"].(string)
		if seenScenarios[name] {
			t.Fatalf("duplicate operational execution scenario %q", name)
		}
		seenScenarios[name] = true
		seenEvidence[scenario["evidenceId"].(string)]++
		if name == "compose-semantic-search-scaling-indexed" || name == "compose-semantic-search-scaling-graph-only" {
			if scenario["runStatus"] != "failed" || scenario["operationalOutcome"] != "baseline-recorded-with-findings" {
				t.Fatalf("scaling scenario %q did not preserve its recorded findings", name)
			}
		} else if scenario["runStatus"] != "passed" || scenario["operationalOutcome"] != "passed" {
			t.Fatalf("scenario %q is not recorded as passed", name)
		}
		for _, fileRaw := range scenario["evidenceFiles"].([]any) {
			file := fileRaw.(map[string]any)
			path := filepath.Join(labRoot, filepath.FromSlash(file["path"].(string)))
			contents, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read evidence file %s: %v", path, err)
			}
			if got, want := fmt.Sprintf("%x", sha256.Sum256(contents)), file["sha256"].(string); got != want {
				t.Fatalf("evidence file %s sha256=%s, want %s", path, got, want)
			}
		}
	}
	for evidenceID, want := range wantEvidence {
		if got := seenEvidence[evidenceID]; got != want {
			t.Fatalf("evidence %s scenario count=%d, want %d", evidenceID, got, want)
		}
	}
	backup := readJSONValue(t, filepath.Join(root, "semantic-refactoring-phase-0-operational-execution-v1", "k3d-system-backup-restore", "backup-restore-evidence.json")).(map[string]any)
	if backup["allPvcUidsReplaced"] != true || backup["fixtureProved"] != true || backup["verifiedPods"] != float64(3) {
		t.Fatal("backup/restore evidence does not prove fresh-PVC replacement and restored fixture verification")
	}
}

func TestSemanticRefactoringPhase0BaselineRejectsFloatingOrDirtySources(t *testing.T) {
	root := semanticRefactoringBaselineRoot(t)
	schema := compileSemanticSchema(t, filepath.Join(root, "semantic-refactoring-phase-0-v1.schema.json"))
	base := readJSONValue(t, filepath.Join(root, "semantic-refactoring-phase-0-v1.json"))

	cases := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{
			name: "floating revision",
			mutate: func(manifest map[string]any) {
				firstBaselineSource(t, manifest)["revision"] = "develop"
			},
		},
		{
			name: "missing tree",
			mutate: func(manifest map[string]any) {
				delete(firstBaselineSource(t, manifest), "tree")
			},
		},
		{
			name: "dirty source",
			mutate: func(manifest map[string]any) {
				firstBaselineSource(t, manifest)["dirty"] = true
			},
		},
		{
			name: "floating image",
			mutate: func(manifest map[string]any) {
				manifest["images"] = []any{map[string]any{"name": "myceldb/mycel:latest"}}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			manifest := cloneBaselineValue(t, base).(map[string]any)
			tc.mutate(manifest)
			if err := schema.Validate(manifest); err == nil {
				t.Fatal("invalid baseline unexpectedly validated")
			}
		})
	}
}

func semanticRefactoringBaselineRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", "..", "tests", "reliability", "baselines"))
	if err != nil {
		t.Fatalf("resolve semantic refactoring baseline root: %v", err)
	}
	return root
}

func firstBaselineSource(t *testing.T, manifest map[string]any) map[string]any {
	t.Helper()
	sources, ok := manifest["sources"].([]any)
	if !ok || len(sources) == 0 {
		t.Fatal("baseline sources are absent")
	}
	source, ok := sources[0].(map[string]any)
	if !ok {
		t.Fatal("first baseline source is not an object")
	}
	return source
}

func cloneBaselineValue(t *testing.T, value any) any {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encode baseline clone: %v", err)
	}
	var clone any
	if err := json.Unmarshal(data, &clone); err != nil {
		t.Fatalf("decode baseline clone: %v", err)
	}
	return clone
}
