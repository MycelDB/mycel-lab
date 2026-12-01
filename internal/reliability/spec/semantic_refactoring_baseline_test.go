package spec

import (
	"encoding/json"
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
