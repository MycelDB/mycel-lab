package phase13

import (
	"reflect"
	"sort"
	"strings"
	"testing"
)

func TestDefinitionsAreDeterministicAndValid(t *testing.T) {
	definitions := Definitions()
	if len(definitions) != 4 {
		t.Fatalf("definition count = %d", len(definitions))
	}
	ids := make([]string, 0, len(definitions))
	for _, definition := range definitions {
		if err := validateDefinition(definition); err != nil {
			t.Fatalf("%s: %v", definition.ID, err)
		}
		ids = append(ids, definition.ID)
	}
	sorted := append([]string(nil), ids...)
	sort.Strings(sorted)
	if !reflect.DeepEqual(DefinitionIDs(), sorted) {
		t.Fatalf("definition IDs = %v, want %v", DefinitionIDs(), sorted)
	}
}

func TestEveryScenarioBindsAllSixCoordinatedRepositories(t *testing.T) {
	for _, definition := range Definitions() {
		repositories := scenarioRepositories(definition)
		if len(repositories) != 6 {
			t.Fatalf("scenario %s repositories = %v", definition.ID, repositories)
		}
		for repository := range repositoryDirectories {
			index := sort.SearchStrings(repositories, repository)
			if index == len(repositories) || repositories[index] != repository {
				t.Fatalf("scenario %s does not bind %s: %v", definition.ID, repository, repositories)
			}
		}
	}
}

func TestDefinitionsRemainNonDestructiveAndMakeNoPerformanceOrReleaseClaim(t *testing.T) {
	forbidden := []string{
		"--confirm-destructive", "docker", "compose", "k3d", "kubectl", "helm",
		"release publish", "npm publish", "cargo publish", "goreleaser",
		"Benchmark", "-bench", "million-vector", "hnsw", "vamana", "ivf",
	}
	for _, definition := range Definitions() {
		if !strings.HasPrefix(definition.ID, "SR-PHASE13-") {
			t.Fatalf("scenario %s is not a Phase 13 replacement scenario", definition.ID)
		}
		for _, step := range definition.Steps {
			command := step.Command + " " + strings.Join(step.Args, " ")
			lower := strings.ToLower(command)
			for _, token := range forbidden {
				if strings.Contains(lower, strings.ToLower(token)) {
					t.Fatalf("scenario %s step %s contains forbidden execution or claim token %q", definition.ID, step.ID, token)
				}
			}
		}
	}
}
