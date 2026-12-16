package phase12

import (
	"reflect"
	"sort"
	"strings"
	"testing"
)

func TestDefinitionsAreDeterministicAndValid(t *testing.T) {
	definitions := Definitions()
	if len(definitions) != 3 {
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

func TestDefinitionsRemainNonDestructiveAndInvokeNoRemovedRPC(t *testing.T) {
	forbidden := []string{
		"SemanticService/", "SearchService/", "AdminSemanticService/",
		"AdminSemanticMaintenanceService/", "AdminSemanticMigrationService/",
		"AdminLexicalMaintenanceService/", "AdminIntelligenceAccess",
	}
	for _, definition := range Definitions() {
		for _, step := range definition.Steps {
			for _, arg := range step.Args {
				if arg == "--confirm-destructive" {
					t.Fatalf("non-destructive scenario %s contains destructive confirmation", definition.ID)
				}
				for _, removed := range forbidden {
					if strings.Contains(arg, removed) {
						t.Fatalf("scenario %s step %s invokes removed RPC surface %q", definition.ID, step.ID, removed)
					}
				}
			}
		}
	}
}
