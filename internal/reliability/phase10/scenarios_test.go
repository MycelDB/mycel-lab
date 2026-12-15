package phase10

import (
	"reflect"
	"sort"
	"testing"
)

func TestDefinitionsAreDeterministicAndValid(t *testing.T) {
	definitions := Definitions()
	if len(definitions) != 5 {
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
