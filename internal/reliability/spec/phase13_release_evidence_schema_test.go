package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

func TestPhase13ReleaseEvidenceSchemaAcceptsCanonicalFixture(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	schemaPath := filepath.Join(root, "tests", "reliability", "release-evidence", "v1.schema.json")
	fixturePath := filepath.Join(root, "internal", "reliability", "releaseevidence", "testdata", "valid-correctness.json")

	schema, err := jsonschema.NewCompiler().Compile(schemaPath)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(fixturePath)
	if err != nil {
		t.Fatal(err)
	}
	var fixture any
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	if err := schema.Validate(fixture); err != nil {
		t.Fatal(err)
	}
}
