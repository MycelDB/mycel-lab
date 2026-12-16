package spec

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestSemanticRefactoringPhase13SDKInteroperabilityFixtureCopies(t *testing.T) {
	labRoot, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	workspace := filepath.Dir(labRoot)
	paths := []string{
		filepath.Join(workspace, "mycel-api", "docs", "semantic-refactoring", "testdata", "phase13_sdk_interoperability_v1.json"),
		filepath.Join(workspace, "mycel-go-sdk", "testdata", "phase13_sdk_interoperability_v1.json"),
		filepath.Join(workspace, "mycel-rust-sdk", "crates", "mycel-sdk", "tests", "testdata", "phase13_sdk_interoperability_v1.json"),
	}
	fixtures := make([][]byte, 0, len(paths))
	for _, path := range paths {
		raw, readErr := os.ReadFile(path)
		if os.IsNotExist(readErr) {
			t.Logf("coordinated SDK source is not present; fixture copy validation deferred: %s", path)
			return
		}
		if readErr != nil {
			t.Fatal(readErr)
		}
		fixtures = append(fixtures, raw)
	}
	for index := 1; index < len(fixtures); index++ {
		if !bytes.Equal(fixtures[0], fixtures[index]) {
			t.Fatalf("SDK interoperability fixture %s differs from canonical API fixture", paths[index])
		}
	}
	digest := sha256.Sum256(fixtures[0])
	if got := hex.EncodeToString(digest[:]); got != "a61c87e19af289aff5c041d222bf3f0de7bc85ab3cd4cdb1925d48a2ded58c5d" {
		t.Fatalf("SDK interoperability fixture sha256=%s", got)
	}
	var fixture struct {
		Contract     string `json:"contract"`
		Continuation struct {
			Token []int `json:"tokenBytes"`
		} `json:"continuation"`
		MaintenanceStorage struct {
			WatchCursor       []int `json:"watchCursorBytes"`
			InventoryDigest   []int `json:"inventoryDigestBytes"`
			PlanDigest        []int `json:"planDigestBytes"`
			ConfirmationToken []int `json:"confirmationTokenBytes"`
			Expected          struct {
				Synthesized bool `json:"evidenceSynthesizedBySdk"`
			} `json:"expected"`
		} `json:"maintenanceStorageEvidence"`
		StructuredError struct {
			GRPCCode int `json:"grpcCode"`
			Expected struct {
				Reason             string `json:"reason"`
				Revision           string `json:"revision"`
				SearchableRevision string `json:"searchableRevision"`
			} `json:"expected"`
		} `json:"structuredError"`
	}
	if err := json.Unmarshal(fixtures[0], &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.Contract != "semantic-refactoring-phase13-sdk-interoperability-v1" || len(fixture.Continuation.Token) < 16 || len(fixture.MaintenanceStorage.WatchCursor) < 8 || len(fixture.MaintenanceStorage.InventoryDigest) != 32 || len(fixture.MaintenanceStorage.PlanDigest) != 32 || len(fixture.MaintenanceStorage.ConfirmationToken) < 8 || fixture.MaintenanceStorage.Expected.Synthesized || fixture.StructuredError.GRPCCode != 8 || fixture.StructuredError.Expected.Reason != "COVERAGE_MEMORY_LIMIT_EXCEEDED" || fixture.StructuredError.Expected.Revision != "9007199254740993" || fixture.StructuredError.Expected.SearchableRevision != "9007199254740992" {
		t.Fatal("SDK interoperability fixture contract drifted")
	}
}
