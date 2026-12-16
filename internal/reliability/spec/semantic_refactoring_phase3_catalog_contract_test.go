package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSemanticRefactoringPhase3CatalogContractFixture(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "contracts", "semantic-refactoring-phase-3-catalog-v1.json")
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read phase 3 catalog contract fixture: %v", err)
	}
	var fixture struct {
		Phase         int    `json:"phase"`
		Tranche       string `json:"tranche"`
		Destructive   bool   `json:"destructive"`
		APIContractID string `json:"apiContractId"`
		Authority     struct {
			Scope                    string `json:"scope"`
			ConsensusGroup           string `json:"consensusGroup"`
			StateMachine             string `json:"stateMachine"`
			LinearizableReads        bool   `json:"linearizableReads"`
			ExternalCallsDuringApply bool   `json:"externalCallsDuringApply"`
		} `json:"authority"`
		StructuralContract struct {
			ComponentFormat                       string `json:"componentFormat"`
			SpaceID                               string `json:"spaceId"`
			EqualDimensionsEstablishCompatibility bool   `json:"equalDimensionsEstablishCompatibility"`
			FingerprintImmutable                  bool   `json:"fingerprintImmutable"`
		} `json:"structuralContract"`
		Lifecycle []string `json:"lifecycle"`
		Claims    struct {
			States                              []string `json:"states"`
			ReservationOrdersAgainstDeprecation bool     `json:"reservationOrdersAgainstDeprecation"`
			PreDeprecationReservationMayBind    bool     `json:"preDeprecationReservationMayBind"`
			PostDeprecationReservationRejected  bool     `json:"postDeprecationReservationRejected"`
			UnresolvedBlocksRetirement          bool     `json:"unresolvedBlocksRetirement"`
			UnacknowledgedBlocksRetirement      bool     `json:"unacknowledgedBlocksRetirement"`
			NonReleasedBlocksDeletion           bool     `json:"nonReleasedBlocksDeletion"`
			AmbiguousReleaseLeaksConservatively bool     `json:"ambiguousReleaseLeaksConservatively"`
		} `json:"claims"`
		Builtins    []string `json:"builtins"`
		Persistence struct {
			Atomic                     bool `json:"atomic"`
			Encrypted                  bool `json:"encrypted"`
			SnapshotAndReplay          bool `json:"snapshotAndReplay"`
			CorruptionFailsClosed      bool `json:"corruptionFailsClosed"`
			DeletedTombstonesPermanent bool `json:"deletedTombstonesPermanent"`
		} `json:"persistence"`
		ForbiddenPhase3Resources []string `json:"forbiddenPhase3Resources"`
	}
	if err := json.Unmarshal(contents, &fixture); err != nil {
		t.Fatalf("decode phase 3 catalog contract fixture: %v", err)
	}
	if fixture.Phase != 3 || fixture.Tranche != "global-embedding-type-catalog" || fixture.Destructive || fixture.APIContractID != "myceldb-semantic-refactoring-2.0" {
		t.Fatal("invalid phase 3 catalog compatibility fixture")
	}
	authority := fixture.Authority
	if authority.Scope != "dbms" || authority.ConsensusGroup != "system" || authority.StateMachine != "embedding.catalog" || !authority.LinearizableReads || authority.ExternalCallsDuringApply {
		t.Fatal("embedding type authority contract drifted")
	}
	structural := fixture.StructuralContract
	if structural.ComponentFormat != "float32" || structural.SpaceID == "" || structural.EqualDimensionsEstablishCompatibility || !structural.FingerprintImmutable {
		t.Fatal("embedding type structural compatibility contract drifted")
	}
	if !reflect.DeepEqual(fixture.Lifecycle, []string{"ACTIVE", "DEPRECATED", "RETIRED", "DELETED"}) {
		t.Fatal("embedding type lifecycle contract drifted")
	}
	claims := fixture.Claims
	if !reflect.DeepEqual(claims.States, []string{"RESERVED", "BOUND", "RELEASED", "UNRESOLVED"}) || !claims.ReservationOrdersAgainstDeprecation || !claims.PreDeprecationReservationMayBind || !claims.PostDeprecationReservationRejected || !claims.UnresolvedBlocksRetirement || !claims.UnacknowledgedBlocksRetirement || !claims.NonReleasedBlocksDeletion || !claims.AmbiguousReleaseLeaksConservatively {
		t.Fatal("embedding type claim fencing contract drifted")
	}
	if len(fixture.Builtins) != 3 {
		t.Fatal("deterministic built-in embedding type contract drifted")
	}
	persistence := fixture.Persistence
	if !persistence.Atomic || !persistence.Encrypted || !persistence.SnapshotAndReplay || !persistence.CorruptionFailsClosed || !persistence.DeletedTombstonesPermanent {
		t.Fatal("embedding type durability contract drifted")
	}
	if !reflect.DeepEqual(fixture.ForbiddenPhase3Resources, []string{"physicalEmbeddingSet", "authoritativeReplacementVector", "physicalRetrievalIndex", "EmbeddingService", "DerivedDataService"}) {
		t.Fatal("phase 3 resource boundary drifted")
	}
}
