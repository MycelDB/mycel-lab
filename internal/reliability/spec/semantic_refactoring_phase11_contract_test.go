package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSemanticRefactoringPhase11ManagedGenerationStorageContractFixture(t *testing.T) {
	contents, err := os.ReadFile(filepath.Join("..", "..", "..", "tests", "reliability", "contracts", "semantic-refactoring-phase-11-managed-generation-storage-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Phase         int      `json:"phase"`
		Tranche       string   `json:"tranche"`
		Destructive   bool     `json:"destructive"`
		APIContractID string   `json:"apiContractId"`
		ScenarioIDs   []string `json:"scenarioIds"`
		Boundary      struct {
			Managed, External, Maintenance, Storage, DerivedOwner, Reset, Destructive, ANN, Prior bool
		} `json:"-"`
		BoundaryRaw struct {
			Managed      bool `json:"managedGenerationReplacementIncluded"`
			External     bool `json:"externalGenerationIncluded"`
			Maintenance  bool `json:"retrievalMaintenanceReplacementIncluded"`
			Storage      bool `json:"retrievalStorageInspectionAndPlanningIncluded"`
			DerivedOwner bool `json:"qualifiedDerivedRebuildOwnerIncluded"`
			Reset        bool `json:"authoritativeResetProductionQualified"`
			Destructive  bool `json:"destructiveQualificationAuthorized"`
			ANN          bool `json:"annProductionWorkReopened"`
			Prior        bool `json:"phase8Through10InvariantsAuthoritative"`
		} `json:"phaseBoundary"`
		Generation struct {
			Modes                                               []string `json:"generationModes"`
			First, Prepared, Query, Stored, Provider, Principal bool
			Fenced, Previous                                    bool
		} `json:"-"`
		GenerationRaw struct {
			Modes     []string `json:"generationModes"`
			First     bool     `json:"eitherFirstValidPublicationWins"`
			Prepared  bool     `json:"preparedWorkBlocksValidPublication"`
			Query     bool     `json:"queryEmbeddingsSynchronousEphemeral"`
			Stored    bool     `json:"storedGenerationAsynchronousDurable"`
			Provider  bool     `json:"providerWorkInsideRaftApply"`
			Principal bool     `json:"managedServicePrincipalExplicit"`
			Fenced    bool     `json:"providerAttemptAndBudgetFenced"`
			Previous  bool     `json:"failedGenerationPreservesPreviousPublication"`
		} `json:"generationContracts"`
		StorageRaw struct {
			ReadOnly, Paths, Vectors, ProviderBodies, Digest, Plan, Apply, Stale, Automatic, Owner, Archive, Reset bool
		} `json:"-"`
		Storage struct {
			ReadOnly       bool `json:"inspectionReadOnly"`
			Paths          bool `json:"absolutePathsExposed"`
			Vectors        bool `json:"rawVectorsExposed"`
			ProviderBodies bool `json:"providerBodiesExposed"`
			Digest         bool `json:"inventoryDigestCompleteAndDeterministic"`
			Plan           bool `json:"plansBindScopeActionRevisionInventoryItemsConsequencesRequirementsExpiry"`
			Apply          bool `json:"applyRequiresOpaqueConfirmationAndIdempotency"`
			Stale          bool `json:"stalePlansRejected"`
			Automatic      bool `json:"unknownOrAmbiguousStateAutomaticallyChanged"`
			Owner          bool `json:"derivedRebuildUsesSubsystemOwner"`
			Archive        bool `json:"archiveAmbiguousLegacyApplicable"`
			Reset          bool `json:"resetAuthoritativeEmbeddingsApplicable"`
		} `json:"storageContracts"`
		Execution struct {
			Driver, Confirmation                                                            string
			Allowlist, Clean, Creates, Hosted, Sources, Digests, Redaction, Paths, Separate bool
			Bounded                                                                         int
		} `json:"-"`
		ExecutionRaw struct {
			Driver       string `json:"driver"`
			Allowlist    bool   `json:"allowlistedCommandsOnly"`
			Clean        bool   `json:"requireCleanSupported"`
			Creates      bool   `json:"createsClusterEnvironment"`
			Hosted       bool   `json:"usesHostedProviderCredentials"`
			Sources      bool   `json:"recordsSourceRevisions"`
			Digests      bool   `json:"recordsOutputDigests"`
			Bounded      int    `json:"boundedOutputBytes"`
			Redaction    bool   `json:"redactionFailsClosed"`
			Paths        bool   `json:"redactsWorkspacePaths"`
			Separate     bool   `json:"destructiveSeparateApproval"`
			Confirmation string `json:"destructiveConfirmationFlag"`
		} `json:"executionContract"`
		Clients struct {
			Go, Rust, Console, ConsoleGeneration, ConsoleReconnect, Durable, Synthesize, LeavesTauri, Ack, Errors bool
		} `json:"-"`
		ClientsRaw struct {
			Go                bool `json:"goRetrievalStorageSupport"`
			Rust              bool `json:"rustRetrievalStorageSupport"`
			Console           bool `json:"consoleRetrievalStorageSupport"`
			ConsoleGeneration bool `json:"consoleManagedGenerationOperationsSupport"`
			ConsoleReconnect  bool `json:"consoleMaintenanceReconnectCancelSupport"`
			Durable           bool `json:"maintenanceOperationStateRestartDurable"`
			Synthesize        bool `json:"opaquePlanEvidenceSynthesizedByClients"`
			LeavesTauri       bool `json:"consolePlanEvidenceLeavesTauri"`
			Ack               bool `json:"explicitBackupAndExternalDataAcknowledgements"`
			Errors            bool `json:"typedStorageCompatibilityErrors"`
		} `json:"clientContracts"`
		Approval []struct {
			ID                         string `json:"id"`
			RequiresConfirmDestructive bool   `json:"requiresConfirmDestructive"`
			Authorized                 bool   `json:"authorized"`
		} `json:"approvalBoundScenarios"`
		Scenarios []struct {
			ID             string   `json:"id"`
			Name           string   `json:"name"`
			NonDestructive bool     `json:"nonDestructive"`
			Checks         []string `json:"checks"`
		} `json:"contractScenarios"`
		Redaction struct {
			Forbidden []string `json:"forbiddenArtifactKeys"`
		} `json:"redaction"`
	}
	if err := json.Unmarshal(contents, &fixture); err != nil {
		t.Fatal(err)
	}
	expected := []string{"SR-GENERATION-AUTHORITY-001", "SR-STORAGE-GUARDS-001", "SR-MAINTENANCE-OPS-001", "SR-PHASE11-CLIENTS-001", "SR-PHASE11-QUALIFICATION-001"}
	if fixture.Phase != 11 || fixture.Tranche != "managed-generation-replacement-maintenance-and-guarded-retrieval-storage" || fixture.Destructive || fixture.APIContractID != "myceldb-semantic-refactoring-2.0" || !reflect.DeepEqual(fixture.ScenarioIDs, expected) || len(fixture.Scenarios) != len(expected) {
		t.Fatal("invalid phase 11 identity")
	}
	for index, scenario := range fixture.Scenarios {
		if scenario.ID != expected[index] || scenario.Name == "" || !scenario.NonDestructive || len(scenario.Checks) < 8 {
			t.Fatalf("invalid scenario: %+v", scenario)
		}
	}
	b := fixture.BoundaryRaw
	if !b.Managed || !b.External || !b.Maintenance || !b.Storage || !b.DerivedOwner || b.Reset || b.Destructive || b.ANN || !b.Prior {
		t.Fatal("phase 11 boundary drifted")
	}
	g := fixture.GenerationRaw
	if !reflect.DeepEqual(g.Modes, []string{"MYCEL_MANAGED", "EXTERNAL", "EITHER"}) || !g.First || g.Prepared || !g.Query || !g.Stored || g.Provider || !g.Principal || !g.Fenced || !g.Previous {
		t.Fatal("generation contract drifted")
	}
	s := fixture.Storage
	if !s.ReadOnly || s.Paths || s.Vectors || s.ProviderBodies || !s.Digest || !s.Plan || !s.Apply || !s.Stale || s.Automatic || !s.Owner || s.Archive || s.Reset {
		t.Fatal("storage contract drifted")
	}
	e := fixture.ExecutionRaw
	if e.Driver != "mycel-lab phase11" || !e.Allowlist || !e.Clean || e.Creates || e.Hosted || !e.Sources || !e.Digests || e.Bounded != 256*1024 || !e.Redaction || !e.Paths || !e.Separate || e.Confirmation != "--confirm-destructive" {
		t.Fatal("execution contract drifted")
	}
	clients := fixture.ClientsRaw
	if !clients.Go || !clients.Rust || !clients.Console || !clients.ConsoleGeneration || !clients.ConsoleReconnect || !clients.Durable || clients.Synthesize || clients.LeavesTauri || !clients.Ack || !clients.Errors {
		t.Fatal("client contract drifted")
	}
	if len(fixture.Approval) != 4 || len(fixture.Redaction.Forbidden) < 16 {
		t.Fatal("approval or redaction contract drifted")
	}
	for _, scenario := range fixture.Approval {
		if scenario.ID == "" || !scenario.RequiresConfirmDestructive || scenario.Authorized {
			t.Fatalf("unsafe approval scenario: %+v", scenario)
		}
	}
}
