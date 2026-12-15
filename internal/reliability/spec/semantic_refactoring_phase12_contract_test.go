package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSemanticRefactoringPhase12ObsoleteSurfaceRemovalContractFixture(t *testing.T) {
	contents, err := os.ReadFile(filepath.Join("..", "..", "..", "tests", "reliability", "contracts", "semantic-refactoring-phase-12-obsolete-surface-removal-v1.json"))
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
			Removed, FieldAbsent, Detection, Fence, Replacements, Metadata, Destructive, Prior bool
		} `json:"-"`
		BoundaryRaw struct {
			Removed      bool `json:"removedPublicServicesAbsent"`
			FieldAbsent  bool `json:"domainSemanticModePublicFieldAbsent"`
			Detection    bool `json:"persistedLegacyDetectionRetained"`
			Fence        bool `json:"restoreMigrationFenceRetained"`
			Replacements bool `json:"replacementServicesAvailable"`
			Metadata     bool `json:"compatibilityMetadataAdvanced"`
			Destructive  bool `json:"destructiveQualificationAuthorized"`
			Prior        bool `json:"phase8Through11InvariantsAuthoritative"`
		} `json:"phaseBoundary"`
		Removal struct {
			API, Descriptor, Registration, CLI, GoAliases, RustAliases, Console, LabInvokes bool
		} `json:"-"`
		RemovalRaw struct {
			API          bool `json:"apiDescriptorAbsence"`
			Descriptor   bool `json:"daemonDescriptorAbsence"`
			Registration bool `json:"daemonRegistrationAbsence"`
			CLI          bool `json:"daemonCliAbsence"`
			GoAliases    bool `json:"goSdkCompatibilityAliasesAbsent"`
			RustAliases  bool `json:"rustSdkCompatibilityAliasesAbsent"`
			Console      bool `json:"consoleRouteCommandRoleAbsence"`
			LabInvokes   bool `json:"labPhase12ScenariosInvokeRemovedRpc"`
		} `json:"removalContracts"`
		Replacement struct {
			Retrieval, Query, Profiles, Inference, Maintenance, Storage bool
		} `json:"-"`
		ReplacementRaw struct {
			Retrieval   bool `json:"retrievalServiceAvailable"`
			Query       bool `json:"queryGqlSearchAvailable"`
			Profiles    bool `json:"searchProfilesAvailable"`
			Inference   bool `json:"managedInferenceAvailable"`
			Maintenance bool `json:"retrievalMaintenanceAvailable"`
			Storage     bool `json:"retrievalStorageAvailable"`
		} `json:"replacementContracts"`
		Legacy struct {
			Default, NonDefault, Guidance, Automatic, Destructive bool
		} `json:"-"`
		LegacyRaw struct {
			Default     bool `json:"defaultLegacyModeReadable"`
			NonDefault  bool `json:"nonDefaultLegacyModeFailsBeforeRestore"`
			Guidance    bool `json:"migrationGuidanceRequired"`
			Automatic   bool `json:"unknownStateAutomaticallyChanged"`
			Destructive bool `json:"archiveOrResetExecuted"`
		} `json:"legacyStateContracts"`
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
	expected := []string{"SR-PHASE12-REMOVED-SURFACES-001", "SR-PHASE12-CLIENTS-CONSOLE-001", "SR-PHASE12-LEGACY-FENCE-001"}
	if fixture.Phase != 12 || fixture.Tranche != "obsolete-semantic-search-intelligence-access-surface-removal" || fixture.Destructive || fixture.APIContractID != "myceldb-semantic-refactoring-2.0" || !reflect.DeepEqual(fixture.ScenarioIDs, expected) || len(fixture.Scenarios) != len(expected) {
		t.Fatal("invalid phase 12 identity")
	}
	for index, scenario := range fixture.Scenarios {
		if scenario.ID != expected[index] || scenario.Name == "" || !scenario.NonDestructive || len(scenario.Checks) < 8 {
			t.Fatalf("invalid scenario: %+v", scenario)
		}
	}
	b := fixture.BoundaryRaw
	if !b.Removed || !b.FieldAbsent || !b.Detection || !b.Fence || !b.Replacements || b.Metadata || b.Destructive || !b.Prior {
		t.Fatal("phase 12 boundary drifted")
	}
	r := fixture.RemovalRaw
	if !r.API || !r.Descriptor || !r.Registration || !r.CLI || !r.GoAliases || !r.RustAliases || !r.Console || r.LabInvokes {
		t.Fatal("removal contract drifted")
	}
	replacement := fixture.ReplacementRaw
	if !replacement.Retrieval || !replacement.Query || !replacement.Profiles || !replacement.Inference || !replacement.Maintenance || !replacement.Storage {
		t.Fatal("replacement contract drifted")
	}
	legacy := fixture.LegacyRaw
	if !legacy.Default || !legacy.NonDefault || !legacy.Guidance || legacy.Automatic || legacy.Destructive {
		t.Fatal("legacy-state fence drifted")
	}
	e := fixture.ExecutionRaw
	if e.Driver != "mycel-lab phase12" || !e.Allowlist || !e.Clean || e.Creates || e.Hosted || !e.Sources || !e.Digests || e.Bounded != 256*1024 || !e.Redaction || !e.Paths || !e.Separate || e.Confirmation != "--confirm-destructive" {
		t.Fatal("execution contract drifted")
	}
	if len(fixture.Redaction.Forbidden) < 16 {
		t.Fatal("redaction contract drifted")
	}
}
