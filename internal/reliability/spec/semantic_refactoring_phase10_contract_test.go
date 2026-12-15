package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSemanticRefactoringPhase10SearchProfileContractFixture(t *testing.T) {
	contents, err := os.ReadFile(filepath.Join("..", "..", "..", "tests", "reliability", "contracts", "semantic-refactoring-phase-10-search-profiles-v1.json"))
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
			Profiles, Composed, Fusion, Graph, GQL, ManagedReplacement, ANN, Destructive, Prior bool
		} `json:"-"`
		BoundaryRaw struct {
			Profiles           bool `json:"searchProfilesIncluded"`
			Composed           bool `json:"composedRetrievalIncluded"`
			Fusion             bool `json:"weightedReciprocalRankFusionIncluded"`
			Graph              bool `json:"graphAssistedRetrievalIncluded"`
			GQL                bool `json:"gqlProfileSearchIncluded"`
			ManagedReplacement bool `json:"managedInferenceReplacementIncluded"`
			ANN                bool `json:"annProductionWorkReopened"`
			Destructive        bool `json:"destructiveQualificationAuthorized"`
			Prior              bool `json:"phase8And9InvariantsAuthoritative"`
		} `json:"phaseBoundary"`
		Profile struct {
			Immutable, Dependencies, Validation, SchemaAuthority, PhysicalOutsideApply, Activation, DeleteFail, LimitsLower, ZeroUnbounded bool
			Paths, Depth, RRF                                                                                                              int
		} `json:"-"`
		ProfileRaw struct {
			Immutable            bool `json:"immutableVersions"`
			Dependencies         bool `json:"dependenciesFingerprintPinned"`
			Validation           bool `json:"validationPlansBoundToRevisionEtagAndDigest"`
			SchemaAuthority      bool `json:"domainSchemaTransactionsAuthoritative"`
			PhysicalOutsideApply bool `json:"physicalIndexWorkOutsideRaftApply"`
			Activation           bool `json:"activationExplicit"`
			DeleteFail           bool `json:"referencedOrActiveDeletionFailsClosed"`
			LimitsLower          bool `json:"callerLimitsOnlyLower"`
			ZeroUnbounded        bool `json:"zeroMeansUnbounded"`
			Paths                int  `json:"maximumRetrievalPaths"`
			Depth                int  `json:"maximumTraversalDepth"`
			RRF                  int  `json:"defaultReciprocalRankConstant"`
		} `json:"profileContracts"`
		Execution struct {
			VectorFamily                                                                                                                          string `json:"vectorProductionFamily"`
			Auto                                                                                                                                  string `json:"autoVectorResolution"`
			Approximate, Revision, Security, ReadWrite, Explain, Constraints, Discovery, Inherits, Project, MaxScore, Ties, Degradation, Required bool
		} `json:"-"`
		ExecutionRaw struct {
			VectorFamily string `json:"vectorProductionFamily"`
			Auto         string `json:"autoVectorResolution"`
			Approximate  bool   `json:"approximateAccepted"`
			Revision     bool   `json:"oneDataRevision"`
			Security     bool   `json:"oneSecurityContext"`
			ReadWrite    bool   `json:"readWriteExecutionRejectsBeforeWork"`
			Explain      bool   `json:"explainSideEffectFree"`
			Constraints  bool   `json:"graphConstraintsMandatory"`
			Discovery    bool   `json:"discoveryMayAddCandidates"`
			Inherits     bool   `json:"expansionInheritsSourceScore"`
			Project      bool   `json:"projectionAndDedupBeforeFusion"`
			MaxScore     bool   `json:"semanticDuplicateKeepsMaximumScore"`
			Ties         bool   `json:"deterministicWeightedRrfTies"`
			Degradation  bool   `json:"optionalDegradationRequiresDoubleOptIn"`
			Required     bool   `json:"requiredPathFailureFailsExecution"`
		} `json:"executionContracts"`
		Cursor struct {
			Identity, Values, Local, Bounded, Bound, Recheck, Rerun bool
		} `json:"-"`
		CursorRaw struct {
			Identity bool `json:"profileIdentityPinsVersionFingerprintDependencies"`
			Values   bool `json:"cacheRetainsRuntimeValues"`
			Local    bool `json:"cursorDaemonLocal"`
			Bounded  bool `json:"cursorBounded"`
			Bound    bool `json:"cursorBindsSnapshotProfilePrincipalAuthSession"`
			Recheck  bool `json:"continuationRechecksCurrentSecurity"`
			Rerun    bool `json:"continuationRerunsCandidateOrProviderWork"`
		} `json:"cacheAndCursorContracts"`
		Clients    struct{ Go, Rust, Console, Confirm, Durable bool } `json:"-"`
		ClientsRaw struct {
			Go      bool `json:"goProfileAndComposedSupport"`
			Rust    bool `json:"rustProfileAndComposedSupport"`
			Console bool `json:"consoleProfileExecutionAndLifecycle"`
			Confirm bool `json:"consoleMutationsRequireExplicitConfirmation"`
			Durable bool `json:"rawRuntimeValuesInDurableConsoleState"`
		} `json:"clientContracts"`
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
	expected := []string{"SR-PROFILE-CATALOG-001", "SR-PROFILE-EXECUTION-001", "SR-PROFILE-CLIENTS-001", "SR-PROFILE-RESILIENCE-001", "SR-PROFILE-QUALIFICATION-001"}
	if fixture.Phase != 10 || fixture.Tranche != "immutable-search-profiles-composed-hybrid-graph-gql-and-clients" || fixture.Destructive || fixture.APIContractID != "myceldb-semantic-refactoring-2.0" || !reflect.DeepEqual(fixture.ScenarioIDs, expected) || len(fixture.Scenarios) != len(expected) {
		t.Fatal("invalid phase 10 identity")
	}
	for index, scenario := range fixture.Scenarios {
		if scenario.ID != expected[index] || scenario.Name == "" || !scenario.NonDestructive || len(scenario.Checks) < 6 {
			t.Fatalf("invalid scenario: %+v", scenario)
		}
	}
	b := fixture.BoundaryRaw
	if !b.Profiles || !b.Composed || !b.Fusion || !b.Graph || !b.GQL || b.ManagedReplacement || b.ANN || b.Destructive || !b.Prior {
		t.Fatal("phase 10 boundary drifted")
	}
	p := fixture.ProfileRaw
	if !p.Immutable || !p.Dependencies || !p.Validation || !p.SchemaAuthority || !p.PhysicalOutsideApply || !p.Activation || !p.DeleteFail || !p.LimitsLower || p.ZeroUnbounded || p.Paths != 32 || p.Depth != 32 || p.RRF != 60 {
		t.Fatal("profile contract drifted")
	}
	e := fixture.ExecutionRaw
	if e.VectorFamily != "FLAT_EXACT" || e.Auto != "EXACT" || e.Approximate || !e.Revision || !e.Security || !e.ReadWrite || !e.Explain || !e.Constraints || !e.Discovery || e.Inherits || !e.Project || !e.MaxScore || !e.Ties || !e.Degradation || !e.Required {
		t.Fatal("execution contract drifted")
	}
	c := fixture.CursorRaw
	if !c.Identity || c.Values || !c.Local || !c.Bounded || !c.Bound || !c.Recheck || c.Rerun {
		t.Fatal("cache/cursor contract drifted")
	}
	clients := fixture.ClientsRaw
	if !clients.Go || !clients.Rust || !clients.Console || !clients.Confirm || clients.Durable || len(fixture.Redaction.Forbidden) < 12 {
		t.Fatal("client/redaction contract drifted")
	}
}
