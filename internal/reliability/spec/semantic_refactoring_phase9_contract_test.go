package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSemanticRefactoringPhase9SharedRetrievalContractFixture(t *testing.T) {
	contents, err := os.ReadFile(filepath.Join("..", "..", "..", "tests", "reliability", "contracts", "semantic-refactoring-phase-9-shared-retrieval-v1.json"))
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
			TypedSearch        bool `json:"typedGqlSearchIncluded"`
			SharedTracker      bool `json:"sharedQueryTrackerIncluded"`
			TypedValues        bool `json:"typedScoreRankEvidenceIncluded"`
			Cache              bool `json:"planTemplateCacheIncluded"`
			Cursors            bool `json:"unifiedRetrievalCursorsIncluded"`
			VersionPinned      bool `json:"immutableVersionPinnedBeforeCache"`
			ReadWriteExecution bool `json:"readWriteRetrievalExecutionAllowed"`
			Profiles           bool `json:"searchProfilesIncluded"`
			Hybrid             bool `json:"replacementHybridFusionIncluded"`
			GraphAssist        bool `json:"graphAssistedRetrievalIncluded"`
			ManagedReplacement bool `json:"managedInferenceReplacementIncluded"`
			ANN                bool `json:"annProductionWorkReopened"`
			Destructive        bool `json:"destructiveQualificationAuthorized"`
		} `json:"phaseBoundary"`
		Query struct {
			Planner         string `json:"plannerVersion"`
			Extension       string `json:"gqlRetrievalExtensionVersion"`
			ResourcePolicy  string `json:"resourcePolicyVersion"`
			SearchPaths     int    `json:"maximumSearchPathsPerStatement"`
			DefaultDeadline int    `json:"defaultExecutionDeadlineSeconds"`
			MaxDeadline     int    `json:"maximumExecutionDeadlineSeconds"`
			LimitsLower     bool   `json:"callerLimitsOnlyLower"`
			ZeroUnbounded   bool   `json:"zeroMeansUnbounded"`
			Explain         bool   `json:"explainSideEffectFree"`
			RWExplain       bool   `json:"readWriteExplainReportsPrecondition"`
			RWReject        bool   `json:"readWriteExecutionRejectsBeforeWork"`
		} `json:"queryContracts"`
		Retrieval struct {
			VectorFamily string `json:"vectorProductionFamily"`
			Auto         string `json:"autoVectorResolution"`
			Lexical      bool   `json:"lexicalExactBm25Bm25f"`
			Ordering     bool   `json:"stableRankThenEntityOrdering"`
			Context      bool   `json:"candidateContextsBindSnapshotAndSecurity"`
			Mismatch     bool   `json:"incompatibleCandidateContextsFailClosed"`
			Security     bool   `json:"currentSecurityRecheckedBeforePublication"`
			VectorBytes  bool   `json:"typedVectorPreservesCanonicalFloat32Le"`
		} `json:"retrievalContracts"`
		Cache struct {
			Entries  int    `json:"maximumDefaultEntries"`
			Bytes    uint64 `json:"maximumDefaultRetainedBytes"`
			Idle     int    `json:"idleExpiryMinutes"`
			Values   bool   `json:"cacheRetainsQueryOrVectorValues"`
			Provider bool   `json:"cacheRetainsCredentialsOrProviderOutput"`
			Literals bool   `json:"scalarLiteralsAutoParameterized"`
			Cursor   bool   `json:"cursorBindsPlanSnapshotPrincipalAuthSession"`
			Reinvoke bool   `json:"naturalLanguageContinuationReinvokesProvider"`
			Bounded  bool   `json:"retainedContinuationBounded"`
		} `json:"cacheAndCursorContracts"`
		Clients struct {
			Go       bool `json:"goTypedParametersLimitsResultsExplain"`
			Rust     bool `json:"rustTypedParametersLimitsResultsExplain"`
			Console  bool `json:"consoleTypedParametersLimitsResultsExplain"`
			ReadOnly bool `json:"consoleRetrievalDefaultsReadOnly"`
			Raw      bool `json:"rawQueryOrVectorInEvidence"`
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
	expected := []string{"SR-SHARED-QUERY-CORE-001", "SR-GQL-SEARCH-001", "SR-QUERY-CLIENTS-001", "SR-SHARED-RETRIEVAL-QUALIFICATION-001"}
	if fixture.Phase != 9 || fixture.Tranche != "shared-retrieval-planning-execution-gql-cache-cursors-and-clients" || fixture.Destructive || fixture.APIContractID != "myceldb-semantic-refactoring-2.0" || !reflect.DeepEqual(fixture.ScenarioIDs, expected) || len(fixture.Scenarios) != len(expected) {
		t.Fatal("invalid phase 9 identity")
	}
	for index, scenario := range fixture.Scenarios {
		if scenario.ID != expected[index] || scenario.Name == "" || !scenario.NonDestructive || len(scenario.Checks) < 6 {
			t.Fatalf("invalid scenario: %+v", scenario)
		}
	}
	b := fixture.Boundary
	if !b.TypedSearch || !b.SharedTracker || !b.TypedValues || !b.Cache || !b.Cursors || !b.VersionPinned || b.ReadWriteExecution || b.Profiles || b.Hybrid || b.GraphAssist || b.ManagedReplacement || b.ANN || b.Destructive {
		t.Fatal("phase 9 boundary drifted")
	}
	q := fixture.Query
	if q.Planner != "qrx12" || q.Extension != "search-v1" || q.ResourcePolicy != "query-resource-v1" || q.SearchPaths != 1 || q.DefaultDeadline != 30 || q.MaxDeadline != 120 || !q.LimitsLower || q.ZeroUnbounded || !q.Explain || !q.RWExplain || !q.RWReject {
		t.Fatal("query contract drifted")
	}
	r := fixture.Retrieval
	if r.VectorFamily != "FLAT_EXACT" || r.Auto != "EXACT" || !r.Lexical || !r.Ordering || !r.Context || !r.Mismatch || !r.Security || !r.VectorBytes {
		t.Fatal("retrieval contract drifted")
	}
	c := fixture.Cache
	if c.Entries != 4096 || c.Bytes != 64<<20 || c.Idle != 15 || c.Values || c.Provider || !c.Literals || !c.Cursor || c.Reinvoke || !c.Bounded {
		t.Fatal("cache/cursor contract drifted")
	}
	clients := fixture.Clients
	if !clients.Go || !clients.Rust || !clients.Console || !clients.ReadOnly || clients.Raw || len(fixture.Redaction.Forbidden) < 10 {
		t.Fatal("client/redaction contract drifted")
	}
}
