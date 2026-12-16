package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSemanticRefactoringPhase8LexicalServingContractFixture(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "contracts", "semantic-refactoring-phase-8-lexical-serving-v1.json")
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read phase 8 lexical contract fixture: %v", err)
	}
	var fixture struct {
		Phase         int      `json:"phase"`
		Tranche       string   `json:"tranche"`
		Destructive   bool     `json:"destructive"`
		APIContractID string   `json:"apiContractId"`
		ScenarioIDs   []string `json:"scenarioIds"`
		Boundary      struct {
			ExactDAAT                    bool `json:"exactDaatImplemented"`
			TypedExecuteExplain          bool `json:"typedExecuteExplainImplemented"`
			LegacyTranslation            bool `json:"legacyTranslationImplemented"`
			LegacyAuthorityDefault       bool `json:"legacyAuthorityDefault"`
			ExplicitPromotionEvidence    bool `json:"promotionRequiresExplicitEvidence"`
			LegacyWritesAfterPromotion   bool `json:"legacyWritesDisabledOnlyAfterPromotion"`
			LegacyHybridFailsClosed      bool `json:"legacyHybridFailsClosedAfterPromotion"`
			RuntimeRegistrationsComplete bool `json:"productionRuntimeRegistrationsComplete"`
			OperatorToolingComplete      bool `json:"operatorPromotionToolingComplete"`
			RestartQualificationComplete bool `json:"distributedRestartQualificationComplete"`
			ReplacementHybridPlanner     bool `json:"replacementHybridPlannerIncluded"`
			GQLSearch                    bool `json:"gqlSearchIncluded"`
			SearchProfiles               bool `json:"searchProfilesIncluded"`
			ANNWorkReopened              bool `json:"annWorkReopened"`
			DestructiveAuthorized        bool `json:"destructiveQualificationAuthorized"`
		} `json:"phaseBoundary"`
		Execution struct {
			Strategies             []string `json:"strategies"`
			DAATEquivalent         bool     `json:"daatExhaustiveEquivalent"`
			StableTie              bool     `json:"stableUuidTieBreak"`
			NotEligible            bool     `json:"notRequiresExplicitEligibleUniverse"`
			PhraseGaps             bool     `json:"phrasePositionGapsPreserved"`
			PhraseCrossFields      bool     `json:"phrasesCrossFields"`
			PhraseCrossValues      bool     `json:"phrasesCrossRepeatedValues"`
			PinnedSearchAnalyzer   bool     `json:"searchAnalyzerPinnedAfterReadView"`
			AnalyzerFailsClosed    bool     `json:"analyzerCompatibilityFailsClosed"`
			HomogeneousStatistics  bool     `json:"sharedStatisticsRequireHomogeneousPopulation"`
			AuthorizedFallback     bool     `json:"mixedPopulationAuthorizedFirstFallback"`
			PartialFallbackAllowed bool     `json:"partialFallbackAllowed"`
		} `json:"executionContracts"`
		Serving struct {
			CoveragePolicies       []string `json:"coveragePolicies"`
			SecurityCurrent        bool     `json:"currentSecurityOverridesHistoricalSnapshots"`
			SuppressionsFence      bool     `json:"ordinarySuppressionsFenceObsoleteContent"`
			HistoricalExpiry       bool     `json:"historicalExpiryDistinct"`
			MissingDerivedDistinct bool     `json:"missingDerivedDataDistinct"`
			ContinuationBound      bool     `json:"continuationBindsRequestIndexPathRankingPlanSnapshotSecurity"`
			ExplainSideEffectFree  bool     `json:"explainSideEffectFree"`
			UnregisteredFails      bool     `json:"unregisteredVersionFailsIndexNotReady"`
		} `json:"servingContracts"`
		Cutover struct {
			InitialAuthority         string   `json:"authorityInitial"`
			RevisionCAS              bool     `json:"promotionAndRollbackRevisionCas"`
			PromotionEvidence        []string `json:"promotionEvidence"`
			DisablesLegacyWrites     bool     `json:"promotionDisablesLegacyWrites"`
			RollbackWrites           bool     `json:"rollbackReenablesLegacyWrites"`
			PersistentRestart        bool     `json:"authorityStatePersistentAcrossRestart"`
			VerifiedRollbackCatchup  bool     `json:"rollbackCatchupVerifiedUnderLocalQuiesce"`
			StandaloneCommands       bool     `json:"standaloneOperatorCommandsAvailable"`
			SystemRaftAuthority      bool     `json:"multiNodeCommandsUseSystemRaftAuthority"`
			MissingReplicatedFails   bool     `json:"multiNodeWithoutReplicatedAuthorityFailsClosed"`
			LinearizableReads        bool     `json:"linearizableAuthorityReadsRequired"`
			AllMembers               bool     `json:"allConfiguredMembersRequired"`
			UnavailableMemberBlocks  bool     `json:"unavailableMemberBlocksTransition"`
			RecoveredMemberCompletes bool     `json:"recoveredMemberCompletesExistingChallenge"`
			ReplicaLocalRollback     bool     `json:"replicaLocalRollbackCatchupRequired"`
			RetainsArtifacts         bool     `json:"oldArtifactsRetainedThroughPhase8"`
			HybridPolicy             string   `json:"legacyHybridPolicyAfterPromotion"`
		} `json:"cutoverContracts"`
		Clients struct {
			GoTyped         bool `json:"goTypedLexicalExecuteExplain"`
			GoHelpers       bool `json:"goLexicalPaginationEvidenceErrors"`
			RustTyped       bool `json:"rustTypedLexicalExecuteExplain"`
			RustHelpers     bool `json:"rustLexicalPaginationEvidenceErrors"`
			ConsoleTyped    bool `json:"consoleTypedLexicalQualifiedPath"`
			ConsoleRedirect bool `json:"consoleLegacySearchRouteRedirected"`
			ConsoleEvidence bool `json:"consoleDisplaysLexicalEvidence"`
			RawEvidence     bool `json:"rawQueryOrSourceInEvidence"`
			LocalPaths      bool `json:"localArtifactPathsExposed"`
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
		t.Fatalf("decode phase 8 lexical contract fixture: %v", err)
	}
	expectedScenarios := []string{"SR-LEXICAL-DAAT-EXECUTION-001", "SR-LEXICAL-TYPED-RETRIEVAL-001", "SR-LEXICAL-CUTOVER-001", "SR-LEXICAL-CLIENTS-001"}
	if fixture.Phase != 8 || fixture.Tranche != "lexical-serving-read-views-execution-cutover-and-clients" || fixture.Destructive || fixture.APIContractID != "myceldb-semantic-refactoring-2.0" || !reflect.DeepEqual(fixture.ScenarioIDs, expectedScenarios) || len(fixture.Scenarios) != len(expectedScenarios) {
		t.Fatal("invalid phase 8 lexical fixture identity")
	}
	for index, scenario := range fixture.Scenarios {
		if scenario.ID != expectedScenarios[index] || scenario.Name == "" || !scenario.NonDestructive || len(scenario.Checks) < 6 {
			t.Fatalf("invalid phase 8 scenario: %+v", scenario)
		}
	}
	boundary := fixture.Boundary
	if !boundary.ExactDAAT || !boundary.TypedExecuteExplain || !boundary.LegacyTranslation || !boundary.LegacyAuthorityDefault || !boundary.ExplicitPromotionEvidence || !boundary.LegacyWritesAfterPromotion || !boundary.LegacyHybridFailsClosed || !boundary.RuntimeRegistrationsComplete || !boundary.OperatorToolingComplete || !boundary.RestartQualificationComplete || boundary.ReplacementHybridPlanner || boundary.GQLSearch || boundary.SearchProfiles || boundary.ANNWorkReopened || boundary.DestructiveAuthorized {
		t.Fatal("phase 8 boundary drifted")
	}
	execution := fixture.Execution
	if !reflect.DeepEqual(execution.Strategies, []string{"EXHAUSTIVE", "DAAT_AUTO", "DAAT_GRAPH_FIRST", "DAAT_LEXICAL_FIRST"}) || !execution.DAATEquivalent || !execution.StableTie || !execution.NotEligible || !execution.PhraseGaps || execution.PhraseCrossFields || execution.PhraseCrossValues || !execution.PinnedSearchAnalyzer || !execution.AnalyzerFailsClosed || !execution.HomogeneousStatistics || !execution.AuthorizedFallback || execution.PartialFallbackAllowed {
		t.Fatal("phase 8 execution contract drifted")
	}
	serving := fixture.Serving
	if !reflect.DeepEqual(serving.CoveragePolicies, []string{"INDEX_ONLY", "WAIT_FOR_INDEX", "SNAPSHOT_COMPLETE"}) || !serving.SecurityCurrent || !serving.SuppressionsFence || !serving.HistoricalExpiry || !serving.MissingDerivedDistinct || !serving.ContinuationBound || !serving.ExplainSideEffectFree || !serving.UnregisteredFails {
		t.Fatal("phase 8 serving contract drifted")
	}
	cutover := fixture.Cutover
	if cutover.InitialAuthority != "LEGACY" || !cutover.RevisionCAS || !reflect.DeepEqual(cutover.PromotionEvidence, []string{"TARGET_READY", "EQUIVALENCE_QUALIFIED", "ROLLBACK_READY", "QUALIFICATION_DIGEST", "COMPLETE_INDEX_VERSIONS"}) || !cutover.DisablesLegacyWrites || !cutover.RollbackWrites || !cutover.PersistentRestart || !cutover.VerifiedRollbackCatchup || !cutover.StandaloneCommands || !cutover.SystemRaftAuthority || !cutover.MissingReplicatedFails || !cutover.LinearizableReads || !cutover.AllMembers || !cutover.UnavailableMemberBlocks || !cutover.RecoveredMemberCompletes || !cutover.ReplicaLocalRollback || !cutover.RetainsArtifacts || cutover.HybridPolicy != "FAIL_CLOSED_INDEX_NOT_READY" {
		t.Fatal("phase 8 cutover contract drifted")
	}
	clients := fixture.Clients
	if !clients.GoTyped || !clients.GoHelpers || !clients.RustTyped || !clients.RustHelpers || !clients.ConsoleTyped || !clients.ConsoleRedirect || !clients.ConsoleEvidence || clients.RawEvidence || clients.LocalPaths {
		t.Fatal("phase 8 client contract drifted")
	}
	if len(fixture.Redaction.Forbidden) < 10 {
		t.Fatal("phase 8 redaction contract drifted")
	}
}
