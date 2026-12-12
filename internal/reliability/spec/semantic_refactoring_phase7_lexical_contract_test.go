package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSemanticRefactoringPhase7LexicalConfigurationContractFixture(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "contracts", "semantic-refactoring-phase-7-lexical-configuration-v1.json")
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read phase 7 lexical contract fixture: %v", err)
	}
	var fixture struct {
		Phase         int      `json:"phase"`
		Tranche       string   `json:"tranche"`
		Destructive   bool     `json:"destructive"`
		APIContractID string   `json:"apiContractId"`
		ScenarioIDs   []string `json:"scenarioIds"`
		Boundary      struct {
			Tranche                       string `json:"tranche"`
			ConfigurationOnly             bool   `json:"configurationOnly"`
			PhysicalFormatFrozen          bool   `json:"physicalFormatFrozen"`
			TargetGenerationBuildEnabled  bool   `json:"targetGenerationBuildEnabled"`
			ShadowComparisonEnabled       bool   `json:"shadowComparisonEnabled"`
			LegacyLexicalServingAuthority bool   `json:"legacyLexicalServingAuthority"`
			RetrievalExecutionIncluded    bool   `json:"retrievalExecutionIncluded"`
			LegacySearchCutoverIncluded   bool   `json:"legacySearchServiceCutoverIncluded"`
			ReplacementGQLSearchIncluded  bool   `json:"replacementGqlSearchIncluded"`
			SearchProfilesIncluded        bool   `json:"searchProfilesIncluded"`
			HybridFusionIncluded          bool   `json:"hybridFusionIncluded"`
			ANNWorkReopened               bool   `json:"annWorkReopened"`
			DestructiveAuthorized         bool   `json:"destructiveQualificationAuthorized"`
		} `json:"phaseBoundary"`
		API struct {
			ExpressionMessage               string   `json:"expressionMessage"`
			ExpressionOneof                 string   `json:"expressionOneof"`
			ExpressionBranches              []string `json:"expressionBranches"`
			StructuredNotQueryStrings       bool     `json:"structuredExpressionsNotQueryStrings"`
			NotUsesEligibleUniverse         bool     `json:"notUsesExplicitEligibleUniverseAtExecution"`
			FieldUsesStableID               bool     `json:"fieldUsesStableLexicalFieldId"`
			KeywordUsesPinnedNormalization  bool     `json:"keywordUsesPinnedAnalyzerNormalization"`
			PhraseCannotCrossFields         bool     `json:"phraseCannotCrossFieldBoundaries"`
			RankingAlgorithms               []string `json:"rankingAlgorithms"`
			RankingUsesStableIDs            bool     `json:"rankingUsesStableLexicalFieldIds"`
			LexicalProjectionMembership     bool     `json:"lexicalProjectionMembership"`
			SourceFieldUsesStableID         bool     `json:"sourceFieldUsesStableId"`
			IndexAnalyzerVersionPinned      bool     `json:"indexAnalyzerVersionPinned"`
			SearchAnalyzerVersionPinned     bool     `json:"searchAnalyzerVersionPinned"`
			ConfigurationOnImmutableVersion bool     `json:"lexicalIndexConfigurationOnImmutableVersion"`
			NativeGenerationAlgorithm       string   `json:"nativeGenerationAlgorithm"`
			RetrievalSpecLexicalBranch      bool     `json:"retrievalSpecLexicalBranch"`
			PublicPhysicalArtifactFields    bool     `json:"publicPhysicalArtifactFields"`
		} `json:"apiContracts"`
		Daemon struct {
			LogicalIndexesAuthoritative       bool    `json:"logicalIndexesAuthoritative"`
			VersionsAuthoritative             bool    `json:"immutableVersionsAuthoritative"`
			GenerationsReplicaLocal           bool    `json:"physicalGenerationsReplicaLocalAndRebuildable"`
			SchemaFieldsAuthoritative         bool    `json:"schemaFieldsResolvedFromAuthoritativeCatalog"`
			AnalyzerVersionsAuthoritative     bool    `json:"analyzerVersionsResolvedFromAuthoritativeCatalog"`
			AnalyzersActiveAndReady           bool    `json:"analyzerVersionsMustBeActiveAndReady"`
			DependenciesFingerprinted         bool    `json:"immutableDependenciesFingerprinted"`
			KindSpecific                      bool    `json:"vectorAndLexicalConfigurationKindSpecific"`
			FingerprintCanonical              bool    `json:"lexicalFingerprintCanonical"`
			DefaultRanking                    string  `json:"defaultRankingAlgorithm"`
			DefaultK1                         float64 `json:"defaultBm25K1"`
			DefaultB                          float64 `json:"defaultBm25B"`
			BM25FExplicitWeights              bool    `json:"bm25fRequiresExplicitFieldWeights"`
			DuplicateFieldsRejected           bool    `json:"duplicateLexicalFieldsRejected"`
			VectorWorkerSkipsLexical          bool    `json:"legacyVectorBuildWorkerSkipsLexicalVersions"`
			TargetGenerationPublished         bool    `json:"targetGenerationPublished"`
			RetrievalServiceLexicalBranch     bool    `json:"retrievalServiceLexicalBranch"`
			PermanentReferenceFixture         bool    `json:"permanentLexicalReferenceFixture"`
			TargetPackagesIsolatedFromServing bool    `json:"targetPackagesIsolatedFromServingAdapters"`
		} `json:"daemonContracts"`
		Clients struct {
			GoRankingBuilder             bool `json:"goLexicalRankingBuilder"`
			GoMembershipBuilder          bool `json:"goLexicalMembershipBuilder"`
			GoExpressionBuilder          bool `json:"goLexicalExpressionBuilder"`
			RustRankingBuilder           bool `json:"rustLexicalRankingBuilder"`
			RustMembershipBuilder        bool `json:"rustLexicalMembershipBuilder"`
			RustExpressionBuilder        bool `json:"rustLexicalExpressionBuilder"`
			ConsoleFields                bool `json:"consoleRendersLexicalFields"`
			ConsoleRanking               bool `json:"consoleRendersLexicalRanking"`
			ConsoleAnalyzers             bool `json:"consoleRendersAnalyzerBindings"`
			ConsoleExecutionAction       bool `json:"consoleLexicalExecutionAction"`
			RawSourceTextExposed         bool `json:"rawSourceTextExposedToTypeScript"`
			AnalyzedTokensExposed        bool `json:"analyzedTokensExposedToTypeScript"`
			LocalArtifactPathExposed     bool `json:"localArtifactPathExposed"`
			JavaScriptCountersAreStrings bool `json:"javascriptVisibleCountersAreDecimalStrings"`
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
		t.Fatalf("decode phase 7 lexical contract fixture: %v", err)
	}

	expectedScenarios := []string{"SR-LEXICAL-CATALOG-001", "SR-LEXICAL-CLIENTS-001"}
	if fixture.Phase != 7 || fixture.Tranche != "native-lexical-configuration-contracts" || fixture.Destructive || fixture.APIContractID != "myceldb-semantic-refactoring-2.0" || !reflect.DeepEqual(fixture.ScenarioIDs, expectedScenarios) || len(fixture.Scenarios) != len(expectedScenarios) {
		t.Fatal("invalid phase 7 lexical fixture identity")
	}
	for index, scenario := range fixture.Scenarios {
		if scenario.ID != expectedScenarios[index] || scenario.Name == "" || !scenario.NonDestructive || len(scenario.Checks) < 6 {
			t.Fatalf("invalid phase 7 lexical scenario: %+v", scenario)
		}
	}

	boundary := fixture.Boundary
	if boundary.Tranche != "7B" || !boundary.ConfigurationOnly || boundary.PhysicalFormatFrozen || boundary.TargetGenerationBuildEnabled || boundary.ShadowComparisonEnabled || !boundary.LegacyLexicalServingAuthority || boundary.RetrievalExecutionIncluded || boundary.LegacySearchCutoverIncluded || boundary.ReplacementGQLSearchIncluded || boundary.SearchProfilesIncluded || boundary.HybridFusionIncluded || boundary.ANNWorkReopened || boundary.DestructiveAuthorized {
		t.Fatal("phase 7 configuration-only boundary drifted")
	}

	api := fixture.API
	if api.ExpressionMessage != "mycel.common.v1.LexicalExpression" || api.ExpressionOneof != "expression" || !reflect.DeepEqual(api.ExpressionBranches, []string{"TERM", "AND", "OR", "NOT", "PHRASE", "FIELD", "KEYWORD"}) || !api.StructuredNotQueryStrings || !api.NotUsesEligibleUniverse || !api.FieldUsesStableID || !api.KeywordUsesPinnedNormalization || !api.PhraseCannotCrossFields || !reflect.DeepEqual(api.RankingAlgorithms, []string{"BM25", "BM25F"}) || !api.RankingUsesStableIDs || !api.LexicalProjectionMembership || !api.SourceFieldUsesStableID || !api.IndexAnalyzerVersionPinned || !api.SearchAnalyzerVersionPinned || !api.ConfigurationOnImmutableVersion || api.NativeGenerationAlgorithm != "INDEX_ALGORITHM_LEXICAL_NATIVE" || api.RetrievalSpecLexicalBranch || api.PublicPhysicalArtifactFields {
		t.Fatal("phase 7 lexical API contract drifted")
	}

	daemon := fixture.Daemon
	if !daemon.LogicalIndexesAuthoritative || !daemon.VersionsAuthoritative || !daemon.GenerationsReplicaLocal || !daemon.SchemaFieldsAuthoritative || !daemon.AnalyzerVersionsAuthoritative || !daemon.AnalyzersActiveAndReady || !daemon.DependenciesFingerprinted || !daemon.KindSpecific || !daemon.FingerprintCanonical || daemon.DefaultRanking != "BM25" || daemon.DefaultK1 != 1.2 || daemon.DefaultB != 0.75 || !daemon.BM25FExplicitWeights || !daemon.DuplicateFieldsRejected || !daemon.VectorWorkerSkipsLexical || daemon.TargetGenerationPublished || daemon.RetrievalServiceLexicalBranch || !daemon.PermanentReferenceFixture || !daemon.TargetPackagesIsolatedFromServing {
		t.Fatal("phase 7 lexical daemon contract drifted")
	}

	clients := fixture.Clients
	if !clients.GoRankingBuilder || !clients.GoMembershipBuilder || !clients.GoExpressionBuilder || !clients.RustRankingBuilder || !clients.RustMembershipBuilder || !clients.RustExpressionBuilder || !clients.ConsoleFields || !clients.ConsoleRanking || !clients.ConsoleAnalyzers || clients.ConsoleExecutionAction || clients.RawSourceTextExposed || clients.AnalyzedTokensExposed || clients.LocalArtifactPathExposed || !clients.JavaScriptCountersAreStrings {
		t.Fatal("phase 7 lexical client contract drifted")
	}
	if len(fixture.Redaction.Forbidden) < 15 {
		t.Fatal("phase 7 lexical redaction contract drifted")
	}
}
