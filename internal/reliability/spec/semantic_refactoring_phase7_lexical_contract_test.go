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
			AnalyzerRuntimeImplemented    bool   `json:"analyzerRuntimeImplemented"`
			StableDocumentsImplemented    bool   `json:"stableLogicalDocumentsImplemented"`
			ImmutableSegmentsImplemented  bool   `json:"immutableTargetSegmentsImplemented"`
			RankingRuntimeImplemented     bool   `json:"lexicalRankingRuntimeImplemented"`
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
		Format struct {
			TargetRoot                 string   `json:"targetRoot"`
			SegmentMagic               string   `json:"segmentMagic"`
			FooterMagic                string   `json:"footerMagic"`
			Version                    int      `json:"formatVersion"`
			ByteOrder                  string   `json:"fixedWidthByteOrder"`
			Alignment                  int      `json:"sectionAlignmentBytes"`
			SectionChecksum            string   `json:"sectionChecksum"`
			WholeFileChecksum          string   `json:"wholeFileChecksum"`
			RequiredSections           []string `json:"requiredSections"`
			OptionalSections           []string `json:"optionalSections"`
			MaximumFileBytes           uint64   `json:"maximumFileBytes"`
			MaximumSectionBytes        uint64   `json:"maximumSectionBytes"`
			MaximumSections            int      `json:"maximumSections"`
			MaximumMappedBytes         uint64   `json:"maximumMappedSegmentBytes"`
			FileMode                   string   `json:"fileMode"`
			DirectoryMode              string   `json:"directoryMode"`
			IteratorStates             []string `json:"iteratorStates"`
			UnknownRequired            string   `json:"unknownRequiredSectionClassification"`
			MissingRequired            string   `json:"missingRequiredSectionClassification"`
			BindingMismatch            string   `json:"aggregateBindingMismatchClassification"`
			FailureFencesGeneration    bool     `json:"failureFencesCompleteGeneration"`
			PublicationFullyValidates  bool     `json:"publicationRequiresReopenAndFullValidation"`
			PinsBeforeReclamation      bool     `json:"readerPinningRequiredBeforeReclamation"`
			AuthoritativeSourceStored  bool     `json:"authoritativeSourceTextStored"`
			LegacyArtifactsMutated     bool     `json:"legacyLexicalArtifactsMutated"`
			DevelopmentProductionClaim bool     `json:"developmentBaselineProductionClaim"`
		} `json:"formatContracts"`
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
			AnalyzerPipelinesCompile          bool    `json:"analyzerPipelinesMustCompile"`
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
			PermanentFormatFixture            bool    `json:"permanentFormatFixture"`
			PermanentAnalyzerDocumentFixture  bool    `json:"permanentAnalyzerDocumentFixture"`
			TargetPackagesIsolatedFromServing bool    `json:"targetPackagesIsolatedFromServingAdapters"`
		} `json:"daemonContracts"`
		AnalyzerDocument struct {
			RuntimeContract            string   `json:"runtimeContract"`
			UnicodeVersion             string   `json:"unicodeVersion"`
			Normalization              string   `json:"normalization"`
			OffsetUnit                 string   `json:"offsetUnit"`
			BuiltIns                   []string `json:"builtInAnalyzers"`
			VersionedCatalogPipelines  bool     `json:"versionedCatalogPipelines"`
			UnsupportedParameters      bool     `json:"unsupportedParametersRejected"`
			CompatibilityFingerprinted bool     `json:"componentCompatibilityFingerprinted"`
			MaximumSourceBytes         int      `json:"maximumSourceValueBytes"`
			MaximumMappedRunes         int      `json:"maximumMappedRunes"`
			MaximumMappingComparisons  int      `json:"maximumMappingComparisons"`
			MaximumTermBytes           int      `json:"maximumNormalizedTermBytes"`
			MaximumTokens              int      `json:"maximumTokensPerDocument"`
			MaximumStopWordBytes       int      `json:"maximumStopWordBytes"`
			StableFieldIDs             bool     `json:"stableUuidFieldIdentities"`
			StableDocumentIDs          bool     `json:"stableLogicalDocumentIds"`
			RepeatedBoundaries         bool     `json:"repeatedValueBoundariesRetained"`
			PhraseCrossesValues        bool     `json:"phraseMayCrossValues"`
			PhraseCrossesFields        bool     `json:"phraseMayCrossFields"`
			CanonicalFieldsOnly        bool     `json:"canonicalStableFieldsOnly"`
			LegacyContentFallback      bool     `json:"legacyContentFallback"`
			LegacyPropsFallback        bool     `json:"legacyPropsFallback"`
			DisplayPathFallback        bool     `json:"displayPathFallback"`
			WildcardDeterministic      bool     `json:"permissiveWildcardIdentityDeterministic"`
			WildcardExcludesMeta       bool     `json:"permissiveWildcardExcludesMeta"`
			NodeAndEdgeDocuments       bool     `json:"nodeAndEdgeDocumentsSupported"`
			SourceTextStored           bool     `json:"sourceTextStoredInLogicalDocument"`
		} `json:"analyzerDocumentContracts"`
		RankingGeneration struct {
			ExactBM25                bool   `json:"exactBm25Implemented"`
			ExactBM25F               bool   `json:"exactBm25fImplemented"`
			StructuredExpressions    bool   `json:"structuredExpressionEvaluationImplemented"`
			PositionsOnlyForPhrase   bool   `json:"positionsConsumedOnlyForPhrase"`
			StableUUIDTieBreak       bool   `json:"stableUuidTieBreak"`
			IncrementalEqualsFull    bool   `json:"incrementalStatisticsEqualFullRecomputation"`
			MixedPopulationsRejected bool   `json:"mixedSecurityPopulationsRejected"`
			FlushMergeInvariant      bool   `json:"flushMergeScoreInvariant"`
			ManifestVersion          int    `json:"manifestFormatVersion"`
			ConditionalPublication   bool   `json:"conditionalPredecessorPublication"`
			ReaderPinning            bool   `json:"readerPinningImplemented"`
			ReclamationAfterLastPin  bool   `json:"reclamationAfterLastPin"`
			DiscardsUnpublished      bool   `json:"startupDiscardsUnpublishedFiles"`
			SizeTieredMerge          bool   `json:"sizeTieredMergeSelection"`
			EncryptionEnvelope       bool   `json:"encryptionEnvelopeRequiredWhenConfigured"`
			PlaintextChecksum        bool   `json:"plaintextSegmentChecksumRetained"`
			SnapshotReplay           bool   `json:"snapshotPlusCommittedReplay"`
			SchedulerIntegrated      bool   `json:"maintenanceSchedulerIntegrated"`
			TargetReadyState         string `json:"targetReadyState"`
		} `json:"rankingGenerationContracts"`
		Qualification struct {
			MaximumQueries             int  `json:"shadowMaximumQueries"`
			MaximumEligibleDocuments   int  `json:"shadowMaximumEligibleDocuments"`
			MaximumResults             int  `json:"shadowMaximumResultsPerQuery"`
			StopsFirstMismatch         bool `json:"shadowStopsOnFirstMismatch"`
			ReportsExcludeQueries      bool `json:"shadowReportsExcludeRawQueries"`
			ReportsExcludePaths        bool `json:"shadowReportsExcludeLocalPaths"`
			AnalyzerEvidence           bool `json:"shadowAnalyzerEvidenceRequired"`
			DeterministicDigest        bool `json:"deterministicGenerationDigestRequired"`
			ColdRestart                bool `json:"coldRestartRecoveryRequired"`
			CrashBoundaries            bool `json:"crashBoundaryCoverageRequired"`
			RaceCoverage               bool `json:"raceCoverageRequired"`
			FuzzCoverage               bool `json:"fuzzCoverageRequired"`
			ServingCutoverPhase        int  `json:"servingCutoverPhase"`
			ProductionPerformanceClaim bool `json:"productionPerformanceClaim"`
		} `json:"qualificationContracts"`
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

	expectedScenarios := []string{"SR-LEXICAL-FORMAT-001", "SR-LEXICAL-CATALOG-001", "SR-LEXICAL-CLIENTS-001", "SR-LEXICAL-ANALYZER-DOCUMENT-001", "SR-LEXICAL-TARGET-SEGMENT-001", "SR-LEXICAL-EXACT-RANKING-001", "SR-LEXICAL-GENERATION-RECOVERY-001", "SR-LEXICAL-SHADOW-QUALIFICATION-001"}
	if fixture.Phase != 7 || fixture.Tranche != "native-lexical-core-7a-through-7h" || fixture.Destructive || fixture.APIContractID != "myceldb-semantic-refactoring-2.0" || !reflect.DeepEqual(fixture.ScenarioIDs, expectedScenarios) || len(fixture.Scenarios) != len(expectedScenarios) {
		t.Fatal("invalid phase 7 lexical fixture identity")
	}
	for index, scenario := range fixture.Scenarios {
		if scenario.ID != expectedScenarios[index] || scenario.Name == "" || !scenario.NonDestructive || len(scenario.Checks) < 6 {
			t.Fatalf("invalid phase 7 lexical scenario: %+v", scenario)
		}
	}

	boundary := fixture.Boundary
	if boundary.Tranche != "7A-7H" || boundary.ConfigurationOnly || !boundary.PhysicalFormatFrozen || !boundary.AnalyzerRuntimeImplemented || !boundary.StableDocumentsImplemented || !boundary.ImmutableSegmentsImplemented || !boundary.RankingRuntimeImplemented || !boundary.TargetGenerationBuildEnabled || !boundary.ShadowComparisonEnabled || !boundary.LegacyLexicalServingAuthority || boundary.RetrievalExecutionIncluded || boundary.LegacySearchCutoverIncluded || boundary.ReplacementGQLSearchIncluded || boundary.SearchProfilesIncluded || boundary.HybridFusionIncluded || boundary.ANNWorkReopened || boundary.DestructiveAuthorized {
		t.Fatal("phase 7A-7C boundary drifted")
	}

	format := fixture.Format
	if format.TargetRoot != "search/lexical-target" || format.SegmentMagic != "MYCLLEX1" || format.FooterMagic != "MYCLLXF1" || format.Version != 1 || format.ByteOrder != "LITTLE_ENDIAN" || format.Alignment != 8 || format.SectionChecksum != "SHA-256" || format.WholeFileChecksum != "SHA-256" || !reflect.DeepEqual(format.RequiredSections, []string{"DOCUMENTS", "FIELDS", "DICTIONARY", "POSTINGS", "POSITIONS", "FORWARD_INVENTORY", "STATISTICS"}) || !reflect.DeepEqual(format.OptionalSections, []string{"OFFSETS"}) || format.MaximumFileBytes != 2<<30 || format.MaximumSectionBytes != 1<<30 || format.MaximumSections != 32 || format.MaximumMappedBytes != 512<<20 || format.FileMode != "0600" || format.DirectoryMode != "0700" || !reflect.DeepEqual(format.IteratorStates, []string{"BEFORE_FIRST", "POSITIONED", "EXHAUSTED", "FAILED"}) || format.UnknownRequired != "INCOMPATIBLE" || format.MissingRequired != "CORRUPT" || format.BindingMismatch != "INCOMPATIBLE" || !format.FailureFencesGeneration || !format.PublicationFullyValidates || !format.PinsBeforeReclamation || format.AuthoritativeSourceStored || format.LegacyArtifactsMutated || format.DevelopmentProductionClaim {
		t.Fatal("phase 7 lexical format contract drifted")
	}

	api := fixture.API
	if api.ExpressionMessage != "mycel.common.v1.LexicalExpression" || api.ExpressionOneof != "expression" || !reflect.DeepEqual(api.ExpressionBranches, []string{"TERM", "AND", "OR", "NOT", "PHRASE", "FIELD", "KEYWORD"}) || !api.StructuredNotQueryStrings || !api.NotUsesEligibleUniverse || !api.FieldUsesStableID || !api.KeywordUsesPinnedNormalization || !api.PhraseCannotCrossFields || !reflect.DeepEqual(api.RankingAlgorithms, []string{"BM25", "BM25F"}) || !api.RankingUsesStableIDs || !api.LexicalProjectionMembership || !api.SourceFieldUsesStableID || !api.IndexAnalyzerVersionPinned || !api.SearchAnalyzerVersionPinned || !api.ConfigurationOnImmutableVersion || api.NativeGenerationAlgorithm != "INDEX_ALGORITHM_LEXICAL_NATIVE" || api.RetrievalSpecLexicalBranch || api.PublicPhysicalArtifactFields {
		t.Fatal("phase 7 lexical API contract drifted")
	}

	daemon := fixture.Daemon
	if !daemon.LogicalIndexesAuthoritative || !daemon.VersionsAuthoritative || !daemon.GenerationsReplicaLocal || !daemon.SchemaFieldsAuthoritative || !daemon.AnalyzerVersionsAuthoritative || !daemon.AnalyzersActiveAndReady || !daemon.AnalyzerPipelinesCompile || !daemon.DependenciesFingerprinted || !daemon.KindSpecific || !daemon.FingerprintCanonical || daemon.DefaultRanking != "BM25" || daemon.DefaultK1 != 1.2 || daemon.DefaultB != 0.75 || !daemon.BM25FExplicitWeights || !daemon.DuplicateFieldsRejected || !daemon.VectorWorkerSkipsLexical || daemon.TargetGenerationPublished || daemon.RetrievalServiceLexicalBranch || !daemon.PermanentReferenceFixture || !daemon.PermanentFormatFixture || !daemon.PermanentAnalyzerDocumentFixture || !daemon.TargetPackagesIsolatedFromServing {
		t.Fatal("phase 7 lexical daemon contract drifted")
	}

	analyzerDocument := fixture.AnalyzerDocument
	if analyzerDocument.RuntimeContract != "mycel-lexical-analyzer-runtime-v1" || analyzerDocument.UnicodeVersion != "15.0.0" || analyzerDocument.Normalization != "NFC" || analyzerDocument.OffsetUnit != "UTF8_BYTES" || !reflect.DeepEqual(analyzerDocument.BuiltIns, []string{"standard", "keyword", "english", "french", "technical"}) || !analyzerDocument.VersionedCatalogPipelines || !analyzerDocument.UnsupportedParameters || !analyzerDocument.CompatibilityFingerprinted || analyzerDocument.MaximumSourceBytes != 16<<20 || analyzerDocument.MaximumMappedRunes != 1<<19 || analyzerDocument.MaximumMappingComparisons != 4<<20 || analyzerDocument.MaximumTermBytes != 32<<10 || analyzerDocument.MaximumTokens != 1<<20 || analyzerDocument.MaximumStopWordBytes != 1<<20 || !analyzerDocument.StableFieldIDs || !analyzerDocument.StableDocumentIDs || !analyzerDocument.RepeatedBoundaries || analyzerDocument.PhraseCrossesValues || analyzerDocument.PhraseCrossesFields || !analyzerDocument.CanonicalFieldsOnly || analyzerDocument.LegacyContentFallback || analyzerDocument.LegacyPropsFallback || analyzerDocument.DisplayPathFallback || !analyzerDocument.WildcardDeterministic || !analyzerDocument.WildcardExcludesMeta || !analyzerDocument.NodeAndEdgeDocuments || analyzerDocument.SourceTextStored {
		t.Fatal("phase 7 analyzer/document contract drifted")
	}

	rankingGeneration := fixture.RankingGeneration
	if !rankingGeneration.ExactBM25 || !rankingGeneration.ExactBM25F || !rankingGeneration.StructuredExpressions || !rankingGeneration.PositionsOnlyForPhrase || !rankingGeneration.StableUUIDTieBreak || !rankingGeneration.IncrementalEqualsFull || !rankingGeneration.MixedPopulationsRejected || !rankingGeneration.FlushMergeInvariant || rankingGeneration.ManifestVersion != 1 || !rankingGeneration.ConditionalPublication || !rankingGeneration.ReaderPinning || !rankingGeneration.ReclamationAfterLastPin || !rankingGeneration.DiscardsUnpublished || !rankingGeneration.SizeTieredMerge || !rankingGeneration.EncryptionEnvelope || !rankingGeneration.PlaintextChecksum || !rankingGeneration.SnapshotReplay || !rankingGeneration.SchedulerIntegrated || rankingGeneration.TargetReadyState != "TARGET_READY_NON_SERVING" {
		t.Fatal("phase 7 ranking/generation contract drifted")
	}
	qualification := fixture.Qualification
	if qualification.MaximumQueries != 100 || qualification.MaximumEligibleDocuments != 10000 || qualification.MaximumResults != 10000 || !qualification.StopsFirstMismatch || !qualification.ReportsExcludeQueries || !qualification.ReportsExcludePaths || !qualification.AnalyzerEvidence || !qualification.DeterministicDigest || !qualification.ColdRestart || !qualification.CrashBoundaries || !qualification.RaceCoverage || !qualification.FuzzCoverage || qualification.ServingCutoverPhase != 8 || qualification.ProductionPerformanceClaim {
		t.Fatal("phase 7 qualification contract drifted")
	}

	clients := fixture.Clients
	if !clients.GoRankingBuilder || !clients.GoMembershipBuilder || !clients.GoExpressionBuilder || !clients.RustRankingBuilder || !clients.RustMembershipBuilder || !clients.RustExpressionBuilder || !clients.ConsoleFields || !clients.ConsoleRanking || !clients.ConsoleAnalyzers || clients.ConsoleExecutionAction || clients.RawSourceTextExposed || clients.AnalyzedTokensExposed || clients.LocalArtifactPathExposed || !clients.JavaScriptCountersAreStrings {
		t.Fatal("phase 7 lexical client contract drifted")
	}
	if len(fixture.Redaction.Forbidden) < 15 {
		t.Fatal("phase 7 lexical redaction contract drifted")
	}
}
