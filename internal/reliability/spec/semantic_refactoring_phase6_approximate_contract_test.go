package spec

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestSemanticRefactoringPhase6ApproximateVectorContractFixture(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "contracts", "semantic-refactoring-phase-6-approximate-vector-v1.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Phase         int      `json:"phase"`
		Tranche       string   `json:"tranche"`
		Destructive   bool     `json:"destructive"`
		APIContractID string   `json:"apiContractId"`
		ScenarioIDs   []string `json:"scenarioIds"`
		Execution     struct {
			Driver                           string `json:"driver"`
			AllowlistedCommandsOnly          bool   `json:"allowlistedCommandsOnly"`
			RequireCleanSupported            bool   `json:"requireCleanSupported"`
			CreatesClusterEnvironment        bool   `json:"createsClusterEnvironment"`
			UsesHostedProviderCredentials    bool   `json:"usesHostedProviderCredentials"`
			RecordsSourceRevisions           bool   `json:"recordsSourceRevisions"`
			RecordsImageProvenance           bool   `json:"recordsImageProvenance"`
			ImageProvenanceWhenNoEnvironment string `json:"imageProvenanceWhenNoEnvironment"`
			RecordsOutputDigests             bool   `json:"recordsOutputDigests"`
			RecordsCompletedChecks           bool   `json:"recordsCompletedChecks"`
			BoundedOutputBytes               int    `json:"boundedOutputBytes"`
			RedactionFailsClosed             bool   `json:"redactionFailsClosed"`
			RedactsWorkspacePaths            bool   `json:"redactsWorkspacePaths"`
			DestructiveSeparateApproval      bool   `json:"destructiveRunsRequireSeparateApproval"`
			DestructiveConfirmationFlag      string `json:"destructiveConfirmationFlag"`
		} `json:"executionContract"`
		HNSW struct {
			Format                                   string   `json:"format"`
			CurrentFormatVersion                     int      `json:"currentFormatVersion"`
			TopologyFormatVersion                    int      `json:"topologyFormatVersion"`
			LegacyFormatVersion                      int      `json:"legacyFormatVersion"`
			PriorVersionsReadable                    bool     `json:"priorVersionsReadable"`
			MaximumBaseConnectionsDerivedMultiplier  int      `json:"maximumBaseConnectionsDerivedMultiplier"`
			DefaultNavigationMode                    string   `json:"defaultNavigationMode"`
			InternalNavigationModes                  []string `json:"internalNavigationModes"`
			DefaultNeighborSelectionMode             string   `json:"defaultNeighborSelectionMode"`
			NearestSelectionRetainedForTuning        bool     `json:"nearestSelectionRetainedForTuning"`
			CandidateExtensionDisabledByDefault      bool     `json:"candidateExtensionInternalAndDisabledByDefault"`
			RetainedPrunedCandidatesBounded          bool     `json:"retainedPrunedCandidatesBounded"`
			ReciprocalPruningBounded                 bool     `json:"reciprocalPruningBounded"`
			TargetedConnectivityRepair               bool     `json:"targetedConnectivityRepair"`
			ConstructionCancellationAware            bool     `json:"constructionCancellationAware"`
			SegmentedManifestVersion                 int      `json:"segmentedManifestVersion"`
			DefaultSegmentEntries                    int      `json:"defaultSegmentEntries"`
			MaximumSegmentEntries                    int      `json:"maximumSegmentEntries"`
			SegmentsBuiltOneAtATime                  bool     `json:"segmentsBuiltOneAtATime"`
			AggregatePublicationAtomic               bool     `json:"aggregatePublicationAtomic"`
			PartialSegmentServing                    bool     `json:"partialSegmentServing"`
			SegmentIdentityChecksummed               bool     `json:"segmentIdentityChecksummed"`
			MaximumConcurrentSegmentSearches         int      `json:"maximumConcurrentSegmentSearches"`
			SegmentSearchDeadlineAware               bool     `json:"segmentSearchDeadlineAware"`
			FileBackedMappedSearchBounded            bool     `json:"fileBackedMappedSearchBounded"`
			MaximumMappedSearchBytes                 uint64   `json:"maximumMappedSearchBytes"`
			MappedSearchFallsBackWithoutBlocking     bool     `json:"mappedSearchFallsBackToReadAtWithoutBlocking"`
			GlobalNavigationFeasibilityOnly          bool     `json:"globalNavigationFeasibilityOnly"`
			GlobalNavigationServingEnabled           bool     `json:"globalNavigationServingEnabled"`
			GlobalNavigationPhysicalFormatSelected   bool     `json:"globalNavigationPhysicalFormatSelected"`
			DeterministicProjectionFixtures          bool     `json:"deterministicProjectionFixtures"`
			SignedInt8NavigationFixtures             bool     `json:"signedInt8NavigationFixtures"`
			SegmentCoverageOracles                   bool     `json:"segmentCoverageOracles"`
			GlobalNavigationPackedBuilderImplemented bool     `json:"globalNavigationPackedBuilderImplemented"`
			GlobalNavigationSearchSourceImplemented  bool     `json:"globalNavigationSearchSourceImplemented"`
			GlobalNavigationCrossRangeTopology       bool     `json:"globalNavigationCrossRangeTopology"`
			GlobalNavigationMaximumWorkingMemory     uint64   `json:"globalNavigationMaximumWorkingMemoryBytes"`
			GlobalNavigationMatrixRunner             bool     `json:"globalNavigationMatrixRunnerImplemented"`
			GlobalNavigationMatrixPopulation         int      `json:"globalNavigationMatrixPopulation"`
			GlobalNavigationMatrixDimensions         int      `json:"globalNavigationMatrixAuthoritativeDimensions"`
			GlobalNavigationMatrixRecall             float64  `json:"globalNavigationMatrixAdvancementRecallAt10"`
			GlobalNavigationMatrixHeadroomP95        int64    `json:"globalNavigationMatrixHeadroomP95Nanoseconds"`
			GlobalNavigationMatrixHeadroomCandidates uint64   `json:"globalNavigationMatrixHeadroomCandidatesPerSearch"`
			GlobalNavigationMatrixCandidateBudget    uint64   `json:"globalNavigationMatrixCandidateBudget"`
			GlobalNavigationMatrixExactThreshold     int      `json:"globalNavigationMatrixDefaultExactFilteredThreshold"`
			GlobalNavigationUpperBeamOnly            bool     `json:"globalNavigationUpperLayerBeamQualificationOnly"`
			GlobalNavigationMaximumUpperBeam         int      `json:"globalNavigationMaximumUpperLayerBeam"`
			ReplicaLocal                             bool     `json:"replicaLocal"`
			Rebuildable                              bool     `json:"rebuildable"`
			VectorAuthority                          bool     `json:"vectorAuthority"`
			ScoreAuthority                           bool     `json:"scoreAuthority"`
			UnknownVersionsFailClosed                bool     `json:"unknownVersionsFailClosed"`
			CorruptionQuarantinedFenced              bool     `json:"corruptionQuarantinedAndFenced"`
			MaximumConnectionsMinimum                int      `json:"maximumConnectionsMinimum"`
			MaximumConnectionsMaximum                int      `json:"maximumConnectionsMaximum"`
			MaximumConnectionsDefault                int      `json:"maximumConnectionsDefault"`
			ConstructionEffortMinimum                int      `json:"constructionEffortMinimum"`
			ConstructionEffortMaximum                int      `json:"constructionEffortMaximum"`
			ConstructionEffortDefault                int      `json:"constructionEffortDefault"`
			EffortAtLeastConnections                 bool     `json:"constructionEffortAtLeastMaximumConnections"`
			RuntimeEffortCallerControlled            bool     `json:"runtimeEffortCallerControlled"`
			MinimumRecallAt10                        float64  `json:"minimumRecallAt10"`
		} `json:"hnswContracts"`
		Retrieval struct {
			ExactPreserved                           bool   `json:"exactPreserved"`
			ApproximateFunctional                    bool   `json:"approximateFunctional"`
			AutoFunctional                           bool   `json:"autoFunctional"`
			RequestedAchievedIndependent             bool   `json:"requestedAchievedAccuracyIndependent"`
			AuthoritativeReranking                   bool   `json:"authoritativeFloat32Reranking"`
			ThresholdAfterReranking                  bool   `json:"thresholdAfterReranking"`
			OrderingAfterReranking                   bool   `json:"orderingAfterReranking"`
			IndexOnlyApproximateRequiresANN          bool   `json:"indexOnlyApproximateRequiresAnn"`
			IndexOnlyFallsBack                       bool   `json:"indexOnlyFallsBack"`
			WaitForIndexBounded                      bool   `json:"waitForIndexBounded"`
			SnapshotCompleteANNAndPending            bool   `json:"snapshotCompleteCombinesAnnAndExactPending"`
			PendingCoverageUpgradesRecall            bool   `json:"snapshotCompletePendingCoverageUpgradesRecall"`
			SegmentedANNFunctional                   bool   `json:"segmentedAnnFunctional"`
			SegmentCandidatesMergedBeforeRerank      bool   `json:"segmentCandidatesMergedBeforeAuthoritativeRerank"`
			SegmentedCandidateBudgetBounded          bool   `json:"segmentedExecutionCandidateBudgetBounded"`
			SegmentedMemoryBudgetBounded             bool   `json:"segmentedExecutionMemoryBudgetBounded"`
			SegmentedBudgetExhaustionExplicit        bool   `json:"segmentedBudgetExhaustionExplicit"`
			CorrectiveProgressiveQualificationOnly   bool   `json:"correctiveProgressiveSegmentSearchQualificationOnly"`
			CorrectiveSearchesEverySegment           bool   `json:"correctiveProgressiveSearchesEverySegmentBeforeDeepening"`
			CorrectiveMaximumDeepenedSegments        int    `json:"correctiveProgressiveMaximumDeepenedSegments"`
			ReleaseColdFailureSkipsRepeatedLoad      bool   `json:"releaseColdFailureSkipsRepeatedLoad"`
			ReleaseFailedFinalistBaselinePinned      bool   `json:"releaseFailedFinalistBaselinePinned"`
			CandidateMinimumSearchEffort             int    `json:"benchmarkCandidateMinimumSearchEffort"`
			CandidateInnerProductMinimumSearchEffort int    `json:"benchmarkCandidateInnerProductMinimumSearchEffort"`
			CandidateMaximumSearchEffort             int    `json:"benchmarkCandidateMaximumSearchEffort"`
			CandidateExactFilteredThreshold          uint64 `json:"benchmarkCandidateExactFilteredThreshold"`
			CandidateMinimumCandidateBudget          uint64 `json:"benchmarkCandidateMinimumCandidateBudget"`
			CandidateProductionDefault               bool   `json:"benchmarkCandidateProductionDefault"`
			ExactFilteredCurrentSecurityChecked      bool   `json:"exactFilteredEnumerationCurrentSecurityChecked"`
			ExactFilteredReportsAchievedExact        bool   `json:"exactFilteredEnumerationReportsAchievedExact"`
			FineGrainedUsesANN                       bool   `json:"fineGrainedUsesAnn"`
			FineGrainedAuthorizedFirst               bool   `json:"fineGrainedFallbackAuthorizedIdsFirst"`
			CurrentErasureExcludedBeforeTraversal    bool   `json:"currentErasureExcludedBeforeTraversal"`
			CurrentSecurityRechecked                 bool   `json:"currentSecurityRecheckedBeforePublication"`
			TypedVectorsInvokeInference              bool   `json:"typedVectorsInvokeInference"`
			ReadWriteRejectedBeforeEffects           bool   `json:"readWriteRejectedBeforeRetrievalEffects"`
			ExplainSideEffectFree                    bool   `json:"explainSideEffectFree"`
			LexicalIncluded                          bool   `json:"lexicalRetrievalIncluded"`
		} `json:"retrievalContracts"`
		Adaptive struct {
			HysteresisRequired             bool   `json:"hysteresisRequired"`
			SwitchCreatesNewGeneration     bool   `json:"switchCreatesNewGeneration"`
			LogicalVersionChanged          bool   `json:"logicalVersionChangedBySwitch"`
			FailedReplacementPreserves     bool   `json:"failedReplacementPreservesPredecessor"`
			PinnedPredecessorProtected     bool   `json:"pinnedPredecessorProtected"`
			PromotedReplicaRebuilds        bool   `json:"promotedReplicaRebuildsWithNewFence"`
			ProductionThresholdsAccepted   bool   `json:"productionThresholdsAccepted"`
			MaximumBuildWorkingMemoryBytes uint64 `json:"maximumBuildWorkingMemoryBytes"`
		} `json:"adaptiveContracts"`
		Clients struct {
			GoApproximateAuto        bool `json:"goApproximateAutoBuilder"`
			RustApproximateAuto      bool `json:"rustApproximateAutoBuilder"`
			GoHNSW                   bool `json:"goHnswConstructionBuilder"`
			RustHNSW                 bool `json:"rustHnswConstructionBuilder"`
			ConsoleAccuracy          bool `json:"consoleRequestedAchievedAccuracy"`
			ConsoleHNSW              bool `json:"consoleHnswConfiguration"`
			RawVectorExposed         bool `json:"rawVectorBytesExposedToTypeScript"`
			ContinuationTokenExposed bool `json:"continuationTokenExposed"`
			AuthorizationExposed     bool `json:"authorizationRevisionExposed"`
			LocalPathExposed         bool `json:"localPathExposed"`
			StringSafeCounters       bool `json:"javascriptVisibleCountersAreDecimalStrings"`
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
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	expectedScenarios := []string{"SR-ANN-CORE-001", "SR-ANN-STORAGE-001", "SR-ANN-TUNING-001", "SR-ANN-MATRIX-001", "SR-ANN-GLOBAL-MATRIX-001", "SR-ANN-GLOBAL-TOPOLOGY-001", "SR-ANN-GLOBAL-DENSE-001", "SR-ANN-VAMANA-001", "SR-ANN-VAMANA-DENSE-001", "SR-ANN-IVF-001", "SR-ANN-IVF-PQ-001", "SR-ANN-IVF-PQ-SCALE-001", "SR-ANN-IVF-PQ-SPHERICAL-001", "SR-ANN-IVF-PQ-FORMAT-001", "SR-ANN-EXECUTION-001", "SR-ANN-RECOVERY-001", "SR-ANN-CLIENTS-001"}
	if fixture.Phase != 6 || fixture.Tranche != "replica-local-hnsw-approximate-retrieval-clients" || fixture.Destructive || fixture.APIContractID != "myceldb-semantic-refactoring-2.0" || !reflect.DeepEqual(fixture.ScenarioIDs, expectedScenarios) || len(fixture.Scenarios) != len(expectedScenarios) {
		t.Fatal("invalid Phase 6 fixture identity")
	}
	for index, scenario := range fixture.Scenarios {
		if scenario.ID != expectedScenarios[index] || scenario.Name == "" || !scenario.NonDestructive || len(scenario.Checks) < 6 {
			t.Fatalf("invalid scenario: %+v", scenario)
		}
	}
	execution := fixture.Execution
	if execution.Driver != "mycel-lab phase6" || !execution.AllowlistedCommandsOnly || !execution.RequireCleanSupported || execution.CreatesClusterEnvironment || execution.UsesHostedProviderCredentials || !execution.RecordsSourceRevisions || !execution.RecordsImageProvenance || execution.ImageProvenanceWhenNoEnvironment != "not_applicable_no_environment_created" || !execution.RecordsOutputDigests || !execution.RecordsCompletedChecks || execution.BoundedOutputBytes != 256*1024 || !execution.RedactionFailsClosed || !execution.RedactsWorkspacePaths || !execution.DestructiveSeparateApproval || execution.DestructiveConfirmationFlag != "--confirm-destructive" {
		t.Fatal("Phase 6 execution contract drifted")
	}
	hnsw := fixture.HNSW
	expectedNavigationModes := []string{"DIRECT_METRIC", "NORMALIZED_COSINE", "MIPS_AUGMENTED_L2"}
	if hnsw.Format != "MYCLHNW1" || hnsw.CurrentFormatVersion != 3 || hnsw.TopologyFormatVersion != 2 || hnsw.LegacyFormatVersion != 1 || !hnsw.PriorVersionsReadable || hnsw.MaximumBaseConnectionsDerivedMultiplier != 2 || hnsw.DefaultNavigationMode != "DIRECT_METRIC" || !reflect.DeepEqual(hnsw.InternalNavigationModes, expectedNavigationModes) || hnsw.DefaultNeighborSelectionMode != "DIVERSIFIED" || !hnsw.NearestSelectionRetainedForTuning || !hnsw.CandidateExtensionDisabledByDefault || !hnsw.RetainedPrunedCandidatesBounded || !hnsw.ReciprocalPruningBounded || !hnsw.TargetedConnectivityRepair || !hnsw.ConstructionCancellationAware || hnsw.SegmentedManifestVersion != 2 || hnsw.DefaultSegmentEntries != 25000 || hnsw.MaximumSegmentEntries != 100000 || !hnsw.SegmentsBuiltOneAtATime || !hnsw.AggregatePublicationAtomic || hnsw.PartialSegmentServing || !hnsw.SegmentIdentityChecksummed || hnsw.MaximumConcurrentSegmentSearches != 8 || !hnsw.SegmentSearchDeadlineAware || !hnsw.FileBackedMappedSearchBounded || hnsw.MaximumMappedSearchBytes != 512*1024*1024 || !hnsw.MappedSearchFallsBackWithoutBlocking || !hnsw.GlobalNavigationFeasibilityOnly || hnsw.GlobalNavigationServingEnabled || hnsw.GlobalNavigationPhysicalFormatSelected || !hnsw.DeterministicProjectionFixtures || !hnsw.SignedInt8NavigationFixtures || !hnsw.SegmentCoverageOracles || !hnsw.GlobalNavigationPackedBuilderImplemented || !hnsw.GlobalNavigationSearchSourceImplemented || !hnsw.GlobalNavigationCrossRangeTopology || hnsw.GlobalNavigationMaximumWorkingMemory != 512*1024*1024 || !hnsw.GlobalNavigationMatrixRunner || hnsw.GlobalNavigationMatrixPopulation != 100000 || hnsw.GlobalNavigationMatrixDimensions != 768 || hnsw.GlobalNavigationMatrixRecall != 0.98 || hnsw.GlobalNavigationMatrixHeadroomP95 != int64(25*time.Millisecond) || hnsw.GlobalNavigationMatrixHeadroomCandidates != 250000 || hnsw.GlobalNavigationMatrixCandidateBudget != 500000 || hnsw.GlobalNavigationMatrixExactThreshold != 256 || !hnsw.GlobalNavigationUpperBeamOnly || hnsw.GlobalNavigationMaximumUpperBeam != 128 || !hnsw.ReplicaLocal || !hnsw.Rebuildable || hnsw.VectorAuthority || hnsw.ScoreAuthority || !hnsw.UnknownVersionsFailClosed || !hnsw.CorruptionQuarantinedFenced || hnsw.MaximumConnectionsMinimum != 4 || hnsw.MaximumConnectionsMaximum != 64 || hnsw.MaximumConnectionsDefault != 16 || hnsw.ConstructionEffortMinimum != 16 || hnsw.ConstructionEffortMaximum != 4096 || hnsw.ConstructionEffortDefault != 200 || !hnsw.EffortAtLeastConnections || hnsw.RuntimeEffortCallerControlled || hnsw.MinimumRecallAt10 != 0.95 {
		t.Fatal("Phase 6 HNSW contract drifted")
	}
	retrieval := fixture.Retrieval
	if !retrieval.ExactPreserved || !retrieval.ApproximateFunctional || !retrieval.AutoFunctional || !retrieval.RequestedAchievedIndependent || !retrieval.AuthoritativeReranking || !retrieval.ThresholdAfterReranking || !retrieval.OrderingAfterReranking || !retrieval.IndexOnlyApproximateRequiresANN || retrieval.IndexOnlyFallsBack || !retrieval.WaitForIndexBounded || !retrieval.SnapshotCompleteANNAndPending || retrieval.PendingCoverageUpgradesRecall || !retrieval.SegmentedANNFunctional || !retrieval.SegmentCandidatesMergedBeforeRerank || !retrieval.SegmentedCandidateBudgetBounded || !retrieval.SegmentedMemoryBudgetBounded || !retrieval.SegmentedBudgetExhaustionExplicit || !retrieval.CorrectiveProgressiveQualificationOnly || !retrieval.CorrectiveSearchesEverySegment || retrieval.CorrectiveMaximumDeepenedSegments != 12 || !retrieval.ReleaseColdFailureSkipsRepeatedLoad || !retrieval.ReleaseFailedFinalistBaselinePinned || retrieval.CandidateMinimumSearchEffort != 200 || retrieval.CandidateInnerProductMinimumSearchEffort != 1600 || retrieval.CandidateMaximumSearchEffort != 4096 || retrieval.CandidateExactFilteredThreshold != 2048 || retrieval.CandidateMinimumCandidateBudget != 500000 || retrieval.CandidateProductionDefault || !retrieval.ExactFilteredCurrentSecurityChecked || !retrieval.ExactFilteredReportsAchievedExact || retrieval.FineGrainedUsesANN || !retrieval.FineGrainedAuthorizedFirst || !retrieval.CurrentErasureExcludedBeforeTraversal || !retrieval.CurrentSecurityRechecked || retrieval.TypedVectorsInvokeInference || !retrieval.ReadWriteRejectedBeforeEffects || !retrieval.ExplainSideEffectFree || retrieval.LexicalIncluded {
		t.Fatal("Phase 6 retrieval contract drifted")
	}
	adaptive := fixture.Adaptive
	if !adaptive.HysteresisRequired || !adaptive.SwitchCreatesNewGeneration || adaptive.LogicalVersionChanged || !adaptive.FailedReplacementPreserves || !adaptive.PinnedPredecessorProtected || !adaptive.PromotedReplicaRebuilds || adaptive.ProductionThresholdsAccepted || adaptive.MaximumBuildWorkingMemoryBytes != 512*1024*1024 {
		t.Fatal("Phase 6 adaptive contract drifted")
	}
	clients := fixture.Clients
	if !clients.GoApproximateAuto || !clients.RustApproximateAuto || !clients.GoHNSW || !clients.RustHNSW || !clients.ConsoleAccuracy || !clients.ConsoleHNSW || clients.RawVectorExposed || clients.ContinuationTokenExposed || clients.AuthorizationExposed || clients.LocalPathExposed || !clients.StringSafeCounters {
		t.Fatal("Phase 6 client contract drifted")
	}
	if len(fixture.Redaction.Forbidden) < 15 {
		t.Fatal("Phase 6 redaction contract drifted")
	}
}
