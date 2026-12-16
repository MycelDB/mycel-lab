package phase6

import (
	"fmt"
	"sort"
)

const (
	ContractID          = "myceldb-semantic-refactoring-2.0"
	ContractFixturePath = "mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-6-approximate-vector-v1.json"
)

type Step struct {
	ID         string
	Repository string
	Command    string
	Args       []string
	Env        map[string]string
	Checks     []string
}

type Definition struct {
	ID    string
	Name  string
	Steps []Step
}

var repositoryDirectories = map[string]string{
	"mycel-api":      "mycel-api",
	"mycel":          "mycel",
	"mycel-go-sdk":   "mycel-go-sdk",
	"mycel-rust-sdk": "mycel-rust-sdk",
	"mycel-console":  "mycel-console",
	"mycel-lab":      "mycel-lab",
}

var allowedCommands = map[string]struct{}{
	"cargo":   {},
	"go":      {},
	"npm":     {},
	"python3": {},
}

func Definitions() []Definition {
	return []Definition{
		{
			ID: "SR-ANN-CORE-001", Name: "deterministic-hnsw-format-recall-and-replica-local-storage",
			Steps: []Step{
				{
					ID: "api-phase6-contract", Repository: "mycel-api", Command: "python3",
					Args:   []string{"scripts/check-semantic-refactoring-contracts.py"},
					Checks: []string{"phase6-api-contract-alignment"},
				},
				{
					ID: "daemon-hnsw-core", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/hnsw", "./internal/index/storage", "./internal/search/reference", "-run", "^(TestCommittedReferenceRecallAt10|TestANNRecallReferenceContract|TestANNQualificationContract|TestANNQualificationBoundedTopKMatchesExhaustiveReference|TestBuildIsDeterministicAndRejectsDuplicateEntries|TestDiversifiedNeighborSelectionPrefersDistinctDirections|TestConstructionUsesLevelSpecificBoundsAndReciprocalLinks|TestTargetedConnectivityRepairTouchesOnlyConnectorNodes|TestMetricAwareNavigationModesAreBoundedAndDeterministic|TestBuildContextHonorsCancellation|TestSearchSupportsMetricsEligibilityAndSecurityExclusion|TestSearchCandidateBudgetIsHard|TestFormatRoundTripAndFileBackedSearch|TestMappedVectorAdmissionBoundsAndFallsBackWithoutBlocking|TestFormatCurrentPersistsSegmentIdentity|TestFormatCurrentPersistsMetricAwareConstruction|TestFormatReopensTopologyV2AndPreservesSearch|TestFormatReopensLegacyV1AndPreservesSearch|TestFormatCurrentUsesLevelSpecificDegreeBounds|TestFormatCurrentRejectsInvalidNavigationAndSegmentIdentity|TestFormatDetectsSectionCorruptionAndUnknownVersion|TestFormatRejectsMalformedTopologyBeforePublication|TestStorePublishesAndReopensHNSWGeneration|TestStoreReopensPriorHNSWGenerationVersions|TestFailedHNSWReplacementLeavesServingPredecessor|TestStoreReopensLegacyFlatManifestWithoutMaterializerField)$"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"hnsw-build-search-deterministic", "hnsw-reference-recall-at10", "hnsw-format-versioned-checksummed", "hnsw-current-format-level-specific-degree-bounds", "hnsw-current-format-navigation-and-segment-identity", "hnsw-format-v2-reopen-preserved", "hnsw-diversified-selection-and-reciprocal-pruning", "hnsw-targeted-connectivity-repair", "hnsw-metric-aware-navigation-candidates", "hnsw-construction-cancellation-aware", "hnsw-format-v1-reopen-preserved", "hnsw-file-backed-mapped-search-bounded", "hnsw-mapped-search-falls-back-without-blocking", "hnsw-corruption-fails-closed", "hnsw-storage-replica-local-rebuildable", "legacy-flat-reopen-preserved"},
				},
				{
					ID: "controlled-ann-benchmark", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/hnsw", "-run", "^TestControlledANNBenchmarkGate$", "-count=1", "-v"},
					Env:    map[string]string{"GOWORK": "off", "MYCEL_ANN_CONTROLLED_BENCHMARK": "1"},
					Checks: []string{"controlled-arm64-ann-latency-memory-storage-recorded", "adaptive-threshold-candidate-recorded-production-default-disabled"},
				},
			},
		},
		{
			ID: "SR-ANN-STORAGE-001", Name: "atomic-segmented-hnsw-storage-and-bounded-build",
			Steps: []Step{
				{
					ID: "daemon-segmented-hnsw-storage", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/storage", "./internal/index/service", "-run", "^(TestStorePublishesAndReopensAtomicSegmentedHNSWGeneration|TestSegmentedHNSWBuildFailureLeavesPredecessorAndCleansPrivateArtifacts|TestSegmentedHNSWCorruptReplacementLeavesPredecessorServing|TestSegmentedHNSWRejectsMixedConstructionConfiguration|TestSegmentedHNSWCancellationCleansPrivateArtifacts|TestStoreRestartQuarantinesIncompleteSegmentedPrivateBuild|TestSegmentedHNSWCorruptSegmentFencesWholeAggregate|TestBuildWorkerStreamsBoundedHNSWSegmentsAtOneRevision|TestBuildWorkerRejectsOversizedSegmentBeforeVectorMaterialization|TestBuildWorkerSegmentedLeadershipChangePublishesNoPartialGeneration)$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"segmented-generation-atomic-publication", "segmented-generation-all-segments-validated", "segmented-build-streams-one-vector-batch-at-a-time", "segmented-build-single-revision", "segmented-homogeneous-construction-contract", "segmented-oversized-unit-rejected-before-vector-materialization", "segmented-cancellation-cleans-private-artifacts", "segmented-crash-private-build-quarantined", "segmented-corruption-fences-aggregate", "segmented-failure-preserves-predecessor", "segmented-exact-identity-coverage"},
				},
				{
					ID: "controlled-segment-build-memory", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/hnsw", "-run", "^TestControlledANNSegmentBuildMemoryGate$", "-count=1", "-v", "-timeout=20m"},
					Env:    map[string]string{"GOWORK": "off", "MYCEL_ANN_SEGMENT_BUILD_BENCHMARK": "1"},
					Checks: []string{"segment-build-25000x768-peak-heap-within-512mib", "segment-build-output-bounded-and-redacted"},
				},
			},
		},
		{
			ID: "SR-ANN-TUNING-001", Name: "clean-source-representative-and-stress-ann-tuning-evidence",
			Steps: []Step{
				{
					ID: "lab-ann-qualification-contract", Repository: "mycel-lab", Command: "go",
					Args:   []string{"test", "./internal/reliability/spec", "-run", "^(TestSemanticRefactoringBenchmarkQualificationManifest|TestSemanticRefactoringPhase6ApproximateVectorContractFixture)$"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"lab-ann-qualification-manifest-aligned"},
				},
				{
					ID: "ann-tuning-stress", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/hnsw", "-run", "^TestControlledANNTuningEvidence$", "-count=1", "-v", "-timeout=45m"},
					Env:    map[string]string{"GOWORK": "off", "MYCEL_ANN_TUNING_BENCHMARK": "1", "MYCEL_ANN_TUNING_DATASET": "ann-stress-random-ip-100k-768-v1"},
					Checks: []string{"ann-stress-manifest-and-ground-truth-frozen", "ann-stress-100-query-tuning-evidence-recorded"},
				},
				{
					ID: "ann-tuning-manifold", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/hnsw", "-run", "^TestControlledANNTuningEvidence$", "-count=1", "-v", "-timeout=45m"},
					Env:    map[string]string{"GOWORK": "off", "MYCEL_ANN_TUNING_BENCHMARK": "1", "MYCEL_ANN_TUNING_DATASET": "ann-representative-manifold-100k-768-v1"},
					Checks: []string{"ann-manifold-manifest-and-ground-truth-frozen", "ann-manifold-100-query-tuning-evidence-recorded"},
				},
				{
					ID: "ann-tuning-clustered", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/hnsw", "-run", "^TestControlledANNTuningEvidence$", "-count=1", "-v", "-timeout=45m"},
					Env:    map[string]string{"GOWORK": "off", "MYCEL_ANN_TUNING_BENCHMARK": "1", "MYCEL_ANN_TUNING_DATASET": "ann-representative-clustered-100k-768-v1"},
					Checks: []string{"ann-clustered-manifest-and-ground-truth-frozen", "ann-clustered-100-query-tuning-evidence-recorded", "ann-clean-source-hardware-memory-timeout-preflight", "ann-tuning-output-bounded-and-redacted"},
				},
			},
		},
		{
			ID: "SR-ANN-MATRIX-001", Name: "clean-source-ann-selected-evidence-and-runtime-policy",
			Steps: []Step{
				{
					ID: "lab-ann-matrix-contract", Repository: "mycel-lab", Command: "go",
					Args:   []string{"test", "./internal/reliability/spec", "-run", "^(TestSemanticRefactoringBenchmarkQualificationManifest|TestSemanticRefactoringPhase6ApproximateVectorContractFixture)$"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-matrix-contract-aligned"},
				},
				{
					ID: "daemon-ann-runtime-candidate", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/hnsw", "./internal/retrieval/service", "-run", "^(TestMaximumBaseConnectionsSupportsControlledMAnd2MTuning|TestFormatCurrentPersistsControlledBaseConnectionCapacity|TestConnectivityRepairDoesNotPruneNewlyReachedComponent|TestBenchmarkCandidateANNRuntimePolicyRemainsOptIn|TestBenchmarkCandidateANNRuntimePolicyUsesCurrentSafeExactFilteredEnumeration|TestProgressiveANNSegmentSelectionIsDeterministicAndScoreOrdered|TestProgressiveDiagnosticANNRuntimePolicySearchesEverySegmentBeforeBoundedDeepening)$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-matrix-m0-tuning-bounded", "ann-matrix-connectivity-repair-scale-fix", "ann-runtime-candidate-opt-in", "ann-runtime-exact-filter-current-security-safe", "ann-runtime-budget-hard-ceiling-preserved", "ann-runtime-progressive-search-qualification-only", "ann-runtime-progressive-searches-every-segment-before-deepening"},
				},
				{
					ID: "daemon-ann-release-protocol", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/hnsw", "-run", "^(TestReleaseQualificationFinalistContract|TestParseLoadAverage1|TestRunReleaseLoadRecordsBoundedMetrics|TestReleaseDurationSamplesRemainBounded|TestCorrectiveParameterMatrixSearchBoundsProgressiveDeepening|TestNavigationProjectionDeterministicGolden|TestNavigationProjectionValidatesDimensionsWorkspaceAndFiniteValues|TestSignedInt8NavigationEncodingUsesSymmetricBoundedCodes|TestProjectedSignedInt8NavigationPreservesFixtureOrdering|TestReleaseSegmentCoverageOracleTracksIdentityRanges|TestReleaseProgressiveRoutingOracleTracksDeepenedExactRanges|TestParameterMatrixSegmentCoverageMappingUsesSortedIdentityRanges|TestPackedGlobal.*)$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-release-failed-finalist-pinned", "ann-release-environment-preflight-bounded", "ann-release-measurement-protocol-frozen", "ann-release-cold-failure-skips-repeated-load", "ann-release-progressive-diagnostic-bounded", "ann-global-navigation-projection-deterministic", "ann-global-navigation-int8-bounded", "ann-segment-coverage-oracles-bounded", "ann-global-navigation-packed-builder-deterministic", "ann-global-navigation-cross-range-topology", "ann-global-navigation-search-source-bounded", "ann-global-navigation-memory-admission-bounded"},
				},
				{
					ID: "ann-matrix-selected-evidence", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/search/reference", "-run", "^(TestPhase6H6ParameterSelectionBaseline|TestPhase6H8MillionVectorARM64ReleaseBaseline|TestPhase6H8AGlobalNavigationFeasibilityFixturesBaseline|TestPhase6H8APackedGlobalNavigationSourceBaseline|TestPhase6H8AGlobalNavigation100KStressMatrixBaseline)$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-matrix-stress-recall-gate", "ann-matrix-stress-p95-gate", "ann-matrix-stress-no-truncation", "ann-matrix-output-bounded-and-redacted", "ann-release-arm64-million-vector-failure-pinned", "ann-release-arm64-ephemeral-resources-deleted", "ann-global-navigation-fixture-evidence-pinned", "ann-global-navigation-packed-source-evidence-pinned", "ann-global-navigation-stress-matrix-evidence-pinned"},
				},
			},
		},
		{
			ID: "SR-ANN-GLOBAL-MATRIX-001", Name: "packed-global-navigation-100k-feasibility-matrix",
			Steps: []Step{
				{
					ID: "lab-global-navigation-matrix-contract", Repository: "mycel-lab", Command: "go",
					Args:   []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase6ApproximateVectorContractFixture$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-global-navigation-matrix-contract-aligned"},
				},
				{
					ID: "daemon-global-navigation-matrix-source", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/hnsw", "-run", "^(TestGlobalNavigation.*|TestSearchResultReportsUniqueNodesWithoutWeakeningCandidateLedger|TestPackedGlobalFloat32TopologyMatchesObjectGraph)$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-global-navigation-matrix-bounds-tested", "ann-global-navigation-unique-node-accounting-tested", "ann-global-navigation-advancement-gates-tested", "ann-global-navigation-packed-object-topology-equivalent"},
				},
				{
					ID: "controlled-global-navigation-stress-int8-256", Repository: "mycel", Command: "go",
					Args: []string{"test", "./internal/index/hnsw", "-run", "^TestControlledANNGlobalNavigationMatrixEvidence$", "-count=1", "-v", "-timeout=2h"},
					Env: map[string]string{
						"GOWORK": "off", "MYCEL_ANN_GLOBAL_NAVIGATION_MATRIX": "1", "MYCEL_ANN_GLOBAL_NAVIGATION_DATASET": "ann-stress-random-ip-100k-768-v1",
						"MYCEL_ANN_GLOBAL_NAVIGATION_DIMENSIONS": "256", "MYCEL_ANN_GLOBAL_NAVIGATION_ENCODING": "SIGNED_INT8", "MYCEL_ANN_GLOBAL_NAVIGATION_EFFORTS": "200,400,800,1600",
						"MYCEL_ANN_GLOBAL_NAVIGATION_EXACT_THRESHOLD": "256",
					},
					Checks: []string{"ann-global-navigation-stress-int8-256-recorded", "ann-global-navigation-authoritative-reranking-recorded", "ann-global-navigation-recall-at-1-10-100-recorded", "ann-global-navigation-latency-candidates-memory-recorded", "ann-global-navigation-output-bounded-and-redacted"},
				},
			},
		},
		{
			ID: "SR-ANN-GLOBAL-TOPOLOGY-001", Name: "full-dimensional-global-hnsw-topology-upper-bound",
			Steps: []Step{
				{
					ID: "lab-global-topology-contract", Repository: "mycel-lab", Command: "go",
					Args:   []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase6ApproximateVectorContractFixture$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-global-topology-contract-aligned"},
				},
				{
					ID: "daemon-global-topology-source", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/hnsw", "-run", "^(TestPackedGlobalUpperLayerBeamIsBoundedAndDeterministic|TestGlobalNavigationMatrixConfigurationIsBounded|TestGlobalNavigationQualifiedEffortsRequireEveryGate)$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-global-upper-layer-beam-bounded", "ann-global-upper-layer-beam-deterministic", "ann-global-topology-configuration-bounded"},
				},
				{
					ID: "controlled-global-topology-full-m16-beam64", Repository: "mycel", Command: "go",
					Args: []string{"test", "./internal/index/hnsw", "-run", "^TestControlledANNGlobalNavigationMatrixEvidence$", "-count=1", "-v", "-timeout=2h"},
					Env: map[string]string{
						"GOWORK": "off", "MYCEL_ANN_GLOBAL_NAVIGATION_MATRIX": "1", "MYCEL_ANN_GLOBAL_NAVIGATION_DATASET": "ann-stress-random-ip-100k-768-v1",
						"MYCEL_ANN_GLOBAL_NAVIGATION_DIMENSIONS": "768", "MYCEL_ANN_GLOBAL_NAVIGATION_ENCODING": "FLOAT32", "MYCEL_ANN_GLOBAL_NAVIGATION_M": "16",
						"MYCEL_ANN_GLOBAL_NAVIGATION_EF_CONSTRUCTION": "200", "MYCEL_ANN_GLOBAL_NAVIGATION_UPPER_BEAM": "64", "MYCEL_ANN_GLOBAL_NAVIGATION_EFFORTS": "800,1600",
						"MYCEL_ANN_GLOBAL_NAVIGATION_EXACT_THRESHOLD": "256",
					},
					Checks: []string{"ann-global-full-dimensional-m16-upper-bound-recorded", "ann-global-upper-beam-recall-recorded", "ann-global-upper-beam-latency-recorded", "ann-global-upper-beam-zero-truncation-recorded", "ann-global-upper-beam-output-bounded-and-redacted"},
				},
			},
		},
		{
			ID: "SR-ANN-GLOBAL-DENSE-001", Name: "full-dimensional-global-hnsw-dense-topology-upper-bound",
			Steps: []Step{
				{
					ID: "lab-global-dense-contract", Repository: "mycel-lab", Command: "go",
					Args:   []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase6ApproximateVectorContractFixture$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-global-dense-contract-aligned"},
				},
				{
					ID: "daemon-global-dense-source", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/hnsw", "-run", "^(TestPackedGlobalUpperLayerBeamIsBoundedAndDeterministic|TestGlobalNavigationMatrixConfigurationIsBounded|TestGlobalNavigationQualifiedEffortsRequireEveryGate)$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-global-dense-configuration-bounded", "ann-global-dense-upper-beam-bounded"},
				},
				{
					ID: "controlled-global-dense-full-m32-efc400", Repository: "mycel", Command: "go",
					Args: []string{"test", "./internal/index/hnsw", "-run", "^TestControlledANNGlobalNavigationMatrixEvidence$", "-count=1", "-v", "-timeout=4h"},
					Env: map[string]string{
						"GOWORK": "off", "MYCEL_ANN_GLOBAL_NAVIGATION_MATRIX": "1", "MYCEL_ANN_GLOBAL_NAVIGATION_DATASET": "ann-stress-random-ip-100k-768-v1",
						"MYCEL_ANN_GLOBAL_NAVIGATION_DIMENSIONS": "768", "MYCEL_ANN_GLOBAL_NAVIGATION_ENCODING": "FLOAT32", "MYCEL_ANN_GLOBAL_NAVIGATION_M": "32",
						"MYCEL_ANN_GLOBAL_NAVIGATION_EF_CONSTRUCTION": "400", "MYCEL_ANN_GLOBAL_NAVIGATION_UPPER_BEAM": "64", "MYCEL_ANN_GLOBAL_NAVIGATION_EFFORTS": "800,1600",
						"MYCEL_ANN_GLOBAL_NAVIGATION_EXACT_THRESHOLD": "256",
					},
					Checks: []string{"ann-global-full-dimensional-m32-upper-bound-recorded", "ann-global-dense-recall-recorded", "ann-global-dense-latency-recorded", "ann-global-dense-zero-truncation-recorded", "ann-global-dense-output-bounded-and-redacted"},
				},
			},
		},
		{
			ID: "SR-ANN-VAMANA-001", Name: "full-dimensional-vamana-stress-upper-bound",
			Steps: []Step{
				{
					ID: "lab-vamana-contract", Repository: "mycel-lab", Command: "go",
					Args:   []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase6ApproximateVectorContractFixture$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-vamana-contract-aligned"},
				},
				{
					ID: "daemon-vamana-source", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/vamana", "-run", "^(TestConfigurationAndAdmissionAreBounded|TestGraphIsDeterministicReachableAndPinned|TestSearchIsBoundedAuthorizedEligibleAndCancelable|TestBuildHonorsCancellation|TestMatrixConfigurationIsBounded|TestQualifiedMatrixEffortsRequireEveryGate)$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-vamana-deterministic", "ann-vamana-reachable", "ann-vamana-security-bounded", "ann-vamana-admission-bounded"},
				},
				{
					ID: "controlled-vamana-r64-l200", Repository: "mycel", Command: "go",
					Args: []string{"test", "./internal/index/vamana", "-run", "^TestControlledVamanaMatrixEvidence$", "-count=1", "-v", "-timeout=5h30m"},
					Env: map[string]string{
						"GOWORK": "off", "MYCEL_ANN_VAMANA_MATRIX": "1", "MYCEL_ANN_VAMANA_DATASET": "ann-stress-random-ip-100k-768-v1",
						"MYCEL_ANN_VAMANA_R": "64", "MYCEL_ANN_VAMANA_L_BUILD": "200", "MYCEL_ANN_VAMANA_ALPHA": "1.2", "MYCEL_ANN_VAMANA_PASSES": "2",
						"MYCEL_ANN_VAMANA_EFFORTS": "400,800,1600", "MYCEL_ANN_VAMANA_EXACT_THRESHOLD": "256",
					},
					Checks: []string{"ann-vamana-full-dimensional-upper-bound-recorded", "ann-vamana-recall-recorded", "ann-vamana-latency-recorded", "ann-vamana-zero-truncation-recorded", "ann-vamana-output-bounded-and-redacted"},
				},
			},
		},
		{
			ID: "SR-ANN-VAMANA-DENSE-001", Name: "full-dimensional-vamana-construction-upper-bound",
			Steps: []Step{
				{
					ID: "lab-vamana-dense-contract", Repository: "mycel-lab", Command: "go",
					Args:   []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase6ApproximateVectorContractFixture$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-vamana-dense-contract-aligned"},
				},
				{
					ID: "daemon-vamana-dense-source", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/vamana", "-run", "^(TestConfigurationAndAdmissionAreBounded|TestGraphIsDeterministicReachableAndPinned|TestSearchIsBoundedAuthorizedEligibleAndCancelable|TestMatrixConfigurationIsBounded|TestQualifiedMatrixEffortsRequireEveryGate)$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-vamana-dense-deterministic", "ann-vamana-dense-search-workspace-bounded", "ann-vamana-dense-admission-bounded"},
				},
				{
					ID: "controlled-vamana-r64-l400", Repository: "mycel", Command: "go",
					Args: []string{"test", "./internal/index/vamana", "-run", "^TestControlledVamanaMatrixEvidence$", "-count=1", "-v", "-timeout=6h"},
					Env: map[string]string{
						"GOWORK": "off", "MYCEL_ANN_VAMANA_MATRIX": "1", "MYCEL_ANN_VAMANA_DATASET": "ann-stress-random-ip-100k-768-v1",
						"MYCEL_ANN_VAMANA_R": "64", "MYCEL_ANN_VAMANA_L_BUILD": "400", "MYCEL_ANN_VAMANA_ALPHA": "1.2", "MYCEL_ANN_VAMANA_PASSES": "2",
						"MYCEL_ANN_VAMANA_EFFORTS": "400,800,1600", "MYCEL_ANN_VAMANA_EXACT_THRESHOLD": "256",
					},
					Checks: []string{"ann-vamana-construction-l400-upper-bound-recorded", "ann-vamana-dense-recall-recorded", "ann-vamana-dense-latency-recorded", "ann-vamana-dense-zero-truncation-recorded", "ann-vamana-dense-output-bounded-and-redacted"},
				},
			},
		},
		{
			ID: "SR-ANN-IVF-001", Name: "full-dimensional-ivf-routing-upper-bound",
			Steps: []Step{
				{
					ID: "lab-ivf-contract", Repository: "mycel-lab", Command: "go",
					Args:   []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase6ApproximateVectorContractFixture$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-ivf-contract-aligned"},
				},
				{
					ID: "daemon-ivf-source", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/ivf", "-run", "^(TestConfigurationAndAdmissionAreBounded|TestGraphIsDeterministicAndPinned|TestSearchIsBoundedAuthorizedEligibleAndCancelable|TestBuildHonorsCancellationAndSortedPopulation|TestMatrixConfigurationIsBounded|TestQualifiedMatrixNProbesRequireEveryGate)$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-ivf-deterministic", "ann-ivf-routing-bounded", "ann-ivf-security-bounded", "ann-ivf-admission-bounded"},
				},
				{
					ID: "controlled-ivf-flat-256", Repository: "mycel", Command: "go",
					Args: []string{"test", "./internal/index/ivf", "-run", "^TestControlledIVFMatrixEvidence$", "-count=1", "-v", "-timeout=4h"},
					Env: map[string]string{
						"GOWORK": "off", "MYCEL_ANN_IVF_MATRIX": "1", "MYCEL_ANN_IVF_DATASET": "ann-stress-random-ip-100k-768-v1",
						"MYCEL_ANN_IVF_LISTS": "256", "MYCEL_ANN_IVF_TRAINING_SAMPLES": "16384", "MYCEL_ANN_IVF_TRAINING_ITERATIONS": "8",
						"MYCEL_ANN_IVF_NPROBES": "64,128,192,224,240,256", "MYCEL_ANN_IVF_CANDIDATE_LIMIT": "1600", "MYCEL_ANN_IVF_EXACT_THRESHOLD": "256",
					},
					Checks: []string{"ann-ivf-flat-routing-upper-bound-recorded", "ann-ivf-recall-recorded", "ann-ivf-latency-recorded", "ann-ivf-zero-truncation-recorded", "ann-ivf-pq-not-built", "ann-ivf-output-bounded-and-redacted"},
				},
			},
		},
		{
			ID: "SR-ANN-IVF-PQ-001", Name: "deterministic-ivf-pq-stress-upper-bound",
			Steps: []Step{
				{
					ID: "lab-ivf-pq-contract", Repository: "mycel-lab", Command: "go",
					Args:   []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase6ApproximateVectorContractFixture$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-ivf-pq-contract-aligned"},
				},
				{
					ID: "daemon-ivf-pq-source", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/ivf", "-run", "^(TestPQConfigurationAdmissionAndProjectionAreBounded|TestPQGraphIsDeterministicAndPinned|TestPQSearchIsBoundedAuthorizedEligibleAndCancelable|TestPQBuildHonorsCancellation|TestPQMatrixConfigurationIsBounded|TestQualifiedMatrixNProbesRequireEveryGate)$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-ivf-pq-deterministic", "ann-ivf-pq-security-bounded", "ann-ivf-pq-admission-bounded", "ann-ivf-pq-cancellation-bounded"},
				},
				{
					ID: "controlled-ivf-pq-m96", Repository: "mycel", Command: "go",
					Args: []string{"test", "./internal/index/ivf", "-run", "^TestControlledIVFPQMatrixEvidence$", "-count=1", "-v", "-timeout=4h"},
					Env: map[string]string{
						"GOWORK": "off", "MYCEL_ANN_IVF_PQ_MATRIX": "1", "MYCEL_ANN_IVF_DATASET": "ann-stress-random-ip-100k-768-v1",
						"MYCEL_ANN_IVF_LISTS": "256", "MYCEL_ANN_IVF_TRAINING_SAMPLES": "16384", "MYCEL_ANN_IVF_TRAINING_ITERATIONS": "8",
						"MYCEL_ANN_IVF_PQ_SUBQUANTIZERS": "96", "MYCEL_ANN_IVF_PQ_TRAINING_SAMPLES": "4096", "MYCEL_ANN_IVF_PQ_TRAINING_ITERATIONS": "4",
						"MYCEL_ANN_IVF_NPROBES": "128,160,192,224", "MYCEL_ANN_IVF_CANDIDATE_LIMIT": "3200", "MYCEL_ANN_IVF_EXACT_THRESHOLD": "256",
					},
					Checks: []string{"ann-ivf-pq-upper-bound-recorded", "ann-ivf-pq-recall-recorded", "ann-ivf-pq-latency-recorded", "ann-ivf-pq-zero-truncation-recorded", "ann-ivf-pq-million-projection-recorded", "ann-ivf-pq-output-bounded-and-redacted"},
				},
			},
		},
		{
			ID: "SR-ANN-IVF-PQ-SCALE-001", Name: "ivf-pq-scale-oriented-list-probe-screen",
			Steps: []Step{
				{
					ID: "lab-ivf-pq-scale-contract", Repository: "mycel-lab", Command: "go",
					Args:   []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase6ApproximateVectorContractFixture$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-ivf-pq-scale-contract-aligned"},
				},
				{
					ID: "daemon-ivf-pq-compact-source", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/ivf", "-run", "^(TestCompactPQBuilderMatchesTwoStageBuilder|TestCompactPQMillionVectorAdmissionIsBounded|TestCompactPQBuilderHonorsCancellationAndSortedIdentity|TestPQMatrixConfigurationIsBounded)$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-ivf-pq-compact-deterministic", "ann-ivf-pq-compact-admission-bounded", "ann-ivf-pq-compact-cancellation-bounded"},
				},
				{
					ID: "controlled-ivf-pq-scale-1024", Repository: "mycel", Command: "go",
					Args: []string{"test", "./internal/index/ivf", "-run", "^TestControlledIVFPQMatrixEvidence$", "-count=1", "-v", "-timeout=4h"},
					Env: map[string]string{
						"GOWORK": "off", "MYCEL_ANN_IVF_PQ_MATRIX": "1", "MYCEL_ANN_IVF_DATASET": "ann-stress-random-ip-100k-768-v1",
						"MYCEL_ANN_IVF_LISTS": "1024", "MYCEL_ANN_IVF_TRAINING_SAMPLES": "32768", "MYCEL_ANN_IVF_TRAINING_ITERATIONS": "8",
						"MYCEL_ANN_IVF_PQ_SUBQUANTIZERS": "96", "MYCEL_ANN_IVF_PQ_TRAINING_SAMPLES": "4096", "MYCEL_ANN_IVF_PQ_TRAINING_ITERATIONS": "4",
						"MYCEL_ANN_IVF_NPROBES": "64,128,192,256,384,512", "MYCEL_ANN_IVF_CANDIDATE_LIMIT": "3200", "MYCEL_ANN_IVF_EXACT_THRESHOLD": "256",
					},
					Checks: []string{"ann-ivf-pq-scale-recall-recorded", "ann-ivf-pq-scale-latency-recorded", "ann-ivf-pq-scale-candidate-fraction-recorded", "ann-ivf-pq-scale-zero-truncation-recorded", "ann-ivf-pq-scale-output-bounded-and-redacted"},
				},
			},
		},
		{
			ID: "SR-ANN-IVF-PQ-SPHERICAL-001", Name: "spherical-inner-product-ivf-pq-scale-control",
			Steps: []Step{
				{
					ID: "lab-ivf-pq-spherical-contract", Repository: "mycel-lab", Command: "go",
					Args:   []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase6ApproximateVectorContractFixture$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-ivf-pq-spherical-contract-aligned"},
				},
				{
					ID: "daemon-ivf-pq-spherical-source", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/ivf", "-run", "^(TestCompactSphericalPQBuilderIsDeterministicAndSearchable|TestCompactPQMillionVectorAdmissionIsBounded|TestPQSearchIsBoundedAuthorizedEligibleAndCancelable|TestQualifiedMatrixNProbesRequireEveryGate)$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-ivf-pq-spherical-deterministic", "ann-ivf-pq-spherical-security-bounded", "ann-ivf-pq-spherical-admission-bounded"},
				},
				{
					ID: "controlled-ivf-pq-spherical-1024", Repository: "mycel", Command: "go",
					Args: []string{"test", "./internal/index/ivf", "-run", "^TestControlledIVFSphericalPQMatrixEvidence$", "-count=1", "-v", "-timeout=4h"},
					Env: map[string]string{
						"GOWORK": "off", "MYCEL_ANN_IVF_PQ_SPHERICAL_MATRIX": "1", "MYCEL_ANN_IVF_DATASET": "ann-stress-random-ip-100k-768-v1",
						"MYCEL_ANN_IVF_LISTS": "1024", "MYCEL_ANN_IVF_TRAINING_SAMPLES": "32768", "MYCEL_ANN_IVF_TRAINING_ITERATIONS": "8",
						"MYCEL_ANN_IVF_PQ_SUBQUANTIZERS": "96", "MYCEL_ANN_IVF_PQ_TRAINING_SAMPLES": "4096", "MYCEL_ANN_IVF_PQ_TRAINING_ITERATIONS": "4",
						"MYCEL_ANN_IVF_NPROBES": "16,32,64,128,192,256", "MYCEL_ANN_IVF_CANDIDATE_LIMIT": "3200", "MYCEL_ANN_IVF_EXACT_THRESHOLD": "256",
					},
					Checks: []string{"ann-ivf-pq-spherical-recall-recorded", "ann-ivf-pq-spherical-latency-recorded", "ann-ivf-pq-spherical-candidate-fraction-recorded", "ann-ivf-pq-spherical-zero-truncation-recorded", "ann-ivf-pq-spherical-output-bounded-and-redacted"},
				},
			},
		},
		{
			ID: "SR-ANN-IVF-PQ-FORMAT-001", Name: "checksummed-ivf-pq-format-and-recovery",
			Steps: []Step{
				{
					ID: "lab-ivf-pq-format-contract", Repository: "mycel-lab", Command: "go",
					Args:   []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase6ApproximateVectorContractFixture$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-ivf-pq-format-contract-aligned"},
				},
				{
					ID: "daemon-ivf-pq-format", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/ivf", "-run", "^TestPQFormat", "-count=1", "-v"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-ivf-pq-format-deterministic", "ann-ivf-pq-format-checksummed", "ann-ivf-pq-format-bound", "ann-ivf-pq-format-corruption-fenced", "ann-ivf-pq-format-cancellation-safe"},
				},
				{
					ID: "daemon-ivf-pq-format-race", Repository: "mycel", Command: "go",
					Args:   []string{"test", "-race", "./internal/index/ivf", "-run", "^TestPQFormat", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-ivf-pq-format-race-clean"},
				},
			},
		},
		{
			ID: "SR-ANN-EXECUTION-001", Name: "approximate-auto-authoritative-reranking-and-security",
			Steps: []Step{
				{
					ID: "daemon-approximate-retrieval", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/hnsw", "./internal/retrieval/model", "./internal/retrieval/service", "-run", "^(TestSearchContextStopsTraversalAfterCancellation|TestPolicyKeepsCoverageAccuracyAndPartialResultsIndependent|TestSegmentedHNSWPreservesExactCoverageAndSupportsApproximateExecution|TestSegmentedANNMergeMatchesExactAuthoritativeReference|TestSegmentedANNSearchUsesBoundedConcurrency|TestSegmentedApproximateCandidateBudgetUsesExplicitPartialPolicy|TestSegmentedApproximateTraversalExcludesCurrentlyErasedEntity|TestApproximateHNSWReranksAuthoritativeVectorsAndReportsAccuracy|TestAutoUsesExactFlatPathAndPreservesRequestedAccuracy|TestApproximateIndexOnlyRejectsFlatGenerationBeforeVectorReads|TestApproximateSnapshotCompleteCombinesANNBaseAndExactPending|TestApproximateFilterTraversesAuthorizedPopulationButPublishesOnlyEligibleEntities|TestApproximateTraversalExcludesCurrentlyErasedEntity|TestApproximateCandidateBudgetHonorsPartialResultPolicy|TestApproximateRejectsFineGrainedSecurityPopulation|TestApproximateRechecksSecurityBeforeTraversal|TestCorruptGenerationIsFencedBeforeRetrievalFailsClosed|TestExactRetrievalUsesHNSWIdentitySectionButAuthoritativeScores)$"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"approximate-and-auto-functional", "ann-candidates-authoritatively-reranked", "requested-achieved-accuracy-independent", "snapshot-complete-combines-ann-and-exact-pending", "current-erasure-excluded-before-traversal", "fine-grained-population-fails-closed", "exact-semantics-do-not-use-ann-scores", "segmented-ann-functional", "segmented-ann-merge-authoritative-rerank-once", "segmented-ann-concurrency-bounded", "segmented-ann-execution-budget-explicit", "segmented-ann-deadline-cancellation", "segmented-current-erasure-excluded"},
				},
				{
					ID: "daemon-approximate-api", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/daemon/api/client", "./internal/daemon/api/structured", "-run", "^(TestRetrievalPolicyAccuracyRoundTripsApproximateAndAuto|TestExplainRetrievalReportsReadOnlyPreconditionWithoutExecution|TestExecuteRetrievalRejectsReadWriteTransactionBeforeRetrievalWork|TestRetrievalErrorUsesStableTypedDetailsWithoutCauseText)$"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"approximate-policy-round-trips", "explain-remains-side-effect-free", "read-write-rejected-before-ann-work", "structured-errors-remain-bounded"},
				},
			},
		},
		{
			ID: "SR-ANN-RECOVERY-001", Name: "segmented-restart-corruption-promotion-and-security-recovery",
			Steps: []Step{
				{
					ID: "daemon-adaptive-recovery", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/index/service", "./internal/index/storage", "./internal/retrieval/service", "-run", "^(TestBenchmarkCandidateAdaptiveGenerationPolicyUsesRecordedSmallScaleThresholds|TestAdaptiveGenerationPolicyUsesHysteresis|TestAdaptiveGenerationPolicyHonorsImmutablePermissions|TestBuildWorkerBuildsHNSWFromAuthoritativeSnapshot|TestBuildWorkerStreamsBoundedHNSWSegmentsAtOneRevision|TestBuildWorkerAdaptivelyReplacesFlatAndHNSWWithHysteresis|TestBuildWorkerPromotedReplicaRebuildsHNSWWithNewFence|TestBuildWorkerPromotedReplicaRebuildsLostSegmentedHNSWWithNewFence|TestBuildWorkerReplacementRetainsPinnedPredecessor|TestBuildWorkerLeadershipChangeLeavesPredecessorServing|TestHNSWBuildMemoryEstimateFailsClosed|TestStorePublishesAndReopensAtomicSegmentedHNSWGeneration|TestSegmentedHNSWCorruptReplacementLeavesPredecessorServing|TestStoreRestartMissingSegmentFencesWholeAggregate|TestSegmentedHNSWCancellationCleansPrivateArtifacts|TestStoreRestartQuarantinesIncompleteSegmentedPrivateBuild|TestSegmentedHNSWCorruptSegmentFencesWholeAggregate|TestSegmentedApproximateErasureDuringTraversalPreventsScoringAndPublication|TestSegmentedApproximateRevocationDuringTraversalPreventsScoringAndPublication)$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"adaptive-switching-uses-hysteresis", "adaptive-switching-creates-new-generation", "failed-replacement-preserves-predecessor", "promoted-replica-rebuilds-hnsw", "hnsw-build-memory-bounded", "segmented-restart-searches-all-segments", "missing-or-corrupt-segment-fences-aggregate", "corrupt-segment-replacement-preserves-predecessor", "segmented-promotion-rebuilds-lost-local-generation", "segmented-revocation-prevents-authoritative-scoring", "segmented-erasure-prevents-authoritative-scoring", "cancelled-segment-build-cleans-private-artifacts"},
				},
				{
					ID: "daemon-ann-race", Repository: "mycel", Command: "go",
					Args:   []string{"test", "-race", "./internal/index/hnsw", "./internal/index/storage", "./internal/index/service", "./internal/retrieval/service"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"ann-index-storage-retrieval-race-safe", "physical-work-outside-authoritative-apply"},
				},
			},
		},
		{
			ID: "SR-ANN-CLIENTS-001", Name: "sdk-console-approximate-operability-and-evidence-isolation",
			Steps: []Step{
				{ID: "go-sdk-ann-contracts", Repository: "mycel-go-sdk", Command: "go", Args: []string{"test", "./...", "-run", "^(TestHNSWConstructionOptionsValidateBoundsAndPreserveOmission|TestRetrievalPolicyAndCoverageBudgetRemainIndependent)$"}, Env: map[string]string{"GOWORK": "off"}, Checks: []string{"go-sdk-hnsw-construction-builder", "go-sdk-approximate-auto-policy-builder"}},
				{ID: "rust-sdk-ann-contracts", Repository: "mycel-rust-sdk", Command: "cargo", Args: []string{"test", "-p", "mycel-sdk", "hnsw_construction_options_validate_bounds_and_preserve_omission"}, Checks: []string{"rust-sdk-hnsw-construction-builder"}},
				{ID: "rust-sdk-accuracy-contracts", Repository: "mycel-rust-sdk", Command: "cargo", Args: []string{"test", "-p", "mycel-sdk", "policies_keep_accuracy_coverage_and_partial_results_independent"}, Checks: []string{"rust-sdk-approximate-auto-policy-builder"}},
				{ID: "console-ann-workflow", Repository: "mycel-console", Command: "npm", Args: []string{"test", "--", "--runInBand", "src/features/retrieval/pages/ExactRetrievalPage.test.tsx", "src/features/intelligence/indexes/pages/IndexesPage.test.tsx"}, Env: map[string]string{"CI": "1"}, Checks: []string{"console-requested-achieved-accuracy-rendered", "console-hnsw-version-configuration-rendered", "console-continuations-remain-local-handles"}},
				{ID: "console-tauri-ann-boundary", Repository: "mycel-console", Command: "cargo", Args: []string{"test", "--manifest-path", "src-tauri/Cargo.toml", "commands::retrieval::tests::", "--", "--nocapture"}, Checks: []string{"console-accuracy-input-typed", "console-raw-vectors-and-tokens-remain-private"}},
				{ID: "lab-phase6-contract", Repository: "mycel-lab", Command: "go", Args: []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase6"}, Env: map[string]string{"GOWORK": "off"}, Checks: []string{"phase6-redacted-bounded-clean-source-evidence"}},
			},
		},
	}
}

func DefinitionByID(id string) (Definition, bool) {
	for _, definition := range Definitions() {
		if definition.ID == id {
			return definition, true
		}
	}
	return Definition{}, false
}

func DefinitionIDs() []string {
	definitions := Definitions()
	ids := make([]string, 0, len(definitions))
	for _, definition := range definitions {
		ids = append(ids, definition.ID)
	}
	return ids
}

func repositoryDirectory(name string) (string, error) {
	directory, ok := repositoryDirectories[name]
	if !ok {
		return "", fmt.Errorf("unsupported Phase 6 scenario repository %q", name)
	}
	return directory, nil
}

func validateDefinition(definition Definition) error {
	if definition.ID == "" || definition.Name == "" || len(definition.Steps) == 0 {
		return fmt.Errorf("invalid Phase 6 scenario definition %+v", definition)
	}
	stepIDs := map[string]struct{}{}
	for _, step := range definition.Steps {
		if step.ID == "" || step.Repository == "" || step.Command == "" {
			return fmt.Errorf("scenario %s has an incomplete step", definition.ID)
		}
		if _, duplicate := stepIDs[step.ID]; duplicate {
			return fmt.Errorf("scenario %s repeats step %s", definition.ID, step.ID)
		}
		stepIDs[step.ID] = struct{}{}
		if _, ok := allowedCommands[step.Command]; !ok {
			return fmt.Errorf("scenario %s step %s uses non-allowlisted command %q", definition.ID, step.ID, step.Command)
		}
		if _, err := repositoryDirectory(step.Repository); err != nil {
			return err
		}
		if len(step.Args) == 0 || len(step.Checks) == 0 {
			return fmt.Errorf("scenario %s step %s has no arguments or checks", definition.ID, step.ID)
		}
	}
	return nil
}

func sortedChecks(steps []Step) []string {
	seen := map[string]struct{}{}
	for _, step := range steps {
		for _, check := range step.Checks {
			seen[check] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for check := range seen {
		out = append(out, check)
	}
	sort.Strings(out)
	return out
}
