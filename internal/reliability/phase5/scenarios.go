package phase5

import (
	"fmt"
	"sort"
)

const (
	ContractID          = "myceldb-semantic-refactoring-2.0"
	ContractFixturePath = "mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-5-exact-retrieval-v1.json"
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
			ID:   "SR-RETRIEVAL-INDEX-001",
			Name: "authoritative-index-catalog-and-rebuildable-flat-generations",
			Steps: []Step{
				{
					ID:         "api-contracts",
					Repository: "mycel-api",
					Command:    "python3",
					Args:       []string{"scripts/check-semantic-refactoring-contracts.py"},
					Checks:     []string{"phase5-api-contract-alignment"},
				},
				{
					ID:         "daemon-index-catalog-flat-storage",
					Repository: "mycel",
					Command:    "go",
					Args: []string{
						"test", "./internal/index/model", "./internal/index/service", "./internal/index/flat", "./internal/index/storage", "-run",
						"^(TestIndexCatalogLifecycleReplayAndHistoricalReads|TestFinishOperationMarksPreparingVersionReadyAndReplaysExactly|TestFlatFormatRoundTripStoresOnlySortedEmbeddingIdentities|TestFlatFormatRejectsDuplicateAndCorruptEntries|TestFlatFormatRejectsUnknownVersionAndIdentityMismatch|TestStorePublishesReplacesPinsAndRecoversGenerations|TestProjectionPublicationRollbackPreservesPreviousGeneration|TestStoreQuarantinesCorruptActiveGenerationAndFailsClosed|TestBuildWorkerJournalGapUsesFreshRebuild|TestBuildWorkerCheckpointFailureExposesNoPartialGeneration|TestBuildWorkerLeadershipChangeLeavesPredecessorServing|TestBuildWorkerReplacementRetainsPinnedPredecessor|TestBuildWorkerRetireOperationWaitsForPinnedReaders|TestBuildWorkerQuarantinesAndRebuildsRuntimeCorruption|TestBuildWorkerPromotedLeaderRebuildsWithNewFence|TestProjectionActivationReadinessRequiresCompleteCurrentCoverage)$",
					},
					Env: map[string]string{"GOWORK": "off"},
					Checks: []string{
						"logical-index-lifecycle-is-authoritative",
						"flat-generations-store-identities-not-score-authority",
						"generation-publication-is-atomic",
						"rebuildable-corruption-is-quarantined",
						"activation-requires-complete-local-readiness",
						"pinned-generations-delay-retirement",
					},
				},
			},
		},
		{
			ID:   "SR-RETRIEVAL-EXECUTION-001",
			Name: "exact-retrieval-policy-security-and-continuation-contracts",
			Steps: []Step{
				{
					ID:         "daemon-exact-retrieval",
					Repository: "mycel",
					Command:    "go",
					Args: []string{
						"test", "./internal/retrieval/model", "./internal/retrieval/security", "./internal/retrieval/service", "-run",
						"^(TestCoverageBudgetsUseAcceptedDefaultsAndCallerLowering|TestPolicyKeepsCoverageAccuracyAndPartialResultsIndependent|TestPrincipalControllerRecheckDetectsAuthorizationRevisionChange|TestPrincipalControllerFailsClosedWithoutAuthorizedEntityEnumerator|TestExactReadViewCoveragePoliciesRemainIndependent|TestSnapshotCompleteUsesFullFallbackOrExplicitPartialResult|TestSnapshotCompleteFailsAtEveryVectorCoverageLimit|TestIndexOnlyWithoutIndexFailsBeforePopulationOrVectorWork|TestMixedSecurityFallbackAuthorizesEntitiesBeforePopulationOrVectorAccess|TestAuthorizationAndSecurityOverlayChangesAbortFinalization|TestExactOperatorsUseInclusiveThresholdStableTiesAndMaximumEntityAggregation|TestResolveQueryEmbeddingInvokesProviderOnceAndReauthorizesReuse|TestResolveTypedQueryVectorNeverTouchesInference|TestNaturalLanguageMaterializedPagesDoNotRepeatProvider|TestRetainedQueryVectorNeverAppearsInCursorToken|TestContinuationBindingRequiresOneFixedSnapshot)$",
					},
					Env: map[string]string{"GOWORK": "off"},
					Checks: []string{
						"coverage-freshness-accuracy-partial-independent",
						"index-only-never-waits-or-falls-back",
						"snapshot-complete-exact-proves-authorized-coverage",
						"fine-grained-fallback-authorizes-identities-first",
						"typed-vectors-never-invoke-inference",
						"natural-language-pagination-invokes-provider-once",
						"current-security-rechecked-before-finalization",
					},
				},
				{
					ID:         "daemon-retrieval-apis",
					Repository: "mycel",
					Command:    "go",
					Args: []string{
						"test", "./internal/daemon/api/client", "./internal/daemon/api/admin", "./internal/daemon/api/structured", "-run",
						"^(TestTransactionLocalRetrievalRejectedBeforeQueryEngineEffects|TestTransactionLocalRetrievalExplainIsSideEffectFree|TestExecuteRetrievalRejectsReadWriteTransactionBeforeRetrievalWork|TestExecuteRetrievalContinuationNeedsNoRepeatedRetrievalSpec|TestExplainRetrievalReportsReadOnlyPreconditionWithoutExecution|TestAdminIndexListUsesOpaqueRequestBoundPaginationAndExactCapability|TestRetrievalMaintenanceReconciliationIsIdempotentAndUsesExactCapability|TestRetrievalMaintenanceListTokenIsOpaqueAndRequestBound|TestRetrievalMaintenanceCancelStopsNodeLocalWork|TestRetrievalErrorUsesStableTypedDetailsWithoutCauseText|TestRetrievalLimitErrorCarriesBoundedLimitIdentity)$",
					},
					Env: map[string]string{"GOWORK": "off"},
					Checks: []string{
						"read-write-rejected-before-retrieval-effects",
						"explain-is-side-effect-free",
						"exact-capabilities-enforced",
						"pagination-and-watch-tokens-opaque-and-request-bound",
						"structured-errors-typed-bounded-and-secret-free",
					},
				},
			},
		},
		{
			ID:   "SR-RETRIEVAL-RECOVERY-001",
			Name: "continuation-restart-corruption-and-maintenance-recovery",
			Steps: []Step{
				{
					ID:         "daemon-continuation-recovery",
					Repository: "mycel",
					Command:    "go",
					Args: []string{
						"test", "./internal/session/service", "./internal/retrieval/service", "-run",
						"^(TestRetainedContinuationIsOpaqueBoundAndDoesNotExtendLease|TestRetainedContinuationDistinguishesCursorAndSnapshotExpiry|TestRetainedContinuationSurvivesRestartWithPersistentKey|TestRetainedContinuationNearCapacitySurvivesRestart|TestCorruptRetainedContinuationFileIsQuarantined|TestContinuationStoreDoesNotHoldSessionMutexDuringPersistence|TestRetainedContinuationCapacityAndExactReplay|TestMaterializedContinuationSurvivesServerRestart|TestMaterializedContinuationUsesOneRetainedStateAcrossManyPages|TestContinuationFailuresMapToStableRetrievalReasons)$",
					},
					Env: map[string]string{"GOWORK": "off"},
					Checks: []string{
						"continuation-fixed-lease-survives-restart",
						"cursor-and-snapshot-expiry-remain-distinct",
						"corrupt-retained-state-is-quarantined",
						"continuation-persistence-does-not-hold-session-lock",
						"retained-state-accounting-is-bounded",
					},
				},
				{
					ID:         "daemon-maintenance-race",
					Repository: "mycel",
					Command:    "go",
					Args: []string{
						"test", "-race", "./internal/index/service", "./internal/session/service", "./internal/daemon/api/admin", "-run",
						"^(TestBuildWorkerReplacementRetainsPinnedPredecessor|TestBuildWorkerQuarantinesAndRebuildsRuntimeCorruption|TestContinuationStoreDoesNotHoldSessionMutexDuringPersistence|TestRetrievalMaintenanceCancelStopsNodeLocalWork)$",
					},
					Env: map[string]string{"GOWORK": "off"},
					Checks: []string{
						"maintenance-and-continuation-race-safety",
						"physical-work-remains-outside-authoritative-apply",
					},
				},
			},
		},
		{
			ID:   "SR-RETRIEVAL-CLIENTS-001",
			Name: "sdk-console-operability-and-sensitive-evidence-isolation",
			Steps: []Step{
				{
					ID:         "go-sdk-retrieval-contracts",
					Repository: "mycel-go-sdk",
					Command:    "go",
					Args: []string{
						"test", "./...", "-run",
						"^(TestIndexLifecycleRejectsMissingIdentityBeforeTransport|TestActivateIndexVersionDerivesOpaqueEtag|TestParseStructuredErrorPreservesTypedPhase5Details|TestRetrievalPolicyAndCoverageBudgetRemainIndependent|TestRetrievalRequestRejectsNonFiniteMinimumScore|TestNaturalLanguageRetrievalPagerDoesNotResendSensitiveInput|TestRetrievalPagerRejectsRepeatedToken|TestRetrievalMaintenanceHelpersPreserveExactScopeAndIdentities|TestRetrievalMaintenanceWatchRetriesOnlyTransientFailures)$",
					},
					Env: map[string]string{"GOWORK": "off"},
					Checks: []string{
						"go-sdk-exact-retrieval-policy-builders",
						"go-sdk-structured-errors-and-opaque-pagination",
						"go-sdk-index-etag-and-maintenance-helpers",
					},
				},
				{
					ID:         "rust-sdk-retrieval-contracts",
					Repository: "mycel-rust-sdk",
					Command:    "cargo",
					Args:       []string{"test", "-p", "mycel-sdk", "retrieval::tests::"},
					Checks:     []string{"rust-sdk-exact-retrieval-policy-builders"},
				},
				{
					ID:         "rust-sdk-structured-errors",
					Repository: "mycel-rust-sdk",
					Command:    "cargo",
					Args:       []string{"test", "-p", "mycel-sdk", "structured_error_preserves_phase5_typed_details"},
					Checks:     []string{"rust-sdk-structured-errors-and-opaque-pagination"},
				},
				{
					ID:         "rust-sdk-index-precondition",
					Repository: "mycel-rust-sdk",
					Command:    "cargo",
					Args:       []string{"test", "-p", "mycel-sdk", "index::tests"},
					Checks:     []string{"rust-sdk-index-server-precondition"},
				},
				{
					ID:         "rust-sdk-maintenance-watch",
					Repository: "mycel-rust-sdk",
					Command:    "cargo",
					Args:       []string{"test", "-p", "mycel-sdk", "retrieval_maintenance::tests::"},
					Checks:     []string{"rust-sdk-maintenance-watch-reconnect-cancel"},
				},
				{
					ID:         "console-retrieval-workflows",
					Repository: "mycel-console",
					Command:    "npm",
					Args: []string{
						"test", "--", "--runInBand",
						"src/features/retrieval/pages/ExactRetrievalPage.test.tsx",
						"src/features/intelligence/indexes/pages/IndexesPage.test.tsx",
					},
					Env: map[string]string{"CI": "1"},
					Checks: []string{
						"console-exact-capability-gating",
						"console-coverage-and-structured-error-evidence",
						"console-index-maintenance-explicit-review",
					},
				},
				{
					ID:         "console-tauri-boundary",
					Repository: "mycel-console",
					Command:    "cargo",
					Args:       []string{"test", "--manifest-path", "src-tauri/Cargo.toml", "commands::retrieval::tests::", "--", "--nocapture"},
					Checks:     []string{"console-raw-vectors-and-tokens-stay-outside-typescript"},
				},
				{
					ID:         "console-tauri-index-boundary",
					Repository: "mycel-console",
					Command:    "cargo",
					Args:       []string{"test", "--manifest-path", "src-tauri/Cargo.toml", "commands::indexes::tests::generation_counters_are_projected_as_decimal_strings", "--", "--nocapture"},
					Checks:     []string{"console-javascript-integers-are-decimal-strings"},
				},
				{
					ID:         "lab-contract-fixture",
					Repository: "mycel-lab",
					Command:    "go",
					Args:       []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase5"},
					Env:        map[string]string{"GOWORK": "off"},
					Checks:     []string{"phase5-redacted-bounded-clean-source-evidence"},
				},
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
		return "", fmt.Errorf("unsupported Phase 5 scenario repository %q", name)
	}
	return directory, nil
}

func validateDefinition(definition Definition) error {
	if definition.ID == "" || definition.Name == "" || len(definition.Steps) == 0 {
		return fmt.Errorf("invalid Phase 5 scenario definition %+v", definition)
	}
	stepIDs := map[string]struct{}{}
	for _, step := range definition.Steps {
		if step.ID == "" || step.Repository == "" || step.Command == "" {
			return fmt.Errorf("scenario %s has an incomplete step", definition.ID)
		}
		if _, exists := stepIDs[step.ID]; exists {
			return fmt.Errorf("scenario %s repeats step id %q", definition.ID, step.ID)
		}
		stepIDs[step.ID] = struct{}{}
		if _, err := repositoryDirectory(step.Repository); err != nil {
			return err
		}
		if _, ok := allowedCommands[step.Command]; !ok {
			return fmt.Errorf("scenario %s step %s uses unsupported command %q", definition.ID, step.ID, step.Command)
		}
		for key := range step.Env {
			if key != "CI" && key != "GOWORK" {
				return fmt.Errorf("scenario %s step %s uses unsupported environment override %q", definition.ID, step.ID, key)
			}
		}
	}
	return nil
}

func sortedChecks(steps []Step) []string {
	var checks []string
	for _, step := range steps {
		checks = append(checks, step.Checks...)
	}
	sort.Strings(checks)
	return checks
}
