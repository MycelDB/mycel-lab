package phase7

import (
	"fmt"
	"sort"
)

const (
	ContractID          = "myceldb-semantic-refactoring-2.0"
	ContractFixturePath = "mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-7-lexical-configuration-v1.json"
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
			ID: "SR-LEXICAL-TARGET-SEGMENT-001", Name: "deterministic-immutable-target-segments-without-serving",
			Steps: []Step{{
				ID: "daemon-target-segment-contract", Repository: "mycel", Command: "go",
				Args:   []string{"test", "./internal/search/lexical/codec", "./internal/search/lexical/target", "./internal/search/reference", "./internal/architecture", "-run", "^(TestReferenceAndProductionCodecsAreEquivalent|TestTargetSegmentDeterministicRoundTripAndIterator|TestTargetBuildAdmissionFailsBeforeCodecAllocation|TestTargetSegmentFailureClassifications|TestPublishUsesIsolatedRootAndCancellationCleansTemporaryFile|TestLexicalTargetPackagesDoNotDependOnServingAdapters|TestLexicalPhase7E7GContract)$", "-count=1"},
				Env:    map[string]string{"GOWORK": "off"},
				Checks: []string{"reference-and-production-codecs-equivalent", "target-golden-checksum-repeatable", "section-and-whole-file-checksums-enforced", "posting-iterator-state-machine-enforced", "bounded-reader-admission-enforced", "atomic-no-replace-publication-enforced", "target-packages-remain-serving-isolated"},
			}},
		},
		{
			ID: "SR-LEXICAL-EXACT-RANKING-001", Name: "exact-bm25-bm25f-and-structured-query-reference",
			Steps: []Step{{
				ID: "daemon-exact-ranking-contract", Repository: "mycel", Command: "go",
				Args:   []string{"test", "./internal/search/lexical/ranking", "./internal/search/lexical/statistics", "./internal/search/reference", "-run", "^(TestExactExpressionEvaluationAndPhraseBoundaries|TestBM25AndBM25FExactScores|TestPhysicalSegmentationDoesNotChangeStatisticsOrScores|TestPhraseFailsClosedWithoutPositions|TestCorpusRejectsMixedPopulation|TestAccumulatorAddUpdateDeleteEqualsFullRecomputation|TestAccumulatorMoveTransfersBetweenSeparatePopulationStatistics|TestAccumulatorRejectsMixedSecurityPopulation|TestFromSnapshotUsesForwardInventory|TestLexicalTargetReferenceContract)$", "-count=1"},
				Env:    map[string]string{"GOWORK": "off"},
				Checks: []string{"term-field-keyword-boolean-and-phrase-evaluation-exact", "not-requires-explicit-eligible-universe", "phrase-cannot-cross-field-or-value-boundaries", "bm25-and-bm25f-scores-match-permanent-reference", "stable-score-then-uuid-ordering", "incremental-statistics-equal-full-recomputation", "flush-and-merge-do-not-change-results-or-scores"},
			}},
		},
		{
			ID: "SR-LEXICAL-GENERATION-RECOVERY-001", Name: "replica-local-generation-publication-recovery-and-reclamation",
			Steps: []Step{{
				ID: "daemon-generation-recovery-contract", Repository: "mycel", Command: "go",
				Args:   []string{"test", "./internal/search/lexical/merge", "-run", "^(TestMutableBufferFreezesAtDeterministicBounds|TestSizeTierSelectionIsDeterministicAndDoesNotMixTiers|TestManifestPublicationPinningRecoveryAndReclamation|TestConcurrentPinPublicationAndReclamationPreserveHeldGeneration|TestRecoveryDiscardsUnpublishedManifestAndTemporaryFiles|TestRecoveryAtEveryManifestPublicationBoundary|TestPointerRenameIsTheGenerationCommitPoint|TestEncryptedSegmentEnvelopeIsRequiredAndRecoverable)$", "-count=1"},
				Env:    map[string]string{"GOWORK": "off"},
				Checks: []string{"bounded-mutable-buffer-freezes-deterministically", "size-tiered-merge-selection-does-not-mix-tiers", "conditional-manifest-publication-fences-stale-writers", "current-pointer-is-the-atomic-commit-point", "reader-pins-delay-reclamation", "startup-discards-unpublished-artifacts", "configured-encryption-envelope-required-before-manifest-reference"},
			}},
		},
		{
			ID: "SR-LEXICAL-SHADOW-QUALIFICATION-001", Name: "bounded-redacted-non-serving-shadow-qualification",
			Steps: []Step{
				{
					ID: "api-phase7-additive-contract", Repository: "mycel-api", Command: "python3",
					Args:   []string{"scripts/check-semantic-refactoring-contracts.py"},
					Checks: []string{"api-additive-contract-synchronized"},
				},
				{
					ID: "go-sdk-phase7-lexical-contract", Repository: "mycel-go-sdk", Command: "go",
					Args:   []string{"test", "./...", "-run", "^TestLexical", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"go-sdk-lexical-contract-synchronized"},
				},
				{
					ID: "rust-sdk-phase7-lexical-contract", Repository: "mycel-rust-sdk", Command: "cargo",
					Args:   []string{"test", "-p", "mycel-sdk", "lexical", "--lib"},
					Checks: []string{"rust-sdk-lexical-contract-synchronized"},
				},
				{
					ID: "console-phase7-lexical-contract", Repository: "mycel-console", Command: "npm",
					Args:   []string{"test", "--", "--runInBand", "src/features/intelligence/indexes/pages/IndexesPage.test.tsx"},
					Checks: []string{"console-lexical-configuration-non-serving"},
				},
				{
					ID: "lab-phase7-qualification-contract", Repository: "mycel-lab", Command: "go",
					Args:   []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase7LexicalConfigurationContractFixture$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"legacy-serving-authority-remains-unchanged"},
				},
				{
					ID: "daemon-shadow-orchestration-contract", Repository: "mycel", Command: "go",
					Args:   []string{"test", "./internal/search/lexical/orchestration", "./internal/search/lexical/shadow", "./internal/architecture", "-run", "^(TestManagerBuildsNonServingGenerationFromSnapshotAndReplay|TestNonServingShadowComparisonMatchesDeterministicRebuild|TestManagerEncryptsArtifactsBeforeManifestReferenceWhenConfigured|TestManagerRejectsUncertifiedOrMixedPopulation|TestCompareProducesBoundedRedactedReport|TestCompareStopsOnFirstMismatch|TestCompareDoesNotReturnEvaluatorErrorDetails|TestCompareStopsOnCancellation|TestLexicalTargetPackagesDoNotDependOnServingAdapters)$", "-count=1"},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"snapshot-plus-committed-replay-builds-target-generation", "maintenance-scheduler-bounds-target-builds", "homogeneous-security-population-required", "shadow-comparison-stops-on-first-mismatch", "shadow-reports-contain-no-raw-query-or-local-path", "cold-restart-and-crash-boundary-recovery-covered"},
				},
			},
		},
	}
}

func DefinitionIDs() []string {
	definitions := Definitions()
	ids := make([]string, len(definitions))
	for index, definition := range definitions {
		ids[index] = definition.ID
	}
	sort.Strings(ids)
	return ids
}

func DefinitionByID(id string) (Definition, bool) {
	for _, definition := range Definitions() {
		if definition.ID == id {
			return definition, true
		}
	}
	return Definition{}, false
}

func sortedChecks(steps []Step) []string {
	seen := make(map[string]struct{})
	for _, step := range steps {
		for _, check := range step.Checks {
			seen[check] = struct{}{}
		}
	}
	checks := make([]string, 0, len(seen))
	for check := range seen {
		checks = append(checks, check)
	}
	sort.Strings(checks)
	return checks
}

func validateDefinition(definition Definition) error {
	if definition.ID == "" || definition.Name == "" || len(definition.Steps) == 0 {
		return fmt.Errorf("invalid Phase 7 scenario definition")
	}
	for _, step := range definition.Steps {
		if step.ID == "" || step.Repository == "" || step.Command == "" || len(step.Args) == 0 || len(step.Checks) == 0 {
			return fmt.Errorf("invalid Phase 7 step in %s", definition.ID)
		}
		if _, ok := repositoryDirectories[step.Repository]; !ok {
			return fmt.Errorf("unsupported repository %q", step.Repository)
		}
		if _, ok := allowedCommands[step.Command]; !ok {
			return fmt.Errorf("unsupported command %q", step.Command)
		}
	}
	return nil
}

func repositoryDirectory(repository string) (string, bool) {
	directory, ok := repositoryDirectories[repository]
	return directory, ok
}
