package phase4

import (
	"fmt"
	"sort"
)

const (
	ContractID          = "myceldb-semantic-refactoring-2.0"
	ContractFixturePath = "mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-4-embedding-sets-v1.json"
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
			ID:   "SR-EMBEDDING-LIFECYCLE-001",
			Name: "set-lifecycle-idempotency-and-source-fencing",
			Steps: []Step{
				{
					ID:         "api-contracts",
					Repository: "mycel-api",
					Command:    "python3",
					Args:       []string{"scripts/check-semantic-refactoring-contracts.py"},
					Checks:     []string{"phase4-api-contract-alignment"},
				},
				{
					ID:         "daemon-lifecycle",
					Repository: "mycel",
					Command:    "go",
					Args: []string{
						"test", "./internal/embedding/service", "./internal/graph/storage", "-run",
						"^(TestEmbeddingLifecyclePublishesAndSupersedesAtomically|TestEmbeddingBatchReplayBypassesStaleSetPrecondition|TestEmbeddingPublicationRejectsChangedSource|TestReplaceEmbeddingPublishesSingleVectorAtomicallyAndReplays|TestEmbeddingBatchIdentityReplayAndConflictConsumeNoRevision|TestEmbeddingPublicationRejectsStaleBaseWithoutRevision)$",
					},
					Env: map[string]string{"GOWORK": "off"},
					Checks: []string{
						"set-lifecycle-atomic",
						"batch-idempotency-replay",
						"conflicting-replay-no-revision",
						"source-stale-publication-rejected",
						"obsolete-publication-preserves-prior-generation",
					},
				},
			},
		},
		{
			ID:   "SR-EMBEDDING-RECOVERY-001",
			Name: "embedding-restart-replay-and-managed-resume",
			Steps: []Step{
				{
					ID:         "daemon-restart-replay",
					Repository: "mycel",
					Command:    "go",
					Args: []string{
						"test", "./internal/graph/storage", "./internal/daemon/app", "-run",
						"^(TestCheckpointRecoveryPreservesAuthoritativeEmbeddingWatermark|TestRecoveryFailsClosedForCorruptCommittedVectorBytes|TestEmbeddingMappingPublicationRecoversAfterCrashBeforeInMemorySwitch|TestSchemaEmbeddingBackfillResumesReadySetWithoutDuplicateProviderCall|TestSchemaEmbeddingBackfillAmbiguousAttemptNeverPublishesOrRepeatsProvider)$",
					},
					Env: map[string]string{"GOWORK": "off"},
					Checks: []string{
						"restart-preserves-committed-watermark",
						"corrupt-committed-vector-fails-closed",
						"mapping-publication-recovers-after-crash",
						"ready-set-resume-no-duplicate-provider",
						"ambiguous-provider-outcome-never-publishes",
					},
				},
			},
		},
		{
			ID:   "SR-EMBEDDING-SNAPSHOT-001",
			Name: "bounded-vector-snapshot-and-rejoin",
			Steps: []Step{
				{
					ID:         "daemon-snapshot-rejoin",
					Repository: "mycel",
					Command:    "go",
					Args: []string{
						"test", "./internal/embedding/storage", "./internal/clustering/backend", "./internal/clustering/consensus", "./internal/backup", "-run",
						"^(TestVectorSnapshotInstallPreservesMappingsAndBytes|TestVectorSnapshotExcludesUncommittedPreparedTail|TestVectorSnapshotInstallResumesAtVerifiedChunkBoundary|TestVectorSnapshotRejectsCorruptAndOversizedChunks|TestDeliverRaftMessagesReassemblesBoundedSnapshotChunks|TestRaftMessageSenderChunksLargeSnapshots|TestPersistentRaftGroupEmptyStorageRejoinInstallsSnapshotAndTail|TestStageSnapshotPreservesAuthoritativeVectorFamily)$",
					},
					Env: map[string]string{"GOWORK": "off"},
					Checks: []string{
						"bounded-snapshot-chunks",
						"verified-resume-boundary",
						"uncommitted-tail-excluded",
						"oversized-or-corrupt-chunk-rejected",
						"empty-storage-rejoin-installs-snapshot-and-tail",
						"backup-staging-preserves-vector-family",
					},
				},
			},
		},
		{
			ID:   "SR-EMBEDDING-CLIENTS-001",
			Name: "sdk-console-client-operability-and-evidence-isolation",
			Steps: []Step{
				{
					ID:         "go-sdk-embedding-contracts",
					Repository: "mycel-go-sdk",
					Command:    "go",
					Args: []string{
						"test", "./...", "-run",
						"^(TestEmbeddingFloat32HelpersPreserveExactBytes|TestEmbeddingCanonicalDigestAndPreparedUploadAreStable|TestEmbeddingPaginationPreservesInitialTokenAndRejectsRepeatedToken|TestEmbeddingTypedPublicationErrorsUseStructuredReasons|TestDerivedInvalidationRejectsRepeatedCursorSequence|TestEmbeddingEvidenceHandlesBuildRequestsWithoutExposingTokens)$",
					},
					Env:    map[string]string{"GOWORK": "off"},
					Checks: []string{"go-sdk-float32-upload-pagination-evidence"},
				},
				{
					ID:         "rust-sdk-embedding-contracts",
					Repository: "mycel-rust-sdk",
					Command:    "cargo",
					Args:       []string{"test", "-p", "mycel-sdk", "embedding::tests::"},
					Checks:     []string{"rust-sdk-float32-upload-pagination-evidence"},
				},
				{
					ID:         "console-embedding-lifecycle",
					Repository: "mycel-console",
					Command:    "npm",
					Args: []string{
						"test", "--", "--runInBand",
						"src/features/intelligence/vector-stores/components/EmbeddingSetLifecycleController.test.tsx",
						"src/features/intelligence/vector-stores/pages/VectorStoresPage.test.tsx",
					},
					Env: map[string]string{"CI": "1"},
					Checks: []string{
						"console-opaque-evidence-isolation",
						"console-decimal-string-counters",
						"console-publish-abort-delete-review",
						"console-raw-vector-bytes-stay-in-tauri",
					},
				},
				{
					ID:         "lab-contract-fixture",
					Repository: "mycel-lab",
					Command:    "go",
					Args:       []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase4"},
					Env:        map[string]string{"GOWORK": "off"},
					Checks:     []string{"phase4-redacted-bounded-clean-source-evidence"},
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
		return "", fmt.Errorf("unsupported Phase 4 scenario repository %q", name)
	}
	return directory, nil
}

func validateDefinition(definition Definition) error {
	if definition.ID == "" || definition.Name == "" || len(definition.Steps) == 0 {
		return fmt.Errorf("invalid Phase 4 scenario definition %+v", definition)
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
