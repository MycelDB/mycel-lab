package phase3

import (
	"fmt"
	"sort"
)

const (
	ContractID          = "myceldb-semantic-refactoring-2.0"
	ContractFixturePath = "mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-3-client-operability-v1.json"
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
			ID:   "SR-CATALOG-001",
			Name: "catalog-lifecycle-pagination-and-stale-etag",
			Steps: []Step{
				{
					ID:         "api-contracts",
					Repository: "mycel-api",
					Command:    "python3",
					Args:       []string{"scripts/check-semantic-refactoring-contracts.py"},
				},
				{
					ID:         "daemon-catalog-lifecycle",
					Repository: "mycel",
					Command:    "go",
					Args: []string{
						"test",
						"./internal/inference/service",
						"./internal/catalog/service",
						"./internal/daemon/api/admin",
						"-run",
						"^(TestInferenceControlPlaneCatalogLifecycleAndPersistence|TestInferenceControlPlaneRejectsStaleCatalogRootETagWithoutPartialVersion|TestInferenceAuthorizationReferencesFenceCatalogRetirement|TestEmbeddingTypeClaimOrderingAcrossDeprecation|TestRetirementOperationSurvivesRestartAndLostAcknowledgement|TestReplacementInferenceCatalogEndpointModelCapabilityLifecycle|TestReplacementInferenceCatalogIdempotentCreate)$",
					},
					Env: map[string]string{"GOWORK": "off"},
					Checks: []string{
						"create-version-activate",
						"stale-etag-aborted",
						"deprecate-reactivate-retire",
						"claim-fenced-retirement",
						"endpoint-model-capability-price-version-lifecycle",
					},
				},
				{
					ID:         "go-sdk-pagination-and-etag",
					Repository: "mycel-go-sdk",
					Command:    "go",
					Args: []string{
						"test",
						"./...",
						"-run",
						"^(TestManagedInferenceCatalogMutationsDeriveFreshServerETags|TestPhase3PaginationRejectsRepeatedPageToken|TestListAllInferenceAttemptsPreservesRequestAndPaginates)$",
					},
					Env: map[string]string{"GOWORK": "off"},
					Checks: []string{
						"multi-page-list-with-opaque-token",
						"catalog-mutations-fetch-fresh-etag",
					},
				},
				{
					ID:         "rust-sdk-catalog-contracts",
					Repository: "mycel-rust-sdk",
					Command:    "cargo",
					Args:       []string{"test", "-p", "mycel-sdk", "catalog"},
					Checks:     []string{"model-contracts-installed-from-exact-server-version"},
				},
				{
					ID:         "console-catalog-lifecycle",
					Repository: "mycel-console",
					Command:    "npm",
					Args: []string{
						"test",
						"--",
						"--runInBand",
						"src/features/inference/components/InferenceCatalogLifecycleController.test.tsx",
						"src/features/inference/pages/InferencePage.test.tsx",
					},
					Env: map[string]string{"CI": "1"},
				},
			},
		},
		{
			ID:   "SR-CATALOG-RECOVERY-001",
			Name: "catalog-schema-and-claim-recovery",
			Steps: []Step{
				{
					ID:         "daemon-schema-claim-recovery",
					Repository: "mycel",
					Command:    "go",
					Args: []string{
						"test",
						"./internal/schema/service",
						"./internal/catalog/service",
						"./internal/inference/service",
						"./internal/daemon/app",
						"-run",
						"^(TestSchemaPlanIsRevisionBoundAndApplyReplayIsDurable|TestSchemaPlanRejectsStaleAndDestructiveApply|TestSchemaApplyRetainsReservedClaimAfterLostBindAcknowledgement|TestClaimReconcilerRepairsBindReleaseAndMissingRoot|TestPhaseDClaimReconciliationAcrossSplitLeadersAndRestart|TestInferenceControlPlaneCatalogLifecycleAndPersistence|TestRetirementOperationSurvivesRestartAndLostAcknowledgement)$",
					},
					Env: map[string]string{"GOWORK": "off"},
					Checks: []string{
						"stale-schema-plan-aborted",
						"idempotent-apply-replay",
						"lost-bind-acknowledgement-reconciled",
						"restart-preserves-active-version",
						"unresolved-claim-remains-retirement-fence",
					},
				},
			},
		},
		{
			ID:   "SR-INFERENCE-MIGRATION-001",
			Name: "legacy-inference-migration-blockers",
			Steps: []Step{
				{
					ID:         "daemon-legacy-migration",
					Repository: "mycel",
					Command:    "go",
					Args: []string{
						"test",
						"./internal/inference/service",
						"./internal/daemon/app",
						"-run",
						"^(TestLegacyInferenceMigrationCreatesDeterministicVersionOneResourcesAndReplays|TestLegacyInferenceMigrationAutoDiscoversSpaceScopedAliasBlockers|TestLegacyInferenceMigrationBlocksSecretsAndCredentialsWithoutPartialWrites|TestLegacyInferenceMigrationFailsClosedBeforePartialWrites|TestPhase3EInferenceAttemptLostResponseFailoverWatchResumeAndRestart)$",
					},
					Env: map[string]string{"GOWORK": "off"},
					Checks: []string{
						"unambiguous-version-one-migration",
						"leader-only-migration-writes",
						"replay-and-restart-idempotent",
						"ambiguous-embedding-model-blocked",
						"legacy-secret-blocked",
						"no-partial-replacement-writes",
					},
				},
			},
		},
		{
			ID:   "SR-CLIENT-OPERABILITY-001",
			Name: "sdk-console-watch-and-secret-safety",
			Steps: []Step{
				{
					ID:         "daemon-watch-and-credential-safety",
					Repository: "mycel",
					Command:    "go",
					Args: []string{
						"test",
						"./internal/daemon/app",
						"./internal/inference/service",
						"-run",
						"^(TestPhase3EInferenceAttemptLostResponseFailoverWatchResumeAndRestart|TestPhase3EInferenceAttemptCursorRejectsWrongScopeAndExpiredResume|TestManagedInferenceCredentialEncryptedLifecycleReplayAndRecovery|TestManagedInferenceCredentialRevocationAndProfileUsageFence)$",
					},
					Env: map[string]string{"GOWORK": "off"},
					Checks: []string{
						"attempt-watch-resume-after-failover",
						"expired-cursor-requires-new-identity",
						"wrong-scope-cursor-invalid-argument",
						"credential-delete-secret-erasure",
					},
				},
				{
					ID:         "go-sdk-client-contracts",
					Repository: "mycel-go-sdk",
					Command:    "go",
					Args: []string{
						"test",
						"./...",
						"-run",
						"^(TestListAllInferenceAttemptsPreservesRequestAndPaginates|TestPhase3PaginationRejectsRepeatedPageToken|TestInferenceAttemptWatchCursorRoundTripAndResume|TestCreateManagedInferenceCredentialUsesAndClearsPrivateRequestCopy|TestManagedInferenceCredentialMutationsFetchFreshServerPreconditions)$",
					},
					Env: map[string]string{"GOWORK": "off"},
					Checks: []string{
						"go-rust-pagination-equivalence",
						"credential-status-delete-fresh-etag",
					},
				},
				{
					ID:         "rust-sdk-client-contracts",
					Repository: "mycel-rust-sdk",
					Command:    "cargo",
					Args:       []string{"test", "-p", "mycel-sdk", "phase3_admin::tests::"},
				},
				{
					ID:         "console-client-safety",
					Repository: "mycel-console",
					Command:    "npm",
					Args: []string{
						"test",
						"--",
						"--runInBand",
						"src/features/inference/components/ManagedInferenceControlPlane.test.tsx",
						"src/features/inference/components/InferenceCatalogLifecycleController.test.tsx",
						"src/features/inference/components/InferenceAttemptTable.test.tsx",
						"src/features/inference/pages/InferencePage.test.tsx",
					},
					Env:    map[string]string{"CI": "1"},
					Checks: []string{"console-capability-gating", "credential-secret-redaction-scan"},
				},
				{
					ID:         "lab-contract-fixtures",
					Repository: "mycel-lab",
					Command:    "go",
					Args:       []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase3"},
					Env:        map[string]string{"GOWORK": "off"},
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
		return "", fmt.Errorf("unsupported Phase 3 scenario repository %q", name)
	}
	return directory, nil
}

func validateDefinition(definition Definition) error {
	if definition.ID == "" || definition.Name == "" || len(definition.Steps) == 0 {
		return fmt.Errorf("invalid Phase 3 scenario definition %+v", definition)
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
