package phase11

import (
	"fmt"
	"sort"
)

const (
	ContractID          = "myceldb-semantic-refactoring-2.0"
	ContractFixturePath = "mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-11-managed-generation-storage-v1.json"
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
	"mycel-api": "mycel-api", "mycel": "mycel", "mycel-go-sdk": "mycel-go-sdk",
	"mycel-rust-sdk": "mycel-rust-sdk", "mycel-console": "mycel-console", "mycel-lab": "mycel-lab",
}

var allowedCommands = map[string]struct{}{"cargo": {}, "go": {}, "npm": {}, "python3": {}}

func Definitions() []Definition {
	return []Definition{
		{ID: "SR-GENERATION-AUTHORITY-001", Name: "generation-mode-origin-provider-and-publication-authority", Steps: []Step{
			{ID: "daemon-generation-origin", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/embedding/service", "./internal/daemon/app", "-run", "^(TestGenerationModes|TestSchemaEmbeddingBackfill|TestExternalSchemaEmbeddingBackfill)", "-count=1"}, Checks: []string{"generation-mode-is-authoritative", "either-first-valid-publication-wins", "prepared-work-does-not-block-valid-publication", "managed-and-external-origins-share-work-epoch", "failed-generation-preserves-previous-publication"}},
			{ID: "daemon-provider-authority", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/inference/service", "-run", "^(TestAuthoritativeInferenceAttempt|TestExecuteInferenceAttempt|TestManagedInvoke|TestManagedEmbeddingCompletion|TestInferenceAttemptBudget|TestBudgetedInvoke)", "-count=1"}, Checks: []string{"attempt-admitted-before-provider-start", "budget-reserved-before-provider-start", "authorization-rechecked-before-provider-start", "provider-ambiguity-does-not-repeat-effect", "managed-generation-principal-is-explicit"}},
		}},
		{ID: "SR-STORAGE-GUARDS-001", Name: "redacted-storage-inspect-plan-apply-and-safe-owner-dispatch", Steps: []Step{
			{ID: "daemon-storage-core", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/retrieval/storage", "-count=1"}, Checks: []string{"inspection-is-read-only-and-redacted", "inventory-digest-is-deterministic", "classification-fails-closed", "plan-binds-exact-inventory-and-revision", "confirmation-and-idempotency-are-mandatory", "stale-plan-is-rejected", "operation-restart-and-cancel-are-explicit", "only-qualified-subsystem-owners-execute"}},
			{ID: "daemon-storage-api", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/daemon/api/admin", "-run", "^TestRetrievalStorage", "-count=1"}, Checks: []string{"storage-authorization-is-exact-scope", "storage-errors-are-structured", "storage-pagination-and-watch-are-opaque", "unsafe-actions-remain-non-applicable"}},
		}},
		{ID: "SR-MAINTENANCE-OPS-001", Name: "replacement-generation-backfill-reconciliation-operation-contract", Steps: []Step{
			{ID: "daemon-maintenance-api", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/daemon/api/admin", "-run", "^TestRetrievalMaintenance", "-count=1"}, Checks: []string{"managed-generation-and-backfill-use-replacement-owner", "reconciliation-is-idempotent", "operation-get-list-watch-cancel-are-bounded", "operation-state-is-durable-across-restart", "retry-does-not-bypass-provider-fences", "operation-diagnostics-are-sanitized"}},
			{ID: "daemon-maintenance-workers", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/schema/service", "./internal/index/service", "./internal/maintenance/scheduler", "-run", "^(Test.*Backfill|Test.*Worker|Test.*Scheduler|Test.*Reconcile)", "-count=1"}, Checks: []string{"provider-work-remains-outside-raft-apply", "physical-index-work-remains-outside-raft-apply", "host-resource-admission-remains-explicit"}},
		}},
		{ID: "SR-PHASE11-CLIENTS-001", Name: "api-go-rust-console-replacement-operability", Steps: []Step{
			{ID: "api-phase11-contract", Repository: "mycel-api", Command: "python3", Args: []string{"scripts/check-semantic-refactoring-contracts.py"}, Checks: []string{"storage-api-capability-error-and-operation-contract"}},
			{ID: "go-sdk-storage-contract", Repository: "mycel-go-sdk", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./...", "-run", "^TestRetrievalStorage", "-count=1"}, Checks: []string{"go-sdk-preserves-opaque-plan-evidence", "go-sdk-requires-explicit-storage-safeguards"}},
			{ID: "rust-sdk-storage-contract", Repository: "mycel-rust-sdk", Command: "cargo", Args: []string{"test", "-p", "mycel-sdk", "retrieval_storage", "--lib"}, Checks: []string{"rust-sdk-preserves-opaque-plan-evidence", "rust-sdk-exposes-typed-storage-errors"}},
			{ID: "console-storage-contract", Repository: "mycel-console", Command: "npm", Args: []string{"test", "--", "--runInBand", "src/features/retrieval-storage"}, Checks: []string{"console-inspection-is-redacted", "console-plan-review-is-explicit", "console-apply-is-capability-gated", "console-opaque-plan-evidence-stays-in-tauri"}},
			{ID: "console-maintenance-contract", Repository: "mycel-console", Command: "npm", Args: []string{"test", "--", "--runInBand", "src/features/inference/components/EmbeddingDefinitionLifecycleController.test.tsx"}, Checks: []string{"console-managed-generation-and-backfill-are-typed", "console-maintenance-reconnect-retry-cancel-is-capability-gated"}},
			{ID: "console-storage-tauri", Repository: "mycel-console", Command: "cargo", Args: []string{"test", "--manifest-path", "src-tauri/Cargo.toml", "retrieval_storage"}, Checks: []string{"console-tauri-confirmation-is-exact", "console-tauri-storage-errors-are-sanitized"}},
		}},
		{ID: "SR-PHASE11-QUALIFICATION-001", Name: "phase11-source-contract-redaction-restart-and-production-boundary", Steps: []Step{
			{ID: "daemon-phase11-source-boundary", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/architecture", "./internal/backup", "./internal/retrieval/storage", "./internal/embedding/service", "-count=1"}, Checks: []string{"graph-and-raft-apply-never-call-provider", "backup-does-not-trigger-provider-work", "storage-inspection-does-not-trigger-provider-work", "restart-retains-terminal-operation-evidence", "flat-exact-remains-production-authority", "ann-production-advancement-remains-closed"}},
			{ID: "lab-phase11-contract", Repository: "mycel-lab", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/reliability/spec", "./internal/reliability/phase11", "-run", "^TestSemanticRefactoringPhase11|^TestDefinitions", "-count=1"}, Checks: []string{"phase11-contract-is-nondestructive", "approval-bound-scenarios-require-confirm-destructive", "artifact-output-is-bounded-and-redacted", "phase8-through-phase10-invariants-remain-authoritative"}},
		}},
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

func validateDefinition(definition Definition) error {
	if definition.ID == "" || definition.Name == "" || len(definition.Steps) == 0 {
		return fmt.Errorf("invalid Phase 11 scenario definition")
	}
	for _, step := range definition.Steps {
		if step.ID == "" || step.Repository == "" || step.Command == "" || len(step.Args) == 0 || len(step.Checks) == 0 {
			return fmt.Errorf("invalid Phase 11 step in %s", definition.ID)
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
