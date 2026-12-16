package phase13

import (
	"fmt"
	"sort"
)

const (
	ContractID          = "myceldb-semantic-refactoring-2.0"
	ContractFixturePath = "mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-13-hardening-evidence-v1.json"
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

var allowedCommands = map[string]struct{}{"bash": {}, "cargo": {}, "go": {}, "npm": {}, "python3": {}}

func Definitions() []Definition {
	return []Definition{
		{ID: "SR-PHASE13-EVIDENCE-CONTRACT-001", Name: "coordinated-release-evidence-schema-semantic-and-file-binding", Steps: []Step{
			{ID: "lab-release-evidence-contract", Repository: "mycel-lab", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/reliability/releaseevidence", "./internal/reliability/spec", "./internal/reliability/phase13", "-run", "^(TestSemanticRefactoringPhase13|TestPhase13ReleaseEvidence|TestLoad|TestVerify|TestValidation|TestDefinitions)", "-count=1"}, Checks: []string{"all-six-source-identities-required", "api-pins-match-coordinated-api-source", "package-lines-are-coordinated", "fresh-phase13-scenarios-bind-all-sources", "artifact-files-and-hashes-are-verified", "performance-and-destructive-profiles-require-approval-evidence", "phase6-closed-ann-claims-fail-closed"}},
			{ID: "lab-release-evidence-cli", Repository: "mycel-lab", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"run", "./cmd/mycel-lab", "release-evidence", "validate", "internal/reliability/releaseevidence/testdata/valid-correctness.json"}, Checks: []string{"canonical-correctness-manifest-validates", "referenced-report-digest-is-verified", "correctness-profile-makes-no-performance-claim"}},
		}},
		{ID: "SR-PHASE13-METRICS-001", Name: "bounded-prometheus-registry-and-subsystem-outcomes", Steps: []Step{
			{ID: "daemon-metric-registry", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/observability/metrics", "./internal/daemon/api/probe", "./internal/daemon/api/admin", "./internal/inference/service", "./internal/daemon/server", "./internal/embedding/storage", "./internal/graph/storage", "./internal/retrieval/storage", "./internal/backup", "./internal/backup/cluster", "./internal/backup/service", "./internal/index/service", "./internal/index/storage", "./internal/semantic/service", "-run", "Test(Registry|Phase13|HandlerUses|MetricsEndpoint|HealthProbe|ApplicationReadiness|Classify|UnaryServer|StreamServer|RetrievalMaintenance|InferenceAttemptObservability|ProviderObservability|AuthoritativeInferenceAttemptAdmission|InvokeFakeChat|ValidateIntegrity|EmbeddingVectorIntegrity|FileInspector|ParseProductionBackupDocuments|BuildWorkerLeadershipChange|BuildWorkerQuarantinesAndRebuildsRuntimeCorruption|StoreQuarantinesCorruptActiveGeneration|RebuildSemanticRuleFailsWhenLeadershipChanges|StaleSemanticWorkAndGenerationPublication|BackupManifestIncludesProjectionCatalog|EmbeddingPublicationSwitchesCurrentSetAtomically|VerifyNodeManifestBindsRetrievalEvidence|RestoreSourceFencingEvidenceIsBound)", "-count=1"}, Checks: []string{"metric-names-types-units-and-labels-match-registry", "labels-and-values-are-bounded", "prometheus-output-is-deterministic-and-bounded", "readiness-and-grpc-outcomes-are-instrumented", "retrieval-coverage-failures-are-structured-and-bounded", "retrieval-success-and-budget-outcomes-are-instrumented", "revision-and-security-lag-are-instrumented", "managed-generation-backlog-and-retries-are-instrumented", "maintenance-terminal-outcomes-are-instrumented", "maintenance-state-corruption-fails-closed", "all-maintenance-kinds-fail-closed-after-restart", "authoritative-vector-integrity-is-read-only-and-fail-closed", "leader-change-fences-index-and-semantic-publication", "corrupt-derived-generation-is-quarantined-and-rebuilt", "backup-manifests-reject-unknown-and-trailing-content", "backup-binds-authoritative-vector-pool-identity", "backup-binds-embedding-set-publication-evidence", "backup-binds-rebuildable-generation-provenance", "preserved-identity-restore-fencing-is-evidence-bound", "inference-attempt-terminal-outcomes-are-instrumented", "provider-request-outcomes-are-instrumented", "loopback-probe-exposes-no-identifiers-or-sensitive-values"}},
			{ID: "daemon-metric-docs", Repository: "mycel", Command: "python3", Args: []string{"scripts/checkDocs.py"}, Checks: []string{"metric-registry-is-versioned", "metric-compatibility-policy-is-documented", "loopback-only-endpoint-is-documented"}},
		}},
		{ID: "SR-PHASE13-REFERENCE-WORKLOAD-001", Name: "deterministic-retrieval-reference-and-workload-contract", Steps: []Step{
			{ID: "daemon-retrieval-reference", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/search/reference", "-run", "^TestRetrievalReferenceFixture$", "-count=1"}, Checks: []string{"exact-vector-order-and-score-contract", "lexical-order-and-score-contract", "weighted-rrf-order-and-score-contract", "graph-assisted-filter-contract", "mixed-graph-filtered-fusion-contract"}},
			{ID: "daemon-disposable-cross-protocol-workload", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "-race", "./internal/daemon/api/client", "-run", "^TestPhase13DisposableDaemonExecutesReferenceWorkloadsAcrossProtocols$", "-count=1"}, Checks: []string{"disposable-grpc-daemon-executes-production-retrieval-and-query-adapters", "exact-lexical-hybrid-graph-and-mixed-results-match-across-protocols", "reference-ids-scores-ranks-and-tie-breaking-match", "cold-and-warm-executions-are-stable", "opaque-continuation-pages-are-stable", "tampered-continuation-token-fails-closed", "expired-cross-scope-and-cross-query-continuations-fail-closed", "authorization-revision-churn-fails-closed-at-continuation", "insert-update-delete-mutation-phases-are-revalidated"}},
			{ID: "lab-retrieval-workload-schema", Repository: "mycel-lab", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase13RetrievalWorkloadSchemaAndReference$", "-count=1"}, Checks: []string{"deterministic-dataset-seeds-and-mutation-phases", "continuation-chains-and-invalid-token-cases", "security-revision-churn-fails-closed", "cold-and-warm-cache-dimensions", "correctness-only-claims-and-ann-closure", "workload-reference-sha256-is-bound"}},
		}},
		{ID: "SR-PHASE13-SDK-INTEROPERABILITY-001", Name: "go-rust-continuation-and-structured-error-interoperability", Steps: []Step{
			{ID: "go-sdk-interoperability", Repository: "mycel-go-sdk", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./...", "-run", "^TestPhase13InteroperabilityFixturePreservesContinuationAndStructuredErrors$", "-count=1"}, Checks: []string{"go-sdk-preserves-opaque-continuation-bytes", "go-sdk-omits-sensitive-first-page-inputs", "go-sdk-decodes-typed-structured-error-envelope", "go-sdk-preserves-large-uint64-evidence-as-decimal-strings", "go-rust-preserve-opaque-maintenance-cursor-bytes", "go-rust-preserve-storage-inventory-plan-and-confirmation-evidence"}},
			{ID: "rust-sdk-interoperability", Repository: "mycel-rust-sdk", Command: "cargo", Args: []string{"test", "-p", "mycel-sdk", "phase13_", "--", "--nocapture"}, Checks: []string{"rust-sdk-preserves-opaque-continuation-bytes", "rust-sdk-omits-sensitive-first-page-inputs", "rust-sdk-decodes-typed-structured-error-envelope", "rust-sdk-preserves-large-uint64-evidence-as-decimal-strings", "go-rust-preserve-opaque-maintenance-cursor-bytes", "go-rust-preserve-storage-inventory-plan-and-confirmation-evidence"}},
			{ID: "lab-sdk-fixture-binding", Repository: "mycel-lab", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase13SDKInteroperabilityFixtureCopies$", "-count=1"}, Checks: []string{"api-go-rust-fixture-bytes-are-identical", "interoperability-fixture-sha256-is-pinned"}},
		}},
		{ID: "SR-PHASE13-CONSOLE-DETERMINISTIC-001", Name: "console-playwright-replacement-surface-browser-contract", Steps: []Step{
			{ID: "console-browser-contract", Repository: "mycel-console", Command: "npm", Args: []string{"run", "test:e2e"}, Checks: []string{"playwright-renders-replacement-navigation", "removed-semantic-navigation-is-absent", "fixture-transport-persists-across-router-navigation", "fixture-transport-is-loopback-and-explicit-marker-gated"}},
			{ID: "console-transport-unit-contract", Repository: "mycel-console", Command: "npm", Args: []string{"test", "--", "--runInBand", "src/services/adminService.test.ts"}, Checks: []string{"tauri-transport-remains-default", "phase13-fixture-transport-is-explicit", "fixture-responses-contain-no-sensitive-provider-or-vector-data"}},
			{ID: "console-production-build", Repository: "mycel-console", Command: "npm", Args: []string{"run", "build"}, Checks: []string{"phase12-removal-audit-still-passes", "typescript-production-build-passes", "playwright-support-does-not-recreate-removed-adapters"}},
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
		return fmt.Errorf("invalid Phase 13 scenario definition")
	}
	for _, step := range definition.Steps {
		if step.ID == "" || step.Repository == "" || step.Command == "" || len(step.Args) == 0 || len(step.Checks) == 0 {
			return fmt.Errorf("invalid Phase 13 step in %s", definition.ID)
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
