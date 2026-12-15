package phase10

import (
	"fmt"
	"sort"
)

const (
	ContractID          = "myceldb-semantic-refactoring-2.0"
	ContractFixturePath = "mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-10-search-profiles-v1.json"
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
		{ID: "SR-PROFILE-CATALOG-001", Name: "immutable-search-profile-catalog-validation-and-lifecycle", Steps: []Step{
			{ID: "api-search-profile-contract", Repository: "mycel-api", Command: "python3", Args: []string{"scripts/check-semantic-refactoring-contracts.py"}, Checks: []string{"search-profile-admin-and-client-contract", "typed-profile-parameters-and-evidence"}},
			{ID: "daemon-profile-catalog", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/search/profile/...", "./internal/schema/model", "./internal/graph/storage", "./internal/daemon/api/admin", "-run", "^(Test.*Profile|TestSearchProfile|Test.*Validation|Test.*Lifecycle|Test.*Catalog)", "-count=1"}, Checks: []string{"immutable-profile-versions", "fingerprint-pinned-dependencies", "validation-plan-revision-etag-binding", "explicit-lifecycle-transitions", "catalog-transaction-recovery-fails-closed"}},
		}},
		{ID: "SR-PROFILE-EXECUTION-001", Name: "profile-composed-gql-graph-vector-and-fusion-equivalence", Steps: []Step{{
			ID: "daemon-profile-execution", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/daemon/api/client", "./internal/search/profile/...", "./internal/search/hybrid", "./internal/query/...", "-run", "^(Test.*Profile|Test.*Composed|Test.*Fuse|Test.*GQL|TestPlanTemplateKeyPinsProfile)", "-count=1"},
			Checks: []string{"profile-composed-gql-plan-equivalence", "exact-vector-and-lexical-paths", "graph-constraints-and-discovery-semantics", "projection-dedup-before-fusion", "weighted-rrf-deterministic-ties", "one-snapshot-and-security-context", "read-write-rejected-before-work", "explain-side-effect-free"},
		}}},
		{ID: "SR-PROFILE-CLIENTS-001", Name: "go-rust-console-search-profile-delivery", Steps: []Step{
			{ID: "go-sdk-search-profile-contract", Repository: "mycel-go-sdk", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./...", "-run", "^TestSearchProfile|^TestComposed", "-count=1"}, Checks: []string{"go-profile-builders-pager-admin-and-gql"}},
			{ID: "rust-sdk-search-profile-contract", Repository: "mycel-rust-sdk", Command: "cargo", Args: []string{"test", "-p", "mycel-sdk", "search_profile", "--lib"}, Checks: []string{"rust-profile-builders-pager-admin-and-gql"}},
			{ID: "console-search-profile-contract", Repository: "mycel-console", Command: "npm", Args: []string{"test", "--", "--runInBand", "src/features/retrieval/pages/SearchProfileRetrievalPage/SearchProfileRetrievalPage.test.tsx", "src/features/intelligence/search-profiles/pages/SearchProfilesPage/SearchProfilesPage.test.tsx"}, Checks: []string{"console-profile-execute-explain-evidence", "console-lifecycle-validation-review", "console-explicit-confirmations", "console-continuation-values-remain-local"}},
		}},
		{ID: "SR-PROFILE-RESILIENCE-001", Name: "profile-security-degradation-continuation-and-dependency-change", Steps: []Step{{
			ID: "daemon-profile-resilience", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/daemon/api/client", "./internal/search/profile/model", "./internal/search/profile/service", "./internal/query/engine", "-run", "^(TestSearchProfile.*(Continuation|Security|Degradation)|TestProfile.*(Stale|Dependency|Cache)|TestPlanTemplateKeyPinsProfile|TestSearchProfileLifecycle)", "-count=1"},
			Checks: []string{"continuation-security-rechecked-without-rerun", "authorization-change-fails-before-publication", "optional-degradation-double-opt-in", "required-path-failure-fails-execution", "dependency-change-invalidates-validation", "profile-cache-identity-pins-version-and-dependencies", "approximate-production-execution-rejected"},
		}}},
		{ID: "SR-PROFILE-QUALIFICATION-001", Name: "phase10-source-contract-redaction-and-production-boundary", Steps: []Step{
			{ID: "daemon-reference-fixtures", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/search/reference", "-run", "^TestRetrievalReferenceFixture$", "-count=1"}, Checks: []string{"deterministic-rare-multilingual-temporal-cross-topic-fixtures"}},
			{ID: "lab-phase10-contract-fixture", Repository: "mycel-lab", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/reliability/spec", "./internal/reliability/phase10", "-run", "^TestSemanticRefactoringPhase10|^TestDefinitions", "-count=1"}, Checks: []string{"phase10-contract-is-nondestructive", "flat-exact-remains-authoritative", "ann-production-advancement-remains-closed", "query-vector-provider-and-credential-values-redacted", "profile-continuations-are-bounded-and-local", "phase8-and-phase9-invariants-remain-authoritative"}},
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
		return fmt.Errorf("invalid Phase 10 scenario definition")
	}
	for _, step := range definition.Steps {
		if step.ID == "" || step.Repository == "" || step.Command == "" || len(step.Args) == 0 || len(step.Checks) == 0 {
			return fmt.Errorf("invalid Phase 10 step in %s", definition.ID)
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
