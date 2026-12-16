package phase9

import (
	"fmt"
	"sort"
)

const (
	ContractID          = "myceldb-semantic-refactoring-2.0"
	ContractFixturePath = "mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-9-shared-retrieval-v1.json"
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
		{ID: "SR-SHARED-QUERY-CORE-001", Name: "shared-query-planning-execution-budgets-cache-and-cursors", Steps: []Step{{
			ID: "daemon-shared-query-core", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"},
			Args:   []string{"test", "./internal/query/...", "./internal/retrieval/model", "./internal/retrieval/service", "./internal/search/lexical/ranking", "./internal/search/lexical/execution", "./internal/search/lexical/runtime", "-run", "^(TestEngine|TestParameterize|TestCache|TestCandidate|TestSearchBudget|TestExecute|TestResource|TestContinuation)", "-count=1"},
			Checks: []string{"one-shared-query-tracker", "caller-limits-only-lower", "lexical-budget-propagation", "candidate-context-mismatch-fails-closed", "bounded-value-free-plan-cache", "cursor-binds-plan-snapshot-principal-security", "natural-language-pagination-does-not-reinvoke-provider"},
		}}},
		{ID: "SR-GQL-SEARCH-001", Name: "typed-gql-search-explain-and-immutable-version-binding", Steps: []Step{
			{ID: "api-phase9-contract", Repository: "mycel-api", Command: "python3", Args: []string{"scripts/check-semantic-refactoring-contracts.py"}, Checks: []string{"typed-parameter-and-limit-api-contract"}},
			{ID: "daemon-gql-search-contract", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/query/gql/...", "./internal/query/binding", "./internal/query/physical", "./internal/daemon/api/client", "-run", "^(Test.*Search|Test.*Retrieval|TestTransactionLocalRetrieval|TestQueryResource|TestExplain)", "-count=1"}, Checks: []string{"one-search-path-per-statement", "query-vector-top-are-parameters", "index-version-is-structural-and-pinned", "score-rank-evidence-are-typed", "read-write-execution-rejects-before-work", "explain-is-side-effect-free", "removed-semantic-symbol-is-stable"}},
		}},
		{ID: "SR-QUERY-CLIENTS-001", Name: "go-rust-console-typed-query-delivery", Steps: []Step{
			{ID: "go-sdk-query-contract", Repository: "mycel-go-sdk", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./...", "-run", "^TestQuery", "-count=1"}, Checks: []string{"go-typed-parameters-vectors-limits-results"}},
			{ID: "rust-sdk-query-contract", Repository: "mycel-rust-sdk", Command: "cargo", Args: []string{"test", "-p", "mycel-sdk", "query", "--lib"}, Checks: []string{"rust-typed-parameters-vectors-limits-results"}},
			{ID: "console-query-contract", Repository: "mycel-console", Command: "npm", Args: []string{"test", "--", "--runInBand", "src/services/adminService.test.ts", "src/features/spaces/pages/SpaceDetailPage.test.tsx"}, Checks: []string{"console-typed-parameters", "console-resource-limits", "console-explain", "console-score-rank-evidence", "console-read-only-retrieval-default", "no-query-vector-logging"}},
		}},
		{ID: "SR-SHARED-RETRIEVAL-QUALIFICATION-001", Name: "phase9-source-contract-and-redaction", Steps: []Step{{
			ID: "lab-phase9-contract-fixture", Repository: "mycel-lab", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/reliability/spec", "./internal/reliability/phase9", "-run", "^TestSemanticRefactoringPhase9|^TestDefinitions", "-count=1"},
			Checks: []string{"phase9-contract-is-nondestructive", "flat-exact-remains-authoritative", "search-profiles-remain-deferred", "query-values-are-redacted", "continuations-are-bounded", "phase8-invariants-remain-authoritative"},
		}}},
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
		return fmt.Errorf("invalid Phase 9 scenario definition")
	}
	for _, step := range definition.Steps {
		if step.ID == "" || step.Repository == "" || step.Command == "" || len(step.Args) == 0 || len(step.Checks) == 0 {
			return fmt.Errorf("invalid Phase 9 step in %s", definition.ID)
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
