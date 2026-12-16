package phase8

import (
	"fmt"
	"sort"
)

const (
	ContractID          = "myceldb-semantic-refactoring-2.0"
	ContractFixturePath = "mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-8-lexical-serving-v1.json"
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
			ID: "SR-LEXICAL-DAAT-EXECUTION-001", Name: "exact-daat-read-view-runtime-and-security-fences",
			Steps: []Step{{
				ID: "daemon-exact-daat-runtime-contract", Repository: "mycel", Command: "go",
				Args:   []string{"test", "./internal/search/lexical/ranking", "./internal/search/lexical/execution", "./internal/search/lexical/readview", "./internal/search/lexical/acquisition", "./internal/search/lexical/serving", "./internal/search/lexical/runtime", "-run", "^(TestDAAT|TestBind|TestRuntime|TestSnapshotComplete|TestIndexOnly|TestWaitForIndex|TestMixedPopulation|TestMixedFallback|TestAuthorizedFallback|TestSecurity|TestHistorical|TestServing|TestPublication|TestPinned|TestAcquire)", "-count=1"},
				Env:    map[string]string{"GOWORK": "off"},
				Checks: []string{"daat-exhaustive-equivalence", "phrase-position-gaps-preserved", "immutable-analyzer-binding-enforced", "homogeneous-shared-statistics-certified", "authorized-first-mixed-fallback", "historical-expiry-and-security-recheck", "bounded-coverage-evidence"},
			}},
		},
		{
			ID: "SR-LEXICAL-TYPED-RETRIEVAL-001", Name: "typed-execute-explain-continuation-and-legacy-translation",
			Steps: []Step{{
				ID: "daemon-typed-lexical-api-contract", Repository: "mycel", Command: "go",
				Args:   []string{"test", "./internal/daemon/api/client", "./internal/retrieval/service", "./internal/session/service", "./internal/search/lexical/parser", "-run", "^(TestPhase8|TestExecuteRetrieval|TestExplainRetrieval|TestNative|TestLegacy|TestParseSource|TestContinuation)", "-count=1"},
				Env:    map[string]string{"GOWORK": "off"},
				Checks: []string{"typed-lexical-execute-and-explain", "explain-is-non-serving-and-redacted", "continuation-plan-binding-fails-closed", "read-write-transaction-rejected-before-work", "legacy-syntax-translates-to-typed-expression", "final-authorization-recheck-before-publication"},
			}},
		},
		{
			ID: "SR-LEXICAL-CUTOVER-001", Name: "persistent-and-system-raft-cutover-across-restart-leader-change-and-recovery",
			Steps: []Step{{
				ID: "daemon-cutover-contract", Repository: "mycel", Command: "go",
				Args:   []string{"test", "-p=1", "./internal/search/lexical/cutover", "./internal/search/lexical/service", "./internal/daemon/api/client", "./internal/daemon/app", "./internal/cli/cmd", "-run", "^(TestPromote|TestPromotion|TestPersistentController|TestOperatorMailbox|TestModuleLegacyWriteGate|TestModuleInitRestoresPersistentNativeAuthority|TestNativePromotion|TestNativeLexicalRuntime|TestLexicalCutoverOperator|TestAdminLexicalCutover|TestReadLexicalEquivalence|TestReplicatedCutover|TestNativeLexicalAuthoritySurvivesRealDaemonRestartAndRollback|TestThreeDaemonLexicalCutoverPromotesAcrossLeaderChangeAndRollsBack)", "-count=1"},
				Env:    map[string]string{"GOWORK": "off"},
				Checks: []string{"legacy-authority-default", "production-runtime-registers-only-active-ready-versions", "promotion-requires-complete-qualified-evidence", "promotion-and-rollback-use-persistent-revision-cas", "successful-promotion-disables-legacy-writes", "legacy-hybrid-fails-closed-after-promotion", "legacy-status-fails-closed-after-promotion", "rollback-catches-up-before-reenabling-legacy-writes", "standalone-operator-commands-ingest-bounded-equivalence-evidence", "multi-node-without-replicated-authority-fails-closed", "distributed-system-raft-authority-is-linearizable", "all-configured-members-must-acknowledge", "unavailable-member-blocks-transition-until-recovery", "daemon-restart-and-leader-change-preserve-native-authority", "replica-local-rollback-catchup-precedes-cluster-cas", "restart-restores-native-authority-before-service-start"},
			}},
		},
		{
			ID: "SR-LEXICAL-CLIENTS-001", Name: "typed-lexical-sdk-and-console-delivery",
			Steps: []Step{
				{ID: "api-phase8-contract", Repository: "mycel-api", Command: "python3", Args: []string{"scripts/check-semantic-refactoring-contracts.py"}, Checks: []string{"api-phase8-contract-synchronized"}},
				{ID: "go-sdk-typed-lexical-contract", Repository: "mycel-go-sdk", Command: "go", Args: []string{"test", "./...", "-run", "^Test(NewLexical|LexicalRetrieval|LexicalEvidence|LexicalAccess|Lexical)", "-count=1"}, Env: map[string]string{"GOWORK": "off"}, Checks: []string{"go-sdk-typed-execute-explain-pagination-evidence-errors"}},
				{ID: "rust-sdk-typed-lexical-contract", Repository: "mycel-rust-sdk", Command: "cargo", Args: []string{"test", "-p", "mycel-sdk", "lexical", "--lib"}, Checks: []string{"rust-sdk-typed-execute-explain-pagination-evidence-errors"}},
				{ID: "console-typed-lexical-contract", Repository: "mycel-console", Command: "npm", Args: []string{"test", "--", "--runInBand", "src/features/retrieval/pages/ExactRetrievalPage.test.tsx", "src/components/layout/AppShell.test.tsx", "src/components/layout/Sidebar.test.tsx"}, Checks: []string{"console-qualified-path-uses-typed-retrieval", "console-lexical-evidence-and-pagination", "console-legacy-search-route-redirected"}},
				{ID: "lab-phase8-contract-fixture", Repository: "mycel-lab", Command: "go", Args: []string{"test", "./internal/reliability/spec", "-run", "^TestSemanticRefactoringPhase8LexicalServingContractFixture$", "-count=1"}, Env: map[string]string{"GOWORK": "off"}, Checks: []string{"phase8-source-contract-is-nondestructive-and-redacted"}},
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
		return fmt.Errorf("invalid Phase 8 scenario definition")
	}
	for _, step := range definition.Steps {
		if step.ID == "" || step.Repository == "" || step.Command == "" || len(step.Args) == 0 || len(step.Checks) == 0 {
			return fmt.Errorf("invalid Phase 8 step in %s", definition.ID)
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
