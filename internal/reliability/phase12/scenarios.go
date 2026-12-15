package phase12

import (
	"fmt"
	"sort"
)

const (
	ContractID          = "myceldb-semantic-refactoring-2.0"
	ContractFixturePath = "mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-12-obsolete-surface-removal-v1.json"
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
		{ID: "SR-PHASE12-REMOVED-SURFACES-001", Name: "api-daemon-descriptor-registration-cli-and-source-absence", Steps: []Step{
			{ID: "api-removed-descriptors", Repository: "mycel-api", Command: "python3", Args: []string{"scripts/check-semantic-refactoring-contracts.py"}, Checks: []string{"removed-api-descriptors-are-absent", "domain-semantic-mode-is-reserved-and-absent", "replacement-api-descriptors-remain-available", "persisted-format-removal-boundary-is-documented"}},
			{ID: "daemon-descriptor-registration-cli", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/architecture", "./internal/daemon/server", "./internal/cli/cmd", "-run", "^(TestPhase12.*|TestServerServiceListExcludesRemovedSemanticCompatibilityServices|TestRemovedSemanticCompatibilityCommandsAreUnavailable|TestRootCommandDoesNotRegisterRemovedDeprecatedCommands)$", "-count=1"}, Checks: []string{"removed-daemon-descriptors-are-absent", "removed-daemon-services-are-not-registered", "removed-cli-commands-are-unavailable", "replacement-daemon-services-remain-registered"}},
			{ID: "daemon-source-absence", Repository: "mycel", Command: "bash", Args: []string{"scripts/check-phase12-removed-surfaces.sh"}, Checks: []string{"removed-daemon-adapters-are-absent", "removed-generated-service-files-are-absent", "persisted-state-readers-remain-outside-public-registration"}},
		}},
		{ID: "SR-PHASE12-CLIENTS-CONSOLE-001", Name: "sdk-replacement-clients-and-console-route-command-role-absence", Steps: []Step{
			{ID: "go-sdk-replacement-contract", Repository: "mycel-go-sdk", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./...", "-run", "^TestPhase12", "-count=1"}, Checks: []string{"go-sdk-removed-descriptors-are-absent", "go-sdk-removed-client-fields-are-absent", "go-sdk-replacement-clients-remain-available"}},
			{ID: "go-sdk-source-absence", Repository: "mycel-go-sdk", Command: "bash", Args: []string{"scripts/check-phase12-removed-surfaces.sh"}, Checks: []string{"go-sdk-has-no-compatibility-aliases", "go-sdk-has-no-request-translation"}},
			{ID: "rust-sdk-replacement-contract", Repository: "mycel-rust-sdk", Command: "cargo", Args: []string{"test", "-p", "mycel-sdk", "--test", "phase12_replacement_surfaces"}, Checks: []string{"rust-sdk-replacement-clients-are-generated", "rust-sdk-api-submodule-is-phase12"}},
			{ID: "rust-sdk-source-absence", Repository: "mycel-rust-sdk", Command: "bash", Args: []string{"scripts/check-phase12-removed-surfaces.sh"}, Checks: []string{"rust-sdk-has-no-removed-clients", "rust-sdk-has-no-compatibility-aliases"}},
			{ID: "console-source-absence", Repository: "mycel-console", Command: "npm", Args: []string{"run", "check:phase12"}, Checks: []string{"console-removed-routes-are-absent", "console-removed-tauri-commands-are-absent", "console-semantic-role-capability-assumptions-are-absent"}},
			{ID: "console-route-contract", Repository: "mycel-console", Command: "npm", Args: []string{"test", "--", "--runInBand", "src/components/layout/AppShell.test.tsx", "src/features/console/capabilities.test.ts"}, Checks: []string{"console-removed-routes-fail-closed", "console-target-capabilities-gate-replacement-routes", "console-does-not-translate-removed-requests"}},
		}},
		{ID: "SR-PHASE12-LEGACY-FENCE-001", Name: "legacy-archive-fail-closed-and-nondestructive-qualification-boundary", Steps: []Step{
			{ID: "daemon-legacy-archive-fence", Repository: "mycel", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/cli/cmd", "-run", "^TestValidateRemovedDomainSemanticModes", "-count=1"}, Checks: []string{"legacy-default-semantic-mode-remains-readable", "non-default-legacy-mode-fails-before-restore", "restore-error-provides-migration-guidance", "legacy-state-is-not-silently-reclassified"}},
			{ID: "lab-phase12-contract", Repository: "mycel-lab", Command: "go", Env: map[string]string{"GOWORK": "off"}, Args: []string{"test", "./internal/reliability/spec", "./internal/reliability/phase12", "-run", "^TestSemanticRefactoringPhase12|^TestDefinitions", "-count=1"}, Checks: []string{"phase12-contract-is-nondestructive", "phase12-scenarios-invoke-no-removed-rpc", "compatibility-metadata-advancement-remains-deferred", "phase8-through-phase11-invariants-remain-authoritative", "artifact-output-is-bounded-and-redacted"}},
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
		return fmt.Errorf("invalid Phase 12 scenario definition")
	}
	for _, step := range definition.Steps {
		if step.ID == "" || step.Repository == "" || step.Command == "" || len(step.Args) == 0 || len(step.Checks) == 0 {
			return fmt.Errorf("invalid Phase 12 step in %s", definition.ID)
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
