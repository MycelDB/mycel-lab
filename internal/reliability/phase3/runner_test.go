package phase3

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type fakeExecutor struct {
	commands []Command
	failStep string
}

func (f *fakeExecutor) Run(_ context.Context, command Command) (CommandResult, error) {
	f.commands = append(f.commands, command)
	if filepath.Base(command.Directory) == f.failStep {
		return CommandResult{Stdout: []byte("partial output")}, errors.New("fixture failure")
	}
	return CommandResult{Stdout: []byte("ok\n")}, nil
}

type fakeInspector struct {
	dirty string
}

func (f fakeInspector) Inspect(_ context.Context, repository, _ string) (SourceInfo, error) {
	return SourceInfo{Repository: repository, Revision: "0123456789abcdef", Branch: "refactor_semantic", Dirty: repository == f.dirty}, nil
}

func TestDefinitionsMatchPhase3ContractFixture(t *testing.T) {
	workspaceRoot, err := ResolveWorkspaceRoot(filepath.Join("..", "..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	for _, definition := range Definitions() {
		if err := validateDefinition(definition); err != nil {
			t.Fatalf("validate %s: %v", definition.ID, err)
		}
		if _, _, _, err := loadAndValidateContract(workspaceRoot, definition); err != nil {
			t.Fatalf("contract %s: %v", definition.ID, err)
		}
	}
}

func TestRunExecutesNonDestructiveScenarioAndWritesEvidence(t *testing.T) {
	workspaceRoot := fixtureWorkspace(t)
	executor := &fakeExecutor{}
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	report, err := Run(context.Background(), "SR-CATALOG-RECOVERY-001", Options{
		WorkspaceRoot: workspaceRoot,
		ArtifactRoot:  t.TempDir(),
		RequireClean:  true,
		Executor:      executor,
		Inspector:     fakeInspector{},
		Now: func() time.Time {
			now = now.Add(time.Second)
			return now
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if report.Status != "passed" || !report.NonDestructive || !report.RedactionPassed {
		t.Fatalf("report=%+v", report)
	}
	if len(executor.commands) != 1 || executor.commands[0].Name != "go" || executor.commands[0].Env["GOWORK"] != "off" {
		t.Fatalf("commands=%+v", executor.commands)
	}
	if len(report.CompletedChecks) != len(report.ContractCheckSet) {
		t.Fatalf("completed=%v contract=%v", report.CompletedChecks, report.ContractCheckSet)
	}
	for _, name := range []string{"report.json", "redaction-scan.json", "01-daemon-schema-claim-recovery.log"} {
		if _, err := os.Stat(filepath.Join(report.ArtifactRoot, name)); err != nil {
			t.Fatalf("artifact %s: %v", name, err)
		}
	}
}

func TestRunFailsClosedForDirtyRequiredSource(t *testing.T) {
	workspaceRoot := fixtureWorkspace(t)
	executor := &fakeExecutor{}
	report, err := Run(context.Background(), "SR-INFERENCE-MIGRATION-001", Options{
		WorkspaceRoot: workspaceRoot,
		ArtifactRoot:  t.TempDir(),
		RequireClean:  true,
		Executor:      executor,
		Inspector:     fakeInspector{dirty: "mycel"},
	})
	if err == nil || report.Status != "failed" || report.FailureCategory != "dirty_source" {
		t.Fatalf("report=%+v err=%v", report, err)
	}
	if len(executor.commands) != 0 {
		t.Fatalf("executed commands despite dirty source: %+v", executor.commands)
	}
	if _, statErr := os.Stat(filepath.Join(report.ArtifactRoot, "report.json")); statErr != nil {
		t.Fatal(statErr)
	}
}

func TestRunRedactsForbiddenArtifactTokensAndFails(t *testing.T) {
	workspaceRoot := fixtureWorkspace(t)
	executor := ExecutorFunc(func(_ context.Context, _ Command) (CommandResult, error) {
		return CommandResult{Stdout: []byte("credentialSecret=must-not-persist")}, nil
	})
	report, err := Run(context.Background(), "SR-CATALOG-RECOVERY-001", Options{
		WorkspaceRoot: workspaceRoot,
		ArtifactRoot:  t.TempDir(),
		Executor:      executor,
		Inspector:     fakeInspector{},
	})
	if err == nil || report.RedactionPassed || report.FailureCategory != "artifact_redaction_failure" {
		t.Fatalf("report=%+v err=%v", report, err)
	}
	raw, readErr := os.ReadFile(filepath.Join(report.ArtifactRoot, report.Steps[0].OutputLogPath))
	if readErr != nil {
		t.Fatal(readErr)
	}
	if string(raw) == "" || contains(string(raw), "credentialSecret") {
		t.Fatalf("unsafe log=%q", raw)
	}
}

type ExecutorFunc func(context.Context, Command) (CommandResult, error)

func (f ExecutorFunc) Run(ctx context.Context, command Command) (CommandResult, error) {
	return f(ctx, command)
}

func fixtureWorkspace(t *testing.T) string {
	t.Helper()
	workspace := t.TempDir()
	for _, directory := range repositoryDirectories {
		if err := os.MkdirAll(filepath.Join(workspace, directory), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	sourceWorkspace, err := ResolveWorkspaceRoot(filepath.Join("..", "..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(sourceWorkspace, ContractFixturePath))
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(workspace, ContractFixturePath)
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return workspace
}

func contains(value, token string) bool {
	for index := 0; index+len(token) <= len(value); index++ {
		if value[index:index+len(token)] == token {
			return true
		}
	}
	return false
}
