package phase5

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

type fakeInspector struct{ dirty string }

func (f fakeInspector) Inspect(_ context.Context, repository, _ string) (SourceInfo, error) {
	return SourceInfo{Repository: repository, Revision: "0123456789abcdef", Branch: "refactor_semantic", Dirty: repository == f.dirty}, nil
}

func TestDefinitionsMatchPhase5ContractFixture(t *testing.T) {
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

func TestRunExecutesNonDestructivePhase5ScenarioAndWritesEvidence(t *testing.T) {
	workspaceRoot := fixtureWorkspace(t)
	executor := &fakeExecutor{}
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	report, err := Run(context.Background(), "SR-RETRIEVAL-RECOVERY-001", Options{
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
	if report.Status != "passed" || !report.NonDestructive || !report.RedactionPassed || report.ImageProvenance != "not_applicable_no_environment_created" {
		t.Fatalf("report=%+v", report)
	}
	if len(executor.commands) != 2 {
		t.Fatalf("commands=%+v", executor.commands)
	}
	for _, command := range executor.commands {
		if command.Name != "go" || command.Env["GOWORK"] != "off" {
			t.Fatalf("command=%+v", command)
		}
	}
	for _, name := range []string{"report.json", "redaction-scan.json", "01-daemon-continuation-recovery.log", "02-daemon-maintenance-race.log"} {
		if _, err := os.Stat(filepath.Join(report.artifactPath, name)); err != nil {
			t.Fatalf("artifact %s: %v", name, err)
		}
	}
}

func TestRunFailsClosedForDirtyPhase5Source(t *testing.T) {
	workspaceRoot := fixtureWorkspace(t)
	executor := &fakeExecutor{}
	report, err := Run(context.Background(), "SR-RETRIEVAL-INDEX-001", Options{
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
}

func TestRunRedactsPhase5QueryVectorAndTokenEvidence(t *testing.T) {
	workspaceRoot := fixtureWorkspace(t)
	executor := ExecutorFunc(func(_ context.Context, _ Command) (CommandResult, error) {
		return CommandResult{Stdout: []byte("queryText=must-not-persist rawVector=secret pageToken=opaque")}, nil
	})
	report, err := Run(context.Background(), "SR-RETRIEVAL-RECOVERY-001", Options{
		WorkspaceRoot: workspaceRoot,
		ArtifactRoot:  t.TempDir(),
		Executor:      executor,
		Inspector:     fakeInspector{},
	})
	if err == nil || report.RedactionPassed || report.FailureCategory != "artifact_redaction_failure" {
		t.Fatalf("report=%+v err=%v", report, err)
	}
	raw, readErr := os.ReadFile(filepath.Join(report.artifactPath, report.Steps[0].OutputLogPath))
	if readErr != nil {
		t.Fatal(readErr)
	}
	if contains(string(raw), "queryText") || contains(string(raw), "rawVector") || contains(string(raw), "pageToken") {
		t.Fatalf("unsafe log=%q", raw)
	}
}

func TestReportArtifactRootNeverExposesLocalPaths(t *testing.T) {
	workspace := filepath.Join(string(filepath.Separator), "private", "workspace")
	inside := filepath.Join(workspace, "mycel-lab", "artifacts", "phase5-contract", "run")
	if value := publicArtifactRoot(inside, workspace); value != "[WORKSPACE]/mycel-lab/artifacts/phase5-contract/run" {
		t.Fatalf("workspace artifact root=%q", value)
	}
	outside := filepath.Join(string(filepath.Separator), "other", "artifacts", "run")
	if value := publicArtifactRoot(outside, workspace); value != "[ARTIFACT_ROOT]/run" {
		t.Fatalf("external artifact root=%q", value)
	}
}

func TestRedactLocalPathRemovesWorkspaceEvidence(t *testing.T) {
	workspace := filepath.Join(string(filepath.Separator), "private", "workspace")
	output := redactLocalPath([]byte("compiled "+filepath.Join(workspace, "mycel", "package")), workspace)
	if contains(string(output), workspace) || !contains(string(output), "[WORKSPACE]") {
		t.Fatalf("redacted output=%q", output)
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
