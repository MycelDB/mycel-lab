package phase13

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/executil"
)

const (
	reportSchemaVersion = "reliability.mycel.io/semantic-refactoring-phase13-scenario/v1alpha1"
	maximumOutputBytes  = 256 * 1024
)

type Options struct {
	WorkspaceRoot string
	ArtifactRoot  string
	RequireClean  bool
	Executor      Executor
	Inspector     SourceInspector
	Now           func() time.Time
}

type Command struct {
	Directory string
	Name      string
	Args      []string
	Env       map[string]string
}

type CommandResult struct {
	Stdout []byte
	Stderr []byte
}

type Executor interface {
	Run(context.Context, Command) (CommandResult, error)
}

type LocalExecutor struct{}

func (LocalExecutor) Run(ctx context.Context, command Command) (CommandResult, error) {
	cmd := executil.CommandContext(ctx, command.Name, command.Args...)
	cmd.Dir = command.Directory
	cmd.Env = append([]string(nil), os.Environ()...)
	keys := make([]string, 0, len(command.Env))
	for key := range command.Env {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		cmd.Env = append(cmd.Env, key+"="+command.Env[key])
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	result := CommandResult{Stdout: stdout.Bytes(), Stderr: stderr.Bytes()}
	if err != nil {
		return result, fmt.Errorf("%s: %w", executil.ShellCommand(command.Name, command.Args...), err)
	}
	return result, nil
}

type SourceInfo struct {
	Repository string `json:"repository"`
	Revision   string `json:"revision"`
	Tree       string `json:"tree"`
	Branch     string `json:"branch,omitempty"`
	Dirty      bool   `json:"dirty"`
}

type SourceInspector interface {
	Inspect(context.Context, string, string) (SourceInfo, error)
}

type GitSourceInspector struct{}

func (GitSourceInspector) Inspect(ctx context.Context, repository, directory string) (SourceInfo, error) {
	revision, err := runGit(ctx, directory, "rev-parse", "HEAD")
	if err != nil {
		return SourceInfo{}, fmt.Errorf("inspect %s revision: %w", repository, err)
	}
	tree, err := runGit(ctx, directory, "rev-parse", "HEAD^{tree}")
	if err != nil {
		return SourceInfo{}, fmt.Errorf("inspect %s tree: %w", repository, err)
	}
	branch, err := runGit(ctx, directory, "branch", "--show-current")
	if err != nil {
		return SourceInfo{}, fmt.Errorf("inspect %s branch: %w", repository, err)
	}
	status, err := runGit(ctx, directory, "status", "--porcelain=v1")
	if err != nil {
		return SourceInfo{}, fmt.Errorf("inspect %s status: %w", repository, err)
	}
	return SourceInfo{
		Repository: repository,
		Revision:   strings.TrimSpace(revision),
		Tree:       strings.TrimSpace(tree),
		Branch:     strings.TrimSpace(branch),
		Dirty:      strings.TrimSpace(status) != "",
	}, nil
}

func runGit(ctx context.Context, directory string, args ...string) (string, error) {
	cmd := executil.CommandContext(ctx, "git", append([]string{"-C", directory}, args...)...)
	output, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%s: %w", executil.ShellCommand("git", append([]string{"-C", directory}, args...)...), err)
	}
	return string(output), nil
}

type StepReport struct {
	ID            string            `json:"id"`
	Repository    string            `json:"repository"`
	Checks        []string          `json:"checks,omitempty"`
	Command       string            `json:"command"`
	Environment   map[string]string `json:"environment,omitempty"`
	Status        string            `json:"status"`
	StartedAt     time.Time         `json:"startedAt"`
	FinishedAt    time.Time         `json:"finishedAt"`
	Duration      string            `json:"duration"`
	StdoutSHA256  string            `json:"stdoutSHA256"`
	StderrSHA256  string            `json:"stderrSHA256"`
	OutputLogPath string            `json:"outputLogPath"`
	OutputTrimmed bool              `json:"outputTrimmed,omitempty"`
	Error         string            `json:"error,omitempty"`
}

type Report struct {
	SchemaVersion    string       `json:"schemaVersion"`
	APIContractID    string       `json:"apiContractId"`
	ScenarioID       string       `json:"scenarioId"`
	ScenarioName     string       `json:"scenarioName"`
	NonDestructive   bool         `json:"nonDestructive"`
	Status           string       `json:"status"`
	StartedAt        time.Time    `json:"startedAt"`
	FinishedAt       time.Time    `json:"finishedAt"`
	Duration         string       `json:"duration"`
	ArtifactRoot     string       `json:"artifactRoot"`
	ContractSHA256   string       `json:"contractSHA256"`
	RequireClean     bool         `json:"requireClean"`
	Sources          []SourceInfo `json:"sources"`
	SourceStable     bool         `json:"sourceStable"`
	Steps            []StepReport `json:"steps"`
	RedactionPassed  bool         `json:"redactionPassed"`
	FailureCategory  string       `json:"failureCategory,omitempty"`
	CompletedChecks  []string     `json:"completedChecks,omitempty"`
	ContractCheckSet []string     `json:"contractCheckSet"`
	ImageProvenance  string       `json:"imageProvenance"`
	artifactPath     string
}

type contractFixture struct {
	Phase         int    `json:"phase"`
	Destructive   bool   `json:"destructive"`
	APIContractID string `json:"apiContractId"`
	Scenarios     []struct {
		ID             string   `json:"id"`
		Name           string   `json:"name"`
		NonDestructive bool     `json:"nonDestructive"`
		Checks         []string `json:"checks"`
	} `json:"contractScenarios"`
	Redaction struct {
		ForbiddenArtifactKeys []string `json:"forbiddenArtifactKeys"`
	} `json:"redaction"`
}

func ResolveWorkspaceRoot(start string) (string, error) {
	if strings.TrimSpace(start) == "" {
		start = "."
	}
	absolute, err := filepath.Abs(start)
	if err != nil {
		return "", err
	}
	for current := absolute; ; current = filepath.Dir(current) {
		if workspaceLooksComplete(current) {
			return current, nil
		}
		parent := filepath.Dir(current)
		if parent == current {
			break
		}
	}
	return "", fmt.Errorf("could not find a MycelDB semantic-refactoring workspace from %s", absolute)
}

func workspaceLooksComplete(root string) bool {
	for _, directory := range repositoryDirectories {
		info, err := os.Stat(filepath.Join(root, directory))
		if err != nil || !info.IsDir() {
			return false
		}
	}
	info, err := os.Stat(filepath.Join(root, ContractFixturePath))
	return err == nil && !info.IsDir()
}

func Run(ctx context.Context, scenarioID string, options Options) (Report, error) {
	definition, ok := DefinitionByID(scenarioID)
	if !ok {
		return Report{}, fmt.Errorf("unknown Phase 13 scenario %q", scenarioID)
	}
	if err := validateDefinition(definition); err != nil {
		return Report{}, err
	}
	workspaceRoot, err := ResolveWorkspaceRoot(options.WorkspaceRoot)
	if err != nil {
		return Report{}, err
	}
	fixture, fixtureBytes, contractScenario, err := loadAndValidateContract(workspaceRoot, definition)
	if err != nil {
		return Report{}, err
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	started := now().UTC()
	artifactBase := strings.TrimSpace(options.ArtifactRoot)
	if artifactBase == "" {
		artifactBase = filepath.Join(workspaceRoot, "mycel-lab", "artifacts", "phase13-contract")
	} else if !filepath.IsAbs(artifactBase) {
		artifactBase = filepath.Join(workspaceRoot, artifactBase)
	}
	artifactRoot := filepath.Join(artifactBase, strings.ToLower(scenarioID)+"-"+started.Format("20060102-150405.000000000"))
	if err := os.MkdirAll(artifactRoot, 0o755); err != nil {
		return Report{}, err
	}
	report := Report{
		SchemaVersion:    reportSchemaVersion,
		APIContractID:    fixture.APIContractID,
		ScenarioID:       definition.ID,
		ScenarioName:     definition.Name,
		NonDestructive:   true,
		Status:           "running",
		StartedAt:        started,
		ArtifactRoot:     publicArtifactRoot(artifactRoot, workspaceRoot),
		artifactPath:     artifactRoot,
		ContractSHA256:   digestBytes(fixtureBytes),
		RequireClean:     options.RequireClean,
		RedactionPassed:  true,
		SourceStable:     true,
		ContractCheckSet: append([]string(nil), contractScenario.Checks...),
		ImageProvenance:  "not_applicable_no_environment_created",
	}
	executor := options.Executor
	if executor == nil {
		executor = LocalExecutor{}
	}
	inspector := options.Inspector
	if inspector == nil {
		inspector = GitSourceInspector{}
	}

	repositories := scenarioRepositories(definition)
	initialSources := map[string]SourceInfo{}
	for _, repository := range repositories {
		directory, _ := repositoryDirectory(repository)
		source, inspectErr := inspector.Inspect(ctx, repository, filepath.Join(workspaceRoot, directory))
		if inspectErr != nil {
			report.Status = "failed"
			report.FailureCategory = "source_provenance_unavailable"
			return finishReport(report, now, artifactRoot, inspectErr)
		}
		report.Sources = append(report.Sources, source)
		initialSources[repository] = source
		if options.RequireClean && source.Dirty {
			report.Status = "failed"
			report.FailureCategory = "dirty_source"
			return finishReport(report, now, artifactRoot, fmt.Errorf("repository %s has uncommitted changes", repository))
		}
	}

	completedChecks := map[string]struct{}{}
	var scenarioErrors []error
	for index, step := range definition.Steps {
		stepStarted := now().UTC()
		directory, _ := repositoryDirectory(step.Repository)
		command := Command{
			Directory: filepath.Join(workspaceRoot, directory),
			Name:      step.Command,
			Args:      append([]string(nil), step.Args...),
			Env:       cloneStringMap(step.Env),
		}
		result, stepErr := executor.Run(ctx, command)
		stepFinished := now().UTC()
		stdoutDigest := digestBytes(result.Stdout)
		stderrDigest := digestBytes(result.Stderr)
		stdout, stdoutClean := sanitizeOutput(redactLocalPath(result.Stdout, workspaceRoot), fixture.Redaction.ForbiddenArtifactKeys)
		stderr, stderrClean := sanitizeOutput(redactLocalPath(result.Stderr, workspaceRoot), fixture.Redaction.ForbiddenArtifactKeys)
		errorText := ""
		errorClean := true
		if stepErr != nil {
			sanitizedError, clean := sanitizeOutput(redactLocalPath([]byte(stepErr.Error()), workspaceRoot), fixture.Redaction.ForbiddenArtifactKeys)
			errorText = string(sanitizedError)
			errorClean = clean
		}
		stdout, stdoutTrimmed := boundedOutput(stdout)
		stderr, stderrTrimmed := boundedOutput(stderr)
		logName := fmt.Sprintf("%02d-%s.log", index+1, safeName(step.ID))
		logPath := filepath.Join(artifactRoot, logName)
		logContents := formatStepLog(command, errorText, stdout, stderr)
		if writeErr := os.WriteFile(logPath, []byte(logContents), 0o600); writeErr != nil {
			stepErr = errors.Join(stepErr, writeErr)
		}
		stepStatus := "passed"
		if stepErr != nil || !stdoutClean || !stderrClean || !errorClean {
			stepStatus = "failed"
		}
		stepReport := StepReport{
			ID:            step.ID,
			Repository:    step.Repository,
			Checks:        append([]string(nil), step.Checks...),
			Command:       executil.ShellCommand(step.Command, step.Args...),
			Environment:   cloneStringMap(step.Env),
			Status:        stepStatus,
			StartedAt:     stepStarted,
			FinishedAt:    stepFinished,
			Duration:      stepFinished.Sub(stepStarted).String(),
			StdoutSHA256:  stdoutDigest,
			StderrSHA256:  stderrDigest,
			OutputLogPath: logName,
			OutputTrimmed: stdoutTrimmed || stderrTrimmed,
		}
		if stepErr != nil {
			stepReport.Error = errorText
			scenarioErrors = append(scenarioErrors, fmt.Errorf("step %s failed; see %s", step.ID, logName))
		}
		if !stdoutClean || !stderrClean || !errorClean {
			report.RedactionPassed = false
			if stepReport.Error == "" {
				stepReport.Error = "forbidden artifact token was redacted"
			}
			scenarioErrors = append(scenarioErrors, fmt.Errorf("step %s output contained a forbidden artifact token", step.ID))
		}
		if stepStatus == "passed" {
			for _, check := range step.Checks {
				completedChecks[check] = struct{}{}
			}
		}
		report.Steps = append(report.Steps, stepReport)
		if ctx.Err() != nil {
			scenarioErrors = append(scenarioErrors, ctx.Err())
			break
		}
	}
	report.CompletedChecks = sortedSet(completedChecks)
	if ctx.Err() == nil {
		for _, repository := range repositories {
			directory, _ := repositoryDirectory(repository)
			current, inspectErr := inspector.Inspect(ctx, repository, filepath.Join(workspaceRoot, directory))
			if inspectErr != nil {
				report.SourceStable = false
				scenarioErrors = append(scenarioErrors, fmt.Errorf("postflight source inspection for %s: %w", repository, inspectErr))
				continue
			}
			initial := initialSources[repository]
			if current.Revision != initial.Revision || current.Tree != initial.Tree || (options.RequireClean && current.Dirty) {
				report.SourceStable = false
				scenarioErrors = append(scenarioErrors, fmt.Errorf("repository %s changed during scenario execution", repository))
			}
		}
	} else {
		report.SourceStable = false
	}
	if len(scenarioErrors) > 0 {
		report.Status = "failed"
		if report.FailureCategory == "" {
			if ctx.Err() != nil {
				report.FailureCategory = "scenario_timeout_or_cancellation"
			} else if !report.SourceStable {
				report.FailureCategory = "source_changed_during_run"
			} else if !report.RedactionPassed {
				report.FailureCategory = "artifact_redaction_failure"
			} else {
				report.FailureCategory = "scenario_step_failed"
			}
		}
		return finishReport(report, now, artifactRoot, errors.Join(scenarioErrors...))
	}
	if len(report.CompletedChecks) != len(report.ContractCheckSet) {
		report.Status = "failed"
		report.FailureCategory = "incomplete_contract_coverage"
		return finishReport(report, now, artifactRoot, errors.New("not every contract check completed"))
	}
	report.Status = "passed"
	return finishReport(report, now, artifactRoot, nil)
}

func finishReport(report Report, now func() time.Time, artifactRoot string, runErr error) (Report, error) {
	report.FinishedAt = now().UTC()
	report.Duration = report.FinishedAt.Sub(report.StartedAt).String()
	if report.Status == "running" {
		if runErr == nil {
			report.Status = "passed"
		} else {
			report.Status = "failed"
		}
	}
	if writeErr := writeJSONAtomic(filepath.Join(artifactRoot, "report.json"), report); writeErr != nil {
		runErr = errors.Join(runErr, writeErr)
	}
	redactionEvidence := map[string]any{
		"schemaVersion": "reliability.mycel.io/artifact-redaction/v1alpha1",
		"passed":        report.RedactionPassed,
		"scenarioId":    report.ScenarioID,
	}
	if writeErr := writeJSONAtomic(filepath.Join(artifactRoot, "redaction-scan.json"), redactionEvidence); writeErr != nil {
		runErr = errors.Join(runErr, writeErr)
	}
	if runErr != nil {
		return report, runErr
	}
	return report, nil
}

func loadAndValidateContract(workspaceRoot string, definition Definition) (contractFixture, []byte, struct {
	ID             string   `json:"id"`
	Name           string   `json:"name"`
	NonDestructive bool     `json:"nonDestructive"`
	Checks         []string `json:"checks"`
}, error) {
	var emptyScenario struct {
		ID             string   `json:"id"`
		Name           string   `json:"name"`
		NonDestructive bool     `json:"nonDestructive"`
		Checks         []string `json:"checks"`
	}
	raw, err := os.ReadFile(filepath.Join(workspaceRoot, ContractFixturePath))
	if err != nil {
		return contractFixture{}, nil, emptyScenario, err
	}
	var fixture contractFixture
	if err := json.Unmarshal(raw, &fixture); err != nil {
		return contractFixture{}, nil, emptyScenario, err
	}
	if fixture.Phase != 13 || fixture.Destructive || fixture.APIContractID != ContractID {
		return contractFixture{}, nil, emptyScenario, errors.New("invalid Phase 13 hardening-evidence contract identity")
	}
	for _, scenario := range fixture.Scenarios {
		if scenario.ID != definition.ID {
			continue
		}
		if scenario.Name != definition.Name || !scenario.NonDestructive {
			return contractFixture{}, nil, emptyScenario, fmt.Errorf("scenario %s identity drifted from the contract fixture", definition.ID)
		}
		covered := sortedChecks(definition.Steps)
		expected := append([]string(nil), scenario.Checks...)
		sort.Strings(expected)
		if !equalStrings(covered, expected) {
			return contractFixture{}, nil, emptyScenario, fmt.Errorf("scenario %s executable checks do not match the contract fixture: executable=%v fixture=%v", definition.ID, covered, expected)
		}
		return fixture, raw, scenario, nil
	}
	return contractFixture{}, nil, emptyScenario, fmt.Errorf("scenario %s is not declared in the contract fixture", definition.ID)
}

func scenarioRepositories(definition Definition) []string {
	seen := make(map[string]struct{}, len(repositoryDirectories))
	for repository := range repositoryDirectories {
		seen[repository] = struct{}{}
	}
	for _, step := range definition.Steps {
		seen[step.Repository] = struct{}{}
	}
	return sortedSet(seen)
}

func publicArtifactRoot(artifactRoot, workspaceRoot string) string {
	if relative, err := filepath.Rel(workspaceRoot, artifactRoot); err == nil && relative != "." && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return filepath.ToSlash(filepath.Join("[WORKSPACE]", relative))
	}
	return filepath.ToSlash(filepath.Join("[ARTIFACT_ROOT]", filepath.Base(artifactRoot)))
}

func redactLocalPath(raw []byte, workspaceRoot string) []byte {
	if len(raw) == 0 || strings.TrimSpace(workspaceRoot) == "" {
		return raw
	}
	return bytes.ReplaceAll(raw, []byte(workspaceRoot), []byte("[WORKSPACE]"))
}

func sanitizeOutput(raw []byte, forbidden []string) ([]byte, bool) {
	output := string(raw)
	clean := true
	for _, token := range forbidden {
		if token == "" || !strings.Contains(output, token) {
			continue
		}
		clean = false
		output = strings.ReplaceAll(output, token, "[REDACTED]")
	}
	return []byte(output), clean
}

func boundedOutput(raw []byte) ([]byte, bool) {
	if len(raw) <= maximumOutputBytes {
		return raw, false
	}
	return append([]byte("[output trimmed to final 256 KiB]\n"), raw[len(raw)-maximumOutputBytes:]...), true
}

func formatStepLog(command Command, errorText string, stdout, stderr []byte) string {
	var builder strings.Builder
	builder.WriteString("command: ")
	builder.WriteString(executil.ShellCommand(command.Name, command.Args...))
	builder.WriteString("\n")
	if errorText != "" {
		builder.WriteString("error: ")
		builder.WriteString(errorText)
		builder.WriteString("\n")
	}
	builder.WriteString("\nstdout:\n")
	builder.Write(stdout)
	builder.WriteString("\n\nstderr:\n")
	builder.Write(stderr)
	builder.WriteString("\n")
	return builder.String()
}

func digestBytes(raw []byte) string {
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func writeJSONAtomic(path string, value any) error {
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	temporary := path + ".tmp"
	if err := os.WriteFile(temporary, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(temporary, path)
}

func cloneStringMap(input map[string]string) map[string]string {
	if len(input) == 0 {
		return nil
	}
	output := make(map[string]string, len(input))
	for key, value := range input {
		output[key] = value
	}
	return output
}

func sortedSet(input map[string]struct{}) []string {
	output := make([]string, 0, len(input))
	for value := range input {
		output = append(output, value)
	}
	sort.Strings(output)
	return output
}

func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

func safeName(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	var builder strings.Builder
	lastDash := false
	for _, char := range value {
		if (char >= 'a' && char <= 'z') || (char >= '0' && char <= '9') {
			builder.WriteRune(char)
			lastDash = false
			continue
		}
		if !lastDash {
			builder.WriteByte('-')
			lastDash = true
		}
	}
	return strings.Trim(builder.String(), "-")
}
