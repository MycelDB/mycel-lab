package runner

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/releasebundle"
)

const clusterReleaseGateSuite = "cluster-release-gate"

// The named gate must cover the canonical five members, not an independently
// assembled subset with the same suite name. The bundle separately pins order
// and file contents.
var clusterReleaseGateMembers = []string{
	"compose-cluster-validation",
	"compose-cluster-repository-backup",
	"k3d-cluster-validation",
	"k3d-system-backup-restore",
	"k3d-cluster-repository-restore",
}

// The same build-method policy used to capture runtime evidence must pass
// before a canonical cluster gate member can allocate anything.
func clusterGateDaemonImage(bundle *releasebundle.Bundle, scenarioName string) (*releasebundle.ImageIdentity, error) {
	if !slices.Contains(clusterReleaseGateMembers, scenarioName) {
		return nil, nil
	}
	if !releasebundle.RecognizedImageBuildMethod(bundle.Images.Daemon.Provenance.BuildMethod) {
		return nil, errors.New("cluster release gate daemon build method is not recognized for runtime provenance")
	}
	return &bundle.Images.Daemon, nil
}

func validateClusterReleaseGateMembers(names []string) error {
	if !slices.Equal(names, clusterReleaseGateMembers) {
		return fmt.Errorf("%s requires exactly the five canonical scenarios in suite order", clusterReleaseGateSuite)
	}
	return nil
}

// This is a final acceptance check, distinct from the assertions evaluated as
// each scenario runs. Use only this invocation's returned artifact roots; a
// stale or unrelated run in the parent directory cannot supply missing evidence.
func checkClusterReleaseGateEvidence(results []Result) error {
	names := make([]string, len(results))
	for i, result := range results {
		names[i] = result.ScenarioName
	}
	if err := validateClusterReleaseGateMembers(names); err != nil {
		return err
	}
	seenRuns := make(map[string]bool, len(results))
	seenRoots := make(map[string]bool, len(results))
	var failures []error
	for _, result := range results {
		root := filepath.Clean(result.ArtifactRoot)
		if seenRuns[result.RunID] || seenRoots[root] {
			return errors.New("cluster release gate evidence reuses a run ID or artifact root")
		}
		seenRuns[result.RunID], seenRoots[root] = true, true
		if err := checkClusterReleaseGateRun(result); err != nil {
			failures = append(failures, fmt.Errorf("%s evidence: %w", result.ScenarioName, err))
		}
	}
	return errors.Join(failures...)
}

func checkClusterReleaseGateRun(result Result) error {
	if result.DryRun || result.Status != RunPassed || result.RunID == "" || result.ArtifactRoot == "" ||
		result.StartedAt.IsZero() || result.FinishedAt.IsZero() || result.FinishedAt.Before(result.StartedAt) {
		return errors.New("complete passing live scenario result required")
	}
	root, err := os.OpenRoot(result.ArtifactRoot)
	if err != nil {
		return errors.New("scenario artifact directory unavailable")
	}
	defer root.Close()

	terminal, err := readClusterReleaseGateReport(root, "result.json")
	if err != nil {
		return err
	}
	var recordedRun, recordedScenario string
	var recordedStart, recordedFinish time.Time
	if json.Unmarshal(terminal["runId"], &recordedRun) != nil || recordedRun != result.RunID ||
		json.Unmarshal(terminal["scenarioName"], &recordedScenario) != nil || recordedScenario != result.ScenarioName ||
		json.Unmarshal(terminal["startedAt"], &recordedStart) != nil || !recordedStart.Equal(result.StartedAt) ||
		json.Unmarshal(terminal["finishedAt"], &recordedFinish) != nil || !recordedFinish.Equal(result.FinishedAt) ||
		!bytes.Equal(terminal["status"], []byte(`"passed"`)) || !bytes.Equal(terminal["dryRun"], []byte("false")) {
		return errors.New("result.json must match the passing live invocation")
	}

	oracle, err := readClusterReleaseGateReport(root, "oracle/final-report.json")
	if err != nil {
		return err
	}
	if skipped, present := oracle["assertionsSkipped"]; present && !bytes.Equal(skipped, []byte("false")) {
		return errors.New("final oracle assertions must not be skipped")
	}
	// Observation OK may be false because advisory reads failed during restart.
	if !bytes.Equal(oracle["assertionsOk"], []byte("true")) {
		return errors.New("final oracle required assertions must pass")
	}
	count, err := strconv.Atoi(string(oracle["unresolvedGraphCommits"]))
	if err != nil || count < 0 {
		return errors.New("final oracle must report an explicit nonnegative integer unresolvedGraphCommits")
	}
	if count != 0 {
		return fmt.Errorf("unresolvedGraphCommits=%d, want 0", count)
	}
	return nil
}

func readClusterReleaseGateReport(root *os.Root, name string) (map[string]json.RawMessage, error) {
	// Only the already-terminal summary reports are needed. Do not follow
	// artifact file symlinks or record report contents in an error.
	const maxReportBytes = 1 << 20
	unavailable := fmt.Errorf("missing, non-regular, or oversized %s", name)
	if dir := filepath.Dir(name); dir != "." {
		info, err := root.Lstat(dir)
		if err != nil || !info.IsDir() {
			return nil, unavailable
		}
	}
	info, err := root.Lstat(name)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxReportBytes {
		return nil, unavailable
	}
	file, err := root.Open(name)
	if err != nil {
		return nil, unavailable
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxReportBytes+1))
	if err != nil || len(data) > maxReportBytes {
		return nil, unavailable
	}

	// Decode exactly one object and reject duplicate fields rather than
	// accepting whichever assertion or counter happens to appear last.
	decoder := json.NewDecoder(bytes.NewReader(data))
	malformed := fmt.Errorf("malformed %s", name)
	if start, err := decoder.Token(); err != nil || start != json.Delim('{') {
		return nil, malformed
	}
	fields := make(map[string]json.RawMessage)
	for decoder.More() {
		token, err := decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok || fields[key] != nil {
			return nil, malformed
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return nil, malformed
		}
		fields[key] = value
	}
	if end, err := decoder.Token(); err != nil || end != json.Delim('}') {
		return nil, malformed
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, malformed
	}
	return fields, nil
}
