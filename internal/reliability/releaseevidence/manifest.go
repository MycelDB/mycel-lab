package releaseevidence

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

const (
	APIVersion = "reliability.mycel.io/semantic-refactoring-release-evidence/v1"
	Kind       = "SemanticRefactoringReleaseEvidence"
)

var (
	gitObjectPattern   = regexp.MustCompile(`^[0-9a-f]{40}$`)
	sha256Pattern      = regexp.MustCompile(`^[0-9a-f]{64}$`)
	digestPattern      = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	candidatePattern   = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)
	semverPattern      = regexp.MustCompile(`^([0-9]+)\.([0-9]+)\.([0-9]+)(?:-[0-9A-Za-z.-]+)?$`)
	scenarioIDPattern  = regexp.MustCompile(`^SR-PHASE13-[A-Z0-9-]+$`)
	windowsPathPattern = regexp.MustCompile(`^[A-Za-z]:[\\/]`)
)

var requiredRepositories = []string{
	"mycel-api", "mycel", "mycel-go-sdk", "mycel-rust-sdk", "mycel-console", "mycel-lab",
}

type Manifest struct {
	APIVersion string       `json:"apiVersion"`
	Kind       string       `json:"kind"`
	Metadata   Metadata     `json:"metadata"`
	Profile    Profile      `json:"profile"`
	Sources    []Source     `json:"sources"`
	APIPins    APIPins      `json:"apiPins"`
	Packages   PackageLines `json:"packages"`
	Images     []Image      `json:"images"`
	Datasets   []Dataset    `json:"datasets"`
	Scenarios  []Scenario   `json:"scenarios"`
	Artifacts  []Artifact   `json:"artifacts"`
	Claims     []Claim      `json:"claims"`
	Approval   Approval     `json:"approval"`
}

type Metadata struct {
	CandidateID string    `json:"candidateId"`
	GeneratedAt time.Time `json:"generatedAt"`
	ContractID  string    `json:"contractId"`
}

type Profile struct {
	Name              string `json:"name"`
	CorrectnessOnly   bool   `json:"correctnessOnly"`
	HostIsolation     bool   `json:"hostIsolation"`
	WarmupSeconds     int    `json:"warmupSeconds"`
	MeasureSeconds    int    `json:"measureSeconds"`
	Repetitions       int    `json:"repetitions"`
	Concurrency       []int  `json:"concurrency"`
	EnvironmentSHA256 string `json:"environmentSHA256"`
}

type Source struct {
	Repository string `json:"repository"`
	Revision   string `json:"revision"`
	Tree       string `json:"tree"`
	Branch     string `json:"branch"`
	Dirty      bool   `json:"dirty"`
}

type APIPins struct {
	DaemonAPIRevision string `json:"daemonApiRevision"`
	RustAPIRevision   string `json:"rustApiRevision"`
}

type PackageLines struct {
	Daemon            string `json:"daemon"`
	GoSDK             string `json:"goSdk"`
	RustSDK           string `json:"rustSdk"`
	Console           string `json:"console"`
	CompatibilityLine string `json:"compatibilityLine"`
}

type Image struct {
	Name           string `json:"name"`
	Reference      string `json:"reference"`
	Digest         string `json:"digest"`
	SourceRevision string `json:"sourceRevision"`
}

type Dataset struct {
	ID          string `json:"id"`
	Version     string `json:"version"`
	SHA256      string `json:"sha256"`
	Seed        uint64 `json:"seed"`
	EntityCount uint64 `json:"entityCount"`
	Dimensions  uint32 `json:"dimensions"`
}

type Scenario struct {
	ID                  string            `json:"id"`
	ReportPath          string            `json:"reportPath"`
	ReportSHA256        string            `json:"reportSHA256"`
	FreshRun            bool              `json:"freshRun"`
	ReplacementContract bool              `json:"replacementContract"`
	SourceRevisions     map[string]string `json:"sourceRevisions"`
}

type Artifact struct {
	Name            string `json:"name"`
	Path            string `json:"path"`
	SHA256          string `json:"sha256"`
	RedactionPassed bool   `json:"redactionPassed"`
}

type Claim struct {
	Category   string  `json:"category"`
	Name       string  `json:"name"`
	Scope      string  `json:"scope"`
	Unit       string  `json:"unit"`
	Value      float64 `json:"value"`
	Comparator string  `json:"comparator"`
	Threshold  float64 `json:"threshold"`
	Status     string  `json:"status"`
}

type Approval struct {
	DestructiveExecutionAuthorized bool   `json:"destructiveExecutionAuthorized"`
	DestructiveApprovalID          string `json:"destructiveApprovalId"`
	DedicatedPerformanceAuthorized bool   `json:"dedicatedPerformanceAuthorized"`
	PerformanceApprovalID          string `json:"performanceApprovalId"`
}

func Load(path string) (Manifest, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Manifest{}, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var manifest Manifest
	if err := decoder.Decode(&manifest); err != nil {
		return Manifest{}, fmt.Errorf("decode release evidence: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return Manifest{}, errors.New("release evidence must contain exactly one JSON value")
		}
		return Manifest{}, fmt.Errorf("decode trailing release evidence: %w", err)
	}
	if err := manifest.Validate(); err != nil {
		return Manifest{}, err
	}
	return manifest, nil
}

func LoadAndVerify(path string) (Manifest, error) {
	manifest, err := Load(path)
	if err != nil {
		return Manifest{}, err
	}
	base, err := filepath.Abs(filepath.Dir(path))
	if err != nil {
		return Manifest{}, err
	}
	sources := make(map[string]Source, len(manifest.Sources))
	for _, source := range manifest.Sources {
		sources[source.Repository] = source
	}
	for _, scenario := range manifest.Scenarios {
		if err := verifyRelativeFile(base, scenario.ReportPath, scenario.ReportSHA256); err != nil {
			return Manifest{}, fmt.Errorf("scenario %s report: %w", scenario.ID, err)
		}
		if err := verifyScenarioReport(base, scenario, sources, manifest.Approval); err != nil {
			return Manifest{}, fmt.Errorf("scenario %s report: %w", scenario.ID, err)
		}
	}
	for _, artifact := range manifest.Artifacts {
		if err := verifyRelativeFile(base, artifact.Path, artifact.SHA256); err != nil {
			return Manifest{}, fmt.Errorf("artifact %s: %w", artifact.Name, err)
		}
	}
	return manifest, nil
}

func (m Manifest) Validate() error {
	var findings []error
	if m.APIVersion != APIVersion {
		findings = append(findings, fmt.Errorf("apiVersion must be %q", APIVersion))
	}
	if m.Kind != Kind {
		findings = append(findings, fmt.Errorf("kind must be %q", Kind))
	}
	if !candidatePattern.MatchString(m.Metadata.CandidateID) {
		findings = append(findings, errors.New("metadata.candidateId must be a lowercase DNS label"))
	}
	if m.Metadata.GeneratedAt.IsZero() {
		findings = append(findings, errors.New("metadata.generatedAt is required"))
	}
	if strings.TrimSpace(m.Metadata.ContractID) != "myceldb-semantic-refactoring-2.0" {
		findings = append(findings, errors.New("metadata.contractId is not the accepted semantic-refactoring contract"))
	}
	findings = append(findings, validateProfile(m.Profile)...)

	sources := map[string]Source{}
	for _, source := range m.Sources {
		if _, exists := sources[source.Repository]; exists {
			findings = append(findings, fmt.Errorf("duplicate source repository %q", source.Repository))
			continue
		}
		sources[source.Repository] = source
		if !gitObjectPattern.MatchString(source.Revision) || !gitObjectPattern.MatchString(source.Tree) {
			findings = append(findings, fmt.Errorf("source %s must use full Git revision and tree identities", source.Repository))
		}
		if source.Dirty {
			findings = append(findings, fmt.Errorf("source %s is dirty", source.Repository))
		}
		if strings.TrimSpace(source.Branch) == "" {
			findings = append(findings, fmt.Errorf("source %s branch is required", source.Repository))
		}
	}
	for _, repository := range requiredRepositories {
		if _, ok := sources[repository]; !ok {
			findings = append(findings, fmt.Errorf("required source %s is missing", repository))
		}
	}
	if len(sources) != len(requiredRepositories) {
		findings = append(findings, fmt.Errorf("sources must contain exactly the six coordinated repositories"))
	}
	apiSource := sources["mycel-api"].Revision
	if m.APIPins.DaemonAPIRevision != apiSource || m.APIPins.RustAPIRevision != apiSource {
		findings = append(findings, errors.New("daemon and Rust API pins must equal the coordinated mycel-api revision"))
	}
	findings = append(findings, validatePackageLines(m.Packages)...)

	for _, image := range m.Images {
		if strings.TrimSpace(image.Name) == "" || !digestPattern.MatchString(image.Digest) || !gitObjectPattern.MatchString(image.SourceRevision) {
			findings = append(findings, fmt.Errorf("image %q has incomplete immutable identity", image.Name))
		}
		if !strings.Contains(image.Reference, "@"+image.Digest) || strings.Contains(strings.ToLower(image.Reference), ":latest") {
			findings = append(findings, fmt.Errorf("image %q reference must be digest-pinned and non-latest", image.Name))
		}
		matchedSource := false
		for _, source := range sources {
			if source.Revision == image.SourceRevision {
				matchedSource = true
				break
			}
		}
		if !matchedSource {
			findings = append(findings, fmt.Errorf("image %q source revision is not in the coordinated source set", image.Name))
		}
	}
	if profileNeedsImages(m.Profile.Name) && len(m.Images) == 0 {
		findings = append(findings, fmt.Errorf("profile %s requires immutable image evidence", m.Profile.Name))
	}

	seenDatasets := map[string]struct{}{}
	for _, dataset := range m.Datasets {
		key := dataset.ID + "@" + dataset.Version
		if strings.TrimSpace(dataset.ID) == "" || strings.TrimSpace(dataset.Version) == "" || !sha256Pattern.MatchString(dataset.SHA256) {
			findings = append(findings, fmt.Errorf("dataset %q has incomplete identity", key))
		}
		if _, exists := seenDatasets[key]; exists {
			findings = append(findings, fmt.Errorf("duplicate dataset %q", key))
		}
		seenDatasets[key] = struct{}{}
	}

	for _, scenario := range m.Scenarios {
		if !scenarioIDPattern.MatchString(scenario.ID) || !sha256Pattern.MatchString(scenario.ReportSHA256) || !safeRelativePath(scenario.ReportPath) {
			findings = append(findings, fmt.Errorf("scenario %q has incomplete report identity", scenario.ID))
		}
		if !scenario.FreshRun || !scenario.ReplacementContract {
			findings = append(findings, fmt.Errorf("scenario %q must be a fresh replacement-contract run", scenario.ID))
		}
		if len(scenario.SourceRevisions) != len(requiredRepositories) {
			findings = append(findings, fmt.Errorf("scenario %q must bind all six coordinated source revisions", scenario.ID))
		}
		for repository, revision := range scenario.SourceRevisions {
			source, ok := sources[repository]
			if !ok || source.Revision != revision {
				findings = append(findings, fmt.Errorf("scenario %q source %s does not match the manifest", scenario.ID, repository))
			}
		}
	}
	if len(m.Scenarios) == 0 {
		findings = append(findings, errors.New("at least one fresh replacement scenario is required"))
	}

	for _, artifact := range m.Artifacts {
		if strings.TrimSpace(artifact.Name) == "" || !safeRelativePath(artifact.Path) || !sha256Pattern.MatchString(artifact.SHA256) {
			findings = append(findings, fmt.Errorf("artifact %q has incomplete identity", artifact.Name))
		}
		if !artifact.RedactionPassed {
			findings = append(findings, fmt.Errorf("artifact %q did not pass redaction", artifact.Name))
		}
	}
	if len(m.Artifacts) == 0 {
		findings = append(findings, errors.New("at least one redaction-clean artifact is required"))
	}

	for _, claim := range m.Claims {
		findings = append(findings, validateClaim(m.Profile, claim)...)
	}
	if profileNeedsPerformanceAuthorization(m.Profile.Name) && (!m.Approval.DedicatedPerformanceAuthorized || strings.TrimSpace(m.Approval.PerformanceApprovalID) == "") {
		findings = append(findings, fmt.Errorf("profile %s requires dedicated performance authorization evidence", m.Profile.Name))
	}
	if profileMayBeDestructive(m.Profile.Name) && (!m.Approval.DestructiveExecutionAuthorized || strings.TrimSpace(m.Approval.DestructiveApprovalID) == "") {
		findings = append(findings, fmt.Errorf("profile %s requires destructive execution authorization evidence", m.Profile.Name))
	}
	return errors.Join(findings...)
}

func validatePackageLines(packages PackageLines) []error {
	versions := []struct{ component, version string }{
		{"daemon", packages.Daemon}, {"goSdk", packages.GoSDK},
		{"rustSdk", packages.RustSDK}, {"console", packages.Console},
	}
	var findings []error
	line := ""
	for _, item := range versions {
		component, version := item.component, item.version
		matches := semverPattern.FindStringSubmatch(version)
		if matches == nil {
			findings = append(findings, fmt.Errorf("packages.%s must be a semantic version", component))
			continue
		}
		componentLine := "v" + matches[1] + "." + matches[2]
		if line == "" {
			line = componentLine
		} else if componentLine != line {
			findings = append(findings, errors.New("daemon, SDK and Console packages must use one coordinated major/minor line"))
		}
	}
	if line == "" || packages.CompatibilityLine != line {
		findings = append(findings, errors.New("packages.compatibilityLine must match the coordinated package major/minor line"))
	}
	return findings
}

func validateProfile(profile Profile) []error {
	allowed := map[string]bool{
		"correctness-ci": true, "engine-amd64-avx2": true, "engine-arm64-neon": true,
		"distributed-reliability": true, "cluster-performance": true,
		"console-deterministic": true, "console-live-contract": true,
	}
	var findings []error
	if !allowed[profile.Name] {
		findings = append(findings, fmt.Errorf("unsupported evidence profile %q", profile.Name))
	}
	if !sha256Pattern.MatchString(profile.EnvironmentSHA256) {
		findings = append(findings, errors.New("profile.environmentSHA256 must be a SHA-256 identity"))
	}
	if profileNeedsPerformanceAuthorization(profile.Name) {
		if profile.CorrectnessOnly || !profile.HostIsolation || profile.WarmupSeconds != 120 || profile.MeasureSeconds != 600 || profile.Repetitions != 5 || !equalInts(profile.Concurrency, []int{1, 8, 32}) {
			findings = append(findings, fmt.Errorf("performance profile %s must use the accepted isolated five-run 120s/600s concurrency 1/8/32 protocol", profile.Name))
		}
	} else if profile.Name == "correctness-ci" && !profile.CorrectnessOnly {
		findings = append(findings, errors.New("correctness-ci must be marked correctnessOnly"))
	}
	return findings
}

func validateClaim(profile Profile, claim Claim) []error {
	var findings []error
	allowedCategory := map[string]bool{"correctness": true, "latency": true, "throughput": true, "resource": true, "recovery": true}
	allowedStatus := map[string]bool{"passed": true, "failed": true, "not_applicable": true}
	if !allowedCategory[claim.Category] || !allowedStatus[claim.Status] || strings.TrimSpace(claim.Name) == "" || strings.TrimSpace(claim.Scope) == "" || strings.TrimSpace(claim.Unit) == "" {
		findings = append(findings, fmt.Errorf("claim %q has invalid classification", claim.Name))
	}
	if claim.Status == "failed" {
		findings = append(findings, fmt.Errorf("failed claim %q cannot qualify release evidence", claim.Name))
	}
	lower := strings.ToLower(claim.Name + " " + claim.Scope)
	if strings.Contains(lower, "ann") || strings.Contains(lower, "hnsw") || strings.Contains(lower, "vamana") || strings.Contains(lower, "ivf") {
		if claim.Status != "not_applicable" {
			findings = append(findings, fmt.Errorf("ANN claim %q is closed by the Phase 6 decision", claim.Name))
		}
	}
	if profile.CorrectnessOnly && (claim.Category == "latency" || claim.Category == "throughput") && claim.Status != "not_applicable" {
		findings = append(findings, fmt.Errorf("correctness-only profile cannot establish %s claim %q", claim.Category, claim.Name))
	}
	if claim.Status == "passed" && claim.Comparator == "" && claim.Category != "correctness" && claim.Category != "recovery" {
		findings = append(findings, fmt.Errorf("claim %q requires an explicit comparator and threshold", claim.Name))
	}
	return findings
}

type scenarioReportEnvelope struct {
	SchemaVersion   string `json:"schemaVersion"`
	ScenarioID      string `json:"scenarioId"`
	NonDestructive  bool   `json:"nonDestructive"`
	Status          string `json:"status"`
	RequireClean    bool   `json:"requireClean"`
	SourceStable    bool   `json:"sourceStable"`
	RedactionPassed bool   `json:"redactionPassed"`
	Sources         []struct {
		Repository string `json:"repository"`
		Revision   string `json:"revision"`
		Tree       string `json:"tree"`
		Dirty      bool   `json:"dirty"`
	} `json:"sources"`
}

func verifyScenarioReport(base string, scenario Scenario, sources map[string]Source, approval Approval) error {
	path := filepath.Join(base, filepath.FromSlash(scenario.ReportPath))
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if info.Size() > 1<<20 {
		return errors.New("report exceeds the 1 MiB release-evidence limit")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var report scenarioReportEnvelope
	if err := json.Unmarshal(raw, &report); err != nil {
		return fmt.Errorf("decode scenario report: %w", err)
	}
	if !strings.HasPrefix(report.SchemaVersion, "reliability.mycel.io/semantic-refactoring-phase13-scenario/") || report.ScenarioID != scenario.ID {
		return errors.New("report is not the declared Phase 13 scenario identity")
	}
	if report.Status != "passed" || !report.RequireClean || !report.SourceStable || !report.RedactionPassed {
		return errors.New("report must be passed, clean-source, source-stable and redaction-clean")
	}
	if !report.NonDestructive && (!approval.DestructiveExecutionAuthorized || strings.TrimSpace(approval.DestructiveApprovalID) == "") {
		return errors.New("destructive report has no authorization evidence")
	}
	if len(report.Sources) != len(sources) {
		return errors.New("report does not bind all coordinated sources")
	}
	seen := map[string]struct{}{}
	for _, actual := range report.Sources {
		expected, ok := sources[actual.Repository]
		if !ok || actual.Revision != expected.Revision || actual.Tree != expected.Tree || actual.Dirty {
			return fmt.Errorf("report source %s does not match the manifest", actual.Repository)
		}
		if _, duplicate := seen[actual.Repository]; duplicate {
			return fmt.Errorf("report source %s is duplicated", actual.Repository)
		}
		seen[actual.Repository] = struct{}{}
	}
	return nil
}

func verifyRelativeFile(base, relative, expectedSHA256 string) error {
	base, err := filepath.Abs(base)
	if err != nil {
		return err
	}
	base, err = filepath.EvalSymlinks(base)
	if err != nil {
		return err
	}
	candidate := filepath.Join(base, filepath.FromSlash(relative))
	resolved, err := filepath.EvalSymlinks(candidate)
	if err != nil {
		return err
	}
	resolved, err = filepath.Abs(resolved)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(base, resolved)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return errors.New("path resolves outside the evidence directory")
	}
	file, err := os.Open(resolved)
	if err != nil {
		return err
	}
	defer file.Close()
	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		return err
	}
	actual := fmt.Sprintf("%x", digest.Sum(nil))
	if actual != expectedSHA256 {
		return fmt.Errorf("SHA-256 mismatch: got %s", actual)
	}
	return nil
}

func safeRelativePath(value string) bool {
	if strings.TrimSpace(value) == "" || filepath.IsAbs(value) || windowsPathPattern.MatchString(value) {
		return false
	}
	clean := filepath.Clean(value)
	return clean != "." && clean != ".." && !strings.HasPrefix(clean, ".."+string(filepath.Separator))
}

func profileNeedsImages(profile string) bool {
	return profile == "distributed-reliability" || profile == "cluster-performance" || profile == "console-live-contract"
}

func profileNeedsPerformanceAuthorization(profile string) bool {
	return profile == "engine-amd64-avx2" || profile == "engine-arm64-neon" || profile == "cluster-performance"
}

func profileMayBeDestructive(profile string) bool {
	return profile == "distributed-reliability" || profile == "cluster-performance"
}

func equalInts(left, right []int) bool {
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

func RequiredRepositories() []string {
	out := append([]string(nil), requiredRepositories...)
	sort.Strings(out)
	return out
}
