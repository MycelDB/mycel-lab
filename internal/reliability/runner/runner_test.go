package runner

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/actors"
	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/catalog"
	"github.com/MycelDB/mycel-lab/internal/reliability/emulator"
	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/events"
	"github.com/MycelDB/mycel-lab/internal/reliability/executil"
	"github.com/MycelDB/mycel-lab/internal/reliability/metrics"
	"github.com/MycelDB/mycel-lab/internal/reliability/oracle"
	"github.com/MycelDB/mycel-lab/internal/reliability/provider"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	"github.com/MycelDB/mycel-lab/internal/reliability/releasebundle"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
	"github.com/MycelDB/mycel-lab/internal/reliability/store"
	"gopkg.in/yaml.v3"
)

func TestResolvedScenarioIdentityBindsResolvedContentButNotBundleRuntime(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	original, err := resolvedScenarioSHA256(scenario)
	if err != nil {
		t.Fatal(err)
	}
	scenario.Environment.Driver = "dry-run"
	scenario.Environment.Options = map[string]any{"imageOverride": "other"}
	scenario.Cluster.Image = "docker.io/myceldb/mycel@sha256:" + strings.Repeat("a", 64)
	runtimeChanged, err := resolvedScenarioSHA256(scenario)
	if err != nil {
		t.Fatal(err)
	}
	if runtimeChanged != original {
		t.Fatalf("runtime-only change altered resolved scenario identity: %s != %s", runtimeChanged, original)
	}
	scenario.Seed++
	contentChanged, err := resolvedScenarioSHA256(scenario)
	if err != nil {
		t.Fatal(err)
	}
	if contentChanged == original {
		t.Fatal("resolved content change did not alter scenario identity")
	}
}

func TestRunRecorderRegistersSystemBackupFixtureExpectedCounts(t *testing.T) {
	recorder := &runRecorder{}
	record := events.Record{Type: "event-completed", EventType: "system-backup-fixture", Target: map[string]any{"actorId": "backup-writer"}, Payload: map[string]any{"dryRun": false, "repeat": 1, "systemBackup": events.SystemBackupOperationResult{FixtureNodes: 3, FixtureEdges: 1}}}
	if err := recorder.recordRuntimeExpectedGraphCounts(record); err != nil {
		t.Fatal(err)
	}
	if got := recorder.expectedByActor["backup-writer"]; got != (graphCounts{Nodes: 3, Edges: 1}) {
		t.Fatalf("expected counts=%+v", got)
	}
	record.Payload["repeat"] = 2
	if err := recorder.recordRuntimeExpectedGraphCounts(record); err != nil {
		t.Fatal(err)
	}
	if got := recorder.expectedByActor["backup-writer"]; got != (graphCounts{Nodes: 9, Edges: 3}) {
		t.Fatalf("repeated expected counts=%+v", got)
	}
	if got, err := aggregateExpectedGraphCounts(recorder.expectedByActor); err != nil || got.Nodes != 9 || got.Edges != 3 {
		t.Fatalf("aggregate expected counts=%+v err=%v", got, err)
	}
	record.Payload["systemBackup"] = events.SystemBackupOperationResult{}
	if err := recorder.recordRuntimeExpectedGraphCounts(record); err == nil {
		t.Fatal("missing fixture counts accepted")
	}
	record.Payload = map[string]any{"dryRun": true, "repeat": 1}
	if err := recorder.recordRuntimeExpectedGraphCounts(record); err != nil {
		t.Fatalf("dry-run fixture planning rejected: %v", err)
	}
}

func TestRunRecorderNormalizesSystemBackupFixtureActorAliases(t *testing.T) {
	for _, target := range []map[string]any{{"actorId": " backup-writer "}, {"sourceActorId": " backup-writer "}} {
		recorder := &runRecorder{}
		record := events.Record{Type: "event-completed", EventType: "system-backup-fixture", Target: target, Payload: map[string]any{"repeat": 1, "systemBackup": events.SystemBackupOperationResult{FixtureNodes: 3, FixtureEdges: 1}}}
		if err := recorder.recordRuntimeExpectedGraphCounts(record); err != nil {
			t.Fatal(err)
		}
		if got := recorder.expectedByActor["backup-writer"]; got != (graphCounts{Nodes: 3, Edges: 1}) {
			t.Fatalf("target=%+v expected counts=%+v", target, got)
		}
	}
}

func TestExpectedGraphCountOverflowFailsClosed(t *testing.T) {
	maximumInt := int(^uint(0) >> 1)
	multiplication := events.Record{Type: "event-completed", EventType: "system-backup-fixture", Target: map[string]any{"actorId": "backup-writer"}, Payload: map[string]any{"repeat": 2, "systemBackup": events.SystemBackupOperationResult{FixtureNodes: int64(maximumInt), FixtureEdges: 1}}}
	if err := (&runRecorder{}).recordRuntimeExpectedGraphCounts(multiplication); err == nil {
		t.Fatal("fixture repeat overflow accepted")
	}
	recorder := &runRecorder{expectedByActor: map[string]graphCounts{"backup-writer": {Nodes: maximumInt, Edges: maximumInt}}}
	record := events.Record{Type: "event-completed", EventType: "system-backup-fixture", Target: map[string]any{"actorId": "backup-writer"}, Payload: map[string]any{"repeat": 1, "systemBackup": events.SystemBackupOperationResult{FixtureNodes: 1, FixtureEdges: 1}}}
	if err := recorder.recordRuntimeExpectedGraphCounts(record); err == nil {
		t.Fatal("cumulative fixture overflow accepted")
	}
	if got := recorder.expectedByActor["backup-writer"]; got != (graphCounts{Nodes: maximumInt, Edges: maximumInt}) {
		t.Fatalf("overflow changed expected counts=%+v", got)
	}
	if _, err := aggregateExpectedGraphCounts(map[string]graphCounts{"first": {Nodes: maximumInt}, "second": {Nodes: 1}}); err == nil {
		t.Fatal("cross-actor expected-count overflow accepted")
	}
}

type capturingRunStore struct {
	*store.MemoryStore
	run    store.Run
	phases []store.RunPhase
}

func (s *capturingRunStore) CreateRun(ctx context.Context, run store.Run, actors []store.RunActorProfile, phases []store.RunPhase) error {
	s.run = run
	s.phases = append([]store.RunPhase(nil), phases...)
	return s.MemoryStore.CreateRun(ctx, run, actors, phases)
}

func TestStoreSnapshotsRemoveProcedureGraphContent(t *testing.T) {
	scenario := resolveFixtureScenario(t, "graph-actor-smoke.yaml")
	scenario.Phases[0].Events = []spec.EventSpec{{Type: "procedure-inference-node-create", Target: map[string]any{"nodeId": "private-node", "text": "private graph text", "timeout": "1s"}}}
	st := &capturingRunStore{MemoryStore: store.NewMemoryStore()}
	if _, err := RunScenario(context.Background(), scenario, Options{DryRun: true, ArtifactRoot: t.TempDir(), Store: st, EnvironmentDriver: env.DryRunDriver{}}); err != nil {
		t.Fatalf("RunScenario() error=%v", err)
	}
	for name, raw := range map[string][]byte{"run": st.run.ResolvedJSON, "phase": st.phases[0].SpecSnapshotJSON} {
		if bytes.Contains(raw, []byte("private-node")) || bytes.Contains(raw, []byte("private graph text")) {
			t.Fatalf("%s store snapshot retained graph content: %s", name, raw)
		}
	}
}

func TestEvidenceSafeResolvedScenarioRemovesProcedureGraphContent(t *testing.T) {
	scenario := spec.ResolvedScenario{Phases: []spec.PhaseSpec{{Events: []spec.EventSpec{
		{Type: "procedure-inference-node-create", Target: map[string]any{"nodeId": "private-id", "text": "private text", "timeout": "1s"}},
		{Type: "system-backup-fixture", Target: map[string]any{"blobPayload": "private payload", "ordinal": 0}},
		{Type: "user-backup-fixture", Target: map[string]any{"blobPayload": "private user payload", "actorId": "fixture-user", "ordinal": 0}},
	}}}}
	safe := evidenceSafeResolvedScenario(scenario)
	for _, event := range safe.Phases[0].Events {
		for _, field := range []string{"nodeId", "text", "blobPayload"} {
			if _, exists := event.Target[field]; exists {
				t.Fatalf("%s retained in %s evidence", field, event.Type)
			}
		}
		if event.Target["graphContentRedacted"] != true {
			t.Fatalf("redaction marker missing for %s", event.Type)
		}
	}
	if scenario.Phases[0].Events[0].Target["text"] != "private text" {
		t.Fatal("runtime scenario was mutated")
	}
}

func TestPhaseTransitionsAreValid(t *testing.T) {
	phase := PhaseState{Name: "warmup", Status: PhasePending}
	if err := Transition(&phase, PhasePassed, phase.StartedAt); err == nil {
		t.Fatal("Transition(pending->passed) error=nil, want invalid transition")
	}
	if err := Transition(&phase, PhaseRunning, phase.StartedAt); err != nil {
		t.Fatalf("Transition(pending->running) error=%v", err)
	}
	if err := Transition(&phase, PhasePassed, phase.StartedAt); err != nil {
		t.Fatalf("Transition(running->passed) error=%v", err)
	}
	if err := Transition(&phase, PhaseFailed, phase.StartedAt); err == nil {
		t.Fatal("Transition(terminal->failed) error=nil, want invalid transition")
	}
}

func TestMarkLastPassedPhaseFailedKeepsClosedBudgetEvidenceConsistent(t *testing.T) {
	phases := []PhaseState{{Name: "warmup", Status: PhasePassed}, {Name: "steady", Status: PhasePassed}}
	markLastPassedPhaseFailed(phases)
	if phases[0].Status != PhasePassed || phases[1].Status != PhaseFailed {
		t.Fatalf("phase states = %#v", phases)
	}
}

func TestRunScenarioDryRunWritesArtifactsAndTerminalStatus(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	result, err := RunScenario(context.Background(), scenario, Options{DryRun: true, ArtifactRoot: t.TempDir(), Store: store.NewMemoryStore()})
	if err != nil {
		t.Fatalf("RunScenario() error=%v", err)
	}
	if result.Status != RunPassed {
		t.Fatalf("status=%s, want passed", result.Status)
	}
	for _, name := range []string{"harness-build.json", "resolved-scenario.json", "events.jsonl", "result.json", "summary.md", filepath.Join("manifests", "myceld.yaml"), filepath.Join("environment", "state.json"), filepath.Join("environment", "finalization-stages.json"), filepath.Join("environment", "post-run-cleanup.json")} {
		if _, err := os.Stat(filepath.Join(result.ArtifactRoot, name)); err != nil {
			t.Fatalf("artifact %s missing: %v", name, err)
		}
	}
	buildRaw, err := os.ReadFile(filepath.Join(result.ArtifactRoot, "harness-build.json"))
	if err != nil {
		t.Fatal(err)
	}
	var build harnessBuildIdentity
	if err := json.Unmarshal(buildRaw, &build); err != nil {
		t.Fatal(err)
	}
	if len(build.ExecutableSHA256) != 64 {
		t.Fatalf("harness build identity=%+v", build)
	}
}

func TestHarnessBuildIdentityValidationIsFailClosed(t *testing.T) {
	identity := harnessBuildIdentity{
		ExecutableSHA256: strings.Repeat("a", 64),
		VCS:              map[string]string{"vcs": "git", "vcs.revision": strings.Repeat("b", 40), "vcs.modified": "false"},
	}
	if !validHarnessBuildIdentity(identity) {
		t.Fatalf("valid identity rejected: %+v", identity)
	}
	for name, mutate := range map[string]func(*harnessBuildIdentity){
		"missing executable": func(value *harnessBuildIdentity) { value.ExecutableSHA256 = "" },
		"short revision":     func(value *harnessBuildIdentity) { value.VCS["vcs.revision"] = "short" },
		"dirty":              func(value *harnessBuildIdentity) { value.VCS["vcs.modified"] = "true" },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := identity
			candidate.VCS = map[string]string{}
			for key, value := range identity.VCS {
				candidate.VCS[key] = value
			}
			mutate(&candidate)
			if validHarnessBuildIdentity(candidate) {
				t.Fatalf("invalid identity accepted: %+v", candidate)
			}
		})
	}
}

func TestRunScenarioProviderBudgetExhaustionStopsScheduling(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	profilePath := filepath.Join("..", "..", "..", "tests", "reliability", "provider-profiles", "deterministic-token-basis-v1.yaml")
	profile, source, err := provider.LoadFile(profilePath)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := provider.Resolve(profile, source, provider.ResolveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	resolved.Profile.Budgets.MaxOperations = 2 // provisioning plus the first event
	scenario.ProviderProfile = &resolved
	scenario.ActorGroups = nil
	scenario.Phases = []spec.PhaseSpec{{Name: "budget-exhaustion", Events: []spec.EventSpec{{Type: "rolling-restart"}, {Type: "rolling-restart"}}}}

	result, err := RunScenario(context.Background(), scenario, Options{DryRun: true, ArtifactRoot: t.TempDir()})
	if err == nil || !strings.Contains(err.Error(), provider.ErrBudgetExhausted.Error()) {
		t.Fatalf("RunScenario() result=%#v error=%v", result, err)
	}
	if result.Status != RunFailed || result.ProviderBudget == nil || !result.ProviderBudget.Closed || result.ProviderBudget.Operations != 2 {
		t.Fatalf("unexpected budget result: %#v", result)
	}
	if _, err := os.Stat(filepath.Join(result.ArtifactRoot, "provider", "budget-final.json")); err != nil {
		t.Fatalf("budget artifact missing: %v", err)
	}
}

func TestReserveProviderOperationPreservesEarlierParentDeadline(t *testing.T) {
	profilePath := filepath.Join("..", "..", "..", "tests", "reliability", "provider-profiles", "deterministic-token-basis-v1.yaml")
	profile, source, err := provider.LoadFile(profilePath)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := provider.Resolve(profile, source, provider.ResolveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ledger, err := provider.NewLedger(resolved.Profile.Budgets)
	if err != nil {
		t.Fatal(err)
	}
	parent, cancelParent := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancelParent()
	operationCtx, release, err := reserveProviderOperation(parent, ledger)
	if err != nil {
		t.Fatal(err)
	}
	<-operationCtx.Done()
	if err := release(); err != nil {
		t.Fatalf("parent deadline was misclassified: %v", err)
	}
	if snapshot := ledger.Snapshot(); snapshot.Closed {
		t.Fatalf("parent deadline closed provider ledger: %#v", snapshot)
	}
}

func TestReserveProviderOperationReleaseLinearizesBeforeDeadline(t *testing.T) {
	profilePath := filepath.Join("..", "..", "..", "tests", "reliability", "provider-profiles", "deterministic-token-basis-v1.yaml")
	profile, source, err := provider.LoadFile(profilePath)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := provider.Resolve(profile, source, provider.ResolveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	resolved.Profile.Budgets.RequestTimeout = provider.Duration{Duration: 5 * time.Millisecond}
	ledger, err := provider.NewLedger(resolved.Profile.Budgets)
	if err != nil {
		t.Fatal(err)
	}
	_, release, err := reserveProviderOperation(context.Background(), ledger)
	if err != nil {
		t.Fatal(err)
	}
	if err := release(); err != nil {
		t.Fatalf("completed operation release error: %v", err)
	}
	time.Sleep(10 * time.Millisecond)
	if snapshot := ledger.Snapshot(); snapshot.Closed || snapshot.ConcurrentOperations != 0 {
		t.Fatalf("completed operation later timed out: %#v", snapshot)
	}
}

type swallowingTimeoutRuntime struct{}

func (swallowingTimeoutRuntime) ExecutePhaseEvents(ctx context.Context, phase spec.PhaseSpec, _ bool, recorder events.Recorder) error {
	limiter, ok := recorder.(events.OperationBudgetRecorder)
	if !ok {
		return errors.New("operation budget recorder is missing")
	}
	operationCtx, release, err := limiter.ReserveRuntimeOperation(ctx, phase.Name, "swallowed-timeout")
	if err != nil {
		return err
	}
	<-operationCtx.Done()
	release()
	return nil
}

func TestRunScenarioRequestTimeoutCannotProducePassedRun(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	profilePath := filepath.Join("..", "..", "..", "tests", "reliability", "provider-profiles", "deterministic-token-basis-v1.yaml")
	profile, source, err := provider.LoadFile(profilePath)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := provider.Resolve(profile, source, provider.ResolveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	resolved.Profile.Budgets.RequestTimeout = provider.Duration{Duration: time.Millisecond}
	scenario.ProviderProfile = &resolved
	scenario.ActorGroups = nil
	scenario.Phases = []spec.PhaseSpec{{Name: "request-timeout", Events: []spec.EventSpec{{Type: "rolling-restart"}}}}

	result, err := RunScenario(context.Background(), scenario, Options{
		DryRun:       true,
		ArtifactRoot: t.TempDir(),
		EventRuntime: swallowingTimeoutRuntime{},
	})
	if err == nil || !strings.Contains(err.Error(), provider.ErrBudgetExhausted.Error()) {
		t.Fatalf("RunScenario() result=%#v error=%v", result, err)
	}
	if result.Status != RunFailed || result.ProviderBudget == nil || !result.ProviderBudget.Closed || result.ProviderBudget.StopReason != "operation deadline reached" {
		t.Fatalf("unexpected request-timeout result: %#v", result)
	}
	if len(result.Phases) != 1 || result.Phases[0].Status != PhaseFailed {
		t.Fatalf("request-timeout phase did not fail immediately: %#v", result.Phases)
	}
	if _, err := os.Stat(filepath.Join(result.ArtifactRoot, "provider", "budget-final.json")); err != nil {
		t.Fatalf("budget artifact missing: %v", err)
	}
}

func TestRunScenarioImageOverrideIsRecordedInResolvedArtifacts(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	originalImage := scenario.Cluster.Image
	const candidateImage = "myceldb/mycel:candidate"
	result, err := RunScenario(context.Background(), scenario, Options{DryRun: true, ArtifactRoot: t.TempDir(), ImageOverride: candidateImage})
	if err != nil {
		t.Fatalf("RunScenario() error=%v", err)
	}
	data, err := os.ReadFile(filepath.Join(result.ArtifactRoot, "resolved-scenario.json"))
	if err != nil {
		t.Fatalf("read resolved scenario: %v", err)
	}
	var resolved spec.ResolvedScenario
	if err := json.Unmarshal(data, &resolved); err != nil {
		t.Fatalf("decode resolved scenario: %v", err)
	}
	if resolved.Cluster.Image != candidateImage {
		t.Fatalf("resolved image=%q, want %q", resolved.Cluster.Image, candidateImage)
	}
	if _, leaked := resolved.Environment.Options["imageOverride"]; leaked {
		t.Fatalf("dry-run/non-Compose environment received Compose-only imageOverride: %+v", resolved.Environment.Options)
	}
	if scenario.Cluster.Image != originalImage {
		t.Fatalf("input scenario image mutated to %q", scenario.Cluster.Image)
	}
}

func TestRunScenarioRoutesImageOverrideThroughK3DClusterImageOnly(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	scenario.Environment.Driver = "k3d"
	scenario.Environment.Options = map[string]any{"clusterNamePrefix": "mlab"}
	scenario.ActorGroups = nil
	scenario.Phases = nil
	scenario.Assertions = nil
	driver := &recordingDriver{omitEndpoints: true}
	const image = "local/mycel:exact-head"
	if _, err := RunScenario(context.Background(), scenario, Options{ArtifactRoot: t.TempDir(), ConfirmDestructive: true, ImageOverride: image, EnvironmentDriver: driver}); err != nil {
		t.Fatalf("RunScenario() error=%v", err)
	}
	if driver.createdScenario.Cluster.Image != image {
		t.Fatalf("K3D scenario image=%q, want %q", driver.createdScenario.Cluster.Image, image)
	}
	if _, leaked := driver.createdScenario.Environment.Options["imageOverride"]; leaked {
		t.Fatalf("K3D scenario received Compose-only imageOverride: %+v", driver.createdScenario.Environment.Options)
	}
}

func TestRunScenarioPersistsFinalProviderEmulatorObservations(t *testing.T) {
	scenario := resolveFixtureScenario(t, "compose-procedure-inference-control-emulator/compose-procedure-inference-control-emulator.yaml")
	scenario.Metadata.Name += "-unit-test"
	scenario.Assertions = nil
	scenario.Phases = []spec.PhaseSpec{{Name: "first"}, {Name: "second"}}
	observations := providerObservationJSONL(t, 2)
	driver := &recordingDriver{environmentDriver: "dry-run", providerEmulator: true, providerObservations: observations}
	orderingStore := &orderingRunStore{MemoryStore: store.NewMemoryStore(), driver: driver}
	result, err := RunScenario(context.Background(), scenario, Options{ArtifactRoot: t.TempDir(), ConfirmDestructive: true, EnvironmentDriver: driver, Store: orderingStore, harnessBuildIdentityOverride: cleanTestHarnessBuildIdentity()})
	if err != nil {
		t.Fatalf("RunScenario() error=%v", err)
	}
	if driver.providerObservationCalls != 1 {
		t.Fatalf("final provider observation captures=%d, want 1", driver.providerObservationCalls)
	}
	if got, want := strings.Join(driver.order, ","), "phase-passed:first,phase-passed:second,capture,delete"; got != want {
		t.Fatalf("production ordering=%q, want %q", got, want)
	}
	raw, err := os.ReadFile(filepath.Join(result.ArtifactRoot, "provider", "emulator-observations.jsonl"))
	if err != nil {
		t.Fatalf("read final observations: %v", err)
	}
	decoded, err := emulator.DecodeObservationEvidence(string(raw))
	if err != nil || len(decoded) != 2 {
		t.Fatalf("persisted final observations count=%d err=%v raw=%q", len(decoded), err, raw)
	}
}

func TestRunScenarioFinalProviderObservationFailuresRemainClosedAndCleanUp(t *testing.T) {
	tests := []struct {
		name       string
		output     string
		captureErr error
		prohibited string
	}{
		{name: "empty"},
		{name: "malformed", output: `{"sequence":1,"unexpected":"unsafe-provider-evidence"}`, prohibited: "unsafe-provider-evidence"},
		{name: "capture-error", captureErr: errors.New("raw provider failure"), prohibited: "raw provider failure"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			scenario := resolveFixtureScenario(t, "compose-procedure-inference-control-emulator/compose-procedure-inference-control-emulator.yaml")
			scenario.Metadata.Name += "-unit-test"
			scenario.Phases = []spec.PhaseSpec{{Name: "only"}}
			scenario.Assertions = nil
			driver := &recordingDriver{environmentDriver: "dry-run", providerEmulator: true, providerObservations: test.output, providerObservationErr: test.captureErr}
			orderingStore := &orderingRunStore{MemoryStore: store.NewMemoryStore(), driver: driver}
			result, err := RunScenario(context.Background(), scenario, Options{ArtifactRoot: t.TempDir(), ConfirmDestructive: true, EnvironmentDriver: driver, Store: orderingStore, harnessBuildIdentityOverride: cleanTestHarnessBuildIdentity()})
			if err == nil || result.Status != RunFailed {
				t.Fatalf("RunScenario() status=%s error=%v, want failed", result.Status, err)
			}
			if strings.Contains(err.Error(), test.prohibited) && test.prohibited != "" {
				t.Fatalf("returned error leaked raw evidence %q: %v", test.prohibited, err)
			}
			if !driver.deleted || !driver.verifiedDeleted {
				t.Fatalf("failure cleanup incomplete: deleted=%t verified=%t", driver.deleted, driver.verifiedDeleted)
			}
			if got, want := strings.Join(driver.order, ","), "phase-passed:only,capture,delete"; got != want {
				t.Fatalf("failure ordering=%q, want %q", got, want)
			}
			cleanupRaw, readErr := os.ReadFile(filepath.Join(result.ArtifactRoot, "environment", "post-run-cleanup.json"))
			if readErr != nil || !bytes.Contains(cleanupRaw, []byte(`"completed": true`)) {
				t.Fatalf("cleanup evidence incomplete: err=%v raw=%s", readErr, cleanupRaw)
			}
			if test.prohibited != "" {
				walkErr := filepath.WalkDir(result.ArtifactRoot, func(path string, entry os.DirEntry, walkErr error) error {
					if walkErr != nil || entry.IsDir() {
						return walkErr
					}
					raw, readErr := os.ReadFile(path)
					if readErr != nil {
						return readErr
					}
					if bytes.Contains(raw, []byte(test.prohibited)) {
						t.Fatalf("artifact %s leaked %q", path, test.prohibited)
					}
					return nil
				})
				if walkErr != nil {
					t.Fatal(walkErr)
				}
			}
		})
	}
}

func TestCaptureFinalProviderEmulatorObservationsRequiresNonemptyValidEvidence(t *testing.T) {
	sink, err := artifacts.NewSink(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	inspector := &providerObservationInspector{}
	if err := captureFinalProviderEmulatorObservations(context.Background(), sink, inspector, env.Environment{}, true); err == nil || !strings.Contains(err.Error(), "persist final provider emulator observations failed") {
		t.Fatalf("empty final observations error=%v", err)
	}
	inspector.output = `{"sequence":1,"unexpected":"unsafe"}`
	if err := captureFinalProviderEmulatorObservations(context.Background(), sink, inspector, env.Environment{}, true); err == nil || !strings.Contains(err.Error(), "persist final provider emulator observations failed") {
		t.Fatalf("unsafe final observations error=%v", err)
	}
	inspector.err = errors.New("raw provider failure")
	if err := captureFinalProviderEmulatorObservations(context.Background(), sink, inspector, env.Environment{}, true); err == nil || err.Error() != "capture final provider emulator observations failed" || strings.Contains(err.Error(), "raw provider") {
		t.Fatalf("capture error was not closed: %v", err)
	}
}

func cleanTestHarnessBuildIdentity() *harnessBuildIdentity {
	return &harnessBuildIdentity{
		ExecutableSHA256: strings.Repeat("a", 64),
		VCS: map[string]string{
			"vcs": "git", "vcs.revision": strings.Repeat("b", 40), "vcs.modified": "false",
		},
	}
}

func providerObservationJSONL(t *testing.T, count int) string {
	t.Helper()
	var lines strings.Builder
	for index := 0; index < count; index++ {
		observation := emulator.Observation{
			Method: "POST", Path: "/v1/chat/completions", ContentLength: 42, Capability: "generation", Model: "procedure-generation-v1",
			Sequence: index + 1, Attempt: index + 1, BatchItemCount: 1, BodySHA256: strings.Repeat("a", 64), InputSHA256: strings.Repeat("b", 64), Outcome: "success", Status: 200,
		}
		raw, err := json.Marshal(observation)
		if err != nil {
			t.Fatal(err)
		}
		lines.Write(raw)
		lines.WriteByte('\n')
	}
	return lines.String()
}

type orderingRunStore struct {
	*store.MemoryStore
	driver *recordingDriver
}

func (ordering *orderingRunStore) AppendEvent(ctx context.Context, event store.RunEvent) error {
	if event.EventType == "phase-passed" {
		ordering.driver.order = append(ordering.driver.order, "phase-passed:"+event.PhaseName)
	}
	return ordering.MemoryStore.AppendEvent(ctx, event)
}

type providerObservationInspector struct {
	output string
	err    error
}

func (d *providerObservationInspector) ProviderEmulatorObservations(context.Context, env.Environment) (env.ExecResult, error) {
	return env.ExecResult{Stdout: d.output}, d.err
}

func TestRunScenarioRoutesImageOverrideThroughComposeCreate(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	scenario.Environment.Driver = "compose"
	fixture := filepath.Join(t.TempDir(), "compose.yml")
	if err := os.WriteFile(fixture, []byte("services:\n  myceld-a:\n    environment:\n      MYCELD_CLUSTER_RAFT_NODE_COUNT: '3'\n      MYCELD_CLUSTER_RAFT_PARTITION_COUNT: '64'\n      MYCELD_CLUSTER_RAFT_REPLICA_FACTOR: '3'\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	scenario.Environment.Options = map[string]any{"composeFile": fixture, "serviceNames": []string{"myceld-a"}}
	scenario.ActorGroups = nil
	scenario.Phases = nil
	scenario.Assertions = nil
	driver := &recordingDriver{omitEndpoints: true}
	const image = "local/mycel:exact-head"
	if _, err := RunScenario(context.Background(), scenario, Options{ArtifactRoot: t.TempDir(), ConfirmDestructive: true, ImageOverride: image, EnvironmentDriver: driver}); err != nil {
		t.Fatalf("RunScenario() error=%v", err)
	}
	if got := driver.createdScenario.Environment.Options["imageOverride"]; got != image {
		t.Fatalf("Compose scenario imageOverride=%v, want %q", got, image)
	}
	if got := driver.preflightEnvironmentSpec.Options["imageOverride"]; got != image {
		t.Fatalf("Compose Preflight environment imageOverride=%v, want %q", got, image)
	}
	if got := driver.createdEnvironmentSpec.Options["imageOverride"]; got != image {
		t.Fatalf("Compose Create environment imageOverride=%v, want %q", got, image)
	}
}

func TestRunScenarioQualificationRejectsMutableImageBeforeEnvironmentUse(t *testing.T) {
	scenario := resolveFixtureScenario(t, "k3d-graph-commit-restart-qualification")
	driver := &recordingDriver{}
	_, err := RunScenario(context.Background(), scenario, Options{ArtifactRoot: t.TempDir(), ConfirmDestructive: true, ImageOverride: "myceldb/mycel:latest", EnvironmentDriver: driver})
	if err == nil || !strings.Contains(err.Error(), "requires --image with a named digest-pinned daemon image") {
		t.Fatalf("RunScenario() error=%v, want immutable image rejection", err)
	}
	if len(driver.order) != 0 {
		t.Fatalf("environment used before image rejection: %v", driver.order)
	}
}

type releaseImageInspectorFunc func(context.Context, releasebundle.ImageIdentity) (releasebundle.ResolvedImage, error)

func (function releaseImageInspectorFunc) Inspect(ctx context.Context, image releasebundle.ImageIdentity) (releasebundle.ResolvedImage, error) {
	return function(ctx, image)
}

type releaseToolRunnerFunc func(context.Context, string, ...string) ([]byte, error)

func (function releaseToolRunnerFunc) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	return function(ctx, name, args...)
}

func TestReleaseBundleFailurePreventsEnvironmentPreflightAndCreate(t *testing.T) {
	root := t.TempDir()
	sourceRoot := filepath.Join(root, "lab")
	if err := os.MkdirAll(sourceRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	scenarioPath := filepath.Join(sourceRoot, "scenario.yaml")
	provenancePath := filepath.Join(sourceRoot, "provenance.txt")
	composePath := filepath.Join(sourceRoot, "compose.yml")
	toolPath := filepath.Join(sourceRoot, "fake-docker")
	if err := os.WriteFile(scenarioPath, []byte("bound scenario\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(provenancePath, []byte("bound provenance\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(composePath, []byte("services: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(toolPath, []byte("#!/bin/sh\necho fake docker\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", sourceRoot+string(os.PathListSeparator)+os.Getenv("PATH"))
	digest := func(path string) string {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(raw)
		return hex.EncodeToString(sum[:])
	}
	versionSum := sha256.Sum256([]byte("fake docker"))
	gitPath, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	gitPath, err = filepath.EvalSymlinks(gitPath)
	if err != nil {
		t.Fatal(err)
	}
	git := func(args ...string) string {
		command := exec.Command("git", append([]string{"-C", sourceRoot}, args...)...)
		output, err := command.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, output)
		}
		return strings.TrimSpace(string(output))
	}
	git("init", "-q")
	git("config", "user.email", "test@myceldb.local")
	git("config", "user.name", "Mycel Lab Test")
	git("add", ".")
	git("commit", "-q", "-m", "fixture")
	revision := git("rev-parse", "HEAD")
	tree := git("rev-parse", "HEAD^{tree}")
	const index = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const manifest = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	const config = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	scenario := resolveFixtureScenario(t, "example.yaml")
	scenario.ActorGroups, scenario.Phases, scenario.Assertions, scenario.ProviderProfile = nil, nil, nil, nil
	resolvedDigest, err := resolvedScenarioSHA256(scenario)
	if err != nil {
		t.Fatal(err)
	}
	bundleValue := releasebundle.Bundle{
		APIVersion: releasebundle.APIVersion, Kind: releasebundle.Kind, SourceRoot: ".",
		Metadata: releasebundle.Metadata{Name: "candidate-1", CandidateID: "candidate-1", CreatedAt: "2026-10-31T00:00:00Z"},
		Sources:  []releasebundle.SourceIdentity{{Name: "lab", Path: "lab", Revision: revision, Tree: tree}},
		Harness:  releasebundle.HarnessIdentity{Source: "lab", ExecutableSHA256: strings.Repeat("1", 64), Revision: revision, Tree: tree, ModulePath: "github.com/MycelDB/mycel-lab", GoVersion: "go1.test"},
		Images:   releasebundle.Images{Daemon: releasebundle.ImageIdentity{Name: "daemon", Reference: "docker.io/myceldb/mycel@" + index, IndexDigest: index, AnonymousPull: true, Platforms: []releasebundle.PlatformIdentity{{OS: "linux", Architecture: "amd64", ManifestDigest: manifest, ConfigDigest: config}, {OS: "linux", Architecture: "arm64", ManifestDigest: "sha256:" + strings.Repeat("d", 64), ConfigDigest: "sha256:" + strings.Repeat("e", 64)}}, Provenance: releasebundle.ProvenanceIdentity{Source: "https://github.com/MycelDB/mycel", Revision: revision, BuildMethod: "buildx", BuildContextSHA256: strings.Repeat("2", 64), EvidenceSource: "lab", EvidencePath: "provenance.txt"}}},
		Files:    []releasebundle.FileIdentity{{Source: "lab", Role: "scenario", Path: "scenario.yaml", SHA256: digest(scenarioPath)}, {Source: "lab", Role: "provenance", Path: "provenance.txt", SHA256: digest(provenancePath)}, {Source: "lab", Role: "runtime-config", Path: "compose.yml", SHA256: digest(composePath)}},
		Tools: []releasebundle.ToolIdentity{
			{Name: "git", Path: gitPath, ExecutableSHA256: digest(gitPath), VersionArguments: []string{"version"}, VersionOutputSHA256: hex.EncodeToString(versionSum[:])},
			{Name: "docker", Path: "fake-docker", ExecutableSHA256: digest(toolPath), VersionArguments: []string{"version"}, VersionOutputSHA256: hex.EncodeToString(versionSum[:])},
			{Name: "docker-buildx", Path: "fake-docker", ExecutableSHA256: digest(toolPath), VersionArguments: []string{"version"}, VersionOutputSHA256: hex.EncodeToString(versionSum[:])},
			{Name: "docker-compose", Path: "fake-docker", ExecutableSHA256: digest(toolPath), VersionArguments: []string{"version"}, VersionOutputSHA256: hex.EncodeToString(versionSum[:])},
		},
		Scenarios: []releasebundle.ScenarioBinding{{Name: "example", Source: "lab", ScenarioPath: "scenario.yaml", ResolvedScenarioSHA256: resolvedDigest, Environment: releasebundle.EnvironmentBinding{Driver: "compose", Namespace: "candidate-1", Options: map[string]any{}, RuntimeFiles: []releasebundle.RuntimeFileBinding{{Option: "composeFile", Source: "lab", Path: "compose.yml"}}}, DaemonImage: "docker.io/myceldb/mycel@" + index, RequiredTools: []string{"git", "docker", "docker-buildx", "docker-compose"}, OuterTimeout: time.Minute, Finalization: releasebundle.FinalizationBounds{SensitiveHostCleanup: time.Second, ActorStop: time.Second, ProviderObservation: time.Second, ClusterAssertions: time.Second, FinalOracle: time.Second, PortForwardStop: time.Second, ScenarioCleanup: time.Second, EnvironmentDelete: time.Second, DeletionVerification: time.Second}}},
	}
	raw, err := yaml.Marshal(bundleValue)
	if err != nil {
		t.Fatal(err)
	}
	bundlePath := filepath.Join(root, "bundle.json")
	if err := os.WriteFile(bundlePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	bundle, err := releasebundle.Load(bundlePath)
	if err != nil {
		t.Fatal(err)
	}
	driver := &recordingDriver{omitEndpoints: true}
	_, err = RunScenario(context.Background(), scenario, Options{
		ArtifactRoot: t.TempDir(), ConfirmDestructive: true, ReleaseBundle: bundle, ScenarioSourcePath: scenarioPath, EnvironmentDriver: driver,
		releaseHarnessOverride: &bundleValue.Harness,
		releaseToolRunner:      releaseToolRunnerFunc(func(context.Context, string, ...string) ([]byte, error) { return []byte("fake docker\n"), nil }),
		releaseImageInspector: releaseImageInspectorFunc(func(context.Context, releasebundle.ImageIdentity) (releasebundle.ResolvedImage, error) {
			return releasebundle.ResolvedImage{}, errors.New("anonymous pull failed")
		}),
	})
	if err == nil || !strings.Contains(err.Error(), "anonymous pull failed") {
		t.Fatalf("RunScenario() error=%v", err)
	}
	if len(driver.order) != 0 {
		t.Fatalf("environment used before bundle rejection: %v", driver.order)
	}
}

func TestApplyComposeImageOverrideDoesNotLeakIntoK3D(t *testing.T) {
	compose := spec.EnvironmentSpec{Driver: "compose", Options: map[string]any{"composeFile": "compose.yml"}}
	applyComposeImageOverride(&compose, " local/mycel:head ")
	if got := compose.Options["imageOverride"]; got != "local/mycel:head" {
		t.Fatalf("Compose imageOverride=%v", got)
	}
	k3d := spec.EnvironmentSpec{Driver: "k3d", Options: map[string]any{"clusterNamePrefix": "mlab"}}
	applyComposeImageOverride(&k3d, "local/mycel:head")
	if _, exists := k3d.Options["imageOverride"]; exists {
		t.Fatalf("k3d received Compose-only imageOverride: %+v", k3d.Options)
	}
}

func TestRunScenarioGraphMetricsAggregate(t *testing.T) {
	scenario := resolveFixtureScenario(t, "graph-actor-smoke.yaml")
	st := store.NewMemoryStore()
	result, err := RunScenario(context.Background(), scenario, Options{ArtifactRoot: t.TempDir(), Store: st, ConfirmDestructive: true, EnvironmentDriver: env.DryRunDriver{}})
	if err != nil {
		t.Fatalf("RunScenario() error=%v", err)
	}
	details, err := st.GetRun(context.Background(), result.RunID)
	if err != nil {
		t.Fatalf("GetRun() error=%v", err)
	}
	summary := metrics.FromRunDetails(details)
	if summary.CommitsPerSecond <= 0 {
		t.Fatalf("summary has no commit rate: %+v", summary)
	}
	if details.Run.Status != string(RunPassed) || details.Run.FinishedAt == nil {
		t.Fatalf("run did not finish cleanly in store: %+v", details.Run)
	}
}

func TestProcedureCandidateSuiteRejectsDefaultEmulatorBeforeEnvironmentUse(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "suites", "k3d-procedure-inference-recovery.yaml")
	driver := &recordingDriver{}
	image := "docker.io/myceldb/mycel@sha256:" + strings.Repeat("a", 64)
	_, err := RunSuiteFile(context.Background(), path, Options{ArtifactRoot: t.TempDir(), ConfirmDestructive: true, ImageOverride: image, EnvironmentDriver: driver})
	if err == nil || !strings.Contains(err.Error(), "release-candidate suite requires a hermetic release execution bundle") {
		t.Fatalf("RunSuiteFile() error=%v, want pre-provisioning mutable emulator rejection", err)
	}
	if len(driver.order) != 0 {
		t.Fatalf("environment used before candidate bundle rejection: %v", driver.order)
	}
}

func TestDirectCandidateScenarioRequiresBundleBeforeEnvironmentUse(t *testing.T) {
	scenario := resolveFixtureScenario(t, "compose-procedure-inference-control-emulator/compose-procedure-inference-control-emulator.yaml")
	driver := &recordingDriver{}
	_, err := RunScenario(context.Background(), scenario, Options{ArtifactRoot: t.TempDir(), ConfirmDestructive: true, EnvironmentDriver: driver})
	if err == nil || !strings.Contains(err.Error(), "release-candidate suite requires a hermetic release execution bundle") {
		t.Fatalf("RunScenario() error=%v", err)
	}
	if len(driver.order) != 0 {
		t.Fatalf("environment used before bundle rejection: %v", driver.order)
	}
}

func TestRunSuiteFileExecutesSequentialScenarios(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "suites", "raft-baseline.yaml")
	result, err := RunSuiteFile(context.Background(), path, Options{DryRun: true, ArtifactRoot: t.TempDir()})
	if err != nil {
		t.Fatalf("RunSuiteFile() error=%v", err)
	}
	if result.SuiteName != "raft-baseline" || len(result.Results) != 1 {
		t.Fatalf("suite result=%+v", result)
	}
	if result.Results[0].Status != RunPassed {
		t.Fatalf("scenario status=%s", result.Results[0].Status)
	}
}

func TestClusterReleaseGateDryRunPlansRequiredCommitAssertionAndNodePull(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "suites", "cluster-release-gate.yaml")
	image := "docker.io/myceldb/mycel@sha256:" + strings.Repeat("a", 64)
	result, err := RunSuiteFile(context.Background(), path, Options{DryRun: true, ArtifactRoot: t.TempDir(), ImageOverride: image})
	if err != nil {
		t.Fatalf("RunSuiteFile() error=%v", err)
	}
	remaining := map[string]struct{}{
		"k3d-cluster-validation":         {},
		"k3d-system-backup-restore":      {},
		"k3d-cluster-repository-restore": {},
	}
	names := make([]string, 0, len(result.Results))
	for _, scenarioResult := range result.Results {
		names = append(names, scenarioResult.ScenarioName)
		if !scenarioResult.DryRun || scenarioResult.Status != RunPassed {
			t.Fatalf("%s did not complete as a dry-run: %+v", scenarioResult.ScenarioName, scenarioResult)
		}
		oraclePath := filepath.Join(scenarioResult.ArtifactRoot, "oracle", "final-report.json")
		oracleRaw, err := os.ReadFile(oraclePath)
		if err != nil {
			t.Fatalf("read %s final oracle: %v", scenarioResult.ScenarioName, err)
		}
		var oracleReport finalOracleReport
		if err := json.Unmarshal(oracleRaw, &oracleReport); err != nil {
			t.Fatalf("decode %s final oracle: %v", scenarioResult.ScenarioName, err)
		}
		if !oracleReport.RequiredAssertions.RequireNoUnresolvedGraphCommits || !oracleReport.AssertionsSkipped {
			t.Errorf("%s dry-run did not plan and skip the live zero-unresolved assertion", scenarioResult.ScenarioName)
		}
		if _, ok := remaining[scenarioResult.ScenarioName]; !ok {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(scenarioResult.ArtifactRoot, "resolved-scenario.json"))
		if err != nil {
			t.Fatalf("read %s resolved scenario: %v", scenarioResult.ScenarioName, err)
		}
		var resolved spec.ResolvedScenario
		if err := json.Unmarshal(raw, &resolved); err != nil {
			t.Fatalf("decode %s resolved scenario: %v", scenarioResult.ScenarioName, err)
		}
		if resolved.Cluster.Image != image {
			t.Errorf("%s image=%q, want %q", scenarioResult.ScenarioName, resolved.Cluster.Image, image)
		}
		if policy := resolved.Environment.Options["digestPinnedImagePolicy"]; policy != "node-pull" {
			t.Errorf("%s digestPinnedImagePolicy=%v, want node-pull", scenarioResult.ScenarioName, policy)
		}
		delete(remaining, scenarioResult.ScenarioName)
	}
	if len(remaining) != 0 {
		t.Fatalf("release suite omitted expected k3d scenarios: %v", remaining)
	}
	if err := validateClusterReleaseGateMembers(names); err != nil {
		t.Fatal(err)
	}
}

func TestCleanupInvokedOnFailure(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	driver := &recordingDriver{}
	result, err := RunScenario(context.Background(), scenario, Options{DryRun: true, ArtifactRoot: t.TempDir(), EnvironmentDriver: driver, ActorFactory: func(group spec.ResolvedActorGroup, index int, seed int64, rate spec.RateSpec) actors.Actor {
		return failingActor{}
	}})
	if err == nil {
		t.Fatal("RunScenario() error=nil, want actor failure")
	}
	if !driver.deleted || !driver.verifiedDeleted {
		t.Fatal("environment cleanup and absence verification were not invoked")
	}
	if driver.captured < 2 {
		t.Fatalf("capture count=%d, want initial and failure captures", driver.captured)
	}
	cleanupRaw, readErr := os.ReadFile(filepath.Join(result.ArtifactRoot, "environment", "post-run-cleanup.json"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	for _, required := range []string{`"driverDeleteCompleted": true`, `"completed": true`, `"supported": true`} {
		if !strings.Contains(string(cleanupRaw), required) {
			t.Fatalf("cleanup evidence missing %s: %s", required, cleanupRaw)
		}
	}
}

func TestPartialActorStartFailureStopsAttemptedActorsBeforeFinalization(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	if len(scenario.ActorGroups) == 0 {
		t.Fatal("fixture has no actor groups")
	}
	scenario.ActorGroups[0].Count = 2
	actorsByIndex := []*failurePathActor{{}, {startErr: errors.New("start failed")}}
	driver := &recordingDriver{}
	result, err := RunScenario(context.Background(), scenario, Options{
		DryRun:            true,
		ArtifactRoot:      t.TempDir(),
		EnvironmentDriver: driver,
		ActorFactory: func(_ spec.ResolvedActorGroup, index int, _ int64, _ spec.RateSpec) actors.Actor {
			return actorsByIndex[index]
		},
	})
	if err == nil || result.Status != RunFailed {
		t.Fatalf("RunScenario() status=%s error=%v", result.Status, err)
	}
	if actorsByIndex[0].stopCalls != 1 || actorsByIndex[1].stopCalls != 1 {
		t.Fatalf("partial-start stop calls=%d,%d", actorsByIndex[0].stopCalls, actorsByIndex[1].stopCalls)
	}
	for _, name := range []string{"result.json", "redaction-scan.json", "environment/post-run-cleanup.json"} {
		if _, statErr := os.Stat(filepath.Join(result.ArtifactRoot, name)); statErr != nil {
			t.Fatalf("artifact %s missing: %v", name, statErr)
		}
	}
}

func TestRestoreRateFailureStopsActorsBeforeFinalization(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	actor := &failurePathActor{updateErr: errors.New("restore failed")}
	driver := &recordingDriver{}
	result, err := RunScenario(context.Background(), scenario, Options{
		DryRun:            true,
		ArtifactRoot:      t.TempDir(),
		EnvironmentDriver: driver,
		ActorFactory: func(spec.ResolvedActorGroup, int, int64, spec.RateSpec) actors.Actor {
			return actor
		},
	})
	if err == nil || result.Status != RunFailed || actor.stopCalls != 1 {
		t.Fatalf("RunScenario() status=%s error=%v stopCalls=%d", result.Status, err, actor.stopCalls)
	}
	if _, statErr := os.Stat(filepath.Join(result.ArtifactRoot, "redaction-scan.json")); statErr != nil {
		t.Fatalf("redaction evidence missing: %v", statErr)
	}
}

func TestRunBoundedCleanupAttemptsRetriesWithFreshBoundedContexts(t *testing.T) {
	calls := 0
	var contexts []context.Context
	attempts, inFlight, err := runBoundedCleanupAttempts(3, time.Second, func(ctx context.Context) error {
		calls++
		contexts = append(contexts, ctx)
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("cleanup attempt lacks deadline")
		}
		if calls < 3 {
			return errors.New("transient cleanup failure")
		}
		return nil
	})
	if err != nil || inFlight || attempts != 3 || calls != 3 {
		t.Fatalf("attempts=%d calls=%d inFlight=%t err=%v", attempts, calls, inFlight, err)
	}
	if contexts[0] == contexts[1] || contexts[1] == contexts[2] {
		t.Fatal("cleanup attempts reused a context")
	}
}

func TestWaitReadyFailureProducesVerifiedCleanupEvidence(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	driver := &recordingDriver{waitErr: errors.New("unsafe readiness detail")}
	result, err := RunScenario(context.Background(), scenario, Options{DryRun: true, ArtifactRoot: t.TempDir(), EnvironmentDriver: driver})
	if err == nil || !driver.deleted || !driver.verifiedDeleted {
		t.Fatalf("result=%+v err=%v driver=%+v", result, err, driver)
	}
	assertCompletedReadinessCleanup(t, result, "unsafe readiness detail")
}

func TestWaitReadyFailureDoesNotClaimFailedStateCaptureSucceeded(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	driver := &recordingDriver{waitErr: errors.New("unsafe readiness detail"), captureErr: errors.New("secret capture detail")}
	result, err := RunScenario(context.Background(), scenario, Options{DryRun: true, ArtifactRoot: t.TempDir(), EnvironmentDriver: driver})
	if err == nil {
		t.Fatalf("result=%+v err=nil", result)
	}
	events, readErr := os.ReadFile(filepath.Join(result.ArtifactRoot, "events.jsonl"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !bytes.Contains(events, []byte(`"type":"environment-failure-state-capture-failed"`)) || bytes.Contains(events, []byte(`"type":"environment-failure-state-captured"`)) || bytes.Contains(events, []byte("secret capture detail")) {
		t.Fatalf("unsafe or misleading capture event: %s", events)
	}
}

func TestPrimaryCaptureFailureIsNotRetriedOrOverwritten(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	driver := &recordingDriver{captureErr: errors.New("secret initial capture detail"), captureFailures: 1}
	result, err := RunScenario(context.Background(), scenario, Options{DryRun: true, ArtifactRoot: t.TempDir(), EnvironmentDriver: driver})
	if err == nil || driver.captured != 1 {
		t.Fatalf("result=%+v err=%v captureCount=%d", result, err, driver.captured)
	}
	captureEvidence, readErr := os.ReadFile(filepath.Join(result.ArtifactRoot, "environment", "capture-attempt.json"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	events, readErr := os.ReadFile(filepath.Join(result.ArtifactRoot, "events.jsonl"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !bytes.Contains(captureEvidence, []byte(`"attempt": 1`)) || bytes.Contains(captureEvidence, []byte(`"attempt": 2`)) || !bytes.Contains(events, []byte(`"type":"environment-failure-state-capture-failed"`)) || bytes.Contains(events, []byte(`"type":"environment-failure-state-captured"`)) || bytes.Contains(events, []byte("secret initial capture detail")) {
		t.Fatalf("primary capture evidence was overwritten or misreported: capture=%s events=%s", captureEvidence, events)
	}
}

func TestComposeWaitReadyFailureUsesRunnerCleanupBoundary(t *testing.T) {
	composeFile := filepath.Join(t.TempDir(), "compose.yml")
	if err := os.WriteFile(composeFile, []byte("services:\n  myceld-a:\n    environment:\n      MYCELD_CLUSTER_RAFT_NODE_COUNT: '3'\n      MYCELD_CLUSTER_RAFT_PARTITION_COUNT: '64'\n      MYCELD_CLUSTER_RAFT_REPLICA_FACTOR: '3'\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	scenario := resolveFixtureScenario(t, "example.yaml")
	scenario.Environment = spec.EnvironmentSpec{Driver: "compose", Options: map[string]any{
		"composeFile":  composeFile,
		"projectName":  "readiness-cleanup-test",
		"serviceNames": []any{"myceld-a"},
	}}
	runner := &composeReadinessFailureRunner{}
	driver := env.ComposeDriver{Confirmed: true, Runner: runner}
	result, err := RunScenario(context.Background(), scenario, Options{DryRun: true, ArtifactRoot: t.TempDir(), EnvironmentDriver: driver})
	if err == nil {
		t.Fatalf("result=%+v err=nil", result)
	}
	commands := strings.Join(runner.commands, "\n")
	if strings.Count(commands, " down --volumes --remove-orphans") < 2 || !strings.Contains(commands, "docker network ls") || !strings.Contains(commands, "docker volume ls") {
		t.Fatalf("production Compose readiness failure bypassed verified cleanup:\n%s", commands)
	}
	assertCompletedReadinessCleanup(t, result, "unsafe compose readiness detail")
}

func assertCompletedReadinessCleanup(t *testing.T, result Result, forbidden string) {
	t.Helper()
	cleanupRaw, readErr := os.ReadFile(filepath.Join(result.ArtifactRoot, "environment", "post-run-cleanup.json"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !strings.Contains(string(cleanupRaw), `"completed": true`) || strings.Contains(string(cleanupRaw), forbidden) {
		t.Fatalf("unexpected readiness cleanup evidence: %s", cleanupRaw)
	}
	resultRaw, readErr := os.ReadFile(filepath.Join(result.ArtifactRoot, "result.json"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	summaryRaw, readErr := os.ReadFile(filepath.Join(result.ArtifactRoot, "summary.md"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !strings.Contains(string(resultRaw), `"failureCategory": "environment-failure"`) || !strings.Contains(string(summaryRaw), "Failure category: `environment-failure`") || strings.Contains(string(resultRaw), forbidden) || strings.Contains(string(summaryRaw), forbidden) {
		t.Fatalf("missing or unsafe terminal failure category: result=%s summary=%s", resultRaw, summaryRaw)
	}
}

func TestFailureCleanupHonorsScenarioRetentionPolicy(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	scenario.Environment.KeepOnFailure = true
	driver := &recordingDriver{}
	result, err := RunScenario(context.Background(), scenario, Options{DryRun: true, ArtifactRoot: t.TempDir(), EnvironmentDriver: driver, ActorFactory: func(group spec.ResolvedActorGroup, index int, seed int64, rate spec.RateSpec) actors.Actor {
		return failingActor{}
	}})
	if err == nil {
		t.Fatal("RunScenario() error=nil, want actor failure")
	}
	if driver.deleteCalls != 0 || driver.verifiedDeleted {
		t.Fatalf("retained environment was deleted: %+v", driver)
	}
	cleanupRaw, readErr := os.ReadFile(filepath.Join(result.ArtifactRoot, "environment", "post-run-cleanup.json"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	for _, required := range []string{`"retentionRequested": true`, `"retained": true`} {
		if !strings.Contains(string(cleanupRaw), required) {
			t.Fatalf("retention evidence missing %s: %s", required, cleanupRaw)
		}
	}
}

func TestFailureCleanupRetriesDeleteAndRetainsDeferredFallback(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	driver := &recordingDriver{deleteFailures: 2}
	result, err := RunScenario(context.Background(), scenario, Options{DryRun: true, ArtifactRoot: t.TempDir(), EnvironmentDriver: driver, ActorFactory: func(group spec.ResolvedActorGroup, index int, seed int64, rate spec.RateSpec) actors.Actor {
		return failingActor{}
	}})
	if err == nil || driver.deleteCalls != 3 || !driver.deleted {
		t.Fatalf("result=%+v err=%v driver=%+v", result, err, driver)
	}
	cleanupRaw, readErr := os.ReadFile(filepath.Join(result.ArtifactRoot, "environment", "post-run-cleanup.json"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	for _, required := range []string{`"driverDeleteAttempts": 3`, `"driverDeleteCompleted": true`, `"completed": true`} {
		if !strings.Contains(string(cleanupRaw), required) {
			t.Fatalf("retry evidence missing %s: %s", required, cleanupRaw)
		}
	}
	if strings.Contains(string(cleanupRaw), "unsafe delete detail") {
		t.Fatalf("unexpected raw delete error: %s", cleanupRaw)
	}
}

func TestFailureCleanupRejectsUnsupportedLiveAbsenceVerification(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	driver := &recordingDriver{unsupportedVerification: true, omitEndpoints: true}
	_, err := RunScenario(context.Background(), scenario, Options{ArtifactRoot: t.TempDir(), ConfirmDestructive: true, EnvironmentDriver: driver, ActorFactory: func(group spec.ResolvedActorGroup, index int, seed int64, rate spec.RateSpec) actors.Actor {
		return failingActor{}
	}})
	if err == nil || !strings.Contains(err.Error(), "post-run cleanup did not complete") {
		t.Fatalf("RunScenario() error=%v", err)
	}
}

func TestAllReliabilitySuiteFilesDryRun(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("..", "..", "..", "tests", "reliability", "suites", "*.yaml"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("suite paths=%v err=%v", paths, err)
	}
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			result, err := RunSuiteFile(context.Background(), path, Options{DryRun: true, ArtifactRoot: t.TempDir()})
			if err != nil {
				t.Fatalf("RunSuiteFile(%s) error=%v", path, err)
			}
			for _, scenarioResult := range result.Results {
				if scenarioResult.Status != RunPassed {
					t.Fatalf("scenario result=%+v", scenarioResult)
				}
			}
		})
	}
}

func TestSemanticGraphIndexContractSuiteCanonicalNameDryRuns(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "suites", "semantic-graph-index-contract.yaml")
	result, err := RunSuiteFile(context.Background(), path, Options{DryRun: true, ArtifactRoot: t.TempDir()})
	if err != nil {
		t.Fatalf("RunSuiteFile(%s) error=%v", path, err)
	}
	if result.SuiteName != "semantic-graph-index-contract" {
		t.Fatalf("SuiteName=%q want semantic-graph-index-contract", result.SuiteName)
	}
	want := []string{"compose-semantic-graph-contract", "compose-semantic-domain-isolation", "compose-semantic-model-migration"}
	if len(result.Results) != len(want) {
		t.Fatalf("contract scenarios=%d want %d", len(result.Results), len(want))
	}
	for i, name := range want {
		if result.Results[i].ScenarioName != name || result.Results[i].Status != RunPassed || !result.Results[i].DryRun {
			t.Fatalf("contract result[%d]=%+v", i, result.Results[i])
		}
	}
}

func TestSemanticGraphIndexRecoverySuiteCanonicalNameDryRuns(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "suites", "semantic-graph-index-recovery.yaml")
	result, err := RunSuiteFile(context.Background(), path, Options{DryRun: true, ArtifactRoot: t.TempDir()})
	if err != nil {
		t.Fatalf("RunSuiteFile(%s) error=%v", path, err)
	}
	if result.SuiteName != "semantic-graph-index-recovery" {
		t.Fatalf("SuiteName=%q want semantic-graph-index-recovery", result.SuiteName)
	}
	want := []string{"compose-semantic-graph-recovery", "compose-semantic-pending-restart", "compose-semantic-out-of-order"}
	if len(result.Results) != len(want) {
		t.Fatalf("scenario count=%d want %d", len(result.Results), len(want))
	}
	for index, name := range want {
		if result.Results[index].ScenarioName != name || result.Results[index].Status != RunPassed {
			t.Fatalf("recovery scenario[%d]=%+v, want %s passing", index, result.Results[index], name)
		}
	}
}

func TestSemanticGraphIndexProtocolSuiteCanonicalNameDryRuns(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "suites", "semantic-graph-index-protocol.yaml")
	result, err := RunSuiteFile(context.Background(), path, Options{DryRun: true, ArtifactRoot: t.TempDir()})
	if err != nil {
		t.Fatalf("RunSuiteFile(%s) error=%v", path, err)
	}
	if result.SuiteName != "semantic-graph-index-protocol" {
		t.Fatalf("SuiteName=%q want semantic-graph-index-protocol", result.SuiteName)
	}
	want := append([]string{"compose-semantic-openai-emulator"}, semanticFaultScenarioNames()...)
	if len(result.Results) != len(want) {
		t.Fatalf("scenario count=%d want %d", len(result.Results), len(want))
	}
	for i, name := range want {
		if result.Results[i].ScenarioName != name || result.Results[i].Status != RunPassed {
			t.Fatalf("protocol result[%d]=%+v, want %s", i, result.Results[i], name)
		}
	}
}

func TestSemanticGraphIndexLiveSuiteCanonicalNameDryRuns(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "suites", "semantic-graph-index-live.yaml")
	result, err := RunSuiteFile(context.Background(), path, Options{DryRun: true, ArtifactRoot: t.TempDir()})
	if err != nil {
		t.Fatalf("RunSuiteFile(%s) error=%v", path, err)
	}
	if result.SuiteName != "semantic-graph-index-live" {
		t.Fatalf("SuiteName=%q want semantic-graph-index-live", result.SuiteName)
	}
	if len(result.Results) != 1 {
		t.Fatalf("scenario count=%d want 1", len(result.Results))
	}
	if got := result.Results[0].ScenarioName; got != "compose-semantic-live-provider" {
		t.Fatalf("ScenarioName=%q want compose-semantic-live-provider", got)
	}
	if result.Results[0].Status != RunPassed {
		t.Fatalf("scenario result=%+v", result.Results[0])
	}
}

func TestSemanticGraphIndexReleaseGateSuiteDryRuns(t *testing.T) {
	path := filepath.Join("..", "..", "..", "tests", "reliability", "suites", "semantic-graph-index-release-gate.yaml")
	result, err := RunSuiteFile(context.Background(), path, Options{DryRun: true, ArtifactRoot: t.TempDir()})
	if err != nil {
		t.Fatalf("RunSuiteFile(%s) error=%v", path, err)
	}
	if result.SuiteName != "semantic-graph-index-release-gate" {
		t.Fatalf("SuiteName=%q want semantic-graph-index-release-gate", result.SuiteName)
	}
	want := append([]string{"compose-semantic-graph-contract", "compose-semantic-graph-recovery", "compose-semantic-pending-restart", "compose-semantic-openai-emulator", "compose-semantic-out-of-order"}, semanticFaultScenarioNames()...)
	want = append(want, "compose-semantic-domain-isolation", "compose-semantic-model-migration")
	if len(result.Results) != len(want) {
		t.Fatalf("scenario count=%d want %d", len(result.Results), len(want))
	}
	phases := 0
	for index, scenario := range want {
		if got := result.Results[index].ScenarioName; got != scenario {
			t.Fatalf("result[%d].ScenarioName=%q want %q", index, got, scenario)
		}
		if result.Results[index].Status != RunPassed || !result.Results[index].DryRun {
			t.Fatalf("result[%d]=%+v", index, result.Results[index])
		}
		phases += len(result.Results[index].Phases)
	}
	if phases != 67 {
		t.Fatalf("planned phases=%d want 67", phases)
	}
}

func TestFinalClusterAssertionsPassForHealthySharedIdentity(t *testing.T) {
	sink, err := artifacts.NewSink(t.TempDir())
	if err != nil {
		t.Fatalf("NewSink() error=%v", err)
	}
	scenario := spec.ResolvedScenario{Cluster: spec.ClusterSpec{Nodes: 2}, Assertions: map[string]any{"final": map[string]any{"requireHealthyCluster": true}}}
	nodes := []env.Node{{Name: "myceld-0", Ordinal: 0}, {Name: "myceld-1", Ordinal: 1}}
	if err := runFinalClusterAssertions(context.Background(), sink, scenario, &clusterAssertionDriver{}, env.Environment{Name: "test", Driver: "test"}, nodes, true); err != nil {
		t.Fatalf("runFinalClusterAssertions() error=%v", err)
	}
	if _, err := os.Stat(filepath.Join(sink.Root(), "oracle", "cluster-report.json")); err != nil {
		t.Fatalf("cluster report missing: %v", err)
	}
}

func TestFinalClusterAssertionsWaitForHealthConvergence(t *testing.T) {
	sink, err := artifacts.NewSink(t.TempDir())
	if err != nil {
		t.Fatalf("NewSink() error=%v", err)
	}
	scenario := spec.ResolvedScenario{Cluster: spec.ClusterSpec{Nodes: 2}, Assertions: map[string]any{"final": map[string]any{"requireHealthyCluster": true, "healthConvergenceTimeout": "100ms", "healthConvergenceInterval": "1ms"}}}
	nodes := []env.Node{{Name: "myceld-0", Ordinal: 0}, {Name: "myceld-1", Ordinal: 1}}
	driver := &clusterAssertionDriver{healthStatuses: []string{"unhealthy", "unhealthy", "healthy", "healthy"}}
	if err := runFinalClusterAssertions(context.Background(), sink, scenario, driver, env.Environment{Name: "test", Driver: "test"}, nodes, true); err != nil {
		t.Fatalf("runFinalClusterAssertions() error=%v", err)
	}
	if driver.healthCalls < 4 {
		t.Fatalf("health calls=%d, want at least 4", driver.healthCalls)
	}
	raw, err := os.ReadFile(filepath.Join(sink.Root(), "oracle", "cluster-report.json"))
	if err != nil {
		t.Fatalf("read cluster report: %v", err)
	}
	var report clusterAssertionReport
	if err := json.Unmarshal(raw, &report); err != nil {
		t.Fatalf("unmarshal cluster report: %v", err)
	}
	if !report.OK || report.Attempts < 2 {
		t.Fatalf("report=%+v, want convergence after retries", report)
	}
}

func TestFinalClusterAssertionsAllowListedDegradedHealthWarnings(t *testing.T) {
	sink, err := artifacts.NewSink(t.TempDir())
	if err != nil {
		t.Fatalf("NewSink() error=%v", err)
	}
	scenario := spec.ResolvedScenario{
		Cluster: spec.ClusterSpec{Nodes: 2},
		Assertions: map[string]any{"final": map[string]any{
			"requireHealthyCluster":              true,
			"allowDegradedHealthWarningContains": []any{"raft groups without leaders"},
		}},
	}
	nodes := []env.Node{{Name: "myceld-0", Ordinal: 0}, {Name: "myceld-1", Ordinal: 1}}
	driver := &clusterAssertionDriver{healthStatuses: []string{"degraded", "degraded"}}
	if err := runFinalClusterAssertions(context.Background(), sink, scenario, driver, env.Environment{Name: "test", Driver: "test"}, nodes, true); err != nil {
		t.Fatalf("runFinalClusterAssertions() error=%v", err)
	}
}

func TestFinalClusterAssertionsFailOnClusterIDMismatch(t *testing.T) {
	sink, err := artifacts.NewSink(t.TempDir())
	if err != nil {
		t.Fatalf("NewSink() error=%v", err)
	}
	scenario := spec.ResolvedScenario{Cluster: spec.ClusterSpec{Nodes: 2}, Assertions: map[string]any{"final": map[string]any{"requireSharedClusterIdentity": true}}}
	nodes := []env.Node{{Name: "myceld-0", Ordinal: 0}, {Name: "myceld-1", Ordinal: 1}}
	driver := &clusterAssertionDriver{clusterIDs: []string{"cluster-a", "cluster-b"}}
	if err := runFinalClusterAssertions(context.Background(), sink, scenario, driver, env.Environment{Name: "test", Driver: "test"}, nodes, true); err == nil {
		t.Fatal("runFinalClusterAssertions() error=nil, want mismatch error")
	}
}

func TestFinalClusterAssertionTimeoutFailsClosedAndCleansUp(t *testing.T) {
	scenario := spec.ResolvedScenario{
		Metadata: spec.Metadata{Name: "bounded-finalization"},
		Cluster: spec.ClusterSpec{
			Nodes: 1,
			Image: "local/mycel:test",
			Raft:  spec.RaftSpec{NodeCount: 1, PartitionCount: 1, ReplicaFactor: 1},
		},
		Environment: spec.EnvironmentSpec{Driver: "test"},
		Phases:      []spec.PhaseSpec{{Name: "workload"}},
		Assertions:  map[string]any{"final": map[string]any{"requireHealthyCluster": true}},
	}
	driver := &blockingFinalAssertionDriver{}
	started := time.Now()
	result, err := RunScenario(context.Background(), scenario, Options{
		ArtifactRoot:                 t.TempDir(),
		ConfirmDestructive:           true,
		EnvironmentDriver:            driver,
		scenarioProvision:            noOpScenarioProvision,
		scenarioCleanup:              noOpScenarioProvision,
		finalizationTimeoutsOverride: &finalizationTimeouts{ClusterAssertions: 20 * time.Millisecond},
	})
	if err == nil || !strings.Contains(err.Error(), "finalization stage cluster-assertions exceeded 20ms") {
		t.Fatalf("RunScenario() status=%s error=%v", result.Status, err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("bounded finalization took %s", elapsed)
	}
	if result.Status != RunFailed || !driver.deleted || !driver.verifiedDeleted {
		t.Fatalf("result=%+v deleted=%t verified=%t", result, driver.deleted, driver.verifiedDeleted)
	}
	for _, name := range []string{
		filepath.Join("oracle", "cluster-report.json"),
		filepath.Join("environment", "finalization-stages.json"),
		filepath.Join("environment", "post-run-cleanup.json"),
		"result.json",
		"redaction-scan.json",
	} {
		if _, statErr := os.Stat(filepath.Join(result.ArtifactRoot, name)); statErr != nil {
			t.Fatalf("artifact %s missing: %v", name, statErr)
		}
	}
	var stages []finalizationStageEvidence
	raw, readErr := os.ReadFile(filepath.Join(result.ArtifactRoot, "environment", "finalization-stages.json"))
	if readErr != nil || json.Unmarshal(raw, &stages) != nil {
		t.Fatalf("read finalization evidence: err=%v raw=%s", readErr, raw)
	}
	if len(stages) != 2 || stages[0].Name != "actor-stop" || stages[0].Status != "passed" || stages[1].Name != "cluster-assertions" || stages[1].Status != "failed" || stages[1].ErrorCategory != "timeout" {
		t.Fatalf("finalization stages=%+v", stages)
	}
}

func TestActorStopFallbackRunsWhenStageStartEvidenceCannotPersist(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	driver := &stageStartPersistenceFailureDriver{}
	actor := &failurePathActor{}
	result, err := RunScenario(context.Background(), scenario, Options{
		DryRun:            true,
		ArtifactRoot:      t.TempDir(),
		EnvironmentDriver: driver,
		ActorFactory: func(spec.ResolvedActorGroup, int, int64, spec.RateSpec) actors.Actor {
			return actor
		},
	})
	if err == nil || !strings.Contains(err.Error(), "persist finalization stage actor-stop start") {
		t.Fatalf("RunScenario() status=%s error=%v", result.Status, err)
	}
	if actor.stopCalls != 1 || result.Status != RunFailed || !driver.deleted || !driver.verifiedDeleted {
		t.Fatalf("stopCalls=%d result=%+v driver=%+v", actor.stopCalls, result, driver.recordingDriver)
	}
	for _, name := range []string{"result.json", "redaction-scan.json", "environment/post-run-cleanup.json"} {
		if _, statErr := os.Stat(filepath.Join(result.ArtifactRoot, name)); statErr != nil {
			t.Fatalf("artifact %s missing: %v", name, statErr)
		}
	}
}

func TestActorStopTimeoutDoesNotRequireActorContextCooperation(t *testing.T) {
	scenario := resolveFixtureScenario(t, "example.yaml")
	driver := &recordingDriver{}
	release := make(chan struct{})
	started := time.Now()
	result, err := RunScenario(context.Background(), scenario, Options{
		DryRun:            true,
		ArtifactRoot:      t.TempDir(),
		EnvironmentDriver: driver,
		ActorFactory: func(spec.ResolvedActorGroup, int, int64, spec.RateSpec) actors.Actor {
			return nonCooperativeStopActor{release: release}
		},
		finalizationTimeoutsOverride: &finalizationTimeouts{ActorStop: 20 * time.Millisecond},
	})
	close(release)
	if err == nil || !strings.Contains(err.Error(), "finalization stage actor-stop exceeded 20ms") {
		t.Fatalf("RunScenario() status=%s error=%v", result.Status, err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("non-cooperative actor stop blocked finalization for %s", elapsed)
	}
	if result.Status != RunFailed || !driver.deleted || !driver.verifiedDeleted {
		t.Fatalf("result=%+v deleted=%t verified=%t", result, driver.deleted, driver.verifiedDeleted)
	}
	for _, name := range []string{"environment/finalization-stages.json", "environment/post-run-cleanup.json", "result.json", "redaction-scan.json"} {
		if _, statErr := os.Stat(filepath.Join(result.ArtifactRoot, name)); statErr != nil {
			t.Fatalf("artifact %s missing: %v", name, statErr)
		}
	}
}

func TestSuccessfulPortForwardStopFollowsScenarioCleanup(t *testing.T) {
	scenario := spec.ResolvedScenario{
		Metadata:    spec.Metadata{Name: "port-forward-cleanup-order"},
		Cluster:     spec.ClusterSpec{Nodes: 1, Image: "local/mycel:test", Raft: spec.RaftSpec{NodeCount: 1, PartitionCount: 1, ReplicaFactor: 1}},
		Environment: spec.EnvironmentSpec{Driver: "test"},
		Phases:      []spec.PhaseSpec{{Name: "workload"}},
	}
	driver := &clusterAssertionDriver{}
	driver.environmentDriver = "k3d"
	var order []string
	session := &recordingPortForwardSession{stop: func() { order = append(order, "port-forward-stop") }}
	result, err := RunScenario(context.Background(), scenario, Options{
		ArtifactRoot:       t.TempDir(),
		ConfirmDestructive: true,
		EnvironmentDriver:  driver,
		consolePortForwardStarter: func(context.Context, env.Environment, []env.ConsoleEndpoint) (consolePortForwardSession, error) {
			return session, nil
		},
		scenarioProvision: noOpScenarioProvision,
		scenarioCleanup: func(context.Context, *provision.ScenarioResources, provision.Options) error {
			order = append(order, "scenario-cleanup")
			return nil
		},
	})
	if err != nil || result.Status != RunPassed {
		t.Fatalf("RunScenario() status=%s error=%v", result.Status, err)
	}
	if strings.Join(order, ",") != "scenario-cleanup,port-forward-stop" {
		t.Fatalf("finalization order=%v", order)
	}
}

func TestPortForwardStopTimeoutFailsRunAndCleansUp(t *testing.T) {
	scenario := spec.ResolvedScenario{
		Metadata:    spec.Metadata{Name: "bounded-port-forward-stop"},
		Cluster:     spec.ClusterSpec{Nodes: 1, Image: "local/mycel:test", Raft: spec.RaftSpec{NodeCount: 1, PartitionCount: 1, ReplicaFactor: 1}},
		Environment: spec.EnvironmentSpec{Driver: "test"},
		Phases:      []spec.PhaseSpec{{Name: "workload"}},
	}
	driver := &clusterAssertionDriver{}
	driver.environmentDriver = "k3d"
	release := make(chan struct{})
	session := &nonCooperativePortForwardSession{release: release}
	started := time.Now()
	result, err := RunScenario(context.Background(), scenario, Options{
		ArtifactRoot:       t.TempDir(),
		ConfirmDestructive: true,
		EnvironmentDriver:  driver,
		consolePortForwardStarter: func(context.Context, env.Environment, []env.ConsoleEndpoint) (consolePortForwardSession, error) {
			return session, nil
		},
		scenarioProvision:            noOpScenarioProvision,
		scenarioCleanup:              noOpScenarioProvision,
		finalizationTimeoutsOverride: &finalizationTimeouts{PortForwardStop: 20 * time.Millisecond},
	})
	close(release)
	if err == nil || !strings.Contains(err.Error(), "finalization stage port-forward-stop exceeded 20ms") {
		t.Fatalf("RunScenario() status=%s error=%v", result.Status, err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("non-cooperative port-forward stop blocked finalization for %s", elapsed)
	}
	if result.Status != RunFailed || !driver.deleted || !driver.verifiedDeleted {
		t.Fatalf("result=%+v deleted=%t verified=%t", result, driver.deleted, driver.verifiedDeleted)
	}
	var stages []finalizationStageEvidence
	raw, readErr := os.ReadFile(filepath.Join(result.ArtifactRoot, "environment", "finalization-stages.json"))
	if readErr != nil || json.Unmarshal(raw, &stages) != nil {
		t.Fatalf("read finalization evidence: err=%v raw=%s", readErr, raw)
	}
	last := stages[len(stages)-1]
	if last.Name != "port-forward-stop" || last.Status != "failed" || last.ErrorCategory != "timeout" {
		t.Fatalf("finalization stages=%+v", stages)
	}
}

func TestScenarioCleanupTimeoutDoesNotRaceFallbackOrTerminalArtifacts(t *testing.T) {
	scenario := spec.ResolvedScenario{
		Metadata:    spec.Metadata{Name: "bounded-scenario-cleanup"},
		Cluster:     spec.ClusterSpec{Nodes: 1, Image: "local/mycel:test", Raft: spec.RaftSpec{NodeCount: 1, PartitionCount: 1, ReplicaFactor: 1}},
		Environment: spec.EnvironmentSpec{Driver: "test"},
		Phases:      []spec.PhaseSpec{{Name: "workload"}},
	}
	driver := &recordingDriver{omitEndpoints: true}
	release := make(chan struct{})
	done := make(chan struct{})
	result, err := RunScenario(context.Background(), scenario, Options{
		ArtifactRoot:       t.TempDir(),
		ConfirmDestructive: true,
		EnvironmentDriver:  driver,
		scenarioCleanup: func(_ context.Context, resources *provision.ScenarioResources, _ provision.Options) error {
			<-release
			resources.Cleanup.Attempted = true
			resources.Cleanup.Completed = true
			close(done)
			return nil
		},
		finalizationTimeoutsOverride: &finalizationTimeouts{ScenarioCleanup: 20 * time.Millisecond},
	})
	if err == nil || !strings.Contains(err.Error(), "finalization stage scenario-cleanup exceeded 20ms") {
		t.Fatalf("RunScenario() status=%s error=%v", result.Status, err)
	}
	if result.Status != RunFailed || !driver.deleted || !driver.verifiedDeleted {
		t.Fatalf("result=%+v deleted=%t verified=%t", result, driver.deleted, driver.verifiedDeleted)
	}
	before := snapshotArtifactFiles(t, result.ArtifactRoot)
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("abandoned cleanup operation did not finish after release")
	}
	time.Sleep(20 * time.Millisecond)
	after := snapshotArtifactFiles(t, result.ArtifactRoot)
	if !mapsEqual(before, after) {
		t.Fatalf("terminal artifacts changed after abandoned cleanup returned")
	}
	cleanupRaw, readErr := os.ReadFile(filepath.Join(result.ArtifactRoot, "environment", "post-run-cleanup.json"))
	if readErr != nil || !bytes.Contains(cleanupRaw, []byte(`"scenarioCleanupInFlight": true`)) {
		t.Fatalf("cleanup evidence err=%v: %s", readErr, cleanupRaw)
	}
}

func TestTimedOutClusterAssertionCannotWriteAfterTerminalRedaction(t *testing.T) {
	scenario := spec.ResolvedScenario{
		Metadata:    spec.Metadata{Name: "late-cluster-assertion"},
		Cluster:     spec.ClusterSpec{Nodes: 1, Image: "local/mycel:test", Raft: spec.RaftSpec{NodeCount: 1, PartitionCount: 1, ReplicaFactor: 1}},
		Environment: spec.EnvironmentSpec{Driver: "test"},
		Phases:      []spec.PhaseSpec{{Name: "workload"}},
		Assertions:  map[string]any{"final": map[string]any{"requireHealthyCluster": true}},
	}
	release := make(chan struct{})
	driver := &lateFinalAssertionDriver{release: release, done: make(chan struct{})}
	result, err := RunScenario(context.Background(), scenario, Options{
		ArtifactRoot:                 t.TempDir(),
		ConfirmDestructive:           true,
		EnvironmentDriver:            driver,
		scenarioProvision:            noOpScenarioProvision,
		scenarioCleanup:              noOpScenarioProvision,
		finalizationTimeoutsOverride: &finalizationTimeouts{ClusterAssertions: 20 * time.Millisecond},
	})
	if err == nil || !strings.Contains(err.Error(), "finalization stage cluster-assertions exceeded 20ms") {
		t.Fatalf("RunScenario() status=%s error=%v", result.Status, err)
	}
	before := snapshotArtifactFiles(t, result.ArtifactRoot)
	close(release)
	select {
	case <-driver.done:
	case <-time.After(time.Second):
		t.Fatal("abandoned cluster assertion did not finish after release")
	}
	time.Sleep(20 * time.Millisecond)
	after := snapshotArtifactFiles(t, result.ArtifactRoot)
	if !mapsEqual(before, after) {
		t.Fatalf("terminal artifacts changed after timed-out assertion returned")
	}
}

func TestLiveFinalOracleChecksBoundEveryAssignment(t *testing.T) {
	resources := provision.ScenarioResources{Assignments: []provision.ActorAssignment{
		{ActorID: "writer-0", BehaviorType: "graph-transaction", SpaceID: "space-0", DomainID: "domain-0", DaemonAddr: "daemon-0"},
		{ActorID: "writer-1", BehaviorType: "graph-transaction", SpaceID: "space-1", DomainID: "domain-1", DaemonAddr: "daemon-1"},
		{ActorID: "importer-0", BehaviorType: "import-journal", SpaceID: "space-2", DomainID: "domain-2", DaemonAddr: "daemon-2"},
	}}
	started := time.Now()
	checks := runLiveFinalOracleChecksWithReader(context.Background(), resources, map[string]graphCounts{}, 10*time.Millisecond, func(ctx context.Context, _ provision.ActorAssignment, _ graphCounts) (graphCounts, error) {
		<-ctx.Done()
		return graphCounts{}, ctx.Err()
	})
	if elapsed := time.Since(started); elapsed > 200*time.Millisecond {
		t.Fatalf("bounded oracle checks took %s", elapsed)
	}
	if len(checks) != 3 {
		t.Fatalf("checks=%+v", checks)
	}
	for _, check := range checks {
		if check.OK || !strings.Contains(check.Error, context.DeadlineExceeded.Error()) {
			t.Fatalf("check=%+v, want bounded deadline failure", check)
		}
	}
}

func TestLiveFinalOracleChecksDoNotRequireReaderContextCooperation(t *testing.T) {
	resources := provision.ScenarioResources{Assignments: []provision.ActorAssignment{
		{ActorID: "writer-0", BehaviorType: "graph-transaction", SpaceID: "space-0", DomainID: "domain-0", DaemonAddr: "daemon-0"},
		{ActorID: "writer-1", BehaviorType: "graph-transaction", SpaceID: "space-1", DomainID: "domain-1", DaemonAddr: "daemon-1"},
	}}
	release := make(chan struct{})
	started := time.Now()
	checks := runLiveFinalOracleChecksWithReader(context.Background(), resources, map[string]graphCounts{}, 10*time.Millisecond, func(context.Context, provision.ActorAssignment, graphCounts) (graphCounts, error) {
		<-release
		return graphCounts{Nodes: 99, Edges: 99}, nil
	})
	if elapsed := time.Since(started); elapsed > 200*time.Millisecond {
		t.Fatalf("non-cooperative oracle readers blocked checks for %s", elapsed)
	}
	if len(checks) != 2 {
		t.Fatalf("checks=%+v", checks)
	}
	for _, check := range checks {
		if check.OK || !strings.Contains(check.Error, context.DeadlineExceeded.Error()) {
			t.Fatalf("check=%+v, want independent deadline failure", check)
		}
	}
	close(release)
}

func TestFinalOracleAssertionsEnforceNodeAndEdgeCounts(t *testing.T) {
	resources := provision.ScenarioResources{Assignments: []provision.ActorAssignment{{ActorID: "writer-0", BehaviorType: "graph-transaction", SpaceID: "space", DomainID: "domain", DaemonAddr: "daemon"}}}
	options := finalOracleAssertionOptions{RequireConvergedCounts: true, RequireNoAcknowledgedGraphTransactionLoss: true}
	for _, tc := range []struct {
		name   string
		actual graphCounts
		ok     bool
	}{
		{name: "converged", actual: graphCounts{Nodes: 2, Edges: 1}, ok: true},
		{name: "node loss", actual: graphCounts{Nodes: 1, Edges: 1}},
		{name: "edge loss", actual: graphCounts{Nodes: 2, Edges: 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			report := finalOracleReport{RequiredAssertions: options, LiveChecks: []finalOracleLiveCheck{{ActorID: "writer-0", Expected: graphCounts{Nodes: 2, Edges: 1}, Actual: tc.actual, OK: true}}}
			evaluateFinalOracleAssertions(&report, resources, true)
			if report.AssertionsOK != tc.ok {
				t.Fatalf("AssertionsOK=%t errors=%v, want %t", report.AssertionsOK, report.AssertionErrors, tc.ok)
			}
		})
	}
}

func TestDisabledRunRecorderRejectsLateActorPersistence(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemoryStore()
	if err := st.CreateRun(ctx, store.Run{ID: "late-recorder", ScenarioName: "test", Status: "running"}, nil, nil); err != nil {
		t.Fatal(err)
	}
	sink, err := artifacts.NewSink(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	recorder := &runRecorder{store: st, sink: sink.Scoped(), runID: "late-recorder"}
	recorder.Disable()
	event := actors.ActorEvent{Type: "graph-transaction-acknowledged", ActorID: "writer-0", Transaction: oracle.Transaction{Operations: []oracle.Operation{{Type: "createNode"}}}}
	if err := recorder.RecordActorEvent(ctx, event); err == nil {
		t.Fatal("disabled recorder accepted a late actor event")
	}
	if _, err := os.Stat(filepath.Join(sink.Root(), "events.jsonl")); !os.IsNotExist(err) {
		t.Fatalf("late actor artifact exists: %v", err)
	}
	details, err := st.GetRun(ctx, "late-recorder")
	if err != nil {
		t.Fatal(err)
	}
	if len(details.Events) != 0 || len(recorder.acknowledged) != 0 {
		t.Fatalf("late recorder mutation persisted: details=%+v acknowledged=%+v", details, recorder.acknowledged)
	}
}

func TestRunRecorderCountsUnresolvedGraphCommit(t *testing.T) {
	sink, err := artifacts.NewSink(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	recorder := &runRecorder{sink: sink, runID: "run-1"}
	event := actors.ActorEvent{Type: "graph-transaction-commit-unresolved", ActorID: "writer-0", Transaction: oracle.Transaction{ErrorClass: "unavailable", Operations: []oracle.Operation{
		{Type: oracle.OperationCreateNode},
		{Type: oracle.OperationCreateNode},
		{Type: oracle.OperationCreateEdge},
	}}}
	if err := recorder.RecordActorEvent(context.Background(), event); err != nil {
		t.Fatalf("RecordActorEvent() error=%v", err)
	}
	if recorder.unresolvedGraphCommits != 1 {
		t.Fatalf("unresolvedGraphCommits=%d, want 1", recorder.unresolvedGraphCommits)
	}
	if got := recorder.unresolvedByActor["writer-0"]; got != (graphCounts{Nodes: 2, Edges: 1}) {
		t.Fatalf("unresolvedByActor=%+v, want nodes=2 edges=1", got)
	}
}

func TestCrashWorkloadArtifactsExcludeOriginalOperationDetails(t *testing.T) {
	ctx := context.Background()
	st := store.NewMemoryStore()
	const runID = "crash-event-privacy"
	if err := st.CreateRun(ctx, store.Run{ID: runID, ScenarioName: "test", Status: "running"}, nil, nil); err != nil {
		t.Fatal(err)
	}
	// Do not register any fixture values with the sink redactor: the event
	// projection itself must keep identity and raw errors out of persistence.
	sink, err := artifacts.NewSink(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	r := &runRecorder{store: st, sink: sink, runID: runID, processCommitOutcomes: &actors.ProcessCommitOutcomeEvidence{}}
	const txID, key = "private-transaction-sentinel", "private-idempotency-sentinel"
	const nodeID, property = "private-node-sentinel", "private-property-sentinel"
	const detail, space = "private-rpc-detail-sentinel", "private-space-sentinel"
	tx := oracle.Transaction{ActorID: "writer-0", Sequence: 7, ErrorClass: "unavailable", Operations: []oracle.Operation{
		{Type: oracle.OperationCreateNode, NodeID: nodeID, Properties: map[string]any{"text": property}},
	}}
	payload := map[string]any{
		"transactionId": txID, "idempotencyKey": key, "error": detail + " " + txID,
		"spaceId": space, "class": "unavailable", "errorCategory": "unavailable", "failedAttempt": 1, "ok": false,
	}
	for _, eventType := range []string{"graph-transaction-commit-retry", "graph-transaction-commit-unresolved", "graph-transaction-failed", "graph-transaction-acknowledged", "graph-read-check", "actor-reauthentication-failed"} {
		event := actors.ActorEvent{Type: eventType, ActorID: tx.ActorID, Sequence: tx.Sequence, Payload: payload}
		switch eventType {
		case "graph-transaction-commit-unresolved", "graph-transaction-failed", "graph-transaction-acknowledged":
			event.Transaction = tx
			event.Transaction.Acknowledged = eventType == "graph-transaction-acknowledged"
		}
		if err := r.RecordActorEvent(ctx, event); err != nil {
			t.Fatal(err)
		}
		if eventType == "graph-transaction-commit-unresolved" {
			ref, ok := actors.ProcessCommitRefFromEvent(event)
			got := r.processAmbiguousWrites[ref]
			if !ok || len(got.Operations) != 1 || got.Operations[0].NodeID != nodeID || got.Operations[0].Properties["text"] != property {
				t.Fatal("recording removed the original in-memory reconciliation input")
			}
		}
	}
	check := func(name string, content []byte) {
		t.Helper()
		for _, value := range []string{txID, key, nodeID, property, detail, space} {
			if bytes.Contains(content, []byte(value)) {
				t.Errorf("%s retained an original operation detail (%s)", name, value)
			}
		}
		if !bytes.Contains(content, []byte(`"unavailable"`)) {
			t.Errorf("%s lost the failure class", name)
		}
	}
	for _, path := range []string{"events.jsonl", "actors/acknowledged-commits.jsonl", "actors/read-checks.jsonl"} {
		content, err := os.ReadFile(filepath.Join(sink.Root(), path))
		if err != nil {
			t.Fatal(err)
		}
		check(path, content)
	}
	details, err := st.GetRun(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	if len(details.Events) != 6 {
		t.Fatalf("stored %d events, want 6", len(details.Events))
	}
	for _, event := range details.Events {
		check(event.EventType, event.Payload)
	}
}

func TestFinalOracleAssertionsFailOnUnresolvedGraphCommit(t *testing.T) {
	resources := provision.ScenarioResources{Assignments: []provision.ActorAssignment{{ActorID: "writer-0", BehaviorType: "graph-transaction", SpaceID: "space", DomainID: "domain", DaemonAddr: "daemon"}}}
	report := finalOracleReport{
		RequiredAssertions:     finalOracleAssertionOptions{RequireConvergedCounts: true, RequireNoUnresolvedGraphCommits: true},
		UnresolvedGraphCommits: 1,
		LiveChecks:             []finalOracleLiveCheck{{ActorID: "writer-0", Expected: graphCounts{Nodes: 2, Edges: 1}, Actual: graphCounts{Nodes: 2, Edges: 1}, OK: true}},
	}
	evaluateFinalOracleAssertions(&report, resources, true)
	if report.AssertionsOK || !strings.Contains(strings.Join(report.AssertionErrors, " "), "unresolved graph commits=1") {
		t.Fatalf("report=%+v, want unresolved commit failure", report)
	}
}

func TestFinalOracleAssertionsAllowPossiblyCommittedGraphTransaction(t *testing.T) {
	resources := provision.ScenarioResources{Assignments: []provision.ActorAssignment{{ActorID: "writer-0", BehaviorType: "graph-transaction", SpaceID: "space", DomainID: "domain", DaemonAddr: "daemon"}}}
	report := finalOracleReport{
		RequiredAssertions: finalOracleAssertionOptions{RequireConvergedCounts: true, RequireNoAcknowledgedGraphTransactionLoss: true},
		LiveChecks: []finalOracleLiveCheck{{
			ActorID:            "writer-0",
			Expected:           graphCounts{Nodes: 2, Edges: 1},
			PossibleUnresolved: graphCounts{Nodes: 2, Edges: 1},
			Actual:             graphCounts{Nodes: 4, Edges: 2},
			OK:                 true,
		}},
	}
	evaluateFinalOracleAssertions(&report, resources, true)
	if !report.AssertionsOK {
		t.Fatalf("report=%+v, want possibly committed transaction accepted", report)
	}
}

func TestFinalOracleAssertionsRejectCountsBeyondPossiblyCommittedGraphTransaction(t *testing.T) {
	resources := provision.ScenarioResources{Assignments: []provision.ActorAssignment{{ActorID: "writer-0", BehaviorType: "graph-transaction", SpaceID: "space", DomainID: "domain", DaemonAddr: "daemon"}}}
	report := finalOracleReport{
		RequiredAssertions: finalOracleAssertionOptions{RequireConvergedCounts: true},
		LiveChecks: []finalOracleLiveCheck{{
			ActorID:            "writer-0",
			Expected:           graphCounts{Nodes: 2, Edges: 1},
			PossibleUnresolved: graphCounts{Nodes: 2, Edges: 1},
			Actual:             graphCounts{Nodes: 5, Edges: 2},
			OK:                 false,
		}},
	}
	evaluateFinalOracleAssertions(&report, resources, true)
	if report.AssertionsOK || len(report.AssertionErrors) == 0 {
		t.Fatalf("report=%+v, want out-of-range count failure", report)
	}
}

func TestFinalOracleAssertionsFailWithoutGraphChecks(t *testing.T) {
	report := finalOracleReport{RequiredAssertions: finalOracleAssertionOptions{RequireConvergedCounts: true}}
	evaluateFinalOracleAssertions(&report, provision.ScenarioResources{}, true)
	if report.AssertionsOK || len(report.AssertionErrors) == 0 {
		t.Fatalf("report=%+v, want missing-check failure", report)
	}
}

func TestFinalOracleAssertionsSkipDryRunLiveChecks(t *testing.T) {
	report := finalOracleReport{RequiredAssertions: finalOracleAssertionOptions{RequireConvergedCounts: true}}
	evaluateFinalOracleAssertions(&report, provision.ScenarioResources{}, false)
	if !report.AssertionsOK || !report.AssertionsSkipped {
		t.Fatalf("report=%+v, want skipped successful dry-run assertions", report)
	}
}

func TestPhaseOracleProgressRequiresAcknowledgedWriteAndSuccessfulRead(t *testing.T) {
	assertions := map[string]any{"requireWorkloadProgress": true}
	before := phaseOracleSnapshot{AcknowledgedTransactions: 4, SuccessfulReads: 7}
	if err := assertPhaseOracleProgress(assertions, before, phaseOracleSnapshot{AcknowledgedTransactions: 5, SuccessfulReads: 8}, true); err != nil {
		t.Fatalf("assertPhaseOracleProgress() error=%v", err)
	}
	for _, after := range []phaseOracleSnapshot{{AcknowledgedTransactions: 4, SuccessfulReads: 8}, {AcknowledgedTransactions: 5, SuccessfulReads: 7}, {AcknowledgedTransactions: 4, SuccessfulReads: 7}} {
		if err := assertPhaseOracleProgress(assertions, before, after, true); err == nil {
			t.Fatalf("assertPhaseOracleProgress(%+v) error=nil", after)
		}
	}
	if err := assertPhaseOracleProgress(assertions, before, before, false); err != nil {
		t.Fatalf("dry-run progress assertion error=%v", err)
	}
}

func noOpScenarioProvision(context.Context, *provision.ScenarioResources, provision.Options) error {
	return nil
}

func snapshotArtifactFiles(t *testing.T, root string) map[string]string {
	t.Helper()
	files := map[string]string{}
	if err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		files[relative] = string(content)
		return nil
	}); err != nil {
		t.Fatalf("snapshot artifacts: %v", err)
	}
	return files
}

func mapsEqual(left, right map[string]string) bool {
	if len(left) != len(right) {
		return false
	}
	for key, value := range left {
		if right[key] != value {
			return false
		}
	}
	return true
}

func resolveFixtureScenario(t *testing.T, name string) spec.ResolvedScenario {
	t.Helper()
	path := filepath.Join("..", "..", "..", "tests", "reliability", "scenarios", name)
	scenario, err := catalog.ResolveScenarioFile(path, catalog.ResolveOptions{})
	if err != nil {
		t.Fatalf("ResolveScenarioFile() error=%v", err)
	}
	return scenario
}

type failingActor struct{}

func (failingActor) Start(context.Context) error                     { return errors.New("boom") }
func (failingActor) UpdateRate(context.Context, spec.RateSpec) error { return nil }
func (failingActor) Stop(context.Context) error                      { return nil }

type failurePathActor struct {
	startErr  error
	updateErr error
	stopCalls int
}

func (a *failurePathActor) Start(context.Context) error { return a.startErr }
func (a *failurePathActor) UpdateRate(context.Context, spec.RateSpec) error {
	return a.updateErr
}
func (a *failurePathActor) Stop(context.Context) error {
	a.stopCalls++
	return nil
}

type nonCooperativeStopActor struct {
	release <-chan struct{}
}

func (nonCooperativeStopActor) Start(context.Context) error                     { return nil }
func (nonCooperativeStopActor) UpdateRate(context.Context, spec.RateSpec) error { return nil }
func (a nonCooperativeStopActor) Stop(context.Context) error {
	<-a.release
	return nil
}

type recordingPortForwardSession struct {
	stop func()
}

func (s *recordingPortForwardSession) Stop(context.Context) error {
	if s.stop != nil {
		s.stop()
	}
	return nil
}
func (*recordingPortForwardSession) SnapshotEndpoint(string) (env.EndpointForwardSnapshot, bool) {
	return env.EndpointForwardSnapshot{}, false
}
func (*recordingPortForwardSession) SnapshotEndpoints() []env.EndpointForwardSnapshot { return nil }
func (*recordingPortForwardSession) RefreshAndAwaitEndpoint(context.Context, string, uint64) (env.EndpointRecoveryEvidence, error) {
	return env.EndpointRecoveryEvidence{}, errors.New("endpoint recovery is unavailable")
}

type nonCooperativePortForwardSession struct {
	release <-chan struct{}
}

func (s *nonCooperativePortForwardSession) Stop(context.Context) error {
	<-s.release
	return nil
}
func (*nonCooperativePortForwardSession) SnapshotEndpoint(string) (env.EndpointForwardSnapshot, bool) {
	return env.EndpointForwardSnapshot{}, false
}
func (*nonCooperativePortForwardSession) SnapshotEndpoints() []env.EndpointForwardSnapshot {
	return nil
}
func (*nonCooperativePortForwardSession) RefreshAndAwaitEndpoint(context.Context, string, uint64) (env.EndpointRecoveryEvidence, error) {
	return env.EndpointRecoveryEvidence{}, errors.New("endpoint recovery is unavailable")
}

type clusterAssertionDriver struct {
	recordingDriver
	clusterIDs     []string
	healthStatuses []string
	healthCalls    int
}

type stageStartPersistenceFailureDriver struct {
	recordingDriver
}

func (d *stageStartPersistenceFailureDriver) CaptureState(ctx context.Context, environment env.Environment, sink *artifacts.Sink) error {
	if err := d.recordingDriver.CaptureState(ctx, environment, sink); err != nil {
		return err
	}
	if d.captured == 1 {
		return os.MkdirAll(filepath.Join(sink.Root(), "environment", "finalization-stages.json"), 0o700)
	}
	return nil
}

type blockingFinalAssertionDriver struct {
	recordingDriver
}

func (d *blockingFinalAssertionDriver) Exec(ctx context.Context, _ env.Environment, _ env.NodeRef, _ env.ExecRequest) (env.ExecResult, error) {
	<-ctx.Done()
	return env.ExecResult{}, ctx.Err()
}

type lateFinalAssertionDriver struct {
	recordingDriver
	release <-chan struct{}
	done    chan struct{}
	calls   int
}

func (d *lateFinalAssertionDriver) Exec(_ context.Context, _ env.Environment, _ env.NodeRef, req env.ExecRequest) (env.ExecResult, error) {
	<-d.release
	d.calls++
	for _, part := range req.Command {
		if part == "status" {
			return env.ExecResult{Stdout: `{"cluster":{"cluster_id":"cluster-a","cluster_name":"test","mode":"clustered"},"node":{"node_id":"node","state":"clustered","admitted":true},"peers":[{}]}`}, nil
		}
		if part == "health" {
			if d.calls == 2 {
				close(d.done)
			}
			return env.ExecResult{Stdout: `{"status":"healthy","active_members":1,"pending_members":0,"unreachable_peers":0,"warnings":[]}`}, nil
		}
	}
	return env.ExecResult{}, nil
}

func (d *clusterAssertionDriver) Exec(_ context.Context, _ env.Environment, node env.NodeRef, req env.ExecRequest) (env.ExecResult, error) {
	clusterID := "cluster-a"
	if node.Ordinal >= 0 && node.Ordinal < len(d.clusterIDs) && d.clusterIDs[node.Ordinal] != "" {
		clusterID = d.clusterIDs[node.Ordinal]
	}
	for _, part := range req.Command {
		if part == "status" {
			return env.ExecResult{Stdout: `{"cluster":{"cluster_id":"` + clusterID + `","cluster_name":"test","mode":"clustered"},"node":{"node_id":"node","state":"clustered","admitted":true},"peers":[{},{}]}`}, nil
		}
		if part == "health" {
			status := "healthy"
			if d.healthCalls < len(d.healthStatuses) && d.healthStatuses[d.healthCalls] != "" {
				status = d.healthStatuses[d.healthCalls]
			}
			d.healthCalls++
			warnings := `[]`
			if status != "healthy" {
				warnings = `["raft groups without leaders: space-partition-4"]`
			}
			return env.ExecResult{Stdout: `{"status":"` + status + `","active_members":2,"pending_members":0,"unreachable_peers":0,"warnings":` + warnings + `}`}, nil
		}
	}
	return env.ExecResult{}, nil
}

func TestRecorderSanitizesDatabasePayloadsBeforePersistence(t *testing.T) {
	const secret = "opaque-database-secret"
	ctx := context.Background()
	st := store.NewMemoryStore()
	if err := st.CreateRun(ctx, store.Run{ID: "sanitized", ScenarioName: "test", Status: "running"}, nil, nil); err != nil {
		t.Fatal(err)
	}
	sink, err := artifacts.NewSanitizedSink(t.TempDir(), provider.NewRedactor([]string{secret}))
	if err != nil {
		t.Fatal(err)
	}
	if err := appendEvent(ctx, st, sink, "sanitized", artifacts.EventNow("test", "phase", "actor", map[string]any{"password": "visible", "note": secret, secret: "safe-key-value"})); err != nil {
		t.Fatal(err)
	}
	if err := appendMetric(ctx, st, sink, "sanitized", "test", 1, map[string]any{"authorization": "Bearer abcdefghijklmnop", "note": secret}); err != nil {
		t.Fatal(err)
	}
	details, err := st.GetRun(ctx, "sanitized")
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(details)
	for _, prohibited := range []string{secret, "visible", "abcdefghijklmnop"} {
		if strings.Contains(string(raw), prohibited) {
			t.Fatalf("database details leaked %q: %s", prohibited, raw)
		}
	}
}

func TestFinalizeRedactsReturnedErrors(t *testing.T) {
	const secret = "opaque-error-secret"
	sink, err := artifacts.NewSanitizedSink(t.TempDir(), provider.NewRedactor([]string{secret}))
	if err != nil {
		t.Fatal(err)
	}
	_, err = finalize(context.Background(), nil, sink, Result{RunID: "redacted-error", ScenarioName: "test"}, RunFailed, errors.New("provider failure: "+secret))
	if err == nil || strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), provider.Redacted) {
		t.Fatalf("finalize() error = %v", err)
	}
}

func TestFinalizeQuarantinesUnscannableArtifactRoot(t *testing.T) {
	sink, err := artifacts.NewSanitizedSink(t.TempDir(), provider.NewRedactor(nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), filepath.Join(sink.Root(), "unsafe-link")); err != nil {
		t.Fatal(err)
	}
	result, err := finalize(context.Background(), nil, sink, Result{RunID: "unscannable", ScenarioName: "test"}, RunPassed, nil)
	if err == nil || !strings.Contains(err.Error(), "redaction scan failed") || result.Status != RunFailed {
		t.Fatalf("result=%#v error=%v", result, err)
	}
	if _, err := os.Lstat(filepath.Join(sink.Root(), "unsafe-link")); !os.IsNotExist(err) {
		t.Fatalf("unsafe symlink survived quarantine: %v", err)
	}
	if _, err := os.Stat(filepath.Join(sink.Root(), "redaction-scan.json")); err != nil {
		t.Fatalf("redaction report missing after quarantine: %v", err)
	}
}

func TestFinalizeFailsGateWhenArtifactBypassesRedaction(t *testing.T) {
	const secret = "opaque-finalize-secret"
	sink, err := artifacts.NewSanitizedSink(t.TempDir(), provider.NewRedactor([]string{secret}))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sink.Root(), "bypass.log"), []byte(secret), 0o600); err != nil {
		t.Fatal(err)
	}
	result, err := finalize(context.Background(), nil, sink, Result{RunID: "redaction-gate", ScenarioName: "test"}, RunPassed, nil)
	if err == nil || !strings.Contains(err.Error(), "redaction scan found") {
		t.Fatalf("finalize() error = %v", err)
	}
	if result.Status != RunFailed {
		t.Fatalf("status = %q", result.Status)
	}
	report, readErr := os.ReadFile(filepath.Join(sink.Root(), "redaction-scan.json"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	if strings.Contains(string(report), secret) {
		t.Fatalf("scan report leaked secret: %s", report)
	}
	quarantined, readErr := os.ReadFile(filepath.Join(sink.Root(), "bypass.log"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	if strings.Contains(string(quarantined), secret) {
		t.Fatalf("quarantined artifact retained secret: %s", quarantined)
	}
}

type composeReadinessFailureRunner struct {
	commands []string
}

func (r *composeReadinessFailureRunner) Run(_ context.Context, name string, args ...string) (executil.Result, error) {
	cmd := executil.ShellCommand(name, args...)
	r.commands = append(r.commands, cmd)
	if strings.Contains(cmd, " compose ") && strings.HasSuffix(cmd, " ps") {
		return executil.Result{Command: cmd}, errors.New("unsafe compose readiness detail")
	}
	if name == "docker" && len(args) > 0 {
		switch args[0] {
		case "ps", "network", "volume":
			return executil.Result{Command: cmd}, nil
		}
	}
	if strings.Contains(cmd, " images --format json ") {
		return executil.Result{Command: cmd, Stdout: `[{"ID":"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]`}, nil
	}
	return executil.Result{Command: cmd, Stdout: "ok\n"}, nil
}

type recordingDriver struct {
	deleted                  bool
	deleteCalls              int
	deleteFailures           int
	verifiedDeleted          bool
	unsupportedVerification  bool
	waitErr                  error
	captureErr               error
	captureFailures          int
	captured                 int
	omitEndpoints            bool
	environmentDriver        string
	providerEmulator         bool
	providerObservations     string
	providerObservationErr   error
	providerObservationCalls int
	order                    []string
	createdScenario          spec.ResolvedScenario
	preflightEnvironmentSpec spec.EnvironmentSpec
	createdEnvironmentSpec   spec.EnvironmentSpec
}

func (d *recordingDriver) Name() string { return "test" }
func (d *recordingDriver) Capabilities() env.CapabilitySet {
	return env.NewCapabilitySet(env.CapabilityArtifacts, env.CapabilityPerNodeEndpoints)
}
func (d *recordingDriver) Validate(spec.EnvironmentSpec) error { return nil }
func (d *recordingDriver) Preflight(_ context.Context, environmentSpec spec.EnvironmentSpec) error {
	d.preflightEnvironmentSpec = environmentSpec
	return nil
}
func (d *recordingDriver) Create(_ context.Context, scenario spec.ResolvedScenario, environmentSpec spec.EnvironmentSpec) (env.Environment, error) {
	d.createdScenario = scenario
	d.createdEnvironmentSpec = environmentSpec
	metadata := map[string]string{"nodeCount": "1"}
	if d.providerEmulator {
		metadata["providerEmulator"] = "true"
	}
	driverName := d.environmentDriver
	if driverName == "" {
		driverName = "test"
	}
	return env.Environment{Name: scenario.Metadata.Name, Driver: driverName, Namespace: "test", Metadata: metadata}, nil
}
func (d *recordingDriver) WaitReady(context.Context, env.Environment) error { return d.waitErr }
func (d *recordingDriver) Nodes(context.Context, env.Environment) ([]env.Node, error) {
	return []env.Node{{Name: "myceld-0", Ordinal: 0, Resource: "test/myceld-0"}}, nil
}
func (d *recordingDriver) Endpoints(context.Context, env.Environment) ([]env.Endpoint, error) {
	if d.omitEndpoints {
		return nil, nil
	}
	return []env.Endpoint{{NodeName: "myceld-0", DaemonAddr: "127.0.0.1:19091", LocalAddress: "127.0.0.1", LocalPort: 19091, RemotePort: 9091}}, nil
}
func (d *recordingDriver) Exec(context.Context, env.Environment, env.NodeRef, env.ExecRequest) (env.ExecResult, error) {
	return env.ExecResult{}, nil
}
func (d *recordingDriver) RestartNode(context.Context, env.Environment, env.NodeRef) error {
	return nil
}
func (d *recordingDriver) RollingRestart(context.Context, env.Environment) error { return nil }
func (d *recordingDriver) Delete(context.Context, env.Environment) error {
	d.order = append(d.order, "delete")
	d.deleteCalls++
	if d.deleteCalls <= d.deleteFailures {
		return errors.New("unsafe delete detail")
	}
	d.deleted = true
	return nil
}
func (d *recordingDriver) VerifyDeleted(context.Context, env.Environment) (env.DeletionVerification, error) {
	d.verifiedDeleted = true
	if d.unsupportedVerification {
		return env.DeletionVerification{}, nil
	}
	return env.DeletionVerification{Supported: true, Completed: true}, nil
}
func (d *recordingDriver) CaptureState(_ context.Context, environment env.Environment, sink *artifacts.Sink) error {
	d.captured++
	if _, err := sink.WriteJSON("environment/capture-attempt.json", map[string]any{"attempt": d.captured}); err != nil {
		return err
	}
	if d.captureErr != nil && (d.captureFailures == 0 || d.captured <= d.captureFailures) {
		return d.captureErr
	}
	_, err := sink.WriteJSON("environment/state.json", environment)
	return err
}
func (d *recordingDriver) ProviderEmulatorObservations(context.Context, env.Environment) (env.ExecResult, error) {
	d.order = append(d.order, "capture")
	d.providerObservationCalls++
	return env.ExecResult{Stdout: d.providerObservations}, d.providerObservationErr
}

func TestLiveSemanticScenarioRequiresImmutableBuildProvenance(t *testing.T) {
	scenario := spec.ResolvedScenario{Semantic: &spec.SemanticScenarioSpec{}, ProviderProfile: &provider.ResolvedProfile{Profile: provider.Profile{Mode: provider.ModeLive}}}
	if !liveSemanticScenario(scenario) || !requiresImmutableBuildProvenance(scenario) {
		t.Fatal("live semantic scenario did not require immutable build provenance")
	}
}

func TestGraphCommitRestartQualificationRequiresImmutableInputs(t *testing.T) {
	scenario := resolveFixtureScenario(t, "k3d-graph-commit-restart-qualification")
	if !graphCommitRestartQualificationScenario(scenario) || !requiresImmutableBuildProvenance(scenario) {
		t.Fatal("graph commit restart qualification did not require immutable build provenance")
	}
	final, _ := scenario.Assertions["final"].(map[string]any)
	if final["requireNoUnresolvedGraphCommits"] != true {
		t.Fatalf("final assertions=%v, want requireNoUnresolvedGraphCommits=true", final)
	}
	progressPhases := map[string]bool{}
	for _, phase := range scenario.Phases {
		if phase.Assertions["requireWorkloadProgress"] == true {
			progressPhases[phase.Name] = true
		}
	}
	if !progressPhases["bootstrap-and-write"] || !progressPhases["post-restart-validation"] || len(progressPhases) != 2 {
		t.Fatalf("workload-progress phases=%v, want baseline and post-restart only", progressPhases)
	}
	if env.IsDigestPinnedImageReference(scenario.Cluster.Image) {
		t.Fatalf("default qualification image %q unexpectedly immutable; real runs must supply --image", scenario.Cluster.Image)
	}
	if !env.IsDigestPinnedImageReference("docker.io/myceldb/mycel@sha256:" + strings.Repeat("a", 64)) {
		t.Fatal("valid named digest reference rejected")
	}
}
