package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/actors"
	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/catalog"
	"github.com/MycelDB/mycel-lab/internal/reliability/deploy"
	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/events"
	"github.com/MycelDB/mycel-lab/internal/reliability/oracle"
	"github.com/MycelDB/mycel-lab/internal/reliability/provider"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	"github.com/MycelDB/mycel-lab/internal/reliability/releasebundle"
	"github.com/MycelDB/mycel-lab/internal/reliability/report"
	"github.com/MycelDB/mycel-lab/internal/reliability/semanticbench"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
	"github.com/MycelDB/mycel-lab/internal/reliability/store"
	mycel "github.com/myceldb/mycel-go-sdk"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
)

type PhaseStatus string

const (
	PhasePending PhaseStatus = "pending"
	PhaseRunning PhaseStatus = "running"
	PhasePassed  PhaseStatus = "passed"
	PhaseFailed  PhaseStatus = "failed"
	PhaseAborted PhaseStatus = "aborted"
)

type RunStatus string

const (
	RunRunning RunStatus = "running"
	RunPassed  RunStatus = "passed"
	RunFailed  RunStatus = "failed"
	RunAborted RunStatus = "aborted"
)

type PhaseState struct {
	Name       string        `json:"name"`
	Status     PhaseStatus   `json:"status"`
	Duration   time.Duration `json:"duration"`
	StartedAt  time.Time     `json:"startedAt,omitempty"`
	FinishedAt time.Time     `json:"finishedAt,omitempty"`
}

type harnessBuildIdentity struct {
	BuildInfoAvailable bool              `json:"buildInfoAvailable"`
	ExecutableSHA256   string            `json:"executableSHA256,omitempty"`
	GoVersion          string            `json:"goVersion,omitempty"`
	ModulePath         string            `json:"modulePath,omitempty"`
	ModuleVersion      string            `json:"moduleVersion,omitempty"`
	ModuleSum          string            `json:"moduleSum,omitempty"`
	VCS                map[string]string `json:"vcs,omitempty"`
}

type Result struct {
	RunID           string                   `json:"runId"`
	ScenarioName    string                   `json:"scenarioName"`
	Status          RunStatus                `json:"status"`
	DryRun          bool                     `json:"dryRun"`
	StartedAt       time.Time                `json:"startedAt"`
	FinishedAt      time.Time                `json:"finishedAt"`
	ArtifactRoot    string                   `json:"artifactRoot"`
	Phases          []PhaseState             `json:"phases"`
	ProviderBudget  *provider.BudgetSnapshot `json:"providerBudget,omitempty"`
	FailureCategory string                   `json:"failureCategory,omitempty"`
}

type Options struct {
	DryRun                       bool
	ArtifactRoot                 string
	Store                        store.Store
	ScenarioVersion              int
	ConfirmDestructive           bool
	KeepEnvironmentOnFailure     bool
	ConsoleEndpoints             bool
	ConsolePortBase              int
	EnvironmentOverride          *spec.EnvironmentSpec
	ImageOverride                string
	ProviderProfileOverride      string
	ProviderManifest             provider.CapabilityManifest
	ProfileDirs                  []string
	ProgressWriter               io.Writer
	ReleaseBundle                *releasebundle.Bundle
	ScenarioSourcePath           string
	SuiteSourcePath              string
	EnvironmentDriver            env.EnvironmentDriver
	EventRuntime                 events.Runtime
	ActorFactory                 actors.Factory
	harnessBuildIdentityOverride *harnessBuildIdentity
	releaseHarnessOverride       *releasebundle.HarnessIdentity
	releaseImageInspector        releasebundle.ImageInspector
	releaseToolRunner            releasebundle.ToolRunner
	releaseCandidateGate         bool
	finalizationTimeoutsOverride *finalizationTimeouts
	consolePortForwardStarter    consolePortForwardStarter
	scenarioProvision            func(context.Context, *provision.ScenarioResources, provision.Options) error
	scenarioCleanup              func(context.Context, *provision.ScenarioResources, provision.Options) error
}

type consolePortForwardSession interface {
	env.EndpointRecovery
	Stop(context.Context) error
}

type consolePortForwardStarter func(context.Context, env.Environment, []env.ConsoleEndpoint) (consolePortForwardSession, error)

type finalizationTimeouts struct {
	SensitiveHostCleanup time.Duration
	ActorStop            time.Duration
	ProviderObservation  time.Duration
	ClusterAssertions    time.Duration
	FinalOracle          time.Duration
	PortForwardStop      time.Duration
	ScenarioCleanup      time.Duration
	EnvironmentDelete    time.Duration
	DeletionVerification time.Duration
}

type finalizationStageRun struct {
	Launched  bool
	Completed bool
}

type finalizationStageEvidence struct {
	Name          string    `json:"name"`
	Status        string    `json:"status"`
	Timeout       string    `json:"timeout"`
	StartedAt     time.Time `json:"startedAt"`
	FinishedAt    time.Time `json:"finishedAt,omitempty"`
	ErrorCategory string    `json:"errorCategory,omitempty"`
}

func resolvedFinalizationTimeouts(override *finalizationTimeouts) finalizationTimeouts {
	resolved := finalizationTimeouts{
		SensitiveHostCleanup: 60 * time.Second,
		ActorStop:            45 * time.Second,
		ProviderObservation:  30 * time.Second,
		ClusterAssertions:    90 * time.Second,
		FinalOracle:          60 * time.Second,
		PortForwardStop:      15 * time.Second,
		ScenarioCleanup:      60 * time.Second,
		EnvironmentDelete:    60 * time.Second,
		DeletionVerification: 30 * time.Second,
	}
	if override == nil {
		return resolved
	}
	if override.SensitiveHostCleanup > 0 {
		resolved.SensitiveHostCleanup = override.SensitiveHostCleanup
	}
	if override.ActorStop > 0 {
		resolved.ActorStop = override.ActorStop
	}
	if override.ProviderObservation > 0 {
		resolved.ProviderObservation = override.ProviderObservation
	}
	if override.ClusterAssertions > 0 {
		resolved.ClusterAssertions = override.ClusterAssertions
	}
	if override.FinalOracle > 0 {
		resolved.FinalOracle = override.FinalOracle
	}
	if override.PortForwardStop > 0 {
		resolved.PortForwardStop = override.PortForwardStop
	}
	if override.ScenarioCleanup > 0 {
		resolved.ScenarioCleanup = override.ScenarioCleanup
	}
	if override.EnvironmentDelete > 0 {
		resolved.EnvironmentDelete = override.EnvironmentDelete
	}
	if override.DeletionVerification > 0 {
		resolved.DeletionVerification = override.DeletionVerification
	}
	return resolved
}

type SuiteResult struct {
	SuiteName string   `json:"suiteName"`
	DryRun    bool     `json:"dryRun"`
	Results   []Result `json:"results"`
}

func ValidTransition(from, to PhaseStatus) bool {
	switch from {
	case PhasePending:
		return to == PhaseRunning || to == PhaseAborted
	case PhaseRunning:
		return to == PhasePassed || to == PhaseFailed || to == PhaseAborted
	case PhasePassed, PhaseFailed, PhaseAborted:
		return false
	default:
		return false
	}
}

func Transition(phase *PhaseState, to PhaseStatus, now time.Time) error {
	if !ValidTransition(phase.Status, to) {
		return fmt.Errorf("invalid phase transition %s -> %s", phase.Status, to)
	}
	phase.Status = to
	if to == PhaseRunning {
		phase.StartedAt = now
	}
	if to == PhasePassed || to == PhaseFailed || to == PhaseAborted {
		phase.FinishedAt = now
	}
	return nil
}

func RunScenario(ctx context.Context, scenario spec.ResolvedScenario, opts Options) (Result, error) {
	parentCtx := ctx
	started := time.Now().UTC()
	runID := fmt.Sprintf("%s-%s", safeName(scenario.Metadata.Name), started.Format("20060102-150405"))
	secretValues := []string{provision.DefaultAdminPassword}
	if scenario.ProviderProfile != nil {
		secretValues = append(secretValues, scenario.ProviderProfile.RuntimeSecretValues()...)
	}
	redactor := provider.NewRedactor(secretValues)
	sink, err := artifacts.NewSanitizedSink(artifacts.RunRoot(opts.ArtifactRoot, runID), redactor)
	if err != nil {
		return Result{}, err
	}
	result := Result{RunID: runID, ScenarioName: scenario.Metadata.Name, Status: RunRunning, DryRun: opts.DryRun, StartedAt: started, ArtifactRoot: sink.Root()}
	for _, phase := range scenario.Phases {
		result.Phases = append(result.Phases, PhaseState{Name: phase.Name, Status: PhasePending, Duration: phase.Duration.Duration})
	}
	if opts.ReleaseBundle == nil && !opts.DryRun && (opts.releaseCandidateGate || hermeticCandidateScenario(scenario.Metadata.Name)) {
		return finalize(parentCtx, opts.Store, sink, result, RunFailed, errors.New("destructive release-candidate suite requires a hermetic release execution bundle before provisioning"))
	}
	var boundDaemonImage *releasebundle.ImageIdentity
	if opts.ReleaseBundle != nil {
		if scenario.Environment.Driver == spec.ProcessEnvironmentDriver {
			return finalize(parentCtx, opts.Store, sink, result, RunFailed, errors.New("process is not supported for release bundles"))
		}
		if err := rejectIndependentReleaseOverrides(opts); err != nil {
			return finalize(parentCtx, opts.Store, sink, result, RunFailed, err)
		}
		boundDaemonImage, err = clusterGateDaemonImage(opts.ReleaseBundle, scenario.Metadata.Name)
		if err != nil {
			return finalize(parentCtx, opts.Store, sink, result, RunFailed, err)
		}
		binding, ok := opts.ReleaseBundle.Binding(scenario.Metadata.Name)
		if !ok {
			return finalize(parentCtx, opts.Store, sink, result, RunFailed, fmt.Errorf("scenario %q is not bound by release execution bundle %q", scenario.Metadata.Name, opts.ReleaseBundle.Path()))
		}
		if scenario.ProviderProfile != nil && !opts.ReleaseBundle.BindsFileDigest("provider-profile", scenario.ProviderProfile.SourceSHA256) {
			return finalize(parentCtx, opts.Store, sink, result, RunFailed, errors.New("resolved provider profile is not bound by the release execution bundle"))
		}
		resolvedDigest, err := resolvedScenarioSHA256(scenario)
		if err != nil {
			return finalize(parentCtx, opts.Store, sink, result, RunFailed, err)
		}
		if scenario.ProviderProfile != nil && scenario.ProviderProfile.Profile.Mode == provider.ModeEmulator && binding.ProviderEmulatorImage == "" {
			return finalize(parentCtx, opts.Store, sink, result, RunFailed, errors.New("emulator-backed scenario requires a provider emulator identity in the release execution bundle"))
		}
		outerCtx, outerCancel := context.WithTimeout(ctx, binding.OuterTimeout)
		defer outerCancel()
		ctx = outerCtx
		harness := currentReleaseHarnessIdentity(ctx, opts.ReleaseBundle)
		if opts.releaseHarnessOverride != nil {
			harness = *opts.releaseHarnessOverride
		}
		preflight, preflightErr := opts.ReleaseBundle.Preflight(ctx, harness, opts.releaseImageInspector, opts.releaseToolRunner)
		if _, err := sink.WriteJSON("release/execution-bundle-preflight.json", preflight); err != nil {
			return finalize(parentCtx, opts.Store, sink, result, RunFailed, err)
		}
		if raw, err := opts.ReleaseBundle.MarshalEvidence(); err != nil {
			return finalize(parentCtx, opts.Store, sink, result, RunFailed, err)
		} else if _, err := sink.WriteText("release/execution-bundle.json", string(raw)); err != nil {
			return finalize(parentCtx, opts.Store, sink, result, RunFailed, err)
		}
		if preflightErr != nil {
			return finalize(parentCtx, opts.Store, sink, result, RunFailed, preflightErr)
		}
		restoreTools, activateErr := opts.ReleaseBundle.ActivateVerifiedTools()
		if activateErr != nil {
			return finalize(parentCtx, opts.Store, sink, result, RunFailed, activateErr)
		}
		defer restoreTools()
		opts.finalizationTimeoutsOverride = &finalizationTimeouts{
			SensitiveHostCleanup: binding.Finalization.SensitiveHostCleanup, ActorStop: binding.Finalization.ActorStop,
			ProviderObservation: binding.Finalization.ProviderObservation, ClusterAssertions: binding.Finalization.ClusterAssertions,
			FinalOracle: binding.Finalization.FinalOracle, PortForwardStop: binding.Finalization.PortForwardStop,
			ScenarioCleanup: binding.Finalization.ScenarioCleanup, EnvironmentDelete: binding.Finalization.EnvironmentDelete,
			DeletionVerification: binding.Finalization.DeletionVerification,
		}
		opts.ScenarioSourcePath, err = opts.ReleaseBundle.ScenarioFilePath(binding)
		if err != nil {
			return finalize(parentCtx, opts.Store, sink, result, RunFailed, err)
		}
		if binding.SuitePath != "" {
			opts.SuiteSourcePath, err = opts.ReleaseBundle.SuiteFilePath(binding)
			if err != nil {
				return finalize(parentCtx, opts.Store, sink, result, RunFailed, err)
			}
		}
		scenario.Environment.Driver = binding.Environment.Driver
		scenario.Environment.Namespace = binding.Environment.Namespace
		scenario.Environment.KeepOnFailure = binding.Environment.KeepOnFailure
		scenario.Environment.Options = cloneStringAnyMap(binding.Environment.Options)
		if scenario.Environment.Options == nil {
			scenario.Environment.Options = map[string]any{}
		}
		for _, runtimeFile := range binding.Environment.RuntimeFiles {
			path, pathErr := opts.ReleaseBundle.RuntimeFilePath(runtimeFile)
			if pathErr != nil {
				return finalize(parentCtx, opts.Store, sink, result, RunFailed, pathErr)
			}
			if runtimeFile.Option == "composeFiles" {
				paths, _ := scenario.Environment.Options[runtimeFile.Option].([]string)
				scenario.Environment.Options[runtimeFile.Option] = append(paths, path)
			} else {
				scenario.Environment.Options[runtimeFile.Option] = path
			}
		}
		scenario.Cluster.Image = binding.DaemonImage
		if strings.EqualFold(binding.Environment.Driver, "compose") {
			scenario.Environment.Options["imageOverride"] = binding.DaemonImage
		}
		if binding.ProviderEmulatorImage != "" {
			if scenario.Environment.Options == nil {
				scenario.Environment.Options = map[string]any{}
			}
			scenario.Environment.Options["providerEmulatorImage"] = opts.ReleaseBundle.ProviderEmulatorRuntimeReference()
		}
		requiredTools := releaseRequiredTools(binding.Environment.Driver)
		if err := opts.ReleaseBundle.ValidateScenario(scenario.Metadata.Name, opts.ScenarioSourcePath, opts.SuiteSourcePath, resolvedDigest, scenario.Cluster.Image, binding.ProviderEmulatorImage, requiredTools); err != nil {
			return finalize(parentCtx, opts.Store, sink, result, RunFailed, err)
		}
	}
	var budgetLedger *provider.Ledger
	budgetCancel := func() {}
	if scenario.ProviderProfile != nil {
		budgetLedger, err = provider.NewLedger(scenario.ProviderProfile.Profile.Budgets)
		if err != nil {
			return finalize(parentCtx, opts.Store, sink, result, RunFailed, err)
		}
		ctx, budgetCancel = budgetLedger.TotalContext(ctx)
		defer budgetCancel()
	}
	var sensitiveCleanup func() error
	sensitiveCleanupDone := false
	finalizationBounds := resolvedFinalizationTimeouts(opts.finalizationTimeoutsOverride)
	finish := func(status RunStatus, runErr error) (Result, error) {
		if sensitiveCleanup != nil && !sensitiveCleanupDone {
			sensitiveCleanupDone = true
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), finalizationBounds.SensitiveHostCleanup)
			cleanupCompleted, cleanupErr := runOperationBounded(cleanupCtx, func(context.Context) error {
				return sensitiveCleanup()
			})
			cleanupCancel()
			cleanupEvidence := map[string]any{"completed": cleanupCompleted && cleanupErr == nil}
			if !cleanupCompleted {
				cleanupEvidence["inFlight"] = true
			}
			if cleanupErr != nil {
				cleanupEvidence["errorCategory"] = "sensitive_host_cleanup_failed"
				runErr = errors.Join(runErr, errors.New("sensitive host artifact cleanup failed"))
				status = RunFailed
			}
			if _, writeErr := sink.WriteJSON("environment/sensitive-host-cleanup.json", cleanupEvidence); writeErr != nil {
				runErr = errors.Join(runErr, fmt.Errorf("write sensitive host cleanup evidence: %w", writeErr))
				status = RunFailed
			}
		}
		if budgetLedger != nil {
			snapshot := budgetLedger.Snapshot()
			if errors.Is(context.Cause(ctx), provider.ErrTotalTimeout) || !time.Now().UTC().Before(snapshot.Deadline) {
				budgetLedger.Close("total timeout reached")
				runErr = errors.Join(runErr, fmt.Errorf("%w: total timeout reached", provider.ErrBudgetExhausted))
				status = RunFailed
				snapshot = budgetLedger.Snapshot()
			}
			if snapshot.Closed {
				markLastPassedPhaseFailed(result.Phases)
				if status == RunPassed {
					runErr = errors.Join(runErr, fmt.Errorf("%w: provider budget closed before successful completion", provider.ErrBudgetExhausted))
					status = RunFailed
				}
			}
			result.ProviderBudget = &snapshot
			if _, writeErr := sink.WriteJSON("provider/budget-final.json", snapshot); writeErr != nil {
				runErr = errors.Join(runErr, fmt.Errorf("write provider budget artifact: %w", writeErr))
				status = RunFailed
			}
		}
		return finalize(parentCtx, opts.Store, sink, result, status, runErr)
	}
	if opts.EnvironmentOverride != nil {
		scenario.Environment = mergeEnvironmentOverride(scenario.Environment, *opts.EnvironmentOverride)
	}
	crashPlan, err := validateCrashScenario(scenario, opts)
	if err != nil {
		return finish(RunFailed, err)
	}
	nativePlan, err := validateProcessPlan(scenario, opts)
	if err != nil {
		return finish(RunFailed, err)
	}
	if err := validateComposeRaftTopology(scenario, opts.ScenarioSourcePath); err != nil {
		return finish(RunFailed, err)
	}
	if err := validateOperationTimeoutBudget(scenario); err != nil {
		return finish(RunFailed, err)
	}
	imageOverride := strings.TrimSpace(opts.ImageOverride)
	if imageOverride != "" {
		scenario.Cluster.Image = imageOverride
	}
	if err := validateSemanticScalingScenario(scenario, scenario.Cluster.Image, opts.ReleaseBundle != nil); err != nil {
		return finish(RunFailed, err)
	}
	if !opts.DryRun && graphCommitRestartQualificationScenario(scenario) && !env.IsDigestPinnedImageReference(scenario.Cluster.Image) {
		return finish(RunFailed, errors.New("graph commit restart qualification requires --image with a named digest-pinned daemon image or an authoritative release bundle image"))
	}
	driver := opts.EnvironmentDriver
	effectiveEnvironment := scenario.Environment
	if driver == nil || nativePlan != nil {
		var selectErr error
		driver, effectiveEnvironment, selectErr = env.SelectDriver(scenario.Environment, env.DriverSelectionOptions{DryRun: opts.DryRun, ConfirmDestructive: opts.ConfirmDestructive})
		if selectErr != nil {
			return finish(RunFailed, selectErr)
		}
	} else if opts.DryRun {
		effectiveEnvironment.Driver = "dry-run"
	}
	if boundDaemonImage != nil && !opts.DryRun && driver.Name() != "compose" && driver.Name() != "k3d" {
		return finish(RunFailed, errors.New("cluster release gate requires a Compose or k3d driver for runtime daemon provenance"))
	}
	applyComposeImageOverride(&effectiveEnvironment, imageOverride)
	if nativePlan != nil {
		// Neither planning nor live native evidence contains fixture secrets,
		// an executable path, or an image identity.
		effectiveEnvironment.Options = nil
		scenario.Cluster.Env = nil
		scenario.Cluster.Image = ""
	}
	scenario.Environment = effectiveEnvironment
	buildIdentity := currentHarnessBuildIdentity()
	if opts.harnessBuildIdentityOverride != nil {
		buildIdentity = *opts.harnessBuildIdentityOverride
	}
	if err := writeInitialArtifacts(sink, scenario, buildIdentity, nativePlan); err != nil {
		return finish(RunFailed, err)
	}
	if !opts.DryRun && requiresImmutableBuildProvenance(scenario) && !validHarnessBuildIdentity(buildIdentity) {
		return finish(RunFailed, errors.New("immutable harness build provenance is required"))
	}
	if opts.Store != nil {
		evidenceScenario := evidenceSafeResolvedScenario(scenario)
		resolvedJSON, sanitizeErr := sanitizedJSON(sink, evidenceScenario)
		if sanitizeErr != nil {
			return finish(RunFailed, sanitizeErr)
		}
		var runPhases []store.RunPhase
		for _, phase := range evidenceScenario.Phases {
			phaseJSON, sanitizeErr := sanitizedJSON(sink, phase)
			if sanitizeErr != nil {
				return finish(RunFailed, sanitizeErr)
			}
			runPhases = append(runPhases, store.RunPhase{Name: phase.Name, Status: string(PhasePending), SpecSnapshotJSON: phaseJSON})
		}
		if err := opts.Store.CreateRun(ctx, store.Run{ID: runID, ScenarioName: scenario.Metadata.Name, ScenarioVersion: opts.ScenarioVersion, Status: string(RunRunning), Seed: scenario.Seed, ResolvedJSON: resolvedJSON}, nil, runPhases); err != nil {
			return finish(RunFailed, err)
		}
	}
	if !opts.DryRun {
		if err := env.RequireDestructiveConfirmation(env.Options{ConfirmDestructive: opts.ConfirmDestructive}); err != nil {
			return finish(RunFailed, err)
		}
	}
	ctx, releaseRun := bindProcessRun(ctx, driver, sink, redactor.AddSecrets)
	defer releaseRun()
	if err := driver.Preflight(ctx, effectiveEnvironment); err != nil {
		return finish(RunFailed, err)
	}
	retainEnvironmentOnFailure := opts.KeepEnvironmentOnFailure || effectiveEnvironment.KeepOnFailure
	environment, createErr := driver.Create(ctx, scenario, effectiveEnvironment)
	if createErr != nil && strings.TrimSpace(environment.Name) == "" {
		return finish(RunFailed, createErr)
	}
	environment.BoundDaemonImage = boundDaemonImage
	if environment.Metadata == nil {
		environment.Metadata = map[string]string{}
	}
	if scenario.ProcedureInference != nil && environment.Metadata["providerEmulator"] == "true" {
		environment.Metadata["requireNonemptyProviderEmulatorObservations"] = "true"
	}
	if requiresImmutableBuildProvenance(scenario) {
		environment.Metadata["requireImageProvenance"] = strconv.FormatBool(!opts.DryRun)
	}
	if liveSemanticScenario(scenario) {
		environment.Metadata["liveSemanticProvider"] = "true"
	}
	cleanupEnvironment := true
	provisionScenario := opts.scenarioProvision
	if provisionScenario == nil {
		provisionScenario = provision.ProvisionScenario
	}
	cleanupScenario := opts.scenarioCleanup
	if cleanupScenario == nil {
		cleanupScenario = provision.CleanupScenario
	}
	var resources provision.ScenarioResources
	resourcesPlanned := false
	scenarioCleanupAttempted := false
	scenarioCleanupCompleted := false
	scenarioCleanupInFlight := false
	var endpointAddrs []string
	var endpointProvision provision.Options
	provisionOpts := func(dry bool) provision.Options {
		out := endpointProvision
		out.RunID, out.DaemonAddrs, out.DryRun = runID, endpointAddrs, dry
		return out
	}
	diskRetainer, supportsDiskRetention := driver.(env.EnvironmentDiskRetainer)
	dispose := func(operationCtx context.Context, retain bool) error {
		if supportsDiskRetention {
			return diskRetainer.Dispose(operationCtx, environment, retain)
		}
		return driver.Delete(operationCtx, environment)
	}
	defer func() {
		if cleanupEnvironment && (!retainEnvironmentOnFailure || supportsDiskRetention) {
			deleteCtx, cancel := context.WithTimeout(context.Background(), finalizationBounds.EnvironmentDelete)
			_, _ = runOperationBounded(deleteCtx, func(operationCtx context.Context) error {
				return dispose(operationCtx, retainEnvironmentOnFailure)
			})
			cancel()
		}
	}()
	cleanupAfterEnvironment := func(retentionRequested bool) error {
		evidence := map[string]any{
			"schemaVersion":            "reliability.mycel.io/post-run-cleanup/v1alpha1",
			"retentionRequested":       retentionRequested,
			"scenarioCleanupAttempted": scenarioCleanupAttempted,
			"scenarioCleanupAttempts":  0,
			"scenarioCleanupCompleted": scenarioCleanupCompleted,
			"scenarioCleanupInFlight":  scenarioCleanupInFlight,
			"driverDeleteAttempts":     0,
			"driverDeleteCompleted":    false,
			"completed":                false,
		}
		if retentionRequested && !supportsDiskRetention {
			cleanupEnvironment = false
			evidence["retained"] = true
			if resourcesPlanned {
				if _, err := sink.WriteJSON("environment/scenario-resources.json", resources); err != nil {
					return err
				}
			}
			_, writeErr := sink.WriteJSON("environment/post-run-cleanup.json", evidence)
			return writeErr
		}
		errorCategories := []string{}
		if resourcesPlanned && !scenarioCleanupCompleted && !retentionRequested {
			evidence["scenarioCleanupAttempted"] = true
			if scenarioCleanupInFlight {
				errorCategories = append(errorCategories, "scenario_cleanup_in_flight")
			} else {
				scenarioCleanupAttempted = true
				cleanupDryRun := opts.DryRun || environment.Driver == "dry-run" || len(endpointAddrs) == 0
				cleanupResources := provision.CloneScenarioResources(resources)
				attempts, inFlight, cleanupErr := runBoundedCleanupAttempts(3, finalizationBounds.ScenarioCleanup, func(cleanupCtx context.Context) error {
					return cleanupScenario(cleanupCtx, &cleanupResources, provisionOpts(cleanupDryRun))
				})
				evidence["scenarioCleanupAttempts"] = attempts
				scenarioCleanupInFlight = inFlight
				evidence["scenarioCleanupInFlight"] = inFlight
				if !inFlight {
					resources = cleanupResources
				}
				if cleanupErr == nil {
					scenarioCleanupCompleted = true
					evidence["scenarioCleanupCompleted"] = true
				}
				if !scenarioCleanupCompleted {
					errorCategories = append(errorCategories, "scenario_cleanup_failed")
				}
			}
			_, _ = sink.WriteJSON("environment/scenario-resources.json", resources)
		}
		deleteCompleted := false
		maxDeleteAttempts := 3
		if supportsDiskRetention {
			maxDeleteAttempts = 1 // preserve the graceful/forced result of the only owned shutdown
		}
		for attempt := 1; attempt <= maxDeleteAttempts; attempt++ {
			evidence["driverDeleteAttempts"] = attempt
			deleteCtx, deleteCancel := context.WithTimeout(context.Background(), finalizationBounds.EnvironmentDelete)
			completed, deleteErr := runOperationBounded(deleteCtx, func(operationCtx context.Context) error {
				return dispose(operationCtx, retentionRequested)
			})
			deleteCancel()
			if !completed {
				errorCategories = append(errorCategories, "environment_delete_in_flight")
				break
			}
			if deleteErr == nil {
				deleteCompleted = true
				break
			}
		}
		cleanupEnvironment = false
		if deleteCompleted {
			evidence["driverDeleteCompleted"] = true
		} else {
			errorCategories = append(errorCategories, "environment_delete_failed")
		}
		verification := env.DeletionVerification{}
		if verifier, ok := driver.(env.EnvironmentDeletionVerifier); ok {
			verifyCtx, verifyCancel := context.WithTimeout(context.Background(), finalizationBounds.DeletionVerification)
			var observed env.DeletionVerification
			completed, verifyErr := runOperationBounded(verifyCtx, func(operationCtx context.Context) error {
				var operationErr error
				observed, operationErr = verifier.VerifyDeleted(operationCtx, environment)
				return operationErr
			})
			verifyCancel()
			if completed {
				verification = observed
			}
			if !completed {
				errorCategories = append(errorCategories, "environment_absence_check_in_flight")
			} else if verifyErr != nil {
				errorCategories = append(errorCategories, "environment_absence_check_failed")
			}
		} else if !opts.DryRun {
			errorCategories = append(errorCategories, "environment_absence_check_unsupported")
		}
		evidence["absenceCheck"] = verification
		if supportsDiskRetention && retentionRequested && verification.Completed {
			evidence["retained"] = true
			if opts.ProgressWriter != nil {
				fmt.Fprintf(opts.ProgressWriter, "Private process data retained locally at %s\n", diskRetainer.RetainedDataDir())
			}
		}
		verificationComplete := verification.Supported && verification.Completed
		if opts.DryRun && !verification.Supported {
			verificationComplete = true
		}
		completed := len(errorCategories) == 0 && deleteCompleted && verificationComplete
		evidence["completed"] = completed
		if len(errorCategories) > 0 {
			evidence["errorCategories"] = errorCategories
		}
		if _, err := sink.WriteJSON("environment/post-run-cleanup.json", evidence); err != nil {
			return err
		}
		if !completed {
			return errors.New("post-run cleanup did not complete")
		}
		return nil
	}
	primaryCaptureFailed := false
	failAfterEnvironmentCreate := func(status RunStatus, err error) (Result, error) {
		result.FailureCategory = "environment-failure"
		var captureErr error
		if primaryCaptureFailed {
			captureErr = errors.New("primary environment state capture failed")
		} else {
			captureCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			captureSink := sink.Scoped()
			_, captureErr = runOperationBounded(captureCtx, func(operationCtx context.Context) error {
				return driver.CaptureState(operationCtx, environment, captureSink)
			})
			captureSink.DisableWrites()
			cancel()
		}
		captureEvent := "environment-failure-state-captured"
		captureStatus := "completed"
		if captureErr != nil {
			captureEvent = "environment-failure-state-capture-failed"
			captureStatus = "failed"
		}
		_ = appendEvent(ctx, opts.Store, sink, runID, artifacts.EventNow(captureEvent, "", "", map[string]any{"status": status, "errorCategory": "environment_failure", "captureStatus": captureStatus}))
		if cleanupErr := cleanupAfterEnvironment(retainEnvironmentOnFailure); cleanupErr != nil {
			err = errors.Join(err, cleanupErr)
			status = RunFailed
		}
		return finish(status, err)
	}
	if createErr != nil {
		return failAfterEnvironmentCreate(RunFailed, createErr)
	}
	if err := driver.WaitReady(ctx, environment); err != nil {
		return failAfterEnvironmentCreate(RunFailed, err)
	}
	nodes, err := driver.Nodes(ctx, environment)
	if err != nil {
		return failAfterEnvironmentCreate(RunFailed, err)
	}
	driverEndpoints, err := driver.Endpoints(ctx, environment)
	if err != nil {
		return failAfterEnvironmentCreate(RunFailed, err)
	}
	endpointProvision, err = processProvisioning(driver, environment, redactor.AddSecrets)
	if err != nil {
		return failAfterEnvironmentCreate(RunFailed, err)
	}
	privateEndpoints := endpointProvision.VerifiedEndpoints != nil
	artifactEndpoints := driverEndpoints
	if privateEndpoints {
		artifactEndpoints = nil
	}
	if err := env.WriteEnvironmentArtifacts(sink, environment, driver, nodes, artifactEndpoints); err != nil {
		return failAfterEnvironmentCreate(RunFailed, err)
	}
	if err := driver.CaptureState(ctx, environment, sink); err != nil {
		primaryCaptureFailed = true
		return failAfterEnvironmentCreate(RunFailed, err)
	}
	endpoints := consoleEndpointsFromDriver(driverEndpoints)
	endpointAddrs = endpointAddresses(endpoints)
	resources, err = provision.PlanScenario(scenario, provisionOpts(opts.DryRun))
	if err != nil {
		return failAfterEnvironmentCreate(RunFailed, err)
	}
	resourcesPlanned = true
	if _, err := sink.WriteJSON("environment/scenario-resources.json", resources); err != nil {
		return failAfterEnvironmentCreate(RunFailed, err)
	}
	needsActorEndpoints := len(resources.Assignments) > 0
	portForwardEnvironment := environment.Driver == "k3d"
	var portForwardSession consolePortForwardSession
	portForwardStopAttempted := false
	portForwardStopped := false
	needsProvisioningEndpoint := portForwardEnvironment && len(endpointAddrs) > 0
	if !privateEndpoints && (opts.ConsoleEndpoints || needsActorEndpoints || needsProvisioningEndpoint) && !opts.DryRun {
		if _, err := sink.WriteJSON("environment/console-endpoints.json", endpoints); err != nil {
			return failAfterEnvironmentCreate(RunFailed, err)
		}
		if portForwardEnvironment {
			portForwardStarter := opts.consolePortForwardStarter
			if portForwardStarter == nil {
				portForwardStarter = func(startCtx context.Context, environment env.Environment, endpoints []env.ConsoleEndpoint) (consolePortForwardSession, error) {
					return env.StartConsolePortForwards(startCtx, environment, endpoints)
				}
			}
			portForwardSession, err = portForwardStarter(ctx, environment, endpoints)
			if err != nil {
				return failAfterEnvironmentCreate(RunFailed, err)
			}
			defer func() {
				if portForwardStopped || portForwardStopAttempted {
					return
				}
				stopCtx, stopCancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer stopCancel()
				_, _ = runOperationBounded(stopCtx, portForwardSession.Stop)
			}()
		}
		if opts.ConsoleEndpoints {
			writeConsoleEndpoints(opts.ProgressWriter, endpoints)
		}
		_ = appendEvent(ctx, opts.Store, sink, runID, artifacts.EventNow("console-endpoints-ready", "", "", map[string]any{"endpoints": endpoints}))
	}
	provisionDryRun := opts.DryRun || environment.Driver == "dry-run" || len(endpointAddrs) == 0
	provisionCtx, releaseProvision, err := reserveProviderOperation(ctx, budgetLedger)
	if err != nil {
		return failAfterEnvironmentCreate(RunFailed, err)
	}
	setupOpts := provisionOpts(provisionDryRun)
	setupOpts.ProviderSecretObserver = func(secret string) { redactor.AddSecrets(secret) }
	setupOpts.PersistResources = func(snapshot provision.ScenarioResources) error {
		_, err := sink.WriteJSON("environment/scenario-resources.json", snapshot)
		return err
	}
	provisionErr := provisionScenario(provisionCtx, &resources, setupOpts)
	provisionErr = errors.Join(provisionErr, releaseProvision())
	if provisionErr != nil {
		return failAfterEnvironmentCreate(RunFailed, provisionErr)
	}
	if _, err := sink.WriteJSON("environment/scenario-resources.json", resources); err != nil {
		return failAfterEnvironmentCreate(RunFailed, err)
	}
	if scenario.ProviderProfile != nil {
		if _, err := sink.WriteJSON("provider/provider-profile-resolved.json", scenario.ProviderProfile); err != nil {
			return failAfterEnvironmentCreate(RunFailed, err)
		}
	}
	if _, err := sink.WriteJSON("actors/assignments.json", resources.Assignments); err != nil {
		return failAfterEnvironmentCreate(RunFailed, err)
	}
	recorder := &runRecorder{store: opts.Store, sink: sink.Scoped(), runID: runID, budget: budgetLedger, budgetCancel: budgetCancel, harnessIdentity: buildIdentity}
	if !provisionDryRun && crashPlan == nil && environment.Driver == "k3d" && scenario.Metadata.Name == "k3d-cluster-validation" && scenario.ProviderProfile == nil {
		recorder.graphCommitEvidence = &actors.GraphCommitEvidence{}
	}
	if crashPlan != nil && !opts.DryRun {
		if err := recorder.configureCrashRoutes(resources, endpointAddrs); err != nil {
			return failAfterEnvironmentCreate(RunFailed, err)
		}
		if !provisionDryRun && environment.Driver == crashPlan.Driver {
			recorder.processCommitOutcomes = &actors.ProcessCommitOutcomeEvidence{
				JoinNativeBoundaryTrace: crashPlan.Driver == spec.ProcessEnvironmentDriver && os.Getenv("MYCEL_LAB_NATIVE_COMMIT_BOUNDARY") == "1",
			}
		}
	}
	finalizationStages := []finalizationStageEvidence{}
	persistFinalizationStages := func() error {
		_, err := sink.WriteJSON("environment/finalization-stages.json", finalizationStages)
		return err
	}
	runFinalizationStage := func(name string, timeout time.Duration, operation func(context.Context) error) (finalizationStageRun, error) {
		stage := finalizationStageEvidence{Name: name, Status: "running", Timeout: timeout.String(), StartedAt: time.Now().UTC()}
		finalizationStages = append(finalizationStages, stage)
		stageIndex := len(finalizationStages) - 1
		if err := persistFinalizationStages(); err != nil {
			return finalizationStageRun{}, fmt.Errorf("persist finalization stage %s start: %w", name, err)
		}
		_ = appendEvent(ctx, opts.Store, sink, runID, artifacts.EventNow("finalization-stage-started", "", "", map[string]any{"stage": name, "timeout": timeout.String()}))

		stageRun := finalizationStageRun{Launched: true}
		stageCtx, stageCancel := context.WithTimeout(context.Background(), timeout)
		stageRun.Completed, err = runOperationBounded(stageCtx, operation)
		stageContextErr := stageCtx.Err()
		stageCancel()
		if err == nil && stageContextErr != nil {
			err = stageContextErr
		}
		finalizationStages[stageIndex].FinishedAt = time.Now().UTC()
		if err != nil {
			category := "operation_failed"
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(stageContextErr, context.DeadlineExceeded) {
				category = "timeout"
			}
			finalizationStages[stageIndex].Status = "failed"
			finalizationStages[stageIndex].ErrorCategory = category
			evidenceErr := persistFinalizationStages()
			_ = appendEvent(ctx, opts.Store, sink, runID, artifacts.EventNow("finalization-stage-failed", "", "", map[string]any{"stage": name, "errorCategory": category}))
			if category == "timeout" {
				return stageRun, errors.Join(fmt.Errorf("finalization stage %s exceeded %s: %w", name, timeout, context.DeadlineExceeded), evidenceErr)
			}
			return stageRun, errors.Join(fmt.Errorf("finalization stage %s failed: %w", name, err), evidenceErr)
		}
		finalizationStages[stageIndex].Status = "passed"
		if err := persistFinalizationStages(); err != nil {
			return stageRun, fmt.Errorf("persist finalization stage %s completion: %w", name, err)
		}
		_ = appendEvent(ctx, opts.Store, sink, runID, artifacts.EventNow("finalization-stage-passed", "", "", map[string]any{"stage": name}))
		return stageRun, nil
	}
	eventRuntime := opts.EventRuntime
	if eventRuntime == nil {
		eventRuntime = defaultEventRuntime(opts, driver, environment, scenario, &resources)
	}
	if endpointAware, ok := eventRuntime.(interface{ SetEndpointRecovery(env.EndpointRecovery) }); ok && portForwardSession != nil {
		endpointAware.SetEndpointRecovery(portForwardSession)
	}
	if cleaner, ok := eventRuntime.(interface{ CleanupSensitiveHostArtifacts() error }); ok {
		sensitiveCleanup = cleaner.CleanupSensitiveHostArtifacts
	}
	assignmentMap := provision.AssignmentMap(resources)
	if provisionDryRun {
		assignmentMap = nil
	}
	scheduler := actors.NewSchedulerWithRecorderAndAssignments(scenario, opts.ActorFactory, recorder, assignmentMap)
	schedulerStopped := false
	schedulerStopAttempted := false
	stopActorsForFailure := func() {
		if !schedulerStopped && !schedulerStopAttempted {
			schedulerStopAttempted = true
			stopCtx, stopCancel := context.WithTimeout(context.Background(), finalizationBounds.ActorStop)
			completed, stopErr := runOperationBounded(stopCtx, scheduler.Stop)
			stopCancel()
			schedulerStopped = completed && stopErr == nil
		}
		recorder.Disable()
	}
	defer func() {
		if !schedulerStopped && !schedulerStopAttempted {
			schedulerStopAttempted = true
			stopCtx, stopCancel := context.WithTimeout(context.Background(), finalizationBounds.ActorStop)
			defer stopCancel()
			_, _ = runOperationBounded(stopCtx, scheduler.Stop)
		}
	}()
	captureRunFailureEvidence := func() {
		stopActorsForFailure()
		clusterCtx, clusterCancel := context.WithTimeout(context.Background(), finalizationBounds.ClusterAssertions)
		clusterSink := sink.Scoped()
		_, _ = runOperationBounded(clusterCtx, func(operationCtx context.Context) error {
			return captureClusterAssertionsOnce(operationCtx, clusterSink, scenario, driver, environment, nodes)
		})
		clusterCancel()
		clusterSink.DisableWrites()
		oracleCtx, oracleCancel := context.WithTimeout(context.Background(), finalizationBounds.FinalOracle)
		oracleSink := sink.Scoped()
		_, _ = runOperationBounded(oracleCtx, func(operationCtx context.Context) error {
			readback := resources
			if !provisionDryRun && crashPlan != nil {
				if !schedulerStopped {
					return errors.New("cannot open crash final read sessions before actor shutdown")
				}
				var err error
				switch crashPlan.Driver {
				case spec.ProcessEnvironmentDriver:
					readback, err = processCrashFinalOracleResources(operationCtx, resources, recorder.crashRouteByActor, endpointAddrs, endpointProvision.VerifiedEndpoints, redactor.AddSecrets)
				case "k3d":
					readback, err = k3dCrashFinalOracleResources(operationCtx, resources, recorder.crashRouteByActor, endpointAddrs, redactor.AddSecrets)
				}
				if err != nil {
					return err
				}
			}
			return writeFinalOracleReport(operationCtx, oracleSink, recorder, readback, scenario.Assertions, !provisionDryRun, nil)
		})
		oracleCancel()
		oracleSink.DisableWrites()
	}
	if err := scheduler.Start(ctx); err != nil {
		captureRunFailureEvidence()
		return failAfterEnvironmentCreate(RunFailed, err)
	}
	stopActors := func() error {
		actorStopRun, err := runFinalizationStage("actor-stop", finalizationBounds.ActorStop, scheduler.Stop)
		schedulerStopAttempted = actorStopRun.Launched
		if actorStopRun.Launched {
			schedulerStopped = actorStopRun.Completed && err == nil
		} else {
			stopActorsForFailure()
		}
		return err
	}
	executePhaseEvents := func(phase spec.PhaseSpec) error {
		if nativePlan != nil && nativePlan.RestartPhase == phase.Name {
			return runProcessRestartPhase(ctx, sink, scenario, phase, resources, recorder, eventRuntime, stopActors)
		}
		if crashPlan != nil && crashPlan.Phase == phase.Name && !opts.DryRun {
			runtime, ok := eventRuntime.(*events.DriverRuntime)
			if !ok {
				return errors.New("crash soak requires the live driver runtime")
			}
			if crashPlan.Driver == spec.ProcessEnvironmentDriver {
				return runtime.RunProcessCrashSoak(ctx, phase.Name, crashPlan.Plan, recorder.crashSnapshot, recorder)
			}
			return runtime.RunK3DCrashSoak(ctx, phase.Name, crashPlan.Plan, recorder.crashSnapshot, recorder, endpointAddrs, redactor.AddSecrets)
		}
		return eventRuntime.ExecutePhaseEvents(ctx, phase, opts.DryRun, recorder)
	}

	for i := range result.Phases {
		select {
		case <-ctx.Done():
			if budgetErr := recorder.budgetError(); budgetErr != nil {
				_ = Transition(&result.Phases[i], PhaseFailed, time.Now().UTC())
				captureRunFailureEvidence()
				return failAfterEnvironmentCreate(RunFailed, budgetErr)
			}
			_ = Transition(&result.Phases[i], PhaseAborted, time.Now().UTC())
			captureRunFailureEvidence()
			return failAfterEnvironmentCreate(RunAborted, ctx.Err())
		default:
		}
		if err := Transition(&result.Phases[i], PhaseRunning, time.Now().UTC()); err != nil {
			captureRunFailureEvidence()
			return failAfterEnvironmentCreate(RunFailed, err)
		}
		phaseSpec := scenario.Phases[i]
		phaseOracleStart := recorder.oracleSnapshot()
		_ = appendEvent(ctx, opts.Store, sink, runID, artifacts.EventNow("phase-started", phaseSpec.Name, "", map[string]any{"dryRun": opts.DryRun}))
		if err := executePhaseEvents(phaseSpec); err != nil {
			_ = Transition(&result.Phases[i], PhaseFailed, time.Now().UTC())
			captureRunFailureEvidence()
			return failAfterEnvironmentCreate(RunFailed, err)
		}
		if !schedulerStopped {
			if err := scheduler.ApplyPhase(ctx, phaseSpec); err != nil {
				_ = Transition(&result.Phases[i], PhaseFailed, time.Now().UTC())
				captureRunFailureEvidence()
				return failAfterEnvironmentCreate(RunFailed, err)
			}
		}
		if budgetErr := recorder.budgetError(); budgetErr != nil {
			_ = Transition(&result.Phases[i], PhaseFailed, time.Now().UTC())
			captureRunFailureEvidence()
			return failAfterEnvironmentCreate(RunFailed, budgetErr)
		}
		if opts.DryRun {
			_ = appendEvent(ctx, opts.Store, sink, runID, artifacts.EventNow("phase-dry-run", phaseSpec.Name, "", map[string]any{"plannedDuration": phaseSpec.Duration.String()}))
		} else if phaseSpec.Duration.Duration > 0 && (crashPlan == nil || crashPlan.Phase != phaseSpec.Name) {
			timer := time.NewTimer(phaseSpec.Duration.Duration)
			select {
			case <-ctx.Done():
				timer.Stop()
				if budgetErr := recorder.budgetError(); budgetErr != nil {
					_ = Transition(&result.Phases[i], PhaseFailed, time.Now().UTC())
					captureRunFailureEvidence()
					return failAfterEnvironmentCreate(RunFailed, budgetErr)
				}
				_ = Transition(&result.Phases[i], PhaseAborted, time.Now().UTC())
				captureRunFailureEvidence()
				return failAfterEnvironmentCreate(RunAborted, ctx.Err())
			case <-timer.C:
			}
		}
		phaseOracleEnd := recorder.oracleSnapshot()
		progressErr := assertPhaseOracleProgress(phaseSpec.Assertions, phaseOracleStart, phaseOracleEnd, !provisionDryRun)
		if boolFromMap(phaseSpec.Assertions, "requireWorkloadProgress") && !provisionDryRun {
			_ = appendEvent(ctx, opts.Store, sink, runID, artifacts.EventNow("phase-workload-progress", phaseSpec.Name, "", map[string]any{
				"acknowledgedTransactions": phaseOracleEnd.AcknowledgedTransactions - phaseOracleStart.AcknowledgedTransactions,
				"successfulReads":          phaseOracleEnd.SuccessfulReads - phaseOracleStart.SuccessfulReads,
				"ok":                       progressErr == nil,
			}))
		}
		if progressErr != nil {
			_ = Transition(&result.Phases[i], PhaseFailed, time.Now().UTC())
			captureRunFailureEvidence()
			return failAfterEnvironmentCreate(RunFailed, progressErr)
		}
		if !schedulerStopped {
			if err := scheduler.RestoreBaseRates(ctx); err != nil {
				_ = Transition(&result.Phases[i], PhaseFailed, time.Now().UTC())
				captureRunFailureEvidence()
				return failAfterEnvironmentCreate(RunFailed, err)
			}
		}
		if err := Transition(&result.Phases[i], PhasePassed, time.Now().UTC()); err != nil {
			captureRunFailureEvidence()
			return failAfterEnvironmentCreate(RunFailed, err)
		}
		_ = appendEvent(ctx, opts.Store, sink, runID, artifacts.EventNow("phase-passed", phaseSpec.Name, "", nil))
	}
	if !schedulerStopped {
		if err := stopActors(); err != nil {
			recorder.Disable()
			return failAfterEnvironmentCreate(RunFailed, err)
		}
	}
	recorder.Disable()
	if budgetErr := recorder.budgetError(); budgetErr != nil {
		return failAfterEnvironmentCreate(RunFailed, budgetErr)
	}
	if !opts.DryRun && environment.Metadata["providerEmulator"] == "true" {
		inspector, ok := driver.(env.ProviderEmulatorInspector)
		if !ok {
			return failAfterEnvironmentCreate(RunFailed, errors.New("provider emulator observation capture is unsupported"))
		}
		requireNonempty := environment.Metadata["requireNonemptyProviderEmulatorObservations"] == "true"
		providerSink := sink.Scoped()
		_, stageErr := runFinalizationStage("provider-observations", finalizationBounds.ProviderObservation, func(stageCtx context.Context) error {
			return captureFinalProviderEmulatorObservations(stageCtx, providerSink, inspector, environment, requireNonempty)
		})
		providerSink.DisableWrites()
		if stageErr != nil {
			return failAfterEnvironmentCreate(RunFailed, stageErr)
		}
	}
	clusterSink := sink.Scoped()
	_, stageErr := runFinalizationStage("cluster-assertions", finalizationBounds.ClusterAssertions, func(stageCtx context.Context) error {
		return runFinalClusterAssertions(stageCtx, clusterSink, scenario, driver, environment, nodes, !provisionDryRun)
	})
	clusterSink.DisableWrites()
	if stageErr != nil {
		return failAfterEnvironmentCreate(RunFailed, stageErr)
	}
	var resolution *processCrashResolution
	if recorder.processCommitOutcomes != nil {
		outcomeSink := sink.Scoped()
		_, stageErr := runFinalizationStage(crashPlan.Driver+"-commit-outcomes", processCommitOutcomeStageTimeout, func(stageCtx context.Context) error {
			var report actors.ProcessCommitOutcomeReport
			var err error
			if crashPlan.Driver == "k3d" {
				var snapshot func(string) (env.EndpointForwardSnapshot, bool)
				if portForwardSession != nil {
					snapshot = portForwardSession.SnapshotEndpoint
				}
				report, err = readK3DCrashCommitOutcomes(stageCtx, outcomeSink, recorder, resources, endpointAddrs, snapshot)
			} else {
				report, err = readProcessCommitOutcomes(stageCtx, outcomeSink, recorder.processCommitOutcomes, resources, endpointAddrs)
			}
			if err != nil {
				return err
			}
			resolution, err = recorder.reconcileProcessCommitOutcomes(report.ConfirmedRefs())
			return err
		})
		outcomeSink.DisableWrites()
		if stageErr != nil {
			return failAfterEnvironmentCreate(RunFailed, stageErr)
		}
	}
	oracleSink := sink.Scoped()
	oracleRun, stageErr := runFinalizationStage("final-oracle", finalizationBounds.FinalOracle, func(stageCtx context.Context) error {
		if crashPlan != nil && !opts.DryRun {
			switch crashPlan.Driver {
			case spec.ProcessEnvironmentDriver:
				return writeProcessCrashFinalOracle(stageCtx, oracleSink, scenario, resources, recorder, resolution, endpointAddrs, endpointProvision.VerifiedEndpoints, redactor.AddSecrets)
			case "k3d":
				return writeK3DCrashFinalOracle(stageCtx, oracleSink, scenario, resources, recorder, resolution, endpointAddrs, redactor.AddSecrets)
			}
		}
		return writeFinalOracleReport(stageCtx, oracleSink, recorder, resources, scenario.Assertions, !provisionDryRun, resolution)
	})
	oracleSink.DisableWrites()
	if oracleRun.Completed {
		// The verdict is already fixed. Collect only bounded, read-only evidence
		// before scenario cleanup removes the actor's disposable scope.
		if recorder.graphCommitEvidence != nil {
			observeGraphCommitEvidence(ctx, sink, recorder.graphCommitEvidence, resources, endpointAddrs)
		}
		if stageErr != nil && resolution != nil && resolution.unresolved > 0 && crashPlan.Driver == spec.ProcessEnvironmentDriver {
			readbackSink := sink.Scoped()
			readbackResources := provision.CloneScenarioResources(resources)
			_, _ = runFinalizationStage("process-crash-node-readback", processCrashReadbackStageTimeout, func(stageCtx context.Context) error {
				return writeProcessCrashNodeReadback(stageCtx, readbackSink, scenario, readbackResources, endpointAddrs, recorder, resolution)
			})
			readbackSink.DisableWrites()
		}
	}
	if stageErr != nil {
		return failAfterEnvironmentCreate(RunFailed, stageErr)
	}
	cleanupResources := provision.CloneScenarioResources(resources)
	cleanupRun, stageErr := runFinalizationStage("scenario-cleanup", finalizationBounds.ScenarioCleanup, func(stageCtx context.Context) error {
		return cleanupScenario(stageCtx, &cleanupResources, provisionOpts(provisionDryRun))
	})
	scenarioCleanupAttempted = cleanupRun.Launched
	if cleanupRun.Completed {
		resources = cleanupResources
	} else if cleanupRun.Launched {
		scenarioCleanupInFlight = true
	}
	if stageErr != nil {
		_, _ = sink.WriteJSON("environment/scenario-resources.json", resources)
		return failAfterEnvironmentCreate(RunFailed, stageErr)
	}
	scenarioCleanupCompleted = true
	_, _ = sink.WriteJSON("environment/scenario-resources.json", resources)
	if portForwardSession != nil {
		portForwardRun, stopStageErr := runFinalizationStage("port-forward-stop", finalizationBounds.PortForwardStop, portForwardSession.Stop)
		portForwardStopAttempted = portForwardRun.Launched
		portForwardStopped = portForwardRun.Completed && stopStageErr == nil
		if !portForwardRun.Launched {
			portForwardStopAttempted = true
			stopCtx, stopCancel := context.WithTimeout(context.Background(), finalizationBounds.PortForwardStop)
			completed, stopErr := runOperationBounded(stopCtx, portForwardSession.Stop)
			stopCancel()
			portForwardStopped = completed && stopErr == nil
		}
		if stopStageErr != nil {
			return failAfterEnvironmentCreate(RunFailed, stopStageErr)
		}
	}
	if err := cleanupAfterEnvironment(false); err != nil {
		return finish(RunFailed, err)
	}
	return finish(RunPassed, nil)
}

func runOperationBounded(ctx context.Context, operation func(context.Context) error) (bool, error) {
	result := make(chan error, 1)
	go func() {
		result <- operation(ctx)
	}()
	select {
	case err := <-result:
		return true, err
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

func captureFinalProviderEmulatorObservations(ctx context.Context, sink *artifacts.Sink, inspector env.ProviderEmulatorInspector, environment env.Environment, requireNonempty bool) error {
	observations, err := inspector.ProviderEmulatorObservations(ctx, environment)
	if err != nil {
		return errors.New("capture final provider emulator observations failed")
	}
	if err := env.PersistProviderEmulatorObservations(sink, observations.Stdout, requireNonempty); err != nil {
		return errors.New("persist final provider emulator observations failed")
	}
	return nil
}

func markLastPassedPhaseFailed(phases []PhaseState) {
	for index := range phases {
		if phases[index].Status == PhaseFailed || phases[index].Status == PhaseAborted {
			return
		}
	}
	for index := len(phases) - 1; index >= 0; index-- {
		if phases[index].Status == PhasePassed {
			phases[index].Status = PhaseFailed
			phases[index].FinishedAt = time.Now().UTC()
			return
		}
	}
}

func applyComposeImageOverride(environment *spec.EnvironmentSpec, image string) {
	if environment == nil || strings.TrimSpace(image) == "" || !strings.EqualFold(strings.TrimSpace(environment.Driver), "compose") {
		return
	}
	options := make(map[string]any, len(environment.Options)+1)
	for key, value := range environment.Options {
		options[key] = value
	}
	options["imageOverride"] = strings.TrimSpace(image)
	environment.Options = options
}

func mergeEnvironmentOverride(base spec.EnvironmentSpec, override spec.EnvironmentSpec) spec.EnvironmentSpec {
	out := base
	if override.Driver != "" {
		out.Driver = override.Driver
	}
	if override.Namespace != "" {
		out.Namespace = override.Namespace
	}
	if override.KeepOnFailure {
		out.KeepOnFailure = true
	}
	if len(override.Options) > 0 {
		out.Options = make(map[string]any, len(base.Options)+len(override.Options))
		for key, value := range base.Options {
			out.Options[key] = value
		}
		for key, value := range override.Options {
			out.Options[key] = value
		}
	}
	if len(override.Capabilities.Required) > 0 {
		out.Capabilities.Required = append([]string(nil), override.Capabilities.Required...)
	}
	return out
}

func consoleEndpointsFromDriver(endpoints []env.Endpoint) []env.ConsoleEndpoint {
	out := make([]env.ConsoleEndpoint, 0, len(endpoints))
	for _, endpoint := range endpoints {
		out = append(out, env.ConsoleEndpoint{NodeName: endpoint.NodeName, ServiceName: endpoint.ServiceName, LocalAddress: firstNonEmpty(endpoint.LocalAddress, "127.0.0.1"), LocalPort: endpoint.LocalPort, RemotePort: endpoint.RemotePort, DaemonAddr: endpoint.DaemonAddr})
	}
	return out
}

func endpointAddresses(endpoints []env.ConsoleEndpoint) []string {
	out := make([]string, 0, len(endpoints))
	for _, endpoint := range endpoints {
		if endpoint.DaemonAddr != "" {
			out = append(out, endpoint.DaemonAddr)
		}
	}
	return out
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func writeConsoleEndpoints(w io.Writer, endpoints []env.ConsoleEndpoint) {
	if w == nil || len(endpoints) == 0 {
		return
	}
	fmt.Fprintln(w, "Console endpoints:")
	for _, endpoint := range endpoints {
		fmt.Fprintf(w, "  %s  %s\n", endpoint.NodeName, endpoint.DaemonAddr)
	}
}

func defaultEventRuntime(opts Options, driver env.EnvironmentDriver, environment env.Environment, scenario spec.ResolvedScenario, resources *provision.ScenarioResources) events.Runtime {
	if opts.DryRun {
		return events.LocalRuntime{LiveSemanticProvider: scenario.ProviderProfile != nil && scenario.ProviderProfile.Profile.Mode == provider.ModeLive && scenario.Semantic != nil}
	}
	return events.NewDriverRuntimeWithScenario(driver, environment, scenario, resources)
}

func RunSuiteFile(ctx context.Context, path string, opts Options) (SuiteResult, error) {
	var raw []byte
	var err error
	var expectedScenarioNames []string
	if opts.ReleaseBundle != nil {
		if err := rejectIndependentReleaseOverrides(opts); err != nil {
			return SuiteResult{}, err
		}
		preflightCtx, cancel := context.WithTimeout(ctx, opts.ReleaseBundle.MaximumOuterTimeout())
		harness := currentReleaseHarnessIdentity(preflightCtx, opts.ReleaseBundle)
		if opts.releaseHarnessOverride != nil {
			harness = *opts.releaseHarnessOverride
		}
		_, preflightErr := opts.ReleaseBundle.Preflight(preflightCtx, harness, opts.releaseImageInspector, opts.releaseToolRunner)
		cancel()
		if preflightErr != nil {
			return SuiteResult{}, preflightErr
		}
		raw, err = opts.ReleaseBundle.VerifyBoundFile(path, "suite")
		if err == nil {
			expectedScenarioNames, err = opts.ReleaseBundle.ScenarioNamesForSuite(path)
		}
		if err == nil && len(expectedScenarioNames) > 0 {
			binding, exists := opts.ReleaseBundle.Binding(expectedScenarioNames[0])
			if !exists {
				err = fmt.Errorf("suite scenario %q is not bound", expectedScenarioNames[0])
			} else {
				path, err = opts.ReleaseBundle.SuiteFilePath(binding)
			}
		}
	} else {
		raw, err = os.ReadFile(path)
	}
	if err != nil {
		return SuiteResult{}, err
	}
	loaded, err := spec.Load(raw)
	if err != nil {
		return SuiteResult{}, err
	}
	suite, ok := loaded.(spec.Suite)
	if !ok {
		return SuiteResult{}, fmt.Errorf("%s is %T, want Suite", path, loaded)
	}
	baseDir := filepath.Dir(path)
	out := SuiteResult{SuiteName: suite.Metadata.Name, DryRun: opts.DryRun}
	opts.releaseCandidateGate = hermeticCandidateSuite(suite.Metadata.Name)
	type resolvedSuiteScenario struct {
		path     string
		scenario spec.ResolvedScenario
	}
	resolvedScenarios := make([]resolvedSuiteScenario, 0, len(suite.Scenarios))
	for _, scenarioRef := range suite.Scenarios {
		if scenarioRef.Path == "" {
			return out, fmt.Errorf("suite scenario refs are not supported until catalog run wiring")
		}
		scenarioPath := scenarioRef.Path
		if !filepath.IsAbs(scenarioPath) {
			scenarioPath = filepath.Join(baseDir, scenarioPath)
		}
		resolved, resolveErr := catalog.ResolveScenarioFile(scenarioPath, catalog.ResolveOptions{ProfileDirs: opts.ProfileDirs, ProviderProfileOverride: opts.ProviderProfileOverride, ProviderDryRun: opts.DryRun, DeferLiveProviderValidation: true, ProviderManifest: opts.ProviderManifest})
		if resolveErr != nil {
			return out, resolveErr
		}
		resolvedScenarios = append(resolvedScenarios, resolvedSuiteScenario{path: scenarioPath, scenario: resolved})
	}
	strictClusterGate := strings.TrimSpace(suite.Metadata.Name) == clusterReleaseGateSuite && !opts.DryRun
	if opts.ReleaseBundle != nil || strictClusterGate {
		actualNames := make([]string, 0, len(resolvedScenarios))
		for _, resolved := range resolvedScenarios {
			actualNames = append(actualNames, resolved.scenario.Metadata.Name)
		}
		if strictClusterGate {
			if err := validateClusterReleaseGateMembers(actualNames); err != nil {
				return out, err
			}
		}
		if opts.ReleaseBundle != nil && strings.Join(actualNames, "\x00") != strings.Join(expectedScenarioNames, "\x00") {
			return out, fmt.Errorf("suite scenario order %v does not match release bundle %v", actualNames, expectedScenarioNames)
		}
	}
	// Check every suite member before the first scenario can provision a
	// cluster. For release bundles, inspect the verified bound runtime files,
	// not mutable copies referenced by the scenario source.
	for _, resolved := range resolvedScenarios {
		candidate := resolved.scenario
		if opts.ReleaseBundle != nil {
			binding, ok := opts.ReleaseBundle.Binding(candidate.Metadata.Name)
			if !ok {
				return out, fmt.Errorf("suite scenario %q has no release binding", candidate.Metadata.Name)
			}
			candidate.Environment.Driver = binding.Environment.Driver
			candidate.Environment.Options = cloneStringAnyMap(binding.Environment.Options)
			for _, runtimeFile := range binding.Environment.RuntimeFiles {
				path, err := opts.ReleaseBundle.RuntimeFilePath(runtimeFile)
				if err != nil {
					return out, err
				}
				if runtimeFile.Option == "composeFiles" {
					files, _ := candidate.Environment.Options["composeFiles"].([]string)
					candidate.Environment.Options["composeFiles"] = append(files, path)
				} else {
					candidate.Environment.Options[runtimeFile.Option] = path
				}
			}
		} else if opts.EnvironmentOverride != nil {
			candidate.Environment = mergeEnvironmentOverride(candidate.Environment, *opts.EnvironmentOverride)
		}
		if _, err := validateProcessPlan(candidate, opts); err != nil {
			return out, fmt.Errorf("suite scenario %q: %w", candidate.Metadata.Name, err)
		}
		if err := validateComposeRaftTopology(candidate, resolved.path); err != nil {
			return out, err
		}
		if err := validateOperationTimeoutBudget(candidate); err != nil {
			return out, err
		}
		image := candidate.Cluster.Image
		if strings.TrimSpace(opts.ImageOverride) != "" {
			image = strings.TrimSpace(opts.ImageOverride)
		}
		if err := validateSemanticScalingScenario(candidate, image, opts.ReleaseBundle != nil); err != nil {
			return out, err
		}
	}
	for _, resolved := range resolvedScenarios {
		scenarioOpts := opts
		scenarioOpts.ScenarioSourcePath = resolved.path
		scenarioOpts.SuiteSourcePath = path
		result, runErr := RunScenario(ctx, resolved.scenario, scenarioOpts)
		out.Results = append(out.Results, result)
		if runErr != nil && (strictClusterGate || suite.Execution.StopOnFailure) {
			return out, runErr
		}
	}
	if strictClusterGate {
		return out, checkClusterReleaseGateEvidence(out.Results)
	}
	return out, nil
}

func evidenceSafeResolvedScenario(scenario spec.ResolvedScenario) spec.ResolvedScenario {
	copy := scenario
	copy.Phases = append([]spec.PhaseSpec(nil), scenario.Phases...)
	for phaseIndex := range copy.Phases {
		copy.Phases[phaseIndex].Events = append([]spec.EventSpec(nil), scenario.Phases[phaseIndex].Events...)
		for eventIndex := range copy.Phases[phaseIndex].Events {
			event := &copy.Phases[phaseIndex].Events[eventIndex]
			if scenario.ProviderProfile != nil && scenario.ProviderProfile.Profile.Mode == provider.ModeLive && scenario.Semantic != nil && strings.HasPrefix(event.Type, "semantic-") {
				event.Target = liveSemanticEvidenceTarget(event.Type, event.Target)
				continue
			}
			if event.Type != "procedure-inference-node-create" && event.Type != "system-backup-fixture" && event.Type != "user-backup-fixture" {
				continue
			}
			target := make(map[string]any, len(event.Target))
			for key, value := range event.Target {
				if key == "text" || key == "nodeId" || key == "blobPayload" {
					continue
				}
				target[key] = value
			}
			target["graphContentRedacted"] = true
			event.Target = target
		}
	}
	return copy
}

func liveSemanticEvidenceTarget(eventType string, target map[string]any) map[string]any {
	allowed := map[string]struct{}{}
	switch eventType {
	case "semantic-backfill":
		allowed = map[string]struct{}{"force": {}, "limit": {}, "expectedSelected": {}, "minimumGenerated": {}}
	case "semantic-maintenance-await":
		allowed = map[string]struct{}{"timeout": {}, "pollInterval": {}}
	case "semantic-search-assert":
		allowed = map[string]struct{}{"limit": {}, "minimumScore": {}, "expectedResultCount": {}, "requireProvenance": {}, "requireActualRoute": {}, "allPages": {}, "allowWarnings": {}, "expectRebuildFence": {}}
	case "semantic-reliability-assert":
		allowed = map[string]struct{}{"expectRebuildRequired": {}, "maximumUnresolvedGapCount": {}, "requireFreshAtLatest": {}, "minimumSemanticGeneration": {}, "requireDeltaAfterPinned": {}}
	case "semantic-provider-budget-reconcile":
		allowed = map[string]struct{}{"minimumAttempts": {}, "requireTerminal": {}}
	case "semantic-rule-enable":
		allowed = map[string]struct{}{"enabled": {}}
	}
	out := map[string]any{"sensitiveSemanticInputsRedacted": true}
	for key, value := range target {
		if _, ok := allowed[key]; ok {
			out[key] = value
		}
	}
	return out
}

func ResolvedScenarioSHA256(scenario spec.ResolvedScenario) (string, error) {
	return resolvedScenarioSHA256(scenario)
}

func resolvedScenarioSHA256(scenario spec.ResolvedScenario) (string, error) {
	identity := evidenceSafeResolvedScenario(scenario)
	identity.Environment.Driver = ""
	identity.Environment.Namespace = ""
	identity.Environment.KeepOnFailure = false
	identity.Environment.Options = nil
	identity.Cluster.Image = ""
	raw, err := json.Marshal(identity)
	if err != nil {
		return "", fmt.Errorf("marshal resolved scenario identity: %w", err)
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func writeInitialArtifacts(sink *artifacts.Sink, scenario spec.ResolvedScenario, buildIdentity harnessBuildIdentity, nativePlan *processPlan) error {
	if _, err := sink.WriteJSON("harness-build.json", buildIdentity); err != nil {
		return err
	}
	if _, err := sink.WriteJSON("resolved-scenario.json", evidenceSafeResolvedScenario(scenario)); err != nil {
		return err
	}
	resolvedDigest, err := resolvedScenarioSHA256(scenario)
	if err != nil {
		return err
	}
	if _, err := sink.WriteText("resolved-scenario.sha256", resolvedDigest+"\n"); err != nil {
		return err
	}
	if scenario.ProviderProfile != nil {
		if _, err := sink.WriteJSON("provider/provider-profile-resolved.json", scenario.ProviderProfile); err != nil {
			return err
		}
	}
	if nativePlan != nil {
		if _, err := sink.WriteJSON("environment/process-plan.json", nativePlan); err != nil {
			return err
		}
	} else {
		manifests, err := deploy.RenderKubernetesManifests(scenario)
		if err != nil {
			return err
		}
		if _, err := sink.WriteText("manifests/myceld.yaml", manifests.YAML); err != nil {
			return err
		}
	}
	_, err = sink.AppendJSONL("events.jsonl", artifacts.EventNow("run-created", "", "", map[string]any{"scenario": scenario.Metadata.Name}))
	return err
}

func currentHarnessBuildIdentity() harnessBuildIdentity {
	identity := harnessBuildIdentity{ExecutableSHA256: currentExecutableSHA256()}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return identity
	}
	identity.BuildInfoAvailable = true
	identity.GoVersion = info.GoVersion
	identity.ModulePath = info.Main.Path
	identity.ModuleVersion = info.Main.Version
	identity.ModuleSum = info.Main.Sum
	for _, setting := range info.Settings {
		switch setting.Key {
		case "vcs", "vcs.revision", "vcs.time", "vcs.modified":
			if identity.VCS == nil {
				identity.VCS = map[string]string{}
			}
			identity.VCS[setting.Key] = setting.Value
		}
	}
	return identity
}

func liveSemanticScenario(scenario spec.ResolvedScenario) bool {
	return scenario.Semantic != nil && scenario.ProviderProfile != nil && scenario.ProviderProfile.Profile.Mode == provider.ModeLive
}

func graphCommitRestartQualificationScenario(scenario spec.ResolvedScenario) bool {
	return scenario.Metadata.Name == "k3d-graph-commit-restart-qualification"
}

func requiresImmutableBuildProvenance(scenario spec.ResolvedScenario) bool {
	return scenario.ProcedureInference != nil || liveSemanticScenario(scenario) || graphCommitRestartQualificationScenario(scenario)
}

func validHarnessBuildIdentity(identity harnessBuildIdentity) bool {
	if len(identity.ExecutableSHA256) != sha256.Size*2 {
		return false
	}
	if _, err := hex.DecodeString(identity.ExecutableSHA256); err != nil {
		return false
	}
	revision := strings.TrimSpace(identity.VCS["vcs.revision"])
	if len(revision) != 40 {
		return false
	}
	if _, err := hex.DecodeString(revision); err != nil {
		return false
	}
	return identity.VCS["vcs"] == "git" && identity.VCS["vcs.modified"] == "false"
}

func currentExecutableSHA256() string {
	path, err := os.Executable()
	if err != nil {
		return ""
	}
	file, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer file.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return ""
	}
	return hex.EncodeToString(hash.Sum(nil))
}

func writeFinalOracleReport(ctx context.Context, sink *artifacts.Sink, recorder *runRecorder, resources provision.ScenarioResources, assertions map[string]any, live bool, resolution *processCrashResolution) error {
	if recorder == nil {
		return nil
	}
	recorder.mu.Lock()
	acknowledged := append([]oracle.Transaction(nil), recorder.acknowledged...)
	readChecks := append([]map[string]any(nil), recorder.readChecks...)
	failedWrites := recorder.failedWrites
	unresolvedGraphCommits := recorder.unresolvedGraphCommits
	expectedByActor := cloneGraphCountsMap(recorder.expectedByActor)
	unresolvedByActor := cloneGraphCountsMap(recorder.unresolvedByActor)
	recorder.mu.Unlock()
	confirmed := 0
	if resolution != nil {
		confirmed = len(resolution.confirmed)
		expectedByActor = resolution.expectedByActor
		unresolvedByActor = resolution.unresolvedByActor
		unresolvedGraphCommits = resolution.unresolved
	}
	failedReads := 0
	for _, check := range readChecks {
		if ok, _ := check["ok"].(bool); !ok {
			failedReads++
		}
	}
	expectedCounts, err := aggregateExpectedGraphCounts(expectedByActor)
	if err != nil {
		return err
	}
	report := finalOracleReport{
		AcknowledgedTransactions: len(acknowledged),
		ReceiptConfirmedCommits:  confirmed,
		ExpectedCounts:           expectedCounts,
		ExpectedCountsByActor:    expectedByActor,
		UnresolvedCountsByActor:  unresolvedByActor,
		ReadChecks:               len(readChecks),
		FailedReads:              failedReads,
		FailedWrites:             failedWrites,
		UnresolvedGraphCommits:   unresolvedGraphCommits,
		RequiredAssertions:       finalOracleAssertionOptionsFrom(assertions),
	}
	if live {
		report.LiveChecks = runLiveFinalOracleChecksWithUnresolved(ctx, resources, expectedByActor, unresolvedByActor)
	}
	report.OK = report.FailedReads == 0 && report.FailedWrites == 0
	for _, check := range report.LiveChecks {
		if !check.OK {
			report.OK = false
			break
		}
	}
	evaluateFinalOracleAssertions(&report, resources, live)
	if _, err := sink.WriteJSON("oracle/final-report.json", report); err != nil {
		return err
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# Final oracle report\n\n")
	fmt.Fprintf(&b, "- Acknowledged transactions: %d\n", report.AcknowledgedTransactions)
	if resolution != nil {
		fmt.Fprintf(&b, "- Additional receipt-confirmed commits: %d\n", report.ReceiptConfirmedCommits)
	}
	fmt.Fprintf(&b, "- Expected nodes: %d\n", report.ExpectedCounts.Nodes)
	fmt.Fprintf(&b, "- Expected edges: %d\n", report.ExpectedCounts.Edges)
	fmt.Fprintf(&b, "- Failed writes: %d\n", report.FailedWrites)
	fmt.Fprintf(&b, "- Unresolved graph commits: %d\n", report.UnresolvedGraphCommits)
	fmt.Fprintf(&b, "- Read checks: %d\n", report.ReadChecks)
	fmt.Fprintf(&b, "- Failed reads: %d\n", report.FailedReads)
	if len(report.LiveChecks) > 0 {
		fmt.Fprintf(&b, "\n## Live graph checks\n\n")
		for _, check := range report.LiveChecks {
			fmt.Fprintf(&b, "- `%s`: expected nodes=%d, actual nodes=%d, expected edges=%d, actual edges=%d, possible unresolved nodes=%d edges=%d, ok=%t", check.ActorID, check.Expected.Nodes, check.Actual.Nodes, check.Expected.Edges, check.Actual.Edges, check.PossibleUnresolved.Nodes, check.PossibleUnresolved.Edges, check.OK)
			if check.Error != "" {
				fmt.Fprintf(&b, ", error=%s", check.Error)
			}
			fmt.Fprintf(&b, "\n")
		}
	}
	fmt.Fprintf(&b, "\n- Observation OK: %t\n", report.OK)
	fmt.Fprintf(&b, "- Required assertions OK: %t\n", report.AssertionsOK)
	if report.AssertionsSkipped {
		fmt.Fprintf(&b, "- Required assertions skipped: live checks are disabled\n")
	}
	for _, assertionErr := range report.AssertionErrors {
		fmt.Fprintf(&b, "- Assertion error: %s\n", assertionErr)
	}
	if _, err := sink.WriteText("oracle/final-report.md", b.String()); err != nil {
		return err
	}
	if live && !report.AssertionsOK {
		return fmt.Errorf("final oracle assertions failed: %s", strings.Join(report.AssertionErrors, "; "))
	}
	return nil
}

type finalOracleReport struct {
	AcknowledgedTransactions int                         `json:"acknowledgedTransactions"`
	ReceiptConfirmedCommits  int                         `json:"receiptConfirmedCommits,omitempty"`
	ExpectedCounts           oracle.Counts               `json:"expectedCounts"`
	ExpectedCountsByActor    map[string]graphCounts      `json:"expectedCountsByActor,omitempty"`
	UnresolvedCountsByActor  map[string]graphCounts      `json:"unresolvedCountsByActor,omitempty"`
	LiveChecks               []finalOracleLiveCheck      `json:"liveChecks,omitempty"`
	ReadChecks               int                         `json:"readChecks"`
	FailedReads              int                         `json:"failedReads"`
	FailedWrites             int                         `json:"failedWrites"`
	UnresolvedGraphCommits   int                         `json:"unresolvedGraphCommits"`
	OK                       bool                        `json:"ok"`
	RequiredAssertions       finalOracleAssertionOptions `json:"requiredAssertions"`
	AssertionsOK             bool                        `json:"assertionsOk"`
	AssertionsSkipped        bool                        `json:"assertionsSkipped,omitempty"`
	AssertionErrors          []string                    `json:"assertionErrors,omitempty"`
}

type finalOracleAssertionOptions struct {
	RequireConvergedCounts                    bool `json:"requireConvergedCounts"`
	RequireNoAcknowledgedGraphTransactionLoss bool `json:"requireNoAcknowledgedGraphTransactionLoss"`
	RequireNoUnresolvedGraphCommits           bool `json:"requireNoUnresolvedGraphCommits"`
}

func finalOracleAssertionOptionsFrom(assertions map[string]any) finalOracleAssertionOptions {
	final, _ := assertions["final"].(map[string]any)
	return finalOracleAssertionOptions{
		RequireConvergedCounts:                    boolFromMap(final, "requireConvergedCounts"),
		RequireNoAcknowledgedGraphTransactionLoss: boolFromMap(final, "requireNoAcknowledgedGraphTransactionLoss"),
		RequireNoUnresolvedGraphCommits:           boolFromMap(final, "requireNoUnresolvedGraphCommits"),
	}
}

func (o finalOracleAssertionOptions) required() bool {
	return o.RequireConvergedCounts || o.RequireNoAcknowledgedGraphTransactionLoss || o.RequireNoUnresolvedGraphCommits
}

func evaluateFinalOracleAssertions(report *finalOracleReport, resources provision.ScenarioResources, live bool) {
	report.AssertionsOK = true
	if !report.RequiredAssertions.required() {
		return
	}
	if !live {
		report.AssertionsSkipped = true
		return
	}
	expectedChecks := 0
	for _, assignment := range resources.Assignments {
		if (assignment.BehaviorType == "graph-transaction" || assignment.BehaviorType == "import-journal") && assignment.SpaceID != "" && assignment.DomainID != "" && assignment.DaemonAddr != "" {
			expectedChecks++
		}
	}
	if report.RequiredAssertions.RequireNoUnresolvedGraphCommits && report.UnresolvedGraphCommits != 0 {
		report.AssertionErrors = append(report.AssertionErrors, fmt.Sprintf("unresolved graph commits=%d, want 0", report.UnresolvedGraphCommits))
	}
	if len(report.LiveChecks) != expectedChecks || expectedChecks == 0 {
		report.AssertionErrors = append(report.AssertionErrors, fmt.Sprintf("live graph checks=%d, expected graph assignments=%d", len(report.LiveChecks), expectedChecks))
	}
	for _, check := range report.LiveChecks {
		if check.OK && check.Error == "" && graphCountsWithinUnresolvedRange(check.Expected, check.Actual, check.PossibleUnresolved) {
			continue
		}
		message := fmt.Sprintf("actor %s graph counts differ: expected nodes=%d edges=%d, actual nodes=%d edges=%d", check.ActorID, check.Expected.Nodes, check.Expected.Edges, check.Actual.Nodes, check.Actual.Edges)
		if check.Error != "" {
			message += ": " + check.Error
		}
		report.AssertionErrors = append(report.AssertionErrors, message)
	}
	report.AssertionsOK = len(report.AssertionErrors) == 0
}

type finalOracleLiveCheck struct {
	ActorID            string      `json:"actorId"`
	SpaceID            string      `json:"spaceId"`
	DomainID           string      `json:"domainId"`
	DaemonAddr         string      `json:"daemonAddr"`
	Expected           graphCounts `json:"expected"`
	PossibleUnresolved graphCounts `json:"possibleUnresolved,omitempty"`
	Actual             graphCounts `json:"actual"`
	OK                 bool        `json:"ok"`
	Error              string      `json:"error,omitempty"`
}

type graphCounts struct {
	Nodes int `json:"nodes"`
	Edges int `json:"edges"`
}

type finalOracleCountReader func(context.Context, provision.ActorAssignment, graphCounts) (graphCounts, error)

func runLiveFinalOracleChecks(ctx context.Context, resources provision.ScenarioResources, expectedByActor map[string]graphCounts) []finalOracleLiveCheck {
	return runLiveFinalOracleChecksWithReader(ctx, resources, expectedByActor, 20*time.Second, readFinalGraphCounts)
}

func runLiveFinalOracleChecksWithUnresolved(ctx context.Context, resources provision.ScenarioResources, expectedByActor, unresolvedByActor map[string]graphCounts) []finalOracleLiveCheck {
	return runLiveFinalOracleChecksWithUnresolvedAndReader(ctx, resources, expectedByActor, unresolvedByActor, 20*time.Second, readFinalGraphCountsWithUnresolved)
}

func runLiveFinalOracleChecksWithReader(ctx context.Context, resources provision.ScenarioResources, expectedByActor map[string]graphCounts, assignmentTimeout time.Duration, reader finalOracleCountReader) []finalOracleLiveCheck {
	checks := []finalOracleLiveCheck{}
	for _, assignment := range resources.Assignments {
		if (assignment.BehaviorType != "graph-transaction" && assignment.BehaviorType != "import-journal") || assignment.SpaceID == "" || assignment.DomainID == "" || assignment.DaemonAddr == "" {
			continue
		}
		expected := expectedByActor[assignment.ActorID]
		check := finalOracleLiveCheck{ActorID: assignment.ActorID, SpaceID: assignment.SpaceID, DomainID: assignment.DomainID, DaemonAddr: assignment.DaemonAddr, Expected: expected}
		assignmentCtx, assignmentCancel := context.WithTimeout(ctx, assignmentTimeout)
		type countResult struct {
			actual graphCounts
			err    error
		}
		result := make(chan countResult, 1)
		go func() {
			actual, readErr := reader(assignmentCtx, assignment, expected)
			result <- countResult{actual: actual, err: readErr}
		}()
		var actual graphCounts
		var err error
		select {
		case completed := <-result:
			actual = completed.actual
			err = completed.err
		case <-assignmentCtx.Done():
			err = assignmentCtx.Err()
		}
		contextErr := assignmentCtx.Err()
		assignmentCancel()
		check.Actual = actual
		if err == nil && contextErr != nil {
			err = contextErr
		}
		if err != nil {
			check.Error = err.Error()
		} else {
			check.OK = check.Actual == check.Expected
		}
		checks = append(checks, check)
	}
	return checks
}

func runLiveFinalOracleChecksWithUnresolvedAndReader(ctx context.Context, resources provision.ScenarioResources, expectedByActor, unresolvedByActor map[string]graphCounts, assignmentTimeout time.Duration, reader func(context.Context, provision.ActorAssignment, graphCounts, graphCounts) (graphCounts, error)) []finalOracleLiveCheck {
	checks := []finalOracleLiveCheck{}
	for _, assignment := range resources.Assignments {
		if (assignment.BehaviorType != "graph-transaction" && assignment.BehaviorType != "import-journal") || assignment.SpaceID == "" || assignment.DomainID == "" || assignment.DaemonAddr == "" {
			continue
		}
		expected := expectedByActor[assignment.ActorID]
		possible := unresolvedByActor[assignment.ActorID]
		check := finalOracleLiveCheck{ActorID: assignment.ActorID, SpaceID: assignment.SpaceID, DomainID: assignment.DomainID, DaemonAddr: assignment.DaemonAddr, Expected: expected, PossibleUnresolved: possible}
		assignmentCtx, assignmentCancel := context.WithTimeout(ctx, assignmentTimeout)
		type countResult struct {
			actual graphCounts
			err    error
		}
		result := make(chan countResult, 1)
		go func() {
			actual, readErr := reader(assignmentCtx, assignment, expected, possible)
			result <- countResult{actual: actual, err: readErr}
		}()
		var actual graphCounts
		var err error
		select {
		case completed := <-result:
			actual = completed.actual
			err = completed.err
		case <-assignmentCtx.Done():
			err = assignmentCtx.Err()
		}
		contextErr := assignmentCtx.Err()
		assignmentCancel()
		check.Actual = actual
		if err == nil && contextErr != nil {
			err = contextErr
		}
		if err != nil {
			check.Error = err.Error()
		} else {
			check.OK = graphCountsWithinUnresolvedRange(expected, actual, possible)
		}
		checks = append(checks, check)
	}
	return checks
}

func readFinalGraphCounts(ctx context.Context, assignment provision.ActorAssignment, expected graphCounts) (graphCounts, error) {
	if expected.Edges == int(^uint(0)>>1) {
		return graphCounts{}, errors.New("final graph edge count limit overflow")
	}
	return readFinalGraphCountsWithEdgeLimit(ctx, assignment, expected.Edges)
}

func readFinalGraphCountsWithUnresolved(ctx context.Context, assignment provision.ActorAssignment, expected, possible graphCounts) (graphCounts, error) {
	maximum, err := checkedAddGraphCounts(expected, possible)
	if err != nil {
		return graphCounts{}, err
	}
	if maximum.Edges == int(^uint(0)>>1) {
		return graphCounts{}, errors.New("final graph edge count limit overflow")
	}
	return readFinalGraphCountsWithEdgeLimit(ctx, assignment, maximum.Edges)
}

func readFinalGraphCountsWithEdgeLimit(ctx context.Context, assignment provision.ActorAssignment, edgeLimit int) (graphCounts, error) {
	cfg := mycel.Config{Addr: assignment.DaemonAddr, Username: assignment.Username, Password: assignment.Password, ClientName: "mycel-lab-oracle"}
	if assignment.AccessToken != "" {
		cfg.Username = ""
		cfg.Password = ""
		cfg.AccessToken = assignment.AccessToken
		cfg.RefreshToken = assignment.RefreshToken
		cfg.AccessTokenExpireTime = assignment.TokenExpires
	}
	dialOpts := assignment.ApplyTLS(&cfg)
	client, err := mycel.Dial(ctx, cfg, dialOpts...)
	if err != nil {
		return graphCounts{}, err
	}
	defer client.Close()
	nodes, nodeErr := queryCount(ctx, client, assignment.SpaceID, assignment.DomainID, "MATCH (n) RETURN count(n) FETCH FIRST 1 ROW ONLY")
	edges, edgeErr := queryEdgeCount(ctx, client, assignment.SpaceID, assignment.DomainID, edgeLimit)
	actual := graphCounts{Nodes: int(nodes), Edges: int(edges)}
	switch {
	case nodeErr != nil && edgeErr != nil:
		return actual, fmt.Errorf("node count: %v; edge count: %v", nodeErr, edgeErr)
	case nodeErr != nil:
		return actual, fmt.Errorf("node count: %w", nodeErr)
	case edgeErr != nil:
		return actual, fmt.Errorf("edge count: %w", edgeErr)
	default:
		return actual, nil
	}
}

func queryEdgeCount(ctx context.Context, client *mycel.Client, spaceID, domainID string, expected int) (int64, error) {
	sessionID, err := client.OpenSession(ctx, spaceID, domainID)
	if err != nil {
		return 0, err
	}
	defer func() { _ = client.CloseSession(ctx, sessionID) }()
	txID, err := client.BeginReadOnlyTransaction(ctx, sessionID)
	if err != nil {
		return 0, err
	}
	closed := false
	defer func() {
		if !closed {
			_ = client.CloseTransaction(ctx, txID)
		}
	}()
	var count int64
	pageToken := ""
	seenTokens := map[string]struct{}{}
	for {
		remaining := int64(expected+1) - count
		if remaining <= 0 {
			break
		}
		pageSize := int32(1000)
		if remaining < int64(pageSize) {
			pageSize = int32(remaining)
		}
		callCtx, cancel := client.AuthCallContext(ctx)
		response, listErr := client.Graph.ListEdges(callCtx, &clientv1.ListEdgesRequest{TransactionId: txID, PageSize: pageSize, PageToken: pageToken})
		cancel()
		if listErr != nil {
			return 0, listErr
		}
		count += int64(len(response.GetEdges()))
		next := response.GetNextPageToken()
		if next == "" {
			break
		}
		if _, duplicate := seenTokens[next]; duplicate {
			return 0, fmt.Errorf("list edges returned repeated page token")
		}
		seenTokens[next] = struct{}{}
		pageToken = next
	}
	if err := client.CloseTransaction(ctx, txID); err != nil {
		return 0, err
	}
	closed = true
	return count, nil
}

func queryCount(ctx context.Context, client *mycel.Client, spaceID, domainID, gql string) (int64, error) {
	res, err := client.QueryGQLReadOnly(ctx, spaceID, domainID, gql, 1)
	if err != nil {
		return 0, err
	}
	return countFromResult(res)
}

func countFromResult(res *clientv1.QueryResult) (int64, error) {
	rows := res.GetRows()
	if len(rows) != 1 {
		return 0, fmt.Errorf("count query returned %d rows", len(rows))
	}
	field := rows[0].GetFields()["count"]
	if field == nil || field.GetScalar() == nil {
		for _, v := range rows[0].GetFields() {
			if v.GetScalar() != nil {
				field = v
				break
			}
		}
	}
	if field == nil || field.GetScalar() == nil {
		return 0, fmt.Errorf("count query did not return a scalar count")
	}
	n := field.GetScalar().GetNumberValue()
	if math.Trunc(n) != n {
		return 0, fmt.Errorf("count query returned non-integer %v", n)
	}
	return int64(n), nil
}

func cloneGraphCountsMap(in map[string]graphCounts) map[string]graphCounts {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]graphCounts, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func graphCountsWithinUnresolvedRange(expected, actual, possible graphCounts) bool {
	maximum, err := checkedAddGraphCounts(expected, possible)
	if err != nil {
		return false
	}
	return actual.Nodes >= expected.Nodes && actual.Nodes <= maximum.Nodes && actual.Edges >= expected.Edges && actual.Edges <= maximum.Edges
}

func aggregateExpectedGraphCounts(expectedByActor map[string]graphCounts) (oracle.Counts, error) {
	var total graphCounts
	for _, expected := range expectedByActor {
		var err error
		total, err = checkedAddGraphCounts(total, expected)
		if err != nil {
			return oracle.Counts{}, err
		}
	}
	return oracle.Counts{Nodes: total.Nodes, Edges: total.Edges}, nil
}

func checkedAddGraphCounts(current, delta graphCounts) (graphCounts, error) {
	maximumInt := int(^uint(0) >> 1)
	if current.Nodes < 0 || current.Edges < 0 || delta.Nodes < 0 || delta.Edges < 0 || delta.Nodes > maximumInt-current.Nodes || delta.Edges > maximumInt-current.Edges {
		return graphCounts{}, errors.New("expected graph counts overflow")
	}
	return graphCounts{Nodes: current.Nodes + delta.Nodes, Edges: current.Edges + delta.Edges}, nil
}

func countTransactionOps(tx oracle.Transaction) graphCounts {
	var counts graphCounts
	for _, op := range tx.Operations {
		switch op.Type {
		case "createNode":
			counts.Nodes++
		case "createEdge":
			counts.Edges++
		}
	}
	return counts
}

func finalize(ctx context.Context, st store.Store, sink *artifacts.Sink, result Result, status RunStatus, runErr error) (Result, error) {
	result.Status = status
	result.FinishedAt = time.Now().UTC()
	for i := range result.Phases {
		if result.Phases[i].Status == PhasePending || result.Phases[i].Status == PhaseRunning {
			_ = Transition(&result.Phases[i], PhaseAborted, result.FinishedAt)
		}
	}
	if runErr != nil {
		if redactor, ok := sink.Sanitizer().(*provider.Redactor); ok {
			runErr = errors.New(redactor.SanitizeText(runErr.Error()))
		}
	}
	var artifactPaths []string
	writeResultAndSummary := func() error {
		artifactPaths = artifactPaths[:0]
		path, err := sink.WriteJSON("result.json", result)
		if err != nil {
			return fmt.Errorf("write result artifact: %w", err)
		}
		artifactPaths = append(artifactPaths, path)
		summary := report.RunSummary{RunID: result.RunID, ScenarioName: result.ScenarioName, Status: string(result.Status), StartedAt: result.StartedAt, FinishedAt: result.FinishedAt, DryRun: result.DryRun, Artifacts: append([]string(nil), artifactPaths...), FailureCategory: result.FailureCategory}
		for _, phase := range result.Phases {
			actualDuration := time.Duration(0)
			if !phase.StartedAt.IsZero() && !phase.FinishedAt.IsZero() {
				actualDuration = phase.FinishedAt.Sub(phase.StartedAt).Round(time.Millisecond)
			}
			summary.Phases = append(summary.Phases, report.PhaseSummary{Name: phase.Name, Status: string(phase.Status), PlannedDuration: phase.Duration, ActualDuration: actualDuration})
		}
		path, err = sink.WriteText("summary.md", report.Markdown(summary))
		if err != nil {
			return fmt.Errorf("write summary artifact: %w", err)
		}
		artifactPaths = append(artifactPaths, path)
		return nil
	}
	if err := writeResultAndSummary(); err != nil {
		runErr = errors.Join(runErr, err)
		result.Status = RunFailed
	}
	redactor, _ := sink.Sanitizer().(*provider.Redactor)
	scanner, scannerErr := provider.NewScanner(redactor, provider.DefaultScanLimits())
	var scanReport provider.ScanReport
	if scannerErr == nil {
		scanReport, scannerErr = scanner.Scan(sink.Root())
	}
	if scannerErr != nil {
		scanReport.OK = false
		if quarantineErr := quarantineArtifactRoot(sink); quarantineErr != nil {
			runErr = errors.Join(runErr, fmt.Errorf("quarantine unscannable artifact root: %w", quarantineErr))
		}
		runErr = errors.Join(runErr, fmt.Errorf("artifact redaction scan failed: %w", scannerErr))
		result.Status = RunFailed
	} else if !scanReport.OK {
		if quarantineErr := quarantineUnsafeArtifacts(sink, scanReport.Findings); quarantineErr != nil {
			runErr = errors.Join(runErr, fmt.Errorf("quarantine unsafe artifacts: %w", quarantineErr))
		}
		runErr = errors.Join(runErr, fmt.Errorf("artifact redaction scan found %d prohibited value(s)", len(scanReport.Findings)))
		result.Status = RunFailed
	}
	var scanArtifactPath string
	if path, err := sink.WriteJSON("redaction-scan.json", scanReport); err == nil {
		scanArtifactPath = path
		artifactPaths = append(artifactPaths, path)
	} else {
		runErr = errors.Join(runErr, fmt.Errorf("write redaction scan report: %w", err))
		result.Status = RunFailed
	}
	if result.Status != status {
		if err := writeResultAndSummary(); err != nil {
			runErr = errors.Join(runErr, err)
		}
		if scanArtifactPath != "" {
			artifactPaths = append(artifactPaths, scanArtifactPath)
		}
	}
	if st != nil {
		_ = st.FinishRun(ctx, result.RunID, string(result.Status))
		for _, artifactPath := range artifactPaths {
			_ = st.AppendArtifact(ctx, store.RunArtifact{RunID: result.RunID, Type: "file", Path: artifactPath, Metadata: []byte(`{}`)})
		}
	}
	if runErr != nil {
		return result, runErr
	}
	return result, nil
}

type phaseOracleSnapshot struct {
	AcknowledgedTransactions int
	SuccessfulReads          int
}

func assertPhaseOracleProgress(assertions map[string]any, before, after phaseOracleSnapshot, live bool) error {
	if !boolFromMap(assertions, "requireWorkloadProgress") || !live {
		return nil
	}
	var failures []string
	if delta := after.AcknowledgedTransactions - before.AcknowledgedTransactions; delta <= 0 {
		failures = append(failures, "no graph transactions were acknowledged during the phase")
	}
	if delta := after.SuccessfulReads - before.SuccessfulReads; delta <= 0 {
		failures = append(failures, "no graph reads succeeded during the phase")
	}
	if len(failures) > 0 {
		return fmt.Errorf("phase workload progress assertion failed: %s", strings.Join(failures, "; "))
	}
	return nil
}

type runRecorder struct {
	store                 store.Store
	sink                  *artifacts.Sink
	runID                 string
	budget                *provider.Ledger
	budgetCancel          context.CancelFunc
	harnessIdentity       harnessBuildIdentity
	graphCommitEvidence   *actors.GraphCommitEvidence
	processCommitOutcomes *actors.ProcessCommitOutcomeEvidence
	crashRouteByActor     map[string]int // immutable after actor startup
	crashProgress         [3]events.CrashWorkloadProgress

	recordingGate sync.RWMutex
	disabled      bool

	mu                     sync.Mutex
	budgetErr              error
	acknowledged           []oracle.Transaction
	expectedByActor        map[string]graphCounts
	unresolvedByActor      map[string]graphCounts
	processAmbiguousWrites map[actors.ProcessCommitRef]oracle.Transaction
	readChecks             []map[string]any
	successfulReads        int
	failedWrites           int
	unresolvedGraphCommits int
}

func reserveProviderOperation(ctx context.Context, ledger *provider.Ledger) (context.Context, func() error, error) {
	if ledger == nil {
		return ctx, func() error { return nil }, nil
	}
	reservation, err := ledger.Reserve(ctx, provider.Demand{Operations: 1})
	if err != nil {
		return nil, nil, err
	}
	requestCtx, cancel := ledger.RequestContext(ctx)
	return requestCtx, func() error {
		cancel()
		cause := context.Cause(requestCtx)
		reservation.Release()
		switch {
		case errors.Is(cause, provider.ErrRequestTimeout):
			ledger.Close("operation deadline reached")
			return fmt.Errorf("%w: operation deadline reached", provider.ErrBudgetExhausted)
		case errors.Is(cause, provider.ErrTotalTimeout):
			ledger.Close("total timeout reached")
			return fmt.Errorf("%w: total timeout reached", provider.ErrBudgetExhausted)
		default:
			return nil
		}
	}, nil
}

func (r *runRecorder) reserveOperation(ctx context.Context) (context.Context, func(), error) {
	operationCtx, release, err := reserveProviderOperation(ctx, r.budget)
	if err != nil {
		r.recordBudgetError(err)
		return nil, nil, err
	}
	return operationCtx, func() {
		if err := release(); err != nil {
			r.recordBudgetError(err)
		}
	}, nil
}

func (r *runRecorder) recordBudgetError(err error) {
	r.mu.Lock()
	if r.budgetErr == nil {
		r.budgetErr = err
	}
	r.mu.Unlock()
	if r.budgetCancel != nil {
		r.budgetCancel()
	}
}

func (r *runRecorder) ReserveActorOperation(ctx context.Context, _, _ string) (context.Context, func(), error) {
	return r.reserveOperation(ctx)
}

func (r *runRecorder) ReserveRuntimeOperation(ctx context.Context, _, _ string) (context.Context, func(), error) {
	return r.reserveOperation(ctx)
}

func (r *runRecorder) budgetError() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.budgetErr
}

func (r *runRecorder) oracleSnapshot() phaseOracleSnapshot {
	if r == nil {
		return phaseOracleSnapshot{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return phaseOracleSnapshot{AcknowledgedTransactions: len(r.acknowledged), SuccessfulReads: r.successfulReads}
}

func (r *runRecorder) Disable() {
	if r == nil {
		return
	}
	r.recordingGate.Lock()
	defer r.recordingGate.Unlock()
	if r.disabled {
		return
	}
	r.disabled = true
	r.sink.DisableWrites()
}

func (r *runRecorder) beginRecording() bool {
	r.recordingGate.RLock()
	if r.disabled {
		r.recordingGate.RUnlock()
		return false
	}
	return true
}

func (r *runRecorder) endRecording() {
	r.recordingGate.RUnlock()
}

func (r *runRecorder) RecordAmbiguousGraphCommit(target actors.AmbiguousGraphCommit) {
	if (r.graphCommitEvidence == nil && r.processCommitOutcomes == nil) || !r.beginRecording() {
		return
	}
	defer r.endRecording()
	r.graphCommitEvidence.Record(target)
	if r.processCommitOutcomes != nil {
		r.processCommitOutcomes.Record(target)
	}
}

func (r *runRecorder) RecordActorEvent(ctx context.Context, event actors.ActorEvent) error {
	if !r.beginRecording() {
		return errors.New("run recorder is disabled")
	}
	defer r.endRecording()
	safeEvent := actors.EvidenceSafeActorEvent(event)
	if err := appendEvent(ctx, r.store, r.sink, r.runID, artifacts.EventNow(event.Type, "", event.ActorID, safeEvent)); err != nil {
		return err
	}
	switch event.Type {
	case "graph-transaction-acknowledged":
		r.mu.Lock()
		if r.expectedByActor == nil {
			r.expectedByActor = map[string]graphCounts{}
		}
		counts := countTransactionOps(event.Transaction)
		current := r.expectedByActor[event.ActorID]
		updated, err := checkedAddGraphCounts(current, counts)
		if err != nil {
			r.mu.Unlock()
			return err
		}
		r.acknowledged = append(r.acknowledged, event.Transaction)
		r.expectedByActor[event.ActorID] = updated
		r.mu.Unlock()
		_, _ = r.sink.AppendJSONL("actors/acknowledged-commits.jsonl", actors.EvidenceSafeTransactionSummary(event.Transaction))
		_ = appendMetric(ctx, r.store, r.sink, r.runID, "commits", 1, map[string]any{"actorId": event.ActorID, "groupName": event.GroupName})
		_ = appendMetric(ctx, r.store, r.sink, r.runID, "transaction_latency_ms", 0, map[string]any{"actorId": event.ActorID})
	case "graph-transaction-commit-unresolved":
		r.mu.Lock()
		r.unresolvedGraphCommits++
		if r.unresolvedByActor == nil {
			r.unresolvedByActor = map[string]graphCounts{}
		}
		counts := countTransactionOps(event.Transaction)
		current := r.unresolvedByActor[event.ActorID]
		updated, err := checkedAddGraphCounts(current, counts)
		if err != nil {
			r.mu.Unlock()
			return err
		}
		r.unresolvedByActor[event.ActorID] = updated
		if r.processCommitOutcomes != nil && len(r.processAmbiguousWrites) < actors.ProcessCommitOutcomeLimit {
			if ref, ok := actors.ProcessCommitRefFromEvent(event); ok {
				if r.processAmbiguousWrites == nil {
					r.processAmbiguousWrites = make(map[actors.ProcessCommitRef]oracle.Transaction)
				}
				r.processAmbiguousWrites[ref] = event.Transaction
			}
		}
		r.mu.Unlock()
		_ = appendMetric(ctx, r.store, r.sink, r.runID, "unresolved_graph_commits", 1, map[string]any{"actorId": event.ActorID, "groupName": event.GroupName, "class": event.Transaction.ErrorClass})
	case "graph-transaction-failed":
		if event.Transaction.ErrorClass == "permanent" {
			r.mu.Lock()
			r.failedWrites++
			r.mu.Unlock()
		}
		_ = appendMetric(ctx, r.store, r.sink, r.runID, "write_failures", 1, map[string]any{"actorId": event.ActorID, "groupName": event.GroupName, "class": event.Transaction.ErrorClass})
	case "graph-read-check":
		payload := map[string]any{"actorId": event.ActorID, "groupName": event.GroupName, "time": time.Now().UTC()}
		for k, v := range safeEvent.Payload {
			payload[k] = v
		}
		r.mu.Lock()
		r.readChecks = append(r.readChecks, payload)
		if ok, _ := payload["ok"].(bool); ok {
			r.successfulReads++
		}
		r.mu.Unlock()
		_, _ = r.sink.AppendJSONL("actors/read-checks.jsonl", payload)
		if ok, _ := payload["ok"].(bool); !ok {
			_ = appendMetric(ctx, r.store, r.sink, r.runID, "read_failures", 1, map[string]any{"actorId": event.ActorID, "groupName": event.GroupName, "class": payload["class"]})
		}
	}
	r.trackCrashProgress(event)
	return nil
}

func (r *runRecorder) RecordRuntimeEvent(ctx context.Context, record events.Record) error {
	if !r.beginRecording() {
		return errors.New("run recorder is disabled")
	}
	defer r.endRecording()
	if record.EventType == spec.SemanticScalingEvent {
		if report, ok := record.Payload["semanticSearchScaling"].(semanticbench.Report); ok && report.RunID != "" {
			if err := r.writeSemanticScalingReport(report); err != nil {
				return err
			}
			delete(record.Payload, "semanticSearchScaling")
			record.Payload["measurementStatus"] = report.Status
			record.Payload["measurementReason"] = report.Reason
		}
	}
	if err := appendEvent(ctx, r.store, r.sink, r.runID, events.ArtifactEvent(record)); err != nil {
		return err
	}
	if record.Type == "event-started" && (record.EventType == "pod-restart" || record.EventType == "rolling-restart") {
		_ = appendMetric(ctx, r.store, r.sink, r.runID, "pod_restarts", 1, map[string]any{"phase": record.PhaseName, "eventType": record.EventType})
	}
	if err := r.recordRuntimeExpectedGraphCounts(record); err != nil {
		return err
	}
	return nil
}

func (r *runRecorder) recordRuntimeExpectedGraphCounts(record events.Record) error {
	if record.Type != "event-completed" || record.EventType != "system-backup-fixture" {
		return nil
	}
	if dryRun, _ := record.Payload["dryRun"].(bool); dryRun {
		return nil
	}
	actorID, _ := record.Target["actorId"].(string)
	actorID = strings.TrimSpace(actorID)
	if actorID == "" {
		actorID, _ = record.Target["sourceActorId"].(string)
		actorID = strings.TrimSpace(actorID)
	}
	fixture, ok := record.Payload["systemBackup"].(events.SystemBackupOperationResult)
	repeat, _ := record.Payload["repeat"].(int)
	maximumInt := int64(^uint(0) >> 1)
	if strings.TrimSpace(actorID) == "" || !ok || fixture.FixtureNodes <= 0 || fixture.FixtureEdges < 0 || repeat < 1 || fixture.FixtureNodes > maximumInt/int64(repeat) || fixture.FixtureEdges > maximumInt/int64(repeat) {
		return errors.New("system-backup fixture expected graph counts are unavailable")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.expectedByActor == nil {
		r.expectedByActor = map[string]graphCounts{}
	}
	current := r.expectedByActor[actorID]
	updated, err := checkedAddGraphCounts(current, graphCounts{Nodes: int(fixture.FixtureNodes) * repeat, Edges: int(fixture.FixtureEdges) * repeat})
	if err != nil {
		return err
	}
	r.expectedByActor[actorID] = updated
	return nil
}

func quarantineArtifactRoot(sink *artifacts.Sink) error {
	if err := os.RemoveAll(sink.Root()); err != nil {
		return err
	}
	return os.MkdirAll(sink.Root(), 0o700)
}

func quarantineUnsafeArtifacts(sink *artifacts.Sink, findings []provider.Finding) error {
	seen := make(map[string]struct{}, len(findings))
	for _, finding := range findings {
		name := filepath.FromSlash(finding.Path)
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		path := filepath.Join(sink.Root(), name)
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
		if _, err := sink.WriteText(name, "[REDACTED: unsafe artifact removed]\n"); err != nil {
			return err
		}
	}
	return nil
}

func appendMetric(ctx context.Context, st store.Store, sink *artifacts.Sink, runID, name string, value float64, labels map[string]any) error {
	if labels == nil {
		labels = map[string]any{}
	}
	clean, err := sink.Sanitize(labels)
	if err != nil {
		return err
	}
	labels, _ = clean.(map[string]any)
	labelJSON, _ := json.Marshal(labels)
	record := map[string]any{"runId": runID, "name": name, "value": value, "labels": labels, "time": time.Now().UTC()}
	if _, err := sink.AppendJSONL("metrics.jsonl", record); err != nil {
		return err
	}
	if st != nil {
		return st.AppendMetric(ctx, store.RunMetric{RunID: runID, Name: name, Value: value, Labels: labelJSON})
	}
	return nil
}

func runBoundedCleanupAttempts(maxAttempts int, timeout time.Duration, cleanup func(context.Context) error) (attempts int, inFlight bool, err error) {
	if maxAttempts < 1 {
		return 0, false, errors.New("cleanup attempts must be positive")
	}
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		attemptCtx, cancel := context.WithTimeout(context.Background(), timeout)
		completed, operationErr := runOperationBounded(attemptCtx, cleanup)
		cancel()
		if !completed {
			return attempt, true, operationErr
		}
		lastErr = operationErr
		if lastErr == nil {
			return attempt, false, nil
		}
	}
	return maxAttempts, false, lastErr
}

func appendEvent(ctx context.Context, st store.Store, sink *artifacts.Sink, runID string, event artifacts.Event) error {
	clean, err := sink.Sanitize(event.Payload)
	if err != nil {
		return err
	}
	event.Payload = clean
	if _, err := sink.AppendJSONL("events.jsonl", event); err != nil {
		return err
	}
	if st != nil {
		payload, _ := json.Marshal(event.Payload)
		if len(payload) == 0 || string(payload) == "null" {
			payload = []byte(`{}`)
		}
		return st.AppendEvent(ctx, store.RunEvent{RunID: runID, PhaseName: event.PhaseName, EventType: event.Type, ActorID: event.ActorID, Payload: payload})
	}
	return nil
}

func sanitizedJSON(sink *artifacts.Sink, value any) ([]byte, error) {
	clean, err := sink.Sanitize(value)
	if err != nil {
		return nil, err
	}
	return json.Marshal(clean)
}

func safeName(name string) string {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" {
		return "run"
	}
	var b strings.Builder
	lastDash := false
	for _, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			lastDash = false
			continue
		}
		if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}

var ErrAborted = errors.New("run aborted")
