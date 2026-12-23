package runner

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/MycelDB/mycel-lab/internal/reliability/actors"
	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/events"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
)

// processPlan records requested topology without exporting the binary path.
type processPlan struct {
	RequestedDriver string `json:"requestedDriver"`
	Nodes           int    `json:"nodes"`
	PartitionCount  int    `json:"partitionCount"`
	ReplicaFactor   int    `json:"replicaFactor"`
	BinarySpecified bool   `json:"binarySpecified"`
	RestartPhase    string `json:"restartPhase,omitempty"`
}

func validateProcessPlan(scenario spec.ResolvedScenario, opts Options) (*processPlan, error) {
	if opts.EnvironmentDriver != nil && opts.EnvironmentDriver.Name() == spec.ProcessEnvironmentDriver {
		return nil, errors.New("injecting a native process driver is not supported")
	}
	if scenario.Environment.Driver != spec.ProcessEnvironmentDriver {
		for _, phase := range scenario.Phases {
			for _, event := range phase.Events {
				if spec.IsProcessLifecycleEvent(event.Type) || (event.Type == "node-restart" && events.ProcessFollowerGroup(event.Target) != "") {
					return nil, fmt.Errorf("phase %q: event %q requires environment driver process", phase.Name, event.Type)
				}
			}
		}
		return nil, nil
	}
	if opts.ReleaseBundle != nil || opts.releaseCandidateGate || hermeticCandidateScenario(scenario.Metadata.Name) || graphCommitRestartQualificationScenario(scenario) {
		return nil, errors.New("process is not supported for release bundles or image qualification")
	}
	if strings.TrimSpace(opts.ImageOverride) != "" {
		return nil, errors.New("process does not support --image; use a local binary")
	}
	semanticDebug := false
	if value, ok := scenario.Environment.Options["semanticDebug"].(bool); ok {
		semanticDebug = value
	}
	if !semanticDebug && (scenario.Semantic != nil || scenario.ProcedureInference != nil || scenario.ProviderProfile != nil || scenario.ProviderProfileRef != "") {
		return nil, errors.New("process supports only graph workloads without a provider profile")
	}
	cluster := scenario.Cluster
	if cluster.Nodes != 1 && cluster.Nodes != 3 && cluster.Nodes != 5 {
		return nil, errors.New("process requires 1, 3, or 5 nodes")
	}
	raft := cluster.Raft
	if raft.NodeCount != cluster.Nodes || raft.ReplicaFactor != cluster.Nodes || raft.PartitionCount < 1 || raft.PartitionCount == math.MaxInt {
		return nil, errors.New("process requires full Raft placement (nodes = nodeCount = replicaFactor) and a positive partition count")
	}
	if raft.LocalNodeIDMode != "" && raft.LocalNodeIDMode != "ordinal" {
		return nil, errors.New("process requires ordinal Raft node identities")
	}
	for key := range cluster.Env {
		// The shared three-node profile declares a container fixture secret.
		// A native allocation must generate its own, not apply that value.
		if key != "MYCELD_ACCESS_TOKEN_SIGNING_SECRET_B64" {
			return nil, fmt.Errorf("process does not support cluster.env key %q", key)
		}
	}
	readerCounts := make(map[string]int)
	for _, group := range scenario.ActorGroups {
		switch group.Profile.Behavior["type"] {
		case "graph-transaction":
			if _, err := actors.GraphProfileFromBehavior(group.Profile.Behavior); err != nil {
				return nil, fmt.Errorf("process actor group %q: %w", group.Name, err)
			}
		case "gql-read":
			readerCounts[group.Name] = group.Count
		case "semantic-control":
			if !semanticDebug {
				return nil, fmt.Errorf("process actor group %q requires semanticDebug", group.Name)
			}
		default:
			return nil, fmt.Errorf("process actor group %q requires graph-transaction or gql-read behavior", group.Name)
		}
		if !validProcessRateMode(group.Rate.Mode) {
			return nil, fmt.Errorf("process actor group %q requires group-total or per-actor rate mode", group.Name)
		}
	}
	if len(readerCounts) > 0 {
		// The scheduler silently uses a no-op for a GQL actor without a
		// provisioning assignment. Use the real planner to reject that case.
		resources, err := provision.PlanScenario(scenario, provision.Options{DryRun: true})
		if err != nil {
			return nil, err
		}
		for _, assignment := range resources.Assignments {
			if assignment.BehaviorType == "gql-read" {
				readerCounts[assignment.GroupName]--
			}
		}
		for _, group := range scenario.ActorGroups {
			if readerCounts[group.Name] != 0 {
				return nil, fmt.Errorf("process GQL reader group %q requires a prior graph writer target group", group.Name)
			}
		}
	}
	capabilities := env.ProcessPlanningCapabilities()
	for _, phase := range scenario.Phases {
		for group, override := range phase.ActorGroupOverrides {
			if !validProcessRateMode(override.Rate.Mode) {
				return nil, fmt.Errorf("process phase %q actor group %q requires group-total or per-actor rate mode", phase.Name, group)
			}
		}
		for _, event := range phase.Events {
			if semanticDebug && strings.HasPrefix(event.Type, "semantic-") {
				continue // semantic events use direct authenticated native endpoints
			}
			if event.Type == spec.ProcessCrashSoakEvent {
				continue // checked by the shared crash planner before process selection
			}
			if err := events.ValidateProcessEvent(event, cluster, capabilities); err != nil {
				return nil, fmt.Errorf("process phase %q event %q: %w", phase.Name, event.Type, err)
			}
		}
	}
	var restartPhase string
	if !opts.DryRun {
		if opts.ConsoleEndpoints || opts.ConsolePortBase != 0 {
			return nil, errors.New("process does not expose Console endpoints or accept port overrides")
		}
		if err := env.ValidateLiveProcessTopology(cluster); err != nil {
			return nil, err
		}
		if err := env.ValidateLiveProcessCapabilities(cluster.Nodes, scenario.Environment.Capabilities.Required); err != nil {
			return nil, err
		}
		if !semanticDebug {
			var err error
			restartPhase, err = validateLiveProcessRestart(scenario, opts)
			if err != nil {
				return nil, err
			}
		}
		if err := env.RequireDestructiveConfirmation(env.Options{ConfirmDestructive: opts.ConfirmDestructive}); err != nil {
			return nil, err
		}
	}
	if _, _, err := env.SelectDriver(scenario.Environment, env.DriverSelectionOptions{DryRun: opts.DryRun}); err != nil {
		return nil, err
	}
	_, specified := scenario.Environment.Options["binary"]
	return &processPlan{
		RequestedDriver: spec.ProcessEnvironmentDriver, Nodes: cluster.Nodes, PartitionCount: raft.PartitionCount,
		ReplicaFactor: raft.ReplicaFactor, BinarySpecified: specified, RestartPhase: restartPhase,
	}, nil
}

// Native restart checks quiesce writers so later updates cannot hide a missing
// pre-stop record. Three-voter restart separately samples survivor reads.
func validateLiveProcessRestart(scenario spec.ResolvedScenario, opts Options) (string, error) {
	for i, phase := range scenario.Phases {
		if len(phase.Events) == 0 || (len(phase.Events) == 1 && phase.Events[0].Type == spec.ProcessCrashSoakEvent) {
			continue
		}
		for _, event := range phase.Events {
			if event.Type != "node-restart" {
				return "", fmt.Errorf("process live phase %q: %w: other lifecycle events are planning-only", phase.Name, env.ErrUnsupportedCapability)
			}
			if scenario.Cluster.Nodes == 3 && events.ProcessFollowerGroup(event.Target) == "" {
				return "", fmt.Errorf("process live phase %q: %w: three-voter restart requires an observed follower and explicit groupId", phase.Name, env.ErrUnsupportedCapability)
			}
		}
		event := phase.Events[0]
		if i == 0 || i != len(scenario.Phases)-1 || len(phase.Events) != 1 || event.Repeat > 1 || event.Duration.Duration != 0 || event.Interval.Duration != 0 || len(phase.ActorGroupOverrides) != 0 || boolFromMap(phase.Assertions, "requireWorkloadProgress") {
			return "", errors.New("process supports one node-restart as the only event in the terminal phase after workload; no phase workload or repeat")
		}
		if opts.EventRuntime != nil || opts.ActorFactory != nil {
			return "", errors.New("process restart requires the real runner event and actor implementations")
		}
		if len(scenario.ActorGroups) != 1 || scenario.ActorGroups[0].Count != 1 || scenario.ActorGroups[0].Profile.Behavior["type"] != "graph-transaction" || scenario.ActorGroups[0].Rate.CommitsPerSecond <= 0 {
			return "", errors.New("process restart requires one real graph writer")
		}
		final := finalOracleAssertionOptionsFrom(scenario.Assertions)
		if !final.RequireConvergedCounts || !final.RequireNoAcknowledgedGraphTransactionLoss || !final.RequireNoUnresolvedGraphCommits || !finalClusterAssertionOptions(scenario.Assertions).RequireHealthyCluster {
			return "", errors.New("process restart requires final health, converged counts, no acknowledged loss and zero unresolved commits")
		}
		return phase.Name, nil
	}
	return "", nil
}

func validProcessRateMode(mode string) bool {
	return mode == "" || mode == "group-total" || mode == "per-actor"
}

func bindProcessRun(ctx context.Context, driver env.EnvironmentDriver, sink *artifacts.Sink, addSecrets func(...string)) (context.Context, context.CancelFunc) {
	if native, ok := driver.(*env.ProcessDriver); ok {
		native.SetEvidence(sink, addSecrets)
		return signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	}
	return ctx, func() {}
}

// processProvisioning adapts the driver's borrowed routes to the existing
// provisioning and cleanup options. The driver does not provision actors.
func processProvisioning(driver env.EnvironmentDriver, handle env.Environment, addSecrets func(...string)) (provision.Options, error) {
	native, ok := driver.(*env.ProcessDriver)
	if !ok {
		return provision.Options{}, nil
	}
	endpoints, err := native.Provisioning(handle)
	if err != nil {
		return provision.Options{}, err
	}
	opts := provision.Options{VerifiedEndpoints: make(map[string]provision.VerifiedEndpoint, len(endpoints)),
		ProviderSecretObserver: func(secret string) { addSecrets(secret) }}
	for _, endpoint := range endpoints {
		opts.VerifiedEndpoints[endpoint.Addr] = provision.VerifiedEndpoint{Admin: endpoint.Admin, TLSCAFile: endpoint.TLSCAFile}
	}
	return opts, nil
}

func runProcessRestartPhase(ctx context.Context, sink *artifacts.Sink, scenario spec.ResolvedScenario, phase spec.PhaseSpec,
	resources provision.ScenarioResources, recorder *runRecorder, runtime events.Runtime, stopActors func() error) error {
	if err := stopActors(); err != nil {
		return err
	}
	if err := recorder.budgetError(); err != nil {
		return err
	}
	return runProcessRestartOracle(ctx, sink, scenario, resources, recorder, func(read env.ProcessFollowerRead) error {
		if scenario.Cluster.Nodes == 1 {
			return runtime.ExecutePhaseEvents(ctx, phase, false, recorder)
		}
		driverRuntime, ok := runtime.(*events.DriverRuntime)
		if !ok {
			return errors.New("process follower restart requires the driver event runtime")
		}
		return driverRuntime.ExecuteProcessFollowerRestart(ctx, phase, recorder, read)
	})
}
