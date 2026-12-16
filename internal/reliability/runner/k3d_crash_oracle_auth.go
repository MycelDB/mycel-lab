package runner

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/MycelDB/mycel-lab/internal/reliability/actors"
	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
)

func writeK3DCrashFinalOracle(ctx context.Context, sink *artifacts.Sink, scenario spec.ResolvedScenario,
	resources provision.ScenarioResources, recorder *runRecorder, resolution *processCrashResolution, routes []string, addSecrets func(...string),
) error {
	readback, err := k3dCrashFinalOracleResources(ctx, resources, recorder.crashRouteByActor, routes, addSecrets)
	if err != nil {
		return err
	}
	countErr := writeFinalOracleReport(ctx, sink, recorder, readback, scenario.Assertions, true, resolution)
	return errors.Join(countErr, writeCrashInventory(ctx, sink, scenario, readback, recorder, "k3d", resolution))
}

func readK3DCrashCommitOutcomes(ctx context.Context, sink *artifacts.Sink, recorder *runRecorder, resources provision.ScenarioResources,
	routes []string, snapshot func(string) (env.EndpointForwardSnapshot, bool),
) (actors.ProcessCommitOutcomeReport, error) {
	indices, err := k3dCrashWriterRouteIndices(resources.Assignments, recorder.crashRouteByActor, routes)
	if err != nil {
		return actors.ProcessCommitOutcomeReport{}, err
	}
	writers := make(map[string]provision.ActorAssignment, len(indices))
	for _, index := range indices {
		a := resources.Assignments[index]
		writers[a.ActorID] = a
	}
	report, err := writeCrashCommitOutcomeReport(ctx, sink, "diagnostics/k3d-commit-outcome.json", func(probeCtx context.Context) (actors.ProcessCommitOutcomeReport, bool) {
		return recorder.processCommitOutcomes.ProbeK3D(probeCtx, writers, routes, func(ordinal int, addr string) uint64 {
			if snapshot == nil {
				return 0
			}
			node := fmt.Sprintf("myceld-%d", ordinal)
			forward, ok := snapshot(node)
			if !ok || !forward.Ready || forward.NodeName != node || forward.DaemonAddr != addr {
				return 0
			}
			return forward.Generation
		})
	})
	if err != nil {
		return report, err
	}
	recorder.mu.Lock()
	unresolved := recorder.unresolvedGraphCommits
	recorder.mu.Unlock()
	if len(report.Checks)+report.Omitted != unresolved {
		return report, errors.New("k3d commit outcome targets do not account for every recorded ambiguous write")
	}
	return report, nil
}

func k3dCrashWriterRouteIndices(assignments []provision.ActorAssignment, routeByActor map[string]int, routes []string) ([3]int, error) {
	var indices [3]int
	writers := 0
	for _, a := range assignments {
		if a.BehaviorType == "graph-transaction" {
			writers++
		}
	}
	if len(routes) != len(indices) || writers != len(indices) {
		return indices, errors.New("k3d crash read requires one writer on each of three managed routes")
	}
	for ordinal, addr := range routes {
		index, err := provision.CrashWriterOnLoopback(assignments, addr)
		if err != nil {
			return indices, fmt.Errorf("k3d crash read voter %d: %w", ordinal, err)
		}
		original, ok := routeByActor[assignments[index].ActorID]
		if !ok || original != ordinal {
			return indices, errors.New("k3d crash read writer is not bound to its original route")
		}
		indices[ordinal] = index
	}
	return indices, nil
}

func k3dCrashFinalOracleResources(ctx context.Context, resources provision.ScenarioResources, routeByActor map[string]int,
	routes []string, addSecrets func(...string),
) (provision.ScenarioResources, error) {
	indices, err := k3dCrashWriterRouteIndices(resources.Assignments, routeByActor, routes)
	if err != nil {
		return provision.ScenarioResources{}, err
	}
	// Validation precedes all logins. Do not mutate the provisioning
	// assignments used by workload evidence, outcome lookup, or cleanup.
	resources.Assignments = slices.Clone(resources.Assignments)
	for ordinal, i := range indices {
		a, err := provision.FreshCrashReadAccess(ctx, resources.Assignments[i], "mycel-lab-k3d-crash-final-oracle", addSecrets)
		if err != nil {
			return provision.ScenarioResources{}, fmt.Errorf("k3d final oracle authentication via voter %d: %w", ordinal, err)
		}
		resources.Assignments[i] = a
	}
	return resources, nil
}
