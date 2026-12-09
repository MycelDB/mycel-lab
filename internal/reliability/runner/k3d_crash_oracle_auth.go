package runner

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
)

func writeK3DCrashFinalOracle(ctx context.Context, sink *artifacts.Sink, scenario spec.ResolvedScenario,
	resources provision.ScenarioResources, recorder *runRecorder, routes []string, addSecrets func(...string),
) error {
	readback, err := k3dCrashFinalOracleResources(ctx, resources, recorder.crashRouteByActor, routes, addSecrets)
	if err != nil {
		return err
	}
	countErr := writeFinalOracleReport(ctx, sink, recorder, readback, scenario.Assertions, true, nil)
	return errors.Join(countErr, writeCrashInventory(ctx, sink, scenario, readback, recorder, "k3d", nil))
}

func k3dCrashFinalOracleResources(ctx context.Context, resources provision.ScenarioResources, routeByActor map[string]int,
	routes []string, addSecrets func(...string),
) (provision.ScenarioResources, error) {
	writers := 0
	for _, a := range resources.Assignments {
		if a.BehaviorType == "graph-transaction" {
			writers++
		}
	}
	if len(routes) != 3 || writers != 3 {
		return provision.ScenarioResources{}, errors.New("k3d final oracle requires one writer on each of three managed routes")
	}
	var indices [3]int
	for ordinal, addr := range routes {
		index, err := provision.CrashWriterOnLoopback(resources.Assignments, addr)
		if err != nil {
			return provision.ScenarioResources{}, fmt.Errorf("k3d final oracle voter %d: %w", ordinal, err)
		}
		original, ok := routeByActor[resources.Assignments[index].ActorID]
		if !ok || original != ordinal {
			return provision.ScenarioResources{}, errors.New("k3d final oracle writer is not bound to its original route")
		}
		indices[ordinal] = index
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
