package runner

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"

	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
	mycel "github.com/myceldb/mycel-go-sdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

// The workload has stopped. Its clients own their rotating refresh tokens;
// the provisioning snapshot may still hold a consumed token. Establish a
// separate auth session for each final reader before any oracle RPC, and use
// its access token for both checks. Do not try the workload tokens first.
func writeProcessCrashFinalOracle(ctx context.Context, sink *artifacts.Sink, scenario spec.ResolvedScenario,
	resources provision.ScenarioResources, recorder *runRecorder, resolution *processCrashResolution,
	routes []string, endpoints map[string]provision.VerifiedEndpoint, addSecrets func(...string),
) error {
	readback, err := processCrashFinalOracleResources(ctx, resources, recorder.crashRouteByActor, routes, endpoints, addSecrets)
	if err != nil {
		return err
	}
	countErr := writeFinalOracleReport(ctx, sink, recorder, readback, scenario.Assertions, true, resolution)
	return errors.Join(countErr, writeCrashInventory(ctx, sink, scenario, readback, recorder, spec.ProcessEnvironmentDriver, resolution))
}

func processCrashFinalOracleResources(ctx context.Context, resources provision.ScenarioResources, routeByActor map[string]int,
	routes []string, endpoints map[string]provision.VerifiedEndpoint, addSecrets func(...string),
) (provision.ScenarioResources, error) {
	if len(routes) != 3 || len(endpoints) != 3 {
		return provision.ScenarioResources{}, errors.New("native final oracle requires three verified voter routes")
	}
	var seen [3]bool
	for _, a := range resources.Assignments {
		if a.BehaviorType != "graph-transaction" {
			continue
		}
		i, ok := routeByActor[a.ActorID]
		ep, verified := endpoints[a.DaemonAddr]
		host, _, err := net.SplitHostPort(a.DaemonAddr)
		if !ok || i < 0 || i >= len(routes) || seen[i] || routes[i] != a.DaemonAddr ||
			!verified || ep.TLSCAFile == "" || ep.TLSCAFile != a.TLSCAFile || err != nil || !net.ParseIP(host).IsLoopback() ||
			a.PrincipalID == "" || a.Username == "" || a.Password == "" || a.SpaceID == "" || a.DomainID == "" {
			return provision.ScenarioResources{}, errors.New("native final oracle writer is not bound to its original verified TLS route and identity")
		}
		seen[i] = true
	}
	if seen != [3]bool{true, true, true} {
		return provision.ScenarioResources{}, errors.New("native final oracle lacks a writer for every voter route")
	}
	// Check all routes before any login, then keep the new access tokens in
	// this local copy. Do not overwrite actor, outcome-probe or cleanup state.
	resources.Assignments = slices.Clone(resources.Assignments)
	for i := range resources.Assignments {
		a := &resources.Assignments[i]
		if a.BehaviorType != "graph-transaction" {
			continue
		}
		if err := authenticateProcessFinalWriter(ctx, a, addSecrets); err != nil {
			return provision.ScenarioResources{}, fmt.Errorf("native final oracle authentication via voter %d: %w", routeByActor[a.ActorID], err)
		}
	}
	return resources, nil
}

func authenticateProcessFinalWriter(ctx context.Context, a *provision.ActorAssignment, addSecrets func(...string)) error {
	cfg := mycel.Config{Addr: a.DaemonAddr, ClientName: "mycel-lab-process-final-oracle"}
	options := append(a.ApplyTLS(&cfg), grpc.WithDisableRetry())
	client, err := mycel.Dial(ctx, cfg, options...)
	if err != nil {
		return fmt.Errorf("connect (%s)", status.Code(err))
	}
	defer client.Close()
	login, err := client.Login(ctx, a.Username, a.Password)
	if err != nil {
		return fmt.Errorf("login (%s)", status.Code(err))
	}
	access := client.AccessToken()
	if login.GetPrincipal().GetPrincipalId() != a.PrincipalID || access == "" {
		return errors.New("login did not return an access token for the original writer principal")
	}
	if addSecrets != nil {
		addSecrets(access, login.GetRefreshToken())
	}
	a.Username, a.Password = "", ""
	a.AccessToken, a.RefreshToken = access, ""
	a.TokenExpires = client.AccessTokenExpireTime()
	return nil
}
