package events

import (
	"context"
	"errors"
	"fmt"

	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	mycel "github.com/myceldb/mycel-go-sdk"
	"google.golang.org/grpc"
)

func (r *DriverRuntime) prepareK3DCrashReconnect(ctx context.Context, ordinal int, addr string, addSecrets func(...string)) (crashReconnect, error) {
	node := fmt.Sprintf("myceld-%d", ordinal)
	snapshot, ok := r.EndpointRecovery.SnapshotEndpoint(node)
	if !ok || !snapshot.Ready || snapshot.NodeName != node || snapshot.DaemonAddr != addr || snapshot.Generation == 0 || r.Resources == nil {
		return nil, errors.New("missing ready managed endpoint for the crash target")
	}
	i, err := provision.CrashWriterOnLoopback(r.Resources.Assignments, snapshot.DaemonAddr)
	if err != nil {
		return nil, err
	}
	// Authenticate before the fault while the original voter is ready. A
	// single failed login now prevents the fault instead of adding retries to
	// recovery or requiring Login to succeed while the voter is rejoining.
	fresh, err := provision.FreshCrashReadAccess(ctx, r.Resources.Assignments[i], "mycel-lab-k3d-crash-probe", addSecrets)
	if err != nil {
		return nil, err
	}
	cfg := mycel.Config{Addr: fresh.DaemonAddr, AccessToken: fresh.AccessToken, AccessTokenExpireTime: fresh.TokenExpires, ClientName: "mycel-lab-k3d-crash-probe"}
	opts := append(fresh.ApplyTLS(&cfg), grpc.WithNoProxy(), grpc.WithDisableRetry())
	return func(ctx context.Context) (endpointRecoveryResult, error) {
		return r.recoverEndpointWithProbe(ctx, snapshot, func(ctx context.Context, transport env.EndpointRecoveryEvidence) (endpointProbeObservation, error) {
			if transport.NodeName != snapshot.NodeName || transport.DaemonAddr != fresh.DaemonAddr ||
				transport.PreviousGeneration != snapshot.Generation || transport.RefreshGeneration < snapshot.Generation ||
				transport.ReadyGeneration <= transport.RefreshGeneration || !transport.Reconnected || transport.Status != "transport-ready" {
				return endpointProbeObservation{Stage: "endpoint-identity", Code: "configuration"}, errors.New("replacement forward does not match the original route and generation")
			}
			return probeGraphEndpoint(ctx, fresh.SpaceID, cfg, opts...)
		})
	}, nil
}
