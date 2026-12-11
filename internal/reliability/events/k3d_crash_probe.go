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

func (r *DriverRuntime) prepareK3DCrashProbe(ctx context.Context, ordinal int, addr string, addSecrets func(...string)) (preparedCrashProbe, error) {
	snapshot, fresh, err := r.prepareK3DCrashRead(ctx, ordinal, addr, addSecrets)
	if err != nil {
		return preparedCrashProbe{}, err
	}
	channel, err := openK3DCrashChannel(ctx, r.EndpointRecovery, snapshot, fresh)
	return preparedCrashProbe{reconnect: r.k3dCrashReconnect(snapshot, fresh), channel: channel}, err
}

func (r *DriverRuntime) prepareK3DCrashRead(ctx context.Context, ordinal int, addr string, addSecrets func(...string)) (env.EndpointForwardSnapshot, provision.ActorAssignment, error) {
	node := fmt.Sprintf("myceld-%d", ordinal)
	snapshot, ok := r.EndpointRecovery.SnapshotEndpoint(node)
	if !ok || !snapshot.Ready || snapshot.NodeName != node || snapshot.DaemonAddr != addr || snapshot.Generation == 0 || r.Resources == nil {
		return snapshot, provision.ActorAssignment{}, errors.New("missing ready managed endpoint for the crash target")
	}
	i, err := provision.CrashWriterOnLoopback(r.Resources.Assignments, snapshot.DaemonAddr)
	if err != nil {
		return snapshot, provision.ActorAssignment{}, err
	}
	// Authenticate before the fault while the original voter is ready. A
	// single failed login now prevents the fault instead of adding retries to
	// recovery or requiring Login to succeed while the voter is rejoining.
	fresh, err := provision.FreshCrashReadAccess(ctx, r.Resources.Assignments[i], "mycel-lab-k3d-crash-probe", addSecrets)
	return snapshot, fresh, err
}

func (r *DriverRuntime) k3dCrashReconnect(snapshot env.EndpointForwardSnapshot, fresh provision.ActorAssignment) crashReconnect {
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
	}
}
