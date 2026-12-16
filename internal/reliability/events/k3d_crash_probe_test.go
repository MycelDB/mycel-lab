package events

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/common/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type k3dCrashProbeFixture struct {
	clientv1.UnimplementedSpaceServiceServer
	commonv1.UnimplementedAuthServiceServer
	mode                     string
	login, getSpace, refresh atomic.Int32
}

func (f *k3dCrashProbeFixture) Login(ctx context.Context, req *commonv1.LoginRequest) (*commonv1.LoginResponse, error) {
	f.login.Add(1)
	md, _ := metadata.FromIncomingContext(ctx)
	if len(md.Get("authorization")) != 0 || req.GetUsername() != "fixture-writer" || req.GetPassword() != "fixture-password" || f.mode == "login-denied" {
		return nil, status.Error(codes.Unauthenticated, "private fixture login error")
	}
	principal := "fixture-principal"
	if f.mode == "wrong-principal" {
		principal = "wrong-principal"
	}
	refresh := "fixture-fresh-refresh"
	return &commonv1.LoginResponse{AccessToken: "fixture-fresh-access", RefreshToken: &refresh, Principal: &commonv1.AuthPrincipal{PrincipalId: principal}}, nil
}

func (f *k3dCrashProbeFixture) Refresh(context.Context, *commonv1.RefreshRequest) (*commonv1.RefreshResponse, error) {
	f.refresh.Add(1)
	return nil, status.Error(codes.Unauthenticated, "unexpected fixture refresh")
}

func (f *k3dCrashProbeFixture) GetSpace(ctx context.Context, req *clientv1.GetSpaceRequest) (*clientv1.GetSpaceResponse, error) {
	f.getSpace.Add(1)
	md, _ := metadata.FromIncomingContext(ctx)
	bearer := md.Get("authorization")
	if len(bearer) != 1 || bearer[0] != "Bearer fixture-fresh-access" || f.mode == "probe-denied" {
		return nil, status.Error(codes.Unauthenticated, "private fixture probe error")
	}
	if req.GetSpaceId() != "fixture-space" {
		return nil, status.Error(codes.PermissionDenied, "unexpected space")
	}
	return &clientv1.GetSpaceResponse{Space: &clientv1.Space{SpaceId: req.GetSpaceId()}}, nil
}

type k3dCrashProbeForward struct {
	addr, mode string
	refreshes  int
}

func (f *k3dCrashProbeForward) SnapshotEndpoint(node string) (env.EndpointForwardSnapshot, bool) {
	return env.EndpointForwardSnapshot{NodeName: node, DaemonAddr: f.addr, Generation: 2, Ready: true}, true
}

func (f *k3dCrashProbeForward) SnapshotEndpoints() []env.EndpointForwardSnapshot { return nil }

func (f *k3dCrashProbeForward) RefreshAndAwaitEndpoint(_ context.Context, node string, previous uint64) (env.EndpointRecoveryEvidence, error) {
	f.refreshes++
	if f.mode == "transport-failed" {
		return env.EndpointRecoveryEvidence{}, errors.New("endpoint transport did not become ready")
	}
	out := env.EndpointRecoveryEvidence{NodeName: node, DaemonAddr: f.addr, PreviousGeneration: previous,
		RefreshGeneration: previous, ReadyGeneration: previous + 1, Reconnected: true, Status: "transport-ready"}
	if f.mode == "changed-route" {
		out.DaemonAddr = "127.0.0.1:1"
	}
	if f.mode == "old-generation" {
		out.ReadyGeneration = previous
	}
	return out, nil
}

func TestK3DCrashRecoveryRefreshesProbeIdentityBeforeFault(t *testing.T) {
	for _, tc := range []struct {
		name, stage, code    string
		login, read, forward int32
		fault                bool
	}{
		{name: "healthy", stage: "get-space", code: "ok", login: 1, read: 1, forward: 1, fault: true},
		{name: "missing-writer"},
		{name: "duplicate-writer"},
		{name: "wrong-snapshot-route"},
		{name: "login-denied", login: 1},
		{name: "wrong-principal", login: 1},
		{name: "transport-failed", stage: "transport", code: "not-started", login: 1, forward: 1, fault: true},
		{name: "changed-route", stage: "endpoint-identity", code: "configuration", login: 1, forward: 1, fault: true},
		{name: "old-generation", stage: "endpoint-identity", code: "configuration", login: 1, forward: 1, fault: true},
		{name: "probe-denied", stage: "get-space", code: "unauthenticated", login: 1, read: 1, forward: 1, fault: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ln, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			server := grpc.NewServer()
			fixture := &k3dCrashProbeFixture{mode: tc.name}
			clientv1.RegisterSpaceServiceServer(server, fixture)
			commonv1.RegisterAuthServiceServer(server, fixture)
			done := make(chan struct{})
			go func() { defer close(done); _ = server.Serve(ln) }()
			t.Cleanup(func() { server.Stop(); _ = ln.Close(); <-done })
			assignment := provision.ActorAssignment{DaemonAddr: ln.Addr().String(), BehaviorType: "graph-transaction", ActorID: "fixture-actor",
				SpaceID: "fixture-space", DomainID: "fixture-domain", Username: "fixture-writer", Password: "fixture-password", PrincipalID: "fixture-principal",
				AccessToken: "fixture-expired-access", RefreshToken: "fixture-spent-refresh", TokenExpires: time.Now().Add(-time.Hour)}
			resources := provision.ScenarioResources{Assignments: []provision.ActorAssignment{assignment}}
			switch tc.name {
			case "missing-writer":
				resources.Assignments[0].DaemonAddr = "127.0.0.1:1"
			case "duplicate-writer":
				resources.Assignments = append(resources.Assignments, assignment)
			}
			forward := &k3dCrashProbeForward{addr: ln.Addr().String(), mode: tc.name}
			originalRoute := ln.Addr().String()
			if tc.name == "wrong-snapshot-route" {
				originalRoute = "127.0.0.1:1"
			}
			r := &DriverRuntime{Resources: &resources, EndpointRecovery: forward}
			if tc.name == "healthy" {
				// Same endpoint under the stock non-crash probe: the original
				// expired access credential fails despite ready transport.
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				snapshot, _ := forward.SnapshotEndpoint("myceld-0")
				old, err := r.recoverEndpoint(ctx, snapshot)
				cancel()
				if err == nil || old.TransportStatus != "transport-ready" || old.GRPCProbeCode != "unauthenticated" {
					t.Fatalf("expired probe control: %+v, %v", old, err)
				}
				fixture.getSpace.Store(0)
				forward.refreshes = 0
			}
			var faults, recorded int
			var ticks atomic.Int32
			var evidence crashObservation
			var secrets []string
			groups := map[string]uint64{"system": 7, crashGraphGroup: 7}
			ctl := crashSoakControl{
				observe: func(context.Context, int) (crashRaftView, error) {
					return crashRaftView{Leader: 1, Term: 2, Commits: groups, Applied: groups}, nil
				},
				prepareReconnect: func(ctx context.Context, i int) (preparedCrashProbe, error) {
					snapshot, fresh, err := r.prepareK3DCrashRead(ctx, i, originalRoute, func(values ...string) { secrets = append(secrets, values...) })
					if err != nil {
						return preparedCrashProbe{}, err
					}
					return preparedCrashProbe{reconnect: r.k3dCrashReconnect(snapshot, fresh)}, nil
				},
				crash: func(_ context.Context, ordinal int, _ crashRaftView, _ func() error, dispatched func()) (crashReceipts, error) {
					faults++
					if fixture.login.Load() != 1 || fixture.getSpace.Load() != 0 || forward.refreshes != 0 {
						return crashReceipts{}, errors.New("probe preparation did not precede fault")
					}
					dispatched()
					return crashReceipts{Receipt: &env.K3DCrashReceipt{Ordinal: ordinal, SignalDispatched: true, RetainedPodPVC: true, ExitCode: 137}}, nil
				},
				progress: func() [3]CrashWorkloadProgress {
					n := int(ticks.Add(1))
					p := CrashWorkloadProgress{Acknowledged: n, Reads: n}
					return [3]CrashWorkloadProgress{p, p, p}
				},
				record: func(_ context.Context, o crashObservation) error { recorded++; evidence = o; return nil },
			}
			if tc.name == "healthy" {
				evidence, err = runOneCrash(context.Background(), 3*time.Second, ctl, [3]bool{}, false, 0)
				if err != nil || len(evidence.FixedPostCrashCommitFence) != 2 || evidence.RecoveryMS == nil {
					t.Fatalf("fresh probe did not complete fixed-fence and workload checks: %+v / %v", evidence, err)
				}
			} else {
				err = runCrashSoak(context.Background(), CrashSoakPlan{Duration: time.Minute, MinSpacing: time.Second, RecoveryTimeout: 3 * time.Second}, ctl)
				if err == nil || recorded != 1 || evidence.FixedPostCrashCommitFence != nil || strings.Contains(err.Error(), "private fixture") {
					t.Fatalf("did not stop and record safely before another fault: recorded=%d evidence=%+v err=%v", recorded, evidence, err)
				}
			}
			if (faults == 1) != tc.fault || fixture.login.Load() != tc.login || fixture.getSpace.Load() != tc.read || forward.refreshes != int(tc.forward) || fixture.refresh.Load() != 0 {
				t.Fatalf("unexpected calls: faults=%d login=%d read=%d forward=%d refresh=%d", faults, fixture.login.Load(), fixture.getSpace.Load(), forward.refreshes, fixture.refresh.Load())
			}
			if tc.stage == "" && evidence.EndpointRecovery != nil || tc.stage != "" && (evidence.EndpointRecovery == nil || evidence.EndpointRecovery.GRPCProbeStage != tc.stage || evidence.EndpointRecovery.GRPCProbeCode != tc.code) {
				t.Fatalf("missing sanitized stage/code: %+v", evidence.EndpointRecovery)
			}
			if fixture.login.Load() == 1 && tc.name != "login-denied" && len(secrets) != 2 {
				t.Fatal("fresh login credentials missing from redaction setup")
			}
			encoded, err := json.Marshal(evidence)
			if err != nil || strings.Contains(string(encoded), "fixture-") || strings.Contains(string(encoded), "127.0.0.1") {
				t.Fatalf("recovery event exposes raw probe details: %s (%v)", encoded, err)
			}
			if resources.Assignments[0].AccessToken != assignment.AccessToken || resources.Assignments[0].RefreshToken != assignment.RefreshToken {
				t.Fatal("probe changed the workload assignment")
			}
		})
	}
}
