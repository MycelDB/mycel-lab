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
	mycel "github.com/myceldb/mycel-go-sdk"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/common/v1"
	"google.golang.org/grpc"
)

type fixturePersistentForward struct {
	k3dCrashProbeForward
	generation    uint64
	beforeRefresh func() error
}

func (f *fixturePersistentForward) SnapshotEndpoint(node string) (env.EndpointForwardSnapshot, bool) {
	return env.EndpointForwardSnapshot{NodeName: node, DaemonAddr: f.addr, Generation: f.generation, Ready: true}, true
}

func (f *fixturePersistentForward) RefreshAndAwaitEndpoint(ctx context.Context, node string, previous uint64) (env.EndpointRecoveryEvidence, error) {
	if err := f.beforeRefresh(); err != nil {
		return env.EndpointRecoveryEvidence{}, err
	}
	evidence, err := f.k3dCrashProbeForward.RefreshAndAwaitEndpoint(ctx, node, previous)
	if err == nil {
		f.generation = evidence.ReadyGeneration
	}
	return evidence, err
}

func servePersistentForwardFixture(t *testing.T, addr string) (string, *k3dCrashProbeFixture, func(), error) {
	t.Helper()
	ln, err := net.Listen("tcp4", addr)
	if err != nil {
		return "", nil, nil, err
	}
	server := grpc.NewServer()
	fixture := &k3dCrashProbeFixture{}
	clientv1.RegisterSpaceServiceServer(server, fixture)
	commonv1.RegisterAuthServiceServer(server, fixture)
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(ln) }()
	stop := func() { server.Stop(); _ = ln.Close(); <-done }
	t.Cleanup(stop)
	return ln.Addr().String(), fixture, stop, nil
}

func TestK3DPersistentDirectChannelAcrossOwnedListenerReplacement(t *testing.T) {
	for _, tc := range []struct {
		mode, stage, code string
		faults, refreshes int
	}{
		{"recovered", "recovered", "OK", 1, 1},
		{"lost-before-signal", "transport-loss", "lost-before-signal", 1, 0},
		{"refresh-would-cause-loss", "transport-loss", "not-observed-in-budget", 1, 0},
		{"changed-before-signal", "pre-fault-binding", "route-changed", 0, 0},
		{"changed-after-fresh-probe", "recovery-binding", "route-changed", 1, 1},
		{"fresh-dial-is-not-same-channel", "recovery-read", "transport-unbound", 1, 1},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			addr, old, stopOriginal, err := servePersistentForwardFixture(t, "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			var current *k3dCrashProbeFixture
			var retained *k3dCrashChannel
			forward := &fixturePersistentForward{k3dCrashProbeForward: k3dCrashProbeForward{addr: addr}, generation: 2}
			forward.beforeRefresh = func() error {
				select {
				case <-retained.original.ended:
				default:
					return errors.New("forward refresh attempted to manufacture the transport loss")
				}
				_, replacement, _, err := servePersistentForwardFixture(t, addr)
				current = replacement
				return err
			}
			resources := provision.ScenarioResources{Assignments: []provision.ActorAssignment{{BehaviorType: "graph-transaction", ActorID: "fixture-actor",
				DaemonAddr: addr, SpaceID: "fixture-space", DomainID: "fixture-domain", Username: "fixture-writer", Password: "fixture-password",
				PrincipalID: "fixture-principal", AccessToken: "fixture-stale", RefreshToken: "fixture-workload-refresh"}}}
			r := &DriverRuntime{EndpointRecovery: forward, Resources: &resources}
			var sameConn *grpc.ClientConn
			var evidence crashObservation
			var ticks atomic.Int32
			faults, recorded := 0, 0
			groups := map[string]uint64{"system": 8, crashGraphGroup: 11}
			ctl := crashSoakControl{
				observe: func(context.Context, int) (crashRaftView, error) {
					return crashRaftView{Leader: 1, Term: 2, Commits: groups, Applied: groups}, nil
				},
				prepareReconnect: func(ctx context.Context, ordinal int) (preparedCrashProbe, error) {
					probe, err := r.prepareK3DCrashProbe(ctx, ordinal, addr, nil)
					if err != nil {
						return probe, err
					}
					retained, sameConn = probe.channel, probe.channel.client.Conn
					reconnect := probe.reconnect
					probe.reconnect = func(ctx context.Context) (endpointRecoveryResult, error) {
						report, err := reconnect(ctx)
						if err == nil && tc.mode == "changed-after-fresh-probe" {
							forward.generation++
						}
						if err == nil && tc.mode == "fresh-dial-is-not-same-channel" {
							_ = retained.client.Close()
							retained.client, err = mycel.Dial(ctx, mycel.Config{Addr: addr, AccessToken: "fixture-fresh-access"})
						}
						return report, err
					}
					return probe, nil
				},
				crash: func(ctx context.Context, ordinal int, _ crashRaftView, confirm func() error, dispatched func()) (crashReceipts, error) {
					if old.login.Load() != 1 || old.getSpace.Load() != 1 || retained.client.Conn != sameConn || forward.refreshes != 0 {
						t.Fatalf("did not establish the original authenticated transport before fault: login=%d reads=%d refreshes=%d prior faults=%d", old.login.Load(), old.getSpace.Load(), forward.refreshes, faults)
					}
					if tc.mode == "changed-before-signal" {
						forward.generation++
					}
					if err := confirm(); err != nil {
						return crashReceipts{}, err
					}
					if tc.mode == "lost-before-signal" {
						stopOriginal()
						select {
						case <-retained.original.ended:
						case <-ctx.Done():
							t.Fatal("test listener closure was not observed")
						}
					}
					r := &env.K3DCrashReceipt{Ordinal: ordinal, SignalAttemptAt: time.Now().UTC(), SignalDispatched: true, RetainedPodPVC: true, ExitCode: 137}
					faults++
					if tc.mode != "refresh-would-cause-loss" {
						stopOriginal()
					}
					dispatched()
					return crashReceipts{Receipt: r}, nil
				},
				progress: func() [3]CrashWorkloadProgress {
					n := int(ticks.Add(1))
					v := CrashWorkloadProgress{Acknowledged: n, Reads: n}
					return [3]CrashWorkloadProgress{v, v, v}
				},
				record: func(_ context.Context, o crashObservation) error { evidence = o; recorded++; return nil },
			}
			if tc.mode == "recovered" {
				evidence, err = runOneCrash(context.Background(), 5*time.Second, ctl, [3]bool{}, false, 0)
				if err != nil || len(evidence.FixedPostCrashCommitFence) != 2 || evidence.RecoveryMS == nil || retained.client.Conn != sameConn ||
					evidence.DirectChannel == nil || !evidence.DirectChannel.Reconnected || evidence.DirectChannel.Recovered <= evidence.DirectChannel.Original ||
					evidence.DirectChannel.TransportLostAt == nil || current.getSpace.Load() != 2 || current.login.Load() != 0 || current.refresh.Load() != 0 {
					t.Fatalf("original channel did not recover alongside separate fresh probe: %+v, %v", evidence, err)
				}
			} else {
				budget := 5 * time.Second
				if tc.mode == "refresh-would-cause-loss" {
					budget = 300 * time.Millisecond
				}
				err = runCrashSoak(context.Background(), CrashSoakPlan{Duration: time.Minute, MinSpacing: time.Second, RecoveryTimeout: budget}, ctl)
				if err == nil || recorded != 1 || evidence.RecoveryMS != nil || evidence.DirectChannel == nil || evidence.DirectChannel.Reconnected {
					t.Fatalf("failed proof was accepted or failed to stop subsequent faults: %+v, %v", evidence, err)
				}
			}
			if faults != tc.faults || forward.refreshes != tc.refreshes || evidence.DirectChannel.Stage != tc.stage || evidence.DirectChannel.Code != tc.code {
				t.Fatalf("wrong stage or call counts: faults=%d refreshes=%d evidence=%+v err=%v", faults, forward.refreshes, evidence.DirectChannel, err)
			}
			encoded, err := json.Marshal(evidence)
			if err != nil || strings.Contains(string(encoded), "fixture-") || strings.Contains(string(encoded), "127.0.0.1") {
				t.Fatal("persistent evidence leaked private details")
			}
		})
	}
}
