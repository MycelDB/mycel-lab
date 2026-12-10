package events

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/env"
)

func TestCrashPlanRejectsInsufficientRecoveryBudget(t *testing.T) {
	fields := map[string]any{"minSpacing": "1m", "recoveryTimeout": "90s"}
	if _, err := ParseCrashSoakPlan(30*time.Minute, fields); err != nil {
		t.Fatal(err)
	}
	if _, err := ParseCrashSoakPlan(4*time.Minute, fields); err == nil {
		t.Fatal("accepted a window too small for three bounded faults")
	}
}

func TestCrashTargetCoversLeaderAndEveryOrdinal(t *testing.T) {
	seen := [3]bool{}
	for i, want := range []int{2, 1, 0} {
		got := crashTarget(i, seen, i > 0, 2)
		if got != want || seen[got] {
			t.Fatalf("fault %d = %d, want previously uncovered ordinal %d", i, got, want)
		}
		seen[got] = true
	}
}

func TestCrashSoakNeverStartsAnotherFaultAfterAmbiguousSignal(t *testing.T) {
	refusal := errors.New("ambiguous SIGKILL")
	p := CrashWorkloadProgress{Acknowledged: 1, Reads: 1}
	faults, observations := 0, 0
	ctl := crashSoakControl{
		observe:  func(context.Context, int) (crashRaftView, error) { return crashRaftView{Leader: 1, Term: 1}, nil },
		progress: func() [3]CrashWorkloadProgress { return [3]CrashWorkloadProgress{p, p, p} },
		crash: func(_ context.Context, ordinal int, _ crashRaftView, _ func() error, _ func()) (crashReceipts, error) {
			faults++
			return crashReceipts{Receipt: &env.K3DCrashReceipt{Ordinal: ordinal}}, refusal
		},
		record: func(context.Context, crashObservation) error { observations++; return nil },
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	plan := CrashSoakPlan{Duration: 5 * time.Minute, MinSpacing: time.Second, RecoveryTimeout: time.Minute}
	if err := runCrashSoak(ctx, plan, ctl); !errors.Is(err, refusal) || faults != 1 || observations != 1 {
		t.Fatalf("faults=%d observations=%d err=%v", faults, observations, err)
	}
}

func TestK3DCrashWaitsForPostCrashFenceAndEveryEndpoint(t *testing.T) {
	for _, mode := range []string{"ready", "role-changed", "wrong-generation", "stale-fence", "no-progress"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			crashes, reconnects, inspect := 0, 0, 0
			var snapshots atomic.Int32
			ctl := crashSoakControl{
				observe: func(_ context.Context, ordinal int) (crashRaftView, error) {
					inspect++
					v := crashRaftView{Leader: 2, Term: 4, Commits: map[string]uint64{"system": 10, crashGraphGroup: 55}, Applied: map[string]uint64{"system": 10, crashGraphGroup: 55}}
					if mode == "role-changed" && inspect >= 4 {
						v.Term++
					}
					if mode == "stale-fence" && ordinal == 1 && crashes == 1 {
						v.Applied[crashGraphGroup]--
					}
					return v, nil
				},
			}
			ctl.crash = func(ctx context.Context, ordinal int, expected crashRaftView, _ func() error, signalObserved func()) (crashReceipts, error) {
				if ordinal != 1 {
					t.Fatalf("selected %d, want graph leader", ordinal)
				}
				if err := confirmCrashRole(ctx, ctl.observe, ordinal, expected); err != nil {
					return crashReceipts{Receipt: &env.K3DCrashReceipt{Ordinal: ordinal}}, err
				}
				crashes++
				signalObserved()
				return crashReceipts{Receipt: &env.K3DCrashReceipt{Ordinal: ordinal, SignalDispatched: true, ExitCode: 137, RetainedPodPVC: mode != "wrong-generation"}}, nil
			}
			ctl.prepareReconnect = func(context.Context, int) (preparedCrashProbe, error) {
				return preparedCrashProbe{reconnect: func(context.Context) (endpointRecoveryResult, error) {
					reconnects++
					return endpointRecoveryResult{GRPCProbeCode: "ok"}, nil
				}}, nil
			}
			ctl.progress = func() [3]CrashWorkloadProgress {
				n := int(snapshots.Add(1))
				p := CrashWorkloadProgress{Acknowledged: n, Reads: n}
				if mode == "no-progress" {
					return [3]CrashWorkloadProgress{p, {}, p}
				}
				return [3]CrashWorkloadProgress{p, p, p}
			}
			o, err := runOneCrash(ctx, time.Second, ctl, [3]bool{}, false, 0)
			switch mode {
			case "ready":
				if err != nil || crashes != 1 || reconnects != 1 || o.RecoveryMS == nil || o.FixedPostCrashCommitFence[crashGraphGroup] != 55 {
					t.Fatalf("receipt=%+v crashes=%d reconnects=%d err=%v", o, crashes, reconnects, err)
				}
			case "role-changed":
				if err == nil || crashes != 0 || reconnects != 0 {
					t.Fatalf("changed role allowed a fault: crashes=%d reconnects=%d err=%v", crashes, reconnects, err)
				}
			case "wrong-generation":
				if err == nil || crashes != 1 || reconnects != 0 {
					t.Fatalf("unverified fault allowed recovery: crashes=%d reconnects=%d err=%v", crashes, reconnects, err)
				}
			default:
				if !errors.Is(err, context.DeadlineExceeded) || crashes != 1 || o.RecoveryMS != nil {
					t.Fatalf("did not fail at bounded recovery: receipt=%+v crashes=%d err=%v", o, crashes, err)
				}
			}
		})
	}
}
