package events

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/env/processowner"
)

func TestProcessCrashUsesFixedFenceAndDirectClientProgress(t *testing.T) {
	var samples atomic.Int32
	for _, signal := range []processowner.Signal{processowner.HardKill, processowner.Term} {
		reads := 0
		ctl := crashSoakControl{
			observe: func(context.Context, int) (crashRaftView, error) {
				reads++
				return crashRaftView{Leader: 3, Term: 7, Commits: map[string]uint64{"system": 10, crashGraphGroup: 55}, Applied: map[string]uint64{"system": 10, crashGraphGroup: 55}}, nil
			},
			crash: func(_ context.Context, ordinal int, view crashRaftView, _ func() error, reaped func()) (crashReceipts, error) {
				if ordinal != 2 || view.Leader != 3 || view.Term != 7 {
					t.Fatalf("did not pin graph leader: %d %+v", ordinal, view)
				}
				now := time.Now()
				reaped()
				return crashReceipts{ProcessReceipt: &env.ProcessCrashReceipt{Ordinal: ordinal, OriginalGeneration: 1, ReplacementGeneration: 2,
					SignalDispatchedAt: now, OriginalReapedAt: now, ReplacementReadyAt: now, ExitSignal: signal, RetainedDataAndListeners: true}}, nil
			},
			progress: func() [3]CrashWorkloadProgress {
				n := int(samples.Add(1))
				p := CrashWorkloadProgress{Acknowledged: n, Reads: n}
				return [3]CrashWorkloadProgress{p, p, p}
			},
		}
		got, err := runOneCrash(context.Background(), time.Second, ctl, [3]bool{}, false, 0)
		if signal != processowner.HardKill {
			if err == nil || reads != 3 || got.RecoveryMS != nil {
				t.Fatalf("accepted unverified native crash: %+v %v", got, err)
			}
			continue
		}
		if err != nil || reads != 7 || got.RecoveryMS == nil || got.FixedPostCrashCommitFence[crashGraphGroup] != 55 {
			t.Fatalf("native recovery incomplete: %+v %v", got, err)
		}
	}
}
