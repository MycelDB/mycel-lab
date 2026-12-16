package events

import (
	"context"
	"errors"

	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
	adminv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/admin/v1"
)

func (r *DriverRuntime) RunProcessCrashSoak(ctx context.Context, phase string, plan CrashSoakPlan, progress CrashProgress, recorder Recorder) error {
	driver, ok := r.Driver.(*env.ProcessDriver)
	if !ok || r.Environment.Driver != spec.ProcessEnvironmentDriver || progress == nil || recorder == nil {
		return errors.New("process crash soak requires an owned native driver and live workload evidence")
	}
	return runCrashSoak(ctx, plan, crashSoakControl{
		observe: func(ctx context.Context, ordinal int) (crashRaftView, error) {
			groups, err := driver.ObserveCrashRaft(ctx, r.Environment, ordinal)
			if err != nil {
				return crashRaftView{}, err
			}
			return crashViewFromProcess(groups)
		},
		crash: func(ctx context.Context, ordinal int, seen crashRaftView, _ func() error, reaped func()) (crashReceipts, error) {
			receipt, err := driver.CrashDaemon(ctx, r.Environment, ordinal, seen.Leader, seen.Term, reaped)
			return crashReceipts{ProcessReceipt: &receipt}, err
		},
		// The replacement is already verified on the original OS listeners.
		// The common soak then checks the fixed post-crash fence and real actors.
		progress: progress,
		record:   crashRecorder(recorder, phase, spec.ProcessCrashSoakEvent),
	})
}

// The driver verifies Raft identity, placement and health before returning.
func crashViewFromProcess(groups *adminv1.ListRaftGroupsResponse) (crashRaftView, error) {
	v := crashRaftView{Commits: make(map[string]uint64, 2), Applied: make(map[string]uint64, 2)}
	for _, g := range groups.GetGroups() {
		id := g.GetGroupId()
		if (id != "system" && id != crashGraphGroup) || v.Commits[id] != 0 || g.GetCommitIndex() == 0 || g.GetAppliedIndex() > g.GetCommitIndex() {
			return crashRaftView{}, errors.New("invalid native crash Raft progress")
		}
		v.Commits[id], v.Applied[id] = g.GetCommitIndex(), g.GetAppliedIndex()
		if id == crashGraphGroup {
			v.Leader, v.Term = g.GetLeaderNodeId(), g.GetTerm()
		}
	}
	if len(v.Commits) != 2 || v.Leader < 1 || v.Leader > 3 || v.Term == 0 {
		return crashRaftView{}, errors.New("incomplete native crash Raft view")
	}
	return v, nil
}
