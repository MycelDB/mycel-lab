package env

import (
	"context"
	"errors"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/env/processowner"
	adminv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/admin/v1"
	"google.golang.org/grpc"
)

const processCrashGraphGroup = "space-partition-0"

type ProcessCrashReceipt struct {
	Ordinal                  int                 `json:"ordinal"`
	OriginalGeneration       int                 `json:"originalGeneration,omitempty"`
	ReplacementGeneration    int                 `json:"replacementGeneration,omitempty"`
	SignalDispatchedAt       time.Time           `json:"signalDispatchedAt,omitzero"`
	OriginalReapedAt         time.Time           `json:"originalReapedAt,omitzero"`
	ReplacementReadyAt       time.Time           `json:"replacementReadyAt,omitzero"`
	ExitSignal               processowner.Signal `json:"exitSignal,omitempty"`
	RetainedDataAndListeners bool                `json:"retainedDataAndListeners"`
}

func (r ProcessCrashReceipt) Verified() bool {
	return r.OriginalGeneration > 0 && r.ReplacementGeneration == r.OriginalGeneration+1 && r.ExitSignal == processowner.HardKill &&
		!r.SignalDispatchedAt.IsZero() && !r.OriginalReapedAt.Before(r.SignalDispatchedAt) && !r.ReplacementReadyAt.Before(r.OriginalReapedAt) &&
		r.RetainedDataAndListeners
}

func (d *ProcessDriver) processCrashAllowed(handle Environment, ordinal int) bool {
	return d.confirmed && d.crashEnabled && !d.restartUsed && handle.Driver == d.Name() &&
		d.raft.NodeCount == 3 && d.raft.ReplicaFactor == 3 && d.raft.PartitionCount == 1 &&
		ordinal >= 0 && ordinal < 3 && d.isReady(handle)
}

// ObserveCrashRaft returns an authenticated readiness and Raft observation
// from the exact owned voter. Healthy Raft groups alone do not prove that
// the daemon is currently admitting client reads and writes.
func (d *ProcessDriver) ObserveCrashRaft(ctx context.Context, handle Environment, ordinal int) (*adminv1.ListRaftGroupsResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.processCrashAllowed(handle, ordinal) {
		return nil, errors.New("process crash observation requires a ready owned three-voter allocation")
	}
	n := d.nodes[ordinal]
	callCtx, cancel := context.WithTimeout(n.admin.AuthContext(ctx), 3*time.Second)
	status, err := adminv1.NewAdminClusterServiceClient(n.admin.Conn).GetClusterStatus(callCtx, &adminv1.GetClusterStatusRequest{}, grpc.WaitForReady(true))
	cancel()
	if err != nil {
		return nil, errors.New("process crash observation could not verify current application readiness")
	}
	if !processCrashApplicationReady(status.GetReadiness()) {
		return nil, errors.New("process crash observation requires client, read, and write readiness without blockers")
	}
	return n.readProcessGroups(ctx)
}

func processCrashApplicationReady(readiness *adminv1.ClusterReadiness) bool {
	return readiness.GetClientReady() && readiness.GetReadReady() && readiness.GetWriteReady() && len(readiness.GetReadinessBlockers()) == 0
}

// CrashDaemon kills only the current owned child, reaps it and starts its
// replacement with the original launch configuration. No retry is allowed
// after a signal or replacement failure. reaped must not call back into d.
func (d *ProcessDriver) CrashDaemon(ctx context.Context, handle Environment, ordinal int, leader, term uint64, reaped func()) (ProcessCrashReceipt, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	r := ProcessCrashReceipt{Ordinal: ordinal}
	if !d.processCrashAllowed(handle, ordinal) || d.crashBlocked || leader < 1 || leader > 3 || term == 0 || reaped == nil {
		return r, errors.New("SIGKILL requires a confirmed, crash-enabled owned allocation, current graph role, and no failed prior fault")
	}
	n := d.nodes[ordinal]
	if err := d.verifyProcessRestartInputs(ctx, n); err != nil {
		return r, err
	}
	groups, err := n.readProcessGroups(ctx)
	if err != nil {
		return r, err
	}
	if g := observedProcessGroup(groups, processCrashGraphGroup); g.GetLeaderNodeId() != leader || g.GetTerm() != term {
		return r, errors.New("target graph leader or term changed immediately before SIGKILL")
	}
	fence := make(map[string]uint64, 2)
	if err := recordProcessCommitFence(fence, groups); err != nil {
		return r, err
	}
	if err := d.running(); err != nil {
		return r, err
	}

	r.OriginalGeneration = n.evidence.Generation
	d.crashBlocked = true
	n.evidence.Stage = "crash-kill"
	action, err := n.child.Kill(ctx)
	r.SignalDispatchedAt = action.DeliveredAt.UTC()
	if err != nil || action.DeliveredAt.IsZero() || action.Final.State != processowner.Reaped || !action.Final.StreamsClosed ||
		action.Final.Exit == nil || action.Final.Exit.Signal != processowner.HardKill {
		return r, errors.Join(errors.New("process SIGKILL and reap were not both verified; refusing another fault"), err)
	}
	r.OriginalReapedAt, r.ExitSignal = action.Final.ObservedAt.UTC(), action.Final.Exit.Signal
	reaped()
	if err := d.relaunchProcessLocked(ctx, n, fence, processowner.Start); err != nil {
		return r, err
	}
	if err := d.verifyProcessRestartInputs(ctx, n); err != nil {
		return r, err
	}
	r.ReplacementGeneration, r.ReplacementReadyAt = n.evidence.Generation, time.Now().UTC()
	r.RetainedDataAndListeners = true // relaunch verifies original data, leases and pinned listeners
	if !r.Verified() {
		return r, errors.New("process SIGKILL replacement receipt is incomplete")
	}
	d.crashBlocked = false
	return r, nil
}
