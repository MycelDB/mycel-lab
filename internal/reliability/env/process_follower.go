package env

import (
	"context"
	"errors"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/env/processowner"
	adminv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/admin/v1"
)

// ProcessRestartEndpoint is a private, pinned route from the owned allocation.
type ProcessRestartEndpoint struct {
	Node      string
	Addr      string `json:"-"`
	TLSCAFile string `json:"-"`
}

// ProcessFollowerRead runs a bounded read against an exact owned endpoint. A
// nonzero stoppedRaftID means the original child is reaped and not yet relaunched;
// zero means this is the recovered endpoint. The callback must not call the driver.
type ProcessFollowerRead func(ctx context.Context, endpoint ProcessRestartEndpoint, stoppedRaftID uint64) error

func (n *processNode) readEndpoint() ProcessRestartEndpoint {
	return ProcessRestartEndpoint{Node: n.evidence.Node, Addr: n.port.addr, TLSCAFile: n.caFile()}
}

type processFollowerRole struct {
	GroupID      string    `json:"groupId"`
	RaftNodeID   uint64    `json:"raftNodeId"`
	LeaderNodeID uint64    `json:"leaderNodeId"`
	Term         uint64    `json:"term"`
	Generation   int       `json:"generation"`
	RecheckedAt  time.Time `json:"recheckedAt,omitempty"`
}

func (d *ProcessDriver) RestartFollower(ctx context.Context, handle Environment, groupID string, read ProcessFollowerRead) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.raft.NodeCount != 3 || !d.isReady(handle) || d.restartUsed || read == nil {
		return errors.New("process follower restart requires one ready, owned three-voter allocation and a graph read check")
	}
	views := make([]*adminv1.ListRaftGroupsResponse, 0, len(d.nodes))
	fence := make(map[string]uint64, d.raft.PartitionCount+1)
	for _, n := range d.nodes {
		groups, err := n.readProcessGroups(ctx) // checks the exact IDs and placement
		if err != nil {
			return err
		}
		if err := recordProcessCommitFence(fence, groups); err != nil {
			return err
		}
		views = append(views, groups)
	}
	role, err := selectProcessFollower(groupID, views)
	if err != nil {
		return err
	}
	return d.restartLocked(ctx, d.nodes[role.RaftNodeID-1], &role, fence, read, processowner.Start)
}

// The role is scoped to exactly one group, not a claim that this voter leads
// no other groups. After selecting it we pin the target's first generation.
func selectProcessFollower(groupID string, views []*adminv1.ListRaftGroupsResponse) (processFollowerRole, error) {
	role := processFollowerRole{GroupID: groupID, Generation: 1}
	if groupID == "" || len(views) != 3 {
		return role, errors.New("process follower selection requires three views of an explicit Raft group")
	}
	for ordinal, view := range views {
		g := observedProcessGroup(view, groupID)
		leader, term := g.GetLeaderNodeId(), g.GetTerm()
		if g.GetLocalNodeId() != uint64(ordinal+1) || leader < 1 || leader > 3 || term == 0 ||
			(ordinal > 0 && (role.LeaderNodeID != leader || role.Term != term)) {
			return role, errors.New("no consistent follower observation from all three voters")
		}
		role.LeaderNodeID, role.Term = leader, term
		if role.RaftNodeID == 0 && g.GetLocalNodeId() != leader {
			role.RaftNodeID = g.GetLocalNodeId()
		}
	}
	return role, nil
}

func (r *processFollowerRole) confirm(n *processNode, groups *adminv1.ListRaftGroupsResponse) error {
	g := observedProcessGroup(groups, r.GroupID)
	if n.evidence.Generation != r.Generation || uint64(n.ordinal+1) != r.RaftNodeID || g.GetLocalNodeId() != r.RaftNodeID ||
		r.LeaderNodeID == r.RaftNodeID || g.GetLeaderNodeId() != r.LeaderNodeID || g.GetTerm() != r.Term {
		return errors.New("process follower role changed or was inconclusive before signal")
	}
	r.RecheckedAt = time.Now().UTC()
	return nil
}

func observedProcessGroup(groups *adminv1.ListRaftGroupsResponse, groupID string) *adminv1.RaftGroupStatus {
	for _, g := range groups.GetGroups() {
		if g.GetGroupId() == groupID {
			return g
		}
	}
	return nil
}

type processReadSample struct {
	Node         string        `json:"node"`
	StartedAt    time.Time     `json:"startedAt"`
	FinishedAt   time.Time     `json:"finishedAt"`
	Elapsed      time.Duration `json:"elapsedNanos"`
	StrongReadOK bool          `json:"strongReadOk"`
	Failure      string        `json:"failure,omitempty"`
}

// These samples run strictly between the old reap and the new launch. Two
// successes show observed read service, not uninterrupted service or writes.
func (d *ProcessDriver) sampleSurvivingReads(ctx context.Context, stopped *processNode, read ProcessFollowerRead) (err error) {
	report := struct {
		SchemaVersion        string              `json:"schemaVersion"`
		StoppedNode          string              `json:"stoppedNode"`
		StoppedGeneration    int                 `json:"stoppedGeneration"`
		GraphWritesExercised bool                `json:"graphWritesExercised"`
		Samples              []processReadSample `json:"samples"`
	}{SchemaVersion: "reliability.mycel.io/process-restart-availability/v1alpha1", StoppedNode: stopped.evidence.Node, StoppedGeneration: stopped.evidence.Generation}
	defer func() {
		_, writeErr := d.artifacts.WriteJSON("environment/process-restart-availability.json", report)
		err = errors.Join(err, writeErr)
	}()
	if state := stopped.child.Snapshot(); state.State != processowner.Reaped || !state.StreamsClosed {
		return errors.New("survivor probes require the old generation reaped")
	}
	for _, n := range d.nodes {
		if n == stopped {
			continue
		}
		if err := n.running(); err != nil {
			return err
		}
		start := time.Now()
		sampleCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		readErr := read(sampleCtx, n.readEndpoint(), uint64(stopped.ordinal+1))
		var failure string
		switch {
		case n.running() != nil:
			failure = "survivor-not-running"
		case sampleCtx.Err() != nil:
			failure = "sample-canceled-or-timed-out"
		case readErr != nil:
			failure = "strong-read-not-verified"
		}
		cancel()
		end := time.Now()
		report.Samples = append(report.Samples, processReadSample{Node: n.evidence.Node, StartedAt: start.UTC(), FinishedAt: end.UTC(), Elapsed: end.Sub(start), StrongReadOK: failure == "", Failure: failure})
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}
