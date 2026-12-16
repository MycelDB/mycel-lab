package env

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/env/processowner"
	adminv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/admin/v1"
)

type processRestartEvidence struct {
	SchemaVersion string               `json:"schemaVersion"`
	Before        processState         `json:"before"`
	Stop          *processowner.Action `json:"gracefulStop,omitempty"`
	After         *processState        `json:"after,omitempty"`
	CommitFence   map[string]uint64    `json:"commitFence,omitempty"`
	Follower      *processFollowerRole `json:"observedFollower,omitempty"`
	Elapsed       time.Duration        `json:"elapsedNanos"`
	OK            bool                 `json:"ok"`
	Error         string               `json:"error,omitempty"`
}

func (d *ProcessDriver) RestartNode(ctx context.Context, handle Environment, node NodeRef) error {
	return d.restartNode(ctx, handle, node, processowner.Start)
}

func (d *ProcessDriver) restartNode(ctx context.Context, handle Environment, node NodeRef, start func(context.Context, processowner.Config) (*processowner.Child, error)) (err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.raft.NodeCount != 1 {
		return ErrUnsupportedCapability
	}
	if !d.isReady(handle) {
		return errors.New("process restart requires a ready owned allocation")
	}
	n := d.nodes[0]
	if (node.Name == "" && node.Ordinal != 0) || (node.Name != "" && (node.Name != n.evidence.Node || (node.Ordinal != 0 && node.Ordinal != -1))) {
		return errors.New("process restart must target myceld-0 by name or ordinal")
	}
	return d.restartLocked(ctx, n, nil, nil, nil, start)
}

func (d *ProcessDriver) restartLocked(ctx context.Context, n *processNode, role *processFollowerRole, fence map[string]uint64, check ProcessFollowerRead, start func(context.Context, processowner.Config) (*processowner.Child, error)) (err error) {
	if d.crashEnabled || d.restartUsed || n.evidence.Generation != 1 || n.admin == nil {
		return errors.New("process restart requires the ready first generation and is allowed once")
	}
	d.restartUsed = true
	started := time.Now()
	evidence := processRestartEvidence{SchemaVersion: "reliability.mycel.io/process-restart/v1alpha1", Before: n.snapshotState(), Follower: role}
	defer func() {
		evidence.Elapsed = time.Since(started)
		if n.evidence.Generation == 2 {
			after := n.snapshotState()
			evidence.After = &after
		}
		evidence.OK = err == nil
		if err != nil {
			evidence.Error = err.Error()
		}
		_, writeErr := d.artifacts.WriteJSON("environment/process-restart.json", evidence)
		err = errors.Join(err, writeErr)
	}()
	groups, err := n.readProcessGroups(ctx)
	if err != nil {
		return err
	}
	if fence == nil {
		fence = make(map[string]uint64, len(groups.GetGroups()))
	}
	if err := recordProcessCommitFence(fence, groups); err != nil {
		return err
	}
	evidence.CommitFence = fence
	if role != nil {
		if err := role.confirm(n, groups); err != nil {
			return err // never reselect after observing an ambiguous role
		}
	}
	if err := d.running(); err != nil {
		return err
	}
	n.evidence.Stage = "restart-stop"
	stop, err := n.child.Stop(ctx)
	evidence.Stop = &stop
	if err != nil {
		return fmt.Errorf("process restart did not verify graceful stop: %w", err)
	}
	if check != nil {
		if err := d.sampleSurvivingReads(ctx, n, check); err != nil {
			return err
		}
	}
	if err := d.relaunchProcessLocked(ctx, n, fence, start); err != nil {
		return err
	}
	if check != nil {
		return check(ctx, n.pinnedEndpoint(), 0)
	}
	return nil
}

func (d *ProcessDriver) verifyProcessRestartInputs(ctx context.Context, n *processNode) error {
	if !sameProcessDirectory(d.root, d.rootID) || !sameProcessDirectory(filepath.Dir(n.launchConfig.Path), d.sharedRuntimeID) ||
		!n.ownsRoot() || !sameProcessDirectory(n.dataDir(), n.dataID) || !sameProcessDirectory(n.runtimeDir(), n.runtimeID) {
		return errors.New("process restart refused changed run directories")
	}
	return verifyStagedProcessBinary(ctx, n.launchConfig.Path, n.evidence.Binary.SHA256)
}

func (d *ProcessDriver) relaunchProcessLocked(ctx context.Context, n *processNode, fence map[string]uint64, start func(context.Context, processowner.Config) (*processowner.Child, error)) error {
	n.evidence.Stage = "restart-revalidate"
	if err := d.verifyProcessRestartInputs(ctx, n); err != nil {
		return err
	}
	if old := n.child.Snapshot(); old.State != processowner.Reaped || !old.StreamsClosed {
		return errors.New("process restart requires the old generation reaped")
	}
	// Keep the original leases even while the node is down. A foreign binder
	// never triggers port relocation, eviction or a retry with a new allocation.
	n.evidence.Stage = "restart-reserve"
	for _, port := range []*processPort{n.port, n.health} {
		if port.lock == nil || port.listener != nil {
			return errors.New("process restart lost its listener lease")
		}
		listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", port.addr)
		if err != nil {
			return errors.New("process restart could not reserve the original listener")
		}
		port.listener = listener
	}
	if err := errors.Join(n.port.handoff(), n.health.handoff()); err != nil {
		return errors.New("process restart listener handoff failed")
	}
	n.evidence.Stage = "restart-launch"
	child, err := start(ctx, n.launchConfig)
	if err != nil {
		return err
	}
	n.child = child
	n.evidence.Generation, n.evidence.Stage = n.evidence.Generation+1, "listener-identity"
	n.evidence.LiveElapsed, n.evidence.ReadyElapsed, n.evidence.RaftGroups = 0, 0, 0
	n.evidence.Authenticated, n.evidence.ClusterHash, n.evidence.NodeHash, n.evidence.AppliedFence = false, "", "", nil
	return d.waitReady(ctx, n, fence)
}

func recordProcessCommitFence(fence map[string]uint64, groups *adminv1.ListRaftGroupsResponse) error {
	for _, group := range groups.GetGroups() {
		if group.GetCommitIndex() == 0 {
			return errors.New("process restart cannot establish a nonzero commit fence")
		}
		id := group.GetGroupId()
		fence[id] = max(fence[id], group.GetCommitIndex())
	}
	return nil
}

func (n *processNode) waitProcessFence(ctx context.Context, groups *adminv1.ListRaftGroupsResponse, fence map[string]uint64) (map[string]uint64, error) {
	for {
		applied, err := checkProcessFence(groups, fence)
		if err == nil {
			return applied, nil
		}
		select {
		case <-ctx.Done():
			return nil, errors.Join(err, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
		groups, err = n.readProcessGroups(ctx) // validates exact group inventory on each poll
		if err != nil {
			return nil, err
		}
	}
}

func verifyStagedProcessBinary(ctx context.Context, path, want string) error {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0o500 || !ownedProcessFile(info) || info.Size() > maxProcessBinaryBytes {
		return errors.New("process restart refused changed staged binary")
	}
	binary, err := os.Open(path)
	if err != nil {
		return errors.New("process restart could not open staged binary")
	}
	defer binary.Close()
	if opened, err := binary.Stat(); err != nil || !os.SameFile(info, opened) {
		return errors.New("process restart refused replaced staged binary")
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(processContextReader{ctx: ctx, r: binary}, maxProcessBinaryBytes+1))
	if err != nil || n != info.Size() || hex.EncodeToString(h.Sum(nil)) != want {
		return errors.New("process restart refused changed staged binary bytes")
	}
	return nil
}

func checkProcessFence(groups *adminv1.ListRaftGroupsResponse, fence map[string]uint64) (map[string]uint64, error) {
	if fence == nil {
		return nil, nil // initial startup has no pre-disruption fence
	}
	if len(groups.GetGroups()) != len(fence) {
		return nil, errors.New("process restart did not recover the fenced Raft group inventory")
	}
	applied := make(map[string]uint64, len(fence))
	for _, group := range groups.GetGroups() {
		id := group.GetGroupId()
		index := fence[id]
		if index == 0 || applied[id] != 0 || group.GetCommitIndex() < index || group.GetAppliedIndex() < index {
			return nil, errors.New("process restart did not apply the pre-stop Raft fence")
		}
		applied[id] = group.GetAppliedIndex()
	}
	return applied, nil
}
