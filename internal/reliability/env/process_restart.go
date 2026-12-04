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
	if n.restartUsed || n.evidence.Generation != 1 || n.admin == nil {
		return errors.New("process restart requires the ready first generation and is allowed once")
	}
	if (node.Name == "" && node.Ordinal != 0) || (node.Name != "" && (node.Name != n.evidence.Node || (node.Ordinal != 0 && node.Ordinal != -1))) {
		return errors.New("process restart must target myceld-0 by name or ordinal")
	}
	n.restartUsed = true
	started := time.Now()
	evidence := processRestartEvidence{SchemaVersion: "reliability.mycel.io/process-restart/v1alpha1", Before: n.snapshotState()}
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
	evidence.CommitFence = make(map[string]uint64, len(groups.GetGroups()))
	for _, group := range groups.GetGroups() {
		if group.GetCommitIndex() == 0 {
			return errors.New("process restart cannot establish a nonzero commit fence")
		}
		evidence.CommitFence[group.GetGroupId()] = group.GetCommitIndex()
	}
	n.evidence.Stage = "restart-stop"
	stop, err := n.child.Stop(ctx)
	evidence.Stop = &stop
	if err != nil {
		return fmt.Errorf("process restart did not verify graceful stop: %w", err)
	}
	n.evidence.Stage = "restart-revalidate"
	if !n.ownsRoot() || !sameProcessDirectory(n.dataDir(), n.dataID) || !sameProcessDirectory(n.runtimeDir(), n.runtimeID) {
		return errors.New("process restart refused changed run directories")
	}
	if err := verifyStagedProcessBinary(ctx, n.launchConfig.Path, n.evidence.Binary.SHA256); err != nil {
		return err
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
	n.evidence.Generation, n.evidence.Stage = 2, "listener-identity"
	n.evidence.LiveElapsed, n.evidence.ReadyElapsed, n.evidence.RaftGroups = 0, 0, 0
	n.evidence.Authenticated, n.evidence.ClusterHash, n.evidence.NodeHash = false, "", ""
	return d.waitReady(ctx, evidence.CommitFence)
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
