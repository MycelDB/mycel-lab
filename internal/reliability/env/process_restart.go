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
	if handle.processOwner != d || d.closing || d.restartUsed || d.evidence.Stage != "ready" || d.evidence.Generation != 1 || d.admin == nil {
		return errors.New("process restart requires the ready first generation and is allowed once")
	}
	if (node.Name == "" && node.Ordinal != 0) || (node.Name != "" && (node.Name != processNodeName || (node.Ordinal != 0 && node.Ordinal != -1))) {
		return errors.New("process restart must target myceld-0 by name or ordinal")
	}
	if err := d.running(); err != nil {
		return err
	}
	d.restartUsed = true
	started := time.Now()
	evidence := processRestartEvidence{SchemaVersion: "reliability.mycel.io/process-restart/v1alpha1", Before: d.snapshotState()}
	defer func() {
		evidence.Elapsed = time.Since(started)
		if d.evidence.Generation == 2 {
			after := d.snapshotState()
			evidence.After = &after
		}
		evidence.OK = err == nil
		if err != nil {
			evidence.Error = err.Error()
		}
		_, writeErr := d.artifacts.WriteJSON("environment/process-restart.json", evidence)
		err = errors.Join(err, writeErr)
	}()
	groups, err := d.readProcessGroups(ctx)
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
	d.evidence.Stage = "restart-stop"
	stop, err := d.child.Stop(ctx)
	evidence.Stop = &stop
	if err != nil {
		return fmt.Errorf("process restart did not verify graceful stop: %w", err)
	}
	d.evidence.Stage = "restart-revalidate"
	if !d.ownsRoot() || !sameProcessDirectory(d.dataDir(), d.dataID) || !sameProcessDirectory(d.runtimeDir(), d.runtimeID) {
		return errors.New("process restart refused changed run directories")
	}
	if err := verifyStagedProcessBinary(ctx, d.launchConfig.Path, d.evidence.Binary.SHA256); err != nil {
		return err
	}
	// Keep the original leases even while the node is down. A foreign binder
	// never triggers port relocation, eviction or a retry with a new allocation.
	d.evidence.Stage = "restart-reserve"
	for _, port := range []*processPort{d.port, d.health} {
		if port.lock == nil || port.listener != nil {
			return errors.New("process restart lost its listener lease")
		}
		listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", port.addr)
		if err != nil {
			return errors.New("process restart could not reserve the original listener")
		}
		port.listener = listener
	}
	if err := errors.Join(d.port.handoff(), d.health.handoff()); err != nil {
		return errors.New("process restart listener handoff failed")
	}
	d.evidence.Stage = "restart-launch"
	child, err := start(ctx, d.launchConfig)
	if err != nil {
		return err
	}
	d.child = child
	d.evidence.Generation, d.evidence.Stage = 2, "listener-identity"
	d.evidence.LiveElapsed, d.evidence.ReadyElapsed, d.evidence.RaftGroups = 0, 0, 0
	d.evidence.Authenticated, d.evidence.ClusterHash, d.evidence.NodeHash = false, "", ""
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
