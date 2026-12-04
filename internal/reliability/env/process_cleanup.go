package env

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/MycelDB/mycel-lab/internal/reliability/env/processowner"
)

type processCleanupEvidence struct {
	SchemaVersion string               `json:"schemaVersion"`
	Nodes         []processNodeCleanup `json:"nodes,omitempty"`
	processNodeCleanup
}

type processNodeCleanup struct {
	Node           string                `json:"node,omitempty"`
	Child          *processowner.Cleanup `json:"child,omitempty"`
	PortsReleased  bool                  `json:"portsReleased"`
	ScratchAbsent  bool                  `json:"scratchAbsent"`
	DataRetained   bool                  `json:"dataRetained"`
	VerifiedAbsent bool                  `json:"verifiedAbsent"`
	Error          string                `json:"error,omitempty"`
}

func (d *ProcessDriver) Delete(ctx context.Context, handle Environment) error {
	return d.Dispose(ctx, handle, false)
}

// Dispose stops every owned child even during partial startup. Retention never
// keeps a process, lease, executable, or TLS key.
func (d *ProcessDriver) Dispose(ctx context.Context, handle Environment, retain bool) (err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if handle.processOwner != d {
		return errors.New("unknown process allocation")
	}
	if d.closing {
		return d.cleanupErr
	}
	d.closing = true
	const schema = "reliability.mycel.io/process-cleanup/v1alpha1"
	evidence := processCleanupEvidence{SchemaVersion: schema}
	defer func() {
		if d.cleanupErr != nil {
			evidence.Error = d.cleanupErr.Error()
		}
		_, writeErr := d.artifacts.WriteJSON("environment/process-cleanup.json", evidence)
		d.cleanupErr = errors.Join(d.cleanupErr, writeErr, d.captureState(d.artifacts, "environment/process-terminal.json"))
		err = d.cleanupErr
	}()
	owned := sameProcessDirectory(d.root, d.rootID)
	receipts := make([]processNodeCleanup, len(d.nodes))
	nodeErrors := make([]error, len(d.nodes))
	var wg sync.WaitGroup
	for i, n := range d.nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			receipt := &receipts[i]
			receipt.Node = n.evidence.Node
			if err := n.dispose(ctx, retain, owned, receipt); err != nil {
				receipt.Error = err.Error()
				nodeErrors[i] = fmt.Errorf("%s: %w", n.evidence.Node, err)
			}
		}()
	}
	wg.Wait()
	d.cleanupErr = errors.Join(nodeErrors...)
	evidence.PortsReleased, evidence.VerifiedAbsent = true, true
	for _, receipt := range receipts {
		evidence.PortsReleased = evidence.PortsReleased && receipt.PortsReleased
		evidence.VerifiedAbsent = evidence.VerifiedAbsent && receipt.VerifiedAbsent
		evidence.DataRetained = evidence.DataRetained || receipt.DataRetained
	}
	if d.raft.NodeCount == 1 && len(receipts) == 1 {
		evidence.Child = receipts[0].Child
	} else {
		evidence.SchemaVersion = "reliability.mycel.io/process-cluster-cleanup/v1alpha1"
		evidence.Nodes = receipts
	}
	if !evidence.VerifiedAbsent {
		return d.cleanupErr
	}
	if !pathAbsent(d.root) {
		if !sameProcessDirectory(d.root, d.rootID) {
			d.cleanupErr = errors.Join(d.cleanupErr, errors.New("process allocation root changed; refusing deletion"))
			evidence.VerifiedAbsent = false
			return d.cleanupErr
		}
		target := d.root
		if evidence.DataRetained {
			target = filepath.Join(d.root, "runtime")
		}
		if err := os.RemoveAll(target); err != nil || !pathAbsent(target) {
			d.cleanupErr = errors.Join(d.cleanupErr, errors.New("could not remove shared process scratch"))
			evidence.VerifiedAbsent = false
			return d.cleanupErr
		}
	}
	d.finished, d.retained = true, evidence.DataRetained
	evidence.ScratchAbsent = !d.retained
	return d.cleanupErr
}

func (n *processNode) dispose(ctx context.Context, retain, ownedAllocation bool, evidence *processNodeCleanup) error {
	if n.admin != nil {
		_ = n.admin.Close()
		n.admin = nil
	}
	n.password = ""
	n.launchConfig = processowner.Config{}
	var stopErr error
	if n.child != nil {
		cleanup, err := n.child.Cleanup(ctx)
		evidence.Child = &cleanup
		if err != nil || cleanup.Final.State != processowner.Reaped || !cleanup.Final.StreamsClosed {
			return errors.New("process cleanup could not prove direct-child reap and capture closure")
		}
		if cleanup.Graceful != nil && cleanup.Graceful.Error != "" {
			stopErr = errors.New("process did not stop gracefully; direct-child reap verified separately")
		} else if cleanup.Graceful == nil && n.evidence.Stage == "ready" {
			stopErr = errors.New("process exited unexpectedly before shutdown")
		}
	}
	// Verify only the owned handles. Do not probe or rebind the ports.
	if err := errors.Join(n.port.release(), n.health.release()); err != nil {
		return errors.Join(stopErr, errors.New("process lease release failed"))
	}
	evidence.PortsReleased = true
	if !ownedAllocation || !n.ownsRoot() {
		return errors.Join(stopErr, errors.New("process scratch ownership changed; refusing deletion"))
	}
	if retain && n.dataID != nil {
		if !sameProcessDirectory(n.dataDir(), n.dataID) {
			return errors.Join(stopErr, errors.New("retained process data directory is not verified"))
		}
		if err := os.RemoveAll(n.runtimeDir()); err != nil || !pathAbsent(n.runtimeDir()) {
			return errors.Join(stopErr, errors.New("could not remove process runtime scratch"))
		}
		evidence.DataRetained = true
	} else {
		if err := os.RemoveAll(n.root); err != nil || !pathAbsent(n.root) {
			return errors.Join(stopErr, errors.New("could not remove process scratch"))
		}
		evidence.ScratchAbsent = true
	}
	evidence.VerifiedAbsent = true // live resources; disk retention is separate
	return stopErr
}

func (d *ProcessDriver) VerifyDeleted(ctx context.Context, handle Environment) (DeletionVerification, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := DeletionVerification{Supported: true}
	if handle.processOwner != d || !d.finished {
		return out, errors.New("process allocation absence not verified")
	}
	for _, n := range d.nodes {
		if !n.port.released() || !n.health.released() {
			return out, errors.New("process lease absence not verified")
		}
		if !pathAbsent(n.root) && (!d.retained || !n.ownsRoot() || !pathAbsent(n.runtimeDir()) || !sameProcessDirectory(n.dataDir(), n.dataID)) {
			return out, errors.New("process node scratch absence not verified")
		}
	}
	if d.retained {
		if !sameProcessDirectory(d.root, d.rootID) || !pathAbsent(filepath.Join(d.root, "runtime")) {
			return out, errors.New("shared process runtime scratch absence not verified")
		}
	} else if !pathAbsent(d.root) {
		return out, errors.New("process scratch absence not verified")
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	out.Completed = true
	return out, nil
}

// RetainedDataDir is a local-only locator; never write it into run evidence.
func (d *ProcessDriver) RetainedDataDir() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.retained {
		if len(d.nodes) == 1 && d.raft.NodeCount == 1 {
			return d.nodes[0].dataDir()
		}
		return d.root
	}
	return ""
}
