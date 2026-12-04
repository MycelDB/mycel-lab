package env

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/env/processowner"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
	mycel "github.com/myceldb/mycel-go-sdk"
)

const processNodeName = "myceld-0"

// ProcessDriver owns one allocation. The runner must finalize any nonempty
// environment returned by Create, even if launch or readiness failed.
type ProcessDriver struct {
	confirmed bool
	binary    string

	mu             sync.Mutex
	root           string
	rootID         os.FileInfo
	dataID         os.FileInfo
	runtimeID      os.FileInfo
	launchConfig   processowner.Config // private staged path and allowlisted settings; never evidence
	artifacts      *artifacts.Sink
	addSecrets     func(...string)
	created        bool
	closing        bool
	finished       bool
	retained       bool
	cleanupErr     error
	port           *processPort
	health         *processPort
	child          *processowner.Child
	admin          *mycel.AdminClient
	password       string
	clusterName    string
	clusterID      string
	nodeID         string
	nodeKey        string
	restartUsed    bool
	partitionCount int
	evidence       processState
}

type processPort struct {
	addr     string
	listener net.Listener
	lock     *os.File
}

func (p *processPort) handoff() error {
	if p == nil || p.listener == nil {
		return nil
	}
	err := p.listener.Close()
	p.listener = nil
	return err
}

func (p *processPort) release() error {
	if p == nil {
		return nil
	}
	err := p.handoff()
	if p.lock != nil {
		err = errors.Join(err, p.lock.Close())
		p.lock = nil
	}
	return err
}

func (p *processPort) released() bool { return p == nil || (p.listener == nil && p.lock == nil) }

type processState struct {
	SchemaVersion string                      `json:"schemaVersion"`
	Node          string                      `json:"node"`
	Generation    int                         `json:"generation,omitempty"`
	Stage         string                      `json:"stage"`
	Binary        *processBinaryEvidence      `json:"binary,omitempty"`
	Raft          spec.RaftSpec               `json:"raft"`
	LiveElapsed   time.Duration               `json:"liveElapsedNanos,omitempty"`
	ReadyElapsed  time.Duration               `json:"readyElapsedNanos,omitempty"`
	Authenticated bool                        `json:"authenticated"`
	RaftGroups    int                         `json:"raftGroups,omitempty"`
	ClusterHash   string                      `json:"clusterIdHash,omitempty"`
	NodeHash      string                      `json:"nodeIdHash,omitempty"`
	AppliedFence  map[string]uint64           `json:"appliedFence,omitempty"`
	Child         *processowner.Snapshot      `json:"child,omitempty"`
	Stdout        *processowner.StreamCapture `json:"stdout,omitempty"`
	Stderr        *processowner.StreamCapture `json:"stderr,omitempty"`
}

type processCleanupEvidence struct {
	SchemaVersion  string                `json:"schemaVersion"`
	Child          *processowner.Cleanup `json:"child,omitempty"`
	PortsReleased  bool                  `json:"portsReleased"`
	ScratchAbsent  bool                  `json:"scratchAbsent"`
	DataRetained   bool                  `json:"dataRetained"`
	VerifiedAbsent bool                  `json:"verifiedAbsent"`
	Error          string                `json:"error,omitempty"`
}

func (d *ProcessDriver) Name() string { return spec.ProcessEnvironmentDriver }

func (d *ProcessDriver) Capabilities() CapabilitySet {
	return liveProcessCapabilities()
}

func liveProcessCapabilities() CapabilitySet {
	return NewCapabilitySet(CapabilityArtifacts, CapabilityPerNodeEndpoints, CapabilityNodeRestart)
}

func (d *ProcessDriver) Validate(spec.EnvironmentSpec) error { return nil } // selection validates the original options

func (d *ProcessDriver) Preflight(ctx context.Context, _ spec.EnvironmentSpec) error {
	if err := RequireDestructiveConfirmation(Options{ConfirmDestructive: d.confirmed}); err != nil {
		return err
	}
	return ctx.Err()
}

// SetEvidence binds private-input filtering and terminal output before any allocation.
func (d *ProcessDriver) SetEvidence(sink *artifacts.Sink, addSecrets func(...string)) {
	d.artifacts, d.addSecrets = sink, addSecrets
}

func (d *ProcessDriver) Create(ctx context.Context, scenario spec.ResolvedScenario, environment spec.EnvironmentSpec) (Environment, error) {
	return d.create(ctx, scenario, environment, processowner.Start)
}

func (d *ProcessDriver) create(ctx context.Context, scenario spec.ResolvedScenario, environment spec.EnvironmentSpec, launch func(context.Context, processowner.Config) (*processowner.Child, error)) (Environment, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.created || d.closing {
		return Environment{}, errors.New("process allocation is single-use")
	}
	if err := d.Preflight(ctx, environment); err != nil {
		return Environment{}, err
	}
	if err := ValidateLiveProcessTopology(scenario.Cluster); err != nil {
		return Environment{}, err
	}
	if d.artifacts == nil || d.addSecrets == nil {
		return Environment{}, errors.New("process requires a redacted evidence sink")
	}
	// Resolve aliases before checking containment. Native scratch must never be
	// inside the tree that the runner scans, inventories and exports.
	base, err := filepath.EvalSymlinks(os.TempDir())
	if err != nil || !filepath.IsAbs(base) {
		return Environment{}, errors.New("resolve private process scratch parent")
	}
	artifactRoot, err := filepath.EvalSymlinks(d.artifacts.Root())
	if err != nil {
		return Environment{}, errors.New("resolve process artifact root")
	}
	artifactRoot, err = filepath.Abs(artifactRoot)
	if err != nil || pathContains(artifactRoot, base) {
		return Environment{}, errors.New("process scratch must be outside the artifact root")
	}
	root, err := os.MkdirTemp(base, "mycel-lab-process-")
	if err != nil {
		return Environment{}, errors.New("create private process scratch")
	}
	d.root, d.created = root, true
	handle := Environment{Name: "native-process", Driver: d.Name(), processOwner: d}
	d.evidence = processState{SchemaVersion: "reliability.mycel.io/process-state/v1alpha1", Node: processNodeName, Stage: "prepare", Raft: scenario.Cluster.Raft}
	d.rootID, err = os.Lstat(root)
	if err != nil || !d.ownsRoot() {
		return handle, errors.New("process scratch ownership is not verified")
	}
	d.addSecrets(root, d.binary)
	data, runtimeDir := d.dataDir(), d.runtimeDir()
	for _, dir := range []string{data, runtimeDir, filepath.Join(runtimeDir, "home"), filepath.Join(runtimeDir, "tmp")} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			return handle, errors.New("create isolated process directory")
		}
	}
	d.dataID, err = os.Lstat(data)
	if err != nil {
		return handle, errors.New("record owned process data directory")
	}
	d.runtimeID, err = os.Lstat(runtimeDir)
	if err != nil {
		return handle, errors.New("record owned process runtime directory")
	}
	d.evidence.Stage = "stage-binary"
	staged := filepath.Join(runtimeDir, "myceld")
	d.evidence.Binary, err = stageProcessBinary(ctx, d.binary, staged)
	if err != nil {
		return handle, err
	}
	d.evidence.Stage = "allocate-listeners"
	if d.port, err = reserveProcessPort(ctx); err != nil {
		return handle, err
	}
	d.addSecrets(d.port.addr)
	if d.health, err = reserveProcessPort(ctx); err != nil {
		return handle, err
	}
	d.addSecrets(d.health.addr)
	d.evidence.Stage = "bootstrap-config"
	if err := writeProcessTLS(runtimeDir); err != nil {
		return handle, err
	}
	d.password, d.clusterName = rand.Text(), "lab-"+rand.Text()
	peerToken, signingKey := rand.Text(), makeProcessSigningKey()
	d.addSecrets(d.password, d.clusterName, peerToken, signingKey)
	raft := scenario.Cluster.Raft
	d.partitionCount = raft.PartitionCount
	variables := []string{
		"HOME=" + filepath.Join(runtimeDir, "home"), "TMPDIR=" + filepath.Join(runtimeDir, "tmp"),
		"MYCELD_DATA_DIR=" + data, "MYCELD_MODE=mesh", "MYCELD_NODE_NAME=" + processNodeName,
		"MYCELD_GRPC_ADDR=" + d.port.addr, "MYCELD_HEALTH_ADDR=" + d.health.addr,
		"MYCELD_CLUSTER_NAME=" + d.clusterName, "MYCELD_CLUSTER_BACKEND_ADVERTISE_ADDR=" + d.port.addr,
		"MYCELD_CLUSTER_BACKEND_AUTH_TOKEN=" + peerToken, "MYCELD_ACCESS_TOKEN_SIGNING_SECRET_B64=" + signingKey,
		"MYCELD_TLS_CERT_FILE=" + d.caFile(), "MYCELD_TLS_KEY_FILE=" + filepath.Join(runtimeDir, "key.pem"),
		"MYCELD_CLUSTER_RAFT_NODE_COUNT=1", "MYCELD_CLUSTER_RAFT_REPLICA_FACTOR=1", "MYCELD_CLUSTER_RAFT_LOCAL_NODE_ID=1",
		"MYCELD_CLUSTER_RAFT_NODE_ADDRS=" + d.port.addr, "MYCELD_CLUSTER_RAFT_PARTITION_COUNT=" + strconv.Itoa(raft.PartitionCount),
		"MYCELD_CLUSTER_RAFT_ELECTION_TICK=" + strconv.Itoa(raft.ElectionTick), "MYCELD_CLUSTER_RAFT_HEARTBEAT_TICK=" + strconv.Itoa(raft.HeartbeatTick),
		"MYCELD_CLUSTER_RAFT_SEND_TIMEOUT=" + raft.SendTimeout.String(), "MYCELD_CLUSTER_RAFT_COMPACTION_MODE=off", "MYCELD_BLOB_BACKEND=local",
	}
	d.evidence.Stage = "launch"
	if err := errors.Join(d.port.handoff(), d.health.handoff()); err != nil {
		return handle, errors.New("release process reservation sockets for launch")
	}
	d.launchConfig = processowner.Config{Path: staged, Dir: runtimeDir, Env: variables}
	bootstrap := d.launchConfig
	bootstrap.Env = append(append([]string(nil), variables...), "MYCELD_BOOTSTRAP_ADMIN_USERNAME=admin", "MYCELD_BOOTSTRAP_ADMIN_PASSWORD="+d.password)
	d.child, err = launch(ctx, bootstrap)
	if err != nil {
		return handle, err
	}
	d.evidence.Generation = 1
	d.evidence.Stage = "listener-identity"
	return handle, nil
}

func ValidateLiveProcessTopology(cluster spec.ClusterSpec) error {
	raft := cluster.Raft
	if cluster.Nodes != 1 || raft.NodeCount != 1 || raft.ReplicaFactor != 1 || raft.PartitionCount < 1 || raft.PartitionCount > 64 {
		return errors.New("live process execution supports one Raft voter and 1–64 partitions")
	}
	compaction := raft.Compaction
	if raft.ElectionTick < 0 || raft.HeartbeatTick < 0 || (raft.ElectionTick > 0 && raft.HeartbeatTick >= raft.ElectionTick) || raft.SendTimeout.Duration < 0 {
		return errors.New("live process execution received invalid Raft timing options")
	}
	if (compaction.Mode != "" && compaction.Mode != "off") || compaction.SnapshotEntries != 0 || compaction.SnapshotInterval.Duration != 0 || compaction.SnapshotMaxLogBytes != 0 || compaction.SnapshotMinRetainEntries != 0 {
		return errors.New("live process execution requires Raft compaction off with no snapshot overrides")
	}
	return nil
}

func (d *ProcessDriver) Nodes(ctx context.Context, handle Environment) ([]Node, error) {
	if handle.processOwner != d {
		return nil, errors.New("unknown process allocation")
	}
	return []Node{{Name: processNodeName, Ordinal: 0, Role: "daemon", Resource: "process/" + processNodeName}}, ctx.Err()
}

func (d *ProcessDriver) Endpoints(ctx context.Context, handle Environment) ([]Endpoint, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if handle.processOwner != d || d.closing || d.evidence.Stage != "ready" || d.child.Snapshot().State != processowner.Running {
		return nil, errors.New("process allocation is not ready")
	}
	return []Endpoint{{NodeName: processNodeName, DaemonAddr: d.port.addr, Scheme: "grpcs"}}, ctx.Err()
}

func (d *ProcessDriver) Exec(context.Context, Environment, NodeRef, ExecRequest) (ExecResult, error) {
	return ExecResult{}, ErrUnsupportedCapability
}

func (d *ProcessDriver) RollingRestart(context.Context, Environment) error {
	return ErrUnsupportedCapability
}

func (d *ProcessDriver) CaptureState(_ context.Context, handle Environment, sink *artifacts.Sink) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if handle.processOwner != d {
		return errors.New("unknown process allocation")
	}
	return d.captureState(sink, "environment/process-state.json")
}

func (d *ProcessDriver) captureState(sink *artifacts.Sink, name string) error {
	_, err := sink.WriteJSON(name, d.snapshotState())
	return err
}

func (d *ProcessDriver) snapshotState() processState {
	state := d.evidence
	if d.child != nil {
		snapshot := d.child.Snapshot()
		stdout, stderr := d.child.Logs()
		state.Child, state.Stdout, state.Stderr = &snapshot, &stdout, &stderr
	}
	return state
}

func (d *ProcessDriver) Delete(ctx context.Context, handle Environment) error {
	return d.Dispose(ctx, handle, false)
}

// Dispose stops the child even when retaining data, and writes terminal evidence.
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
	evidence := processCleanupEvidence{SchemaVersion: "reliability.mycel.io/process-cleanup/v1alpha1"}
	defer func() {
		if d.cleanupErr != nil {
			evidence.Error = d.cleanupErr.Error()
		}
		_, writeErr := d.artifacts.WriteJSON("environment/process-cleanup.json", evidence)
		terminalErr := d.captureState(d.artifacts, "environment/process-terminal.json")
		d.cleanupErr = errors.Join(d.cleanupErr, writeErr, terminalErr)
		err = d.cleanupErr
	}()
	d.cleanupErr = d.dispose(ctx, retain, &evidence)
	return d.cleanupErr
}

func (d *ProcessDriver) dispose(ctx context.Context, retain bool, evidence *processCleanupEvidence) error {
	if d.admin != nil {
		_ = d.admin.Close()
		d.admin = nil
	}
	d.password = ""
	d.launchConfig = processowner.Config{}
	var stopErr error
	if d.child != nil {
		cleanup, err := d.child.Cleanup(ctx)
		evidence.Child = &cleanup
		if err != nil || cleanup.Final.State != processowner.Reaped || !cleanup.Final.StreamsClosed {
			return errors.New("process cleanup could not prove direct-child reap and capture closure")
		}
		if cleanup.Graceful != nil && cleanup.Graceful.Error != "" {
			stopErr = errors.New("process did not stop gracefully; direct-child reap verified separately")
		} else if cleanup.Graceful == nil && d.evidence.Stage == "ready" {
			stopErr = errors.New("process exited unexpectedly before shutdown")
		}
	}
	// Do not rebind or interrogate a port at teardown: it can legitimately
	// belong to someone else after handoff. Prove only our leases and child gone.
	if err := errors.Join(d.port.release(), d.health.release()); err != nil {
		return errors.Join(stopErr, errors.New("process lease release failed"))
	}
	evidence.PortsReleased = true
	if !d.ownsRoot() {
		return errors.Join(stopErr, errors.New("process scratch ownership changed; refusing deletion"))
	}
	if retain {
		info, err := os.Lstat(d.dataDir())
		if err != nil || !info.IsDir() || info.Mode().Perm() != 0o700 || !ownedProcessFile(info) {
			return errors.Join(stopErr, errors.New("retained process data directory is not verified"))
		}
		if err := os.RemoveAll(d.runtimeDir()); err != nil || !pathAbsent(d.runtimeDir()) {
			return errors.Join(stopErr, errors.New("could not remove process runtime scratch"))
		}
		d.retained, evidence.DataRetained = true, true
	} else {
		if err := os.RemoveAll(d.root); err != nil || !pathAbsent(d.root) {
			return errors.Join(stopErr, errors.New("could not remove process scratch"))
		}
		evidence.ScratchAbsent = true
	}
	d.finished, evidence.VerifiedAbsent = true, true // live resources; disk retention is separate
	return stopErr
}

func (d *ProcessDriver) VerifyDeleted(ctx context.Context, handle Environment) (DeletionVerification, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := DeletionVerification{Supported: true}
	if handle.processOwner != d || !d.finished || !d.port.released() || !d.health.released() {
		return out, errors.New("process allocation absence not verified")
	}
	if d.retained {
		if !d.ownsRoot() || !pathAbsent(d.runtimeDir()) {
			return out, errors.New("process runtime scratch absence not verified")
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

// RetainedDataDir is a local-only locator; never write it to the run evidence.
func (d *ProcessDriver) RetainedDataDir() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.retained {
		return d.dataDir()
	}
	return ""
}

func (d *ProcessDriver) runtimeDir() string { return filepath.Join(d.root, "runtime") }
func (d *ProcessDriver) dataDir() string    { return filepath.Join(d.root, "data") }
func (d *ProcessDriver) caFile() string     { return filepath.Join(d.runtimeDir(), "cert.pem") }

func (d *ProcessDriver) ownsRoot() bool { return sameProcessDirectory(d.root, d.rootID) }

func sameProcessDirectory(path string, original os.FileInfo) bool {
	info, err := os.Lstat(path)
	return err == nil && original != nil && info.IsDir() && info.Mode().Perm() == 0o700 && ownedProcessFile(info) && os.SameFile(original, info)
}

func pathAbsent(path string) bool { _, err := os.Lstat(path); return errors.Is(err, os.ErrNotExist) }

func pathContains(parent, path string) bool {
	relative, err := filepath.Rel(parent, path)
	return err == nil && filepath.IsLocal(relative)
}
