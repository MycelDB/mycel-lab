package env

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/env/processowner"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
	mycel "github.com/myceldb/mycel-go-sdk"
)

// ProcessDriver owns one allocation. The runner must finalize any nonempty
// environment returned by Create, even if launch or readiness failed.
type ProcessDriver struct {
	confirmed bool
	binary    string

	mu              sync.Mutex
	root            string
	rootID          os.FileInfo
	sharedRuntimeID os.FileInfo
	restartUsed     bool
	crashEnabled    bool
	crashBlocked    bool
	nodes           []*processNode
	raft            spec.RaftSpec
	artifacts       *artifacts.Sink
	addSecrets      func(...string)
	closing         bool
	finished        bool
	retained        bool
	cleanupErr      error
}

type processNode struct {
	ordinal      int
	root         string
	rootID       os.FileInfo
	dataID       os.FileInfo
	runtimeID    os.FileInfo
	launchConfig processowner.Config // private staged path and allowlisted settings; never evidence
	port         *processPort
	health       *processPort
	child        *processowner.Child
	admin        *mycel.AdminClient
	password     string
	clusterName  string
	clusterID    string
	nodeID       string
	nodeKey      string
	evidence     processState
}

func processNodeName(ordinal int) string { return "myceld-" + strconv.Itoa(ordinal) }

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

func (d *ProcessDriver) Name() string { return spec.ProcessEnvironmentDriver }

func (d *ProcessDriver) Capabilities() CapabilitySet {
	d.mu.Lock()
	defer d.mu.Unlock()
	return liveProcessCapabilities(d.raft.NodeCount)
}

func liveProcessCapabilities(voters int) CapabilitySet {
	caps := NewCapabilitySet(CapabilityArtifacts, CapabilityPerNodeEndpoints)
	if voters <= 1 || voters == 3 { // Live target restrictions are checked in the plan and again at restart.
		caps[CapabilityNodeRestart] = struct{}{}
	}
	return caps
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
	if d.root != "" || d.closing {
		return Environment{}, errors.New("process allocation is single-use")
	}
	if err := d.Preflight(ctx, environment); err != nil {
		return Environment{}, err
	}
	if err := ValidateLiveProcessTopology(scenario.Cluster); err != nil {
		return Environment{}, err
	}
	if err := ValidateLiveProcessCapabilities(scenario.Cluster.Nodes, environment.Capabilities.Required); err != nil {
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
	d.root, err = os.MkdirTemp(base, "mycel-lab-process-")
	if err != nil {
		return Environment{}, errors.New("create private process scratch")
	}
	handle := Environment{Name: "native-process", Driver: d.Name(), processOwner: d}
	d.raft = scenario.Cluster.Raft
	for _, phase := range scenario.Phases {
		for _, event := range phase.Events {
			d.crashEnabled = d.crashEnabled || event.Type == spec.ProcessCrashSoakEvent
		}
	}
	d.addSecrets(d.root, d.binary)
	d.rootID, err = os.Lstat(d.root)
	if err != nil || !sameProcessDirectory(d.root, d.rootID) {
		return handle, errors.New("process scratch ownership is not verified")
	}

	clusterName, peerToken, signingKey := "lab-"+rand.Text(), rand.Text(), makeProcessSigningKey()
	d.addSecrets(clusterName, peerToken, signingKey)
	var addresses []string
	for i := 0; i < d.raft.NodeCount; i++ {
		root := d.root
		if d.raft.NodeCount > 1 {
			root = filepath.Join(root, processNodeName(i))
			if err := os.Mkdir(root, 0o700); err != nil {
				return handle, errors.New("create process node scratch")
			}
		}
		n := &processNode{ordinal: i, root: root, clusterName: clusterName, password: rand.Text(),
			evidence: processState{SchemaVersion: "reliability.mycel.io/process-state/v1alpha1", Node: processNodeName(i), Stage: "prepare", Raft: d.raft}}
		d.nodes = append(d.nodes, n)
		d.addSecrets(n.password)
		if err := n.prepare(ctx, d.addSecrets); err != nil {
			return handle, fmt.Errorf("%s: %w", n.evidence.Node, err)
		}
		addresses = append(addresses, n.port.addr)
	}

	sharedRuntime := filepath.Join(d.root, "runtime") // the singleton already created it
	if len(d.nodes) > 1 {
		if err := os.Mkdir(sharedRuntime, 0o700); err != nil {
			return handle, errors.New("create shared process runtime directory")
		}
	}
	d.sharedRuntimeID, err = os.Lstat(sharedRuntime)
	if err != nil || !sameProcessDirectory(sharedRuntime, d.sharedRuntimeID) {
		return handle, errors.New("shared process runtime ownership is not verified")
	}
	for _, n := range d.nodes {
		n.evidence.Stage = "stage-binary"
	}
	staged := filepath.Join(sharedRuntime, "myceld")
	binary, err := stageProcessBinary(ctx, d.binary, staged)
	if err != nil {
		return handle, err
	}
	var peerCA string
	if len(d.nodes) > 1 {
		peerCA = filepath.Join(sharedRuntime, "peer-roots.pem")
		if err := writeProcessPeerRoots(peerCA, d.nodes); err != nil {
			return handle, err
		}
	}
	// Reserve the entire ordered peer map first, then launch every voter before
	// asking even the first one for application readiness.
	peerAddrs := strings.Join(addresses, ",")
	for _, n := range d.nodes {
		n.evidence.Binary, n.evidence.Stage = binary, "launch"
		if err := n.start(ctx, staged, peerAddrs, peerCA, peerToken, signingKey, launch); err != nil {
			return handle, fmt.Errorf("%s: %w", n.evidence.Node, err)
		}
	}
	return handle, nil
}

func (n *processNode) prepare(ctx context.Context, addSecrets func(...string)) (err error) {
	n.rootID, err = os.Lstat(n.root)
	if err != nil || !n.ownsRoot() {
		return errors.New("process node scratch ownership is not verified")
	}
	data, runtimeDir := n.dataDir(), n.runtimeDir()
	for _, dir := range []string{data, runtimeDir, filepath.Join(runtimeDir, "home"), filepath.Join(runtimeDir, "tmp")} {
		if err := os.Mkdir(dir, 0o700); err != nil {
			return errors.New("create isolated process directory")
		}
	}
	if n.dataID, err = os.Lstat(data); err != nil {
		return errors.New("record owned process data directory")
	}
	if n.runtimeID, err = os.Lstat(runtimeDir); err != nil {
		return errors.New("record owned process runtime directory")
	}
	n.evidence.Stage = "allocate-listeners"
	if n.port, err = reserveProcessPort(ctx); err != nil {
		return err
	}
	addSecrets(n.port.addr)
	if n.health, err = reserveProcessPort(ctx); err != nil {
		return err
	}
	addSecrets(n.health.addr)
	return writeProcessTLS(runtimeDir)
}

func (n *processNode) start(ctx context.Context, staged, peerAddrs, peerCA, peerToken, signingKey string, launch func(context.Context, processowner.Config) (*processowner.Child, error)) (err error) {
	runtimeDir, raft := n.runtimeDir(), n.evidence.Raft
	variables := []string{
		"HOME=" + filepath.Join(runtimeDir, "home"), "TMPDIR=" + filepath.Join(runtimeDir, "tmp"),
		"MYCELD_DATA_DIR=" + n.dataDir(), "MYCELD_MODE=mesh", "MYCELD_NODE_NAME=" + n.evidence.Node,
		"MYCELD_GRPC_ADDR=" + n.port.addr, "MYCELD_HEALTH_ADDR=" + n.health.addr,
		"MYCELD_CLUSTER_NAME=" + n.clusterName, "MYCELD_CLUSTER_BACKEND_ADVERTISE_ADDR=" + n.port.addr,
		"MYCELD_CLUSTER_BACKEND_AUTH_TOKEN=" + peerToken, "MYCELD_ACCESS_TOKEN_SIGNING_SECRET_B64=" + signingKey,
		"MYCELD_TLS_CERT_FILE=" + n.caFile(), "MYCELD_TLS_KEY_FILE=" + filepath.Join(runtimeDir, "key.pem"),
		"MYCELD_CLUSTER_RAFT_NODE_COUNT=" + strconv.Itoa(raft.NodeCount), "MYCELD_CLUSTER_RAFT_REPLICA_FACTOR=" + strconv.Itoa(raft.ReplicaFactor),
		"MYCELD_CLUSTER_RAFT_LOCAL_NODE_ID=" + strconv.Itoa(n.ordinal+1), "MYCELD_CLUSTER_RAFT_NODE_ADDRS=" + peerAddrs,
		"MYCELD_CLUSTER_RAFT_PARTITION_COUNT=" + strconv.Itoa(raft.PartitionCount),
		"MYCELD_CLUSTER_RAFT_ELECTION_TICK=" + strconv.Itoa(raft.ElectionTick), "MYCELD_CLUSTER_RAFT_HEARTBEAT_TICK=" + strconv.Itoa(raft.HeartbeatTick),
		"MYCELD_CLUSTER_RAFT_SEND_TIMEOUT=" + raft.SendTimeout.String(), "MYCELD_CLUSTER_RAFT_COMPACTION_MODE=off", "MYCELD_BLOB_BACKEND=local",
	}
	if peerCA != "" {
		variables = append(variables, "MYCELD_CLUSTER_PEER_TLS_CA_FILE="+peerCA)
	}
	if err := errors.Join(n.port.handoff(), n.health.handoff()); err != nil {
		return errors.New("release process reservation sockets for launch")
	}
	cfg := processowner.Config{Path: staged, Dir: runtimeDir, Env: variables}
	n.launchConfig = cfg // restart never reuses bootstrap credentials
	cfg.Env = append(append([]string(nil), variables...), "MYCELD_BOOTSTRAP_ADMIN_USERNAME=admin", "MYCELD_BOOTSTRAP_ADMIN_PASSWORD="+n.password)
	n.child, err = launch(ctx, cfg)
	if err != nil {
		return err
	}
	n.evidence.Generation, n.evidence.Stage = 1, "listener-identity"
	return nil
}

func ValidateLiveProcessTopology(cluster spec.ClusterSpec) error {
	raft := cluster.Raft
	if (cluster.Nodes != 1 && cluster.Nodes != 3) || raft.NodeCount != cluster.Nodes || raft.ReplicaFactor != cluster.Nodes || raft.PartitionCount < 1 || raft.PartitionCount > 64 {
		return errors.New("live process execution supports one or three full-placement Raft voters and 1–64 partitions")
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

func ValidateLiveProcessCapabilities(voters int, required []string) error {
	if missing := liveProcessCapabilities(voters).Missing(required); len(missing) > 0 {
		return fmt.Errorf("process live: %w: %s", ErrUnsupportedCapability, strings.Join(missing, ", "))
	}
	return nil
}

func (d *ProcessDriver) Nodes(ctx context.Context, handle Environment) ([]Node, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if handle.processOwner != d || d.closing {
		return nil, errors.New("unknown process allocation")
	}
	out := make([]Node, 0, len(d.nodes))
	for _, n := range d.nodes {
		name := n.evidence.Node
		out = append(out, Node{Name: name, Ordinal: n.ordinal, Role: "daemon", Resource: "process/" + name})
	}
	return out, ctx.Err()
}

func (d *ProcessDriver) Endpoints(ctx context.Context, handle Environment) ([]Endpoint, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.isReady(handle) {
		return nil, errors.New("process allocation is not ready")
	}
	out := make([]Endpoint, 0, len(d.nodes))
	for _, n := range d.nodes {
		out = append(out, Endpoint{NodeName: n.evidence.Node, DaemonAddr: n.port.addr, Scheme: "grpcs"})
	}
	return out, ctx.Err()
}

func (d *ProcessDriver) isReady(handle Environment) bool {
	if handle.processOwner != d || d.closing || len(d.nodes) == 0 || len(d.nodes) != d.raft.NodeCount {
		return false
	}
	for _, n := range d.nodes {
		if n.evidence.Stage != "ready" || n.running() != nil {
			return false
		}
	}
	return true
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
	if d.raft.NodeCount == 1 && len(d.nodes) == 1 {
		_, err := sink.WriteJSON(name, d.nodes[0].snapshotState())
		return err
	}
	state := struct {
		SchemaVersion string         `json:"schemaVersion"`
		Raft          spec.RaftSpec  `json:"raft"`
		Nodes         []processState `json:"nodes"`
	}{SchemaVersion: "reliability.mycel.io/process-cluster-state/v1alpha1", Raft: d.raft, Nodes: make([]processState, 0, len(d.nodes))}
	for _, n := range d.nodes {
		state.Nodes = append(state.Nodes, n.snapshotState())
	}
	_, err := sink.WriteJSON(name, state)
	return err
}

func (n *processNode) snapshotState() processState {
	state := n.evidence
	if n.child != nil {
		child := n.child.Snapshot()
		stdout, stderr := n.child.Logs()
		state.Child, state.Stdout, state.Stderr = &child, &stdout, &stderr
	}
	return state
}

func (n *processNode) runtimeDir() string { return filepath.Join(n.root, "runtime") }
func (n *processNode) dataDir() string    { return filepath.Join(n.root, "data") }
func (n *processNode) caFile() string     { return filepath.Join(n.runtimeDir(), "cert.pem") }
func (n *processNode) ownsRoot() bool     { return sameProcessDirectory(n.root, n.rootID) }

func sameProcessDirectory(path string, original os.FileInfo) bool {
	info, err := os.Lstat(path)
	return err == nil && original != nil && info.IsDir() && info.Mode().Perm() == 0o700 && ownedProcessFile(info) && os.SameFile(original, info)
}

func pathAbsent(path string) bool { _, err := os.Lstat(path); return errors.Is(err, os.ErrNotExist) }

func pathContains(parent, path string) bool {
	rel, err := filepath.Rel(parent, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
}
