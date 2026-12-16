package env

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/env/processowner"
	mycel "github.com/myceldb/mycel-go-sdk"
	adminv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/admin/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

func (d *ProcessDriver) WaitReady(ctx context.Context, handle Environment) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if handle.processOwner != d || d.closing || len(d.nodes) != d.raft.NodeCount || len(d.nodes) == 0 {
		return errors.New("process readiness requires the owned allocation")
	}
	return d.waitReady(ctx, nil, nil)
}

// waitReady uses one budget for the cohort. No admin session (including one
// borrowed for actor provisioning) is exposed until every voter is verified.
func (d *ProcessDriver) waitReady(ctx context.Context, recovering *processNode, fence map[string]uint64) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	transport := &http.Transport{DisableKeepAlives: true, MaxResponseHeaderBytes: 8 << 10}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 500 * time.Millisecond, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for _, n := range d.nodes {
		if recovering != nil && n != recovering {
			continue
		}
		if err := n.waitListener(ctx, client, d.running); err != nil {
			return fmt.Errorf("%s: %w", n.evidence.Node, err)
		}
	}
	for _, n := range d.nodes {
		if recovering != nil && n != recovering {
			continue
		}
		if err := n.waitApplication(ctx, client, d.running); err != nil {
			return fmt.Errorf("%s: %w", n.evidence.Node, err)
		}
	}
	views := make([]processClusterView, len(d.nodes))
	for i, n := range d.nodes {
		view, err := n.readCluster(ctx, d.nodes)
		if err != nil {
			return fmt.Errorf("%s: %w", n.evidence.Node, err)
		}
		views[i] = view
		groups, err := n.readProcessGroups(ctx)
		if err != nil {
			return fmt.Errorf("%s: %w", n.evidence.Node, err)
		}
		if n == recovering {
			applied, err := n.waitProcessFence(ctx, groups, fence)
			if err != nil {
				return err
			}
			n.evidence.AppliedFence = applied
		}
		n.evidence.RaftGroups = len(groups.GetGroups())
	}
	for i, view := range views {
		if view.clusterID != views[0].clusterID {
			return errors.New("process voters did not report one admitted cluster")
		}
		for voter, peerID := range view.peerIDs {
			if peerID != views[voter].nodeID {
				return errors.New("process voters did not agree on admitted peer identities")
			}
		}
		if err := d.nodes[i].running(); err != nil {
			return fmt.Errorf("%s: %w", d.nodes[i].evidence.Node, err)
		}
	}
	for i, n := range d.nodes {
		view := views[i]
		d.addSecrets(view.clusterID, view.nodeID, view.nodeKey)
		n.clusterID, n.nodeID, n.nodeKey = view.clusterID, view.nodeID, view.nodeKey
		n.evidence.ClusterHash, n.evidence.NodeHash = processIDHash(n.clusterID), processIDHash(n.nodeID)
		n.evidence.Authenticated = true
		if recovering == nil || n == recovering {
			n.evidence.ReadyElapsed = time.Since(n.child.Snapshot().StartedAt)
			n.evidence.Stage = "ready"
		}
	}
	return nil
}

func (n *processNode) waitListener(ctx context.Context, client *http.Client, running func() error) error {
	if n.child == nil || n.evidence.Stage != "listener-identity" {
		return errors.New("process readiness requires a fresh owned launch")
	}
	// Prove run-specific gRPC identity before touching the plaintext health
	// listener. On a bind handoff race no foreign listener receives credentials.
	if err := n.waitProcessTLS(ctx, running); err != nil {
		return fmt.Errorf("process listener identity: %w", err)
	}
	n.evidence.Stage = "health-live"
	if err := n.waitProbe(ctx, client, "live", running); err != nil {
		return fmt.Errorf("process liveness: %w", err)
	}
	n.evidence.LiveElapsed = time.Since(n.child.Snapshot().StartedAt)
	return nil
}

func (n *processNode) waitApplication(ctx context.Context, client *http.Client, running func() error) error {
	n.evidence.Stage = "health-ready"
	if err := n.waitProbe(ctx, client, "ready", running); err != nil {
		return fmt.Errorf("process application readiness: %w", err)
	}
	if n.admin == nil {
		n.evidence.Stage = "authenticate"
		loginCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		admin, err := mycel.DialAdmin(loginCtx, mycel.Config{Addr: n.port.addr, Username: "admin", Password: n.password,
			TLS: true, TLSCAFile: n.caFile(), ClientName: "mycel-lab-process"}, grpc.WithNoProxy())
		cancel()
		if err != nil {
			return fmt.Errorf("process pinned TLS/login failed (%s)", status.Code(err))
		}
		n.admin, n.password = admin, ""
	}
	n.evidence.Stage = "cluster-verify"
	return nil
}

func (n *processNode) waitProcessTLS(ctx context.Context, running func() error) error {
	cert, err := os.ReadFile(n.caFile())
	pool := x509.NewCertPool()
	if err != nil || !pool.AppendCertsFromPEM(cert) {
		return errors.New("load private process trust root")
	}
	dialer := &tls.Dialer{Config: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool, NextProtos: []string{"h2"}}}
	return untilProcessObserved(ctx, running, func() bool {
		attempt, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		defer cancel()
		conn, err := dialer.DialContext(attempt, "tcp4", n.port.addr)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return conn.(*tls.Conn).ConnectionState().NegotiatedProtocol == "h2"
	})
}

func (n *processNode) waitProbe(ctx context.Context, client *http.Client, kind string, running func() error) error {
	return untilProcessObserved(ctx, running, func() bool {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+n.health.addr+"/health/"+kind, nil)
		if err != nil {
			return false
		}
		response, err := client.Do(req)
		if err != nil {
			return false
		}
		defer response.Body.Close()
		var body struct {
			Status string `json:"status"`
			Ready  bool   `json:"ready"`
		}
		decodeErr := json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&body)
		return response.StatusCode == http.StatusOK && decodeErr == nil && body.Status == kind && (kind == "live" || body.Ready)
	})
}

func untilProcessObserved(ctx context.Context, running func() error, observe func() bool) error {
	poll := time.NewTicker(50 * time.Millisecond)
	defer poll.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := running(); err != nil {
			return err
		}
		if observe() {
			return running()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-poll.C:
		}
	}
}

func (d *ProcessDriver) running() error {
	for _, n := range d.nodes {
		if err := n.running(); err != nil {
			return fmt.Errorf("%s: %w", n.evidence.Node, err)
		}
	}
	return nil
}

func (n *processNode) running() error {
	if n.child == nil || n.child.Snapshot().State != processowner.Running {
		return errors.New("owned process exited or is no longer running; see terminal state")
	}
	return nil
}

func (n *processNode) readProcessGroups(ctx context.Context) (*adminv1.ListRaftGroupsResponse, error) {
	callCtx, cancel := context.WithTimeout(n.admin.AuthContext(ctx), 3*time.Second)
	defer cancel()
	out, err := adminv1.NewAdminClusterServiceClient(n.admin.Conn).ListRaftGroups(callCtx, &adminv1.ListRaftGroupsRequest{}, grpc.WaitForReady(true))
	if err != nil {
		return nil, fmt.Errorf("process read Raft groups failed (%s)", status.Code(err))
	}
	raft := n.evidence.Raft
	return out, checkProcessGroups(out, n.ordinal, raft.NodeCount, raft.PartitionCount)
}

func checkProcessGroups(out *adminv1.ListRaftGroupsResponse, ordinal, voters, partitions int) error {
	seen := make(map[uint32]bool, partitions)
	system := false
	for _, group := range out.GetGroups() {
		replicas, leader := group.GetReplicaNodeIds(), group.GetLeaderNodeId()
		if group.GetLocalNodeId() != uint64(ordinal+1) || leader == 0 || leader > uint64(voters) || len(replicas) != voters || group.GetHealth() != adminv1.RaftGroupHealth_RAFT_GROUP_HEALTH_HEALTHY {
			return errors.New("process Raft group did not report the expected local voter, leader, and health")
		}
		present := make(map[uint64]bool, voters)
		for _, id := range replicas {
			if id == 0 || id > uint64(voters) || present[id] {
				return errors.New("process Raft group did not report the expected full voter set")
			}
			present[id] = true
		}
		switch group.GetKind() {
		case adminv1.RaftGroupKind_RAFT_GROUP_KIND_SYSTEM:
			if system || group.GetGroupId() != "system" {
				return errors.New("unexpected process system group")
			}
			system = true
		case adminv1.RaftGroupKind_RAFT_GROUP_KIND_PARTITION:
			id := group.GetPartitionId()
			if uint64(id) >= uint64(partitions) || seen[id] || group.GetGroupId() != "space-partition-"+strconv.FormatUint(uint64(id), 10) {
				return errors.New("unexpected process partition group")
			}
			seen[id] = true
		default:
			return errors.New("unexpected process Raft group kind")
		}
	}
	if !system || len(seen) != partitions {
		return errors.New("incomplete process Raft group inventory")
	}
	return nil
}

// ProcessClusterObservation is the safe, typed input to the existing cluster oracle.
type ProcessClusterObservation struct {
	ClusterID, NodeID, Mode, State, HealthStatus string
	Admitted                                     bool
	Peers, Active, Pending, Unreachable          int
}

type processClusterView struct {
	clusterID, nodeID, nodeKey string
	peerIDs                    []string // exact ordered peer map, never exported
}

func (d *ProcessDriver) ObserveCluster(ctx context.Context, handle Environment, node NodeRef) (ProcessClusterObservation, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var result ProcessClusterObservation
	if !d.isReady(handle) || node.Ordinal < 0 || node.Ordinal >= len(d.nodes) || node.Name != d.nodes[node.Ordinal].evidence.Node {
		return result, errors.New("process observation requires a ready owned voter")
	}
	n := d.nodes[node.Ordinal]
	view, err := n.readCluster(ctx, d.nodes)
	if err != nil {
		return result, err
	}
	for i, peerID := range view.peerIDs {
		if peerID != d.nodes[i].nodeID {
			return result, errors.New("process peer identity changed after startup")
		}
	}
	if _, err := n.readProcessGroups(ctx); err != nil {
		return result, err
	}
	return ProcessClusterObservation{ClusterID: n.evidence.ClusterHash, NodeID: n.evidence.NodeHash, Mode: "clustered", State: "clustered", HealthStatus: "healthy",
		Admitted: true, Peers: len(d.nodes), Active: len(d.nodes)}, n.running()
}

// ProcessAdminEndpoint exposes the exact verified route and a borrowed
// session. The driver owns both the connection and the TLS trust file.
type ProcessAdminEndpoint struct {
	ProcessEndpoint
	Admin *mycel.AdminClient `json:"-"`
}

// Provisioning lends verified endpoint clients without depending on scenario
// provisioning or exporting any credential material.
func (d *ProcessDriver) Provisioning(handle Environment) ([]ProcessAdminEndpoint, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.isReady(handle) {
		return nil, errors.New("process provisioning requires readiness")
	}
	out := make([]ProcessAdminEndpoint, 0, len(d.nodes))
	for _, n := range d.nodes {
		out = append(out, ProcessAdminEndpoint{ProcessEndpoint: n.pinnedEndpoint(), Admin: n.admin})
	}
	return out, nil
}

func (n *processNode) readCluster(ctx context.Context, peers []*processNode) (processClusterView, error) {
	var result processClusterView
	if err := n.running(); err != nil {
		return result, err
	}
	client := adminv1.NewAdminClusterServiceClient(n.admin.Conn)
	rpcCtx, cancel := n.admin.AuthCallContext(ctx)
	out, err := client.GetClusterStatus(rpcCtx, &adminv1.GetClusterStatusRequest{}, grpc.WaitForReady(true))
	cancel()
	if err != nil {
		return result, fmt.Errorf("process cluster status failed (%s)", status.Code(err))
	}
	node, cluster := out.GetNode(), out.GetCluster()
	if node.GetNodeName() != n.evidence.Node || !node.GetAdmitted() || (len(peers) == 1 && !node.GetBootstrap()) || node.GetBackendAdvertiseAddr() != n.port.addr || node.GetNodeId() == "" ||
		cluster.GetClusterName() != n.clusterName || cluster.GetClusterId() == "" || node.GetState() != adminv1.ClusterNodeState_CLUSTER_NODE_STATE_CLUSTERED || cluster.GetMode() != adminv1.ClusterMode_CLUSTER_MODE_CLUSTERED {
		return result, errors.New("process reported unexpected identity or admission")
	}
	result = processClusterView{clusterID: cluster.GetClusterId(), nodeID: node.GetNodeId(), nodeKey: node.GetNodePublicKeyFingerprint()}
	if n.clusterID != "" && (n.clusterID != result.clusterID || n.nodeID != result.nodeID || n.nodeKey != result.nodeKey) {
		return result, errors.New("process identity changed after startup")
	}
	result.peerIDs, err = processPeerIDs(out.GetPeers(), peers, result.clusterID)
	if err != nil || result.peerIDs[n.ordinal] != result.nodeID {
		return result, errors.New("process did not report the exact admitted peer inventory")
	}
	rpcCtx, cancel = n.admin.AuthCallContext(ctx)
	health, err := client.GetClusterHealth(rpcCtx, &adminv1.GetClusterHealthRequest{})
	cancel()
	if err != nil {
		return result, fmt.Errorf("process cluster health failed (%s)", status.Code(err))
	}
	if health.GetStatus() != "healthy" || len(health.GetWarnings()) != 0 || int(health.GetActiveMembers()) != len(peers) || health.GetPendingMembers() != 0 || health.GetUnreachablePeers() != 0 {
		return result, errors.New("process cluster health is not clean for the expected voters")
	}
	return result, n.running()
}

func processPeerIDs(observed []*adminv1.ClusterPeer, expected []*processNode, clusterID string) ([]string, error) {
	ids := make([]string, len(expected))
	seen := make(map[string]bool, len(expected))
	byAddr := make(map[string]*processNode, len(expected))
	for _, n := range expected {
		byAddr[n.port.addr] = n
	}
	if len(observed) != len(expected) {
		return nil, errors.New("unexpected process peer count")
	}
	for _, peer := range observed {
		n := byAddr[peer.GetBackendAdvertiseAddr()]
		id, state := peer.GetNodeId(), peer.GetState()
		// Remote names in Raft bootstrap metadata can be generated placeholders.
		// Cross-check IDs at the exact endpoints against each voter's own view.
		if n == nil || peer.GetClusterId() != clusterID || id == "" || seen[id] || ids[n.ordinal] != "" ||
			(state != adminv1.ClusterPeerState_CLUSTER_PEER_STATE_ACTIVE && state != adminv1.ClusterPeerState_CLUSTER_PEER_STATE_SELF) {
			return nil, errors.New("unexpected process peer identity")
		}
		ids[n.ordinal], seen[id] = id, true
	}
	return ids, nil
}

func processIDHash(id string) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(strings.TrimSpace(id))))
}
