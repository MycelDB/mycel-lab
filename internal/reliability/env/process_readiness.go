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
	if handle.processOwner != d || d.closing {
		return errors.New("process readiness requires the owned allocation")
	}
	return d.waitReady(ctx, nil)
}

// waitReady observes the current generation under the allocation lock.
func (d *ProcessDriver) waitReady(ctx context.Context, fence map[string]uint64) error {
	if d.child == nil || d.evidence.Stage != "listener-identity" {
		return errors.New("process readiness requires a fresh owned launch")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	started := d.child.Snapshot().StartedAt
	// The daemon only serves gRPC once both of its listeners were bound. Prove
	// its run-specific server identity before probing the plain health listener.
	if err := d.waitProcessTLS(ctx); err != nil {
		return fmt.Errorf("process listener identity: %w", err)
	}
	d.evidence.Stage = "health-live"
	transport := &http.Transport{DisableKeepAlives: true, MaxResponseHeaderBytes: 8 << 10}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 500 * time.Millisecond, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if err := d.waitProbe(ctx, client, "live"); err != nil {
		return fmt.Errorf("process liveness: %w", err)
	}
	d.evidence.LiveElapsed = time.Since(started)
	d.evidence.Stage = "health-ready"
	if err := d.waitProbe(ctx, client, "ready"); err != nil {
		return fmt.Errorf("process application readiness: %w", err)
	}
	if d.admin == nil {
		d.evidence.Stage = "authenticate"
		loginCtx, cancelLogin := context.WithTimeout(ctx, 3*time.Second)
		admin, err := mycel.DialAdmin(loginCtx, mycel.Config{Addr: d.port.addr, Username: "admin", Password: d.password,
			TLS: true, TLSCAFile: d.caFile(), ClientName: "mycel-lab-process"}, grpc.WithNoProxy())
		cancelLogin()
		if err != nil {
			return fmt.Errorf("process pinned TLS/login failed (%s)", status.Code(err))
		}
		d.admin = admin
		d.password = ""
	}
	d.evidence.Stage = "cluster-verify"
	observation, err := d.observeCluster(ctx)
	if err != nil {
		return err
	}
	d.evidence.Authenticated = true
	d.evidence.ClusterHash, d.evidence.NodeHash = observation.ClusterID, observation.NodeID
	groups, err := d.readProcessGroups(ctx)
	if err != nil {
		return err
	}
	applied, err := checkProcessFence(groups, fence)
	if err != nil {
		return err
	}
	d.evidence.AppliedFence = applied
	d.evidence.RaftGroups = len(groups.GetGroups())
	if err := d.running(); err != nil {
		return err
	}
	d.evidence.ReadyElapsed = time.Since(started)
	d.evidence.Stage = "ready"
	return nil
}

func (d *ProcessDriver) waitProcessTLS(ctx context.Context) error {
	cert, err := os.ReadFile(d.caFile())
	pool := x509.NewCertPool()
	if err != nil || !pool.AppendCertsFromPEM(cert) {
		return errors.New("load private process trust root")
	}
	dialer := &tls.Dialer{Config: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool, NextProtos: []string{"h2"}}}
	return d.untilObserved(ctx, func() bool {
		attempt, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		defer cancel()
		conn, err := dialer.DialContext(attempt, "tcp4", d.port.addr)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return conn.(*tls.Conn).ConnectionState().NegotiatedProtocol == "h2"
	})
}

func (d *ProcessDriver) waitProbe(ctx context.Context, client *http.Client, kind string) error {
	return d.untilObserved(ctx, func() bool {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+d.health.addr+"/health/"+kind, nil)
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

func (d *ProcessDriver) untilObserved(ctx context.Context, observe func() bool) error {
	poll := time.NewTicker(50 * time.Millisecond)
	defer poll.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := d.running(); err != nil {
			return err
		}
		if observe() {
			return d.running()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-poll.C:
		}
	}
}

func (d *ProcessDriver) running() error {
	if d.child.Snapshot().State != processowner.Running {
		return errors.New("owned process exited or is no longer running; see terminal state")
	}
	return nil
}

func (d *ProcessDriver) readProcessGroups(ctx context.Context) (*adminv1.ListRaftGroupsResponse, error) {
	callCtx, cancel := context.WithTimeout(d.admin.AuthContext(ctx), 3*time.Second)
	defer cancel()
	out, err := adminv1.NewAdminClusterServiceClient(d.admin.Conn).ListRaftGroups(callCtx, &adminv1.ListRaftGroupsRequest{}, grpc.WaitForReady(true))
	if err != nil {
		return nil, fmt.Errorf("process read Raft groups failed (%s)", status.Code(err))
	}
	return out, checkProcessGroups(out, d.partitionCount)
}

func checkProcessGroups(out *adminv1.ListRaftGroupsResponse, partitions int) error {
	seen := make(map[uint32]bool, partitions)
	system := false
	for _, group := range out.GetGroups() {
		replicas := group.GetReplicaNodeIds()
		if group.GetLocalNodeId() != 1 || group.GetLeaderNodeId() != 1 || len(replicas) != 1 || replicas[0] != 1 || group.GetHealth() != adminv1.RaftGroupHealth_RAFT_GROUP_HEALTH_HEALTHY {
			return errors.New("process Raft group is not led by its expected sole voter")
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
// Identifiers are consistently hashed and server-supplied diagnostic text is omitted.
type ProcessClusterObservation struct {
	ClusterID, NodeID, Mode, State, HealthStatus string
	Admitted                                     bool
	Peers, Active, Pending, Unreachable          int
}

func (d *ProcessDriver) ObserveCluster(ctx context.Context, handle Environment) (ProcessClusterObservation, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if handle.processOwner != d || d.closing || d.evidence.Stage != "ready" {
		return ProcessClusterObservation{}, errors.New("process cluster observation requires readiness")
	}
	return d.observeCluster(ctx)
}

// Provisioning borrows the authenticated admin session; provisioning and cleanup
// must not open additional sessions with a bootstrap password.
func (d *ProcessDriver) Provisioning(handle Environment) (*mycel.AdminClient, string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if handle.processOwner != d || d.closing || d.evidence.Stage != "ready" {
		return nil, "", errors.New("process provisioning requires readiness")
	}
	return d.admin, d.caFile(), nil
}

func (d *ProcessDriver) observeCluster(ctx context.Context) (ProcessClusterObservation, error) {
	var result ProcessClusterObservation
	if err := d.running(); err != nil {
		return result, err
	}
	client := adminv1.NewAdminClusterServiceClient(d.admin.Conn)
	rpcCtx, cancel := d.admin.AuthCallContext(ctx)
	out, err := client.GetClusterStatus(rpcCtx, &adminv1.GetClusterStatusRequest{}, grpc.WaitForReady(true))
	cancel()
	if err != nil {
		return result, fmt.Errorf("process cluster status failed (%s)", status.Code(err))
	}
	node, cluster := out.GetNode(), out.GetCluster()
	if node.GetNodeName() != processNodeName || !node.GetAdmitted() || !node.GetBootstrap() || node.GetBackendAdvertiseAddr() != d.port.addr || node.GetNodeId() == "" ||
		cluster.GetClusterName() != d.clusterName || cluster.GetClusterId() == "" || node.GetState() != adminv1.ClusterNodeState_CLUSTER_NODE_STATE_CLUSTERED || cluster.GetMode() != adminv1.ClusterMode_CLUSTER_MODE_CLUSTERED {
		return result, errors.New("process reported unexpected identity or admission")
	}
	if d.clusterID != "" && (d.clusterID != cluster.GetClusterId() || d.nodeID != node.GetNodeId() || d.nodeKey != node.GetNodePublicKeyFingerprint()) {
		return result, errors.New("process identity changed after startup")
	}
	if d.clusterID == "" {
		d.clusterID, d.nodeID, d.nodeKey = cluster.GetClusterId(), node.GetNodeId(), node.GetNodePublicKeyFingerprint()
		d.addSecrets(d.clusterID, d.nodeID, d.nodeKey)
	}
	rpcCtx, cancel = d.admin.AuthCallContext(ctx)
	health, err := client.GetClusterHealth(rpcCtx, &adminv1.GetClusterHealthRequest{})
	cancel()
	if err != nil {
		return result, fmt.Errorf("process cluster health failed (%s)", status.Code(err))
	}
	// The existing oracle uses these counts. Check exact singleton membership
	// here, rather than treating another cohort's response as a healthy fixture.
	if len(out.GetPeers()) != 1 || health.GetActiveMembers() != 1 || health.GetPendingMembers() != 0 || health.GetUnreachablePeers() != 0 {
		return result, errors.New("process cluster did not report exactly one active member")
	}
	if health.GetStatus() != "healthy" || len(health.GetWarnings()) != 0 {
		return result, errors.New("process cluster health is not clean")
	}
	result = ProcessClusterObservation{
		ClusterID: processIDHash(d.clusterID), NodeID: processIDHash(d.nodeID), Admitted: true, Mode: "clustered", State: "clustered",
		Peers: len(out.GetPeers()), HealthStatus: "healthy", Active: int(health.GetActiveMembers()),
	}
	return result, d.running()
}

func processIDHash(id string) string {
	return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(strings.TrimSpace(id))))
}
