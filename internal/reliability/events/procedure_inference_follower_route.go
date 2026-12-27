package events

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
)

type reconciliationFollowerRouteEvidence struct {
	IngressNodeID uint64
	LeaderNodeID  uint64
}

type reconciliationRaftGroupStatus struct {
	GroupID        string   `json:"group_id"`
	LocalNodeID    uint64   `json:"local_node_id"`
	LeaderNodeID   uint64   `json:"leader_node_id"`
	ReplicaNodeIDs []uint64 `json:"replica_node_ids"`
	Health         string   `json:"health"`
}

type reconciliationRaftGroupsResponse struct {
	Groups []reconciliationRaftGroupStatus `json:"groups"`
}

// execReconciliationCommandFromFollower resolves the live one-partition leader,
// chooses a different node, and runs the request there without leader fallback.
// A successful command therefore proves the API accepted follower ingress.
func execReconciliationCommandFromFollower(ctx context.Context, driver env.EnvironmentDriver, environment env.Environment, resources *provision.ScenarioResources, command []string) (env.ExecResult, reconciliationFollowerRouteEvidence, error) {
	ordinal, evidence, err := selectReconciliationFollower(ctx, driver, environment, resources)
	if err != nil {
		return env.ExecResult{}, reconciliationFollowerRouteEvidence{}, err
	}
	result, err := driver.Exec(ctx, environment, env.NodeRef{Ordinal: ordinal}, env.ExecRequest{Command: command})
	if err != nil {
		return env.ExecResult{}, reconciliationFollowerRouteEvidence{}, errors.New("reconciliation request from the selected follower failed")
	}
	return result, evidence, nil
}

func selectReconciliationFollower(ctx context.Context, driver env.EnvironmentDriver, environment env.Environment, resources *provision.ScenarioResources) (int, reconciliationFollowerRouteEvidence, error) {
	if resources == nil || len(resources.DaemonAddrs) != 3 {
		return 0, reconciliationFollowerRouteEvidence{}, errors.New("follower reconciliation test requires exactly three daemon nodes")
	}
	username := strings.TrimSpace(resources.AdminUsername)
	if username == "" {
		username = provision.DefaultAdminUsername
	}
	password := resources.AdminPassword
	if password == "" {
		password = provision.DefaultAdminPassword
	}
	diagnosticsCommand := []string{
		"mycel", "--daemon-addr", "127.0.0.1:9091", "--username", username, "--password", password,
		"--output", "json", "cluster", "raft-groups",
	}

	var leaderNodeID uint64
	localNodeIDs := make(map[uint64]struct{}, len(resources.DaemonAddrs))
	var expectedReplicaIDs map[uint64]struct{}
	followerOrdinal := -1
	var followerNodeID uint64
	for ordinal := range resources.DaemonAddrs {
		result, err := driver.Exec(ctx, environment, env.NodeRef{Ordinal: ordinal}, env.ExecRequest{Command: diagnosticsCommand})
		if err != nil {
			return 0, reconciliationFollowerRouteEvidence{}, errors.New("could not inspect a daemon partition leader")
		}
		var response reconciliationRaftGroupsResponse
		if err := json.Unmarshal([]byte(result.Stdout), &response); err != nil {
			return 0, reconciliationFollowerRouteEvidence{}, errors.New("partition leader diagnostics were invalid")
		}
		partitionCount := 0
		var partition *reconciliationRaftGroupStatus
		for index := range response.Groups {
			group := &response.Groups[index]
			if strings.HasPrefix(group.GroupID, "space-partition-") {
				partitionCount++
			}
			if group.GroupID == "space-partition-0" {
				partition = group
			}
		}
		if partitionCount != 1 || partition == nil {
			return 0, reconciliationFollowerRouteEvidence{}, errors.New("test requires exactly one space partition group")
		}
		if partition.LocalNodeID == 0 || partition.LeaderNodeID == 0 || strings.TrimSpace(partition.Health) != "healthy" {
			return 0, reconciliationFollowerRouteEvidence{}, errors.New("space partition is not healthy with a known leader")
		}
		if leaderNodeID == 0 {
			leaderNodeID = partition.LeaderNodeID
		} else if leaderNodeID != partition.LeaderNodeID {
			return 0, reconciliationFollowerRouteEvidence{}, errors.New("space partition leader changed during follower selection")
		}
		if _, duplicate := localNodeIDs[partition.LocalNodeID]; duplicate {
			return 0, reconciliationFollowerRouteEvidence{}, errors.New("daemon nodes reported duplicate Raft identities")
		}
		localNodeIDs[partition.LocalNodeID] = struct{}{}
		if len(partition.ReplicaNodeIDs) != len(resources.DaemonAddrs) {
			return 0, reconciliationFollowerRouteEvidence{}, errors.New("space partition replica count does not match the three-node test topology")
		}
		replicaIDs := make(map[uint64]struct{}, len(partition.ReplicaNodeIDs))
		for _, replicaID := range partition.ReplicaNodeIDs {
			if replicaID == 0 {
				return 0, reconciliationFollowerRouteEvidence{}, errors.New("space partition reported an invalid replica identity")
			}
			replicaIDs[replicaID] = struct{}{}
		}
		if len(replicaIDs) != len(resources.DaemonAddrs) {
			return 0, reconciliationFollowerRouteEvidence{}, errors.New("space partition reported duplicate replica identities")
		}
		if _, ok := replicaIDs[partition.LocalNodeID]; !ok {
			return 0, reconciliationFollowerRouteEvidence{}, errors.New("space partition replica set omits the local daemon")
		}
		if _, ok := replicaIDs[partition.LeaderNodeID]; !ok {
			return 0, reconciliationFollowerRouteEvidence{}, errors.New("space partition replica set omits the leader")
		}
		if expectedReplicaIDs == nil {
			expectedReplicaIDs = replicaIDs
		} else if !sameReconciliationReplicaIDs(expectedReplicaIDs, replicaIDs) {
			return 0, reconciliationFollowerRouteEvidence{}, errors.New("daemon nodes reported inconsistent partition replica sets")
		}
		if partition.LocalNodeID != leaderNodeID && followerOrdinal < 0 {
			followerOrdinal = ordinal
			followerNodeID = partition.LocalNodeID
		}
	}
	if followerOrdinal < 0 || followerNodeID == 0 || followerNodeID == leaderNodeID {
		return 0, reconciliationFollowerRouteEvidence{}, errors.New("no healthy follower is available for reconciliation ingress")
	}
	for nodeID := range localNodeIDs {
		if _, ok := expectedReplicaIDs[nodeID]; !ok {
			return 0, reconciliationFollowerRouteEvidence{}, errors.New("space partition replica set does not match the daemon topology")
		}
	}
	return followerOrdinal, reconciliationFollowerRouteEvidence{IngressNodeID: followerNodeID, LeaderNodeID: leaderNodeID}, nil
}

func sameReconciliationReplicaIDs(left, right map[uint64]struct{}) bool {
	if len(left) != len(right) {
		return false
	}
	for id := range left {
		if _, ok := right[id]; !ok {
			return false
		}
	}
	return true
}

func withReconciliationFollowerRouteEvidence(result ProcedureInferenceResult, evidence reconciliationFollowerRouteEvidence) ProcedureInferenceResult {
	if evidence.IngressNodeID == 0 || evidence.LeaderNodeID == 0 || evidence.IngressNodeID == evidence.LeaderNodeID {
		return result
	}
	result.ReconciliationIngressNodeID = evidence.IngressNodeID
	result.ReconciliationLeaderNodeID = evidence.LeaderNodeID
	result.FollowerForwardingProved = true
	return result
}
