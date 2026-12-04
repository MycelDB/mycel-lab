package env

import (
	"slices"
	"testing"

	adminv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/admin/v1"
	"google.golang.org/protobuf/proto"
)

func TestProcessPeerIDsRequireExactAdmittedInventory(t *testing.T) {
	var expected []*processNode
	var peers []*adminv1.ClusterPeer
	ids := []string{"node_1", "node_2", "node_3"}
	for i, addr := range []string{"127.0.0.1:30001", "127.0.0.1:30002", "127.0.0.1:30003"} {
		expected = append(expected, &processNode{ordinal: i, port: &processPort{addr: addr}})
		peers = append(peers, &adminv1.ClusterPeer{BackendAdvertiseAddr: addr, NodeId: ids[i], ClusterId: "cluster",
			State: adminv1.ClusterPeerState_CLUSTER_PEER_STATE_ACTIVE})
	}
	if got, err := processPeerIDs([]*adminv1.ClusterPeer{peers[1], peers[2], peers[0]}, expected, "cluster"); err != nil || !slices.Equal(got, ids) {
		t.Fatalf("unordered inventory did not match the exact ordinal endpoints: %v", err)
	}
	for name, mutate := range map[string]func(*adminv1.ClusterPeer){
		"foreign endpoint":   func(p *adminv1.ClusterPeer) { p.BackendAdvertiseAddr = "127.0.0.1:30004" },
		"duplicate endpoint": func(p *adminv1.ClusterPeer) { p.BackendAdvertiseAddr = peers[1].BackendAdvertiseAddr },
		"foreign cluster":    func(p *adminv1.ClusterPeer) { p.ClusterId = "other" },
		"duplicate identity": func(p *adminv1.ClusterPeer) { p.NodeId = ids[1] },
		"pending member":     func(p *adminv1.ClusterPeer) { p.State = adminv1.ClusterPeerState_CLUSTER_PEER_STATE_PENDING },
	} {
		t.Run(name, func(t *testing.T) {
			bad := proto.CloneOf(peers[0])
			mutate(bad)
			if _, err := processPeerIDs([]*adminv1.ClusterPeer{bad, peers[1], peers[2]}, expected, "cluster"); err == nil {
				t.Fatal("unexpected inventory accepted")
			}
		})
	}
}

func TestProcessGroupsRequireFullPlacement(t *testing.T) {
	group := func(id string, kind adminv1.RaftGroupKind) *adminv1.RaftGroupStatus {
		return &adminv1.RaftGroupStatus{GroupId: id, Kind: kind, LocalNodeId: 2, LeaderNodeId: 3, ReplicaNodeIds: []uint64{1, 2, 3},
			Health: adminv1.RaftGroupHealth_RAFT_GROUP_HEALTH_HEALTHY}
	}
	system := group("system", adminv1.RaftGroupKind_RAFT_GROUP_KIND_SYSTEM)
	partition := group("space-partition-0", adminv1.RaftGroupKind_RAFT_GROUP_KIND_PARTITION)
	groups := &adminv1.ListRaftGroupsResponse{Groups: []*adminv1.RaftGroupStatus{system, partition}}
	if err := checkProcessGroups(groups, 1, 3, 1); err != nil {
		t.Fatal(err)
	}
	partition.ReplicaNodeIds = []uint64{1, 2, 2}
	if err := checkProcessGroups(groups, 1, 3, 1); err == nil {
		t.Fatal("duplicate replica hid a missing voter")
	}
}
