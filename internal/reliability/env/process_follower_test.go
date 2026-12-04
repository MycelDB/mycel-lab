package env

import (
	"testing"

	adminv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/admin/v1"
)

func TestProcessFollowerRequiresSameGroupLeaderAndTerm(t *testing.T) {
	views := make([]*adminv1.ListRaftGroupsResponse, 3)
	for i := range views {
		views[i] = &adminv1.ListRaftGroupsResponse{Groups: []*adminv1.RaftGroupStatus{
			{GroupId: "system", LocalNodeId: uint64(i + 1), LeaderNodeId: 1, Term: 4},
			{GroupId: "space-partition-0", LocalNodeId: uint64(i + 1), LeaderNodeId: 2, Term: 9},
		}}
	}
	role, err := selectProcessFollower("system", views)
	if err != nil || role.RaftNodeID != 2 || role.LeaderNodeID != 1 || role.Term != 4 {
		t.Fatalf("wrong system-group follower: %+v, %v", role, err)
	}
	other, err := selectProcessFollower("space-partition-0", views)
	if err != nil || other.RaftNodeID != 1 || other.LeaderNodeID != 2 {
		t.Fatalf("selection used the system leader for a different group: %+v, %v", other, err)
	}
	n := &processNode{ordinal: 1, evidence: processState{Generation: 1}}
	if err := role.confirm(n, views[1]); err != nil || role.RecheckedAt.IsZero() {
		t.Fatalf("valid recheck failed: %v", err)
	}
	n.evidence.Generation = 2
	if err := role.confirm(n, views[1]); err == nil {
		t.Fatal("allowed a signal to a different generation")
	}
	n.evidence.Generation = 1
	views[1].Groups[0].Term++
	views[1].Groups[0].LeaderNodeId = 2
	if err := role.confirm(n, views[1]); err == nil {
		t.Fatal("allowed a signal after the selected voter became leader")
	}
	if _, err := selectProcessFollower("system", views); err == nil {
		t.Fatal("selected a follower from contradictory views")
	}
	views[1].Groups[0].LeaderNodeId = 1
	if _, err := selectProcessFollower("system", views); err == nil {
		t.Fatal("accepted disagreement on term even with the same leader")
	}
	if _, err := selectProcessFollower("space-partition-1", views); err == nil {
		t.Fatal("accepted an absent group")
	}
}

func TestProcessRestartFenceRetainsHighestPreStopCommit(t *testing.T) {
	fence := map[string]uint64{"system": 9}
	groups := &adminv1.ListRaftGroupsResponse{Groups: []*adminv1.RaftGroupStatus{{GroupId: "system", CommitIndex: 8, AppliedIndex: 8}}}
	if err := recordProcessCommitFence(fence, groups); err != nil || fence["system"] != 9 {
		t.Fatal("a lagging follower regressed the fence")
	}
	groups.Groups[0].CommitIndex = 10
	if err := recordProcessCommitFence(fence, groups); err != nil || fence["system"] != 10 {
		t.Fatal("did not retain the higher witnessed commit index")
	}
	if _, err := checkProcessFence(groups, fence); err == nil {
		t.Fatal("commit without apply passed recovery")
	}
}
