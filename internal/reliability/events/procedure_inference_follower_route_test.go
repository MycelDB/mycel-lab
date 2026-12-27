package events

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
)

type reconciliationFollowerDriver struct {
	env.EnvironmentDriver
	leaderByNode    map[int]uint64
	commandOrdinals []int
	startOrdinals   []int
	getOrdinals     []int
}

func (d *reconciliationFollowerDriver) Exec(_ context.Context, _ env.Environment, node env.NodeRef, request env.ExecRequest) (env.ExecResult, error) {
	d.commandOrdinals = append(d.commandOrdinals, node.Ordinal)
	command := strings.Join(request.Command, " ")
	if strings.Contains(command, "cluster raft-groups") {
		leader := d.leaderByNode[node.Ordinal]
		if leader == 0 {
			leader = 1
		}
		return env.ExecResult{Stdout: fmt.Sprintf(`{"groups":[{"group_id":"space-partition-0","local_node_id":%d,"leader_node_id":%d,"replica_node_ids":[1,2,3],"health":"healthy"}]}`, node.Ordinal+1, leader)}, nil
	}
	if strings.Contains(command, "automation reconciliation start") {
		d.startOrdinals = append(d.startOrdinals, node.Ordinal)
		return env.ExecResult{Stdout: `{"operation_id":"reconciliation-1","status":"queued"}`}, nil
	}
	if strings.Contains(command, "automation reconciliation get") {
		d.getOrdinals = append(d.getOrdinals, node.Ordinal)
		return env.ExecResult{Stdout: `{"operation_id":"reconciliation-1","status":"completed","scanned_count":2,"scheduled_count":2,"completed_count":2}`}, nil
	}
	return env.ExecResult{}, errors.New("unexpected fake command")
}

func TestProcedureInferenceReconciliationUsesLiveFollowerForStartAndGet(t *testing.T) {
	resources := &provision.ScenarioResources{
		DaemonAddrs: []string{"node-a:9091", "node-b:9091", "node-c:9091"},
		ProcedureInference: &provision.ProcedureInferenceResources{
			SpaceID: "space-1", DomainID: "domain-1", ProcedureID: "procedure-1", BindingID: "binding-1", AuditActorID: "auditor", TargetActorID: "writer",
		},
		Assignments: []provision.ActorAssignment{{ActorID: "auditor", Username: "audit-user", Password: "audit-password"}},
	}
	driver := &reconciliationFollowerDriver{}
	startTarget := map[string]any{"checkpoint": "follower-start", "idempotencyKey": "stable-key", "requestFromFollower": true}
	started, err := startProcedureInferenceReconciliation(context.Background(), driver, env.Environment{}, resources, map[string]procedureInferenceCheckpoint{}, startTarget)
	if err != nil {
		t.Fatalf("start from follower error=%v", err)
	}
	if len(driver.startOrdinals) != 1 || driver.startOrdinals[0] != 1 {
		t.Fatalf("start node ordinals=%v, want follower ordinal 1", driver.startOrdinals)
	}
	if !started.FollowerForwardingProved || started.ReconciliationIngressNodeID != 2 || started.ReconciliationLeaderNodeID != 1 {
		t.Fatalf("start route evidence=%+v, want ingress node 2 forwarded to leader node 1", started)
	}

	checkpoints := map[string]procedureInferenceCheckpoint{"follower-start": {ReconciliationOperationID: started.ReconciliationOperationID}}
	got, err := awaitProcedureInferenceReconciliation(context.Background(), driver, env.Environment{}, resources, checkpoints, map[string]any{
		"checkpoint": "follower-start", "timeout": "1s", "interval": "1ms", "requireCompleted": true, "minimumScanned": 2, "minimumScheduled": 2, "minimumCompleted": 2, "requestFromFollower": true,
	})
	if err != nil {
		t.Fatalf("get from follower error=%v", err)
	}
	if len(driver.getOrdinals) != 1 || driver.getOrdinals[0] != 1 {
		t.Fatalf("get node ordinals=%v, want follower ordinal 1", driver.getOrdinals)
	}
	if !got.FollowerForwardingProved || got.ReconciliationIngressNodeID != 2 || got.ReconciliationLeaderNodeID != 1 || got.ReconciliationStatus != "completed" {
		t.Fatalf("get route evidence=%+v, want follower node 2 and leader node 1", got)
	}
}

func TestSelectReconciliationFollowerRejectsInconsistentLeaderViews(t *testing.T) {
	resources := &provision.ScenarioResources{DaemonAddrs: []string{"node-a:9091", "node-b:9091", "node-c:9091"}}
	driver := &reconciliationFollowerDriver{leaderByNode: map[int]uint64{0: 1, 1: 2, 2: 1}}
	if _, _, err := selectReconciliationFollower(context.Background(), driver, env.Environment{}, resources); err == nil || !strings.Contains(err.Error(), "leader changed") {
		t.Fatalf("selectReconciliationFollower() error=%v, want inconsistent leader failure", err)
	}
	if len(driver.startOrdinals) != 0 {
		t.Fatalf("attempted reconciliation command on nodes %v after inconsistent leader diagnostics", driver.startOrdinals)
	}
}
