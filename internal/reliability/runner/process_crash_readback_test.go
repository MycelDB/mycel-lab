package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/MycelDB/mycel-lab/internal/reliability/actors"
	"github.com/MycelDB/mycel-lab/internal/reliability/oracle"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func crashReadbackTx(actor, id string, seq int64, acknowledged bool) oracle.Transaction {
	return oracle.Transaction{ActorID: actor, Sequence: seq, Acknowledged: acknowledged, Operations: []oracle.Operation{
		{Type: oracle.OperationCreateNode, NodeID: id, Label: "Note", Properties: map[string]any{"ordinal": seq}},
	}}
}

func TestProcessCrashAdvisoryReadbackSeparatesObservedNodesFromCommitOutcomes(t *testing.T) {
	const actor = "writer"
	f := processCrashReadbackFixture{
		acknowledged: []oracle.Transaction{crashReadbackTx(actor, "private-ack-node", 1, true)},
		confirmed:    []oracle.Transaction{crashReadbackTx(actor, "private-confirmed-node", 2, false)},
		unresolved: []oracle.Transaction{crashReadbackTx(actor, "private-pending-present", 3, false),
			crashReadbackTx(actor, "private-pending-absent", 4, false)},
	}
	plan, err := buildProcessCrashReadbackPlan(provision.ActorAssignment{ActorID: actor, DomainID: "private-domain"}, 1, f, 32)
	if err != nil {
		t.Fatal(err)
	}
	fetch := func(id string) *clientv1.Node {
		node := proto.CloneOf(plan.expected.nodes[id])
		node.NodeId, node.DomainId = id, plan.assignment.DomainID
		return node
	}
	meta := func() *clientv1.ReadMetadata {
		return &clientv1.ReadMetadata{Consistency: "strong", LeaderNodeId: 1, RaftGroupId: "test-partition", ReadIndex: 42, AppliedIndex: 42}
	}
	pages := func() map[string]*clientv1.ListNodesResponse {
		return map[string]*clientv1.ListNodesResponse{
			"":     {ReadMetadata: meta(), Nodes: []*clientv1.Node{fetch("private-ack-node"), fetch("private-pending-present")}, NextPageToken: "next"},
			"next": {ReadMetadata: meta(), Nodes: []*clientv1.Node{fetch("private-confirmed-node"), {NodeId: "private-unexpected-id", DomainId: plan.assignment.DomainID}}},
		}
	}
	read := func(ctx context.Context, pages map[string]*clientv1.ListNodesResponse) processCrashReadbackRoute {
		return scanProcessCrashNodes(ctx, processCrashReadbackPages{pages: pages}, "read-only", 2, plan)
	}
	good := read(context.Background(), pages())
	if !good.Complete || good.Acknowledged.Matching != 1 || good.ReceiptConfirmed.Matching != 1 || good.UnresolvedTracked.Matching != 1 ||
		good.UnresolvedTracked.Absent == nil || *good.UnresolvedTracked.Absent != 1 || good.UnexpectedNodes != 1 {
		t.Fatalf("exact readback did not classify the observed records: %+v", good)
	}
	out, err := json.Marshal(good)
	if err != nil || strings.Contains(string(out), "private-") || strings.Contains(string(out), "test-partition") {
		t.Fatal("advisory evidence exposes raw records or scope")
	}
	wrong := pages()
	wrong[""].Nodes[0].Payload = graphText("different payload under correct ID")
	mismatch := read(context.Background(), wrong)
	if !mismatch.Complete || mismatch.Acknowledged.Matching != 0 || mismatch.Acknowledged.Mismatching != 1 || *mismatch.Acknowledged.Absent != 0 {
		t.Fatalf("equal-count payload substitution was not reported: %+v", mismatch)
	}
	for _, tc := range []struct {
		name   string
		mutate func(map[string]*clientv1.ListNodesResponse)
	}{
		{"missing-page", func(p map[string]*clientv1.ListNodesResponse) { delete(p, "next") }},
		{"fence-changed", func(p map[string]*clientv1.ListNodesResponse) { p["next"].ReadMetadata.AppliedIndex++ }},
		{"group-changed", func(p map[string]*clientv1.ListNodesResponse) { p["next"].ReadMetadata.RaftGroupId = "different" }},
		{"stale", func(p map[string]*clientv1.ListNodesResponse) { p["next"].ReadMetadata.Stale = true }},
		{"repeated-token", func(p map[string]*clientv1.ListNodesResponse) { p["next"].NextPageToken = "next" }},
		{"wrong-domain", func(p map[string]*clientv1.ListNodesResponse) { p["next"].Nodes[0].DomainId = "different" }},
		{"duplicate-node", func(p map[string]*clientv1.ListNodesResponse) { p["next"].Nodes[0] = p[""].Nodes[0] }},
		{"oversized-page", func(p map[string]*clientv1.ListNodesResponse) {
			p["next"].Nodes = append(p["next"].Nodes, p["next"].Nodes[0])
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := pages()
			tc.mutate(p)
			got := read(context.Background(), p)
			if got.Complete || got.Error == "" || got.UnresolvedTracked.Absent != nil || got.Acknowledged.Absent != nil {
				t.Fatalf("incomplete readback was treated as absence evidence: %+v", got)
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got := read(ctx, pages())
	if got.Complete || got.UnresolvedTracked.Absent != nil || got.Acknowledged.Matching != 0 {
		t.Fatalf("canceled read used evidence: %+v", got)
	}
}

func TestProcessCrashAdvisoryReadbackPlanUsesOriginalRoutesAndBoundsUntracked(t *testing.T) {
	scenario := resolveProcessSmoke(t, "process-daemon-crash-smoke")
	routes := []string{"127.0.0.1:40001", "127.0.0.1:40002", "127.0.0.1:40003"}
	var resources provision.ScenarioResources
	r := &runRecorder{crashRouteByActor: map[string]int{}, processAmbiguousWrites: map[actors.ProcessCommitRef]oracle.Transaction{}}
	for i, endpoint := range routes {
		actor := fmt.Sprintf("writer-%d", i)
		resources.Assignments = append(resources.Assignments, provision.ActorAssignment{ActorID: actor, BehaviorType: "graph-transaction", DaemonAddr: endpoint,
			PrincipalID: "principal-" + actor, Username: actor, Password: "test-password", SpaceID: "space-" + actor, DomainID: "domain-" + actor, TLSCAFile: "pinned-ca"})
		r.acknowledged = append(r.acknowledged, crashReadbackTx(actor, "node-"+actor, 1, true))
		r.crashRouteByActor[actor] = i
	}
	actor := resources.Assignments[0].ActorID
	ambiguous := crashReadbackTx(actor, "tracked-node", 2, false)
	ref, ok := actors.ProcessCommitRefFromEvent(actors.ActorEvent{Type: "graph-transaction-commit-unresolved", ActorID: actor, Sequence: ambiguous.Sequence,
		Transaction: ambiguous, Payload: map[string]any{"transactionId": "test-transaction", "idempotencyKey": "test-key"}})
	if !ok {
		t.Fatal("test requires a genuine unresolved fixture")
	}
	r.processAmbiguousWrites[ref] = ambiguous
	resolution := &processCrashResolution{unresolved: 2}
	plans, _, tracked, err := planProcessCrashNodeReadback(scenario, resources, routes, r, resolution)
	if err != nil || len(plans) != 3 || tracked != 1 || plans[0].known["tracked-node"] != processCrashUnresolved || resolution.unresolved != 2 {
		t.Fatalf("readback mutated or failed to bind the original attempts: tracked=%d err=%v", tracked, err)
	}
	resolution = &processCrashResolution{unresolved: 1, confirmed: []oracle.Transaction{ambiguous}}
	plans, _, tracked, err = planProcessCrashNodeReadback(scenario, resources, routes, r, resolution)
	if err != nil || len(plans) != 3 || tracked != 0 || plans[0].known["tracked-node"] != processCrashConfirmed {
		t.Fatalf("receipt-confirmed attempt was not accounted separately: tracked=%d err=%v", tracked, err)
	}
	resources.Assignments[0].DaemonAddr = routes[1]
	if _, _, _, err := planProcessCrashNodeReadback(scenario, resources, routes, r, resolution); err == nil {
		t.Fatal("readback accepted an alternate ingress")
	}
}

type processCrashReadbackPages struct {
	clientv1.GraphServiceClient
	pages map[string]*clientv1.ListNodesResponse
}

func (f processCrashReadbackPages) ListNodes(_ context.Context, req *clientv1.ListNodesRequest, _ ...grpc.CallOption) (*clientv1.ListNodesResponse, error) {
	if req.GetReadOptions() == nil || req.GetReadOptions().GetAllowStale() || req.GetTransactionId() != "read-only" {
		return nil, status.Error(codes.InvalidArgument, "expected read-only strong request")
	}
	if page := f.pages[req.GetPageToken()]; page != nil {
		return page, nil
	}
	return nil, status.Error(codes.Unavailable, "private-detail")
}
