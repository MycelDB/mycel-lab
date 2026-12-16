package runner

import (
	"context"
	"testing"

	"github.com/MycelDB/mycel-lab/internal/reliability/actors"
	"github.com/MycelDB/mycel-lab/internal/reliability/oracle"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	"google.golang.org/protobuf/proto"
)

func TestProcessCommitReconciliationKeepsAcknowledgementsAndChecksExactInventory(t *testing.T) {
	const actor = "writer"
	tx := func(seq int64, node string, ack bool) oracle.Transaction {
		return oracle.Transaction{ActorID: actor, Sequence: seq, Acknowledged: ack, Operations: []oracle.Operation{
			{Type: oracle.OperationCreateNode, NodeID: node, Label: "Note", Properties: map[string]any{"transactionSeq": seq}},
		}}
	}
	ref := func(tx oracle.Transaction, transaction, key string) actors.ProcessCommitRef {
		t.Helper()
		out, ok := actors.ProcessCommitRefFromEvent(actors.ActorEvent{
			Type: "graph-transaction-commit-unresolved", ActorID: actor, Sequence: tx.Sequence, Transaction: tx,
			Payload: map[string]any{"transactionId": transaction, "idempotencyKey": key},
		})
		if !ok {
			t.Fatal("missing unresolved attempt identity")
		}
		return out
	}
	confirmed, unknown := tx(1, "confirmed-node", false), tx(3, "unknown-node", false)
	matched, other := ref(confirmed, "original-transaction", "original-key"), ref(unknown, "unknown-transaction", "unknown-key")
	r := &runRecorder{
		acknowledged: []oracle.Transaction{tx(2, "acknowledged-node", true)}, unresolvedGraphCommits: 2,
		expectedByActor: map[string]graphCounts{actor: {Nodes: 1}}, unresolvedByActor: map[string]graphCounts{actor: {Nodes: 2}},
		processAmbiguousWrites: map[actors.ProcessCommitRef]oracle.Transaction{matched: confirmed, other: unknown},
	}

	partial, err := r.reconcileProcessCommitOutcomes([]actors.ProcessCommitRef{matched})
	if err != nil || partial.unresolved != 1 || partial.expectedByActor[actor].Nodes != 2 || partial.unresolvedByActor[actor].Nodes != 1 {
		t.Fatalf("unproven commit must remain unresolved: %+v (%v)", partial, err)
	}
	for _, refs := range [][]actors.ProcessCommitRef{{matched, matched}, {ref(confirmed, "original-transaction", "wrong-key")},
		{ref(confirmed, "wrong-transaction", "original-key")}, {ref(tx(2, "confirmed-node", false), "original-transaction", "original-key")}} {
		if _, err := r.reconcileProcessCommitOutcomes(refs); err == nil {
			t.Fatal("duplicate or unbound receipt accepted")
		}
	}
	resolved, err := r.reconcileProcessCommitOutcomes([]actors.ProcessCommitRef{other, matched})
	if err != nil || resolved.unresolved != 0 || len(resolved.confirmed) != 2 || r.unresolvedGraphCommits != 2 ||
		len(r.acknowledged) != 1 || resolved.confirmed[0].Acknowledged || resolved.confirmed[1].Acknowledged {
		t.Fatalf("receipt reconciliation rewrote acknowledgement or unresolved history: %+v (%v)", resolved, err)
	}
	expected, err := expectedProcessGraphWithConfirmed(r.acknowledged, resolved.confirmed, actor, 0)
	if err != nil || len(expected.nodes) != 3 || expected.nodes["confirmed-node"] == nil || expected.nodes["acknowledged-node"] == nil {
		t.Fatalf("original graph operations were not retained: %v", err)
	}
	meta := &clientv1.ReadMetadata{Consistency: "strong", RaftGroupId: "graph-partition", LeaderNodeId: 1, ReadIndex: 7, AppliedIndex: 7}
	graph := &processGraphInventory{nodes: &clientv1.ListNodesResponse{ReadMetadata: meta}, edges: &clientv1.ListEdgesResponse{ReadMetadata: meta}}
	for id, want := range expected.nodes {
		node := proto.CloneOf(want)
		node.NodeId, node.DomainId = id, "scope"
		graph.nodes.Nodes = append(graph.nodes.Nodes, node)
	}
	check := func() error {
		_, err := checkProcessGraphPages(context.Background(), graph, "read-only", "scope", 32, expected, 3, 0)
		return err
	}
	if err := check(); err != nil {
		t.Fatalf("exact graph did not pass: %v", err)
	}
	for i, node := range graph.nodes.Nodes {
		if node.GetNodeId() == "confirmed-node" {
			graph.nodes.Nodes[i].Payload = graphText("wrong payload at matching count")
			break
		}
	}
	if err := check(); err == nil {
		t.Fatal("receipt-confirmed data passed despite a payload mismatch")
	}
}
