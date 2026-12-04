package runner

import (
	"context"
	"testing"

	"github.com/MycelDB/mycel-lab/internal/reliability/actors"
	"github.com/MycelDB/mycel-lab/internal/reliability/oracle"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestProcessStrongReadRejectsStoppedOrUnknownLeader(t *testing.T) {
	m := &clientv1.ReadMetadata{Consistency: "strong", LeaderNodeId: 3, RaftGroupId: "space-partition-0", ReadIndex: 10, AppliedIndex: 10}
	if !processStrongRead(m, 3, 1) || processStrongRead(m, 3, 3) || processStrongRead(m, 1, 0) {
		t.Fatal("strong read must name an in-topology leader other than the stopped voter")
	}
	m.AppliedIndex--
	if processStrongRead(m, 3, 1) {
		t.Fatal("strong read with an unapplied index passed")
	}
}

func TestProcessRestartGraphRejectsEqualCountSubstitutions(t *testing.T) {
	const actor = "graph-writers-0"
	props := map[string]any{"transactionSeq": 1}
	txs := []oracle.Transaction{{ActorID: actor, Sequence: 1, Acknowledged: true, Operations: []oracle.Operation{
		{Type: oracle.OperationCreateNode, NodeID: "node-a", Label: "Note", Properties: props},
		{Type: oracle.OperationCreateNode, NodeID: "node-b", Label: "Note", Properties: props},
		{Type: oracle.OperationCreateEdge, FromID: "node-a", ToID: "node-b", EdgeType: "REF", Properties: props},
	}}, {ActorID: actor, Sequence: 2, Acknowledged: true, Operations: []oracle.Operation{
		{Type: oracle.OperationUpdateNode, NodeID: "node-a"},
	}}}
	expected, err := expectedProcessGraph(txs, actor, 0)
	if err != nil {
		t.Fatal(err)
	}
	properties, err := structpb.NewStruct(props)
	if err != nil {
		t.Fatal(err)
	}
	fixture := func() *processGraphInventory {
		meta := &clientv1.ReadMetadata{Consistency: "strong", RaftGroupId: "space-partition-1", LeaderNodeId: 1, ReadIndex: 9, AppliedIndex: 9}
		return &processGraphInventory{
			nodes: &clientv1.ListNodesResponse{ReadMetadata: meta, Nodes: []*clientv1.Node{
				{NodeId: "node-a", DomainId: "domain", Labels: []string{"Note"}, Properties: properties, Payload: graphText(actors.GraphNodeUpdateText(actor, 2))},
				{NodeId: "node-b", DomainId: "domain", Labels: []string{"Note"}, Properties: properties, Payload: graphText(actors.GraphNodePayloadText(actor, 1, 0))},
			}},
			edges: &clientv1.ListEdgesResponse{ReadMetadata: meta, Edges: []*clientv1.Edge{
				{EdgeId: "edge-1", DomainId: "domain", FromNodeId: "node-a", ToNodeId: "node-b", Labels: []string{"REF"}, Properties: properties},
			}},
		}
	}
	check := func(g *processGraphInventory) (processGraphSnapshot, error) {
		return checkProcessGraphPages(context.Background(), g, "tx", "domain", 32, expected, 1, 0)
	}
	before, err := check(fixture())
	if err != nil || before.Nodes != 2 || before.Edges != 1 || before.SHA256 == "" {
		t.Fatalf("exact strong graph did not pass: %+v, %v", before, err)
	}
	for _, tc := range []struct {
		name   string
		change func(*processGraphInventory)
	}{
		{"substituted-node", func(g *processGraphInventory) { g.nodes.Nodes[0].NodeId = "different" }},
		{"missing-update", func(g *processGraphInventory) {
			g.nodes.Nodes[0].Payload = graphText(actors.GraphNodePayloadText(actor, 1, 0))
		}},
		{"changed-edge", func(g *processGraphInventory) { g.edges.Edges[0].ToNodeId = "node-a" }},
		{"duplicate-node", func(g *processGraphInventory) { g.nodes.Nodes[1] = g.nodes.Nodes[0] }},
		{"stale-read", func(g *processGraphInventory) { g.nodes.ReadMetadata.Stale = true }},
		{"not-applied", func(g *processGraphInventory) { g.nodes.ReadMetadata.AppliedIndex-- }},
		{"missing-receipt", func(g *processGraphInventory) { g.edges.ReadMetadata = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := fixture()
			tc.change(g)
			if _, err := check(g); err == nil {
				t.Fatal("changed or nonauthoritative graph passed the oracle")
			}
		})
	}
	g := fixture()
	g.edges.Edges[0].EdgeId = "edge-2"
	after, err := check(g)
	if err != nil || after.SHA256 == before.SHA256 {
		t.Fatalf("before/after digest must distinguish re-created edge IDs: %+v, %v", after, err)
	}
}

type processGraphInventory struct {
	clientv1.GraphServiceClient
	nodes *clientv1.ListNodesResponse
	edges *clientv1.ListEdgesResponse
}

func (f *processGraphInventory) ListNodes(context.Context, *clientv1.ListNodesRequest, ...grpc.CallOption) (*clientv1.ListNodesResponse, error) {
	return f.nodes, nil
}

func (f *processGraphInventory) ListEdges(context.Context, *clientv1.ListEdgesRequest, ...grpc.CallOption) (*clientv1.ListEdgesResponse, error) {
	return f.edges, nil
}
