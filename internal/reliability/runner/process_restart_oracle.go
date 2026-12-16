package runner

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/actors"
	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/oracle"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
	mycel "github.com/myceldb/mycel-go-sdk"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

const maxProcessRestartOperations = 20000

type processGraphSnapshot struct {
	Nodes  int    `json:"nodes"`
	Edges  int    `json:"edges"`
	SHA256 string `json:"sha256"`
}

type processRestartGraphReport struct {
	SchemaVersion             string                `json:"schemaVersion"`
	Stage                     string                `json:"stage"`
	AcknowledgedBeforeRestart int                   `json:"acknowledgedBeforeRestart"`
	VerifiedAfterRestart      int                   `json:"verifiedAfterRestart"`
	UnresolvedGraphCommits    int                   `json:"unresolvedGraphCommits"`
	Before                    *processGraphSnapshot `json:"before,omitempty"`
	After                     *processGraphSnapshot `json:"after,omitempty"`
	ReadbackNode              string                `json:"readbackNode,omitempty"`
	OK                        bool                  `json:"ok"`
}

// The scheduler has stopped and joined before this check. No new writes are
// allowed. Verify the actual acknowledged records both sides of the owned stop,
// and pin the generated edge IDs too, without exporting any record or payload.
func runProcessRestartOracle(ctx context.Context, sink *artifacts.Sink, scenario spec.ResolvedScenario, resources provision.ScenarioResources, recorder *runRecorder, restart func(env.ProcessFollowerRead) error) (err error) {
	recorder.mu.Lock()
	acknowledged := append([]oracle.Transaction(nil), recorder.acknowledged...)
	unresolved := recorder.unresolvedGraphCommits
	recorder.mu.Unlock()
	report := processRestartGraphReport{SchemaVersion: "reliability.mycel.io/process-restart-graph/v1alpha1", Stage: "baseline", AcknowledgedBeforeRestart: len(acknowledged), UnresolvedGraphCommits: unresolved}
	defer func() {
		_, writeErr := sink.WriteJSON("oracle/process-restart-graph.json", report)
		err = errors.Join(err, writeErr)
	}()
	if len(acknowledged) == 0 || unresolved != 0 {
		return fmt.Errorf("process restart needs acknowledged writes and zero unresolved commits (acknowledged=%d, unresolved=%d)", len(acknowledged), unresolved)
	}
	if len(resources.Assignments) != 1 || len(scenario.ActorGroups) != 1 || resources.Assignments[0].TLSCAFile == "" || resources.Assignments[0].AccessToken == "" {
		return errors.New("process restart needs one provisioned graph writer with an authenticated pinned endpoint")
	}
	assignment := resources.Assignments[0]
	profile, err := actors.GraphProfileFromBehavior(scenario.ActorGroups[0].Profile.Behavior)
	if err != nil {
		return err
	}
	payloadBytes := profile.Transaction.DataModel.NodePayloadBytes
	expected, err := expectedProcessGraph(acknowledged, assignment.ActorID, payloadBytes)
	if err != nil {
		return err
	}
	voters := uint64(scenario.Cluster.Nodes)
	before, err := readProcessGraph(ctx, assignment, expected, payloadBytes, voters, 0)
	if err != nil {
		return fmt.Errorf("process restart baseline: %w", err)
	}
	report.Before, report.Stage = &before, "restart"
	check := func(ctx context.Context, endpoint env.ProcessEndpoint, stoppedRaftID uint64) error {
		routed := assignment
		routed.DaemonAddr, routed.TLSCAFile = endpoint.Addr, endpoint.TLSCAFile
		if stoppedRaftID == 0 {
			report.Stage = "readback"
		}
		after, err := readProcessGraph(ctx, routed, expected, payloadBytes, voters, stoppedRaftID)
		if err != nil {
			return fmt.Errorf("process restart graph read: %w", err)
		}
		if stoppedRaftID == 0 {
			report.After, report.ReadbackNode = &after, endpoint.Node
			return nil
		}
		if after != before {
			return errors.New("process survivor read did not match the acknowledged baseline")
		}
		return nil
	}
	if err := restart(check); err != nil {
		return err
	}
	if voters == 1 {
		if err := check(ctx, env.ProcessEndpoint{Node: "myceld-0", Addr: assignment.DaemonAddr, TLSCAFile: assignment.TLSCAFile}, 0); err != nil {
			return err
		}
	}
	if report.After == nil || *report.After != before {
		return errors.New("process restart graph record digest differs from the pre-stop snapshot")
	}
	report.VerifiedAfterRestart, report.OK, report.Stage = len(acknowledged), true, "verified"
	return nil
}

type processExpectedGraph struct {
	nodes     map[string]*clientv1.Node
	edgeKinds map[[32]byte]int
	edgeCount int
}

func expectedProcessGraph(txs []oracle.Transaction, actorID string, payloadBytes int) (processExpectedGraph, error) {
	return expectedProcessGraphWithConfirmed(txs, nil, actorID, payloadBytes)
}

func expectedProcessGraphWithConfirmed(acknowledged, confirmed []oracle.Transaction, actorID string, payloadBytes int) (processExpectedGraph, error) {
	for i, tx := range acknowledged {
		if !tx.Acknowledged || (i > 0 && tx.Sequence <= acknowledged[i-1].Sequence) {
			return processExpectedGraph{}, errors.New("invalid acknowledged workload evidence")
		}
	}
	for _, tx := range confirmed {
		if tx.Acknowledged || len(tx.Operations) != 1 || tx.Operations[0].Type != oracle.OperationCreateNode {
			return processExpectedGraph{}, errors.New("invalid receipt-confirmed workload evidence")
		}
	}
	txs := acknowledged
	if len(confirmed) > 0 {
		txs = slices.Concat(acknowledged, confirmed)
		slices.SortFunc(txs, func(a, b oracle.Transaction) int { return cmp.Compare(a.Sequence, b.Sequence) })
	}
	out := processExpectedGraph{nodes: map[string]*clientv1.Node{}, edgeKinds: map[[32]byte]int{}}
	var sequence int64
	operations := 0
	for _, tx := range txs {
		if tx.ActorID != actorID || tx.Sequence <= sequence || len(tx.Operations) == 0 || len(tx.Operations) > maxProcessRestartOperations-operations {
			return out, errors.New("process graph has invalid or oversized committed workload evidence")
		}
		operations += len(tx.Operations)
		sequence = tx.Sequence
		for _, op := range tx.Operations {
			props, err := structpb.NewStruct(op.Properties)
			if err != nil {
				return out, errors.New("process restart graph operation has invalid properties")
			}
			switch op.Type {
			case oracle.OperationCreateNode:
				if op.NodeID == "" || op.Label == "" || out.nodes[op.NodeID] != nil {
					return out, errors.New("process restart graph has an invalid or duplicate node creation")
				}
				out.nodes[op.NodeID] = &clientv1.Node{Labels: []string{op.Label}, Properties: props, Payload: graphText(actors.GraphNodePayloadText(actorID, sequence, payloadBytes))}
			case oracle.OperationUpdateNode:
				node := out.nodes[op.NodeID]
				if node == nil {
					return out, errors.New("process restart graph update lacks an acknowledged creation")
				}
				node.Payload = graphText(actors.GraphNodeUpdateText(actorID, sequence))
			case oracle.OperationCreateEdge:
				if out.nodes[op.FromID] == nil || out.nodes[op.ToID] == nil || op.EdgeType == "" {
					return out, errors.New("process restart graph edge lacks acknowledged endpoints or type")
				}
				key, err := processEdgeKind(&clientv1.Edge{FromNodeId: op.FromID, ToNodeId: op.ToID, Labels: []string{op.EdgeType}, Properties: props})
				if err != nil {
					return out, err
				}
				out.edgeKinds[key]++
				out.edgeCount++
			default:
				return out, errors.New("process restart graph has an unsupported acknowledged operation")
			}
		}
	}
	if len(out.nodes) == 0 {
		return out, errors.New("process restart graph has no acknowledged nodes")
	}
	return out, nil
}

func graphText(text string) *structpb.Struct {
	return &structpb.Struct{Fields: map[string]*structpb.Value{"text": structpb.NewStringValue(text)}}
}

func processEdgeKind(edge *clientv1.Edge) ([32]byte, error) {
	return processGraphDigest(&clientv1.Edge{FromNodeId: edge.GetFromNodeId(), ToNodeId: edge.GetToNodeId(), Labels: edge.GetLabels(), Properties: edge.GetProperties()})
}

func processGraphDigest(record proto.Message) ([32]byte, error) {
	bytes, err := (proto.MarshalOptions{Deterministic: true}).Marshal(record)
	if err != nil {
		return [32]byte{}, errors.New("could not fingerprint process graph record")
	}
	return sha256.Sum256(bytes), nil
}

func readProcessGraph(ctx context.Context, assignment provision.ActorAssignment, expected processExpectedGraph, payloadBytes int, voters, stoppedRaftID uint64) (processGraphSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cfg := mycel.Config{Addr: assignment.DaemonAddr, AccessToken: assignment.AccessToken, RefreshToken: assignment.RefreshToken,
		AccessTokenExpireTime: assignment.TokenExpires, ClientName: "mycel-lab-process-restart"}
	dialOpts := assignment.ApplyTLS(&cfg)
	client, err := mycel.Dial(ctx, cfg, dialOpts...)
	if err != nil {
		return processGraphSnapshot{}, fmt.Errorf("connect graph readback (%s)", status.Code(err))
	}
	defer client.Close()
	session, err := client.OpenSession(ctx, assignment.SpaceID, assignment.DomainID)
	if err != nil {
		return processGraphSnapshot{}, fmt.Errorf("open graph read session (%s)", status.Code(err))
	}
	defer func() { _ = client.CloseSession(ctx, session) }()
	tx, err := client.BeginReadOnlyTransaction(ctx, session)
	if err != nil {
		return processGraphSnapshot{}, fmt.Errorf("open read-only graph transaction (%s)", status.Code(err))
	}
	defer func() { _ = client.CloseTransaction(ctx, tx) }()
	// Keep each page below the gRPC receive limit even at the largest actor
	// payload size; no unbounded stream or token polling.
	pageSize := int32(min(32, (2<<20)/max(1024, payloadBytes+1024)))
	return checkProcessGraphPages(client.AuthContext(ctx), client.Graph, tx, assignment.DomainID, pageSize, expected, voters, stoppedRaftID)
}

func checkProcessGraphPages(ctx context.Context, graph clientv1.GraphServiceClient, tx, domain string, pageSize int32, expected processExpectedGraph, voters, stoppedRaftID uint64) (processGraphSnapshot, error) {
	var result processGraphSnapshot
	seenNodes, seenEdges := map[string]bool{}, map[string]bool{}
	seenKinds := map[[32]byte]int{}
	var nodeHashes, edgeHashes []string
	read := &clientv1.ReadOptions{AllowStale: false}
	for token := ""; ; {
		out, err := graph.ListNodes(ctx, &clientv1.ListNodesRequest{TransactionId: tx, PageSize: pageSize, PageToken: token, ReadOptions: read})
		if err != nil {
			return result, fmt.Errorf("list graph nodes (%s)", status.Code(err))
		}
		if !processStrongRead(out.GetReadMetadata(), voters, stoppedRaftID) {
			return result, errors.New("node inventory lacks a strong Raft read receipt")
		}
		for _, node := range out.GetNodes() {
			id := node.GetNodeId()
			want := expected.nodes[id]
			if seenNodes[id] || node.GetDomainId() != domain || !processNodeContentsMatch(node, want) {
				return result, errors.New("observed node identity, labels, properties or payload differ from expected writes")
			}
			seenNodes[id] = true
			sum, err := processGraphDigest(node)
			if err != nil {
				return result, err
			}
			nodeHashes = append(nodeHashes, hex.EncodeToString(sum[:]))
		}
		next := out.GetNextPageToken()
		if next == "" {
			break
		}
		if err := processPageProgress(token, next, len(out.GetNodes()), len(seenNodes), len(expected.nodes)); err != nil {
			return result, err
		}
		token = next
	}
	for token := ""; ; {
		out, err := graph.ListEdges(ctx, &clientv1.ListEdgesRequest{TransactionId: tx, PageSize: pageSize, PageToken: token, ReadOptions: read})
		if err != nil {
			return result, fmt.Errorf("list graph edges (%s)", status.Code(err))
		}
		if !processStrongRead(out.GetReadMetadata(), voters, stoppedRaftID) {
			return result, errors.New("edge inventory lacks a strong Raft read receipt")
		}
		for _, edge := range out.GetEdges() {
			key, err := processEdgeKind(edge)
			id := edge.GetEdgeId()
			if err != nil || id == "" || seenEdges[id] || edge.GetDomainId() != domain || len(edge.GetPayload().GetFields()) != 0 || seenKinds[key] >= expected.edgeKinds[key] {
				return result, errors.New("observed edge endpoints, type or properties differ from acknowledged writes")
			}
			seenEdges[id] = true
			seenKinds[key]++
			sum, err := processGraphDigest(edge)
			if err != nil {
				return result, err
			}
			edgeHashes = append(edgeHashes, hex.EncodeToString(sum[:]))
		}
		next := out.GetNextPageToken()
		if next == "" {
			break
		}
		if err := processPageProgress(token, next, len(out.GetEdges()), len(seenEdges), expected.edgeCount); err != nil {
			return result, err
		}
		token = next
	}
	if len(nodeHashes) != len(expected.nodes) || len(edgeHashes) != expected.edgeCount {
		return result, errors.New("process graph is missing expected records")
	}
	slices.Sort(nodeHashes)
	slices.Sort(edgeHashes)
	h := sha256.New()
	for _, entry := range nodeHashes {
		fmt.Fprintln(h, "node", entry)
	}
	for _, entry := range edgeHashes {
		fmt.Fprintln(h, "edge", entry)
	}
	return processGraphSnapshot{Nodes: len(nodeHashes), Edges: len(edgeHashes), SHA256: hex.EncodeToString(h.Sum(nil))}, nil
}

func processNodeContentsMatch(node, want *clientv1.Node) bool {
	return node != nil && want != nil && slices.Equal(node.GetLabels(), want.GetLabels()) &&
		proto.Equal(node.GetProperties(), want.GetProperties()) && proto.Equal(node.GetPayload(), want.GetPayload())
}

func processPageProgress(token, next string, items, observed, expected int) error {
	if token == next || items == 0 || observed > expected {
		return errors.New("process graph inventory pagination did not make bounded progress")
	}
	return nil
}

func processStrongRead(m *clientv1.ReadMetadata, voters, stoppedRaftID uint64) bool {
	leader := m.GetLeaderNodeId()
	return m.GetConsistency() == "strong" && !m.GetStale() && leader > 0 && leader <= voters && leader != stoppedRaftID &&
		m.GetRaftGroupId() != "" && m.GetReadIndex() > 0 && m.GetAppliedIndex() >= m.GetReadIndex()
}
