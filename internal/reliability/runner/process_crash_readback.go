package runner

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/actors"
	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/oracle"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
	mycel "github.com/myceldb/mycel-go-sdk"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

const (
	processCrashReadbackRouteTimeout = 15 * time.Second
	processCrashReadbackStageTimeout = 3*processCrashReadbackRouteTimeout + 3*time.Second
	processCrashReadbackPlanBytes    = 128 << 20
)

type processCrashNodeReadback struct {
	SchemaVersion             int                         `json:"schemaVersion"`
	Advisory                  bool                        `json:"advisory"`
	AllAcknowledgedNodesMatch bool                        `json:"allAcknowledgedNodesMatch"`
	UnresolvedCommits         int                         `json:"unresolvedGraphCommits"`
	TrackedUnresolvedCommits  int                         `json:"trackedUnresolvedCommits"`
	UntrackedUnresolved       int                         `json:"untrackedUnresolvedCommits"`
	Routes                    []processCrashReadbackRoute `json:"routes"`
	Status                    string                      `json:"status"`
}

type processCrashReadbackRoute struct {
	Ordinal           int                     `json:"ordinal"`
	Complete          bool                    `json:"complete"`
	Acknowledged      processCrashNodeMatches `json:"acknowledged"`
	ReceiptConfirmed  processCrashNodeMatches `json:"receiptConfirmed"`
	UnresolvedTracked processCrashNodeMatches `json:"unresolvedTracked"`
	UnexpectedNodes   int                     `json:"unexpectedNodes"`
	Error             string                  `json:"error,omitempty"`
}

type processCrashNodeMatches struct {
	Expected    int  `json:"expected"`
	Matching    int  `json:"observedMatching"`
	Mismatching int  `json:"observedMismatching"`
	Absent      *int `json:"absentOnCompletedReadback,omitempty"`
}

type processCrashReadbackFixture struct {
	acknowledged, confirmed, unresolved []oracle.Transaction
}

type processCrashReadbackPlan struct {
	assignment provision.ActorAssignment
	expected   processExpectedGraph
	known      map[string]processCrashEvidenceClass
	ordinal    int
}

type processCrashEvidenceClass int

const (
	processCrashAck processCrashEvidenceClass = iota + 1
	processCrashConfirmed
	processCrashUnresolved
)

// The strict verdict is already fixed. This report compares node contents in
// the create-only fixture. It never updates acknowledgements or outcomes.
func writeProcessCrashNodeReadback(ctx context.Context, sink *artifacts.Sink, scenario spec.ResolvedScenario, resources provision.ScenarioResources, routes []string, recorder *runRecorder, resolution *processCrashResolution) error {
	report := processCrashNodeReadback{SchemaVersion: 1, Advisory: true, UnresolvedCommits: resolution.unresolved, Status: "unavailable"}
	plans, payloadBytes, tracked, err := planProcessCrashNodeReadback(scenario, resources, routes, recorder, resolution)
	if err == nil {
		report.Status = "observed"
		report.TrackedUnresolvedCommits = tracked
		report.UntrackedUnresolved = resolution.unresolved - tracked
		report.AllAcknowledgedNodesMatch = len(recorder.acknowledged) > 0
		for _, plan := range plans {
			route := readProcessCrashNodes(ctx, plan, payloadBytes)
			report.Routes = append(report.Routes, route)
			if !route.Complete {
				report.Status = "incomplete"
			}
			report.AllAcknowledgedNodesMatch = report.AllAcknowledgedNodesMatch && route.Complete && route.Acknowledged.Matching == route.Acknowledged.Expected
		}
	} else {
		report.UntrackedUnresolved = resolution.unresolved
		report.Status = "unsupported-or-invalid-fixture"
	}
	_, err = sink.WriteJSON("diagnostics/process-crash-node-readback.json", report)
	return err
}

func planProcessCrashNodeReadback(scenario spec.ResolvedScenario, resources provision.ScenarioResources, routes []string, r *runRecorder, resolution *processCrashResolution) ([]processCrashReadbackPlan, int, int, error) {
	if len(scenario.ActorGroups) == 0 || len(routes) != 3 || resolution.unresolved <= 0 {
		return nil, 0, 0, errors.New("native node readback requires an unresolved three-voter crash fixture")
	}
	profile, err := actors.GraphProfileFromBehavior(scenario.ActorGroups[0].Profile.Behavior)
	if err != nil {
		return nil, 0, 0, err
	}
	payloadBytes := profile.Transaction.DataModel.NodePayloadBytes
	if len(r.acknowledged)+len(r.processAmbiguousWrites) > processCrashReadbackPlanBytes/max(1024, payloadBytes+1024) {
		return nil, 0, 0, errors.New("native node readback plan exceeds its payload budget")
	}
	fixtures := make(map[string]*processCrashReadbackFixture)
	get := func(actor string) *processCrashReadbackFixture {
		if fixtures[actor] == nil {
			fixtures[actor] = &processCrashReadbackFixture{}
		}
		return fixtures[actor]
	}
	type attempt struct {
		actor    string
		sequence int64
	}
	confirmed := make(map[attempt]bool, len(resolution.confirmed))
	for _, tx := range r.acknowledged {
		f := get(tx.ActorID)
		f.acknowledged = append(f.acknowledged, tx)
	}
	for _, tx := range resolution.confirmed {
		confirmed[attempt{tx.ActorID, tx.Sequence}] = true
		f := get(tx.ActorID)
		f.confirmed = append(f.confirmed, tx)
	}
	tracked := 0
	for _, tx := range r.processAmbiguousWrites {
		if !confirmed[attempt{tx.ActorID, tx.Sequence}] {
			f := get(tx.ActorID)
			f.unresolved = append(f.unresolved, tx)
			tracked++
		}
	}
	if tracked > resolution.unresolved {
		return nil, 0, 0, errors.New("native node readback has inconsistent unresolved accounting")
	}
	plans := make([]processCrashReadbackPlan, 0, 3)
	seenRoutes := [3]bool{}
	type scope struct{ space, domain string }
	scopes := make(map[scope]bool, 3)
	for _, a := range resources.Assignments {
		if a.BehaviorType != "graph-transaction" {
			continue
		}
		i, ok := r.crashRouteByActor[a.ActorID]
		host, _, addrErr := net.SplitHostPort(a.DaemonAddr)
		key := scope{a.SpaceID, a.DomainID}
		if !ok || i < 0 || i >= len(routes) || seenRoutes[i] || routes[i] != a.DaemonAddr || addrErr != nil || !net.ParseIP(host).IsLoopback() ||
			a.TLSCAFile == "" || a.PrincipalID == "" || a.Username == "" || a.Password == "" || a.SpaceID == "" || a.DomainID == "" || scopes[key] {
			return nil, 0, 0, errors.New("native node readback lacks a bound writer assignment")
		}
		seenRoutes[i], scopes[key] = true, true
		fixture := get(a.ActorID)
		plan, err := buildProcessCrashReadbackPlan(a, i, *fixture, payloadBytes)
		if err != nil {
			return nil, 0, 0, err
		}
		delete(fixtures, a.ActorID)
		plans = append(plans, plan)
	}
	if len(plans) != 3 || len(fixtures) != 0 {
		return nil, 0, 0, errors.New("native node readback does not cover all writer assignments")
	}
	return plans, payloadBytes, tracked, nil
}

func buildProcessCrashReadbackPlan(a provision.ActorAssignment, ordinal int, f processCrashReadbackFixture, payloadBytes int) (processCrashReadbackPlan, error) {
	plan := processCrashReadbackPlan{assignment: a, ordinal: ordinal, known: map[string]processCrashEvidenceClass{}}
	for i, txs := range [][]oracle.Transaction{f.acknowledged, f.confirmed, f.unresolved} {
		for _, tx := range txs {
			if len(tx.Operations) != 1 || tx.Operations[0].Type != oracle.OperationCreateNode {
				return plan, errors.New("native node readback requires a single create node per transaction")
			}
			plan.known[tx.Operations[0].NodeID] = processCrashEvidenceClass(i + 1)
		}
	}
	if len(plan.known) == 0 {
		return plan, nil
	}
	var err error
	plan.expected, err = expectedProcessGraphWithConfirmed(f.acknowledged, slices.Concat(f.confirmed, f.unresolved), a.ActorID, payloadBytes)
	return plan, err
}

func (plan processCrashReadbackPlan) routeReport() processCrashReadbackRoute {
	out := processCrashReadbackRoute{Ordinal: plan.ordinal}
	for _, kind := range plan.known {
		out.counts(kind).Expected++
	}
	return out
}

func (r *processCrashReadbackRoute) counts(kind processCrashEvidenceClass) *processCrashNodeMatches {
	switch kind {
	case processCrashAck:
		return &r.Acknowledged
	case processCrashConfirmed:
		return &r.ReceiptConfirmed
	case processCrashUnresolved:
		return &r.UnresolvedTracked
	default:
		return nil
	}
}

func readProcessCrashNodes(ctx context.Context, plan processCrashReadbackPlan, payloadBytes int) processCrashReadbackRoute {
	out := plan.routeReport()
	fail := func(stage string, err error) processCrashReadbackRoute {
		out.Error = fmt.Sprintf("%s (%s)", stage, status.Code(err))
		return out
	}
	ctx, cancel := context.WithTimeout(ctx, processCrashReadbackRouteTimeout)
	defer cancel()
	a := plan.assignment
	cfg := mycel.Config{Addr: a.DaemonAddr, ClientName: "mycel-lab-process-crash-node-readback"}
	dialOpts := append(a.ApplyTLS(&cfg), grpc.WithDisableRetry())
	client, err := mycel.Dial(ctx, cfg, dialOpts...)
	if err != nil {
		return fail("dial", err)
	}
	defer client.Close()
	// No pre-fault token or fallback principal. The original ingress and CA
	// were checked against the actual native allocation before opening a client.
	login, err := client.Login(ctx, a.Username, a.Password)
	if err != nil {
		return fail("login", err)
	}
	if login.GetAccessToken() == "" || login.GetPrincipal().GetPrincipalId() != a.PrincipalID {
		out.Error = "login identity mismatch"
		return out
	}
	client.SetRefreshToken("")
	session, err := client.OpenSession(ctx, a.SpaceID, a.DomainID)
	if err != nil {
		return fail("open graph read session", err)
	}
	defer func() { _ = client.CloseSession(ctx, session) }()
	tx, err := client.BeginReadOnlyTransaction(ctx, session)
	if err != nil {
		return fail("open read-only graph transaction", err)
	}
	defer func() { _ = client.CloseTransaction(ctx, tx) }()
	pageSize := int32(min(32, (2<<20)/max(1024, payloadBytes+1024)))
	return scanProcessCrashNodes(client.AuthContext(ctx), client.Graph, tx, pageSize, plan)
}

func scanProcessCrashNodes(ctx context.Context, graph clientv1.GraphServiceClient, tx string, pageSize int32, plan processCrashReadbackPlan) processCrashReadbackRoute {
	out := plan.routeReport()
	seen, tokens := map[string]bool{}, map[string]bool{}
	type readMarker struct {
		group                 string
		leader, read, applied uint64
	}
	var first readMarker
	for token := ""; ; {
		page, err := graph.ListNodes(ctx, &clientv1.ListNodesRequest{TransactionId: tx, PageSize: pageSize, PageToken: token,
			ReadOptions: &clientv1.ReadOptions{AllowStale: false}})
		if err != nil || ctx.Err() != nil {
			if ctx.Err() != nil {
				err = status.FromContextError(ctx.Err()).Err()
			}
			out.Error = fmt.Sprintf("list graph nodes (%s)", status.Code(err))
			return out
		}
		meta := page.GetReadMetadata()
		if !processStrongRead(meta, 3, 0) {
			out.Error = "missing strong Raft read receipt"
			return out
		}
		marker := readMarker{meta.GetRaftGroupId(), meta.GetLeaderNodeId(), meta.GetReadIndex(), meta.GetAppliedIndex()}
		if token == "" {
			first = marker
		} else if marker != first {
			out.Error = "Raft read receipt changed across pages"
			return out
		}
		nodes := page.GetNodes()
		if len(nodes) > int(pageSize) || len(nodes) > maxProcessRestartOperations-len(seen) {
			out.Error = "node readback exceeded its scan budget"
			return out
		}
		for _, node := range nodes {
			id := node.GetNodeId()
			if id == "" || seen[id] || node.GetDomainId() != plan.assignment.DomainID {
				out.Error = "node readback returned a duplicate, malformed or out-of-scope record"
				return out
			}
			seen[id] = true
			if counts := out.counts(plan.known[id]); counts == nil {
				out.UnexpectedNodes++
			} else if processNodeContentsMatch(node, plan.expected.nodes[id]) {
				counts.Matching++
			} else {
				counts.Mismatching++
			}
		}
		next := page.GetNextPageToken()
		if next == "" {
			break
		}
		if len(nodes) == 0 || len(next) > 8192 || tokens[next] || len(seen) >= maxProcessRestartOperations {
			out.Error = "node readback pagination did not make bounded progress"
			return out
		}
		tokens[next] = true
		token = next
	}
	out.Complete = true
	for _, n := range []*processCrashNodeMatches{&out.Acknowledged, &out.ReceiptConfirmed, &out.UnresolvedTracked} {
		absent := n.Expected - n.Matching - n.Mismatching
		n.Absent = &absent
	}
	return out
}
