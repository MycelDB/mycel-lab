package actors

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"slices"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	mycel "github.com/myceldb/mycel-go-sdk"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	ProcessCommitOutcomeLimit        = 32
	ProcessCommitOutcomeLookupBudget = ProcessCommitOutcomeLimit * processCommitOutcomeTimeout
	processCommitOutcomeMethod       = "/mycel.client.v1.TransactionService/GetCommitOutcome"
	processCommitOutcomeTimeout      = 4 * time.Second
	processCommitOutcomeMaxBytes     = 8 * 1024
)

// ProcessCommitOutcomeEvidence queries the original identity without replaying
// the write. Native callers require pinned TLS; k3d callers require proof of a
// managed pod forward. Only matching receipts contribute to reconciliation.
type ProcessCommitOutcomeEvidence struct {
	JoinNativeBoundaryTrace bool
	queue                   GraphCommitEvidence
}

func (e *ProcessCommitOutcomeEvidence) Record(target AmbiguousGraphCommit) {
	e.queue.record(target, ProcessCommitOutcomeLimit)
}

type ProcessCommitOutcomeReport struct {
	SchemaVersion    int                         `json:"schemaVersion"`
	Omitted          int                         `json:"omitted"`
	CommittedMatches int                         `json:"committedMatches"`
	LookupLimit      int                         `json:"lookupLimit"`
	Checks           []processCommitOutcomeCheck `json:"checks"`
	confirmed        []ProcessCommitRef          // in-memory only
}

// ProcessCommitRef binds a receipt to the exact recorded attempt, not to a
// count delta. Its raw identity is never serialized.
type ProcessCommitRef struct {
	actor, transaction, key string
	sequence                int64
	operations              int
}

func (r ProcessCommitOutcomeReport) ConfirmedRefs() []ProcessCommitRef {
	return slices.Clone(r.confirmed)
}

func ProcessCommitRefFromEvent(event ActorEvent) (ProcessCommitRef, bool) {
	tx, _ := event.Payload["transactionId"].(string)
	key, _ := event.Payload["idempotencyKey"].(string)
	ref := ProcessCommitRef{event.ActorID, tx, key, event.Sequence, len(event.Transaction.Operations)}
	return ref, event.Type == "graph-transaction-commit-unresolved" && !event.Transaction.Acknowledged &&
		event.Transaction.ActorID == event.ActorID && event.Transaction.Sequence == event.Sequence && ref.valid()
}

func (r ProcessCommitRef) valid() bool {
	return r.actor != "" && r.transaction != "" && r.key != "" && r.sequence > 0 && r.operations > 0
}

type processCommitOutcomeCheck struct {
	Route               *int   `json:"route,omitempty"`
	Stage               string `json:"stage"`
	Outcome             string `json:"outcome"`
	Code                string `json:"grpcCode,omitempty"`
	BoundaryFingerprint string `json:"boundaryFingerprint,omitempty"`
}

func (e *ProcessCommitOutcomeEvidence) Probe(ctx context.Context, scopes map[string]provision.ActorAssignment, endpoints []string) (ProcessCommitOutcomeReport, bool) {
	return e.probe(ctx, scopes, endpoints, readProcessCommitOutcome)
}

// ProbeK3D is only for the opt-in k3d crash runner. generation identifies the
// ready managed forward on the original route, or returns zero if it cannot
// prove that binding. A forward change during a lookup invalidates its result.
func (e *ProcessCommitOutcomeEvidence) ProbeK3D(ctx context.Context, scopes map[string]provision.ActorAssignment, endpoints []string,
	generation func(ordinal int, addr string) uint64,
) (ProcessCommitOutcomeReport, bool) {
	if generation == nil {
		generation = func(int, string) uint64 { return 0 }
	}
	return e.probeWithManagedRoute(ctx, scopes, endpoints, func(ctx context.Context, a provision.ActorAssignment, target AmbiguousGraphCommit) processCommitOutcomeCheck {
		return readCrashCommitOutcome(ctx, a, target, "mycel-lab-k3d-commit-outcome", grpc.WithNoProxy())
	}, generation)
}

func (e *ProcessCommitOutcomeEvidence) probe(ctx context.Context, scopes map[string]provision.ActorAssignment, endpoints []string,
	read func(context.Context, provision.ActorAssignment, AmbiguousGraphCommit) processCommitOutcomeCheck,
) (ProcessCommitOutcomeReport, bool) {
	return e.probeWithManagedRoute(ctx, scopes, endpoints, read, nil)
}

func (e *ProcessCommitOutcomeEvidence) probeWithManagedRoute(ctx context.Context, scopes map[string]provision.ActorAssignment, endpoints []string,
	read func(context.Context, provision.ActorAssignment, AmbiguousGraphCommit) processCommitOutcomeCheck, generation func(int, string) uint64,
) (ProcessCommitOutcomeReport, bool) {
	targets, omitted, drained := e.queue.drain()
	if !drained {
		return ProcessCommitOutcomeReport{}, false
	}
	report := ProcessCommitOutcomeReport{SchemaVersion: 1, Omitted: omitted, LookupLimit: ProcessCommitOutcomeLimit, Checks: make([]processCommitOutcomeCheck, 0, len(targets))}
	for _, target := range targets {
		ref := ProcessCommitRef{target.actorID, target.transactionID, target.idempotencyKey, target.sequence, target.operationCount}
		assignment, ok := scopes[target.actorID]
		ordinal := slices.Index(endpoints, target.ingressAddr)
		host, _, addrErr := net.SplitHostPort(target.ingressAddr)
		if !ok || ordinal < 0 || addrErr != nil || !net.ParseIP(host).IsLoopback() ||
			(generation == nil && assignment.TLSCAFile == "") || (generation != nil && assignment.BehaviorType != "graph-transaction") ||
			assignment.ActorID != target.actorID || assignment.DaemonAddr != target.ingressAddr ||
			assignment.PrincipalID == "" || assignment.PrincipalID != target.principalID ||
			assignment.SpaceID != target.spaceID || assignment.DomainID != target.domainID ||
			!ref.valid() || target.spaceID == "" || target.domainID == "" ||
			!assignmentCanReauthenticate(assignment) {
			report.Checks = append(report.Checks, processCommitOutcomeCheck{Stage: "binding", Outcome: "identity-or-scope-unavailable"})
			continue
		}
		if ctx.Err() != nil {
			report.Checks = append(report.Checks, processCommitOutcomeCheck{Route: &ordinal, Stage: "lookup", Outcome: "not-queried", Code: status.FromContextError(ctx.Err()).Code().String()})
			continue
		}
		var before uint64
		if generation != nil {
			before = generation(ordinal, target.ingressAddr)
			if before == 0 {
				report.Checks = append(report.Checks, processCommitOutcomeCheck{Route: &ordinal, Stage: "binding", Outcome: "managed-route-unavailable"})
				continue
			}
		}
		attemptCtx, cancel := context.WithTimeout(ctx, processCommitOutcomeTimeout)
		check := read(attemptCtx, assignment, target)
		if err := attemptCtx.Err(); err != nil {
			check = processCommitOutcomeCheck{Stage: "lookup", Outcome: "rpc-error", Code: status.FromContextError(err).Code().String()}
		}
		cancel()
		if generation != nil && generation(ordinal, target.ingressAddr) != before {
			check = processCommitOutcomeCheck{Stage: "binding", Outcome: "managed-route-changed"}
		}
		check.Route = &ordinal
		if generation == nil && e.JoinNativeBoundaryTrace {
			check.BoundaryFingerprint = nativeCommitBoundaryFingerprint(target)
		}
		if check.Stage == "lookup" && check.Outcome == "committed" && check.Code == codes.OK.String() {
			report.CommittedMatches++
			report.confirmed = append(report.confirmed, ref)
		}
		report.Checks = append(report.Checks, check)
	}
	return report, true
}

// Correlate only in an explicitly enabled native trace; never serialize the
// original request tuple. Keep this encoding in sync with the Mac overlay.
func nativeCommitBoundaryFingerprint(target AmbiguousGraphCommit) string {
	sum := sha256.Sum256([]byte("mycel-lab-commit-boundary-v1\x00" + target.transactionID + "\x00" + target.idempotencyKey + "\x00" + target.spaceID + "\x00" + target.domainID))
	return hex.EncodeToString(sum[:])
}

func readProcessCommitOutcome(ctx context.Context, assignment provision.ActorAssignment, target AmbiguousGraphCommit) processCommitOutcomeCheck {
	return readCrashCommitOutcome(ctx, assignment, target, "mycel-lab-process-commit-outcome")
}

func readCrashCommitOutcome(ctx context.Context, assignment provision.ActorAssignment, target AmbiguousGraphCommit,
	clientName string, dialOptions ...grpc.DialOption,
) processCommitOutcomeCheck {
	rpcError := func(stage string, err error) processCommitOutcomeCheck {
		code := status.Code(err)
		if ctx.Err() != nil {
			code = status.FromContextError(ctx.Err()).Code()
		}
		return processCommitOutcomeCheck{Stage: stage, Outcome: "rpc-error", Code: code.String()}
	}
	cfg := mycel.Config{Addr: assignment.DaemonAddr, ClientName: clientName}
	options := append(assignment.ApplyTLS(&cfg), grpc.WithDisableRetry())
	options = append(options, dialOptions...)
	client, err := mycel.Dial(ctx, cfg, options...)
	if err != nil {
		return rpcError("dial", err)
	}
	defer client.Close()
	// No pre-fault access/refresh token, no admin principal, and no other route.
	login, err := client.Login(ctx, assignment.Username, assignment.Password)
	if err != nil {
		return rpcError("login", err)
	}
	if login.GetAccessToken() == "" || login.GetPrincipal().GetPrincipalId() != target.principalID {
		return processCommitOutcomeCheck{Stage: "login", Outcome: "identity-mismatch"}
	}
	client.SetRefreshToken("")
	callCtx, cancel := client.AuthCallContext(ctx)
	defer cancel()
	response := &emptypb.Empty{}
	if err := client.Conn.Invoke(callCtx, processCommitOutcomeMethod, processCommitOutcomeRequest(target), response, grpc.MaxCallRecvMsgSize(processCommitOutcomeMaxBytes)); err != nil {
		return rpcError("lookup", err)
	}
	return processCommitOutcomeCheck{Stage: "lookup", Outcome: decodeProcessCommitOutcome(target, response.ProtoReflect().GetUnknown()), Code: codes.OK.String()}
}

// Wire bridge for the additive Mycel API v0.26.1 outcome contract. The pinned
// v0.25.0 SDK has TransactionCommit but not the outer lookup messages.
func processCommitOutcomeRequest(target AmbiguousGraphCommit) *emptypb.Empty {
	var fields []byte
	for index, value := range []string{target.transactionID, target.idempotencyKey, target.spaceID, target.domainID} {
		fields = protowire.AppendTag(fields, protowire.Number(index+1), protowire.BytesType)
		fields = protowire.AppendString(fields, value)
	}
	request := &emptypb.Empty{}
	request.ProtoReflect().SetUnknown(fields)
	return request
}

func decodeProcessCommitOutcome(target AmbiguousGraphCommit, wire []byte) string {
	const (
		wireUnknown   = 1
		wireCommitted = 2
		invalid       = "invalid-response"
	)
	var outcome uint64
	var statusSeen bool
	var receipt *clientv1.TransactionCommit
	for len(wire) > 0 {
		num, kind, n := protowire.ConsumeTag(wire)
		if n < 0 {
			return invalid
		}
		wire = wire[n:]
		switch num {
		case 1:
			if statusSeen || kind != protowire.VarintType {
				return invalid
			}
			statusSeen = true
			outcome, n = protowire.ConsumeVarint(wire)
		case 2:
			if receipt != nil || kind != protowire.BytesType {
				return invalid
			}
			var raw []byte
			raw, n = protowire.ConsumeBytes(wire)
			receipt = &clientv1.TransactionCommit{}
			if n < 0 || proto.Unmarshal(raw, receipt) != nil {
				return invalid
			}
		default:
			n = protowire.ConsumeFieldValue(num, kind, wire)
		}
		if n < 0 {
			return invalid
		}
		wire = wire[n:]
	}
	if outcome == wireUnknown && receipt == nil {
		return "unknown"
	}
	if outcome != wireCommitted || receipt.GetCommitId() == "" || receipt.GetCommittedRevision() <= 0 ||
		int(receipt.GetOperationCount()) != target.operationCount || receipt.GetTransactionId() != target.transactionID ||
		receipt.GetIdempotencyKey() != target.idempotencyKey || receipt.GetSpaceId() != target.spaceID || receipt.GetDomainId() != target.domainID ||
		(target.operationID != "" && receipt.GetOperationId() != target.operationID) || !receipt.GetIdempotencyExpireTime().IsValid() {
		return invalid
	}
	return "committed"
}
