package actors

import (
	"context"
	"errors"
	"slices"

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
	commitOutcomeMethod       = "/mycel.client.v1.TransactionService/GetCommitOutcome"
	maxCommitOutcomePeerReads = 2
	maxCommitOutcomeBytes     = 8 * 1024

	outcomeCommitted = "committed"
	outcomeUnknown   = "unknown"
	outcomeRPCError  = "rpc-error"
	outcomeInvalid   = "invalid-response"
	outcomeSkipped   = "not-queried"
)

// GraphCommitOutcomeEvidence is an opt-in queue, independent of the existing
// change-stream evidence. Keys and identities never enter the output report.
type GraphCommitOutcomeEvidence struct{ queue GraphCommitEvidence }

func (e *GraphCommitOutcomeEvidence) Record(target AmbiguousGraphCommit) {
	if e != nil {
		e.queue.record(target)
	}
}

type GraphCommitOutcomeReport struct {
	SchemaVersion int                  `json:"schemaVersion"`
	Status        string               `json:"status"`
	Omitted       int                  `json:"omitted"`
	Committed     int                  `json:"committedMatches"`
	Checks        []commitOutcomeCheck `json:"checks"`
}

type commitOutcomeCheck struct {
	Outcome          string                 `json:"outcome"`
	Reason           string                 `json:"reason,omitempty"`
	CommitMS         int64                  `json:"commitMs"`
	BudgetAtCommitMS int64                  `json:"budgetAtCommitMs"`
	Attempts         []commitOutcomeAttempt `json:"attempts,omitempty"`
}

type commitOutcomeAttempt struct {
	Stage    string `json:"stage"`
	Outcome  string `json:"outcome"`
	GRPCCode string `json:"grpcCode,omitempty"`
}

func (e *GraphCommitOutcomeEvidence) Probe(ctx context.Context, scopes map[string]provision.ActorAssignment, endpoints []string) (GraphCommitOutcomeReport, bool) {
	return e.probe(ctx, scopes, endpoints, readCommitOutcome)
}

func (e *GraphCommitOutcomeEvidence) probe(ctx context.Context, scopes map[string]provision.ActorAssignment, endpoints []string,
	read func(context.Context, provision.ActorAssignment, AmbiguousGraphCommit) commitOutcomeAttempt,
) (GraphCommitOutcomeReport, bool) {
	if e == nil {
		return GraphCommitOutcomeReport{}, false
	}
	targets, omitted, drained := e.queue.drain()
	if !drained {
		return GraphCommitOutcomeReport{}, false
	}
	report := GraphCommitOutcomeReport{SchemaVersion: 1, Status: "not-observed", Omitted: omitted, Checks: make([]commitOutcomeCheck, 0, len(targets))}
	for _, target := range targets {
		report.Status = "observed"
		check := commitOutcomeCheck{Outcome: outcomeSkipped, CommitMS: target.commitMS, BudgetAtCommitMS: target.budgetAtCommitMS}
		assignment, ok := scopes[target.actorID]
		origin := slices.Index(endpoints, target.ingressAddr)
		if !ok || origin < 0 || target.ingressAddr == "" || target.ingressAddr != assignment.DaemonAddr ||
			target.principalID == "" || assignment.PrincipalID != target.principalID || target.spaceID == "" || assignment.SpaceID != target.spaceID ||
			target.domainID == "" || assignment.DomainID != target.domainID || target.transactionID == "" || target.idempotencyKey == "" ||
			assignment.Username == "" || assignment.Password == "" {
			check.Reason = "identity-or-scope-unavailable"
		} else {
			seen := map[string]bool{target.ingressAddr: true}
			for offset := 1; offset < len(endpoints) && len(check.Attempts) < maxCommitOutcomePeerReads; offset++ {
				if ctx.Err() != nil {
					break
				}
				addr := endpoints[(origin+offset)%len(endpoints)]
				if addr == "" || seen[addr] {
					continue
				}
				seen[addr] = true
				assignment.DaemonAddr = addr
				attemptCtx, cancel := context.WithTimeout(ctx, graphCommitEndpointTimeout)
				attempt := read(attemptCtx, assignment, target)
				cancel()
				check.Attempts = append(check.Attempts, attempt)
				if attempt.Outcome == outcomeCommitted {
					check.Outcome = outcomeCommitted
					report.Committed++
					break
				}
				// A successful UNKNOWN or a protocol error is not erased by a
				// later dial error. Preserve every attempt separately.
				if check.Outcome == outcomeSkipped || attempt.Outcome == outcomeInvalid || (check.Outcome == outcomeRPCError && attempt.Outcome == outcomeUnknown) {
					check.Outcome = attempt.Outcome
				}
			}
			if len(check.Attempts) == 0 {
				if ctx.Err() != nil {
					check.Reason = "probe-context-ended"
				} else {
					check.Reason = "no-distinct-peer"
				}
			}
		}
		report.Checks = append(report.Checks, check)
	}
	return report, true
}

func readCommitOutcome(ctx context.Context, assignment provision.ActorAssignment, target AmbiguousGraphCommit) commitOutcomeAttempt {
	// Login on the peer with the original actor's credentials. Never send an
	// ingress-issued token to a different peer or substitute an admin login.
	cfg := clientConfigForAssignment(assignment, true)
	cfg.Username, cfg.Password = "", ""
	client, err := mycel.Dial(ctx, cfg, grpc.WithDisableRetry())
	if err != nil {
		return commitOutcomeRPCError("dial", err)
	}
	defer client.Close()
	login, err := client.Login(ctx, assignment.Username, assignment.Password)
	if err != nil {
		return commitOutcomeRPCError("login", err)
	}
	if login.GetAccessToken() == "" || login.GetPrincipal().GetPrincipalId() != target.principalID {
		return commitOutcomeAttempt{Stage: "login", Outcome: outcomeInvalid}
	}
	client.SetRefreshToken("")
	callCtx, cancel := client.AuthCallContext(ctx)
	defer cancel()
	response := &emptypb.Empty{}
	if err := client.Conn.Invoke(callCtx, commitOutcomeMethod, commitOutcomeRequest(target), response, grpc.MaxCallRecvMsgSize(maxCommitOutcomeBytes)); err != nil {
		return commitOutcomeRPCError("lookup", err)
	}
	return commitOutcomeAttempt{Stage: "lookup", Outcome: decodeCommitOutcome(target, response.ProtoReflect().GetUnknown()), GRPCCode: codes.OK.String()}
}

func commitOutcomeRPCError(stage string, err error) commitOutcomeAttempt {
	code := status.Code(err)
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		code = status.FromContextError(err).Code()
	}
	if code < codes.Canceled || code > codes.Unauthenticated {
		code = codes.Unknown
	}
	return commitOutcomeAttempt{Stage: stage, Outcome: outcomeRPCError, GRPCCode: code.String()}
}

// Wire shim for the additive contract in mycel-api#81. The pinned SDK does
// not define the outer messages yet. Use the SDK's generated TransactionCommit
// for the receipt and remove this shim when upgrading to bindings for #81.
func commitOutcomeRequest(target AmbiguousGraphCommit) *emptypb.Empty {
	var fields []byte
	for i, value := range []string{target.transactionID, target.idempotencyKey, target.spaceID, target.domainID} {
		fields = protowire.AppendTag(fields, protowire.Number(i+1), protowire.BytesType)
		fields = protowire.AppendString(fields, value)
	}
	request := &emptypb.Empty{}
	request.ProtoReflect().SetUnknown(fields)
	return request
}

func decodeCommitOutcome(target AmbiguousGraphCommit, wire []byte) string {
	const (
		wireUnknown   = 1 // COMMIT_OUTCOME_STATUS_UNKNOWN
		wireCommitted = 2 // COMMIT_OUTCOME_STATUS_COMMITTED
	)
	var result uint64
	var statusSeen bool
	var commit *clientv1.TransactionCommit
	for len(wire) > 0 {
		num, kind, n := protowire.ConsumeTag(wire)
		if n < 0 {
			return outcomeInvalid
		}
		wire = wire[n:]
		switch num {
		case 1:
			if statusSeen || kind != protowire.VarintType {
				return outcomeInvalid
			}
			statusSeen = true
			result, n = protowire.ConsumeVarint(wire)
		case 2:
			if commit != nil || kind != protowire.BytesType {
				return outcomeInvalid
			}
			var raw []byte
			raw, n = protowire.ConsumeBytes(wire)
			commit = &clientv1.TransactionCommit{}
			if n < 0 || proto.Unmarshal(raw, commit) != nil {
				return outcomeInvalid
			}
		default:
			n = protowire.ConsumeFieldValue(num, kind, wire)
		}
		if n < 0 {
			return outcomeInvalid
		}
		wire = wire[n:]
	}
	if result == wireUnknown && commit == nil {
		return outcomeUnknown
	}
	if result != wireCommitted || commit.GetCommitId() == "" || commit.GetCommittedRevision() <= 0 || commit.GetOperationCount() <= 0 ||
		commit.GetTransactionId() != target.transactionID || commit.GetIdempotencyKey() != target.idempotencyKey ||
		commit.GetSpaceId() != target.spaceID || commit.GetDomainId() != target.domainID ||
		(target.operationID != "" && commit.GetOperationId() != target.operationID) || !commit.GetIdempotencyExpireTime().IsValid() {
		return outcomeInvalid
	}
	return outcomeCommitted
}
