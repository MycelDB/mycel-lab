package actors

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/common/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func outcomeFixture() AmbiguousGraphCommit {
	return AmbiguousGraphCommit{actorID: "private-actor", principalID: "private-principal", ingressAddr: "private-ingress",
		spaceID: "private-space", domainID: "private-domain", transactionID: "private-tx", idempotencyKey: "private-key", operationID: "private-op",
		commitMS: 170, budgetAtCommitMS: 29_000}
}

func outcomeReceipt(target AmbiguousGraphCommit) *clientv1.TransactionCommit {
	return &clientv1.TransactionCommit{CommitId: "private-commit", CommittedRevision: 1, OperationCount: 6,
		SpaceId: target.spaceID, DomainId: target.domainID, TransactionId: target.transactionID, IdempotencyKey: target.idempotencyKey,
		OperationId: target.operationID, IdempotencyExpireTime: timestamppb.New(time.Unix(2_000_000_000, 0))}
}

func outcomeReply(t *testing.T, statusValue uint64, receipt *clientv1.TransactionCommit) []byte {
	t.Helper()
	wire := protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), statusValue)
	if receipt != nil {
		body, err := proto.Marshal(receipt)
		if err != nil {
			t.Fatal(err)
		}
		wire = protowire.AppendBytes(protowire.AppendTag(wire, 2, protowire.BytesType), body)
	}
	return wire
}

func TestCommitOutcomeWireRequiresExactReceipt(t *testing.T) {
	target := outcomeFixture()
	// The new request's first four fields match the pinned SDK commit request
	// wire prefix. This checks that the shim supplies the original values.
	var request clientv1.CommitTransactionRequest
	if err := proto.Unmarshal(commitOutcomeRequest(target).ProtoReflect().GetUnknown(), &request); err != nil ||
		!proto.Equal(&request, &clientv1.CommitTransactionRequest{TransactionId: target.transactionID, IdempotencyKey: target.idempotencyKey, SpaceId: target.spaceID, DomainId: target.domainID}) {
		t.Fatalf("request identity or scope did not round-trip: %v", err)
	}
	receipt := outcomeReceipt(target)
	committed := outcomeReply(t, 2, receipt)
	unknown := outcomeReply(t, 1, nil)
	cases := map[string]struct {
		wire []byte
		want string
	}{
		"exact committed":        {committed, outcomeCommitted},
		"positive revision":      {outcomeReply(t, 2, &clientv1.TransactionCommit{}), outcomeInvalid},
		"clean unknown":          {unknown, outcomeUnknown},
		"missing status":         {nil, outcomeInvalid},
		"future status":          {outcomeReply(t, 3, nil), outcomeInvalid},
		"committed without body": {outcomeReply(t, 2, nil), outcomeInvalid},
		"unknown with body":      {outcomeReply(t, 1, receipt), outcomeInvalid},
		"duplicate status":       {append(append([]byte(nil), unknown...), committed...), outcomeInvalid},
		"duplicate receipt":      {append(append([]byte(nil), committed...), committed[2:]...), outcomeInvalid},
		"truncated receipt":      {committed[:len(committed)-1], outcomeInvalid},
		"future field":           {append(append([]byte(nil), committed...), 0x18, 0x01), outcomeCommitted},
	}
	for field, mutate := range map[string]func(*clientv1.TransactionCommit){
		"wrong tx":        func(c *clientv1.TransactionCommit) { c.TransactionId = "other" },
		"wrong key":       func(c *clientv1.TransactionCommit) { c.IdempotencyKey = "other" },
		"wrong space":     func(c *clientv1.TransactionCommit) { c.SpaceId = "other" },
		"wrong domain":    func(c *clientv1.TransactionCommit) { c.DomainId = "other" },
		"wrong operation": func(c *clientv1.TransactionCommit) { c.OperationId = "other" },
		"missing expiry":  func(c *clientv1.TransactionCommit) { c.IdempotencyExpireTime = nil },
	} {
		changed := proto.CloneOf(receipt)
		mutate(changed)
		cases[field] = struct {
			wire []byte
			want string
		}{outcomeReply(t, 2, changed), outcomeInvalid}
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := decodeCommitOutcome(target, tc.wire); got != tc.want {
				t.Fatalf("outcome = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestCommitOutcomeCollectorOnlyReadsDistinctPeersAndSanitizesEvidence(t *testing.T) {
	target := outcomeFixture()
	queue := &GraphCommitOutcomeEvidence{}
	for range maxGraphCommitTargets + 2 {
		queue.Record(target)
	}
	scopes := map[string]provision.ActorAssignment{target.actorID: {
		PrincipalID: target.principalID, SpaceID: target.spaceID, DomainID: target.domainID, DaemonAddr: target.ingressAddr,
		Username: "private-user", Password: "private-pass", AccessToken: "private-token",
	}}
	var calls []string
	report, present := queue.probe(context.Background(), scopes, []string{target.ingressAddr, "private-peer-1", target.ingressAddr, "private-peer-1", "private-peer-2", "private-peer-3"},
		func(ctx context.Context, assignment provision.ActorAssignment, original AmbiguousGraphCommit) commitOutcomeAttempt {
			if original != target || assignment.PrincipalID != target.principalID || assignment.Username != "private-user" || assignment.Password != "private-pass" {
				t.Fatal("the actor identity or request scope changed")
			}
			if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > graphCommitEndpointTimeout {
				t.Fatal("missing endpoint deadline")
			}
			calls = append(calls, assignment.DaemonAddr)
			if assignment.DaemonAddr == "private-peer-1" {
				return commitOutcomeRPCError("lookup", status.Error(codes.Unavailable, "private-error"))
			}
			return commitOutcomeAttempt{Stage: "lookup", Outcome: outcomeCommitted, GRPCCode: "OK"}
		})
	if !present || report.Status != "observed" || len(report.Checks) != maxGraphCommitTargets || report.Omitted != 2 || report.Committed != maxGraphCommitTargets {
		t.Fatalf("bounded report: %+v", report)
	}
	for i := 0; i < maxGraphCommitTargets; i++ {
		if !reflect.DeepEqual(calls[i*2:i*2+2], []string{"private-peer-1", "private-peer-2"}) {
			t.Fatalf("endpoint order = %v", calls)
		}
	}
	raw, err := json.Marshal(report)
	if err != nil || strings.Contains(string(raw), "private-") || !strings.Contains(string(raw), `"grpcCode":"Unavailable"`) {
		t.Fatalf("report leaks identities or loses error classification: %s (%v)", raw, err)
	}
	if _, ok := queue.Probe(context.Background(), nil, nil); ok {
		t.Fatal("the target queue was not sealed")
	}
	if report, ok := (&GraphCommitOutcomeEvidence{}).Probe(context.Background(), nil, nil); !ok || report.Status != "not-observed" || report.Committed != 0 {
		t.Fatalf("absence of ambiguous commits was not reported accurately: %+v", report)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	queue = &GraphCommitOutcomeEvidence{}
	queue.Record(target)
	report, _ = queue.probe(ctx, scopes, []string{target.ingressAddr, "private-peer-1"}, func(context.Context, provision.ActorAssignment, AmbiguousGraphCommit) commitOutcomeAttempt {
		t.Fatal("canceled probe started a peer read")
		return commitOutcomeAttempt{}
	})
	if check := report.Checks[0]; check.Outcome != outcomeSkipped || check.Reason != "probe-context-ended" {
		t.Fatalf("canceled probe = %+v", check)
	}
}

type outcomeFixtureAuth struct {
	commonv1.UnimplementedAuthServiceServer
	principal string
}

func (s outcomeFixtureAuth) Login(_ context.Context, req *commonv1.LoginRequest) (*commonv1.LoginResponse, error) {
	if req.GetUsername() != "fixture-user" || req.GetPassword() != "fixture-password" {
		return nil, status.Error(codes.Unauthenticated, "wrong fixture credential")
	}
	return &commonv1.LoginResponse{AccessToken: "fixture-peer-token", Principal: &commonv1.AuthPrincipal{PrincipalId: s.principal}}, nil
}

// Use real SDK dial/login, authentication interceptors and transport, but no
// live daemon or graph mutation. The fixture registers only the read method.
func TestCommitOutcomeRPCUsesOriginalPrincipalAndReadOnlyMethod(t *testing.T) {
	target := outcomeFixture()
	for _, tc := range []struct {
		name, principal, wantOutcome, wantCode string
		wire                                   []byte
		err                                    error
		wantCalls                              int32
	}{
		{"committed", target.principalID, outcomeCommitted, "OK", outcomeReply(t, 2, outcomeReceipt(target)), nil, 1},
		{"unknown", target.principalID, outcomeUnknown, "OK", outcomeReply(t, 1, nil), nil, 1},
		{"unimplemented", target.principalID, outcomeRPCError, "Unimplemented", nil, status.Error(codes.Unimplemented, "fixture details"), 1},
		{"permission denied", target.principalID, outcomeRPCError, "PermissionDenied", nil, status.Error(codes.PermissionDenied, "fixture details"), 1},
		{"deadline", target.principalID, outcomeRPCError, "DeadlineExceeded", nil, status.Error(codes.DeadlineExceeded, "fixture details"), 1},
		{"oversized", target.principalID, outcomeRPCError, "ResourceExhausted", protowire.AppendBytes(protowire.AppendTag(nil, 3, protowire.BytesType), make([]byte, maxCommitOutcomeBytes)), nil, 1},
		{"different principal", "not-original", outcomeInvalid, "", nil, nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			server := grpc.NewServer()
			commonv1.RegisterAuthServiceServer(server, outcomeFixtureAuth{principal: tc.principal})
			server.RegisterService(&grpc.ServiceDesc{ServiceName: "mycel.client.v1.TransactionService", HandlerType: (*interface{})(nil), Methods: []grpc.MethodDesc{{
				MethodName: "GetCommitOutcome",
				Handler: func(_ any, ctx context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
					calls.Add(1)
					if !reflect.DeepEqual(metadata.ValueFromIncomingContext(ctx, "authorization"), []string{"Bearer fixture-peer-token"}) {
						return nil, status.Error(codes.Unauthenticated, "must use peer session")
					}
					req := &clientv1.CommitTransactionRequest{}
					if err := decode(req); err != nil || req.GetSpaceId() != target.spaceID || req.GetDomainId() != target.domainID ||
						req.GetIdempotencyKey() != target.idempotencyKey || req.GetTransactionId() != target.transactionID {
						return nil, status.Error(codes.InvalidArgument, "must use original request scope")
					}
					if tc.err != nil {
						return nil, tc.err
					}
					reply := &emptypb.Empty{}
					reply.ProtoReflect().SetUnknown(tc.wire)
					return reply, nil
				},
			}}}, server)
			done := make(chan error, 1)
			go func() { done <- server.Serve(listener) }()
			t.Cleanup(func() {
				server.Stop()
				if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
					t.Error(err)
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), graphCommitEndpointTimeout)
			defer cancel()
			attempt := readCommitOutcome(ctx, provision.ActorAssignment{DaemonAddr: listener.Addr().String(), Username: "fixture-user", Password: "fixture-password", AccessToken: "must-not-use-ingress-token"}, target)
			if attempt.Outcome != tc.wantOutcome || attempt.GRPCCode != tc.wantCode || calls.Load() != tc.wantCalls {
				t.Fatalf("attempt %+v, calls=%d", attempt, calls.Load())
			}
		})
	}
}
