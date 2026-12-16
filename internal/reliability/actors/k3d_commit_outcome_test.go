package actors

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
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

type k3dCommitOutcomeFixture struct {
	commonv1.UnimplementedAuthServiceServer
	target                     AmbiguousGraphCommit
	mode                       string
	logins, refreshes, lookups atomic.Int32
}

func (f *k3dCommitOutcomeFixture) Login(ctx context.Context, req *commonv1.LoginRequest) (*commonv1.LoginResponse, error) {
	f.logins.Add(1)
	md, _ := metadata.FromIncomingContext(ctx)
	if req.GetUsername() != "fixture-user" || req.GetPassword() != "fixture-password" || len(md.Get("authorization")) != 0 || f.mode == "login-denied" {
		return nil, status.Error(codes.Unauthenticated, "fixture-private-message")
	}
	p := f.target.principalID
	if f.mode == "wrong-principal" {
		p = "fixture-other-principal"
	}
	refresh := "fixture-independent-refresh"
	return &commonv1.LoginResponse{Principal: &commonv1.AuthPrincipal{PrincipalId: p}, AccessToken: "fixture-fresh-access",
		RefreshToken: &refresh, AccessTokenExpireTime: timestamppb.New(time.Now().Add(20 * time.Second))}, nil
}

func (f *k3dCommitOutcomeFixture) Refresh(context.Context, *commonv1.RefreshRequest) (*commonv1.RefreshResponse, error) {
	f.refreshes.Add(1)
	return nil, status.Error(codes.Unauthenticated, "fixture-private-message")
}

func (f *k3dCommitOutcomeFixture) lookup(ctx context.Context, request *emptypb.Empty) (*emptypb.Empty, error) {
	f.lookups.Add(1)
	md, _ := metadata.FromIncomingContext(ctx)
	auth := md.Get("authorization")
	if len(auth) != 1 || auth[0] != "Bearer fixture-fresh-access" || !bytes.Equal(request.ProtoReflect().GetUnknown(), processCommitOutcomeRequest(f.target).ProtoReflect().GetUnknown()) {
		return nil, status.Error(codes.PermissionDenied, "fixture-private-message")
	}
	if f.mode == "unavailable" {
		return nil, status.Error(codes.Unavailable, "fixture-private-message")
	}
	response := &emptypb.Empty{}
	if f.mode == "unknown" {
		response.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), 1))
		return response, nil
	}
	t := f.target
	if f.mode == "wrong-operation" {
		t.operationID = "fixture-wrong-operation"
	}
	receipt, err := proto.Marshal(&clientv1.TransactionCommit{CommitId: "fixture-commit", CommittedRevision: 8, OperationCount: int32(t.operationCount),
		TransactionId: t.transactionID, OperationId: t.operationID, SpaceId: t.spaceID, DomainId: t.domainID,
		IdempotencyKey: t.idempotencyKey, IdempotencyExpireTime: timestamppb.New(time.Now().Add(time.Minute))})
	if err != nil {
		return nil, status.Error(codes.Internal, "fixture encoding")
	}
	wire := protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), 2)
	response.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(wire, 2, protowire.BytesType), receipt))
	return response, nil
}

func startK3DCommitOutcomeFixture(t *testing.T, listener net.Listener, f *k3dCommitOutcomeFixture) {
	t.Helper()
	srv := grpc.NewServer()
	commonv1.RegisterAuthServiceServer(srv, f)
	// The pinned SDK doesn't define the outer lookup messages. Register only
	// the additive read method; there is no executable write or replay path.
	srv.RegisterService(&grpc.ServiceDesc{ServiceName: "mycel.client.v1.TransactionService", HandlerType: (*interface{})(nil),
		Methods: []grpc.MethodDesc{{MethodName: "GetCommitOutcome", Handler: func(_ any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			request := &emptypb.Empty{}
			if err := dec(request); err != nil {
				return nil, err
			}
			return f.lookup(ctx, request)
		}}}}, f)
	done := make(chan struct{})
	go func() { defer close(done); _ = srv.Serve(listener) }()
	t.Cleanup(func() { srv.Stop(); _ = listener.Close(); <-done })
}

func TestK3DCommitOutcomeUsesOriginalWriterAndManagedRoute(t *testing.T) {
	for _, tc := range []struct {
		mode, want      string
		logins, lookups int32
	}{
		{"committed", "committed", 1, 1},
		{"unknown", "unknown", 1, 1},
		{"wrong-operation", "invalid-response", 1, 1},
		{"unavailable", "rpc-error", 1, 1},
		{"wrong-principal", "identity-mismatch", 1, 0},
		{"login-denied", "rpc-error", 1, 0},
		{"unready-forward", "managed-route-unavailable", 0, 0},
		{"missing-forward", "managed-route-unavailable", 0, 0},
		{"generation-change", "managed-route-changed", 1, 1},
		{"wrong-route", "identity-or-scope-unavailable", 0, 0},
		{"wrong-scope", "identity-or-scope-unavailable", 0, 0},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			target := testProcessCommitOutcomeTarget()
			target.ingressAddr = listener.Addr().String()
			f := &k3dCommitOutcomeFixture{target: target, mode: tc.mode}
			startK3DCommitOutcomeFixture(t, listener, f)
			endpoints := []string{"127.0.0.1:1", target.ingressAddr, "127.0.0.1:2"}
			a := provision.ActorAssignment{ActorID: target.actorID, BehaviorType: "graph-transaction", PrincipalID: target.principalID,
				DaemonAddr: target.ingressAddr, SpaceID: target.spaceID, DomainID: target.domainID, Username: "fixture-user", Password: "fixture-password",
				AccessToken: "fixture-stale-access", RefreshToken: "fixture-workload-refresh", TokenExpires: time.Now().Add(-time.Hour)}
			switch tc.mode {
			case "wrong-route":
				a.DaemonAddr = endpoints[0]
			case "wrong-scope":
				a.DomainID = "fixture-other-domain"
			}
			calls := 0
			generation := func(ordinal int, addr string) uint64 {
				if ordinal != 1 || addr != target.ingressAddr {
					t.Fatal("checked an alternate route")
				}
				calls++
				if tc.mode == "unready-forward" {
					return 0
				}
				if tc.mode == "generation-change" && calls > 1 {
					return 2
				}
				return 1
			}
			if tc.mode == "missing-forward" {
				generation = nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			e := ProcessCommitOutcomeEvidence{JoinNativeBoundaryTrace: true}
			e.Record(target)
			report, ok := e.ProbeK3D(ctx, map[string]provision.ActorAssignment{a.ActorID: a}, endpoints, generation)
			if !ok || len(report.Checks) != 1 || report.Checks[0].Outcome != tc.want || report.Checks[0].BoundaryFingerprint != "" ||
				(report.CommittedMatches == 1) != (tc.want == "committed") || len(report.ConfirmedRefs()) != report.CommittedMatches {
				t.Fatalf("unexpected outcome report: %+v", report)
			}
			if f.logins.Load() != tc.logins || f.lookups.Load() != tc.lookups || f.refreshes.Load() != 0 {
				t.Fatalf("unexpected RPCs: login=%d lookup=%d refresh=%d", f.logins.Load(), f.lookups.Load(), f.refreshes.Load())
			}
			encoded, err := json.Marshal(report)
			if err != nil {
				t.Fatal(err)
			}
			for _, secret := range []string{"fixture-", "test-", "127.0.0.1", "boundaryFingerprint"} {
				if strings.Contains(string(encoded), secret) {
					t.Fatal("outcome artifact included a raw identity, endpoint, credential, or native-only trace field")
				}
			}
		})
	}
}
