package actors

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/oracle"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	mycel "github.com/myceldb/mycel-go-sdk"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/common/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Both branches return the same commit error through the real SDK. Only one
// fixture records an effect. This models response loss, not a Raft stall.
func TestGraphCommitEvidenceDistinguishesIdenticalDeadlineResponses(t *testing.T) {
	for _, tc := range []struct {
		name         string
		recordEffect bool
		want         string
	}{
		{"effect followed by lost response", true, "committed-event-match"},
		{"no verified effect", false, "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := &deadlineEvidenceServer{recordEffect: tc.recordEffect}
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			server := grpc.NewServer()
			commonv1.RegisterAuthServiceServer(server, fixture)
			clientv1.RegisterTransactionServiceServer(server, fixture)
			clientv1.RegisterGraphChangeServiceServer(server, fixture)
			clientv1.RegisterGraphServiceServer(server, fixture)
			done := make(chan struct{})
			go func() { defer close(done); _ = server.Serve(listener) }()
			t.Cleanup(func() { server.Stop(); _ = listener.Close(); <-done })
			assignment := provision.ActorAssignment{
				ActorID: "actor", SpaceID: "space", DomainID: "domain", DaemonAddr: listener.Addr().String(),
				Username: "fixture-user", Password: "fixture-password",
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			c, err := mycel.Dial(ctx, clientConfigForAssignment(assignment, true))
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			recorder := &commitObservingRecorder{}
			actor := &GraphActor{ID: assignment.ActorID, Profile: testGraphProfile(), Recorder: recorder}
			tx := oracle.Transaction{Sequence: 1, Operations: []oracle.Operation{{Type: oracle.OperationCreateNode, NodeID: "node"}}}
			actor.Profile.Retry = RetryProfile{MaxAttempts: 1}
			err = actor.executeGraphTransaction(ctx, c, assignment, "session", tx)
			if !mycel.IsAmbiguousCommitError(err) || recorder.unresolved != 1 || len(recorder.targets) != 1 || fixture.commits.Load() != 1 {
				t.Fatalf("want one ambiguous SDK deadline, got %v", err)
			}
			evidence := &GraphCommitEvidence{}
			evidence.Record(recorder.targets[0])
			r, ok := evidence.Probe(ctx, map[string]provision.ActorAssignment{"actor": assignment}, []string{assignment.DaemonAddr})
			if !ok || len(r.Checks) != 1 || r.Checks[0].Outcome != tc.want || fixture.watches.Load() != 1 ||
				fixture.commits.Load() != 1 || fixture.creates.Load() != 1 || recorder.unresolved != 1 {
				t.Fatalf("probe=%+v, want %s from a read without replay or acknowledgement", r, tc.want)
			}
		})
	}
}

type deadlineEvidenceServer struct {
	commonv1.UnimplementedAuthServiceServer
	clientv1.UnimplementedTransactionServiceServer
	clientv1.UnimplementedGraphChangeServiceServer
	clientv1.UnimplementedGraphServiceServer
	recordEffect              bool
	published                 atomic.Bool
	commits, creates, watches atomic.Int32
}

func (s *deadlineEvidenceServer) Login(_ context.Context, r *commonv1.LoginRequest) (*commonv1.LoginResponse, error) {
	if r.GetUsername() != "fixture-user" || r.GetPassword() != "fixture-password" {
		return nil, status.Error(codes.PermissionDenied, "wrong actor")
	}
	return &commonv1.LoginResponse{AccessToken: "fixture-token"}, nil
}

func (s *deadlineEvidenceServer) BeginTransaction(context.Context, *clientv1.BeginTransactionRequest) (*clientv1.BeginTransactionResponse, error) {
	return &clientv1.BeginTransactionResponse{Transaction: &clientv1.GraphTransaction{TransactionId: "tx", OperationId: "op"}}, nil
}

func (s *deadlineEvidenceServer) CreateNode(context.Context, *clientv1.CreateNodeRequest) (*clientv1.CreateNodeResponse, error) {
	s.creates.Add(1)
	return &clientv1.CreateNodeResponse{Node: &clientv1.Node{NodeId: "node"}}, nil
}

func (s *deadlineEvidenceServer) CommitTransaction(_ context.Context, r *clientv1.CommitTransactionRequest) (*clientv1.CommitTransactionResponse, error) {
	if r.GetSpaceId() != "space" || r.GetDomainId() != "domain" || r.GetTransactionId() != "tx" || r.GetIdempotencyKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "wrong commit scope")
	}
	s.commits.Add(1)
	s.published.Store(s.recordEffect)
	return nil, status.Error(codes.DeadlineExceeded, "commit response unavailable")
}

func (s *deadlineEvidenceServer) CloseTransaction(context.Context, *clientv1.CloseTransactionRequest) (*clientv1.CloseTransactionResponse, error) {
	return &clientv1.CloseTransactionResponse{}, nil
}

func (s *deadlineEvidenceServer) WatchGraphChanges(r *clientv1.WatchGraphChangesRequest, stream grpc.ServerStreamingServer[clientv1.WatchGraphChangesResponse]) error {
	values := metadata.ValueFromIncomingContext(stream.Context(), "authorization")
	if len(values) != 1 || values[0] != "Bearer fixture-token" || r.GetSpaceId() != "space" || r.GetDomainId() != "domain" ||
		r.AfterRevision == nil || r.GetAfterRevision() != 0 || !r.GetProjection().GetIncludeOrigin() {
		return status.Error(codes.PermissionDenied, "probe did not use the original scope and actor")
	}
	s.watches.Add(1)
	if !s.published.Load() {
		return nil
	}
	return stream.Send(&clientv1.WatchGraphChangesResponse{Message: &clientv1.WatchGraphChangesResponse_Event{Event: &clientv1.GraphChangeEvent{
		SpaceId: "space", DomainId: "domain", TransactionId: "tx", Origin: &clientv1.GraphChangeOrigin{OperationId: "op"}, Revision: 7,
	}}})
}
