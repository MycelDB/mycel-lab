package events

import (
	"context"
	"encoding/json"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	mycel "github.com/myceldb/mycel-go-sdk"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type endpointProbeSpaceServer struct {
	clientv1.UnimplementedSpaceServiceServer
}

func (endpointProbeSpaceServer) GetSpace(_ context.Context, req *clientv1.GetSpaceRequest) (*clientv1.GetSpaceResponse, error) {
	return &clientv1.GetSpaceResponse{Space: &clientv1.Space{SpaceId: req.GetSpaceId(), Name: "probe"}}, nil
}

func TestProbeExternalGraphEndpointUsesSameExternalGRPCPath(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	authorization := make(chan string, 1)
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		select {
		case authorization <- strings.Join(md.Get("authorization"), ","):
		default:
		}
		return handler(ctx, req)
	}))
	clientv1.RegisterSpaceServiceServer(server, endpointProbeSpaceServer{})
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = server.Serve(listener)
	}()
	defer func() {
		server.Stop()
		<-serveDone
	}()
	resources := &provision.ScenarioResources{Assignments: []provision.ActorAssignment{{ActorID: "writer-0", DaemonAddr: listener.Addr().String(), AccessToken: "test-token", SpaceID: "space-1"}}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	observation, err := probeExternalGraphEndpoint(ctx, resources, listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if observation.Attempts != 1 || observation.Code != "ok" || observation.Stage != "get-space" {
		t.Fatalf("probe observation=%+v", observation)
	}
	if got := <-authorization; got != "Bearer test-token" {
		t.Fatalf("authorization=%q", got)
	}
}

type recoveringEndpointProbeSpaceServer struct {
	clientv1.UnimplementedSpaceServiceServer
	remainingFailures atomic.Int32
}

func (s *recoveringEndpointProbeSpaceServer) GetSpace(_ context.Context, req *clientv1.GetSpaceRequest) (*clientv1.GetSpaceResponse, error) {
	if s.remainingFailures.Add(-1) >= 0 {
		return nil, status.Error(codes.FailedPrecondition, "recovery pending")
	}
	return &clientv1.GetSpaceResponse{Space: &clientv1.Space{SpaceId: req.GetSpaceId(), Name: "probe"}}, nil
}

func TestProbeExternalGraphEndpointWaitsForSemanticRecovery(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	service := &recoveringEndpointProbeSpaceServer{}
	service.remainingFailures.Store(2)
	server := grpc.NewServer()
	clientv1.RegisterSpaceServiceServer(server, service)
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = server.Serve(listener)
	}()
	defer func() {
		server.Stop()
		<-serveDone
	}()
	resources := &provision.ScenarioResources{Assignments: []provision.ActorAssignment{{ActorID: "writer-0", DaemonAddr: listener.Addr().String(), AccessToken: "test-token", SpaceID: "space-1"}}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	observation, err := probeExternalGraphEndpoint(ctx, resources, listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if observation.Attempts != 3 || observation.Code != "ok" || observation.Stage != "get-space" {
		t.Fatalf("probe observation=%+v", observation)
	}
	if len(observation.RetryableFailures) != 1 || observation.RetryableFailures[0] != (endpointProbeRetryCount{Code: "failed-precondition", Stage: "get-space", Count: 2}) {
		t.Fatalf("retryable probe failures=%+v, want two failed-precondition/get-space retries", observation.RetryableFailures)
	}
	if observation.ElapsedMs < 350 {
		t.Fatalf("probe elapsed time=%dms, want at least the two 200ms retry waits", observation.ElapsedMs)
	}
}

type authBarrierRecoveringEndpointProbeSpaceServer struct {
	clientv1.UnimplementedSpaceServiceServer
	remainingFailures atomic.Int32
}

func (s *authBarrierRecoveringEndpointProbeSpaceServer) GetSpace(_ context.Context, req *clientv1.GetSpaceRequest) (*clientv1.GetSpaceResponse, error) {
	if s.remainingFailures.Add(-1) >= 0 {
		st, err := status.New(codes.Unavailable, "auth session validation is temporarily unavailable").WithDetails(&errdetails.ErrorInfo{
			Reason: "auth_session_validation_unavailable",
			Domain: "mycel.auth",
			Metadata: map[string]string{
				"private_detail": "must-not-be-recorded",
			},
		})
		if err != nil {
			return nil, status.Error(codes.Unavailable, "auth session validation is temporarily unavailable")
		}
		return nil, st.Err()
	}
	return &clientv1.GetSpaceResponse{Space: &clientv1.Space{SpaceId: req.GetSpaceId(), Name: "probe"}}, nil
}

func TestProbeGraphEndpointRecordsOnlyAllowlistedUnavailableReasonAndElapsedTime(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	service := &authBarrierRecoveringEndpointProbeSpaceServer{}
	service.remainingFailures.Store(2)
	server := grpc.NewServer()
	clientv1.RegisterSpaceServiceServer(server, service)
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = server.Serve(listener)
	}()
	defer func() {
		server.Stop()
		<-serveDone
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	observation, err := probeGraphEndpoint(ctx, "space-1", mycel.Config{Addr: listener.Addr().String(), AccessToken: "test-token"})
	if err != nil {
		t.Fatal(err)
	}
	want := endpointProbeRetryCount{Code: "unavailable", Stage: "get-space", Reason: "auth_session_validation_unavailable", Count: 2}
	if observation.Attempts != 3 || observation.Code != "ok" || observation.Stage != "get-space" || len(observation.RetryableFailures) != 1 || observation.RetryableFailures[0] != want {
		t.Fatalf("probe observation=%+v, want retry count %+v", observation, want)
	}
	if observation.ElapsedMs < 350 || observation.ElapsedMs > int64(endpointRecoveryTimeout/time.Millisecond) {
		t.Fatalf("probe elapsed time=%dms is outside expected bounds", observation.ElapsedMs)
	}
	encoded, err := json.Marshal(observation)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "must-not-be-recorded") {
		t.Fatalf("probe evidence leaked status metadata: %s", encoded)
	}
}

type authRecoveringEndpointProbeSpaceServer struct {
	clientv1.UnimplementedSpaceServiceServer
	calls atomic.Int32
}

func (s *authRecoveringEndpointProbeSpaceServer) GetSpace(_ context.Context, req *clientv1.GetSpaceRequest) (*clientv1.GetSpaceResponse, error) {
	if s.calls.Add(1) == 1 {
		st, err := status.New(codes.Unauthenticated, "auth session is invalid").WithDetails(&errdetails.ErrorInfo{
			Reason: "auth_session_invalid",
			Domain: "mycel.auth",
			Metadata: map[string]string{
				"auth_session_cause": "not_found",
				"principal_id":       "diagnostic-principal-id",
				"auth_session_id":    "diagnostic-session-id",
			},
		})
		if err != nil {
			return nil, status.Error(codes.Unauthenticated, "auth session is invalid")
		}
		return nil, st.Err()
	}
	return &clientv1.GetSpaceResponse{Space: &clientv1.Space{SpaceId: req.GetSpaceId(), Name: "probe"}}, nil
}

func TestProbeGraphEndpointRecordsNonGatingDelayedAuthFollowUp(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	service := &authRecoveringEndpointProbeSpaceServer{}
	server := grpc.NewServer()
	clientv1.RegisterSpaceServiceServer(server, service)
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = server.Serve(listener)
	}()
	defer func() {
		server.Stop()
		<-serveDone
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	observation, err := probeGraphEndpoint(ctx, "space-1", mycel.Config{Addr: listener.Addr().String(), AccessToken: "test-token"})
	if err == nil {
		t.Fatal("probe unexpectedly succeeded after its initial unauthenticated result")
	}
	if observation.Attempts != 1 || observation.Code != "unauthenticated" || observation.Stage != "get-space" {
		t.Fatalf("probe observation=%+v", observation)
	}
	diagnostic := observation.AuthDiagnostic
	if diagnostic == nil || !diagnostic.DiagnosticOnly || diagnostic.InitialReason != "auth_session_not_found" || diagnostic.FollowUpStatus != "succeeded" || diagnostic.FollowUpCode != "ok" || diagnostic.FollowUpStage != "get-space" || diagnostic.FollowUpAttempts != 1 || diagnostic.DelayMs != 1000 {
		t.Fatalf("auth diagnostic=%+v", diagnostic)
	}
	if got := service.calls.Load(); got != 2 {
		t.Fatalf("GetSpace calls=%d, want initial failure plus one delayed follow-up", got)
	}
	encoded, err := json.Marshal(observation)
	if err != nil {
		t.Fatal(err)
	}
	for _, prohibited := range []string{"test-token", "diagnostic-principal-id", "diagnostic-session-id"} {
		if strings.Contains(string(encoded), prohibited) {
			t.Fatalf("auth diagnostic leaked %q: %s", prohibited, encoded)
		}
	}
}

func TestCanonicalAuthFailureReasonUsesAllowlistedSessionCauses(t *testing.T) {
	tests := []struct {
		cause string
		want  string
	}{
		{cause: "claim_missing", want: "auth_session_claim_missing"},
		{cause: "manager_unavailable", want: "auth_session_manager_unavailable"},
		{cause: "lookup_failed", want: "auth_session_lookup_failed"},
		{cause: "not_found", want: "auth_session_not_found"},
		{cause: "record_invalid", want: "auth_session_record_invalid"},
		{cause: "unrecognized_private_detail", want: "auth_session_invalid"},
	}
	for _, test := range tests {
		t.Run(test.cause, func(t *testing.T) {
			st, err := status.New(codes.Unauthenticated, "auth session is invalid").WithDetails(&errdetails.ErrorInfo{
				Reason: "auth_session_invalid",
				Domain: "mycel.auth",
				Metadata: map[string]string{
					"auth_session_cause": test.cause,
					"raw_error":          "must-not-be-returned",
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if got := canonicalAuthFailureReason(st.Err()); got != test.want {
				t.Fatalf("canonicalAuthFailureReason() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestEndpointProbeRetryCountsAreBoundedAndSanitized(t *testing.T) {
	observation := endpointProbeObservation{}
	recordEndpointProbeRetry(&observation, codes.FailedPrecondition, "get-space", nil)
	recordEndpointProbeRetry(&observation, codes.FailedPrecondition, "get-space", nil)
	recordEndpointProbeRetry(&observation, codes.Unavailable, "dial", nil)
	recordEndpointProbeRetry(&observation, codes.PermissionDenied, "credential-secret", nil)
	noisy := append(observation.RetryableFailures,
		endpointProbeRetryCount{Code: "private-error", Stage: "private-stage", Count: 4},
		endpointProbeRetryCount{Code: "unavailable", Stage: "private-stage", Reason: "private status text", Count: 3},
		endpointProbeRetryCount{Code: "unavailable", Stage: "dial", Count: endpointProbeMaxAttempts + 500},
	)
	got := canonicalRetryableFailures(noisy)
	want := []endpointProbeRetryCount{
		{Code: "failed-precondition", Stage: "get-space", Count: 2},
		{Code: "unavailable", Stage: "dial", Count: endpointProbeMaxAttempts},
		{Code: "unavailable", Stage: "unknown", Count: 3},
	}
	if len(got) != len(want) {
		t.Fatalf("canonical retry counts=%+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("canonical retry counts=%+v, want %+v", got, want)
		}
	}
	if canonicalProbeCodeName("private-code") != "unknown" {
		t.Fatal("non-allowlisted final probe code was not reduced to unknown")
	}
	encoded, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	for _, prohibited := range []string{"private-error", "private-stage", "credential-secret", "private status text"} {
		if strings.Contains(string(encoded), prohibited) {
			t.Fatalf("retry evidence leaked %q: %s", prohibited, encoded)
		}
	}
}

func TestEndpointReadinessRetryClassification(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.Canceled, codes.Aborted, codes.FailedPrecondition, codes.NotFound, codes.Internal, codes.Unknown, codes.ResourceExhausted} {
		if !retryableEndpointReadinessCode(code) {
			t.Fatalf("code %s must be retryable for the idempotent readiness read", code)
		}
		if canonicalProbeCode(code) == "" {
			t.Fatalf("code %s has empty canonical evidence", code)
		}
	}
	for _, code := range []codes.Code{codes.Unauthenticated, codes.PermissionDenied, codes.InvalidArgument, codes.Unimplemented, codes.DataLoss} {
		if retryableEndpointReadinessCode(code) {
			t.Fatalf("code %s must fail immediately", code)
		}
		if canonicalProbeCode(code) == "" {
			t.Fatalf("code %s has empty canonical evidence", code)
		}
	}
}

func TestProbeExternalGraphEndpointCannotRefreshAuthentication(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var refreshCalls atomic.Int32
	server := grpc.NewServer(grpc.UnaryInterceptor(func(_ context.Context, _ any, info *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		if strings.HasSuffix(info.FullMethod, "/Refresh") {
			refreshCalls.Add(1)
		}
		return nil, status.Error(codes.Unauthenticated, "rejected")
	}))
	clientv1.RegisterSpaceServiceServer(server, endpointProbeSpaceServer{})
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = server.Serve(listener)
	}()
	defer func() {
		server.Stop()
		<-serveDone
	}()
	resources := &provision.ScenarioResources{Assignments: []provision.ActorAssignment{{ActorID: "writer-0", DaemonAddr: listener.Addr().String(), AccessToken: "expired-token", RefreshToken: "must-not-be-used", SpaceID: "space-1"}}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	observation, err := probeExternalGraphEndpoint(ctx, resources, listener.Addr().String())
	if err == nil {
		t.Fatal("probe unexpectedly succeeded")
	}
	if observation.Attempts != 1 || observation.Code != "unauthenticated" || observation.Stage != "get-space" {
		t.Fatalf("probe observation=%+v", observation)
	}
	if diagnostic := observation.AuthDiagnostic; diagnostic == nil || diagnostic.InitialReason != "unauthenticated_unclassified" || diagnostic.FollowUpStatus != "failed" || diagnostic.FollowUpCode != "unauthenticated" || diagnostic.FollowUpReason != "unauthenticated_unclassified" {
		t.Fatalf("auth diagnostic=%+v", diagnostic)
	}
	if got := refreshCalls.Load(); got != 0 {
		t.Fatalf("authentication refresh calls=%d, want 0", got)
	}
}
