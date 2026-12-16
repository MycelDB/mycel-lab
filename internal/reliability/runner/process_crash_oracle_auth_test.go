package runner

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/actors"
	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/oracle"
	"github.com/MycelDB/mycel-lab/internal/reliability/provider"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	mycel "github.com/myceldb/mycel-go-sdk"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/common/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Exercise both oracles using the actual SDK and a test-owned listener,
// not a daemon or a synthetic replacement for the final readers.
type processFinalAuthFixture struct {
	commonv1.UnimplementedAuthServiceServer
	clientv1.UnimplementedSessionServiceServer
	clientv1.UnimplementedTransactionServiceServer
	clientv1.UnimplementedQueryServiceServer
	clientv1.UnimplementedGraphServiceServer
	assignment provision.ActorAssignment
	node       *clientv1.Node
	additional atomic.Pointer[clientv1.Node]
	mode       string
	rotated    atomic.Bool
	refreshes  atomic.Int32
	logins     atomic.Int32
	sessions   atomic.Int32
	counts     atomic.Int32
	inventory  atomic.Int32
}

const finalFixtureRefresh = "fixture-single-use-refresh"

func (f *processFinalAuthFixture) finalAccess() string {
	return "fixture-final-access-" + f.assignment.ActorID
}

func (f *processFinalAuthFixture) Refresh(_ context.Context, req *commonv1.RefreshRequest) (*commonv1.RefreshResponse, error) {
	f.refreshes.Add(1)
	if req.GetRefreshToken() != finalFixtureRefresh || f.rotated.Swap(true) {
		return nil, status.Error(codes.Unauthenticated, "refresh session is invalid")
	}
	rotated := "fixture-rotated-refresh"
	return &commonv1.RefreshResponse{AccessToken: "fixture-actor-access", RefreshToken: &rotated,
		AccessTokenExpireTime: timestamppb.New(time.Now().Add(time.Minute))}, nil
}

func (f *processFinalAuthFixture) Login(ctx context.Context, req *commonv1.LoginRequest) (*commonv1.LoginResponse, error) {
	f.logins.Add(1)
	md, _ := metadata.FromIncomingContext(ctx)
	if len(md.Get("authorization")) != 0 || req.GetUsername() != f.assignment.Username || req.GetPassword() != f.assignment.Password || f.mode == "login-rejected" {
		return nil, status.Error(codes.Unauthenticated, "private-login-message")
	}
	principal := f.assignment.PrincipalID
	if f.mode == "wrong-principal" {
		principal = "different-fixture-principal"
	}
	// The fresh expiry is inside the SDK's normal refresh window. Passing
	// the login's refresh token through would cause an extra Refresh RPC.
	refresh := "fixture-final-refresh"
	return &commonv1.LoginResponse{AccessToken: f.finalAccess(), RefreshToken: &refresh,
		AccessTokenExpireTime: timestamppb.New(time.Now().Add(20 * time.Second)), Principal: &commonv1.AuthPrincipal{PrincipalId: principal}}, nil
}

func (f *processFinalAuthFixture) OpenSession(ctx context.Context, req *clientv1.OpenSessionRequest) (*clientv1.OpenSessionResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	auth := md.Get("authorization")
	finalBearer := "Bearer " + f.finalAccess()
	if len(auth) != 1 || (auth[0] != finalBearer && auth[0] != "Bearer fixture-actor-access") {
		return nil, status.Error(codes.Unauthenticated, "fixture access expired")
	}
	if req.GetSpaceId() != f.assignment.SpaceID || req.GetDomainId() != f.assignment.DomainID ||
		(f.mode == "read-denied" && auth[0] == finalBearer) {
		return nil, status.Error(codes.PermissionDenied, "fixture graph scope denied")
	}
	f.sessions.Add(1)
	return &clientv1.OpenSessionResponse{Session: &clientv1.GraphSession{SessionId: "fixture-session"}}, nil
}

func (*processFinalAuthFixture) CloseSession(context.Context, *clientv1.CloseSessionRequest) (*clientv1.CloseSessionResponse, error) {
	return &clientv1.CloseSessionResponse{}, nil
}

func (*processFinalAuthFixture) BeginTransaction(_ context.Context, r *clientv1.BeginTransactionRequest) (*clientv1.BeginTransactionResponse, error) {
	if r.GetSessionId() != "fixture-session" || r.GetMode() != clientv1.TransactionMode_TRANSACTION_MODE_READ_ONLY {
		return nil, status.Error(codes.InvalidArgument, "expected fixture read-only transaction")
	}
	return &clientv1.BeginTransactionResponse{Transaction: &clientv1.GraphTransaction{TransactionId: "fixture-read-only"}}, nil
}

func (*processFinalAuthFixture) CloseTransaction(context.Context, *clientv1.CloseTransactionRequest) (*clientv1.CloseTransactionResponse, error) {
	return &clientv1.CloseTransactionResponse{}, nil
}

func (f *processFinalAuthFixture) ExecuteGQL(_ context.Context, req *clientv1.ExecuteGQLRequest) (*clientv1.ExecuteGQLResponse, error) {
	if req.GetTransactionId() != "fixture-read-only" || !strings.Contains(req.GetQuery(), "count(n)") {
		return nil, status.Error(codes.InvalidArgument, "expected fixture count query")
	}
	f.counts.Add(1)
	count := 1.0
	if f.additional.Load() != nil {
		count++
	}
	return &clientv1.ExecuteGQLResponse{Result: &clientv1.QueryResult{Rows: []*clientv1.QueryRow{{Fields: map[string]*clientv1.QueryValue{
		"count": {Value: &clientv1.QueryValue_Scalar{Scalar: structpb.NewNumberValue(count)}},
	}}}}}, nil
}

func finalFixtureReadMetadata() *clientv1.ReadMetadata {
	return &clientv1.ReadMetadata{Consistency: "strong", RaftGroupId: "fixture-group", LeaderNodeId: 1, ReadIndex: 7, AppliedIndex: 7}
}

func (f *processFinalAuthFixture) ListNodes(_ context.Context, r *clientv1.ListNodesRequest) (*clientv1.ListNodesResponse, error) {
	if r.GetTransactionId() != "fixture-read-only" || r.GetReadOptions() == nil || r.GetReadOptions().GetAllowStale() {
		return nil, status.Error(codes.InvalidArgument, "expected fixture strong node read")
	}
	f.inventory.Add(1)
	nodes := []*clientv1.Node{f.node}
	if extra := f.additional.Load(); extra != nil {
		nodes = append(nodes, extra)
	}
	return &clientv1.ListNodesResponse{ReadMetadata: finalFixtureReadMetadata(), Nodes: nodes}, nil
}

func (*processFinalAuthFixture) ListEdges(_ context.Context, r *clientv1.ListEdgesRequest) (*clientv1.ListEdgesResponse, error) {
	if r.GetTransactionId() != "fixture-read-only" || r.GetReadOptions().GetAllowStale() {
		return nil, status.Error(codes.InvalidArgument, "expected fixture read-only edge read")
	}
	return &clientv1.ListEdgesResponse{ReadMetadata: finalFixtureReadMetadata()}, nil
}

func fixtureFinalAuthTLS(t *testing.T, ip net.IP, ordinal int) (string, grpc.ServerOption) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{SerialNumber: big.NewInt(int64(ordinal + 1)), NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{ip}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, BasicConstraintsValid: true, IsCA: true}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	ca := filepath.Join(t.TempDir(), "fixture-ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	return ca, grpc.Creds(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}))
}

func newProcessFinalAuthFixture(t *testing.T, ordinal, payloadBytes int, mode string, useTLS bool) (*processFinalAuthFixture, oracle.Transaction) {
	t.Helper()
	ip := net.ParseIP("127.0.0.1")
	var ca string
	var opts []grpc.ServerOption
	if useTLS {
		var tlsOption grpc.ServerOption
		ca, tlsOption = fixtureFinalAuthTLS(t, ip, ordinal)
		opts = append(opts, tlsOption)
	}
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: ip})
	if err != nil {
		t.Fatal(err)
	}
	a := provision.ActorAssignment{ActorID: fmt.Sprintf("fixture-writer-%d", ordinal), BehaviorType: "graph-transaction",
		DaemonAddr: listener.Addr().String(), TLSCAFile: ca, Username: fmt.Sprintf("fixture-user-%d", ordinal), Password: "fixture-password",
		PrincipalID: fmt.Sprintf("fixture-principal-%d", ordinal), SpaceID: fmt.Sprintf("fixture-space-%d", ordinal), DomainID: fmt.Sprintf("fixture-domain-%d", ordinal),
		AccessToken: "fixture-expired-access", RefreshToken: finalFixtureRefresh, TokenExpires: time.Now().Add(-time.Minute)}
	tx := crashReadbackTx(a.ActorID, "fixture-node-"+a.ActorID, 1, true)
	props, err := structpb.NewStruct(tx.Operations[0].Properties)
	if err != nil {
		t.Fatal(err)
	}
	payload := actors.GraphNodePayloadText(a.ActorID, 1, payloadBytes)
	if mode == "wrong-payload" {
		payload = "fixture incorrect contents"
	}
	f := &processFinalAuthFixture{assignment: a, mode: mode, node: &clientv1.Node{
		NodeId: tx.Operations[0].NodeID, DomainId: a.DomainID, Labels: []string{"Note"}, Properties: props, Payload: graphText(payload),
	}}
	srv := grpc.NewServer(opts...)
	commonv1.RegisterAuthServiceServer(srv, f)
	clientv1.RegisterSessionServiceServer(srv, f)
	clientv1.RegisterTransactionServiceServer(srv, f)
	clientv1.RegisterQueryServiceServer(srv, f)
	clientv1.RegisterGraphServiceServer(srv, f)
	done := make(chan struct{})
	go func() { defer close(done); _ = srv.Serve(listener) }()
	t.Cleanup(func() { srv.Stop(); _ = listener.Close(); <-done })
	return f, tx
}

func consumeProcessFinalFixtureRefresh(ctx context.Context, f *processFinalAuthFixture) error {
	a := f.assignment
	cfg := mycel.Config{Addr: a.DaemonAddr, AccessToken: a.AccessToken, RefreshToken: a.RefreshToken, AccessTokenExpireTime: a.TokenExpires}
	opts := a.ApplyTLS(&cfg)
	actor, err := mycel.Dial(ctx, cfg, opts...)
	if err != nil {
		return err
	}
	defer actor.Close()
	session, err := actor.OpenSession(ctx, a.SpaceID, a.DomainID)
	if err != nil {
		return err
	}
	return actor.CloseSession(ctx, session)
}

func TestProcessCrashFinalOracleWithConsumedWorkloadRefreshTokens(t *testing.T) {
	testCrashFinalOracleWithConsumedWorkloadRefreshTokens(t, "process")
}

func TestK3DCrashFinalOracleWithConsumedWorkloadRefreshTokens(t *testing.T) {
	testCrashFinalOracleWithConsumedWorkloadRefreshTokens(t, "k3d")
}

func testCrashFinalOracleWithConsumedWorkloadRefreshTokens(t *testing.T, driver string) {
	t.Helper()
	for _, tc := range []struct {
		name, mode, want string
	}{
		{name: "exact-inventory"},
		{name: "changed-route", want: "not bound to its original"},
		{name: "changed-tls-pin", want: "not bound to its original"},
		{name: "wrong-principal", mode: "wrong-principal", want: "original writer principal"},
		{name: "login-rejected", mode: "login-rejected", want: "login (Unauthenticated)"},
		{name: "read-denied", mode: "read-denied", want: "PermissionDenied"},
		{name: "wrong-payload", mode: "wrong-payload", want: "differ from expected writes"},
		{name: "unresolved", want: "unresolved graph commits=1"},
	} {
		if tc.name == "changed-tls-pin" && driver == "k3d" {
			continue // k3d uses the existing loopback port-forward, not native pinned TLS.
		}
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			scenario := resolveProcessSmoke(t, driver+"-daemon-crash-smoke")
			profile, err := actors.GraphProfileFromBehavior(scenario.ActorGroups[0].Profile.Behavior)
			if err != nil {
				t.Fatal(err)
			}
			resources := provision.ScenarioResources{}
			r := &runRecorder{crashRouteByActor: map[string]int{}, expectedByActor: map[string]graphCounts{}}
			var fixtures []*processFinalAuthFixture
			var routes []string
			endpoints := map[string]provision.VerifiedEndpoint{}
			secrets := provider.NewRedactor(nil)
			for ordinal := range 3 {
				mode := ""
				if ordinal == 0 {
					mode = tc.mode
				}
				f, tx := newProcessFinalAuthFixture(t, ordinal, profile.Transaction.DataModel.NodePayloadBytes, mode, driver == "process")
				if err := consumeProcessFinalFixtureRefresh(ctx, f); err != nil || !f.rotated.Load() {
					t.Fatalf("setup did not consume the original workload refresh: %v", err)
				}
				a := f.assignment
				fixtures = append(fixtures, f)
				routes = append(routes, a.DaemonAddr)
				endpoints[a.DaemonAddr] = provision.VerifiedEndpoint{TLSCAFile: a.TLSCAFile}
				resources.Assignments = append(resources.Assignments, a)
				r.crashRouteByActor[a.ActorID] = ordinal
				r.acknowledged = append(r.acknowledged, tx)
				r.expectedByActor[a.ActorID] = graphCounts{Nodes: 1}
			}
			switch tc.name {
			case "changed-route":
				// Keep routes unique but assign two writers to each other's
				// route. Validate against the binding captured at startup.
				resources.Assignments[1].DaemonAddr, resources.Assignments[2].DaemonAddr = routes[2], routes[1]
			case "changed-tls-pin":
				resources.Assignments[2].TLSCAFile = fixtures[1].assignment.TLSCAFile
			case "unresolved":
				r.unresolvedGraphCommits = 1
			}
			sink, err := artifacts.NewSanitizedSink(t.TempDir(), secrets)
			if err != nil {
				t.Fatal(err)
			}
			if driver == "k3d" {
				err = writeK3DCrashFinalOracle(ctx, sink, scenario, resources, r, nil, routes, secrets.AddSecrets)
			} else {
				err = writeProcessCrashFinalOracle(ctx, sink, scenario, resources, r, nil, routes, endpoints, secrets.AddSecrets)
			}
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "private-login-message")) {
				t.Fatalf("final oracle result %v, want %q", err, tc.want)
			}
			for i, f := range fixtures {
				if f.refreshes.Load() != 1 || resources.Assignments[i].RefreshToken != finalFixtureRefresh || resources.Assignments[i].AccessToken != f.assignment.AccessToken {
					t.Fatal("final read touched a rotating refresh token or rewrote the workload assignment")
				}
				switch tc.name {
				case "exact-inventory":
					if f.logins.Load() != 1 || f.sessions.Load() != 4 || f.counts.Load() != 1 || f.inventory.Load() != 1 {
						t.Fatalf("voter %d did not use one fresh login for both checks", i)
					}
				case "changed-route", "changed-tls-pin":
					if f.logins.Load() != 0 || f.sessions.Load() != 1 {
						t.Fatal("route mismatch did not stop before exchanging credentials")
					}
				case "wrong-principal", "login-rejected":
					var wantLogins int32
					if i == 0 {
						wantLogins = 1
					}
					if f.sessions.Load() != 1 || f.logins.Load() != wantLogins {
						t.Fatal("bad login did not stop before any final graph RPC")
					}
				}
			}
			if tc.want == "" {
				var report struct {
					Verified           bool `json:"verified"`
					AcknowledgedWrites int  `json:"acknowledgedWrites"`
				}
				data, err := os.ReadFile(filepath.Join(sink.Root(), "oracle", driver+"-crash-graph.json"))
				if err != nil || json.Unmarshal(data, &report) != nil || !report.Verified || report.AcknowledgedWrites != 3 {
					t.Fatalf("expected strict three-route inventory: %v", err)
				}
			}
		})
	}
}
