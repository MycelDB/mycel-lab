package events

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/env"
	"github.com/MycelDB/mycel-lab/internal/reliability/provision"
	mycel "github.com/myceldb/mycel-go-sdk"
	clientv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/client/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

// Evidence contains local transport ordinals only. Peer sockets and auth/RPC
// details must not be persisted. Channel equality comes from reusing c.client,
// not from comparing a label or a target string on two clients.
type crashChannelObservation struct {
	Stage            string     `json:"stage"`
	Code             string     `json:"code"`
	Original         uint64     `json:"originalTransport,omitempty"`
	Recovered        uint64     `json:"recoveredTransport,omitempty"`
	TransportLostAt  *time.Time `json:"transportLostAt,omitempty"`
	RecoveryAttempts int        `json:"recoveryAttempts"`
	Reconnected      bool       `json:"sameChannelReconnected"`
}

type crashSocketPair struct{ local, remote string }

type crashTransport struct {
	pair   crashSocketPair
	serial uint64
	began  time.Time
	ended  chan struct{}
	lostAt time.Time // read only after observing ended
}

type crashTransportKey struct{}

// gRPC's connection stats and per-RPC peer identify the actual TCP transport
// used by the successful read without inferring from the channel Ready state.
type crashTransportStats struct {
	mu     sync.Mutex
	next   uint64
	active map[crashSocketPair]*crashTransport
}

func (*crashTransportStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}
func (*crashTransportStats) HandleRPC(context.Context, stats.RPCStats) {}

func (*crashTransportStats) TagConn(ctx context.Context, info *stats.ConnTagInfo) context.Context {
	if info.LocalAddr == nil || info.RemoteAddr == nil {
		return ctx
	}
	transport := &crashTransport{pair: crashSocketPair{info.LocalAddr.String(), info.RemoteAddr.String()}, ended: make(chan struct{})}
	return context.WithValue(ctx, crashTransportKey{}, transport)
}

func (s *crashTransportStats) HandleConn(ctx context.Context, event stats.ConnStats) {
	t, ok := ctx.Value(crashTransportKey{}).(*crashTransport)
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch event.(type) {
	case *stats.ConnBegin:
		s.next++
		t.serial, t.began = s.next, time.Now()
		s.active[t.pair] = t
	case *stats.ConnEnd:
		if s.active[t.pair] == t {
			delete(s.active, t.pair)
		}
		t.lostAt = time.Now()
		close(t.ended)
	}
}

func (s *crashTransportStats) fromRPC(p peer.Peer, addr string) *crashTransport {
	if p.LocalAddr == nil || p.Addr == nil || p.Addr.String() != addr {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active[crashSocketPair{p.LocalAddr.String(), p.Addr.String()}]
}

type k3dCrashChannel struct {
	client      *mycel.Client
	stats       *crashTransportStats
	forwards    env.EndpointRecovery
	snapshot    env.EndpointForwardSnapshot
	space       string
	original    *crashTransport
	observation crashChannelObservation
}

func openK3DCrashChannel(ctx context.Context, forwards env.EndpointRecovery, snapshot env.EndpointForwardSnapshot, fresh provision.ActorAssignment) (*k3dCrashChannel, error) {
	c := &k3dCrashChannel{forwards: forwards, snapshot: snapshot, space: fresh.SpaceID,
		stats:       &crashTransportStats{active: make(map[crashSocketPair]*crashTransport)},
		observation: crashChannelObservation{Stage: "pre-fault-read", Code: "not-started"}}
	cfg := mycel.Config{Addr: snapshot.DaemonAddr, AccessToken: fresh.AccessToken, AccessTokenExpireTime: fresh.TokenExpires, ClientName: "mycel-lab-k3d-persistent-direct"}
	opts := append(fresh.ApplyTLS(&cfg), grpc.WithNoProxy(), grpc.WithDisableServiceConfig(), grpc.WithDisableRetry(), grpc.WithStatsHandler(c.stats))
	var err error
	c.client, err = mycel.Dial(ctx, cfg, opts...)
	if err != nil {
		return c, c.fail("pre-fault-connect", status.Code(err).String())
	}
	t, code := c.read(ctx)
	if t == nil {
		return c, c.fail("pre-fault-read", code)
	}
	c.original = t
	c.observation.Original = t.serial
	return c, c.confirmBeforeSignal()
}

func (c *k3dCrashChannel) read(ctx context.Context) (*crashTransport, string) {
	readCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	var peer peer.Peer
	reply, err := c.client.Space.GetSpace(readCtx, &clientv1.GetSpaceRequest{SpaceId: c.space}, grpc.Peer(&peer), grpc.WaitForReady(true))
	if err != nil {
		return nil, status.Code(err).String()
	}
	if reply.GetSpace().GetSpaceId() != c.space || c.space == "" {
		return nil, "scope-mismatch"
	}
	transport := c.stats.fromRPC(peer, c.snapshot.DaemonAddr)
	if transport == nil {
		return nil, "transport-unbound"
	}
	return transport, codes.OK.String()
}

func (c *k3dCrashChannel) confirmBeforeSignal() error {
	if !c.forwardMatches(c.snapshot.Generation) || c.original == nil {
		return c.fail("pre-fault-binding", "route-changed")
	}
	select {
	case <-c.original.ended:
		return c.fail("pre-fault-binding", "transport-already-lost")
	default:
		c.observation.Stage, c.observation.Code = "pre-fault-bound", codes.OK.String()
		return nil
	}
}

func (c *k3dCrashChannel) forwardMatches(generation uint64) bool {
	current, ok := c.forwards.SnapshotEndpoint(c.snapshot.NodeName)
	return ok && generation > 0 && current.Ready && current.NodeName == c.snapshot.NodeName && current.DaemonAddr == c.snapshot.DaemonAddr && current.Generation == generation
}

// Call only after the verified exit/replacement receipt, but BEFORE requesting
// a forward refresh. Otherwise stopping the forward could manufacture loss.
func (c *k3dCrashChannel) awaitFaultLoss(ctx context.Context, receipt *env.K3DCrashReceipt, ordinal int) error {
	if receipt == nil || receipt.Ordinal != ordinal || !receipt.SignalDispatched || !receipt.RetainedPodPVC || receipt.ExitCode != 137 || receipt.SignalAttemptAt.IsZero() {
		return c.fail("transport-loss", "unverified-fault")
	}
	select {
	case <-c.original.ended:
		lost := c.original.lostAt.UTC()
		c.observation.TransportLostAt = &lost
		if !c.original.lostAt.After(receipt.SignalAttemptAt) {
			return c.fail("transport-loss", "lost-before-signal")
		}
		if ctx.Err() == nil {
			c.observation.Stage, c.observation.Code = "transport-lost-before-refresh", codes.OK.String()
			return nil
		}
	case <-ctx.Done():
	}
	return c.fail("transport-loss", "not-observed-in-budget")
}

func (c *k3dCrashChannel) verifyRecovery(ctx context.Context, forward endpointRecoveryResult) error {
	if c.observation.Stage != "transport-lost-before-refresh" || !forward.Reconnected || forward.NodeName != c.snapshot.NodeName ||
		forward.PreviousGeneration != c.snapshot.Generation || forward.ReadyGeneration <= forward.PreviousGeneration {
		return c.fail("recovery-binding", "replacement-not-verified")
	}
	for ctx.Err() == nil {
		if !c.forwardMatches(forward.ReadyGeneration) {
			return c.fail("recovery-binding", "route-changed")
		}
		c.observation.RecoveryAttempts++
		transport, code := c.read(ctx)
		if transport != nil {
			if ctx.Err() != nil || !c.forwardMatches(forward.ReadyGeneration) || transport.serial <= c.original.serial || !transport.began.After(c.original.lostAt) {
				return c.fail("recovery-binding", "transport-not-new-or-route-changed")
			}
			c.observation.Stage, c.observation.Code = "recovered", codes.OK.String()
			c.observation.Recovered, c.observation.Reconnected = transport.serial, true
			return nil
		}
		if code != codes.Unavailable.String() && code != codes.DeadlineExceeded.String() {
			return c.fail("recovery-read", code)
		}
		if sleepContext(ctx, 250*time.Millisecond) != nil {
			break
		}
	}
	return c.fail("recovery-read", "not-observed-in-budget")
}

func (c *k3dCrashChannel) fail(stage, code string) error {
	c.observation.Stage, c.observation.Code = stage, code
	return errors.New("persistent direct gRPC channel: " + stage + " (" + code + ")")
}
