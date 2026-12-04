//go:build linux || darwin

package env

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/MycelDB/mycel-lab/internal/reliability/artifacts"
	"github.com/MycelDB/mycel-lab/internal/reliability/env/processowner"
	"github.com/MycelDB/mycel-lab/internal/reliability/provider"
	"github.com/MycelDB/mycel-lab/internal/reliability/spec"
	adminv1 "github.com/myceldb/mycel-go-sdk/gen/go/mycel/admin/v1"
)

func TestProcessReservationAndLeaseAreIndependent(t *testing.T) {
	ctx := context.Background()
	p, err := reserveProcessPort(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer p.release()
	if competing, err := net.Listen("tcp4", p.addr); err == nil {
		_ = competing.Close()
		t.Fatal("reservation did not exclude another binder")
	}
	if err := p.handoff(); err != nil {
		t.Fatal(err)
	}
	// The handoff releases the socket, not the advisory lease.
	_, port, _ := net.SplitHostPort(p.addr)
	slot := filepath.Join("/tmp", "mycel-lab-ports-"+strconv.Itoa(os.Geteuid()), port)
	file, err := os.OpenFile(slot, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatalf("second locker was not excluded after handoff: %v", err)
	}
	binder, err := net.Listen("tcp4", p.addr)
	if err != nil {
		t.Fatal(err)
	}
	defer binder.Close()
	if err := p.release(); err != nil || !p.released() {
		t.Fatalf("release did not close owned handles: %v", err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("slot still locked after release: %v", err)
	}
	checkCompetingListener(t, binder)
}

func TestProcessScratchIsNeverInTheArtifactTree(t *testing.T) {
	root := t.TempDir()
	inside := filepath.Join(root, "tmp")
	if err := os.Mkdir(inside, 0o700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(t.TempDir(), "tmp-alias")
	if err := os.Symlink(inside, alias); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", alias)
	d := &ProcessDriver{confirmed: true, binary: "/nonexistent"}
	sink, err := artifacts.NewSanitizedSink(root, provider.NewRedactor(nil))
	if err != nil {
		t.Fatal(err)
	}
	d.SetEvidence(sink, func(...string) {})
	handle, err := d.Create(context.Background(), singletonProcessScenario(), spec.EnvironmentSpec{})
	if handle.Name != "" || err == nil || d.root != "" {
		t.Fatalf("created nested process scratch: err=%v", err)
	}
}

func TestProcessBindConflictDoesNotTouchUnrelatedListener(t *testing.T) {
	binary := os.Getenv("MYCEL_LAB_TEST_PROCESS_BINARY")
	if binary == "" {
		t.Skip("set MYCEL_LAB_TEST_PROCESS_BINARY to an absolute path to a compatible myceld")
	}
	for _, conflict := range []string{"grpc", "health"} {
		t.Run(conflict, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			defer cancel()
			d := newProcessTestDriver(t, binary)
			var binder net.Listener
			handle, err := d.create(ctx, singletonProcessScenario(), spec.EnvironmentSpec{}, func(ctx context.Context, cfg processowner.Config) (*processowner.Child, error) {
				addr := d.port.addr
				if conflict == "health" {
					addr = d.health.addr
				}
				var err error
				binder, err = net.Listen("tcp4", addr)
				if err != nil {
					return nil, err
				}
				t.Cleanup(func() { _ = binder.Close() })
				return processowner.Start(ctx, cfg)
			})
			defer func() { _ = d.Delete(context.Background(), handle) }()
			if err != nil {
				t.Fatal(err)
			}
			if err := d.WaitReady(ctx, handle); err == nil || ctx.Err() != nil {
				t.Fatalf("competing binder should cause prompt startup failure, got %v", err)
			}
			if err := d.Delete(context.Background(), handle); err != nil {
				t.Fatal(err)
			}
			verified, err := d.VerifyDeleted(context.Background(), handle)
			exit := d.child.Snapshot().Exit
			if err != nil || !verified.Completed || d.evidence.Authenticated || exit == nil || exit.Code == 0 {
				t.Fatalf("failed startup did not verify isolated cleanup: %+v, %v", verified, err)
			}
			checkCompetingListener(t, binder)
		})
	}
}

func TestProcessRetentionStopsChildAndRemovesRuntime(t *testing.T) {
	binary := os.Getenv("MYCEL_LAB_TEST_PROCESS_BINARY")
	if binary == "" {
		t.Skip("set MYCEL_LAB_TEST_PROCESS_BINARY to an absolute path to a compatible myceld")
	}
	d := newProcessTestDriver(t, binary)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	handle, err := d.Create(ctx, singletonProcessScenario(), spec.EnvironmentSpec{})
	defer func() { _ = d.Delete(context.Background(), handle) }()
	if err != nil {
		t.Fatal(err)
	}
	if err := d.WaitReady(ctx, handle); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := d.Dispose(context.Background(), handle, true); err != nil {
		t.Fatal(err)
	}
	retained := d.RetainedDataDir()
	if retained != d.dataDir() || retained == "" || !d.ownsRoot() {
		t.Fatal("expected retained run data")
	}
	t.Cleanup(func() { _ = os.RemoveAll(d.root) })
	entries, err := os.ReadDir(d.root)
	if err != nil || len(entries) != 1 || entries[0].Name() != "data" {
		t.Fatalf("retention kept more than the owned data directory: %v", err)
	}
	contents, err := os.ReadDir(retained)
	if err != nil || len(contents) == 0 {
		t.Fatal("retention did not preserve daemon data")
	}
	verified, err := d.VerifyDeleted(context.Background(), handle)
	if err != nil || !verified.Completed || d.child.Snapshot().State != processowner.Reaped {
		t.Fatalf("retention left live resources: %+v, %v", verified, err)
	}
}

func TestProcessRestartRejectsRegressedRaftFence(t *testing.T) {
	groups := &adminv1.ListRaftGroupsResponse{Groups: []*adminv1.RaftGroupStatus{{GroupId: "system", CommitIndex: 9, AppliedIndex: 8}}}
	fence := map[string]uint64{"system": 9}
	if _, err := checkProcessFence(groups, fence); err == nil {
		t.Fatal("a committed but unapplied pre-stop index passed recovery")
	}
	groups.Groups[0].AppliedIndex = 9
	if got, err := checkProcessFence(groups, fence); err != nil || got["system"] != 9 {
		t.Fatalf("applied fence not verified: %v %v", got, err)
	}
}

func TestProcessRestartBindConflictDoesNotTouchUnrelatedListener(t *testing.T) {
	binary := os.Getenv("MYCEL_LAB_TEST_PROCESS_BINARY")
	if binary == "" {
		t.Skip("set MYCEL_LAB_TEST_PROCESS_BINARY to an absolute path to a compatible myceld")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	d := newProcessTestDriver(t, binary)
	handle, err := d.Create(ctx, singletonProcessScenario(), spec.EnvironmentSpec{})
	defer func() { _ = d.Delete(context.Background(), handle) }()
	if err != nil {
		t.Fatal(err)
	}
	if err := d.WaitReady(ctx, handle); err != nil {
		t.Fatal(err)
	}
	old := d.child
	addr := d.port.addr
	var binder net.Listener
	err = d.restartNode(ctx, handle, NodeRef{Ordinal: 0}, func(ctx context.Context, cfg processowner.Config) (*processowner.Child, error) {
		if seen := old.Snapshot(); seen.State != processowner.Reaped || seen.Exit == nil || seen.Exit.Code != 0 || !seen.StreamsClosed || d.port.addr != addr {
			t.Fatal("launch attempted without a confirmed graceful exit on the original allocation")
		}
		var bindErr error
		binder, bindErr = net.Listen("tcp4", addr)
		if bindErr != nil {
			return nil, bindErr
		}
		t.Cleanup(func() { _ = binder.Close() })
		return processowner.Start(ctx, cfg)
	})
	if err == nil || binder == nil || ctx.Err() != nil || d.evidence.Generation != 2 || d.evidence.Authenticated {
		t.Fatalf("foreign binder did not fail restart closed: %v", err)
	}
	if err := d.RestartNode(ctx, handle, NodeRef{Ordinal: 0}); err == nil {
		t.Fatal("failed native restart silently retried")
	}
	if err := d.Delete(context.Background(), handle); err != nil {
		t.Fatal(err)
	}
	if got, err := d.VerifyDeleted(context.Background(), handle); err != nil || !got.Completed {
		t.Fatalf("failed restart was not cleaned: %+v %v", got, err)
	}
	checkCompetingListener(t, binder)
}

func checkCompetingListener(t *testing.T, binder net.Listener) {
	t.Helper()
	observed := make(chan error, 1)
	if err := binder.(*net.TCPListener).SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			conn, err := binder.Accept()
			if err != nil {
				observed <- err
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
			var request [1]byte
			_, err = io.ReadFull(conn, request[:])
			if err == nil && request[0] == 'p' {
				_, err = io.WriteString(conn, "still-owned")
				_ = conn.Close()
				observed <- err
				return
			}
			_ = conn.Close() // discard any queued, credential-free TLS handshake
		}
	}()
	conn, err := net.DialTimeout("tcp4", binder.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if _, err := io.WriteString(conn, "p"); err != nil {
		t.Fatal(err)
	}
	msg, err := io.ReadAll(io.LimitReader(conn, 32))
	if err != nil || string(msg) != "still-owned" || <-observed != nil {
		t.Fatal("unrelated listener did not survive process teardown")
	}
}

func newProcessTestDriver(t *testing.T, binary string) *ProcessDriver {
	t.Helper()
	d := &ProcessDriver{confirmed: true, binary: binary}
	redactor := provider.NewRedactor(nil)
	sink, err := artifacts.NewSanitizedSink(t.TempDir(), redactor)
	if err != nil {
		t.Fatal(err)
	}
	d.SetEvidence(sink, redactor.AddSecrets)
	return d
}

func singletonProcessScenario() spec.ResolvedScenario {
	return spec.ResolvedScenario{Cluster: spec.ClusterSpec{Nodes: 1, Raft: spec.RaftSpec{NodeCount: 1, PartitionCount: 1, ReplicaFactor: 1}}}
}
