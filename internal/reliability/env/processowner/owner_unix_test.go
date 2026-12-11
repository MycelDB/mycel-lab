//go:build linux || darwin

package processowner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestOwnerChildFixture(t *testing.T) {
	mode := os.Getenv("MYCEL_LAB_OWNED_TEST_CHILD")
	if mode == "" {
		return
	}
	if mode == "exit" {
		os.Exit(23)
	}
	if mode == "output" {
		chunk := bytes.Repeat([]byte("x"), streamLimit*3)
		_, _ = os.Stdout.Write(chunk)
		_, _ = os.Stderr.Write(chunk)
		fmt.Fprint(os.Stdout, "stdout-end")
		fmt.Fprint(os.Stderr, "stderr-end")
		os.Exit(0)
	}
	if mode == "env" {
		if os.Getenv("MYCEL_LAB_PARENT_ONLY") != "" {
			os.Exit(1)
		}
		group, err := syscall.Getpgid(0)
		if err != nil || group != os.Getpid() {
			os.Exit(2)
		}
		if read, err := os.Stdin.Read(make([]byte, 1)); read != 0 || err == nil {
			os.Exit(3)
		}
		fmt.Fprint(os.Stdout, "private-environment-and-group")
		os.Exit(0)
	}
	terms := make(chan os.Signal, 1)
	if mode == "ignore" {
		signal.Ignore(syscall.SIGTERM)
	} else {
		signal.Notify(terms, syscall.SIGTERM)
	}
	fmt.Fprintln(os.Stdout, "fixture-ready")
	select {
	case <-terms:
		fmt.Fprintln(os.Stderr, "term-received")
		if mode == "term-error" {
			os.Exit(24)
		}
		os.Exit(0)
	case <-time.After(10 * time.Second):
		// Bound the test child even if the test process is interrupted.
		os.Exit(99)
	}
}

func TestPauseResumeAndGracefulStop(t *testing.T) {
	child := fixtureChild(t, "term")
	sentinel := fixtureChild(t, "term")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	pause, err := child.Pause(ctx)
	if err != nil || pause.Final.State != Paused || pause.DeliveredAt.IsZero() {
		t.Fatalf("pause: %+v, %v", pause, err)
	}
	notStopped, err := child.Stop(ctx)
	if !errors.Is(err, ErrWrongState) || !notStopped.DeliveredAt.IsZero() {
		t.Fatalf("stop while paused: %+v, %v", notStopped, err)
	}
	resume, err := child.Resume(ctx)
	if err != nil || resume.Final.State != Running || resume.DeliveredAt.IsZero() {
		t.Fatalf("resume: %+v, %v", resume, err)
	}
	stop, err := child.Stop(ctx)
	if err != nil || stop.Signal != Term || stop.DeliveredAt.IsZero() || !stop.Final.StreamsClosed || stop.Final.Exit == nil || *stop.Final.Exit != (Exit{}) {
		t.Fatalf("stop: %+v, %v", stop, err)
	}
	_, stderr := child.Logs()
	if !bytes.Contains(stderr.Bytes, []byte("term-received")) {
		t.Fatal("graceful daemon fixture did not observe SIGTERM")
	}
	stale, err := child.Kill(ctx)
	if !errors.Is(err, ErrNotRunning) || !stale.DeliveredAt.IsZero() || sentinel.Snapshot().State != Running {
		t.Fatalf("stale generation was not safely refused: %+v, %v", stale, err)
	}
}

func TestCleanupKeepsGracefulFailureAndVerifiedKillSeparate(t *testing.T) {
	child := fixtureChild(t, "ignore")
	stopCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	action, err := child.Stop(stopCtx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) || action.DeliveredAt.IsZero() || action.Final.State != Running {
		t.Fatalf("graceful stop: %+v, %v", action, err)
	}
	cleanupCtx, finish := context.WithTimeout(context.Background(), 1200*time.Millisecond)
	defer finish()
	out, err := child.Cleanup(cleanupCtx)
	if err != nil || out.Graceful == nil || out.Graceful.Error == "" || out.Forced == nil || out.Forced.Error != "" || out.Forced.DeliveredAt.IsZero() || out.Final.Exit == nil || out.Final.Exit.Signal != HardKill || !out.Final.StreamsClosed {
		t.Fatalf("cleanup: %+v graceful=%+v forced=%+v, %v", out, out.Graceful, out.Forced, err)
	}
	idempotent, err := child.Cleanup(cleanupCtx)
	if err != nil || idempotent.Graceful != nil || idempotent.Forced != nil || idempotent.Final.State != Reaped {
		t.Fatalf("idempotent cleanup: %+v, %v", idempotent, err)
	}
}

func TestCanceledOperationAndPausedCleanup(t *testing.T) {
	child := fixtureChild(t, "term")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Start(ctx, fixtureConfig(t, "env")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled launch: %v", err)
	}
	refused, err := child.Kill(ctx)
	if !errors.Is(err, context.Canceled) || !refused.DeliveredAt.IsZero() {
		t.Fatalf("canceled kill: %+v, %v", refused, err)
	}
	ctx, finish := context.WithTimeout(context.Background(), 3*time.Second)
	defer finish()
	if _, err := child.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	clean, err := child.Cleanup(ctx)
	if err != nil || clean.Resume == nil || clean.Resume.Error != "" || clean.Graceful == nil || clean.Graceful.Error != "" || clean.Forced != nil || !clean.Final.StreamsClosed {
		t.Fatalf("paused cleanup: %+v resume=%+v graceful=%+v, %v", clean, clean.Resume, clean.Graceful, err)
	}
}

func TestConcurrentKillAndWaitOwnExactlyOneExit(t *testing.T) {
	child := fixtureChild(t, "term")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var delivered atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			result, err := child.Kill(ctx)
			if !result.DeliveredAt.IsZero() {
				delivered.Add(1)
				if err != nil || result.Final.Exit == nil || result.Final.Exit.Signal != HardKill {
					t.Errorf("kill receipt: %+v, %v", result, err)
				}
			} else if !errors.Is(err, ErrNotRunning) {
				t.Errorf("stale kill: %+v, %v", result, err)
			}
		})
		wg.Go(func() {
			result, err := child.Wait(ctx)
			if err != nil || result.Exit == nil || result.Exit.Signal != HardKill {
				t.Errorf("wait receipt: %+v, %v", result, err)
			}
		})
	}
	wg.Wait()
	if delivered.Load() != 1 {
		t.Fatalf("delivered signals=%d", delivered.Load())
	}
}

func TestUnexpectedExitAndBoundedCapture(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	child := fixtureChild(t, "exit")
	status, err := child.Wait(ctx)
	if err != nil || status.Exit == nil || status.Exit.Code != 23 || status.State != Reaped {
		t.Fatalf("exit evidence: %+v, %v", status, err)
	}
	status.Exit.Code = 0
	if child.Snapshot().Exit.Code != 23 {
		t.Fatal("a snapshot mutated internal exit evidence")
	}
	action, err := child.Stop(ctx)
	if !errors.Is(err, ErrNotRunning) || !action.DeliveredAt.IsZero() {
		t.Fatalf("already-exited child treated as graceful: %+v, %v", action, err)
	}
	output := fixtureChild(t, "output")
	if status, err = output.Wait(ctx); err != nil || !status.StreamsClosed || status.Exit == nil || status.Exit.Code != 0 {
		t.Fatalf("output fixture failed: %+v, %v", status, err)
	}
	stdout, stderr := output.Logs()
	for suffix, stream := range map[string]StreamCapture{"stdout-end": stdout, "stderr-end": stderr} {
		if len(stream.Bytes) != streamLimit || stream.DiscardedBytes != uint64(2*streamLimit+len(suffix)) || !bytes.HasSuffix(stream.Bytes, []byte(suffix)) || stream.Incomplete {
			t.Fatalf("%s: bytes=%d discarded=%d incomplete=%t", suffix, len(stream.Bytes), stream.DiscardedBytes, stream.Incomplete)
		}
		raw, err := json.Marshal(stream)
		var fields map[string]json.RawMessage
		if err != nil || json.Unmarshal(raw, &fields) != nil || len(fields) != 2 || fields["discardedBytes"] == nil || fields["incomplete"] == nil {
			t.Fatal("private output unexpectedly serialized")
		}
	}
}

func TestGracefulSignalWithNonzeroExitFails(t *testing.T) {
	child := fixtureChild(t, "term-error")
	result, err := child.Stop(context.Background())
	if !errors.Is(err, ErrUnexpectedExit) || result.DeliveredAt.IsZero() || result.Final.Exit == nil || result.Final.Exit.Code != 24 || result.Elapsed <= 0 {
		t.Fatalf("nonzero exit was not reported separately from delivery: %+v, %v", result, err)
	}
}

func TestStreamsCloseEvenWhenAWriterIsStillOpen(t *testing.T) {
	c := new(Child)
	for i := range c.streams {
		stream, writer, err := newStream()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = writer.Close(); _ = stream.reader.Close() })
		c.streams[i] = stream
		go stream.drain()
	}
	done := make(chan struct{})
	go func() { c.finishStreams(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("capture did not terminate with a writer still open")
	}
	stdout, stderr := c.Logs()
	if !stdout.Incomplete || !stderr.Incomplete {
		t.Fatal("forced pipe closure must mark both streams incomplete")
	}
}

func TestMissingWaitReceiptRevokesOwnershipWithoutSignaling(t *testing.T) {
	file, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	handle, err := startNative(fixtureConfig(t, "exit"), []*os.File{file, file, file})
	if err != nil {
		t.Fatal(err)
	}
	pid := handle.pid()
	// Simulate an outside waiter consuming this direct child's status. No
	// competing wait or signal is permitted through the public owner API.
	if _, err := handle.process.Wait(); err != nil {
		t.Fatal(err)
	}
	c := &Child{handle: handle, state: Snapshot{PID: pid, State: Running, StartedAt: time.Now()}, changed: make(chan struct{})}
	delivered, err := c.deliver(context.Background(), Term)
	if !errors.Is(err, ErrOwnershipLost) || !delivered.IsZero() || c.handle != nil || c.Snapshot().State != OwnershipLost || c.Snapshot().Exit != nil {
		t.Fatalf("outside reap was treated as ours: %+v delivery=%v err=%v", c.Snapshot(), delivered, err)
	}
}

func TestLaunchDoesNotInheritEnvironmentOrTerminalGroup(t *testing.T) {
	t.Setenv("MYCEL_LAB_PARENT_ONLY", "must-not-be-inherited")
	child := fixtureChild(t, "env")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	snap, err := child.Wait(ctx)
	stdout, _ := child.Logs()
	if err != nil || snap.Exit == nil || snap.Exit.Code != 0 || !bytes.Contains(stdout.Bytes, []byte("private-environment-and-group")) {
		t.Fatalf("launch isolation: %+v, %v", snap, err)
	}
	config := fixtureConfig(t, "env")
	config.Path = filepath.Join(config.Dir, "private-missing-binary")
	if child, err := Start(ctx, config); child != nil || err == nil || bytes.Contains([]byte(err.Error()), []byte(config.Path)) {
		t.Fatalf("spawn failure: child=%v err=%v", child != nil, err)
	}
}

func fixtureConfig(t *testing.T, mode string) Config {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return Config{Path: executable, Dir: t.TempDir(), Args: []string{"-test.run=^TestOwnerChildFixture$"}, Env: []string{"MYCEL_LAB_OWNED_TEST_CHILD=" + mode, "GORACE=atexit_sleep_ms=0"}}
}

func fixtureChild(t *testing.T, mode string) *Child {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	child, err := Start(ctx, fixtureConfig(t, mode))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, err := child.Cleanup(ctx); err != nil {
			t.Errorf("test child cleanup failed: %v", err)
		}
	})
	if mode == "term" || mode == "term-error" || mode == "ignore" {
		for ctx.Err() == nil {
			stdout, _ := child.Logs()
			if bytes.Contains(stdout.Bytes, []byte("fixture-ready")) {
				return child
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("child fixture did not come up: %+v", child.Snapshot())
	}
	return child
}
