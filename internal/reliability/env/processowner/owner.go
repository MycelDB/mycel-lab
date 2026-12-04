// Package processowner manages one direct child per handle. It deliberately
// has no PID adoption, group signaling, or scenario/daemon configuration.
package processowner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const (
	pollInterval = 5 * time.Millisecond
	drainLimit   = 250 * time.Millisecond
	stopLimit    = 5 * time.Second
	killLimit    = 2 * time.Second
	stateLimit   = 2 * time.Second
)

var (
	ErrUnsupportedPlatform = errors.New("direct child ownership requires Linux or macOS")
	ErrOwnershipLost       = errors.New("unable to prove direct child ownership or reap")
	ErrNotRunning          = errors.New("child is no longer running")
	ErrWrongState          = errors.New("child is not in the required process state")
	ErrUnexpectedExit      = errors.New("child exit did not match requested termination")
)

type State string

const (
	Running       State = "running"
	Paused        State = "paused"
	Reaped        State = "reaped"
	OwnershipLost State = "ownership-unknown"
)

type Signal string

const (
	Term     Signal = "SIGTERM"
	HardKill Signal = "SIGKILL"
	Suspend  Signal = "SIGSTOP"
	Continue Signal = "SIGCONT"
)

// Config is already resolved by the caller. No shell, PATH lookup, or inherited
// environment is used. Stdin is disconnected from the terminal.
type Config struct {
	Path string
	Args []string
	Dir  string
	Env  []string
}

type Exit struct {
	Code   int    `json:"code"` // -1 when terminated by a signal
	Signal Signal `json:"signal,omitempty"`
}

type Snapshot struct {
	PID           int           `json:"pid"` // diagnostic only, never a control input
	State         State         `json:"state"`
	StartedAt     time.Time     `json:"startedAt"`
	ObservedAt    time.Time     `json:"observedAt"`
	SinceStart    time.Duration `json:"observationElapsedNanos"`
	Exit          *Exit         `json:"exit,omitempty"`
	StreamsClosed bool          `json:"streamsClosed"`
}

type Action struct {
	Signal      Signal        `json:"signal"`
	RequestedAt time.Time     `json:"requestedAt"`
	DeliveredAt time.Time     `json:"deliveredAt,omitzero"` // signal syscall returned success
	CompletedAt time.Time     `json:"completedAt"`
	Elapsed     time.Duration `json:"elapsedNanos"`
	Final       Snapshot      `json:"final"`
	Error       string        `json:"error,omitempty"`
}

type Cleanup struct {
	Resume   *Action  `json:"resume,omitempty"`
	Graceful *Action  `json:"graceful,omitempty"`
	Forced   *Action  `json:"forced,omitempty"`
	Final    Snapshot `json:"final"`
}

// A Child owns one launch generation. The signal and wait syscalls share mu;
// in particular no caller can signal between a terminal wait consuming the
// PID and revocation of the owner's native handle. Never expose that handle.
type Child struct {
	mu      sync.Mutex
	handle  *nativeChild
	state   Snapshot
	changed chan struct{}
	done    chan struct{}
	op      chan struct{}
	streams [2]*stream
}

func Start(ctx context.Context, config Config) (*Child, error) {
	if !supportedPlatform {
		return nil, ErrUnsupportedPlatform
	}
	if !filepath.IsAbs(config.Path) || !filepath.IsAbs(config.Dir) {
		return nil, errors.New("child executable and working directory must use absolute paths")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	input, err := os.Open(os.DevNull)
	if err != nil {
		return nil, fmt.Errorf("open child stdin: %w", err)
	}
	defer input.Close()
	stdout, stdoutWriter, err := newStream()
	if err != nil {
		return nil, fmt.Errorf("open child stdout: %w", err)
	}
	defer stdoutWriter.Close()
	stderr, stderrWriter, err := newStream()
	if err != nil {
		_ = stdout.reader.Close()
		return nil, fmt.Errorf("open child stderr: %w", err)
	}
	defer stderrWriter.Close()
	if err := ctx.Err(); err != nil {
		_ = stdout.reader.Close()
		_ = stderr.reader.Close()
		return nil, err
	}

	handle, err := startNative(config, []*os.File{input, stdoutWriter, stderrWriter})
	if err != nil {
		_ = stdout.reader.Close()
		_ = stderr.reader.Close()
		// The selected binary and working paths are private inputs.
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			err = pathErr.Err
		}
		return nil, fmt.Errorf("start direct child: %w", err)
	}
	// Once fork succeeds, return the owner even if ctx was canceled during
	// fork. The caller must register and clean it up on a fresh context.
	now := time.Now()
	c := &Child{
		handle: handle, state: Snapshot{PID: handle.pid(), State: Running, StartedAt: now, ObservedAt: now},
		changed: make(chan struct{}), done: make(chan struct{}), op: make(chan struct{}, 1), streams: [2]*stream{stdout, stderr},
	}
	go stdout.drain()
	go stderr.drain()
	go c.monitor()
	return c, nil
}

// Snapshot is a copy of the last kernel observation, not a readiness probe.
func (c *Child) Snapshot() Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.state
	if out.Exit != nil {
		exit := *out.Exit
		out.Exit = &exit
	}
	return out
}

// Wait observes termination without sending a signal. Success means the child
// was reaped and the two capture pipes are closed; inspect Exit for its status.
func (c *Child) Wait(ctx context.Context) (Snapshot, error) {
	select {
	case <-c.done:
		s := c.Snapshot()
		if s.State != Reaped {
			return s, ErrOwnershipLost
		}
		return s, nil
	case <-ctx.Done():
		return c.Snapshot(), ctx.Err()
	}
}

func (c *Child) Pause(ctx context.Context) (Action, error)  { return c.run(ctx, Suspend, stateLimit) }
func (c *Child) Resume(ctx context.Context) (Action, error) { return c.run(ctx, Continue, stateLimit) }
func (c *Child) Stop(ctx context.Context) (Action, error)   { return c.run(ctx, Term, stopLimit) }
func (c *Child) Kill(ctx context.Context) (Action, error)   { return c.run(ctx, HardKill, killLimit) }

func (c *Child) run(ctx context.Context, sig Signal, limit time.Duration) (Action, error) {
	requested := time.Now()
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	if err := c.take(ctx); err != nil {
		out := Action{Signal: sig, RequestedAt: requested}
		c.completeAction(&out, err)
		return out, err
	}
	defer c.releaseOperation()
	return c.act(ctx, sig, requested)
}

func (c *Child) completeAction(out *Action, err error) {
	out.Final, out.CompletedAt = c.Snapshot(), time.Now()
	out.Elapsed = out.CompletedAt.Sub(out.RequestedAt)
	if err != nil {
		out.Error = err.Error()
	}
}

func (c *Child) take(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case c.op <- struct{}{}:
		return nil
	}
}

func (c *Child) releaseOperation() { <-c.op }

func (c *Child) act(ctx context.Context, sig Signal, requested time.Time) (out Action, err error) {
	out.Signal, out.RequestedAt = sig, requested
	defer func() { c.completeAction(&out, err) }()
	if out.DeliveredAt, err = c.deliver(ctx, sig); err != nil {
		return out, err
	}
	switch sig {
	case Suspend:
		return out, c.waitState(ctx, Paused)
	case Continue:
		return out, c.waitState(ctx, Running)
	default:
		snap, err := c.Wait(ctx)
		if err != nil {
			return out, err
		}
		if (sig == Term && (snap.Exit.Code != 0 || snap.Exit.Signal != "")) || (sig == HardKill && snap.Exit.Signal != HardKill) {
			return out, ErrUnexpectedExit
		}
		return out, nil
	}
}

func (c *Child) deliver(ctx context.Context, sig Signal) (time.Time, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	// Check for a pending exit (or stop/continue status) before signaling.
	c.observeLocked()
	if c.handle == nil {
		if c.state.State == OwnershipLost {
			return time.Time{}, ErrOwnershipLost
		}
		return time.Time{}, ErrNotRunning
	}
	if (sig == Term || sig == Suspend) && c.state.State != Running || sig == Continue && c.state.State != Paused {
		return time.Time{}, ErrWrongState
	}
	if err := c.handle.signal(sig); err != nil {
		return time.Time{}, fmt.Errorf("deliver %s: %w", sig, err)
	}
	return time.Now(), nil
}

func (c *Child) waitState(ctx context.Context, want State) error {
	for {
		c.mu.Lock()
		state, changed := c.state.State, c.changed
		c.mu.Unlock()
		switch state {
		case want:
			return nil
		case Reaped:
			return ErrNotRunning
		case OwnershipLost:
			return ErrOwnershipLost
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Cleanup tries graceful shutdown and reserves a separate window to force
// termination if necessary. A nil error means verified absence of this child
// and its handles, not that graceful shutdown succeeded. A caller whose run
// was canceled should supply a fresh bounded cleanup context.
func (c *Child) Cleanup(ctx context.Context) (out Cleanup, err error) {
	ctx, cancel := context.WithTimeout(ctx, stopLimit+killLimit)
	defer cancel()
	defer func() { out.Final = c.Snapshot() }()
	if err := c.take(ctx); err != nil {
		return out, err
	}
	defer c.releaseOperation()
	if c.isTerminal() {
		_, err := c.Wait(ctx)
		return out, err
	}
	deadline, _ := ctx.Deadline()
	grace, cancelGrace := context.WithDeadline(ctx, deadline.Add(-min(killLimit, time.Until(deadline)/2)))
	if c.Snapshot().State == Paused {
		action, _ := c.act(grace, Continue, time.Now())
		out.Resume = &action
	}
	if !c.isTerminal() {
		action, _ := c.act(grace, Term, time.Now())
		out.Graceful = &action
	}
	cancelGrace()
	if !c.isTerminal() {
		force, cancelForce := context.WithTimeout(ctx, killLimit)
		action, forceErr := c.act(force, HardKill, time.Now())
		out.Forced = &action
		cancelForce()
		if !c.isTerminal() {
			return out, fmt.Errorf("cleanup did not verify a reap: %w", forceErr)
		}
	}
	_, err = c.Wait(ctx)
	return out, err
}

func (c *Child) isTerminal() bool {
	s := c.Snapshot().State
	return s == Reaped || s == OwnershipLost
}

func (c *Child) monitor() {
	tick := time.NewTicker(pollInterval)
	defer tick.Stop()
	for {
		c.mu.Lock()
		c.observeLocked()
		terminal := c.handle == nil
		c.mu.Unlock()
		if terminal {
			break
		}
		<-tick.C
	}
	c.finishStreams()
	c.mu.Lock()
	c.state.StreamsClosed = true
	c.mu.Unlock()
	close(c.done)
}

func (c *Child) observeLocked() {
	if c.handle == nil {
		return
	}
	state, exit, err := c.handle.poll()
	if err != nil {
		// ECHILD (or another unrecoverable wait error) is not an exit
		// receipt. Revoke authority and leave cleanup unverified.
		state = OwnershipLost
	}
	if state == "" || state == c.state.State {
		return
	}
	if state == Reaped || state == OwnershipLost {
		c.handle.release()
		c.handle = nil
	}
	c.state.State, c.state.Exit, c.state.ObservedAt = state, exit, time.Now()
	c.state.SinceStart = c.state.ObservedAt.Sub(c.state.StartedAt)
	close(c.changed)
	c.changed = make(chan struct{})
}
