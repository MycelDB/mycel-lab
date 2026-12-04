//go:build linux || darwin

package processowner

import (
	"errors"
	"os"
	"syscall"
)

const supportedPlatform = true

type nativeChild struct{ process *os.Process }

func startNative(config Config, files []*os.File) (*nativeChild, error) {
	p, err := os.StartProcess(config.Path, append([]string{config.Path}, config.Args...), &os.ProcAttr{
		Dir: config.Dir, Env: append([]string{}, config.Env...), Files: files,
		// Isolate terminal interrupts. The owner still signals only this
		// direct child, never its process group.
		Sys: &syscall.SysProcAttr{Setpgid: true},
	})
	if err != nil {
		return nil, err
	}
	return &nativeChild{process: p}, nil
}

func (p *nativeChild) pid() int { return p.process.Pid }

func (p *nativeChild) release() { _ = p.process.Release() }

func (p *nativeChild) signal(s Signal) error {
	switch s {
	case Term:
		return p.process.Signal(syscall.SIGTERM)
	case HardKill:
		return p.process.Signal(syscall.SIGKILL)
	case Suspend:
		return p.process.Signal(syscall.SIGSTOP)
	case Continue:
		return p.process.Signal(syscall.SIGCONT)
	default:
		return errors.New("unsupported child signal")
	}
}

func (p *nativeChild) poll() (State, *Exit, error) {
	// Request stop and continuation separately: Darwin's wait status for
	// SIGSTOP may alias its continuation encoding. The requested flag tells
	// us which nonterminal notification the kernel returned.
	for _, option := range []struct {
		flag  int
		state State
	}{{syscall.WUNTRACED, Paused}, {syscall.WCONTINUED, Running}} {
		var status syscall.WaitStatus
		pid, err := syscall.Wait4(p.pid(), &status, syscall.WNOHANG|option.flag, nil)
		if errors.Is(err, syscall.EINTR) {
			return "", nil, nil
		}
		if err != nil {
			return "", nil, err
		}
		if pid == 0 {
			continue
		}
		if pid != p.pid() {
			return "", nil, ErrOwnershipLost
		}
		if status.Exited() {
			return Reaped, &Exit{Code: status.ExitStatus()}, nil
		}
		if status.Signaled() {
			sig := Signal(status.Signal().String())
			switch status.Signal() {
			case syscall.SIGTERM:
				sig = Term
			case syscall.SIGKILL:
				sig = HardKill
			}
			return Reaped, &Exit{Code: -1, Signal: sig}, nil
		}
		return option.state, nil, nil
	}
	return "", nil, nil
}
