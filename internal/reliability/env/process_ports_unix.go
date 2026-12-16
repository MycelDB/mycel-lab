//go:build linux || darwin

package env

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
)

// Stable per-user slots coordinate Lab instances, even with different TMPDIRs.
// Never unlink a slot: another allocation could otherwise lock a new inode.
func reserveProcessPort(ctx context.Context) (*processPort, error) {
	dir := filepath.Join("/tmp", "mycel-lab-ports-"+strconv.Itoa(os.Geteuid()))
	if err := os.Mkdir(dir, 0o700); err != nil && !os.IsExist(err) {
		return nil, errors.New("create private process port lock directory")
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0o700 || !ownedProcessFile(info) {
		return nil, errors.New("process port lock directory is not private and owned")
	}
	for attempt := 0; attempt < 32; attempt++ {
		listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
		if err != nil {
			return nil, errors.New("reserve loopback process port")
		}
		slot := filepath.Join(dir, strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
		fd, err := syscall.Open(slot, syscall.O_CREAT|syscall.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0o600)
		if err != nil {
			_ = listener.Close()
			return nil, errors.New("open private process port lock")
		}
		file := os.NewFile(uintptr(fd), "process-port-slot")
		info, err := file.Stat()
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 || !ownedProcessFile(info) || info.Sys().(*syscall.Stat_t).Nlink != 1 {
			_ = file.Close()
			_ = listener.Close()
			return nil, errors.New("process port lock is not a private owned file")
		}
		err = syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return &processPort{addr: listener.Addr().String(), listener: listener, lock: file}, nil
		}
		_ = file.Close()
		_ = listener.Close()
		if !errors.Is(err, syscall.EWOULDBLOCK) || ctx.Err() != nil {
			return nil, errors.New("lease process port")
		}
	}
	return nil, errors.New("no unleased process port found")
}

func ownedProcessFile(info os.FileInfo) bool {
	return info.Sys().(*syscall.Stat_t).Uid == uint32(os.Geteuid())
}
