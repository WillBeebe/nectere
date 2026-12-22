//go:build windows

package daemon

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"
	"unsafe"
)

const (
	winProcessQueryLimitedInfo = 0x1000
	winStillActive             = 259
	winDetachedProcess         = 0x00000008
	winLockfileExclusive       = 0x00000002
	winLockfileFailImmediately = 0x00000001
	winErrLockViolation        = syscall.Errno(33)
)

var (
	modKernel32      = syscall.NewLazyDLL("kernel32.dll")
	procLockFileEx   = modKernel32.NewProc("LockFileEx")
	procUnlockFileEx = modKernel32.NewProc("UnlockFileEx")
)

func isProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	h, err := syscall.OpenProcess(winProcessQueryLimitedInfo, false, uint32(pid))
	if err != nil {
		h, err = syscall.OpenProcess(syscall.PROCESS_QUERY_INFORMATION, false, uint32(pid))
		if err != nil {
			return false
		}
	}
	defer syscall.CloseHandle(h)
	var code uint32
	if err := syscall.GetExitCodeProcess(h, &code); err != nil {
		return false
	}
	return code == winStillActive
}

func pidLooksLikeDaemon(_ int) bool {
	// Fail closed when health probing fails on Windows so Stop never signals
	// an unverified reused PID.
	return false
}

func acquireFlock(ctx context.Context, lockPath string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o700); err != nil {
		return nil, fmt.Errorf("create lock dir: %w", err)
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open daemon lock %q: %w", lockPath, err)
	}
	for {
		var ol syscall.Overlapped
		r1, _, e1 := procLockFileEx.Call(
			f.Fd(),
			uintptr(winLockfileExclusive|winLockfileFailImmediately),
			0,
			1,
			0,
			uintptr(unsafe.Pointer(&ol)),
		)
		if r1 != 0 {
			return f, nil
		}
		if e1 != winErrLockViolation && e1 != syscall.ERROR_IO_PENDING {
			_ = f.Close()
			return nil, fmt.Errorf("lock %q: %w", lockPath, e1)
		}
		select {
		case <-ctx.Done():
			_ = f.Close()
			return nil, ctx.Err()
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func releaseFlock(f *os.File) {
	if f == nil {
		return
	}
	var ol syscall.Overlapped
	_, _, _ = procUnlockFileEx.Call(
		f.Fd(),
		0,
		1,
		0,
		uintptr(unsafe.Pointer(&ol)),
	)
	_ = f.Close()
}

func setDetachedSysProcAttr(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{
		CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP | winDetachedProcess,
		HideWindow:    true,
	}
}

func terminateProcess(pid int) error {
	p, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return p.Kill()
}

func killProcess(pid int) error {
	return terminateProcess(pid)
}

func isProcessNotFoundErr(err error) bool {
	return errors.Is(err, os.ErrProcessDone)
}
