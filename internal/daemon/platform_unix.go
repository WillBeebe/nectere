//go:build !windows

package daemon

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func isProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

func cmdlineMatchesDaemon(args []string) bool {
	for _, arg := range args {
		a := strings.TrimSpace(arg)
		if a == "" {
			continue
		}
		if a == "--daemon" {
			return true
		}
		base := strings.ToLower(filepath.Base(a))
		if strings.Contains(base, "dag-runner") {
			return true
		}
	}
	return false
}

// pidLooksLikeDaemon verifies via procfs (Linux) or ps (macOS/BSD) that an
// alive PID whose /api/health probe failed actually belongs to a dag-runner
// (or --daemon helper) process rather than an unrelated reused PID. Fails
// closed (returns false) when the command line cannot be inspected.
func pidLooksLikeDaemon(pid int) bool {
	if pid <= 0 {
		return false
	}
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err == nil {
		if len(raw) == 0 {
			return false
		}
		parts := bytes.Split(raw, []byte{0})
		args := make([]string, 0, len(parts))
		for _, p := range parts {
			if len(p) > 0 {
				args = append(args, string(p))
			}
		}
		return cmdlineMatchesDaemon(args)
	}
	if _, statErr := os.Stat("/proc"); statErr == nil {
		// /proc exists (Linux) but this PID's cmdline is unreadable (EACCES/ESRCH).
		return false
	}
	// Non-procfs Unix (e.g. macOS/BSD): fall back to bounded ps inspection.
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	out, psErr := exec.CommandContext(ctx, "ps", "-p", strconv.Itoa(pid), "-o", "command=").Output()
	if psErr != nil {
		return false
	}
	return cmdlineMatchesDaemon(strings.Fields(string(out)))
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
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) && !errors.Is(err, syscall.EINTR) {
			_ = f.Close()
			return nil, fmt.Errorf("flock %q: %w", lockPath, err)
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
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	_ = f.Close()
}

func setDetachedSysProcAttr(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
}

func terminateProcess(pid int) error {
	return syscall.Kill(pid, syscall.SIGTERM)
}

func killProcess(pid int) error {
	return syscall.Kill(pid, syscall.SIGKILL)
}

func isProcessNotFoundErr(err error) bool {
	return errors.Is(err, syscall.ESRCH)
}
