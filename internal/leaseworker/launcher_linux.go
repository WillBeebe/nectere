//go:build linux

package leaseworker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

const (
	serviceArg = "--nectere-internal-lease-service"
	maxRequest = 1 << 20
	maxOutput  = 64 << 10
)

// The same installed binary runs as the transient service's main process.
// An inherited Unix socket carries the request and a pinned coordinator pidfd.
type serviceRequest struct {
	Spec           Spec
	Deadline       time.Time
	Unit           string
	VisibleDevices []int64 `json:"visible_devices,omitempty"`
}

func init() {
	if len(os.Args) == 2 && os.Args[1] == serviceArg {
		if err := serveWorker(); err != nil {
			fmt.Fprintln(os.Stderr, "lease worker:", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
}

// Run starts a confined process tree on the local Linux user service manager
// under a freshly generated transient unit name.
func Run(ctx context.Context, spec Spec, workspace string, deadline time.Time) (string, error) {
	unit, err := NewUnitName()
	if err != nil {
		return "", err
	}
	return RunUnit(ctx, unit, spec, workspace, deadline)
}

// RunUnit starts a confined process tree on the local Linux user service manager
// using a pre-recorded canonical transient unit name.
func RunUnit(ctx context.Context, unit string, spec Spec, workspace string, deadline time.Time) (string, error) {
	if err := ValidateUnit(unit); err != nil {
		return "", err
	}
	return RunWithGrant(ctx, spec, workspace, deadline, RuntimeGrant{Unit: unit})
}

// RunWithGrant starts a confined process tree using an optional pre-allocated
// transient unit name and accelerator device indices from an admitted reservation.
func RunWithGrant(ctx context.Context, spec Spec, workspace string, deadline time.Time, grant RuntimeGrant) (string, error) {
	if err := spec.Validate(); err != nil {
		return "", err
	}
	if _, err := formatVisibleDevices(spec, grant.VisibleDevices); err != nil {
		return "", err
	}
	if workspace != spec.Workspace || !filepath.IsAbs(workspace) || workspace != filepath.Clean(workspace) {
		return "", errors.New("worker workspace must match the approved canonical path")
	}
	if os.Geteuid() == 0 {
		return "", errors.New("lease workers require an unprivileged service account")
	}
	limit := time.Now().Add(time.Duration(spec.TimeoutSeconds) * time.Second)
	if limit.Before(deadline) {
		deadline = limit
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	deadline, _ = ctx.Deadline()
	executable, err := os.Executable()
	if err != nil {
		return "", err
	}
	if strings.ContainsAny(executable, "%$") {
		return "", errors.New("launcher path contains a systemd expansion character")
	}
	unit := grant.Unit
	if unit == "" {
		unit, err = NewUnitName()
		if err != nil {
			return "", err
		}
	} else if err := ValidateUnit(unit); err != nil {
		return "", err
	}
	req, err := json.Marshal(serviceRequest{spec, deadline, unit, append([]int64(nil), grant.VisibleDevices...)})
	if err != nil || len(req) >= maxRequest {
		return "", errors.New("invalid or oversized lease worker specification")
	}
	input, keepalive, err := coordinatorSocket()
	if err != nil {
		return "", err
	}
	defer input.Close()
	defer keepalive.Close()

	args := []string{
		"--user", "--quiet", "--wait", "--pipe", "--collect", "--service-type=exec", "--unit=" + unit,
		"-p", fmt.Sprintf("RuntimeMaxSec=%dus", max(1, time.Until(deadline).Microseconds())),
		"-p", "KillMode=control-group", "-p", "KillSignal=SIGKILL", "-p", "TimeoutStopSec=1s",
		"-p", fmt.Sprintf("MemoryMax=%d", spec.MemoryBytes), "-p", "MemorySwapMax=0",
		"-p", fmt.Sprintf("CPUQuota=%d%%", spec.CPUPercent), "-p", fmt.Sprintf("TasksMax=%d", maxTasks),
		"-p", "OOMPolicy=kill", "-p", "NoNewPrivileges=yes", "-p", "LimitCORE=0",
		"-p", "RestrictRealtime=yes", "-p", "SystemCallArchitectures=native",
		"-p", "RestrictAddressFamilies=AF_UNIX AF_NETLINK AF_INET AF_INET6",
		"-p", "SystemCallFilter=~@keyring bpf perf_event_open io_uring_setup",
	}
	if spec.MaxOpenFiles > 0 {
		args = append(args, "-p", fmt.Sprintf("LimitNOFILE=%d", spec.MaxOpenFiles))
	}
	args = append(args, "--", executable, serviceArg)
	cmd := exec.CommandContext(ctx, "/usr/bin/systemd-run", args...)
	cmd.Stdin = input
	output, diagnostic := &boundedOutput{}, &boundedOutput{}
	cmd.Stdout, cmd.Stderr = output, diagnostic
	cmd.WaitDelay = 2 * time.Second
	cmd.Cancel = func() error {
		_ = keepalive.Close()
		stopCtx, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if err := exec.CommandContext(stopCtx, "/usr/bin/systemctl", "--user", "stop", unit).Run(); err != nil {
			return cmd.Process.Kill()
		}
		return nil
	}
	if err := cmd.Start(); err != nil {
		return "", fmt.Errorf("start lease worker service: %w", err)
	}
	_ = input.Close()
	_, writeErr := keepalive.Write(append(req, '\n'))
	err = cmd.Wait()
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if err != nil {
		result := output.String()
		if !utf8.ValidString(result) {
			result = ""
		}
		return result, fmt.Errorf("lease worker service: %w%s", err, diagnostic.summary())
	}
	if writeErr != nil {
		return "", writeErr
	}
	result := output.String()
	if !utf8.ValidString(result) {
		return "", errors.New("worker stdout must contain UTF-8 text")
	}
	return result, nil
}

type boundedOutput struct {
	buf       bytes.Buffer
	truncated bool
}

func (b *boundedOutput) Write(p []byte) (int, error) {
	n := min(len(p), maxOutput-b.buf.Len())
	_, _ = b.buf.Write(p[:n])
	b.truncated = b.truncated || n < len(p)
	return len(p), nil
}

func trimTrailingPartialRune(raw []byte) []byte {
	for i := max(0, len(raw)-utf8.UTFMax+1); i < len(raw); i++ {
		if utf8.RuneStart(raw[i]) && !utf8.FullRune(raw[i:]) {
			return raw[:i]
		}
	}
	return raw
}

func (b *boundedOutput) String() string {
	if b.truncated {
		return string(trimTrailingPartialRune(b.buf.Bytes())) + "\n[output truncated]"
	}
	return b.buf.String()
}

func (b *boundedOutput) summary() string {
	if b == nil {
		return ""
	}
	s := strings.TrimSpace(b.buf.String())
	if s == "" {
		return ""
	}
	if len(s) > 1024 {
		s = string(trimTrailingPartialRune([]byte(s[:1024]))) + "..."
	}
	return ": " + strconv.QuoteToASCII(s)
}

func serveWorker() error {
	if os.Geteuid() == 0 {
		return errors.New("refusing a privileged worker service")
	}
	socket := int(os.Stdin.Fd())
	pidfd, err := receiveCoordinator(socket)
	if err != nil {
		return fmt.Errorf("receive coordinator process handle: %w", err)
	}
	defer unix.Close(pidfd)
	reader := bufio.NewReaderSize(os.Stdin, maxRequest)
	line, err := reader.ReadSlice('\n')
	if err != nil {
		return fmt.Errorf("read lease service request: %w", err)
	}
	var req serviceRequest
	if err := json.Unmarshal(line, &req); err != nil {
		return err
	}
	if err := ValidateUnit(req.Unit); err != nil {
		return err
	}
	if err := req.Spec.Validate(); err != nil {
		return err
	}
	if err := verifyCgroup(req); err != nil {
		return err
	}
	ctx, cancel := context.WithDeadline(context.Background(), req.Deadline)
	defer cancel()
	stopWatch, err := watchCoordinator(socket, pidfd, cancel)
	if err != nil {
		return err
	}
	defer stopWatch()
	worker := make(chan error, 1)
	go func() { worker <- runSandbox(ctx, req.Spec, req.VisibleDevices) }()
	select {
	case err := <-worker:
		return err
	case <-ctx.Done():
		// Exit the service's main process immediately. systemd owns the
		// whole cgroup and kills it even if an orphan still owns a pipe.
		return ctx.Err()
	}
}

// The system manager can silently ignore unavailable controllers. Verify the
// kernel's effective local limits inside the unit before allowing any work.
func verifyCgroup(req serviceRequest) error {
	var fs unix.Statfs_t
	if err := unix.Statfs("/sys/fs/cgroup", &fs); err != nil {
		return fmt.Errorf("stat cgroup v2 filesystem: %w", err)
	}
	if fs.Type != unix.CGROUP2_SUPER_MAGIC {
		return errors.New("lease worker requires a mounted cgroup v2 filesystem at /sys/fs/cgroup")
	}
	data, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return err
	}
	trimmed := strings.TrimSpace(string(data))
	cgPath, ok := strings.CutPrefix(trimmed, "0::")
	if !ok || !filepath.IsAbs(cgPath) || strings.ContainsAny(cgPath, "\n\r") {
		return errors.New("lease worker requires its own cgroup v2 systemd service")
	}
	dir := filepath.Join("/sys/fs/cgroup", cgPath)
	return verifyCgroupValues(trimmed, req.Unit, req.Spec, func(name string) ([]byte, error) {
		return os.ReadFile(filepath.Join(dir, name))
	})
}

// UnitActive reports whether a transient lease-worker systemd user unit is
// still running. When systemd cannot be queried or returns an unrecognized
// state, it returns (false, false) so restart reconciliation fails closed.
func UnitActive(ctx context.Context, unit string) (active bool, known bool) {
	if err := ValidateUnit(unit); err != nil {
		return false, false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}
	out, err := exec.CommandContext(ctx, "/usr/bin/systemctl", "--user", "is-active", unit).Output()
	state := strings.TrimSpace(string(out))
	switch state {
	case "active", "activating", "reloading", "deactivating", "refreshing":
		return true, true
	case "inactive", "failed":
		return false, true
	default:
		if err == nil && state != "" {
			return true, true
		}
		return false, false
	}
}
