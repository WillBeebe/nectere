//go:build linux

package bootstrap

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// ProbeLinuxConfinement checks whether this Linux host satisfies the strict
// Revision 5 §3 confinement prerequisites (non-root user, executable
// systemd-run/systemctl/bwrap, mounted cgroup v2 root, and user systemd cgroup
// subtree delegating cpu, memory, and pids controllers).
func ProbeLinuxConfinement(ctx context.Context) error {
	if os.Geteuid() == 0 {
		return fmt.Errorf("%w: Linux confinement refuses root (euid 0)", supervisor.ErrUnsupportedEnforcement)
	}
	for _, bin := range []string{"/usr/bin/systemd-run", "/usr/bin/systemctl", "/usr/bin/bwrap"} {
		info, err := os.Stat(bin)
		if err != nil {
			return fmt.Errorf("%w: required binary %q unavailable: %v", supervisor.ErrUnsupportedEnforcement, bin, err)
		}
		if !info.Mode().IsRegular() || info.Mode()&0o111 == 0 {
			return fmt.Errorf("%w: required binary %q is not executable", supervisor.ErrUnsupportedEnforcement, bin)
		}
	}
	var fsStat unix.Statfs_t
	if err := unix.Statfs("/sys/fs/cgroup", &fsStat); err != nil {
		return fmt.Errorf("%w: stat /sys/fs/cgroup: %v", supervisor.ErrUnsupportedEnforcement, err)
	}
	if fsStat.Type != unix.CGROUP2_SUPER_MAGIC {
		return fmt.Errorf("%w: /sys/fs/cgroup is not cgroup v2", supervisor.ErrUnsupportedEnforcement)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	subtree, err := resolveLinuxUserCgroupSubtree(ctx)
	if err != nil {
		return fmt.Errorf("%w: %v", supervisor.ErrUnsupportedEnforcement, err)
	}
	raw, err := os.ReadFile(filepath.Join(subtree, "cgroup.controllers"))
	if err != nil {
		return fmt.Errorf("%w: read %s/cgroup.controllers: %v", supervisor.ErrUnsupportedEnforcement, subtree, err)
	}
	have := make(map[string]struct{})
	for _, f := range strings.Fields(string(raw)) {
		have[f] = struct{}{}
	}
	for _, req := range []string{"cpu", "memory", "pids"} {
		if _, ok := have[req]; !ok {
			return fmt.Errorf("%w: user cgroup %q missing delegated controller %q (have: %s)",
				supervisor.ErrUnsupportedEnforcement, subtree, req, strings.TrimSpace(string(raw)))
		}
	}
	return nil
}

func resolveLinuxUserCgroupSubtree(ctx context.Context) (string, error) {
	cmd := exec.CommandContext(ctx, "/usr/bin/systemctl", "--user", "show", "--no-pager", "--property=ControlGroup", "--", "-.slice")
	var out, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return "", fmt.Errorf("systemctl --user unavailable: %w (%s)", err, msg)
		}
		return "", fmt.Errorf("systemctl --user unavailable: %w", err)
	}
	for _, rawLine := range strings.Split(out.String(), "\n") {
		if cg, ok := strings.CutPrefix(strings.TrimSpace(rawLine), "ControlGroup="); ok && cg != "" {
			clean := path.Clean(cg)
			if path.IsAbs(clean) && !strings.HasPrefix(clean, "/..") && clean != "/" {
				return filepath.Join("/sys/fs/cgroup", strings.TrimPrefix(clean, "/")), nil
			}
		}
	}
	return "", fmt.Errorf("systemctl --user did not report a user cgroup subtree")
}

// DetectParentLimits reads bounded physical CPU and total memory parent limits
// on Linux from runtime.NumCPU(), /proc/meminfo (MemTotal, NEVER MemAvailable
// or MemFree), and any finite cgroup v2 cpu.max / memory.max ancestor quotas.
// Returned limits are strictly CPU/RAM-only (zero accelerators).
func DetectParentLimits(ctx context.Context) (contract.ResourceVector, error) {
	return detectParentLimitsFromPaths(ctx, "/proc/meminfo", "/proc/self/cgroup", "/sys/fs/cgroup")
}

func detectParentLimitsFromPaths(_ context.Context, meminfoPath, selfCgroupPath, cgroupRoot string) (contract.ResourceVector, error) {
	cpus := runtime.NumCPU()
	if cpus <= 0 {
		return contract.ResourceVector{}, fmt.Errorf("%w: unable to detect positive host CPU count", contract.ErrUnboundedEnvelope)
	}
	cpuMilli := int64(cpus) * 1000

	memTotalMiB, err := readLinuxMemTotalMiB(meminfoPath)
	if err != nil {
		return contract.ResourceVector{}, fmt.Errorf("%w: %v", contract.ErrUnboundedEnvelope, err)
	}

	if rel, ok := readLinuxCgroupV2RelPath(selfCgroupPath); ok {
		if cgCPU, hasCPU := readCgroupV2MinCPUMilli(cgroupRoot, rel); hasCPU && cgCPU > 0 && cgCPU < cpuMilli {
			cpuMilli = cgCPU
		}
		if cgMem, hasMem := readCgroupV2MinMemoryMiB(cgroupRoot, rel); hasMem && cgMem > 0 && cgMem < memTotalMiB {
			memTotalMiB = cgMem
		}
	}

	return contract.ResourceVector{
		CPUMilli:  cpuMilli,
		MemoryMiB: memTotalMiB,
	}, nil
}

func readLinuxMemTotalMiB(meminfoPath string) (int64, error) {
	f, err := os.Open(meminfoPath)
	if err != nil {
		return 0, fmt.Errorf("open %s: %w", meminfoPath, err)
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0, fmt.Errorf("malformed MemTotal line in %s", meminfoPath)
		}
		kb, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil || kb <= 0 {
			return 0, fmt.Errorf("invalid MemTotal value %q in %s", fields[1], meminfoPath)
		}
		mib := kb / 1024
		if mib <= 0 {
			return 0, fmt.Errorf("MemTotal too small (%d kB)", kb)
		}
		return mib, nil
	}
	if err := sc.Err(); err != nil {
		return 0, fmt.Errorf("scan %s: %w", meminfoPath, err)
	}
	return 0, fmt.Errorf("MemTotal not found in %s", meminfoPath)
}

func readLinuxCgroupV2RelPath(selfCgroupPath string) (string, bool) {
	raw, err := os.ReadFile(selfCgroupPath)
	if err != nil {
		return "", false
	}
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "0::") {
			continue
		}
		rel := strings.TrimPrefix(line, "0::")
		rel = strings.TrimPrefix(filepath.Clean("/"+rel), "/")
		return rel, true
	}
	return "", false
}

func cgroupAncestorDirs(cgroupRoot, rel string) []string {
	root := filepath.Clean(cgroupRoot)
	var dirs []string
	cur := root
	if rel != "" && rel != "." {
		cur = filepath.Join(root, rel)
	}
	for {
		dirs = append(dirs, cur)
		if cur == root || cur == "/" || cur == "." {
			break
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return dirs
}

func readCgroupV2MinCPUMilli(cgroupRoot, rel string) (int64, bool) {
	var (
		best  int64
		found bool
	)
	for _, dir := range cgroupAncestorDirs(cgroupRoot, rel) {
		raw, err := os.ReadFile(filepath.Join(dir, "cpu.max"))
		if err != nil {
			continue
		}
		fields := strings.Fields(strings.TrimSpace(string(raw)))
		if len(fields) < 2 || fields[0] == "max" {
			continue
		}
		quota, err1 := strconv.ParseInt(fields[0], 10, 64)
		period, err2 := strconv.ParseInt(fields[1], 10, 64)
		if err1 != nil || err2 != nil || quota <= 0 || period <= 0 {
			continue
		}
		milli := (quota * 1000) / period
		if milli <= 0 {
			milli = 1
		}
		if !found || milli < best {
			best = milli
			found = true
		}
	}
	return best, found
}

func readCgroupV2MinMemoryMiB(cgroupRoot, rel string) (int64, bool) {
	var (
		best  int64
		found bool
	)
	for _, dir := range cgroupAncestorDirs(cgroupRoot, rel) {
		raw, err := os.ReadFile(filepath.Join(dir, "memory.max"))
		if err != nil {
			continue
		}
		s := strings.TrimSpace(string(raw))
		if s == "" || s == "max" {
			continue
		}
		bytes, err := strconv.ParseInt(s, 10, 64)
		if err != nil || bytes <= 0 {
			continue
		}
		mib := bytes / (1024 * 1024)
		if mib <= 0 {
			mib = 1
		}
		if !found || mib < best {
			best = mib
			found = true
		}
	}
	return best, found
}
