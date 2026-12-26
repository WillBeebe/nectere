//go:build linux

package leaseworker

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

func runSandbox(ctx context.Context, spec Spec, visibleDevices []int64) error {
	cudaVisible, err := formatVisibleDevices(spec, visibleDevices)
	if err != nil {
		return err
	}
	locked, err := lockWorkspace(spec.Workspace)
	if err != nil {
		return err
	}
	defer closeFiles(locked)
	root := locked[len(locked)-1]
	mountArgs, extra, err := workspaceBindings(ctx, spec, root)
	if err != nil {
		return err
	}
	defer closeFiles(extra)
	if err := validateWorkspaceFariWireBinding(spec); err != nil {
		return err
	}

	args := buildSandboxBaseArgs(spec, cudaVisible)
	// Provide only installed runtime binaries, libraries, headers, and shared
	// toolchain data (such as /usr/share/go-* and /usr/share/zoneinfo). User
	// homes, runtime sockets, /etc, and the host's cgroup hierarchy stay outside.
	for _, path := range runtimePaths {
		if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
			continue
		} else if err != nil {
			return err
		}
		if spec.WorkspaceScopes != nil {
			canonical, err := filepath.EvalSymlinks(path)
			if err != nil {
				return err
			}
			if within(spec.Workspace, canonical) || within(canonical, spec.Workspace) {
				return fmt.Errorf("runtime mount %q overlaps the scoped workspace", path)
			}
		}
		args = append(args, "--ro-bind", path, path)
	}
	args = append(args, mountArgs...)
	args, extraMounts, err := appendSandboxExtraMountArgs(args, spec, len(extra))
	if err != nil {
		return err
	}
	defer func() { closeFiles(extraMounts) }()
	extra = append(extra, extraMounts...)
	filter, err := workerSocketFilter()
	if err != nil {
		return err
	}
	defer filter.Close()
	args = append(args, "--seccomp", strconv.Itoa(3+len(extra)))
	extra = append(extra, filter)
	status, statusWriter, err := os.Pipe()
	if err != nil {
		return err
	}
	defer status.Close()
	args = append(args, "--json-status-fd", strconv.Itoa(3+len(extra)))
	extra = append(extra, statusWriter)
	args = append(args, "--remount-ro", "/", "--chdir", "/workspace", "--")
	args = append(args, spec.Command...)
	cmd := exec.CommandContext(ctx, "/usr/bin/bwrap", args...)
	cmd.Env = []string{"PATH=/usr/bin:/bin"}
	cmd.ExtraFiles = extra
	diagnostic := &boundedOutput{}
	cmd.Stdout, cmd.Stderr = os.Stdout, diagnostic
	runErr := cmd.Run()
	_ = statusWriter.Close()
	if err := ctx.Err(); err != nil {
		return err
	}
	// Only bubblewrap holds the status writer, which emits two small records.
	// An exit-code record means exec succeeded. Worker stderr never enters a
	// successful (exit 0) result, while non-zero exits surface bounded stderr
	// diagnostics so failures never collapse into empty error messages.
	return interpretSandboxStatus(status, runErr, diagnostic)
}

func buildSandboxBaseArgs(spec Spec, cudaVisible string) []string {
	args := []string{
		"--unshare-user", "--disable-userns", "--unshare-pid", "--as-pid-1",
		"--unshare-ipc", "--unshare-net", "--unshare-uts", "--unshare-cgroup",
		"--new-session", "--die-with-parent", "--cap-drop", "ALL",
		"--clearenv", "--setenv", "PATH", "/usr/bin:/bin", "--setenv", "HOME", "/tmp",
		"--setenv", "TMPDIR", "/tmp", "--setenv", "LANG", "C",
		"--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp",
	}
	if len(spec.Env) > 0 {
		keys := make([]string, 0, len(spec.Env))
		for k := range spec.Env {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			args = append(args, "--setenv", k, spec.Env[k])
		}
	}
	// Pin CUDA_VISIBLE_DEVICES solely from the admitted reservation grant.
	// Host GPU device nodes (/dev/nvidia*) are intentionally not auto-mounted.
	if cudaVisible != "" {
		args = append(args, "--setenv", "CUDA_VISIBLE_DEVICES", cudaVisible)
	}
	return args
}

func appendSandboxExtraMountArgs(args []string, spec Spec, existingExtra int) ([]string, []*os.File, error) {
	mounts := []struct {
		hostDir    string
		writable   bool
		bindFlag   string
		mountPoint string
		envKey     string
		label      string
	}{
		{spec.GoModCacheDir, false, "--ro-bind-fd", sandboxGoModCacheMount, "GOMODCACHE", "go_mod_cache_dir"},
		{spec.GoBuildCacheDir, true, "--bind-fd", sandboxGoBuildCacheMount, "GOCACHE", "go_build_cache_dir"},
		{spec.FariWireDir, false, "--ro-bind-fd", sandboxFariWireMount, "FARI_WIRE", "fari_wire_dir"},
	}
	type resolvedMount struct {
		label     string
		canonical string
		dev       uint64
		ino       uint64
	}
	var (
		opened []*os.File
		seen   []resolvedMount
	)
	for _, m := range mounts {
		if m.hostDir == "" {
			continue
		}
		f, canonical, st, err := openCacheDirBinding(m.hostDir, spec.Workspace, m.writable)
		if err != nil {
			closeFiles(opened)
			return nil, nil, fmt.Errorf("open %s %q: %w", m.label, m.hostDir, err)
		}
		for _, prev := range seen {
			if within(prev.canonical, canonical) || within(canonical, prev.canonical) || (st.Dev == prev.dev && st.Ino == prev.ino) {
				_ = f.Close()
				closeFiles(opened)
				return nil, nil, fmt.Errorf("%s %q canonically overlaps %s %q", m.label, canonical, prev.label, prev.canonical)
			}
		}
		seen = append(seen, resolvedMount{label: m.label, canonical: canonical, dev: st.Dev, ino: st.Ino})
		fdNum := 3 + existingExtra + len(opened)
		opened = append(opened, f)
		args = append(args, m.bindFlag, strconv.Itoa(fdNum), m.mountPoint, "--setenv", m.envKey, m.mountPoint)
	}
	return args, opened, nil
}

func validateWorkspaceFariWireBinding(spec Spec) error {
	if len(spec.Env) == 0 {
		return nil
	}
	keys := make([]string, 0, len(spec.Env))
	for k := range spec.Env {
		if strings.ToUpper(k) == "FARI_WIRE" {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	for _, k := range keys {
		v := spec.Env[k]
		rel := strings.TrimPrefix(strings.TrimPrefix(v, "/workspace"), "/")
		hostPath := spec.Workspace
		if rel != "" {
			hostPath = filepath.Join(spec.Workspace, filepath.FromSlash(rel))
		}
		canonical, err := filepath.EvalSymlinks(hostPath)
		if err != nil {
			return fmt.Errorf("resolve workspace %s %q: %w", k, v, err)
		}
		info, err := os.Stat(canonical)
		if err != nil {
			return fmt.Errorf("stat workspace %s %q: %w", k, v, err)
		}
		if !info.IsDir() {
			return fmt.Errorf("workspace %s %q is not a directory", k, v)
		}
		if !within(spec.Workspace, canonical) {
			return fmt.Errorf("workspace %s %q escapes workspace via symlink", k, v)
		}
		for _, wd := range spec.WriteDirs {
			wPath := filepath.Join(spec.Workspace, wd)
			if evalW, eErr := filepath.EvalSymlinks(wPath); eErr == nil {
				wPath = evalW
			}
			if within(wPath, canonical) || within(canonical, wPath) {
				return fmt.Errorf("workspace %s %q canonically overlaps writable write_dirs entry %q", k, v, wd)
			}
		}
		if spec.WorkspaceScopes != nil {
			for _, sc := range *spec.WorkspaceScopes {
				if sc.Access != "read_write" {
					continue
				}
				wPath := sc.Path
				if evalW, eErr := filepath.EvalSymlinks(wPath); eErr == nil {
					wPath = evalW
				}
				if within(wPath, canonical) || within(canonical, wPath) {
					return fmt.Errorf("workspace %s %q canonically overlaps writable workspace scope %q", k, v, sc.Path)
				}
			}
		}
	}
	return nil
}

func interpretSandboxStatus(status io.Reader, runErr error, diagnostic *boundedOutput) error {
	decoder := json.NewDecoder(io.LimitReader(status, 16<<10))
	for {
		var record struct {
			ExitCode *int `json:"exit-code"`
		}
		if err := decoder.Decode(&record); err != nil {
			break
		}
		if record.ExitCode != nil {
			if *record.ExitCode != 0 {
				return fmt.Errorf("worker command exited with status %d%s", *record.ExitCode, diagnostic.summary())
			}
			return runErr
		}
	}
	if runErr == nil {
		return errors.New("bubblewrap returned no command completion status")
	}
	return fmt.Errorf("bubblewrap did not confirm command execution: %w%s", runErr, diagnostic.summary())
}

// The supervisor and bubblewrap need sockets during setup. Apply this filter
// only to the actual worker, which receives no socket descriptors or network
// grant. Check the syscall ABI before inspecting syscall numbers.
func workerSocketFilter() (*os.File, error) {
	var arch uint32
	switch runtime.GOARCH {
	case "amd64":
		arch = unix.AUDIT_ARCH_X86_64
	case "arm64":
		arch = unix.AUDIT_ARCH_AARCH64
	default:
		return nil, errors.New("lease workers support linux/amd64 and linux/arm64")
	}
	const ret = unix.BPF_RET | unix.BPF_K
	const load = unix.BPF_LD | unix.BPF_W | unix.BPF_ABS
	const equal = unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K
	filters := []unix.SockFilter{
		{Code: load, K: 4}, // offsetof(seccomp_data, arch)
		{Code: equal, K: arch, Jt: 1},
		{Code: ret, K: unix.SECCOMP_RET_KILL_PROCESS},
		{Code: load, K: 0}, // offsetof(seccomp_data, nr)
	}
	if runtime.GOARCH == "amd64" {
		// x32 shares the audit architecture but uses a different syscall ABI.
		filters = append(filters, unix.SockFilter{Code: unix.BPF_JMP | unix.BPF_JSET | unix.BPF_K, K: 0x40000000, Jf: 1},
			unix.SockFilter{Code: ret, K: unix.SECCOMP_RET_KILL_PROCESS})
	}
	for _, nr := range []uint32{unix.SYS_SOCKET, unix.SYS_SOCKETPAIR, unix.SYS_IO_URING_SETUP} {
		filters = append(filters, unix.SockFilter{Code: equal, K: nr, Jf: 1},
			unix.SockFilter{Code: ret, K: unix.SECCOMP_RET_ERRNO | uint32(unix.EPERM)})
	}
	filters = append(filters, unix.SockFilter{Code: ret, K: unix.SECCOMP_RET_ALLOW})
	fd, err := unix.MemfdCreate("worker-seccomp", unix.MFD_CLOEXEC)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), "worker-seccomp")
	if err = binary.Write(file, binary.NativeEndian, filters); err == nil {
		_, err = file.Seek(0, io.SeekStart)
	}
	if err != nil {
		file.Close()
		return nil, err
	}
	return file, nil
}

func closeFiles(files []*os.File) {
	for _, f := range files {
		_ = f.Close()
	}
}

func openCacheDirBinding(hostDir, workspace string, writable bool) (*os.File, string, unix.Stat_t, error) {
	var zeroSt unix.Stat_t
	canonical, err := filepath.EvalSymlinks(hostDir)
	if err != nil {
		return nil, "", zeroSt, err
	}
	info, err := os.Stat(canonical)
	if err != nil {
		return nil, "", zeroSt, err
	}
	if !info.IsDir() {
		return nil, "", zeroSt, fmt.Errorf("cache path %q is not a directory", canonical)
	}
	if within(workspace, canonical) || within(canonical, workspace) {
		return nil, "", zeroSt, fmt.Errorf("cache path %q overlaps workspace", canonical)
	}
	if evalWS, wsErr := filepath.EvalSymlinks(workspace); wsErr == nil && (within(evalWS, canonical) || within(canonical, evalWS)) {
		return nil, "", zeroSt, fmt.Errorf("cache path %q overlaps canonical workspace", canonical)
	}
	for _, rt := range runtimePaths {
		if within(rt, canonical) || within(canonical, rt) {
			return nil, "", zeroSt, fmt.Errorf("cache path %q overlaps runtime mount %q", canonical, rt)
		}
	}
	if writable {
		executable, err := os.Executable()
		if err != nil {
			return nil, "", zeroSt, err
		}
		if within(canonical, executable) {
			return nil, "", zeroSt, errors.New("writable cache directory contains the lease worker launcher")
		}
	}
	fd, err := unix.Open(canonical, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, "", zeroSt, err
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return nil, "", zeroSt, err
	}
	return os.NewFile(uintptr(fd), canonical), canonical, st, nil
}

// Shared locks on ancestors and an exclusive lock on the workspace prevent
// overlapping configured roots from being leased concurrently. The operator
// must keep other host processes from changing the tree or mounting aliases.
func lockWorkspace(workspace string) ([]*os.File, error) {
	if !filepath.IsAbs(workspace) || workspace == "/" || filepath.Clean(workspace) != workspace {
		return nil, errors.New("workspace must be a canonical directory below /")
	}
	names := append([]string{"/"}, strings.Split(workspace[1:], "/")...)
	fd := unix.AT_FDCWD
	var locked []*os.File
	for i, name := range names {
		next, err := unix.Openat(fd, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			closeFiles(locked)
			return nil, fmt.Errorf("open workspace component %q: %w", name, err)
		}
		locked = append(locked, os.NewFile(uintptr(next), name))
		mode := unix.LOCK_SH
		if i == len(names)-1 {
			mode = unix.LOCK_EX
		}
		if err := unix.Flock(next, mode|unix.LOCK_NB); err != nil {
			closeFiles(locked)
			return nil, fmt.Errorf("lock workspace %s: %w", workspace, err)
		}
		fd = next
	}
	return locked, nil
}

func inspectWorkspace(ctx context.Context, spec Spec) error {
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	var writable []string
	for _, rel := range spec.WriteDirs {
		dir := filepath.Join(spec.Workspace, rel)
		if within(dir, executable) {
			return errors.New("write grant contains the lease worker launcher")
		}
		writable = append(writable, dir)
	}
	return inspectTree(ctx, spec.Workspace, writable, false)
}

func inspectTree(ctx context.Context, root string, writable []string, scoped bool) error {
	var rootMount uint64
	return filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		var st unix.Statx_t
		if err := unix.Statx(unix.AT_FDCWD, path, unix.AT_SYMLINK_NOFOLLOW|unix.AT_NO_AUTOMOUNT, unix.STATX_MNT_ID|unix.STATX_TYPE|unix.STATX_NLINK, &st); err != nil {
			return err
		}
		const required = unix.STATX_MNT_ID | unix.STATX_TYPE | unix.STATX_NLINK
		if st.Mask&required != required {
			return fmt.Errorf("cannot verify mount or inode at %q", path)
		}
		if path == root {
			rootMount = st.Mnt_id
		}
		if st.Mnt_id != rootMount {
			return fmt.Errorf("workspace contains a nested mount at %q", path)
		}
		switch st.Mode & unix.S_IFMT {
		case unix.S_IFREG:
			if scoped && st.Nlink != 1 {
				return fmt.Errorf("workspace scope contains a linked file at %q", path)
			}
			if st.Nlink > 1 {
				for _, dir := range writable {
					if within(dir, path) {
						return fmt.Errorf("write grant contains a multiply linked file at %q", path)
					}
				}
			}
		case unix.S_IFDIR:
		case unix.S_IFLNK:
			// Legacy profiles resolve links inside the sandbox. Explicit
			// scopes require an unambiguous path for every granted entry.
			if scoped {
				return fmt.Errorf("workspace scope contains a symbolic link at %q", path)
			}
		default:
			return fmt.Errorf("workspace contains a socket, device or other special file at %q", path)
		}
		return nil
	})
}
