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
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

func runSandbox(ctx context.Context, spec Spec, visibleDevices []int64) error {
	cudaVisible, err := formatVisibleDevices(spec, visibleDevices)
	if err != nil {
		return err
	}
	locked, err := lockWorkspaceForSpec(spec)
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
		if f == nil {
			continue
		}
		wsIntentMu.Lock()
		claimPath, isClaim := activeClaimPaths[f]
		if isClaim {
			delete(activeClaimPaths, f)
		}
		wsIntentMu.Unlock()
		if isClaim && claimPath != "" {
			_ = os.Remove(claimPath)
		}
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

type wsFileID struct {
	Dev uint64 `json:"dev"`
	Ino uint64 `json:"ino"`
}

type wsIntentClaim struct {
	Mode      string     `json:"mode"`
	Leaf      wsFileID   `json:"leaf"`
	Ancestors []wsFileID `json:"ancestors,omitempty"`
}

var (
	wsIntentMu       sync.Mutex
	wsIntentSeq      atomic.Uint64
	activeClaimPaths = make(map[*os.File]string)
)

// Shared locks on ancestors and either a shared lock (read-only specs) or an
// exclusive lock (writable specs) on the workspace leaf, paired with a
// hierarchical intent claim table, prevent conflicting overlapping mounts
// (including parent-reader vs child-writer in either order) while allowing
// concurrent same-root and ancestor/child read-only verifications and disjoint
// sibling writers.
func lockWorkspace(workspace string) ([]*os.File, error) {
	return lockWorkspaceAccess(workspace, true)
}

func lockWorkspaceForSpec(spec Spec) ([]*os.File, error) {
	return lockWorkspaceAccess(spec.Workspace, spec.hasWriteGrant())
}

func lockWorkspaceAccess(workspace string, exclusive bool) ([]*os.File, error) {
	if !filepath.IsAbs(workspace) || workspace == "/" || filepath.Clean(workspace) != workspace {
		return nil, errors.New("workspace must be a canonical directory below /")
	}
	names := append([]string{"/"}, strings.Split(workspace[1:], "/")...)
	fd := unix.AT_FDCWD
	locked := make([]*os.File, 0, len(names)+1)
	ids := make([]wsFileID, 0, len(names))
	for i, name := range names {
		next, err := unix.Openat(fd, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			closeFiles(locked)
			return nil, fmt.Errorf("open workspace component %q: %w", name, err)
		}
		locked = append(locked, os.NewFile(uintptr(next), name))
		var st unix.Stat_t
		if err := unix.Fstat(next, &st); err != nil {
			closeFiles(locked)
			return nil, fmt.Errorf("stat workspace component %q: %w", name, err)
		}
		ids = append(ids, wsFileID{Dev: uint64(st.Dev), Ino: uint64(st.Ino)})
		mode := unix.LOCK_SH
		if exclusive && i == len(names)-1 {
			mode = unix.LOCK_EX
		}
		if err := unix.Flock(next, mode|unix.LOCK_NB); err != nil {
			closeFiles(locked)
			return nil, fmt.Errorf("lock workspace %s: %w", workspace, err)
		}
		fd = next
	}
	claimFile, err := registerWorkspaceIntentClaim(exclusive, ids[len(ids)-1], ids[:len(ids)-1])
	if err != nil {
		closeFiles(locked)
		return nil, fmt.Errorf("lock workspace %s: %w", workspace, err)
	}
	// Prepend claimFile so locked[len(locked)-1] remains the workspace root directory fd.
	return append([]*os.File{claimFile}, locked...), nil
}

func defaultWorkspaceIntentLockDir() string {
	return fmt.Sprintf("/tmp/nx-lease-locks-%d", os.Getuid())
}

func openWorkspaceIntentLockDirAt(dir string) (*os.File, error) {
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || dir == "/" {
		return nil, fmt.Errorf("workspace intent lock dir %q must be a clean absolute path", dir)
	}
	if err := unix.Mkdir(dir, 0o700); err != nil && !errors.Is(err, unix.EEXIST) {
		return nil, fmt.Errorf("create workspace intent lock dir %q: %w", dir, err)
	}
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open workspace intent lock dir %q: %w", dir, err)
	}
	dirFile := os.NewFile(uintptr(fd), dir)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = dirFile.Close()
		return nil, fmt.Errorf("stat workspace intent lock dir %q: %w", dir, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR {
		_ = dirFile.Close()
		return nil, fmt.Errorf("workspace intent lock dir %q is not a directory", dir)
	}
	if int(st.Uid) != os.Getuid() {
		_ = dirFile.Close()
		return nil, fmt.Errorf("workspace intent lock dir %q owned by uid %d (want %d)", dir, st.Uid, os.Getuid())
	}
	if st.Mode&0o777 != 0o700 {
		_ = dirFile.Close()
		return nil, fmt.Errorf("workspace intent lock dir %q has unsafe permissions %#o (want 0700)", dir, st.Mode&0o777)
	}
	return dirFile, nil
}

func verifyOwnedPrivateRegularFile(fd int, label string) error {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return fmt.Errorf("stat %s: %w", label, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return fmt.Errorf("%s is not a regular file", label)
	}
	if int(st.Uid) != os.Getuid() {
		return fmt.Errorf("%s owned by uid %d (want %d)", label, st.Uid, os.Getuid())
	}
	if st.Mode&0o077 != 0 {
		return fmt.Errorf("%s has unsafe permissions %#o", label, st.Mode&0o777)
	}
	return nil
}

func workspaceIntentOverlaps(exclusive bool, leaf wsFileID, ancestors []wsFileID, existing wsIntentClaim) bool {
	if !exclusive && existing.Mode != "rw" {
		return false
	}
	if leaf == existing.Leaf {
		return true
	}
	return slices.Contains(ancestors, existing.Leaf) || slices.Contains(existing.Ancestors, leaf)
}

func registerWorkspaceIntentClaim(exclusive bool, leaf wsFileID, ancestors []wsFileID) (*os.File, error) {
	lockDir := defaultWorkspaceIntentLockDir()
	dirFile, err := openWorkspaceIntentLockDirAt(lockDir)
	if err != nil {
		return nil, err
	}
	defer dirFile.Close()
	dirFD := int(dirFile.Fd())

	wsIntentMu.Lock()
	defer wsIntentMu.Unlock()

	tableFD, err := unix.Openat(dirFD, "table.lock", unix.O_CREAT|unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open workspace intent table lock: %w", err)
	}
	tableFile := os.NewFile(uintptr(tableFD), filepath.Join(lockDir, "table.lock"))
	defer tableFile.Close()
	if err := verifyOwnedPrivateRegularFile(tableFD, "workspace intent table lock"); err != nil {
		return nil, err
	}
	if err := unix.Flock(tableFD, unix.LOCK_EX); err != nil {
		return nil, fmt.Errorf("acquire workspace intent table lock: %w", err)
	}
	defer func() { _ = unix.Flock(tableFD, unix.LOCK_UN) }()

	entries, err := dirFile.ReadDir(-1)
	if err != nil {
		return nil, fmt.Errorf("scan workspace intent claims: %w", err)
	}
	for _, ent := range entries {
		name := ent.Name()
		if !strings.HasPrefix(name, "claim-") || ent.IsDir() {
			continue
		}
		cfFD, oErr := unix.Openat(dirFD, name, unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if oErr != nil {
			if errors.Is(oErr, unix.ENOENT) {
				continue
			}
			return nil, fmt.Errorf("open workspace intent claim %q: %w", name, oErr)
		}
		cf := os.NewFile(uintptr(cfFD), filepath.Join(lockDir, name))
		if vErr := verifyOwnedPrivateRegularFile(cfFD, fmt.Sprintf("workspace intent claim %q", name)); vErr != nil {
			_ = cf.Close()
			return nil, vErr
		}
		if fErr := unix.Flock(cfFD, unix.LOCK_EX|unix.LOCK_NB); fErr == nil {
			_ = unix.Unlinkat(dirFD, name, 0)
			_ = unix.Flock(cfFD, unix.LOCK_UN)
			_ = cf.Close()
			continue
		} else if !errors.Is(fErr, unix.EWOULDBLOCK) && !errors.Is(fErr, unix.EAGAIN) {
			_ = cf.Close()
			return nil, fmt.Errorf("probe workspace intent claim %q: %w", name, fErr)
		}
		raw, rErr := io.ReadAll(io.LimitReader(cf, 64<<10))
		_ = cf.Close()
		if rErr != nil {
			return nil, fmt.Errorf("read workspace intent claim %q: %w", name, rErr)
		}
		var existing wsIntentClaim
		if jErr := json.Unmarshal(raw, &existing); jErr != nil {
			return nil, fmt.Errorf("decode workspace intent claim %q: %w", name, jErr)
		}
		if workspaceIntentOverlaps(exclusive, leaf, ancestors, existing) {
			return nil, unix.EAGAIN
		}
	}

	mode := "ro"
	if exclusive {
		mode = "rw"
	}
	payload, err := json.Marshal(wsIntentClaim{
		Mode:      mode,
		Leaf:      leaf,
		Ancestors: ancestors,
	})
	if err != nil {
		return nil, err
	}
	seq := wsIntentSeq.Add(1)
	claimName := fmt.Sprintf("claim-%d-%d-%d.json", os.Getpid(), time.Now().UnixNano(), seq)
	claimFD, err := unix.Openat(dirFD, claimName, unix.O_CREAT|unix.O_EXCL|unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("create workspace intent claim: %w", err)
	}
	claimFile := os.NewFile(uintptr(claimFD), filepath.Join(lockDir, claimName))
	if err := unix.Flock(claimFD, unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = unix.Unlinkat(dirFD, claimName, 0)
		_ = claimFile.Close()
		return nil, fmt.Errorf("lock workspace intent claim: %w", err)
	}
	if _, err := claimFile.Write(payload); err != nil {
		_ = unix.Unlinkat(dirFD, claimName, 0)
		_ = unix.Flock(claimFD, unix.LOCK_UN)
		_ = claimFile.Close()
		return nil, fmt.Errorf("write workspace intent claim: %w", err)
	}
	activeClaimPaths[claimFile] = filepath.Join(lockDir, claimName)
	return claimFile, nil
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
