package hygiene

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func protectedPaths(home string) []string {
	if home == "" {
		return nil
	}
	jetski := filepath.Join(home, ".gemini", "jetski")
	return []string{
		home,
		filepath.Join(home, "memory"),
		filepath.Join(home, "repos"),
		filepath.Join(home, "Downloads"),
		filepath.Join(home, "Documents"),
		filepath.Join(home, ".ssh"),
		filepath.Join(home, ".gnupg"),
		filepath.Join(home, ".config"),
		filepath.Join(home, ".gemini"),
		filepath.Join(home, ".cache"),
		jetski,
		filepath.Join(jetski, "brain"),
		filepath.Join(jetski, "conversations"),
		filepath.Join(jetski, "memory"),
		filepath.Join(jetski, "sidecar_data"),
		filepath.Join(jetski, "plugin_data"),
		filepath.Join(jetski, "conversation_summaries.db"),
		"/", "/tmp", "/var/tmp", "/usr", "/etc", "/proc", "/sys", "/dev",
	}
}

func checkDeletable(path string, env SafetyEnv) error {
	if err := checkPathShape(path, env); err != nil {
		return err
	}
	pids, err := processesUsing(env.ProcRoot, path)
	if err != nil {
		return fmt.Errorf("%w: %s: process scan failed: %v", ErrUnsafePath, path, err)
	}
	if len(pids) > 0 {
		return fmt.Errorf("%w: %s: in use by pid(s) %v", ErrUnsafePath, path, pids)
	}
	return nil
}

// checkPathShape applies every safety rule except the /proc in-use scan.
func checkPathShape(path string, env SafetyEnv) error {
	if path == "" || !filepath.IsAbs(path) {
		return fmt.Errorf("%w: %q is not absolute", ErrUnsafePath, path)
	}
	if filepath.Clean(path) != path || strings.Contains(path, "/../") || strings.HasSuffix(path, "/..") {
		return fmt.Errorf("%w: %q is not clean", ErrUnsafePath, path)
	}
	inside := false
	for _, root := range env.AllowedRoots {
		root = filepath.Clean(root)
		if root == "" || root == "/" || !filepath.IsAbs(root) {
			continue
		}
		if strictlyInside(path, root) {
			if err := noSymlinkBelow(root, path); err != nil {
				return err
			}
			inside = true
			break
		}
	}
	if !inside {
		return fmt.Errorf("%w: %q is not strictly inside an allowed root", ErrUnsafePath, path)
	}
	for _, p := range protectedPaths(env.Home) {
		if p == path || strictlyInside(p, path) {
			return fmt.Errorf("%w: %q is or contains protected path %q", ErrUnsafePath, path, p)
		}
		if p != env.Home && p != "/" && p != "/tmp" && p != "/var/tmp" && strictlyInside(path, p) && !isCacheProtect(p) {
			return fmt.Errorf("%w: %q is inside protected path %q", ErrUnsafePath, path, p)
		}
	}
	fi, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("%w: %s: %v", ErrUnsafePath, path, err)
	}
	if fi.Mode()&fs.ModeSymlink != 0 {
		return fmt.Errorf("%w: %q is a symlink", ErrUnsafePath, path)
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && int(st.Uid) != env.UID {
		return fmt.Errorf("%w: %q is owned by uid %d, not %d", ErrUnsafePath, path, st.Uid, env.UID)
	}
	return nil
}

// isCacheProtect reports protected parents whose children may still be
// deleted when they are inside an allowed root (for example ~/.cache/go-build
// entries). The parent itself is never deletable.
func isCacheProtect(p string) bool {
	return strings.HasSuffix(p, "/.cache") || strings.HasSuffix(p, "/.gemini") || strings.HasSuffix(p, "/plugin_data") || strings.HasSuffix(p, "/.gemini/jetski")
}

func strictlyInside(path, root string) bool {
	if root == "/" {
		return path != "/"
	}
	return strings.HasPrefix(path, root+string(filepath.Separator))
}

// noSymlinkBelow rejects any symlink component between root (exclusive) and
// path (inclusive).
func noSymlinkBelow(root, path string) error {
	rel, err := filepath.Rel(root, path)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") {
		return fmt.Errorf("%w: %q escapes %q", ErrUnsafePath, path, root)
	}
	cur := root
	for _, part := range strings.Split(rel, string(filepath.Separator)) {
		cur = filepath.Join(cur, part)
		fi, err := os.Lstat(cur)
		if err != nil {
			return fmt.Errorf("%w: %s: %v", ErrUnsafePath, cur, err)
		}
		if fi.Mode()&fs.ModeSymlink != 0 {
			return fmt.Errorf("%w: %q has symlink component %q", ErrUnsafePath, path, cur)
		}
	}
	return nil
}

func processesUsing(procRoot, dir string) ([]int, error) {
	if procRoot == "" {
		procRoot = "/proc"
	}
	ents, err := os.ReadDir(procRoot)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	self := os.Getpid()
	var pids []int
	for _, e := range ents {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == self {
			continue
		}
		base := filepath.Join(procRoot, e.Name())
		if procUses(base, dir) {
			pids = append(pids, pid)
		}
	}
	return pids, nil
}

func procUses(base, dir string) bool {
	for _, l := range []string{"cwd", "exe"} {
		if t, err := os.Readlink(filepath.Join(base, l)); err == nil && underOrEqual(t, dir) {
			return true
		}
	}
	fds, err := os.ReadDir(filepath.Join(base, "fd"))
	if err != nil {
		return false
	}
	for i, fd := range fds {
		if i > 4096 {
			break
		}
		if t, err := os.Readlink(filepath.Join(base, "fd", fd.Name())); err == nil && underOrEqual(t, dir) {
			return true
		}
	}
	return false
}

func underOrEqual(p, dir string) bool {
	p = strings.TrimSuffix(p, " (deleted)")
	return p == dir || strictlyInside(p, dir)
}

func processesWithCwdInside(procRoot, dir string) []int {
	if procRoot == "" {
		procRoot = "/proc"
	}
	ents, err := os.ReadDir(procRoot)
	if err != nil {
		return nil
	}
	self := os.Getpid()
	var pids []int
	for _, e := range ents {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == self {
			continue
		}
		if t, err := os.Readlink(filepath.Join(procRoot, e.Name(), "cwd")); err == nil && underOrEqual(t, dir) {
			pids = append(pids, pid)
		}
	}
	return pids
}

func removeTreeSafely(dir string, env SafetyEnv, killInside bool) (int64, error) {
	var err error
	if killInside {
		err = checkPathShape(dir, env)
	} else {
		err = checkDeletable(dir, env)
	}
	if err != nil {
		return 0, err
	}
	size := treeSize(dir)
	makeWritable(dir)
	if err = os.RemoveAll(dir); err == nil {
		return size, nil
	}
	if !killInside {
		return 0, err
	}
	// Never kill by name: only processes whose cwd is inside dir.
	for _, pid := range processesWithCwdInside(env.ProcRoot, dir) {
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
	time.Sleep(100 * time.Millisecond)
	makeWritable(dir)
	if err = os.RemoveAll(dir); err != nil {
		return 0, err
	}
	return size, nil
}

func treeSize(dir string) int64 {
	var n int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.Type().IsRegular() {
			if fi, err := d.Info(); err == nil {
				n += fi.Size()
			}
		}
		return nil
	})
	return n
}

// makeWritable adds owner write+exec to directories (Go module caches and
// test trees are often read-only). It never follows symlinks.
func makeWritable(dir string) {
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.Type()&fs.ModeSymlink != 0 {
			return nil
		}
		if d.IsDir() {
			if fi, err := d.Info(); err == nil && fi.Mode().Perm()&0o300 != 0o300 {
				_ = os.Chmod(p, fi.Mode().Perm()|0o700)
			}
		}
		return nil
	})
}
