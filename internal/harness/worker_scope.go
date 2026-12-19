package harness

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
)

var workerScopeTmpSeq atomic.Uint64

// WorkerConfigRoot returns the base directory for per-worker isolated host
// config directories (e.g. "<DataDir>/claude-workers"), preferring DataDir,
// then PluginDataDir, and falling back to os.TempDir().
func WorkerConfigRoot(cfg Config, subdir string) string {
	base := strings.TrimSpace(cfg.DataDir)
	if base == "" {
		base = strings.TrimSpace(cfg.PluginDataDir)
	}
	if base == "" {
		base = os.TempDir()
	}
	return filepath.Join(filepath.Clean(base), strings.TrimSpace(subdir))
}

// SafeWorkerDirSlug converts a conversation ID into a filesystem-safe,
// collision-resistant single path segment suitable for a per-worker directory.
func SafeWorkerDirSlug(convID string) string {
	trimmed := strings.TrimSpace(convID)
	if trimmed == "" || trimmed == "." || trimmed == ".." {
		sum := sha256.Sum256([]byte(convID))
		return "worker-" + hex.EncodeToString(sum[:8])
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	changed := false
	for _, r := range trimmed {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
			changed = true
		}
	}
	slug := b.String()
	if slug == "" || len(slug) > 64 || changed {
		sum := sha256.Sum256([]byte(trimmed))
		prefix := slug
		if len(prefix) > 32 {
			prefix = prefix[:32]
		}
		prefix = strings.Trim(prefix, "_")
		if prefix == "" {
			prefix = "worker"
		}
		return prefix + "-" + hex.EncodeToString(sum[:8])
	}
	return slug
}

// PrepareWorkerConfigDir creates and validates the 0700 workers root
// (<root>/<subdir>) and per-worker directory (<root>/<subdir>/<slug>) with
// symlink rejection guards, returning the per-worker directory path.
func PrepareWorkerConfigDir(cfg Config, subdir, convID string) (string, error) {
	root := WorkerConfigRoot(cfg, subdir)
	if err := EnsurePrivateDir(root, subdir); err != nil {
		return "", fmt.Errorf("prepare workers root: %w", err)
	}
	workerDir := filepath.Join(root, SafeWorkerDirSlug(convID))
	if err := EnsurePrivateDir(workerDir, subdir); err != nil {
		return "", fmt.Errorf("prepare worker config dir: %w", err)
	}
	return workerDir, nil
}

// EnsurePrivateDir ensures dir exists as a real (non-symlink) directory with
// 0700 permissions. When guardedSubdir is non-empty, it also checks immediate
// parent / guardedSubdir ancestors to reject symlink traversal while tolerating
// platform temp roots such as /tmp -> /private/tmp.
func EnsurePrivateDir(dir, guardedSubdir string) error {
	clean := filepath.Clean(strings.TrimSpace(dir))
	if clean == "" || clean == "." || clean == "/" {
		return fmt.Errorf("invalid private directory %q", dir)
	}
	if err := rejectSymlinkAncestors(clean, strings.TrimSpace(guardedSubdir)); err != nil {
		return err
	}
	info, err := os.Lstat(clean)
	if errors.Is(err, os.ErrNotExist) {
		if mkErr := os.MkdirAll(clean, 0o700); mkErr != nil {
			return mkErr
		}
		_ = os.Chmod(clean, 0o700)
		info, err = os.Lstat(clean)
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing symlink directory %q", clean)
	}
	if !info.IsDir() {
		return fmt.Errorf("path %q is not a directory", clean)
	}
	if err := os.Chmod(clean, 0o700); err != nil {
		return err
	}
	return nil
}

func rejectSymlinkAncestors(clean, guardedSubdir string) error {
	if guardedSubdir == "" {
		return nil
	}
	parent := filepath.Dir(clean)
	if filepath.Base(clean) == guardedSubdir {
		if info, err := os.Lstat(parent); err == nil && info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing symlink ancestor %q", parent)
		}
		return nil
	}
	if filepath.Base(parent) == guardedSubdir {
		if info, err := os.Lstat(parent); err == nil && info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing symlink directory %q", parent)
		}
	}
	return nil
}

// WritePrivateFileAtomic writes data to target atomically with 0600 permissions,
// refusing symlink or directory targets and verifying the temp file is not a
// symlink before renaming.
func WritePrivateFileAtomic(target string, data []byte) error {
	if info, err := os.Lstat(target); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing symlink target %q", target)
		}
		if info.IsDir() {
			return fmt.Errorf("refusing directory target %q", target)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", target, os.Getpid(), workerScopeTmpSeq.Add(1))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, werr := f.Write(data)
	if cerr := f.Close(); werr != nil || cerr != nil {
		_ = os.Remove(tmp)
		if werr != nil {
			return werr
		}
		return cerr
	}
	if info, err := os.Lstat(tmp); err != nil || info.Mode()&os.ModeSymlink != 0 {
		_ = os.Remove(tmp)
		if err != nil {
			return err
		}
		return fmt.Errorf("refusing symlink temp file %q", tmp)
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Chmod(target, 0o600)
}

// WritePrivateJSONAtomic marshals v as indented JSON with a trailing newline
// and atomically writes it to target with 0600 permissions.
func WritePrivateJSONAtomic(target string, v any) error {
	payload, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	payload = append(payload, '\n')
	return WritePrivateFileAtomic(target, payload)
}

// CleanupWorkerConfigDir removes a per-worker config directory only if it is a
// real (non-symlink) directory whose immediate parent basename matches
// expectedParent (for example "claude-workers", "cursor-workers", or
// "opencode-workers").
func CleanupWorkerConfigDir(dir, expectedParent string) {
	clean := filepath.Clean(strings.TrimSpace(dir))
	expectedParent = strings.TrimSpace(expectedParent)
	if clean == "" || clean == "." || clean == "/" || expectedParent == "" {
		return
	}
	if filepath.Base(filepath.Dir(clean)) != expectedParent {
		return
	}
	info, err := os.Lstat(clean)
	if err != nil {
		return
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return
	}
	_ = os.RemoveAll(clean)
}

// HasScopedMemberTag reports whether tags mark a swarm member or remote child
// coordinator that must authenticate only with its own scoped exec token (never
// falling back to a sidecar bearer token if the exec token is missing/revoked).
func HasScopedMemberTag(tags []string) bool {
	for _, raw := range tags {
		t := strings.ToLower(strings.TrimSpace(raw))
		if strings.HasPrefix(t, "member:") ||
			strings.HasPrefix(t, "nexum-swarm:") ||
			t == "comlink-remote-child-coordinator" {
			return true
		}
	}
	return false
}
