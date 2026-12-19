package harness

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWorkerScopeHelpersAndSecurityGuards(t *testing.T) {
	dataDir := t.TempDir()
	cfg := Config{DataDir: dataDir}
	const subdir = "test-workers"

	if got, want := WorkerConfigRoot(cfg, subdir), filepath.Join(dataDir, subdir); got != want {
		t.Fatalf("WorkerConfigRoot = %q, want %q", got, want)
	}
	if got := WorkerConfigRoot(Config{PluginDataDir: dataDir}, subdir); got != filepath.Join(dataDir, subdir) {
		t.Fatalf("WorkerConfigRoot(PluginDataDir) = %q", got)
	}
	if got := WorkerConfigRoot(Config{}, subdir); got != filepath.Join(filepath.Clean(os.TempDir()), subdir) {
		t.Fatalf("WorkerConfigRoot(empty) = %q", got)
	}

	// SafeWorkerDirSlug edge cases: clean IDs stay readable; traversal/special/long IDs hash cleanly.
	if got := SafeWorkerDirSlug("conv_123-abc"); got != "conv_123-abc" {
		t.Fatalf("SafeWorkerDirSlug(clean) = %q", got)
	}
	for _, tricky := range []string{"", ".", "..", "../escape/../../etc", strings.Repeat("a", 80)} {
		slug := SafeWorkerDirSlug(tricky)
		if slug == "" || strings.Contains(slug, "/") || strings.Contains(slug, "..") {
			t.Fatalf("unsafe slug %q for %q", slug, tricky)
		}
	}

	// PrepareWorkerConfigDir + WritePrivateJSONAtomic produce 0700 dirs and 0600 files.
	workerDir, err := PrepareWorkerConfigDir(cfg, subdir, "conv-01")
	if err != nil {
		t.Fatalf("PrepareWorkerConfigDir err = %v", err)
	}
	if info, err := os.Stat(workerDir); err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("workerDir perm = %v err=%v, want 0700", info, err)
	}
	cfgPath := filepath.Join(workerDir, "mcp.json")
	if err := WritePrivateJSONAtomic(cfgPath, map[string]any{"ok": true}); err != nil {
		t.Fatalf("WritePrivateJSONAtomic err = %v", err)
	}
	if info, err := os.Stat(cfgPath); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("mcp.json perm = %v err=%v, want 0600", info, err)
	}

	// Refuse directory target and symlink target.
	dirTarget := filepath.Join(workerDir, "sub")
	if err := os.MkdirAll(dirTarget, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := WritePrivateFileAtomic(dirTarget, []byte("x")); err == nil {
		t.Fatal("expected error writing over directory target")
	}
	decoy := filepath.Join(t.TempDir(), "decoy.json")
	_ = os.WriteFile(decoy, []byte("{}"), 0o600)
	symFile := filepath.Join(workerDir, "sym.json")
	if err := os.Symlink(decoy, symFile); err == nil {
		if err := WritePrivateFileAtomic(symFile, []byte("x")); err == nil {
			t.Fatal("expected symlink target rejection")
		}
	}

	// Refuse symlink workers root and symlink parent ancestor.
	symBase := t.TempDir()
	realTarget := t.TempDir()
	if err := os.Symlink(realTarget, filepath.Join(symBase, subdir)); err == nil {
		if _, err := PrepareWorkerConfigDir(Config{DataDir: symBase}, subdir, "c-sym"); err == nil {
			t.Fatal("expected symlink root rejection")
		}
	}
	symParentLink := filepath.Join(t.TempDir(), "link-parent")
	if err := os.Symlink(t.TempDir(), symParentLink); err == nil {
		if err := EnsurePrivateDir(filepath.Join(symParentLink, subdir), subdir); err == nil {
			t.Fatal("expected symlink ancestor rejection")
		}
	}

	// CleanupWorkerConfigDir ignores wrong parent and symlinks, deletes real worker dir.
	outside := filepath.Join(t.TempDir(), "keep-me")
	if err := os.MkdirAll(outside, 0o700); err != nil {
		t.Fatal(err)
	}
	CleanupWorkerConfigDir(outside, subdir)
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("outside dir should not have been deleted: %v", err)
	}
	symWorker := filepath.Join(WorkerConfigRoot(cfg, subdir), "sym-worker")
	if err := os.Symlink(outside, symWorker); err == nil {
		CleanupWorkerConfigDir(symWorker, subdir)
		if _, err := os.Lstat(symWorker); err != nil {
			t.Fatalf("symlink worker dir should not have been removed: %v", err)
		}
	}
	CleanupWorkerConfigDir(workerDir, subdir)
	if _, err := os.Stat(workerDir); !os.IsNotExist(err) {
		t.Fatalf("expected workerDir removed, err=%v", err)
	}

	// HasScopedMemberTag checks.
	if HasScopedMemberTag(nil) || HasScopedMemberTag([]string{"dashboard", "custom"}) {
		t.Fatal("unexpected true for non-scoped tags")
	}
	for _, tag := range []string{"member:w-1", "NEXUM-SWARM:swm-1", "comlink-remote-child-coordinator"} {
		if !HasScopedMemberTag([]string{tag}) {
			t.Fatalf("expected HasScopedMemberTag(%q) = true", tag)
		}
	}
}
