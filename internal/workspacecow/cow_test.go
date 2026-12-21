package workspacecow

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

func initTestGoRepo(t *testing.T) (repoDir, baseSHA string) {
	t.Helper()
	repoDir = t.TempDir()
	files := map[string]string{
		"go.mod":    "module example.com/cowtest\n\ngo 1.22\n",
		"README.md": "base-readme\n",
		"pkg/math.go": strings.Join([]string{
			"package pkg",
			"",
			"// Section A: addition helper.",
			"func Add(a, b int) int {",
			"\treturn a + b",
			"}",
			"",
			"// Padding lines separate top and bottom hunks cleanly.",
			"const (",
			"\tPad1 = 1",
			"\tPad2 = 2",
			"\tPad3 = 3",
			"\tPad4 = 4",
			"\tPad5 = 5",
			"\tPad6 = 6",
			")",
			"",
			"// Section B: multiplication helper.",
			"func Mul(a, b int) int {",
			"\treturn a * b",
			"}",
			"",
		}, "\n"),
		"pkg/math_test.go": strings.Join([]string{
			"package pkg",
			"",
			"import \"testing\"",
			"",
			"func TestBaseMath(t *testing.T) {",
			"\tif Add(2, 3) != 5 {",
			"\t\tt.Fatalf(\"Add(2,3) = %d\", Add(2, 3))",
			"\t}",
			"\tif Mul(2, 3) != 6 {",
			"\t\tt.Fatalf(\"Mul(2,3) = %d\", Mul(2, 3))",
			"\t}",
			"}",
			"",
		}, "\n"),
	}
	for rel, content := range files {
		full := filepath.Join(repoDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", full, err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", full, err)
		}
	}
	runTestGit(t, repoDir, "init", "-b", "main")
	runTestGit(t, repoDir, "add", "-A")
	runTestGit(t, repoDir, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "initial commit")
	baseSHA = strings.TrimSpace(runTestGit(t, repoDir, "rev-parse", "HEAD"))
	return repoDir, baseSHA
}

func runTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = sanitizedGitEnv(os.Environ(), nil)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
	}
	return string(out)
}

func envMap(env []string) map[string]string {
	m := make(map[string]string, len(env))
	for _, kv := range env {
		if k, v, ok := strings.Cut(kv, "="); ok {
			m[k] = v
		}
	}
	return m
}

func TestCoW_SharedGoCacheAndTrimpathEnv(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	validCache := filepath.Join(home, ".cache", "custom-go-build")

	// Valid in-HOME GOCACHE is honored.
	t.Setenv("GOCACHE", validCache)
	t.Setenv("XDG_CACHE_HOME", "")
	if got := ResolveSharedGoCacheDir(); got != validCache {
		t.Fatalf("ResolveSharedGoCacheDir() = %q, want %q", got, validCache)
	}

	// Poisoned /tmp GOCACHE is rejected in favor of safe $HOME fallback.
	t.Setenv("GOCACHE", "/tmp/poisoned-gocache")
	got := ResolveSharedGoCacheDir()
	if !strings.HasPrefix(got, home) {
		t.Fatalf("ResolveSharedGoCacheDir() with poisoned /tmp = %q, want under %q", got, home)
	}

	// SharedBuildEnv injects GOCACHE and -trimpath without duplicating -trimpath.
	t.Setenv(EnvBrokerTrimpath, "")
	built := envMap(SharedBuildEnv([]string{"PATH=/usr/bin", "GOCACHE=/tmp/old", "GOFLAGS=-mod=readonly"}, validCache, true))
	if built["GOCACHE"] != validCache {
		t.Fatalf("GOCACHE = %q, want %q", built["GOCACHE"], validCache)
	}
	if built["GOFLAGS"] != "-mod=readonly -trimpath" {
		t.Fatalf("GOFLAGS = %q, want %q", built["GOFLAGS"], "-mod=readonly -trimpath")
	}
	dedup := envMap(SharedBuildEnv([]string{"GOFLAGS=-trimpath -mod=readonly"}, validCache, true))
	if dedup["GOFLAGS"] != "-trimpath -mod=readonly" {
		t.Fatalf("duplicate -trimpath injected: %q", dedup["GOFLAGS"])
	}

	t.Setenv(EnvBrokerTrimpath, "0")
	disabled := envMap(SharedBuildEnv([]string{"GOFLAGS=-mod=readonly"}, validCache, true))
	if disabled["GOFLAGS"] != "-mod=readonly" {
		t.Fatalf("NECTERE_BROKER_TRIMPATH=0 should not add -trimpath, got %q", disabled["GOFLAGS"])
	}
}

func TestCoW_ProvisionOverlayAndFallbackCleanup(t *testing.T) {
	repoDir, baseSHA := initTestGoRepo(t)
	ctx := context.Background()

	t.Run("explicit_worktree_fallback_and_cleanup", func(t *testing.T) {
		root := t.TempDir()
		goCache := filepath.Join(t.TempDir(), "gocache")
		mgr, err := NewManager(Config{RootDir: root, Backend: BackendWorktree, GoCacheDir: goCache})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = mgr.Close(ctx) }()

		ws, err := mgr.Provision(ctx, ProvisionRequest{
			RepoDir: repoDir, SwarmID: "swm-1", WorkerName: "w1", TaskName: "t1",
		})
		if err != nil {
			t.Fatalf("Provision worktree: %v", err)
		}
		if ws.Backend != BackendWorktree {
			t.Fatalf("Backend = %q, want %q", ws.Backend, BackendWorktree)
		}
		if ws.BaseCommit != baseSHA {
			t.Fatalf("BaseCommit = %q, want %q", ws.BaseCommit, baseSHA)
		}
		em := envMap(ws.BuildEnv)
		if em["GOCACHE"] != goCache || !strings.Contains(em["GOFLAGS"], "-trimpath") {
			t.Fatalf("unexpected BuildEnv GOCACHE=%q GOFLAGS=%q", em["GOCACHE"], em["GOFLAGS"])
		}

		// Edit existing file, add untracked file, delete README.md.
		if err := os.WriteFile(filepath.Join(ws.Path, "pkg", "extra.go"), []byte("package pkg\n\nfunc Extra() int { return 7 }\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(ws.Path, "README.md")); err != nil {
			t.Fatal(err)
		}
		diff, err := mgr.ExtractDiff(ctx, ws)
		if err != nil {
			t.Fatalf("ExtractDiff: %v", err)
		}
		if diff.Empty() {
			t.Fatal("expected non-empty diff")
		}
		if len(diff.AddedPaths) != 1 || diff.AddedPaths[0] != "pkg/extra.go" {
			t.Fatalf("AddedPaths = %v, want [pkg/extra.go]", diff.AddedPaths)
		}
		if len(diff.DeletedPaths) != 1 || diff.DeletedPaths[0] != "README.md" {
			t.Fatalf("DeletedPaths = %v, want [README.md]", diff.DeletedPaths)
		}

		if err := mgr.Teardown(ctx, ws.ID); err != nil {
			t.Fatalf("Teardown: %v", err)
		}
		if _, err := os.Stat(ws.SlotDir); !os.IsNotExist(err) {
			t.Fatalf("expected SlotDir removed, stat err=%v", err)
		}
		if _, ok := mgr.Lookup(ws.ID); ok {
			t.Fatal("workspace still tracked after Teardown")
		}
	})

	t.Run("auto_fallback_when_fuse_binary_missing_and_overlay_fail_closed", func(t *testing.T) {
		t.Setenv(worktree.EnvFuseOverlayFSBin, "/nonexistent/fuse-overlayfs-missing")
		worktree.ResetOverlayProbeCache()
		t.Cleanup(worktree.ResetOverlayProbeCache)

		root := t.TempDir()
		mgrAuto, err := NewManager(Config{RootDir: root, Backend: BackendAuto})
		if err != nil {
			t.Fatalf("NewManager auto: %v", err)
		}
		defer func() { _ = mgrAuto.Close(ctx) }()

		ws, err := mgrAuto.Provision(ctx, ProvisionRequest{
			RepoDir: repoDir, SwarmID: "swm-fb", WorkerName: "w1", TaskName: "t_fb",
		})
		if err != nil {
			t.Fatalf("BackendAuto should fall back to worktree, got err: %v", err)
		}
		if ws.Backend != BackendWorktree {
			t.Fatalf("expected BackendWorktree fallback, got %q", ws.Backend)
		}
		if err := mgrAuto.TeardownWorkspace(ctx, ws); err != nil {
			t.Fatalf("TeardownWorkspace: %v", err)
		}

		mgrStrict, err := NewManager(Config{RootDir: t.TempDir(), Backend: BackendOverlay})
		if err != nil {
			t.Fatalf("NewManager overlay: %v", err)
		}
		_, strictErr := mgrStrict.Provision(ctx, ProvisionRequest{
			RepoDir: repoDir, SwarmID: "swm-strict", WorkerName: "w1", TaskName: "t_strict",
		})
		if !errors.Is(strictErr, worktree.ErrOverlayUnsupported) {
			t.Fatalf("BackendOverlay with missing binary should wrap ErrOverlayUnsupported, got %v", strictErr)
		}
	})

	t.Run("live_linux_fuse_overlayfs_isolation_whiteout_and_zero_mount_leak", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("live fuse-overlayfs mount test requires Linux")
		}
		worktree.ResetOverlayProbeCache()
		probe := worktree.ProbeOverlaySupport(ctx)
		if !probe.Supported {
			t.Skipf("fuse-overlayfs unavailable in this host environment: %s", probe.Reason)
		}

		root := t.TempDir()
		t.Cleanup(func() {
			_, _ = worktree.SweepOrphanOverlays(context.Background(), []string{root}, nil)
		})
		mgr, err := NewManager(Config{RootDir: root, Backend: BackendAuto})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}

		const n = 4
		workspaces := make([]*Workspace, n)
		var wg sync.WaitGroup
		errCh := make(chan error, n)
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				ws, pErr := mgr.Provision(ctx, ProvisionRequest{
					RepoDir:    repoDir,
					SwarmID:    "swm-live",
					WorkerName: fmt.Sprintf("w-%d", idx),
					TaskName:   fmt.Sprintf("t-%d", idx),
				})
				if pErr != nil {
					errCh <- pErr
					return
				}
				workspaces[idx] = ws
				if ws.Backend != BackendOverlay {
					errCh <- fmt.Errorf("worker %d backend=%q, want overlay", idx, ws.Backend)
					return
				}
				if idx == 0 {
					if rErr := os.Remove(filepath.Join(ws.Path, "README.md")); rErr != nil {
						errCh <- rErr
						return
					}
				}
				f := filepath.Join(ws.Path, "pkg", fmt.Sprintf("worker_%d.go", idx))
				if wErr := os.WriteFile(f, []byte(fmt.Sprintf("package pkg\n\nfunc W%d() int { return %d }\n", idx, idx)), 0o644); wErr != nil {
					errCh <- wErr
					return
				}
			}(i)
		}
		wg.Wait()
		close(errCh)
		for e := range errCh {
			t.Fatal(e)
		}

		// Verify isolation: worker 0 whiteout did not remove base README or worker 1's README.
		if _, err := os.Stat(filepath.Join(repoDir, "README.md")); err != nil {
			t.Fatalf("base repo README.md missing after worker 0 whiteout: %v", err)
		}
		if _, err := os.Stat(filepath.Join(workspaces[1].Path, "README.md")); err != nil {
			t.Fatalf("worker 1 README.md missing after worker 0 whiteout: %v", err)
		}
		if _, err := os.Stat(filepath.Join(workspaces[1].Path, "pkg", "worker_0.go")); !os.IsNotExist(err) {
			t.Fatalf("worker 0 file leaked into worker 1: err=%v", err)
		}

		// Close tears down all 4 overlays cleanly with zero leaked FUSE mounts.
		if err := mgr.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
		mounts, err := worktree.ListMountedOverlays([]string{root})
		if err != nil {
			t.Fatalf("ListMountedOverlays: %v", err)
		}
		if len(mounts) != 0 {
			t.Fatalf("expected 0 leaked fuse-overlayfs mounts under %s, got %+v", root, mounts)
		}
	})
}
