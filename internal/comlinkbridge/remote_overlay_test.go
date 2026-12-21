package comlinkbridge

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

func initComlinkOverlayRepo(t *testing.T, modPath string, files map[string]string) (repoDir, repoFP, headSHA string) {
	t.Helper()
	repoDir = t.TempDir()
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repoDir}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}
	runGit("init", "-b", "main")
	runGit("config", "user.name", "Overlay Test")
	runGit("config", "user.email", "overlay@example.com")
	if modPath != "" {
		if err := os.WriteFile(filepath.Join(repoDir, "go.mod"), []byte("module "+modPath+"\n\ngo 1.22\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for rel, body := range files {
		dst := filepath.Join(repoDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	runGit("add", ".")
	runGit("commit", "-m", "initial")
	headSHA = runGit("rev-parse", "HEAD")
	var err error
	repoFP, err = ComputeRepoFingerprint(context.Background(), repoDir)
	if err != nil {
		t.Fatalf("ComputeRepoFingerprint: %v", err)
	}
	return repoDir, repoFP, headSHA
}

func TestRemoteOverlay_SingleRepoWorkersVerifiersAndFallback(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("live fuse-overlayfs integration test requires Linux")
	}
	worktree.ResetOverlayProbeCache()
	t.Cleanup(worktree.ResetOverlayProbeCache)
	probe := worktree.ProbeOverlaySupport(context.Background())
	if !probe.Supported {
		t.Skipf("fuse-overlayfs unavailable: %s", probe.Reason)
	}

	t.Setenv(worktree.EnvWorktreeBackend, worktree.BackendAuto)
	toolsAuto := collectAvailableTools("go1.26", "yolo")
	if !slices.Contains(toolsAuto, "fuse_overlayfs") {
		t.Fatalf("expected fuse_overlayfs in collectAvailableTools under auto mode, got %v", toolsAuto)
	}

	repoDir, repoFP, baseSHA := initComlinkOverlayRepo(t, "example.com/ovtest", map[string]string{
		"README.md": "hello-overlay\n",
		"pkg/a.go":  "package pkg\n\nfunc Base() int { return 7 }\n",
	})

	dataDir := t.TempDir()
	t.Cleanup(func() {
		_, _ = worktree.SweepOrphanOverlays(context.Background(), []string{dataDir}, nil)
	})
	swarmDir := filepath.Join(dataDir, "swarms")
	mgr, err := swarm.NewManager(nil, swarmDir, swarmDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })

	h, err := NewInboundDaemonHandler(mgr, nil, InboundDaemonOptions{
		DataDir:       dataDir,
		DefaultGitDir: repoDir,
	})
	if err != nil {
		t.Fatalf("NewInboundDaemonHandler: %v", err)
	}
	t.Cleanup(func() { h.Close() })

	// 1. 12 concurrent remote workers at baseSHA share 1 single-flight immutable base lowerdir.
	const nWorkers = 12
	wts := make([]*remoteTaskWorktree, nWorkers)
	workerCommits := make([]string, nWorkers)
	var wg sync.WaitGroup
	errCh := make(chan error, nWorkers)

	for i := 0; i < nWorkers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			op := remoteOpMessage{
				SwarmID:    "swm-ov-stress",
				TaskName:   fmt.Sprintf("task_%02d", idx),
				Generation: 1,
				CodeSync: &CodeSyncSpec{
					Mode:            CodeSyncModeGitBundle,
					RepoFingerprint: repoFP,
					CommitSHA:       baseSHA,
					BaseSHA:         baseSHA,
				},
			}
			wt, wErr := h.createRemoteTaskWorktree(context.Background(), repoDir, repoFP, op, nil)
			if wErr != nil {
				errCh <- fmt.Errorf("worker %d create: %w", idx, wErr)
				return
			}
			if wt.backend != worktree.BackendOverlay {
				errCh <- fmt.Errorf("worker %d backend=%q, want %q", idx, wt.backend, worktree.BackendOverlay)
				return
			}
			wts[idx] = wt

			fPath := filepath.Join(wt.path, "pkg", fmt.Sprintf("w_%02d.go", idx))
			if wErr := os.WriteFile(fPath, []byte(fmt.Sprintf("package pkg\n\nfunc W%02d() int { return %d }\n", idx, idx)), 0o644); wErr != nil {
				errCh <- fmt.Errorf("worker %d write: %w", idx, wErr)
				return
			}
			// Verify reverse CodeSync snapshot produces a real git_bundle commit from the overlay mount.
			snap, sErr := PrepareWorkspaceSnapshot(context.Background(), PrepareWorkspaceSnapshotRequest{
				Mode:                    CodeSyncModeGitBundle,
				RepoDir:                 wt.path,
				SwarmID:                 op.SwarmID,
				TaskName:                op.TaskName,
				Generation:              1,
				Direction:               CodeSyncDirectionOut,
				PeerTips:                []string{baseSHA},
				AutoCheckpoint:          true,
				AutoCheckpointWorkspace: true,
				CheckpointMessage:       fmt.Sprintf("worker %d commit", idx),
			})
			if sErr != nil {
				errCh <- fmt.Errorf("worker %d PrepareWorkspaceSnapshot: %w", idx, sErr)
				return
			}
			if snap.Spec.CommitSHA == "" || snap.Spec.CommitSHA == baseSHA || len(snap.BundleBytes) == 0 {
				errCh <- fmt.Errorf("worker %d invalid reverse snapshot: sha=%q bundle=%d", idx, snap.Spec.CommitSHA, len(snap.BundleBytes))
				return
			}
			workerCommits[idx] = snap.Spec.CommitSHA
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	if st := h.getOverlayBaseCache().Stats(); st.Misses != 1 || st.Hits != nWorkers-1 {
		t.Fatalf("expected 1 miss + %d hits across %d workers, got %+v", nWorkers-1, nWorkers, st)
	}

	// 2. Two cross-family verifiers inspecting worker 0's commit share 1 cached RO base lowerdir!
	vOp := remoteOpMessage{
		SwarmID:    "swm-ov-stress",
		TaskName:   "task_00",
		Generation: 1,
		CodeSync: &CodeSyncSpec{
			Mode:            CodeSyncModeGitBundle,
			RepoFingerprint: repoFP,
			CommitSHA:       workerCommits[0],
			BaseSHA:         baseSHA,
		},
	}
	v1, err := h.createRemoteTaskWorktree(context.Background(), repoDir, repoFP, vOp, nil)
	if err != nil || v1.backend != worktree.BackendOverlay {
		t.Fatalf("verifier 1 create: wt=%+v err=%v", v1, err)
	}
	v2, err := h.createRemoteTaskWorktree(context.Background(), repoDir, repoFP, vOp, nil)
	if err != nil || v2.backend != worktree.BackendOverlay {
		t.Fatalf("verifier 2 create: wt=%+v err=%v", v2, err)
	}
	if _, err := os.Stat(filepath.Join(v2.path, "pkg", "w_00.go")); err != nil {
		t.Fatalf("verifier 2 missing worker 0 deliverable file: %v", err)
	}
	if st := h.getOverlayBaseCache().Stats(); st.Misses != 2 || st.Hits != nWorkers {
		t.Fatalf("expected 2nd verifier to hit cached worker commit base (misses=2 hits=%d), got %+v", nWorkers, st)
	}

	// Tear down all worker + verifier overlays and verify ZERO leaked mounts.
	h.removeTaskWorktrees(v1)
	h.removeTaskWorktrees(v2)
	for _, wt := range wts {
		h.removeTaskWorktrees(wt)
	}
	remaining, err := worktree.ListMountedOverlays([]string{h.remoteWorktreesBaseDir()})
	if err != nil || len(remaining) != 0 {
		t.Fatalf("expected 0 leaked mounts after teardown, got %+v (err=%v)", remaining, err)
	}

	// 3. Fallback under auto mode when fuse-overlayfs is unavailable (and worktree kill switch).
	t.Setenv(worktree.EnvWorktreeBackend, worktree.BackendWorktree)
	if toolsWT := collectAvailableTools("go1.26", "yolo"); slices.Contains(toolsWT, "fuse_overlayfs") {
		t.Fatalf("expected fuse_overlayfs omitted when %s=worktree, got %v", worktree.EnvWorktreeBackend, toolsWT)
	}
	t.Setenv(worktree.EnvWorktreeBackend, worktree.BackendAuto)
	t.Setenv(worktree.EnvFuseOverlayFSBin, "/nonexistent/fuse-overlayfs")
	worktree.ResetOverlayProbeCache()
	fbWT, err := h.createRemoteTaskWorktree(context.Background(), repoDir, repoFP, remoteOpMessage{
		SwarmID:    "swm-ov-fb",
		TaskName:   "task_fb",
		Generation: 1,
	}, nil)
	if err != nil {
		t.Fatalf("auto fallback to git worktree failed: %v", err)
	}
	if fbWT.backend != worktree.BackendWorktree {
		t.Fatalf("expected fallback backend=%q, got %q", worktree.BackendWorktree, fbWT.backend)
	}
	h.removeTaskWorktrees(fbWT)
}

func TestRemoteOverlay_MultiRepoGoWorkAndCleanup(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("live fuse-overlayfs multi-repo test requires Linux")
	}
	worktree.ResetOverlayProbeCache()
	t.Cleanup(worktree.ResetOverlayProbeCache)
	probe := worktree.ProbeOverlaySupport(context.Background())
	if !probe.Supported {
		t.Skipf("fuse-overlayfs unavailable: %s", probe.Reason)
	}

	modBDir, modBFP, modBSHA := initComlinkOverlayRepo(t, "example.com/modb", map[string]string{
		"b.go": "package modb\n\nfunc Answer() int { return 42 }\n",
	})
	modADir, modAFP, modASHA := initComlinkOverlayRepo(t, "", map[string]string{
		"go.mod":    "module example.com/moda\n\ngo 1.22\n\nrequire example.com/modb v0.0.0\n\nreplace example.com/modb => ../modb\n",
		"a_test.go": "package moda\n\nimport (\n\t\"testing\"\n\t\"example.com/modb\"\n)\n\nfunc TestAnswer(t *testing.T) {\n\tif got := modb.Answer(); got != 42 {\n\t\tt.Fatalf(\"got %d\", got)\n\t}\n}\n",
	})

	tmpRoot := t.TempDir()
	t.Cleanup(func() {
		_, _ = worktree.SweepOrphanOverlays(context.Background(), []string{tmpRoot}, nil)
	})
	cache := worktree.NewOverlayBaseCache(filepath.Join(tmpRoot, "bases"))
	wsRoot := filepath.Join(tmpRoot, "task1", "ws")

	applied, err := ApplyMultiRepoCodeSync(context.Background(), ApplyMultiRepoCodeSyncRequest{
		WorkspaceRoot:    wsRoot,
		SwarmID:          "swm-multi-ov",
		TaskName:         "t_multi",
		Generation:       1,
		WriteGoWork:      true,
		OverlayBaseCache: cache,
		BackendMode:      worktree.BackendOverlay,
		Entries: []MultiRepoApplyEntry{
			{
				RelMount: "moda",
				RepoDir:  modADir,
				Spec:     CodeSyncSpec{Mode: CodeSyncModeGitBundle, RepoFingerprint: modAFP, CommitSHA: modASHA},
			},
			{
				RelMount: "modb",
				RepoDir:  modBDir,
				Spec:     CodeSyncSpec{Mode: CodeSyncModeGitBundle, RepoFingerprint: modBFP, CommitSHA: modBSHA},
			},
		},
	})
	if err != nil {
		t.Fatalf("ApplyMultiRepoCodeSync(overlay): %v", err)
	}
	if len(applied.Mounts) != 2 || applied.GoWorkPath == "" {
		t.Fatalf("unexpected applied multi-repo overlay: %+v", applied)
	}
	for _, m := range applied.Mounts {
		if m.Backend != worktree.BackendOverlay {
			t.Fatalf("mount %q backend=%q, want overlay", m.RelMount, m.Backend)
		}
	}

	// Verify `go test` passes across both CoW overlay mounts using the generated go.work!
	cmd := exec.Command("go", "test", "-count=1", "./...")
	cmd.Dir = applied.Mounts[0].MountDir
	cmd.Env = append(os.Environ(), "GOWORK="+applied.GoWorkPath)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go test across multi-repo overlay mounts failed: %v\n%s", err, string(out))
	}

	CleanupAppliedMultiRepoWorktrees(applied)
	remaining, err := worktree.ListMountedOverlays([]string{tmpRoot})
	if err != nil || len(remaining) != 0 {
		t.Fatalf("expected 0 leaked multi-repo overlay mounts, got %+v (err=%v)", remaining, err)
	}
}
