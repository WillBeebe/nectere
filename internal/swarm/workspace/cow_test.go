package workspace_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
	"github.com/WillBeebe/nectere/v2/internal/workspacecow"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

type cowRuntimeBridge struct {
	mgr *workspacecow.Manager
}

func (b cowRuntimeBridge) TeardownWorkspace(ctx context.Context, wsID string) error {
	err := b.mgr.Teardown(ctx, wsID)
	if errors.Is(err, workspacecow.ErrNotFound) {
		return nil
	}
	return err
}

func (b cowRuntimeBridge) TeardownSwarm(ctx context.Context, swarmID string) error {
	return b.mgr.TeardownSwarm(ctx, swarmID)
}

func (b cowRuntimeBridge) Close(ctx context.Context) error {
	return b.mgr.Close(ctx)
}

func toCoWRecord(ws *workspacecow.Workspace) workspace.CoWWorkspaceRecord {
	return workspace.CoWWorkspaceRecord{
		ID:              ws.ID,
		SwarmID:         ws.SwarmID,
		WorkerName:      ws.WorkerName,
		TaskName:        ws.TaskName,
		RepoRoot:        ws.RepoRoot,
		CommonGitDir:    ws.CommonGitDir,
		Path:            ws.Path,
		Backend:         string(ws.Backend),
		BaseCommit:      ws.BaseCommit,
		Branch:          ws.Branch,
		GoCacheDir:      ws.GoCacheDir,
		OverlayLowerDir: ws.LowerDir,
		OverlayUpperDir: ws.UpperDir,
		OverlayWorkDir:  ws.WorkDir,
		CreatedAt:       ws.CreatedAt,
	}
}

func initWorkspaceCoWTestRepo(t *testing.T) (repoDir, baseSHA string) {
	t.Helper()
	repoDir = t.TempDir()
	files := map[string]string{
		"go.mod": "module example.com/wscow\n\ngo 1.22\n",
		"pkg/lib.go": strings.Join([]string{
			"package pkg",
			"",
			"func Top() int {",
			"\treturn 1",
			"}",
			"",
			"const (",
			"\tSep1 = 1",
			"\tSep2 = 2",
			"\tSep3 = 3",
			"\tSep4 = 4",
			"\tSep5 = 5",
			")",
			"",
			"func Bottom() int {",
			"\treturn 2",
			"}",
			"",
		}, "\n"),
	}
	for rel, body := range files {
		full := filepath.Join(repoDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	runWSGit(t, repoDir, "init", "-b", "main")
	runWSGit(t, repoDir, "add", "-A")
	runWSGit(t, repoDir, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "init")
	return repoDir, strings.TrimSpace(runWSGit(t, repoDir, "rev-parse", "HEAD"))
}

func runWSGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, string(out))
	}
	return string(out)
}

func TestCoW_CoordinatorRegisterLookupTeardownAndRuntimeHook(t *testing.T) {
	repoDir, baseSHA := initWorkspaceCoWTestRepo(t)
	ctx := context.Background()
	coord := workspace.NewCoordinator(t.TempDir(), time.Now, nil, nil, nil, nil, nil, nil, nil)
	mgr, err := workspacecow.NewManager(workspacecow.Config{RootDir: coord.CoWRootDir()})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	coord.AttachCoWRuntime(cowRuntimeBridge{mgr: mgr})
	t.Cleanup(func() {
		_ = coord.CloseCoW(context.Background())
		coord.Close()
	})

	_ = coord.CoWSupportStatus(ctx)
	ws, err := mgr.Provision(ctx, workspacecow.ProvisionRequest{
		RepoDir: repoDir, SwarmID: "swm-ws-1", WorkerName: "w1", TaskName: "t1",
	})
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	if err := coord.RegisterCoWWorkspace(toCoWRecord(ws)); err != nil {
		t.Fatalf("RegisterCoWWorkspace: %v", err)
	}
	if ws.BaseCommit != baseSHA {
		t.Fatalf("BaseCommit = %q, want %q", ws.BaseCommit, baseSHA)
	}
	found, ok := coord.LookupCoWWorkspace("swm-ws-1", "w1")
	if !ok || found.ID != ws.ID {
		t.Fatalf("LookupCoWWorkspace = (%+v, %v), want %s", found, ok, ws.ID)
	}
	if active := coord.ActiveCoWWorkspaces("swm-ws-1"); len(active) != 1 {
		t.Fatalf("ActiveCoWWorkspaces = %d, want 1", len(active))
	}

	if err := coord.TeardownWorkerCoW(ctx, "swm-ws-1", "w1"); err != nil {
		t.Fatalf("TeardownWorkerCoW: %v", err)
	}
	if _, ok := coord.LookupCoWWorkspace("swm-ws-1", "w1"); ok {
		t.Fatal("expected worker CoW removed from coordinator after teardown")
	}
	if _, ok := mgr.Lookup(ws.ID); ok {
		t.Fatal("expected attached CoWRuntime to tear down underlying workspace")
	}
	if err := coord.CloseCoW(ctx); err != nil {
		t.Fatalf("CloseCoW: %v", err)
	}
}

func TestLanding_CoordinatorQueueThreeWayMergeConflictAndPeerOverlap(t *testing.T) {
	repoDir, baseSHA := initWorkspaceCoWTestRepo(t)
	ctx := context.Background()
	coord := workspace.NewCoordinator(t.TempDir(), time.Now, nil, nil, nil, nil, nil, nil, nil)
	mgr, err := workspacecow.NewManager(workspacecow.Config{RootDir: coord.CoWRootDir()})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	queue, err := workspacecow.NewLandingQueue(mgr)
	if err != nil {
		t.Fatalf("NewLandingQueue: %v", err)
	}
	coord.AttachCoWRuntime(cowRuntimeBridge{mgr: mgr})
	t.Cleanup(func() {
		_ = coord.CloseCoW(context.Background())
		coord.Close()
	})

	ws1, err := mgr.Provision(ctx, workspacecow.ProvisionRequest{RepoDir: repoDir, SwarmID: "swm-ws-2", WorkerName: "w1", TaskName: "t1", BaseCommit: baseSHA})
	if err != nil {
		t.Fatal(err)
	}
	ws2, err := mgr.Provision(ctx, workspacecow.ProvisionRequest{RepoDir: repoDir, SwarmID: "swm-ws-2", WorkerName: "w2", TaskName: "t2", BaseCommit: baseSHA})
	if err != nil {
		t.Fatal(err)
	}
	ws3, err := mgr.Provision(ctx, workspacecow.ProvisionRequest{RepoDir: repoDir, SwarmID: "swm-ws-2", WorkerName: "w3", TaskName: "t3", BaseCommit: baseSHA})
	if err != nil {
		t.Fatal(err)
	}
	for _, ws := range []*workspacecow.Workspace{ws1, ws2, ws3} {
		if err := coord.RegisterCoWWorkspace(toCoWRecord(ws)); err != nil {
			t.Fatal(err)
		}
	}

	orig, err := os.ReadFile(filepath.Join(repoDir, "pkg", "lib.go"))
	if err != nil {
		t.Fatal(err)
	}
	// w1 edits Top(); w2 edits non-overlapping Bottom(); w3 edits overlapping Top().
	if err := os.WriteFile(filepath.Join(ws1.Path, "pkg", "lib.go"), []byte(strings.Replace(string(orig), "return 1", "return 11", 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws2.Path, "pkg", "lib.go"), []byte(strings.Replace(string(orig), "return 2", "return 22", 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws3.Path, "pkg", "lib.go"), []byte(strings.Replace(string(orig), "return 1", "return 99", 1)), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := queue.Land(ctx, workspacecow.LandingRequest{
		RepoDir: repoDir, SwarmID: "swm-ws-2", TaskName: "t1", WorkerName: "w1", Workspace: ws1, TeardownAfterLand: true,
	}); err != nil {
		t.Fatalf("Land w1: %v", err)
	}
	coord.UnregisterCoWWorkspace(ws1.ID)

	res2, err := queue.Land(ctx, workspacecow.LandingRequest{
		RepoDir: repoDir, SwarmID: "swm-ws-2", TaskName: "t2", WorkerName: "w2", Workspace: ws2, TeardownAfterLand: true,
	})
	if err != nil {
		t.Fatalf("Land w2 3-way merge: %v", err)
	}
	coord.UnregisterCoWWorkspace(ws2.ID)
	if !res2.ThreeWayMerged {
		t.Fatalf("expected ThreeWayMerged=true, got %+v", res2)
	}

	_, err = queue.Land(ctx, workspacecow.LandingRequest{
		RepoDir: repoDir, SwarmID: "swm-ws-2", TaskName: "t3", WorkerName: "w3", Workspace: ws3,
	})
	err = coord.AnnotateCoWLandingError(repoDir, err)
	if !errors.Is(err, workspacecow.ErrHunkConflict) {
		t.Fatalf("expected ErrHunkConflict for overlapping w3 edit, got %v", err)
	}
	dirty, unmerged, dErr := worktree.DirtyPaths(ctx, repoDir)
	if dErr != nil || unmerged || len(dirty) != 0 {
		t.Fatalf("base repo polluted after conflict: dirty=%v unmerged=%v err=%v", dirty, unmerged, dErr)
	}
}

func TestCoW_CoordinatorRemoveRoutingDamagedPostRestartAndGenuineWorktree(t *testing.T) {
	repoDir, baseSHA := initWorkspaceCoWTestRepo(t)
	ctx := context.Background()

	t.Run("normal_and_damaged_cow_via_coordinator_remove", func(t *testing.T) {
		dataDir := t.TempDir()
		wtMgr := worktree.NewManager(filepath.Join(dataDir, "worktrees"))
		coord := workspace.NewCoordinator(dataDir, time.Now, nil, wtMgr, nil, nil, nil, nil, nil)
		cowMgr, err := workspacecow.NewManager(workspacecow.Config{RootDir: coord.CoWRootDir()})
		if err != nil {
			t.Fatalf("workspacecow.NewManager: %v", err)
		}
		coord.AttachCoWRuntime(cowRuntimeBridge{mgr: cowMgr})
		t.Cleanup(func() {
			_ = coord.CloseCoW(context.Background())
			coord.Close()
		})

		// (a) Normal CoW teardown via Coordinator.Remove with force=false and dirty upper edit.
		wsNormal, err := cowMgr.Provision(ctx, workspacecow.ProvisionRequest{
			RepoDir: repoDir, SwarmID: "swm-rm-1", WorkerName: "w-norm", TaskName: "t_norm", BaseCommit: baseSHA,
		})
		if err != nil {
			t.Fatalf("Provision normal: %v", err)
		}
		if err := coord.RegisterCoWWorkspace(toCoWRecord(wsNormal)); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(wsNormal.Path, "dirty.txt"), []byte("cow edit\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := coord.Remove(ctx, repoDir, wsNormal.Path, baseSHA, false); err != nil {
			t.Fatalf("Coordinator.Remove(normal CoW, force=false) failed: %v", err)
		}
		if _, err := os.Stat(wsNormal.SlotDir); !os.IsNotExist(err) {
			t.Fatalf("expected normal CoW SlotDir removed, stat err=%v", err)
		}
		if _, ok := coord.LookupCoWWorkspaceByID(wsNormal.ID); ok {
			t.Fatal("expected normal CoW record unregistered after Coordinator.Remove")
		}

		// (c) Damaged CoW merged/ missing .git via Coordinator.Remove (no spurious git fatal error).
		wsDamaged, err := cowMgr.Provision(ctx, workspacecow.ProvisionRequest{
			RepoDir: repoDir, SwarmID: "swm-rm-1", WorkerName: "w-dmg", TaskName: "t_dmg", BaseCommit: baseSHA,
		})
		if err != nil {
			t.Fatalf("Provision damaged: %v", err)
		}
		if err := coord.RegisterCoWWorkspace(toCoWRecord(wsDamaged)); err != nil {
			t.Fatal(err)
		}
		if err := os.RemoveAll(filepath.Join(wsDamaged.Path, ".git")); err != nil {
			t.Fatalf("remove .git: %v", err)
		}
		if _, err := coord.Remove(ctx, repoDir, wsDamaged.Path, baseSHA, false); err != nil {
			t.Fatalf("Coordinator.Remove(damaged CoW missing .git) failed: %v", err)
		}
		if _, err := os.Stat(wsDamaged.SlotDir); !os.IsNotExist(err) {
			t.Fatalf("expected damaged CoW SlotDir removed, stat err=%v", err)
		}

		// (e) Genuine git worktree removal via c.trees.Remove remains intact.
		wtInfo, err := coord.Create(ctx, repoDir, "swm-wt-1", "w-git")
		if err != nil {
			t.Fatalf("Create genuine worktree: %v", err)
		}
		if err := os.WriteFile(filepath.Join(wtInfo.Path, "uncommitted.txt"), []byte("dirty\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := coord.Remove(ctx, repoDir, wtInfo.Path, wtInfo.BaseCommit, false); !errors.Is(err, worktree.ErrUnmergedChanges) {
			t.Fatalf("expected ErrUnmergedChanges for dirty genuine worktree with force=false, got %v", err)
		}
		if _, err := coord.Remove(ctx, repoDir, wtInfo.Path, wtInfo.BaseCommit, true); err != nil {
			t.Fatalf("Coordinator.Remove(genuine worktree, force=true) failed: %v", err)
		}
		if _, err := os.Stat(wtInfo.Path); !os.IsNotExist(err) {
			t.Fatalf("expected genuine worktree dir removed, stat err=%v", err)
		}
	})

	t.Run("post_restart_cow_detection_and_teardown", func(t *testing.T) {
		dataDir := t.TempDir()
		wtMgr1 := worktree.NewManager(filepath.Join(dataDir, "worktrees"))
		coord1 := workspace.NewCoordinator(dataDir, time.Now, nil, wtMgr1, nil, nil, nil, nil, nil)
		cowMgr1, err := workspacecow.NewManager(workspacecow.Config{RootDir: coord1.CoWRootDir()})
		if err != nil {
			t.Fatal(err)
		}
		ws, err := cowMgr1.Provision(ctx, workspacecow.ProvisionRequest{
			RepoDir: repoDir, SwarmID: "swm-restart", WorkerName: "w1", TaskName: "t_rec", BaseCommit: baseSHA,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := coord1.RegisterCoWWorkspace(toCoWRecord(ws)); err != nil {
			t.Fatal(err)
		}
		// Simulate crash/restart: do NOT close cowMgr1 or tear down ws; open fresh Coordinator on same dataDir.
		coord1.Close()

		wtMgr2 := worktree.NewManager(filepath.Join(dataDir, "worktrees"))
		coord2 := workspace.NewCoordinator(dataDir, time.Now, nil, wtMgr2, nil, nil, nil, nil, nil)
		t.Cleanup(func() { coord2.Close() })

		rec, ok := coord2.LookupCoWWorkspace("swm-restart", "w1")
		if !ok || rec.ID != ws.ID {
			t.Fatalf("expected persisted CoW record after restart, got (%+v, %v)", rec, ok)
		}
		if _, err := coord2.Remove(ctx, repoDir, ws.Path, baseSHA, false); err != nil {
			t.Fatalf("post-restart Coordinator.Remove failed: %v", err)
		}
		if _, err := os.Stat(ws.SlotDir); !os.IsNotExist(err) {
			t.Fatalf("expected post-restart SlotDir removed, stat err=%v", err)
		}
		if _, ok := coord2.LookupCoWWorkspace("swm-restart", "w1"); ok {
			t.Fatal("expected post-restart CoW record removed after teardown")
		}
	})

	t.Run("genuine_merged_worktree_next_to_work_preserves_siblings_and_dirty_refusal", func(t *testing.T) {
		dataDir := t.TempDir()
		wtMgr := worktree.NewManager(filepath.Join(dataDir, "worktrees"))
		// Coordinator without pathRuntime exercises detectCoWSlotLocal directly.
		coord := workspace.NewCoordinator(dataDir, time.Now, nil, wtMgr, nil, nil, nil, nil, nil)
		t.Cleanup(func() { coord.Close() })

		parentDir := t.TempDir()
		workDir := filepath.Join(parentDir, "work")
		if err := os.MkdirAll(workDir, 0o755); err != nil {
			t.Fatal(err)
		}
		workKeep := filepath.Join(workDir, "keep.txt")
		if err := os.WriteFile(workKeep, []byte("unrelated work dir\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		sentinelPath := filepath.Join(parentDir, "sentinel.txt")
		if err := os.WriteFile(sentinelPath, []byte("sibling-sentinel\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		mergedWT := filepath.Join(parentDir, "merged")
		cmd := exec.Command("git", "worktree", "add", "-b", "wt-genuine-merged", "--", mergedWT, baseSHA)
		cmd.Dir = repoDir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git worktree add merged: %v\n%s", err, out)
		}
		if err := os.WriteFile(filepath.Join(mergedWT, "dirty.txt"), []byte("uncommitted\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		if _, err := coord.Remove(ctx, repoDir, mergedWT, baseSHA, false); !errors.Is(err, worktree.ErrUnmergedChanges) {
			t.Fatalf("expected ErrUnmergedChanges for dirty genuine merged worktree, got %v", err)
		}
		if _, err := os.Stat(mergedWT); err != nil {
			t.Fatalf("expected dirty merged worktree preserved on force=false, stat err=%v", err)
		}
		if got, err := os.ReadFile(sentinelPath); err != nil || string(got) != "sibling-sentinel\n" {
			t.Fatalf("expected sibling sentinel preserved on force=false, got (%q, %v)", string(got), err)
		}
		if got, err := os.ReadFile(workKeep); err != nil || string(got) != "unrelated work dir\n" {
			t.Fatalf("expected sibling work dir preserved on force=false, got (%q, %v)", string(got), err)
		}

		if _, err := coord.Remove(ctx, repoDir, mergedWT, baseSHA, true); err != nil {
			t.Fatalf("Coordinator.Remove(genuine merged worktree, force=true) failed: %v", err)
		}
		if _, err := os.Stat(mergedWT); !os.IsNotExist(err) {
			t.Fatalf("expected genuine merged worktree dir removed on force=true, stat err=%v", err)
		}
		if got, err := os.ReadFile(sentinelPath); err != nil || string(got) != "sibling-sentinel\n" {
			t.Fatalf("expected sibling sentinel preserved after force=true remove, got (%q, %v)", string(got), err)
		}
		if got, err := os.ReadFile(workKeep); err != nil || string(got) != "unrelated work dir\n" {
			t.Fatalf("expected sibling work dir preserved after force=true remove, got (%q, %v)", string(got), err)
		}
	})
}
