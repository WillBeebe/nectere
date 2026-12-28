package swarm

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

func TestCoWTeardown_KillMemberFinishSwarmDamagedPostRestartAndGenuineWorktree(t *testing.T) {
	t.Run("normal_cow_teardown_via_kill_member", func(t *testing.T) {
		repoDir, _ := initSwarmCoWTestRepo(t)
		h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

		repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
		f := h.initSwarm("conv-coord-cow-td-a", "CoW Normal Teardown", "Verify KillMember tears down CoW cleanly",
			func(r *InitSwarmRequest) {
				r.WorkspaceURIs = []string{repoURI}
				r.AutoDispatch = boolPtr(false)
			})
		w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceCoW })
		wantEq(t, w1.WorkspaceMode, WorkspaceCoW, "w1 WorkspaceMode")

		cowMgr, err := h.mgr.CoWManager()
		noErr(t, err, "CoWManager")
		ws, ok := cowMgr.LookupByWorker(f.id, w1.Name)
		wantTrue(t, ok && ws != nil, "expected live CoW workspace")

		noErr(t, os.WriteFile(filepath.Join(w1.Worktree.Path, "scratch.txt"), []byte("dirty upper\n"), 0o644), "write dirty file")

		// force=false must cleanly tear down CoW without running git worktree remove.
		_, err = h.mgr.KillMember(h.ctx, f.id, f.coordConv, w1.Name, false)
		noErr(t, err, "KillMember CoW")

		_, statErr := os.Stat(ws.SlotDir)
		wantTrue(t, os.IsNotExist(statErr), "expected CoW SlotDir removed, got %v", statErr)
		if _, tracked := cowMgr.LookupByWorker(f.id, w1.Name); tracked {
			t.Fatal("expected CoW workspace untracked after KillMember")
		}
		mounts, err := worktree.ListMountedOverlays([]string{ws.SlotDir})
		noErr(t, err, "ListMountedOverlays")
		wantEq(t, len(mounts), 0, "zero leaked overlay mounts")
	})

	t.Run("finish_swarm_kill_members_true_with_cow_member", func(t *testing.T) {
		repoDir, _ := initSwarmCoWTestRepo(t)
		h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

		repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
		f := h.initSwarm("conv-coord-cow-td-b", "FinishSwarm CoW", "Verify FinishSwarm(kill_members=true) tears down CoW cleanly",
			func(r *InitSwarmRequest) {
				r.WorkspaceURIs = []string{repoURI}
				r.AutoDispatch = boolPtr(false)
				r.AutoSettle = true
			})
		f.spawn("v1", RoleVerifier, "", parked)
		w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceCoW })
		f.tasks(CreateTaskRequest{
			Name:       "t_finish",
			Purpose:    "Edit calc.go in CoW and settle before FinishSwarm",
			OwnedPaths: []string{"pkg/calc.go"},
			Witnesses:  []string{"v1"},
		})
		f.claim("t_finish", w1.Name)

		cowMgr, err := h.mgr.CoWManager()
		noErr(t, err, "CoWManager")
		ws, ok := cowMgr.LookupByWorker(f.id, w1.Name)
		wantTrue(t, ok && ws != nil, "expected live CoW workspace")

		orig, err := os.ReadFile(filepath.Join(w1.Worktree.Path, "pkg", "calc.go"))
		noErr(t, err, "read calc.go")
		noErr(t, os.WriteFile(filepath.Join(w1.Worktree.Path, "pkg", "calc.go"),
			[]byte(strings.Replace(string(orig), "return x + 1", "return x + 88", 1)), 0o644), "edit calc.go")

		f.report(w1.Name, "t_finish", "updated Alpha")
		f.review("v1", "t_finish", false, "approved")

		// FinishSwarmWithOptions(..., killMembers=true) uses force=false and runs KillMembersBatch.
		snap, err := h.mgr.FinishSwarmWithOptions(h.ctx, f.id, f.coordConv, SwarmStatusCompleted, true)
		noErr(t, err, "FinishSwarmWithOptions(killMembers=true)")
		wantEq(t, snap.Status, SwarmStatusCompleted, "swarm completed")

		_, statErr := os.Stat(ws.SlotDir)
		wantTrue(t, os.IsNotExist(statErr), "expected CoW SlotDir removed on FinishSwarm(killMembers=true), got %v", statErr)
		landed, err := os.ReadFile(filepath.Join(repoDir, "pkg", "calc.go"))
		noErr(t, err, "read landed calc.go")
		wantContains(t, string(landed), "return x + 88")
		mounts, err := worktree.ListMountedOverlays([]string{ws.SlotDir})
		noErr(t, err, "ListMountedOverlays")
		wantEq(t, len(mounts), 0, "zero leaked overlay mounts")
	})

	t.Run("damaged_cow_merged_missing_git_finish_swarm", func(t *testing.T) {
		repoDir, _ := initSwarmCoWTestRepo(t)
		h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

		repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
		f := h.initSwarm("conv-coord-cow-td-c", "Damaged CoW", "Verify damaged CoW merged/ missing .git cleans up without git fatal error",
			func(r *InitSwarmRequest) {
				r.WorkspaceURIs = []string{repoURI}
				r.AutoDispatch = boolPtr(false)
			})
		w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceCoW })

		cowMgr, err := h.mgr.CoWManager()
		noErr(t, err, "CoWManager")
		ws, ok := cowMgr.LookupByWorker(f.id, w1.Name)
		wantTrue(t, ok && ws != nil, "expected live CoW workspace")

		// Damage merged/ by removing .git and writing non-git file.
		noErr(t, os.RemoveAll(filepath.Join(w1.Worktree.Path, ".git")), "remove .git from CoW checkout")
		noErr(t, os.WriteFile(filepath.Join(w1.Worktree.Path, "orphan.txt"), []byte("damaged\n"), 0o644), "write orphan file")

		_, err = h.mgr.FinishSwarmWithOptions(h.ctx, f.id, f.coordConv, SwarmStatusCancelled, true)
		noErr(t, err, "FinishSwarmWithOptions on damaged CoW")

		_, statErr := os.Stat(ws.SlotDir)
		wantTrue(t, os.IsNotExist(statErr), "expected damaged CoW SlotDir removed, got %v", statErr)
	})

	t.Run("post_restart_cow_detection_and_teardown", func(t *testing.T) {
		repoDir, _ := initSwarmCoWTestRepo(t)
		dir := t.TempDir()
		ls := newTestFakeLS()
		mgr1, err := NewManager(ls, dir, dir, nil)
		noErr(t, err, "NewManager 1")

		repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
		initRes, err := mgr1.InitSwarm(context.Background(), InitSwarmRequest{
			CoordinatorConvID: "conv-coord-cow-td-d",
			Title:             "Post-Restart CoW",
			GoalPurpose:       "Verify post-restart CoW teardown",
			WorkspaceURIs:     []string{repoURI},
			AutoDispatch:      boolPtr(false),
		})
		noErr(t, err, "InitSwarm")
		w1, err := mgr1.SpawnMember(context.Background(), SpawnMemberRequest{
			SwarmID:      initRes.SwarmID,
			CallerConvID: "conv-coord-cow-td-d",
			Name:         "w1",
			Role:         RoleWorker,
			Brief:        "post-restart CoW test worker",
			Workspace:    WorkspaceCoW,
		})
		noErr(t, err, "SpawnMember CoW")

		cowMgr1, err := mgr1.CoWManager()
		noErr(t, err, "CoWManager 1")
		ws, ok := cowMgr1.LookupByWorker(initRes.SwarmID, w1.Name)
		wantTrue(t, ok && ws != nil, "expected CoW workspace in mgr1")
		slotDir := ws.SlotDir

		// Simulate process restart WITHOUT calling mgr1.CloseCoW().
		t.Cleanup(mgr1.Close)
		mgr2, err := NewManager(ls, dir, dir, nil)
		noErr(t, err, "NewManager 2 (post-restart)")
		t.Cleanup(func() {
			_ = mgr2.CloseCoW(context.Background())
			mgr2.Close()
		})

		_, err = mgr2.FinishSwarmWithOptions(context.Background(), initRes.SwarmID, "conv-coord-cow-td-d", SwarmStatusCancelled, true)
		noErr(t, err, "FinishSwarmWithOptions post-restart CoW")

		_, statErr := os.Stat(slotDir)
		wantTrue(t, os.IsNotExist(statErr), "expected post-restart CoW SlotDir removed, got %v", statErr)
		mounts, err := worktree.ListMountedOverlays([]string{slotDir})
		noErr(t, err, "ListMountedOverlays post-restart")
		wantEq(t, len(mounts), 0, "zero leaked overlay mounts after post-restart teardown")
	})

	t.Run("prune_child_swarm_with_cow_member", func(t *testing.T) {
		repoDir, _ := initSwarmCoWTestRepo(t)
		h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

		repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
		parent := h.initSwarm("conv-coord-cow-prune-p", "Parent", "Parent swarm",
			func(r *InitSwarmRequest) {
				r.WorkspaceURIs = []string{repoURI}
				r.AutoDispatch = boolPtr(false)
			})
		pw := parent.spawn("pw", RoleWorker, "")
		parent.tasks(CreateTaskRequest{Name: "t_parent", Purpose: "delegate", OwnedPaths: []string{"pkg/calc.go"}})
		parent.claim("t_parent", pw.Name)

		child := parent.sprout(pw.Name, "t_parent", "Child CoW", func(r *InitSwarmRequest) {
			r.WorkspaceURIs = []string{repoURI}
			r.AutoDispatch = boolPtr(false)
		})
		cw := child.spawn("cw", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceCoW })
		cowMgr, err := h.mgr.CoWManager()
		noErr(t, err, "CoWManager")
		ws, ok := cowMgr.LookupByWorker(child.id, cw.Name)
		wantTrue(t, ok && ws != nil, "expected child CoW workspace")

		_, err = h.mgr.PruneChildSwarm(h.ctx, parent.coordConv, child.id, "prune test", true)
		noErr(t, err, "PruneChildSwarm")

		_, statErr := os.Stat(ws.SlotDir)
		wantTrue(t, os.IsNotExist(statErr), "expected pruned child CoW SlotDir removed, got %v", statErr)
	})

	t.Run("genuine_git_worktree_removal_preserved", func(t *testing.T) {
		repoDir, _ := initSwarmCoWTestRepo(t)
		h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())

		repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
		f := h.initSwarm("conv-coord-cow-td-e", "Genuine Worktree", "Verify genuine WorkspaceWorktree removal remains preserved",
			func(r *InitSwarmRequest) {
				r.WorkspaceURIs = []string{repoURI}
				r.AutoDispatch = boolPtr(false)
			})
		w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceWorktree })
		wantEq(t, w1.WorkspaceMode, WorkspaceWorktree, "w1 WorkspaceMode")
		wantTrue(t, w1.Worktree != nil && w1.Worktree.Path != "", "expected genuine worktree path")

		// Clean genuine git worktree removes cleanly via FinishSwarm(killMembers=true).
		_, err := h.mgr.FinishSwarmWithOptions(h.ctx, f.id, f.coordConv, SwarmStatusCompleted, true)
		noErr(t, err, "FinishSwarmWithOptions genuine worktree")

		_, statErr := os.Stat(w1.Worktree.Path)
		wantTrue(t, os.IsNotExist(statErr), "expected genuine git worktree removed, got %v", statErr)
	})
}
