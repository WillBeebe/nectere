package worktree

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func initTestRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	run := func(args ...string) {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
	}
	run("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("hello\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	run("add", "README.md")
	run("commit", "-m", "initial commit")
	return dir
}

func TestWorktree_LifecycleAndDirtyProtection(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	mgr := NewManager(filepath.Join(t.TempDir(), "worktrees"))

	wt1, err := mgr.Create(ctx, repo, "swarm-abc123456", "coder-1")
	if err != nil {
		t.Fatalf("Create wt1: %v", err)
	}
	wt2, err := mgr.Create(ctx, repo, "swarm-abc123456", "coder-2")
	if err != nil {
		t.Fatalf("Create wt2: %v", err)
	}
	if wt1.Path == wt2.Path || wt1.Branch == wt2.Branch {
		t.Fatalf("expected distinct worktrees/branches: %+v vs %+v", wt1, wt2)
	}

	// Parallel isolated edit in wt1 does not dirty repo or wt2.
	if err := os.WriteFile(filepath.Join(wt1.Path, "feature.txt"), []byte("work\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	st1, err := mgr.Inspect(ctx, wt1.Path, wt1.BaseCommit)
	if err != nil || !st1.Dirty || len(st1.ChangedFiles) != 1 {
		t.Fatalf("expected wt1 dirty with 1 file, got %+v err=%v", st1, err)
	}
	st2, err := mgr.Inspect(ctx, wt2.Path, wt2.BaseCommit)
	if err != nil || st2.Dirty {
		t.Fatalf("expected wt2 clean, got %+v err=%v", st2, err)
	}

	// Removing dirty wt1 without force must fail closed with ErrUnmergedChanges.
	if _, err := mgr.Remove(ctx, wt1.RepoRoot, wt1.Path, wt1.BaseCommit, false); !errors.Is(err, ErrUnmergedChanges) {
		t.Fatalf("expected ErrUnmergedChanges, got %v", err)
	}

	// Clean wt2 removes cleanly without force.
	if _, err := mgr.Remove(ctx, wt2.RepoRoot, wt2.Path, wt2.BaseCommit, false); err != nil {
		t.Fatalf("Remove clean wt2 failed: %v", err)
	}
	if _, err := os.Stat(wt2.Path); !os.IsNotExist(err) {
		t.Fatalf("expected wt2 dir removed, stat err=%v", err)
	}

	// Dirty wt1 removes cleanly with force=true.
	if _, err := mgr.Remove(ctx, wt1.RepoRoot, wt1.Path, wt1.BaseCommit, true); err != nil {
		t.Fatalf("Force remove wt1 failed: %v", err)
	}

	// Merged worktree branch (commits ahead of baseCommit but already merged into repo HEAD)
	// removes cleanly WITHOUT force=true!
	wt3, err := mgr.Create(ctx, repo, "swarm-abc123456", "coder-3")
	if err != nil {
		t.Fatalf("Create wt3: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wt3.Path, "merged.txt"), []byte("ok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit := func(dir string, args ...string) {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
	}
	runGit(wt3.Path, "add", "merged.txt")
	runGit(wt3.Path, "commit", "-m", "add merged.txt")

	// Before merge: Remove(force=false) MUST block.
	if _, err := mgr.Remove(ctx, wt3.RepoRoot, wt3.Path, wt3.BaseCommit, false); !errors.Is(err, ErrUnmergedChanges) {
		t.Fatalf("expected ErrUnmergedChanges before merge, got %v", err)
	}
	// After fast-forward merge into main HEAD: Remove(force=false) MUST succeed and delete the local nectere/* branch.
	runGit(repo, "merge", "--ff-only", wt3.Branch)
	if _, err := mgr.Remove(ctx, wt3.RepoRoot, wt3.Path, wt3.BaseCommit, false); err != nil {
		t.Fatalf("expected clean Remove after merging branch into HEAD, got %v", err)
	}
	if branchExists(ctx, repo, wt3.Branch) {
		t.Fatalf("expected merged local branch %q to be deleted on Remove", wt3.Branch)
	}
}

func TestConcurrentWorktreeCreateNoLockCollisionAndUniqueBranchSuffix(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	baseDir := filepath.Join(t.TempDir(), "worktrees")
	mgr := NewManager(baseDir)

	// Two same-day swarms with distinct 8-hex suffixes must NOT collide on branch prefix.
	swarms := []string{
		"swm-20261206-175815-aaaaaaaa",
		"swm-20261206-175815-bbbbbbbb",
	}
	const perSwarm = 4
	var wg sync.WaitGroup
	infos := make([]*Info, len(swarms)*perSwarm)
	errs := make([]error, len(swarms)*perSwarm)

	for si, sw := range swarms {
		for wi := 0; wi < perSwarm; wi++ {
			idx := si*perSwarm + wi
			wg.Add(1)
			go func(slot int, swarmID, member string) {
				defer wg.Done()
				info, err := mgr.Create(ctx, repo, swarmID, member)
				infos[slot] = info
				errs[slot] = err
			}(idx, sw, fmt.Sprintf("worker-%d", wi+1))
		}
	}
	wg.Wait()

	seenPaths := make(map[string]bool)
	seenBranches := make(map[string]bool)
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent Create[%d] failed: %v", i, err)
		}
		info := infos[i]
		if seenPaths[info.Path] {
			t.Fatalf("duplicate worktree path: %s", info.Path)
		}
		seenPaths[info.Path] = true
		if seenBranches[info.Branch] {
			t.Fatalf("duplicate branch name: %s", info.Branch)
		}
		seenBranches[info.Branch] = true
		expectedPrefix := "nectere/aaaaaaaa/"
		if i >= perSwarm {
			expectedPrefix = "nectere/bbbbbbbb/"
		}
		if !strings.HasPrefix(info.Branch, expectedPrefix) {
			t.Fatalf("expected branch prefix %q, got %q", expectedPrefix, info.Branch)
		}
	}

	// Concurrent force removal must also serialize cleanly and prune both empty swarm parent dirs.
	for i := range infos {
		wg.Add(1)
		go func(info *Info) {
			defer wg.Done()
			if _, err := mgr.Remove(ctx, info.RepoRoot, info.Path, info.BaseCommit, true); err != nil {
				t.Errorf("concurrent Remove(%s) failed: %v", info.Path, err)
			}
		}(infos[i])
	}
	wg.Wait()

	for _, sw := range swarms {
		parent := filepath.Join(baseDir, sw)
		if _, err := os.Stat(parent); !os.IsNotExist(err) {
			t.Fatalf("expected empty parent dir %q to be pruned, stat err=%v", parent, err)
		}
	}
}

func TestWorktreeRemoveForceSkipsInspectAndCleansParentDir(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	baseDir := filepath.Join(t.TempDir(), "worktrees")
	mgr := NewManager(baseDir)

	swarmID := "swm-20261206-180000-64a303fb"
	wt, err := mgr.Create(ctx, repo, swarmID, "dev-1")
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if wt.Branch != "nectere/64a303fb/dev-1" {
		t.Fatalf("expected branch nectere/64a303fb/dev-1, got %q", wt.Branch)
	}
	if err := os.WriteFile(filepath.Join(wt.Path, "dirty.txt"), []byte("dirty\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Non-force Remove returns ErrUnmergedChanges WITH DiffStat populated.
	st, err := mgr.Remove(ctx, wt.RepoRoot, wt.Path, wt.BaseCommit, false)
	if !errors.Is(err, ErrUnmergedChanges) || st == nil || !st.Dirty {
		t.Fatalf("expected ErrUnmergedChanges with dirty status, got st=%+v err=%v", st, err)
	}

	// Force Remove skips Inspect (returns nil Status), removes worktree + local branch, and prunes empty parent dir.
	stForce, err := mgr.Remove(ctx, wt.RepoRoot, wt.Path, wt.BaseCommit, true)
	if err != nil {
		t.Fatalf("force Remove failed: %v", err)
	}
	if stForce != nil {
		t.Fatalf("expected force=true to skip Inspect and return nil Status, got %+v", stForce)
	}
	if branchExists(ctx, repo, wt.Branch) {
		t.Fatalf("expected local branch %q to be deleted on force Remove", wt.Branch)
	}
	parent := filepath.Join(baseDir, swarmID)
	if _, err := os.Stat(parent); !os.IsNotExist(err) {
		t.Fatalf("expected empty parent dir %q pruned, stat err=%v", parent, err)
	}
	// CleanupSwarmDir is idempotent when already pruned.
	if err := mgr.CleanupSwarmDir(swarmID); err != nil {
		t.Fatalf("CleanupSwarmDir on missing dir failed: %v", err)
	}
}

func runGitTest(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestNestedWorktreeCommonDirLockAndMergeChild(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	baseDir := filepath.Join(t.TempDir(), "worktrees")
	mgr := NewManager(baseDir)

	parentWT, err := mgr.Create(ctx, repo, "swm-20261207-000000-11111111", "parent")
	if err != nil {
		t.Fatalf("Create parentWT: %v", err)
	}
	if parentWT.CommonGitDir == "" || parentWT.ParentWorktree != "" {
		t.Fatalf("unexpected parentWT metadata: %+v", parentWT)
	}

	// Dirty parentWT must reject Create without autoCheckpoint.
	if err := os.WriteFile(filepath.Join(parentWT.Path, "dirty_parent.txt"), []byte("wip\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Create(ctx, parentWT.Path, "swm-20261207-000000-22222222", "child-fail"); !errors.Is(err, ErrDirtyBase) {
		t.Fatalf("expected ErrDirtyBase on dirty parentWT, got %v", err)
	}

	// CreateWithOptions(AutoCheckpoint: true) commits wip(nectere): parent checkpoint and creates flat child.
	child1, err := mgr.CreateWithOptions(ctx, parentWT.Path, "swm-20261207-000000-22222222", "child-1", CreateOptions{AutoCheckpoint: true})
	if err != nil {
		t.Fatalf("CreateWithOptions child1: %v", err)
	}
	// Must live flat under baseDir/<swarm>/<member>, NEVER inside parentWT.Path.
	if strings.HasPrefix(child1.Path, parentWT.Path+string(filepath.Separator)) {
		t.Fatalf("child1 must be flat under baseDir, not nested inside parentWT: child=%q parent=%q", child1.Path, parentWT.Path)
	}
	if child1.ParentWorktree != parentWT.Path || child1.ParentBranch != parentWT.Branch || child1.CommonGitDir != parentWT.CommonGitDir {
		t.Fatalf("unexpected nested child1 metadata: %+v (parent=%+v)", child1, parentWT)
	}
	lastMsg := runGitTest(t, parentWT.Path, "log", "-1", "--pretty=%s")
	if lastMsg != "wip(nectere): parent checkpoint" {
		t.Fatalf("expected auto-checkpoint commit message, got %q", lastMsg)
	}

	// Cannot remove parentWT while child1 is still tracked in .nectere-wt-meta.json (even across daemon restart!).
	restartedMgr := NewManager(baseDir)
	if _, err := restartedMgr.Remove(ctx, parentWT.RepoRoot, parentWT.Path, parentWT.BaseCommit, true); !errors.Is(err, ErrHasActiveChildren) {
		t.Fatalf("expected ErrHasActiveChildren removing parentWT across restart, got %v", err)
	}

	// Fast-forward MergeChild when parentWT hasn't diverged.
	if err := os.WriteFile(filepath.Join(child1.Path, "child1.txt"), []byte("ff-content\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, child1.Path, "add", "child1.txt")
	runGitTest(t, child1.Path, "commit", "-m", "child1 feature")

	merged1, err := restartedMgr.MergeChild(ctx, parentWT.Path, child1)
	if err != nil {
		t.Fatalf("MergeChild FF failed: %v", err)
	}
	if merged1.MergedIntoBranch != parentWT.Branch || merged1.MergedCommit == "" {
		t.Fatalf("expected MergedIntoBranch=%q and MergedCommit, got %+v", parentWT.Branch, merged1)
	}
	if data, err := os.ReadFile(filepath.Join(parentWT.Path, "child1.txt")); err != nil || string(data) != "ff-content\n" {
		t.Fatalf("expected child1.txt fast-forwarded into parentWT, got %q err=%v", data, err)
	}

	// Now create child2 from parentWT, advance parentWT independently (diverge), and cherry-pick MergeChild.
	child2, err := restartedMgr.Create(ctx, parentWT.Path, "swm-20261207-000000-22222222", "child-2")
	if err != nil {
		t.Fatalf("Create child2: %v", err)
	}
	if err := os.WriteFile(filepath.Join(parentWT.Path, "parent_other.txt"), []byte("parent-diverge\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, parentWT.Path, "add", "parent_other.txt")
	runGitTest(t, parentWT.Path, "commit", "-m", "parent diverge commit")

	if err := os.WriteFile(filepath.Join(child2.Path, "child2.txt"), []byte("cp-content\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, child2.Path, "add", "child2.txt")
	runGitTest(t, child2.Path, "commit", "-m", "child2 feature")

	merged2, err := restartedMgr.MergeChild(ctx, parentWT.Path, child2)
	if err != nil {
		t.Fatalf("MergeChild cherry-pick failed: %v", err)
	}
	if merged2.MergedIntoBranch != parentWT.Branch || merged2.MergedCommit == "" {
		t.Fatalf("expected cherry-pick merge metadata, got %+v", merged2)
	}
	if data, err := os.ReadFile(filepath.Join(parentWT.Path, "child2.txt")); err != nil || string(data) != "cp-content\n" {
		t.Fatalf("expected child2.txt cherry-picked into parentWT, got %q err=%v", data, err)
	}

	// Concurrent Create + Remove under shared commonDir lock must not race or fail git index/worktree lock.
	var wg sync.WaitGroup
	errs := make(chan error, 6)
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			c, err := restartedMgr.Create(ctx, parentWT.Path, "swm-20261207-000000-33333333", fmt.Sprintf("par-%d", idx))
			if err != nil {
				errs <- err
				return
			}
			if _, err := restartedMgr.Remove(ctx, c.RepoRoot, c.Path, c.BaseCommit, false); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent nested Create/Remove under commonDir lock failed: %v", err)
	}
}

func TestWorktreeRemoveMergedChildAndAbortConflict(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	baseDir := filepath.Join(t.TempDir(), "worktrees")
	mgr := NewManager(baseDir)

	parentWT, err := mgr.Create(ctx, repo, "swm-20261207-000000-44444444", "parent")
	if err != nil {
		t.Fatalf("Create parentWT: %v", err)
	}

	// 1. Conflict during MergeChild must abort cherry-pick cleanly without wedging parentWT.
	conflictChild, err := mgr.Create(ctx, parentWT.Path, "swm-20261207-000000-55555555", "conflict-child")
	if err != nil {
		t.Fatalf("Create conflictChild: %v", err)
	}
	if err := os.WriteFile(filepath.Join(parentWT.Path, "README.md"), []byte("parent-version\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, parentWT.Path, "add", "README.md")
	runGitTest(t, parentWT.Path, "commit", "-m", "parent edit README")

	if err := os.WriteFile(filepath.Join(conflictChild.Path, "README.md"), []byte("child-version\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, conflictChild.Path, "add", "README.md")
	runGitTest(t, conflictChild.Path, "commit", "-m", "child conflicting edit README")

	if _, err := mgr.MergeChild(ctx, parentWT.Path, conflictChild); !errors.Is(err, ErrMergeConflict) {
		t.Fatalf("expected ErrMergeConflict, got %v", err)
	}
	// parentWT must be clean and NOT wedged in CHERRY_PICK_HEAD.
	if st := runGitTest(t, parentWT.Path, "status", "--porcelain"); st != "" {
		t.Fatalf("expected clean parentWT after cherry-pick --abort, got %q", st)
	}
	cpHeadCmd := exec.Command("git", "rev-parse", "--verify", "--quiet", "CHERRY_PICK_HEAD")
	cpHeadCmd.Dir = parentWT.Path
	if err := cpHeadCmd.Run(); err == nil {
		t.Fatalf("expected CHERRY_PICK_HEAD to be cleared after abort")
	}

	// Unmerged conflictChild MUST fail non-force Remove.
	if _, err := mgr.Remove(ctx, conflictChild.RepoRoot, conflictChild.Path, conflictChild.BaseCommit, false); !errors.Is(err, ErrUnmergedChanges) {
		t.Fatalf("expected ErrUnmergedChanges on unmerged conflictChild, got %v", err)
	}

	// 2. Non-conflicting child cherry-picked onto parentWT (NOT root main HEAD!) must pass Remove(force=false)
	// even after daemon restart!
	okChild, err := mgr.Create(ctx, parentWT.Path, "swm-20261207-000000-55555555", "ok-child")
	if err != nil {
		t.Fatalf("Create okChild: %v", err)
	}
	if err := os.WriteFile(filepath.Join(okChild.Path, "ok.txt"), []byte("ok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, okChild.Path, "add", "ok.txt")
	runGitTest(t, okChild.Path, "commit", "-m", "ok feature")

	if _, err := mgr.MergeChild(ctx, parentWT.Path, okChild); err != nil {
		t.Fatalf("MergeChild okChild failed: %v", err)
	}

	// Simulate daemon restart before removing okChild.
	restarted := NewManager(baseDir)
	if _, err := restarted.Remove(ctx, okChild.RepoRoot, okChild.Path, okChild.BaseCommit, false); err != nil {
		t.Fatalf("expected Remove(force=false) on cherry-pick-merged okChild to succeed (parent branch, not root HEAD), got %v", err)
	}
	if branchExists(ctx, repo, okChild.Branch) {
		t.Fatalf("expected merged child branch %q to be deleted", okChild.Branch)
	}

	// Parent still has conflictChild in metadata until force-removed.
	if _, err := restarted.Remove(ctx, parentWT.RepoRoot, parentWT.Path, parentWT.BaseCommit, true); !errors.Is(err, ErrHasActiveChildren) {
		t.Fatalf("expected ErrHasActiveChildren while conflictChild remains, got %v", err)
	}
	if _, err := restarted.Remove(ctx, conflictChild.RepoRoot, conflictChild.Path, conflictChild.BaseCommit, true); err != nil {
		t.Fatalf("force Remove conflictChild: %v", err)
	}
	// Once all children removed, force Remove on parentWT succeeds.
	if _, err := restarted.Remove(ctx, parentWT.RepoRoot, parentWT.Path, parentWT.BaseCommit, true); err != nil {
		t.Fatalf("force Remove parentWT after children removed: %v", err)
	}
}
