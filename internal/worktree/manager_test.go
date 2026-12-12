package worktree

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type seedRepoEntry struct {
	rel   string
	isDir bool
	mode  fs.FileMode
	data  []byte
}

var (
	seedRepoOnce    sync.Once
	seedRepoEntries []seedRepoEntry
	seedRepoErr     error
)

func loadSeedRepoTemplate() ([]seedRepoEntry, error) {
	seedRepoOnce.Do(func() {
		tmp, err := os.MkdirTemp("", "nectere-wt-seed-*")
		if err != nil {
			seedRepoErr = err
			return
		}
		defer os.RemoveAll(tmp)

		run := func(args ...string) error {
			cmd := exec.Command(resolvedGitBin(), args...)
			cmd.Dir = tmp
			cmd.Env = append(os.Environ(),
				"GIT_AUTHOR_NAME=Test",
				"GIT_AUTHOR_EMAIL=test@example.com",
				"GIT_COMMITTER_NAME=Test",
				"GIT_COMMITTER_EMAIL=test@example.com",
			)
			if out, err := cmd.CombinedOutput(); err != nil {
				return fmt.Errorf("git %v failed: %v\n%s", args, err, out)
			}
			return nil
		}
		if err := run("init", "-b", "main"); err != nil {
			seedRepoErr = err
			return
		}
		// Ephemeral test repos only: skip per-object fsync and auto-gc to avoid ext4 journal contention under t.Parallel().
		_ = run("config", "core.fsync", "none")
		_ = run("config", "gc.auto", "0")
		if err := os.WriteFile(filepath.Join(tmp, "README.md"), []byte("hello\n"), 0o600); err != nil {
			seedRepoErr = err
			return
		}
		if err := run("add", "README.md"); err != nil {
			seedRepoErr = err
			return
		}
		if err := run("commit", "-m", "initial commit"); err != nil {
			seedRepoErr = err
			return
		}

		var entries []seedRepoEntry
		err = filepath.WalkDir(tmp, func(p string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			rel, err := filepath.Rel(tmp, p)
			if err != nil || rel == "." {
				return err
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			if d.IsDir() {
				entries = append(entries, seedRepoEntry{rel: rel, isDir: true, mode: info.Mode().Perm()})
				return nil
			}
			data, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			entries = append(entries, seedRepoEntry{rel: rel, mode: info.Mode().Perm(), data: data})
			return nil
		})
		if err != nil {
			seedRepoErr = err
			return
		}
		seedRepoEntries = entries
	})
	return seedRepoEntries, seedRepoErr
}

func initTestRepo(t *testing.T) string {
	t.Helper()
	entries, err := loadSeedRepoTemplate()
	if err != nil {
		t.Fatalf("seed template repo: %v", err)
	}
	dir := t.TempDir()
	for _, e := range entries {
		dst := filepath.Join(dir, e.rel)
		if e.isDir {
			if err := os.MkdirAll(dst, e.mode|0o700); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, e.data, e.mode); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestWorktree_LifecycleAndDirtyProtection(t *testing.T) {
	t.Parallel()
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
		cmd := exec.Command(resolvedGitBin(), args...)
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
	t.Parallel()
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
	t.Parallel()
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
	cmd := exec.Command(resolvedGitBin(), args...)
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
	t.Parallel()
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
	t.Parallel()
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
	cpHeadCmd := exec.Command(resolvedGitBin(), "rev-parse", "--verify", "--quiet", "CHERRY_PICK_HEAD")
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

func fileSHA256(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func TestGitFlagsAndRepoIdentity(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Verify LocalSafeGitFlags and UntrustedGitFlags contracts.
	localJoined := strings.Join(LocalSafeGitFlags, " ")
	for _, want := range []string{
		"core.hooksPath=/dev/null",
		"core.fsmonitor=false",
		"protocol.ext.allow=never",
		"protocol.file.allow=user",
		"submodule.recurse=false",
	} {
		if !strings.Contains(localJoined, want) {
			t.Fatalf("LocalSafeGitFlags missing %q: %v", want, LocalSafeGitFlags)
		}
	}
	if strings.Contains(localJoined, "core.symlinks=false") {
		t.Fatalf("LocalSafeGitFlags must preserve repo symlinks, got %v", LocalSafeGitFlags)
	}
	untrustedJoined := strings.Join(UntrustedGitFlags, " ")
	for _, want := range []string{
		"core.hooksPath=/dev/null",
		"core.fsmonitor=false",
		"core.symlinks=false",
		"protocol.ext.allow=never",
		"protocol.file.allow=user",
		"submodule.recurse=false",
		"filter.lfs.smudge=",
		"filter.lfs.process=",
	} {
		if !strings.Contains(untrustedJoined, want) {
			t.Fatalf("UntrustedGitFlags missing %q: %v", want, UntrustedGitFlags)
		}
	}

	repo := initTestRepo(t)
	rootCommit := runGitTest(t, repo, "rev-list", "--max-parents=0", "--all")
	expectedHash := sha256.Sum256([]byte("nectere-repo-fp/v1:" + rootCommit))
	expectedFP := hex.EncodeToString(expectedHash[:])

	top, common, branch, head, fp, err := RepoIdentity(ctx, "file://"+repo)
	if err != nil {
		t.Fatalf("RepoIdentity(main): %v", err)
	}
	if top != cleanAbsPath(repo) || common != filepath.Join(cleanAbsPath(repo), ".git") {
		t.Fatalf("unexpected paths: top=%q common=%q repo=%q", top, common, repo)
	}
	if branch != "main" || head != rootCommit || fp != expectedFP {
		t.Fatalf("unexpected identity: branch=%q head=%q fp=%q wantFP=%q", branch, head, fp, expectedFP)
	}

	// Subdirectory inside repo resolves to same identity.
	sub := filepath.Join(repo, "nested", "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	subTop, subCommon, subBranch, subHead, subFP, err := RepoIdentity(ctx, sub)
	if err != nil {
		t.Fatalf("RepoIdentity(sub): %v", err)
	}
	if subTop != top || subCommon != common || subBranch != branch || subHead != head || subFP != fp {
		t.Fatalf("subdir identity mismatch: got (%q,%q,%q,%q,%q)", subTop, subCommon, subBranch, subHead, subFP)
	}

	// Linked worktree shares commonDir and fingerprint, differs in topLevel and branch.
	mgr := NewManager(filepath.Join(t.TempDir(), "wt"))
	wt, err := mgr.Create(ctx, repo, "swm-20261207-000000-abcdef01", "w1")
	if err != nil {
		t.Fatalf("Create wt: %v", err)
	}
	wtTop, wtCommon, wtBranch, _, wtFP, err := RepoIdentity(ctx, wt.Path)
	if err != nil {
		t.Fatalf("RepoIdentity(wt): %v", err)
	}
	if wtTop == top || wtCommon != common || wtBranch != wt.Branch || wtFP != fp {
		t.Fatalf("linked wt identity mismatch: top=%q common=%q branch=%q fp=%q", wtTop, wtCommon, wtBranch, wtFP)
	}

	// Detached HEAD returns empty branch string.
	runGitTest(t, wt.Path, "checkout", "--detach", "HEAD")
	_, _, detBranch, detHead, detFP, err := RepoIdentity(ctx, wt.Path)
	if err != nil {
		t.Fatalf("RepoIdentity(detached): %v", err)
	}
	if detBranch != "" || detHead != head || detFP != fp {
		t.Fatalf("detached identity mismatch: branch=%q head=%q fp=%q", detBranch, detHead, detFP)
	}

	// Independent clone shares exact fingerprint despite distinct commonDir.
	cloneDir := filepath.Join(t.TempDir(), "clone")
	runGitTest(t, filepath.Dir(cloneDir), "clone", repo, cloneDir)
	_, cloneCommon, _, _, cloneFP, err := RepoIdentity(ctx, cloneDir)
	if err != nil {
		t.Fatalf("RepoIdentity(clone): %v", err)
	}
	if cloneCommon == common || cloneFP != fp {
		t.Fatalf("clone identity mismatch: cloneCommon=%q common=%q cloneFP=%q fp=%q", cloneCommon, common, cloneFP, fp)
	}

	// Machine-local `git stash push -u` creates a zero-parent untracked-files commit
	// under refs/stash; RepoIdentity MUST ignore refs/stash so fingerprints stay identical.
	if err := os.WriteFile(filepath.Join(cloneDir, "local-untracked.tmp"), []byte("stash-me\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, cloneDir, "stash", "push", "-u", "-m", "untracked-stash-probe")
	_, _, _, _, stashedFP, err := RepoIdentity(ctx, cloneDir)
	if err != nil {
		t.Fatalf("RepoIdentity(clone after stash -u): %v", err)
	}
	if stashedFP != fp {
		t.Fatalf("git stash -u poisoned RepoIdentity fingerprint: got %q want %q", stashedFP, fp)
	}

	// Multi-root repository hashes sorted root commits joined with commas.
	runGitTest(t, cloneDir, "checkout", "--orphan", "second-root")
	runGitTest(t, cloneDir, "rm", "-rf", ".")
	if err := os.WriteFile(filepath.Join(cloneDir, "orphan.txt"), []byte("orphan\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, cloneDir, "add", "orphan.txt")
	runGitTest(t, cloneDir, "commit", "-m", "second root")
	secondRoot := runGitTest(t, cloneDir, "rev-parse", "HEAD")
	roots := []string{rootCommit, secondRoot}
	slices.Sort(roots)
	multiHash := sha256.Sum256([]byte("nectere-repo-fp/v1:" + strings.Join(roots, ",")))
	wantMultiFP := hex.EncodeToString(multiHash[:])
	_, _, _, _, gotMultiFP, err := RepoIdentity(ctx, cloneDir)
	if err != nil {
		t.Fatalf("RepoIdentity(multi-root): %v", err)
	}
	if gotMultiFP != wantMultiFP {
		t.Fatalf("multi-root fingerprint mismatch: got %q want %q", gotMultiFP, wantMultiFP)
	}

	// Non-git directory fails closed.
	if _, _, _, _, _, err := RepoIdentity(ctx, t.TempDir()); err == nil {
		t.Fatalf("expected error for non-git dir")
	}
}

func TestDirtyPathsRenameUnmergedAndInProgressOps(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := initTestRepo(t)

	// Clean repo returns empty paths and hasUnmerged=false.
	paths, unmerged, err := DirtyPaths(ctx, repo)
	if err != nil || len(paths) != 0 || unmerged {
		t.Fatalf("expected clean repo, got paths=%v unmerged=%v err=%v", paths, unmerged, err)
	}

	// Seed tracked files for staged/unstaged/rename/special-char checks.
	if err := os.MkdirAll(filepath.Join(repo, "my dir"), 0o700); err != nil {
		t.Fatal(err)
	}
	for rel, content := range map[string]string{
		"orig.txt":            "line1\nline2\nline3\n",
		"staged.txt":          "base-staged\n",
		"unstaged.txt":        "base-unstaged\n",
		"my dir/file [1].txt": "brackets\n",
	} {
		if err := os.WriteFile(filepath.Join(repo, filepath.FromSlash(rel)), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	runGitTest(t, repo, "add", ".")
	runGitTest(t, repo, "commit", "-m", "seed files")

	// Apply rename, staged mod, unstaged mod, untracked nested file, special-char mod.
	runGitTest(t, repo, "mv", "orig.txt", "dest.txt")
	if err := os.WriteFile(filepath.Join(repo, "staged.txt"), []byte("changed-staged\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, repo, "add", "staged.txt")
	if err := os.WriteFile(filepath.Join(repo, "unstaged.txt"), []byte("changed-unstaged\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "my dir", "file [1].txt"), []byte("brackets-mod\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(repo, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "sub", "untracked.txt"), []byte("new\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	paths, unmerged, err = DirtyPaths(ctx, repo)
	if err != nil {
		t.Fatalf("DirtyPaths: %v", err)
	}
	if unmerged {
		t.Fatalf("expected hasUnmerged=false for ordinary dirty repo")
	}
	wantPaths := []string{
		"dest.txt",
		"my dir/file [1].txt",
		"orig.txt",
		"staged.txt",
		"sub/untracked.txt",
		"unstaged.txt",
	}
	if !slices.Equal(paths, wantPaths) {
		t.Fatalf("DirtyPaths mismatch:\ngot:  %q\nwant: %q", paths, wantPaths)
	}

	// Real merge conflict produces UU status + MERGE_HEAD; resolving index without committing still has MERGE_HEAD.
	conflictRepo := initTestRepo(t)
	runGitTest(t, conflictRepo, "checkout", "-b", "side")
	if err := os.WriteFile(filepath.Join(conflictRepo, "README.md"), []byte("side\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, conflictRepo, "add", "README.md")
	runGitTest(t, conflictRepo, "commit", "-m", "side edit")
	runGitTest(t, conflictRepo, "checkout", "main")
	if err := os.WriteFile(filepath.Join(conflictRepo, "README.md"), []byte("main\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, conflictRepo, "add", "README.md")
	runGitTest(t, conflictRepo, "commit", "-m", "main edit")

	mergeCmd := exec.Command(resolvedGitBin(), "-c", "user.name=Test", "-c", "user.email=test@example.com", "merge", "side")
	mergeCmd.Dir = conflictRepo
	if err := mergeCmd.Run(); err == nil {
		t.Fatalf("expected merge conflict")
	}
	cPaths, cUnmerged, err := DirtyPaths(ctx, conflictRepo)
	if err != nil || !cUnmerged || !slices.Contains(cPaths, "README.md") {
		t.Fatalf("expected unmerged conflict detection, got paths=%v unmerged=%v err=%v", cPaths, cUnmerged, err)
	}

	// Stage resolved content so porcelain no longer shows U, while MERGE_HEAD still exists.
	if err := os.WriteFile(filepath.Join(conflictRepo, "README.md"), []byte("resolved\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, conflictRepo, "add", "README.md")
	_, stillUnmerged, err := DirtyPaths(ctx, conflictRepo)
	if err != nil || !stillUnmerged {
		t.Fatalf("expected MERGE_HEAD in-progress detection even after git add, got unmerged=%v err=%v", stillUnmerged, err)
	}
	runGitTest(t, conflictRepo, "merge", "--abort")

	// Verify CHERRY_PICK_HEAD / REBASE_HEAD / REVERT_HEAD detection inside a linked worktree git dir.
	mgr := NewManager(filepath.Join(t.TempDir(), "wt"))
	wt, err := mgr.Create(ctx, conflictRepo, "swm-20261207-000000-12345678", "marker-check")
	if err != nil {
		t.Fatalf("Create wt: %v", err)
	}
	wtGitDir := runGitTest(t, wt.Path, "rev-parse", "--path-format=absolute", "--git-dir")
	headSHA := runGitTest(t, wt.Path, "rev-parse", "HEAD")
	for _, marker := range []string{"CHERRY_PICK_HEAD", "REBASE_HEAD", "REVERT_HEAD"} {
		mp := filepath.Join(wtGitDir, marker)
		if err := os.WriteFile(mp, []byte(headSHA+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, flagged, err := DirtyPaths(ctx, wt.Path)
		_ = os.Remove(mp)
		if err != nil || !flagged {
			t.Fatalf("expected %s to flag hasUnmerged=true, got flagged=%v err=%v", marker, flagged, err)
		}
	}
}

func TestBuildScopedSnapshotCommitAndCreateWithOptions(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := initTestRepo(t)

	// Seed tracked files inside pkg/a and other/.
	for rel, content := range map[string]string{
		"pkg/a/staged.go":   "package a // base staged\n",
		"pkg/a/unstaged.go": "package a // base unstaged\n",
		"pkg/a/del.go":      "package a // to delete\n",
		"pkg/a/old.go":      "package a // rename me line 1\n// line 2\n// line 3\n",
		"other/staged.go":   "package other // base staged\n",
		"other/unstaged.go": "package other // base unstaged\n",
	} {
		full := filepath.Join(repo, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	runGitTest(t, repo, "add", ".")
	runGitTest(t, repo, "commit", "-m", "seed packages")
	origHEAD := runGitTest(t, repo, "rev-parse", "HEAD")

	// Invalid scopedPaths must fail closed.
	for _, bad := range []string{"/etc/passwd", "../escape", "pkg/../other", "file:///tmp/x", `C:\foo`, "a\x00b"} {
		if _, _, err := BuildScopedSnapshotCommit(ctx, repo, "HEAD", []string{bad}, "bad", nil); err == nil {
			t.Fatalf("expected invalid scopedPath %q to be rejected", bad)
		}
	}

	// Dirty only other/: BuildScopedSnapshotCommit for pkg/a/** returns origHEAD with no new commit.
	if err := os.WriteFile(filepath.Join(repo, "other", "staged.go"), []byte("package other // peer staged\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, repo, "add", "other/staged.go")
	if err := os.WriteFile(filepath.Join(repo, "other", "unstaged.go"), []byte("package other // peer unstaged\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "other", "untracked.go"), []byte("package other // peer untracked\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	noMatchSHA, noMatchDirty, err := BuildScopedSnapshotCommit(ctx, repo, "HEAD", []string{"pkg/a/**"}, "noop", nil)
	if err != nil {
		t.Fatalf("BuildScopedSnapshotCommit no-match: %v", err)
	}
	if noMatchSHA != origHEAD || len(noMatchDirty) != 0 {
		t.Fatalf("expected origHEAD with no dirty match, got sha=%q matched=%v", noMatchSHA, noMatchDirty)
	}

	// Now dirty pkg/a/* with staged, unstaged, untracked, deleted, and renamed files.
	if err := os.WriteFile(filepath.Join(repo, "pkg", "a", "staged.go"), []byte("package a // scoped staged\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, repo, "add", "pkg/a/staged.go")
	if err := os.WriteFile(filepath.Join(repo, "pkg", "a", "unstaged.go"), []byte("package a // scoped unstaged\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "pkg", "a", "new.go"), []byte("package a // scoped untracked\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(repo, "pkg", "a", "del.go")); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, repo, "mv", "pkg/a/old.go", "pkg/a/renamed.go")

	indexPath := filepath.Join(repo, ".git", "index")
	indexHashBefore := fileSHA256(t, indexPath)

	snapSHA, matched, err := BuildScopedSnapshotCommit(ctx, repo, "HEAD", []string{"pkg/a/**"}, "scoped snapshot", UntrustedGitFlags)
	if err != nil {
		t.Fatalf("BuildScopedSnapshotCommit: %v", err)
	}
	if snapSHA == "" || snapSHA == origHEAD {
		t.Fatalf("expected new snapshot commit SHA, got %q (orig=%q)", snapSHA, origHEAD)
	}
	wantMatched := []string{"pkg/a/del.go", "pkg/a/new.go", "pkg/a/old.go", "pkg/a/renamed.go", "pkg/a/staged.go", "pkg/a/unstaged.go"}
	if !slices.Equal(matched, wantMatched) {
		t.Fatalf("dirtyMatched mismatch:\ngot:  %q\nwant: %q", matched, wantMatched)
	}

	// HEAD and .git/index must be byte-for-byte unchanged!
	if gotHead := runGitTest(t, repo, "rev-parse", "HEAD"); gotHead != origHEAD {
		t.Fatalf("HEAD mutated: got %q want %q", gotHead, origHEAD)
	}
	if indexHashAfter := fileSHA256(t, indexPath); indexHashAfter != indexHashBefore {
		t.Fatalf(".git/index mutated: before=%s after=%s", indexHashBefore, indexHashAfter)
	}
	if gotParent := runGitTest(t, repo, "rev-parse", snapSHA+"^"); gotParent != origHEAD {
		t.Fatalf("snapshot parent mismatch: got %q want %q", gotParent, origHEAD)
	}

	// Inspect snapshot tree contents: scoped changes included, unrelated other/* untouched at origHEAD.
	if got := runGitTest(t, repo, "show", snapSHA+":pkg/a/staged.go"); got != "package a // scoped staged" {
		t.Fatalf("snap pkg/a/staged.go = %q", got)
	}
	if got := runGitTest(t, repo, "show", snapSHA+":pkg/a/unstaged.go"); got != "package a // scoped unstaged" {
		t.Fatalf("snap pkg/a/unstaged.go = %q", got)
	}
	if got := runGitTest(t, repo, "show", snapSHA+":pkg/a/new.go"); got != "package a // scoped untracked" {
		t.Fatalf("snap pkg/a/new.go = %q", got)
	}
	if got := runGitTest(t, repo, "show", snapSHA+":pkg/a/renamed.go"); !strings.Contains(got, "rename me line 1") {
		t.Fatalf("snap pkg/a/renamed.go = %q", got)
	}
	for _, absent := range []string{"pkg/a/del.go", "pkg/a/old.go", "other/untracked.go"} {
		cmd := exec.Command(resolvedGitBin(), "cat-file", "-e", snapSHA+":"+absent)
		cmd.Dir = repo
		if err := cmd.Run(); err == nil {
			t.Fatalf("expected %s to be absent in snapshot commit", absent)
		}
	}
	if got := runGitTest(t, repo, "show", snapSHA+":other/staged.go"); got != "package other // base staged" {
		t.Fatalf("unrelated staged file leaked into snapshot: %q", got)
	}
	if got := runGitTest(t, repo, "show", snapSHA+":other/unstaged.go"); got != "package other // base unstaged" {
		t.Fatalf("unrelated unstaged file leaked into snapshot: %q", got)
	}

	// CreateWithOptions(ScopedPaths, IncludeDirtyPaths: true) on main checkout inherits scoped dirty files only.
	mgr := NewManager(filepath.Join(t.TempDir(), "wt"))
	wtScoped, err := mgr.CreateWithOptions(ctx, repo, "swm-20261207-000000-22223333", "scoped-w1", CreateOptions{
		ScopedPaths:       []string{"pkg/a/**"},
		IncludeDirtyPaths: true,
	})
	if err != nil {
		t.Fatalf("CreateWithOptions scoped main: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(wtScoped.Path, "pkg", "a", "unstaged.go")); err != nil || string(got) != "package a // scoped unstaged\n" {
		t.Fatalf("wtScoped missing scoped unstaged edit: %q err=%v", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(wtScoped.Path, "other", "staged.go")); err != nil || string(got) != "package other // base staged\n" {
		t.Fatalf("wtScoped leaked unrelated staged edit: %q err=%v", got, err)
	}
	if _, err := os.Stat(filepath.Join(wtScoped.Path, "other", "untracked.go")); !os.IsNotExist(err) {
		t.Fatalf("wtScoped leaked unrelated untracked file: stat err=%v", err)
	}
	if fileSHA256(t, indexPath) != indexHashBefore || runGitTest(t, repo, "rev-parse", "HEAD") != origHEAD {
		t.Fatalf("CreateWithOptions(IncludeDirtyPaths) mutated main repo HEAD or .git/index")
	}

	// Nested linked worktree tests for AllowDisjointDirty + ScopedPaths AutoCheckpoint.
	cleanRepo := initTestRepo(t)
	parentWT, err := mgr.Create(ctx, cleanRepo, "swm-20261207-000000-44445555", "parent")
	if err != nil {
		t.Fatalf("Create parentWT: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(parentWT.Path, "pkg", "peer"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(parentWT.Path, "pkg", "peer", "wip.go"), []byte("peer wip\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	parentHeadBefore := runGitTest(t, parentWT.Path, "rev-parse", "HEAD")

	// AllowDisjointDirty=true on disjoint ScopedPaths succeeds without mutating parentWT.
	childDisjoint, err := mgr.CreateWithOptions(ctx, parentWT.Path, "swm-20261207-000000-44445556", "child-disjoint", CreateOptions{
		ScopedPaths:        []string{"pkg/mine/**"},
		AllowDisjointDirty: true,
	})
	if err != nil {
		t.Fatalf("expected disjoint AllowDisjointDirty create to succeed, got %v", err)
	}
	if childDisjoint.BaseCommit != parentHeadBefore {
		t.Fatalf("expected childDisjoint base %q, got %q", parentHeadBefore, childDisjoint.BaseCommit)
	}

	// AllowDisjointDirty=true with overlapping ScopedPaths fails closed with DirtyOverlapError.
	_, overlapErr := mgr.CreateWithOptions(ctx, parentWT.Path, "swm-20261207-000000-44445556", "child-overlap", CreateOptions{
		ScopedPaths:        []string{"pkg/peer/**"},
		AllowDisjointDirty: true,
	})
	var dirtyOverlap *DirtyOverlapError
	if !errors.Is(overlapErr, ErrDirtyBase) || !errors.As(overlapErr, &dirtyOverlap) {
		t.Fatalf("expected *DirtyOverlapError wrapping ErrDirtyBase, got %v", overlapErr)
	}
	if !slices.Equal(dirtyOverlap.Paths, []string{"pkg/peer/wip.go"}) {
		t.Fatalf("unexpected overlap paths: %v", dirtyOverlap.Paths)
	}

	// Nested AutoCheckpoint=true WITH ScopedPaths snapshots via temp index without committing on parent branch.
	if err := os.MkdirAll(filepath.Join(parentWT.Path, "pkg", "mine"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(parentWT.Path, "pkg", "mine", "local.go"), []byte("mine wip\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	childScopedAuto, err := mgr.CreateWithOptions(ctx, parentWT.Path, "swm-20261207-000000-44445556", "child-scoped-auto", CreateOptions{
		ScopedPaths:    []string{"pkg/mine/**"},
		AutoCheckpoint: true,
	})
	if err != nil {
		t.Fatalf("nested scoped AutoCheckpoint create failed: %v", err)
	}
	if runGitTest(t, parentWT.Path, "rev-parse", "HEAD") != parentHeadBefore {
		t.Fatalf("nested scoped AutoCheckpoint must NOT commit on parent branch")
	}
	if got, err := os.ReadFile(filepath.Join(childScopedAuto.Path, "pkg", "mine", "local.go")); err != nil || string(got) != "mine wip\n" {
		t.Fatalf("childScopedAuto missing scoped file: %q err=%v", got, err)
	}
	if _, err := os.Stat(filepath.Join(childScopedAuto.Path, "pkg", "peer", "wip.go")); !os.IsNotExist(err) {
		t.Fatalf("childScopedAuto leaked peer dirty file: err=%v", err)
	}
}

func TestMergeChildWithOptions_DisjointDirtyFastForwardAndCherryPick(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := initTestRepo(t)

	// Seed files for parent dirty edits and child modifications/deletions/renames/swaps.
	seed := map[string]string{
		"peer/staged.txt":              "base staged\n",
		"peer/unstaged.txt":            "base unstaged\n",
		"peer/ren_src.txt":             "rename source line 1\nline 2\nline 3\n",
		"child/mod.txt":                "child base\n",
		"child/old.txt":                "child rename line 1\nline 2\nline 3\n",
		"emptydir/deep/gone.txt":       "will be deleted\n",
		"keepdir/deleted_by_child.txt": "deleted while sibling untracked stays\n",
		"swap_file":                    "file becomes dir\n",
		"swap_dir/inner.txt":           "dir becomes file\n",
	}
	for rel, content := range seed {
		full := filepath.Join(repo, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	runGitTest(t, repo, "add", ".")
	runGitTest(t, repo, "commit", "-m", "seed repo")

	baseDir := filepath.Join(t.TempDir(), "wt")
	mgr := NewManager(baseDir)

	parentWT, err := mgr.Create(ctx, repo, "swm-20261207-000000-77770001", "parent")
	if err != nil {
		t.Fatalf("Create parentWT: %v", err)
	}
	child1, err := mgr.Create(ctx, parentWT.Path, "swm-20261207-000000-77770002", "child-ff")
	if err != nil {
		t.Fatalf("Create child1: %v", err)
	}
	child2, err := mgr.Create(ctx, parentWT.Path, "swm-20261207-000000-77770002", "child-cp")
	if err != nil {
		t.Fatalf("Create child2: %v", err)
	}

	// Child1: create, modify, rename, delete (empty dir + non-empty dir), glob-char filename.
	if err := os.WriteFile(filepath.Join(child1.Path, "child", "new.txt"), []byte("created\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(child1.Path, "child", "mod.txt"), []byte("child modified\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(child1.Path, "child", "file[1].txt"), []byte("glob literal\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, child1.Path, "mv", "child/old.txt", "child/renamed.txt")
	runGitTest(t, child1.Path, "rm", "emptydir/deep/gone.txt", "keepdir/deleted_by_child.txt")
	runGitTest(t, child1.Path, "add", ".")
	runGitTest(t, child1.Path, "commit", "-m", "child1 changes")

	// Dirty parentWT with unrelated staged, unstaged, staged-renamed, and untracked files.
	if err := os.WriteFile(filepath.Join(parentWT.Path, "peer", "staged.txt"), []byte("peer staged edit\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, parentWT.Path, "add", "peer/staged.txt")
	if err := os.WriteFile(filepath.Join(parentWT.Path, "peer", "unstaged.txt"), []byte("peer unstaged edit\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, parentWT.Path, "mv", "peer/ren_src.txt", "peer/ren_dst.txt")
	if err := os.WriteFile(filepath.Join(parentWT.Path, "peer", "untracked.txt"), []byte("peer untracked\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(parentWT.Path, "keepdir", "untracked.txt"), []byte("keep me\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Legacy MergeChild MUST still reject dirty parent with ErrDirtyBase.
	if _, err := mgr.MergeChild(ctx, parentWT.Path, child1); !errors.Is(err, ErrDirtyBase) {
		t.Fatalf("expected legacy MergeChild to fail with ErrDirtyBase, got %v", err)
	}

	// Disjoint dirty fast-forward merge succeeds and preserves all unrelated dirty state.
	merged1, err := mgr.MergeChildWithOptions(ctx, parentWT.Path, child1, MergeOptions{AllowDisjointDirty: true})
	if err != nil {
		t.Fatalf("MergeChildWithOptions FF failed: %v", err)
	}
	if merged1.MergedIntoBranch != parentWT.Branch || merged1.MergedCommit == "" {
		t.Fatalf("unexpected merged1 metadata: %+v", merged1)
	}

	// Verify child1 deliverables materialized cleanly.
	assertFile := func(rel, want string) {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(parentWT.Path, filepath.FromSlash(rel)))
		if err != nil || string(b) != want {
			t.Fatalf("%s: got %q err=%v, want %q", rel, string(b), err, want)
		}
	}
	assertAbsent := func(rel string) {
		t.Helper()
		if _, err := os.Stat(filepath.Join(parentWT.Path, filepath.FromSlash(rel))); !os.IsNotExist(err) {
			t.Fatalf("expected %s absent, stat err=%v", rel, err)
		}
	}
	assertFile("child/new.txt", "created\n")
	assertFile("child/mod.txt", "child modified\n")
	assertFile("child/file[1].txt", "glob literal\n")
	assertFile("child/renamed.txt", "child rename line 1\nline 2\nline 3\n")
	assertAbsent("child/old.txt")
	assertAbsent("emptydir/deep/gone.txt")
	assertAbsent("emptydir/deep")
	assertAbsent("emptydir")
	assertAbsent("keepdir/deleted_by_child.txt")

	// Verify unrelated dirty state preserved verbatim.
	assertFile("peer/staged.txt", "peer staged edit\n")
	assertFile("peer/unstaged.txt", "peer unstaged edit\n")
	assertFile("peer/ren_dst.txt", "rename source line 1\nline 2\nline 3\n")
	assertAbsent("peer/ren_src.txt")
	assertFile("peer/untracked.txt", "peer untracked\n")
	assertFile("keepdir/untracked.txt", "keep me\n")

	dirtyAfterFF, unmergedAfterFF, err := DirtyPaths(ctx, parentWT.Path)
	if err != nil || unmergedAfterFF {
		t.Fatalf("DirtyPaths after FF: paths=%v unmerged=%v err=%v", dirtyAfterFF, unmergedAfterFF, err)
	}
	wantDirty := []string{
		"keepdir/untracked.txt",
		"peer/ren_dst.txt",
		"peer/ren_src.txt",
		"peer/staged.txt",
		"peer/unstaged.txt",
		"peer/untracked.txt",
	}
	if !slices.Equal(dirtyAfterFF, wantDirty) {
		t.Fatalf("dirty state after FF changed:\ngot:  %q\nwant: %q", dirtyAfterFF, wantDirty)
	}
	// Verify peer/staged.txt is STILL staged in the index!
	cachedDiff := runGitTest(t, parentWT.Path, "diff", "--cached", "--name-only")
	if !strings.Contains(cachedDiff, "peer/staged.txt") || !strings.Contains(cachedDiff, "peer/ren_dst.txt") {
		t.Fatalf("expected staged changes preserved in index, got cached diff: %q", cachedDiff)
	}
	// .merge-tmp must be cleaned up.
	if _, err := os.Stat(filepath.Join(baseDir, ".merge-tmp")); !os.IsNotExist(err) {
		t.Fatalf("expected .merge-tmp cleaned up, stat err=%v", err)
	}
	// Merged child1 removes cleanly without force=true.
	if _, err := mgr.Remove(ctx, child1.RepoRoot, child1.Path, child1.BaseCommit, false); err != nil {
		t.Fatalf("expected clean Remove on disjoint-merged child1, got %v", err)
	}

	// Child2 has diverged from parentWT (since parentWT moved to child1's commit): cherry-pick path!
	// Exercise file->dir swap, dir->file swap, creation, and deletion in diverged child2.
	if err := os.Remove(filepath.Join(child2.Path, "swap_file")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(child2.Path, "swap_file"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(child2.Path, "swap_file", "inner.txt"), []byte("now a dir\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(filepath.Join(child2.Path, "swap_dir")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(child2.Path, "swap_dir"), []byte("now a file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(child2.Path, "cp_extra.txt"), []byte("cherry-picked\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, child2.Path, "add", "-A")
	runGitTest(t, child2.Path, "commit", "-m", "child2 swaps and extra")

	merged2, err := mgr.MergeChildWithOptions(ctx, parentWT.Path, child2, MergeOptions{AllowDisjointDirty: true})
	if err != nil {
		t.Fatalf("MergeChildWithOptions cherry-pick failed: %v", err)
	}
	if merged2.MergedIntoBranch != parentWT.Branch || merged2.MergedCommit == "" || merged2.MergedCommit == merged1.MergedCommit {
		t.Fatalf("unexpected merged2 metadata: %+v", merged2)
	}
	assertFile("swap_file/inner.txt", "now a dir\n")
	assertFile("swap_dir", "now a file\n")
	assertFile("cp_extra.txt", "cherry-picked\n")
	// Unrelated dirty files STILL intact after diverged cherry-pick!
	dirtyAfterCP, unmergedAfterCP, err := DirtyPaths(ctx, parentWT.Path)
	if err != nil || unmergedAfterCP || !slices.Equal(dirtyAfterCP, wantDirty) {
		t.Fatalf("dirty state after cherry-pick mismatch: got=%q unmerged=%v err=%v", dirtyAfterCP, unmergedAfterCP, err)
	}
	assertFile("peer/staged.txt", "peer staged edit\n")
	assertFile("peer/unstaged.txt", "peer unstaged edit\n")
	assertFile("peer/untracked.txt", "peer untracked\n")
	if _, err := os.Stat(filepath.Join(baseDir, ".merge-tmp")); !os.IsNotExist(err) {
		t.Fatalf("expected .merge-tmp cleaned up after cherry-pick, stat err=%v", err)
	}

	// Detached HEAD dirty parent checkout also works cleanly via update-ref --no-deref HEAD.
	detParent, err := mgr.Create(ctx, repo, "swm-20261207-000000-77770003", "det-parent")
	if err != nil {
		t.Fatalf("Create detParent: %v", err)
	}
	runGitTest(t, detParent.Path, "checkout", "--detach", "HEAD")
	detChild, err := mgr.Create(ctx, detParent.Path, "swm-20261207-000000-77770004", "det-child")
	if err != nil {
		t.Fatalf("Create detChild: %v", err)
	}
	if err := os.WriteFile(filepath.Join(detChild.Path, "det_feature.txt"), []byte("det ok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, detChild.Path, "add", "det_feature.txt")
	runGitTest(t, detChild.Path, "commit", "-m", "det feature")
	if err := os.WriteFile(filepath.Join(detParent.Path, "det_dirty.txt"), []byte("stay dirty\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	detMerged, err := mgr.MergeChildWithOptions(ctx, detParent.Path, detChild, MergeOptions{AllowDisjointDirty: true})
	if err != nil {
		t.Fatalf("MergeChildWithOptions on detached dirty parent failed: %v", err)
	}
	if detMerged.MergedIntoBranch != "HEAD" {
		t.Fatalf("expected MergedIntoBranch=HEAD for detached parent, got %q", detMerged.MergedIntoBranch)
	}
	if b, err := os.ReadFile(filepath.Join(detParent.Path, "det_feature.txt")); err != nil || string(b) != "det ok\n" {
		t.Fatalf("det_feature.txt missing on detached parent: %q err=%v", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(detParent.Path, "det_dirty.txt")); err != nil || string(b) != "stay dirty\n" {
		t.Fatalf("det_dirty.txt lost on detached parent: %q err=%v", b, err)
	}
}

func TestMergeChildWithOptions_DirtyOverlapAndUnmergedFailClosed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	setupPair := func(t *testing.T, tag string) (*Manager, string, *Info, *Info) {
		t.Helper()
		repo := initTestRepo(t)
		for rel, content := range map[string]string{
			"direct.txt":      "base\n",
			"ren_old.txt":     "rename content 1\nline 2\nline 3\n",
			"pkg/dir/leaf.go": "package dir\n",
			"p_old.txt":       "parent rename 1\nline 2\nline 3\n",
		} {
			full := filepath.Join(repo, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		runGitTest(t, repo, "add", ".")
		runGitTest(t, repo, "commit", "-m", "seed overlap repo")

		baseDir := filepath.Join(t.TempDir(), "wt")
		mgr := NewManager(baseDir)
		p, err := mgr.Create(ctx, repo, "swm-20261207-000000-8888000"+tag, "parent")
		if err != nil {
			t.Fatalf("Create parent %s: %v", tag, err)
		}
		c, err := mgr.Create(ctx, p.Path, "swm-20261207-000000-8888100"+tag, "child")
		if err != nil {
			t.Fatalf("Create child %s: %v", tag, err)
		}
		return mgr, baseDir, p, c
	}

	// 1. Direct file overlap.
	t.Run("direct_overlap", func(t *testing.T) {
		t.Parallel()
		mgr, _, p1, c1 := setupPair(t, "1")
		if err := os.WriteFile(filepath.Join(c1.Path, "direct.txt"), []byte("child\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, c1.Path, "add", "direct.txt")
		runGitTest(t, c1.Path, "commit", "-m", "edit direct")
		if err := os.WriteFile(filepath.Join(p1.Path, "direct.txt"), []byte("parent dirty\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		p1Head := runGitTest(t, p1.Path, "rev-parse", "HEAD")
		_, err := mgr.MergeChildWithOptions(ctx, p1.Path, c1, MergeOptions{AllowDisjointDirty: true})
		var oe *DirtyOverlapError
		if !errors.Is(err, ErrDirtyBase) || !errors.As(err, &oe) || !slices.Equal(oe.Paths, []string{"direct.txt"}) {
			t.Fatalf("direct overlap: expected DirtyOverlapError[direct.txt], got %v (oe=%+v)", err, oe)
		}
		if runGitTest(t, p1.Path, "rev-parse", "HEAD") != p1Head {
			t.Fatalf("direct overlap mutated parent HEAD")
		}
	})

	// 2. Rename destination overlap (child renames ren_old.txt -> ren_new.txt, parent has dirty ren_new.txt).
	t.Run("rename_dest_overlap", func(t *testing.T) {
		t.Parallel()
		mgr, _, p2, c2 := setupPair(t, "2")
		runGitTest(t, c2.Path, "mv", "ren_old.txt", "ren_new.txt")
		runGitTest(t, c2.Path, "commit", "-m", "rename to ren_new")
		if err := os.WriteFile(filepath.Join(p2.Path, "ren_new.txt"), []byte("parent untracked at dest\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := mgr.MergeChildWithOptions(ctx, p2.Path, c2, MergeOptions{AllowDisjointDirty: true})
		var oe *DirtyOverlapError
		if !errors.Is(err, ErrDirtyBase) || !errors.As(err, &oe) || !slices.Equal(oe.Paths, []string{"ren_new.txt"}) {
			t.Fatalf("rename dest overlap: expected DirtyOverlapError[ren_new.txt], got %v (oe=%+v)", err, oe)
		}
	})

	// 3. File-vs-directory prefix overlap (both directions).
	t.Run("file_vs_dir_overlap", func(t *testing.T) {
		t.Parallel()
		mgr, _, p3, c3 := setupPair(t, "3")
		if err := os.MkdirAll(filepath.Join(c3.Path, "pkg", "foo"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(c3.Path, "pkg", "foo", "bar.go"), []byte("package foo\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, c3.Path, "add", ".")
		runGitTest(t, c3.Path, "commit", "-m", "add pkg/foo/bar.go")
		if err := os.WriteFile(filepath.Join(p3.Path, "pkg", "foo"), []byte("parent file at dir path\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := mgr.MergeChildWithOptions(ctx, p3.Path, c3, MergeOptions{AllowDisjointDirty: true})
		var oe *DirtyOverlapError
		if !errors.Is(err, ErrDirtyBase) || !errors.As(err, &oe) || !slices.Equal(oe.Paths, []string{"pkg/foo"}) {
			t.Fatalf("file-vs-dir overlap: expected DirtyOverlapError[pkg/foo], got %v (oe=%+v)", err, oe)
		}
	})

	// Reverse direction: parent has dirty pkg/dir/leaf.go and child replaces pkg/dir with file pkg/dir.
	t.Run("dir_vs_file_overlap", func(t *testing.T) {
		t.Parallel()
		mgr, _, p4, c4 := setupPair(t, "4")
		if err := os.RemoveAll(filepath.Join(c4.Path, "pkg", "dir")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(c4.Path, "pkg", "dir"), []byte("file replacing dir\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, c4.Path, "add", "-A")
		runGitTest(t, c4.Path, "commit", "-m", "replace pkg/dir with file")
		if err := os.WriteFile(filepath.Join(p4.Path, "pkg", "dir", "leaf.go"), []byte("parent dirty inside dir\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := mgr.MergeChildWithOptions(ctx, p4.Path, c4, MergeOptions{AllowDisjointDirty: true})
		var oe *DirtyOverlapError
		if !errors.Is(err, ErrDirtyBase) || !errors.As(err, &oe) || !slices.Equal(oe.Paths, []string{"pkg/dir/leaf.go"}) {
			t.Fatalf("dir-vs-file overlap: expected DirtyOverlapError[pkg/dir/leaf.go], got %v (oe=%+v)", err, oe)
		}
	})

	// 4. Parent staged rename overlap: parent renames p_old.txt -> p_new.txt, child edits p_old.txt.
	t.Run("parent_staged_rename_overlap", func(t *testing.T) {
		t.Parallel()
		mgr, _, p5, c5 := setupPair(t, "5")
		if err := os.WriteFile(filepath.Join(c5.Path, "p_old.txt"), []byte("child edit p_old\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, c5.Path, "add", "p_old.txt")
		runGitTest(t, c5.Path, "commit", "-m", "edit p_old")
		runGitTest(t, p5.Path, "mv", "p_old.txt", "p_new.txt")
		_, err := mgr.MergeChildWithOptions(ctx, p5.Path, c5, MergeOptions{AllowDisjointDirty: true})
		var oe *DirtyOverlapError
		if !errors.Is(err, ErrDirtyBase) || !errors.As(err, &oe) || !slices.Equal(oe.Paths, []string{"p_old.txt"}) {
			t.Fatalf("parent rename source overlap: expected DirtyOverlapError[p_old.txt], got %v (oe=%+v)", err, oe)
		}
	})

	// 5 & 6. Unmerged MERGE_HEAD fail-closed + pre-CAS race DirtyPaths re-check.
	t.Run("unmerged_and_pre_cas_race", func(t *testing.T) {
		t.Parallel()
		mgr, baseDir, p6, c6 := setupPair(t, "6")
		if err := os.WriteFile(filepath.Join(c6.Path, "safe_disjoint.txt"), []byte("disjoint\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, c6.Path, "add", "safe_disjoint.txt")
		runGitTest(t, c6.Path, "commit", "-m", "disjoint commit")
		p6GitDir := runGitTest(t, p6.Path, "rev-parse", "--path-format=absolute", "--git-dir")
		p6Head := runGitTest(t, p6.Path, "rev-parse", "HEAD")
		if err := os.WriteFile(filepath.Join(p6GitDir, "MERGE_HEAD"), []byte(p6Head+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.MergeChildWithOptions(ctx, p6.Path, c6, MergeOptions{AllowDisjointDirty: true}); !errors.Is(err, ErrDirtyBase) {
			t.Fatalf("expected MERGE_HEAD to fail closed with ErrDirtyBase, got %v", err)
		}
		_ = os.Remove(filepath.Join(p6GitDir, "MERGE_HEAD"))

		// Re-check DirtyPaths immediately before CAS update-ref catches race where parent dirties target path mid-merge.
		if err := os.WriteFile(filepath.Join(p6.Path, "unrelated_dirty.txt"), []byte("dirty\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		setTestCASHookForRepo(p6.Path, func(parentRoot, _ string) error {
			return os.WriteFile(filepath.Join(parentRoot, "safe_disjoint.txt"), []byte("raced edit\n"), 0o600)
		})
		t.Cleanup(func() {
			setTestCASHookForRepo(p6.Path, nil)
		})
		_, err := mgr.MergeChildWithOptions(ctx, p6.Path, c6, MergeOptions{AllowDisjointDirty: true})
		setTestCASHookForRepo(p6.Path, nil)
		var oe *DirtyOverlapError
		if !errors.Is(err, ErrDirtyBase) || !errors.As(err, &oe) || !slices.Equal(oe.Paths, []string{"safe_disjoint.txt"}) {
			t.Fatalf("pre-CAS re-check: expected DirtyOverlapError[safe_disjoint.txt], got %v (oe=%+v)", err, oe)
		}
		if runGitTest(t, p6.Path, "rev-parse", "HEAD") != p6Head {
			t.Fatalf("pre-CAS re-check failed to prevent ref update")
		}
		if _, err := os.Stat(filepath.Join(baseDir, ".merge-tmp")); !os.IsNotExist(err) {
			t.Fatalf("expected .merge-tmp cleaned up after pre-CAS abort, stat err=%v", err)
		}
	})
}

func TestMergeChildWithOptions_ConflictRollbackArgMaxAndHooks(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	setupDirtyParent := func(t *testing.T, tag string) (repo, baseDir string, mgr *Manager, parentWT *Info, parentHeadBefore string) {
		t.Helper()
		repo = initTestRepo(t)
		if err := os.WriteFile(filepath.Join(repo, "to_delete.txt"), []byte("restore on rollback\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, repo, "add", "to_delete.txt")
		runGitTest(t, repo, "commit", "-m", "add to_delete.txt")

		baseDir = filepath.Join(t.TempDir(), "wt")
		mgr = NewManager(baseDir)
		var err error
		parentWT, err = mgr.Create(ctx, repo, "swm-20261207-000000-999900"+tag, "parent")
		if err != nil {
			t.Fatalf("Create parentWT: %v", err)
		}
		if err := os.WriteFile(filepath.Join(parentWT.Path, "README.md"), []byte("parent line\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, parentWT.Path, "add", "README.md")
		runGitTest(t, parentWT.Path, "commit", "-m", "parent edit README")
		parentHeadBefore = runGitTest(t, parentWT.Path, "rev-parse", "HEAD")
		if err := os.WriteFile(filepath.Join(parentWT.Path, "dirty_keep.txt"), []byte("must remain intact\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return repo, baseDir, mgr, parentWT, parentHeadBefore
	}

	// 1. Conflict in ephemeral merge worktree leaves dirty parent byte-for-byte intact and cleans up .merge-tmp/.
	t.Run("conflict_clean_abort", func(t *testing.T) {
		t.Parallel()
		repo := initTestRepo(t)
		baseDir := filepath.Join(t.TempDir(), "wt")
		mgr := NewManager(baseDir)
		parentWT, err := mgr.Create(ctx, repo, "swm-20261207-000000-99990001", "parent")
		if err != nil {
			t.Fatalf("Create parentWT: %v", err)
		}
		conflictChild, err := mgr.Create(ctx, parentWT.Path, "swm-20261207-000000-99990002", "conflict-child")
		if err != nil {
			t.Fatalf("Create conflictChild: %v", err)
		}
		if err := os.WriteFile(filepath.Join(parentWT.Path, "README.md"), []byte("parent line\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, parentWT.Path, "add", "README.md")
		runGitTest(t, parentWT.Path, "commit", "-m", "parent edit README")
		parentHeadBefore := runGitTest(t, parentWT.Path, "rev-parse", "HEAD")

		if err := os.WriteFile(filepath.Join(conflictChild.Path, "README.md"), []byte("child line\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, conflictChild.Path, "add", "README.md")
		runGitTest(t, conflictChild.Path, "commit", "-m", "child conflicting edit README")

		if err := os.WriteFile(filepath.Join(parentWT.Path, "dirty_keep.txt"), []byte("must remain intact\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err = mgr.MergeChildWithOptions(ctx, parentWT.Path, conflictChild, MergeOptions{AllowDisjointDirty: true})
		if !errors.Is(err, ErrMergeConflict) || !strings.Contains(err.Error(), "README.md") {
			t.Fatalf("expected ErrMergeConflict naming README.md, got %v", err)
		}
		if runGitTest(t, parentWT.Path, "rev-parse", "HEAD") != parentHeadBefore {
			t.Fatalf("conflict mutated parent HEAD")
		}
		if b, err := os.ReadFile(filepath.Join(parentWT.Path, "dirty_keep.txt")); err != nil || string(b) != "must remain intact\n" {
			t.Fatalf("dirty_keep.txt changed after conflict: %q err=%v", b, err)
		}
		if b, err := os.ReadFile(filepath.Join(parentWT.Path, "README.md")); err != nil || string(b) != "parent line\n" {
			t.Fatalf("README.md changed after conflict: %q err=%v", b, err)
		}
		if _, err := os.Stat(filepath.Join(baseDir, ".merge-tmp")); !os.IsNotExist(err) {
			t.Fatalf("expected .merge-tmp cleaned up after conflict, stat err=%v", err)
		}
	})

	// 2. CAS rollback + partial-materialization recovery when Step 8 fails mid-way.
	t.Run("cas_rollback", func(t *testing.T) {
		t.Parallel()
		_, _, mgr, parentWT, parentHeadBefore := setupDirtyParent(t, "02")
		rbChild, err := mgr.CreateWithOptions(ctx, parentWT.Path, "swm-20261207-000000-99990003", "rb-child", CreateOptions{
			ScopedPaths:        []string{"to_delete.txt", "to_add.txt"},
			AllowDisjointDirty: true,
		})
		if err != nil {
			t.Fatalf("Create rbChild: %v", err)
		}
		runGitTest(t, rbChild.Path, "rm", "to_delete.txt")
		if err := os.WriteFile(filepath.Join(rbChild.Path, "to_add.txt"), []byte("should not land\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, rbChild.Path, "add", "to_add.txt")
		runGitTest(t, rbChild.Path, "commit", "-m", "delete and add for rollback test")

		var sawAdvancedRef bool
		setTestCheckoutHookForRepo(parentWT.Path, func(parentRoot, newHEAD string) error {
			curHead := runGitTest(t, parentRoot, "rev-parse", "HEAD")
			if curHead == newHEAD {
				sawAdvancedRef = true
			}
			return errors.New("simulated checkout I/O failure")
		})
		t.Cleanup(func() {
			setTestCheckoutHookForRepo(parentWT.Path, nil)
		})
		_, rbErr := mgr.MergeChildWithOptions(ctx, parentWT.Path, rbChild, MergeOptions{AllowDisjointDirty: true})
		setTestCheckoutHookForRepo(parentWT.Path, nil)
		if rbErr == nil || !sawAdvancedRef {
			t.Fatalf("expected rollback error after CAS advance, err=%v sawAdvancedRef=%v", rbErr, sawAdvancedRef)
		}
		if gotHead := runGitTest(t, parentWT.Path, "rev-parse", "HEAD"); gotHead != parentHeadBefore {
			t.Fatalf("CAS rollback failed: HEAD=%q want=%q", gotHead, parentHeadBefore)
		}
		if b, err := os.ReadFile(filepath.Join(parentWT.Path, "to_delete.txt")); err != nil || string(b) != "restore on rollback\n" {
			t.Fatalf("expected to_delete.txt restored after rollback, got %q err=%v", b, err)
		}
		if _, err := os.Stat(filepath.Join(parentWT.Path, "to_add.txt")); !os.IsNotExist(err) {
			t.Fatalf("expected to_add.txt absent after rollback, stat err=%v", err)
		}
		if b, err := os.ReadFile(filepath.Join(parentWT.Path, "dirty_keep.txt")); err != nil || string(b) != "must remain intact\n" {
			t.Fatalf("dirty_keep.txt disturbed by rollback: %q err=%v", b, err)
		}
	})

	// 3. chunkPathsForArgMax splits by both count and byte caps.
	t.Run("chunk_paths_for_argmax", func(t *testing.T) {
		t.Parallel()
		chunks := chunkPathsForArgMax([]string{"a", "b", "c", "d", "e"}, 2, 1024)
		if len(chunks) != 3 || len(chunks[0]) != 2 || len(chunks[1]) != 2 || len(chunks[2]) != 1 {
			t.Fatalf("count chunking unexpected: %v", chunks)
		}
		byteChunks := chunkPathsForArgMax([]string{"123456", "123456", "123456"}, 100, 10)
		if len(byteChunks) != 3 {
			t.Fatalf("byte chunking unexpected: %v", byteChunks)
		}
	})

	// 4. Multi-batch (>256 files) disjoint dirty merge + malicious post-checkout hook neutralization.
	t.Run("multi_batch_and_hook_neutralization", func(t *testing.T) {
		t.Parallel()
		repo, _, mgr, parentWT, _ := setupDirtyParent(t, "04")
		hookMarker := filepath.Join(t.TempDir(), "hook-ran.marker")
		hookScript := fmt.Sprintf("#!/bin/sh\necho pwned > %q\nexit 1\n", hookMarker)
		hookPath := filepath.Join(repo, ".git", "hooks", "post-checkout")
		if err := os.MkdirAll(filepath.Dir(hookPath), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(hookPath, []byte(hookScript), 0o700); err != nil {
			t.Fatal(err)
		}

		batchChild, err := mgr.CreateWithOptions(ctx, parentWT.Path, "swm-20261207-000000-99990004", "batch-child", CreateOptions{
			ScopedPaths:        []string{"many/**"},
			AllowDisjointDirty: true,
		})
		if err != nil {
			t.Fatalf("Create batchChild with failing post-checkout hook: %v", err)
		}
		batchDir := filepath.Join(batchChild.Path, "many")
		if err := os.MkdirAll(batchDir, 0o700); err != nil {
			t.Fatal(err)
		}
		const totalFiles = 270
		for i := 0; i < totalFiles; i++ {
			if err := os.WriteFile(filepath.Join(batchDir, fmt.Sprintf("f-%03d.txt", i)), []byte("ok\n"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		runGitTest(t, batchChild.Path, "add", "many")
		runGitTest(t, batchChild.Path, "commit", "-m", "add 270 files")

		if _, err := mgr.MergeChildWithOptions(ctx, parentWT.Path, batchChild, MergeOptions{AllowDisjointDirty: true}); err != nil {
			t.Fatalf("multi-batch disjoint merge failed: %v", err)
		}
		if _, err := os.Stat(hookMarker); !os.IsNotExist(err) {
			t.Fatalf("malicious post-checkout hook executed despite LocalSafeGitFlags!")
		}
		if b, err := os.ReadFile(filepath.Join(parentWT.Path, "many", "f-269.txt")); err != nil || string(b) != "ok\n" {
			t.Fatalf("expected multi-batch file f-269.txt materialized, got %q err=%v", b, err)
		}
		if b, err := os.ReadFile(filepath.Join(parentWT.Path, "dirty_keep.txt")); err != nil || string(b) != "must remain intact\n" {
			t.Fatalf("dirty_keep.txt lost after multi-batch merge: %q err=%v", b, err)
		}
	})

	// 5. Concurrent disjoint dirty merges serialize cleanly under repoMutex.
	t.Run("concurrent_disjoint_merges", func(t *testing.T) {
		t.Parallel()
		_, _, mgr, parentWT, _ := setupDirtyParent(t, "05")
		parA, err := mgr.CreateWithOptions(ctx, parentWT.Path, "swm-20261207-000000-99990005", "par-a", CreateOptions{
			ScopedPaths:        []string{"par_a.txt"},
			AllowDisjointDirty: true,
		})
		if err != nil {
			t.Fatalf("Create parA: %v", err)
		}
		parB, err := mgr.CreateWithOptions(ctx, parentWT.Path, "swm-20261207-000000-99990005", "par-b", CreateOptions{
			ScopedPaths:        []string{"par_b.txt"},
			AllowDisjointDirty: true,
		})
		if err != nil {
			t.Fatalf("Create parB: %v", err)
		}
		if err := os.WriteFile(filepath.Join(parA.Path, "par_a.txt"), []byte("a\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, parA.Path, "add", "par_a.txt")
		runGitTest(t, parA.Path, "commit", "-m", "par A")
		if err := os.WriteFile(filepath.Join(parB.Path, "par_b.txt"), []byte("b\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, parB.Path, "add", "par_b.txt")
		runGitTest(t, parB.Path, "commit", "-m", "par B")

		var wg sync.WaitGroup
		errs := make(chan error, 2)
		for _, c := range []*Info{parA, parB} {
			wg.Add(1)
			go func(child *Info) {
				defer wg.Done()
				if _, err := mgr.MergeChildWithOptions(ctx, parentWT.Path, child, MergeOptions{AllowDisjointDirty: true}); err != nil {
					errs <- err
				}
			}(c)
		}
		wg.Wait()
		close(errs)
		for e := range errs {
			t.Fatalf("concurrent disjoint dirty merge failed: %v", e)
		}
		if b, err := os.ReadFile(filepath.Join(parentWT.Path, "par_a.txt")); err != nil || string(b) != "a\n" {
			t.Fatalf("par_a.txt missing: %q err=%v", b, err)
		}
		if b, err := os.ReadFile(filepath.Join(parentWT.Path, "par_b.txt")); err != nil || string(b) != "b\n" {
			t.Fatalf("par_b.txt missing: %q err=%v", b, err)
		}
		if b, err := os.ReadFile(filepath.Join(parentWT.Path, "dirty_keep.txt")); err != nil || string(b) != "must remain intact\n" {
			t.Fatalf("dirty_keep.txt lost after concurrent merges: %q err=%v", b, err)
		}
	})
}

func TestScopedSnapshotAndDisjointDirtyMergeComposition(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Helper to create a repo with scoped files and peer files, dirtying both.
	setup := func(t *testing.T) (repo string, baseDir string, mgr *Manager, origHEAD string) {
		t.Helper()
		repo = initTestRepo(t)
		for rel, content := range map[string]string{
			"pkg/a/wip.go":       "package a // v1\n",
			"pkg/a/revert_me.go": "package a // orig-v1\n",
			"peer/staged.go":     "package peer // base-staged\n",
			"peer/unstaged.go":   "package peer // base-unstaged\n",
		} {
			full := filepath.Join(repo, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		runGitTest(t, repo, "add", ".")
		runGitTest(t, repo, "commit", "-m", "seed composition repo")
		origHEAD = runGitTest(t, repo, "rev-parse", "HEAD")

		// Dirty peer files (staged, unstaged, untracked).
		if err := os.WriteFile(filepath.Join(repo, "peer", "staged.go"), []byte("package peer // peer-staged-v2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, repo, "add", "peer/staged.go")
		if err := os.WriteFile(filepath.Join(repo, "peer", "unstaged.go"), []byte("package peer // peer-unstaged-v2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(repo, "peer", "untracked.go"), []byte("package peer // peer-untracked\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		// Dirty caller's scoped files (modified + untracked).
		if err := os.WriteFile(filepath.Join(repo, "pkg", "a", "wip.go"), []byte("package a // scoped-v2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(repo, "pkg", "a", "revert_me.go"), []byte("package a // scoped-temp\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(repo, "pkg", "a", "drop_me.go"), []byte("package a // scoped-untracked\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		baseDir = filepath.Join(t.TempDir(), "wt")
		mgr = NewManager(baseDir)
		return repo, baseDir, mgr, origHEAD
	}

	assertPeerIntact := func(t *testing.T, repo string) {
		t.Helper()
		if b, err := os.ReadFile(filepath.Join(repo, "peer", "staged.go")); err != nil || string(b) != "package peer // peer-staged-v2\n" {
			t.Fatalf("peer/staged.go disturbed: %q err=%v", b, err)
		}
		if b, err := os.ReadFile(filepath.Join(repo, "peer", "unstaged.go")); err != nil || string(b) != "package peer // peer-unstaged-v2\n" {
			t.Fatalf("peer/unstaged.go disturbed: %q err=%v", b, err)
		}
		if b, err := os.ReadFile(filepath.Join(repo, "peer", "untracked.go")); err != nil || string(b) != "package peer // peer-untracked\n" {
			t.Fatalf("peer/untracked.go disturbed: %q err=%v", b, err)
		}
		stagedDiff := runGitTest(t, repo, "diff", "--cached", "--", "peer/staged.go")
		if !strings.Contains(stagedDiff, "+package peer // peer-staged-v2") {
			t.Fatalf("peer/staged.go index entry lost: %q", stagedDiff)
		}
	}

	// (a) Dirty checkout with peer staged/unstaged/untracked + scoped dirty -> Create(IncludeDirtyPaths)
	// -> child commits only a disjoint file -> MergeChildWithOptions(AllowDisjointDirty) succeeds cleanly.
	t.Run("disjoint_child_commit_ff", func(t *testing.T) {
		t.Parallel()
		repo, _, mgr, _ := setup(t)
		wt, err := mgr.CreateWithOptions(ctx, repo, "swm-20261207-000000-aa000001", "w-a", CreateOptions{
			ScopedPaths:       []string{"pkg/a/**"},
			IncludeDirtyPaths: true,
		})
		if err != nil {
			t.Fatalf("CreateWithOptions: %v", err)
		}
		if err := os.MkdirAll(filepath.Join(wt.Path, "pkg", "b"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(wt.Path, "pkg", "b", "feature.go"), []byte("package b // added\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, wt.Path, "add", "pkg/b/feature.go")
		runGitTest(t, wt.Path, "commit", "-m", "add disjoint pkg/b/feature.go")

		merged, err := mgr.MergeChildWithOptions(ctx, repo, wt, MergeOptions{AllowDisjointDirty: true})
		if err != nil {
			t.Fatalf("MergeChildWithOptions (a) failed: %v", err)
		}
		if merged.MergedCommit == "" || merged.MergedIntoBranch != "main" {
			t.Fatalf("unexpected merge metadata: %+v", merged)
		}
		if b, err := os.ReadFile(filepath.Join(repo, "pkg", "b", "feature.go")); err != nil || string(b) != "package b // added\n" {
			t.Fatalf("pkg/b/feature.go missing: %q err=%v", b, err)
		}
		if b, err := os.ReadFile(filepath.Join(repo, "pkg", "a", "wip.go")); err != nil || string(b) != "package a // scoped-v2\n" {
			t.Fatalf("pkg/a/wip.go mismatch: %q err=%v", b, err)
		}
		assertPeerIntact(t, repo)
		dirtyAfter, unmergedAfter, err := DirtyPaths(ctx, repo)
		if err != nil || unmergedAfter {
			t.Fatalf("DirtyPaths after (a): %v unmerged=%v err=%v", dirtyAfter, unmergedAfter, err)
		}
		wantDirty := []string{"peer/staged.go", "peer/unstaged.go", "peer/untracked.go"}
		if !slices.Equal(dirtyAfter, wantDirty) {
			t.Fatalf("expected only peer dirty files after (a), got %v", dirtyAfter)
		}
		if _, err := mgr.Remove(ctx, wt.RepoRoot, wt.Path, wt.BaseCommit, false); err != nil {
			t.Fatalf("Remove(force=false) on merged snapshot child failed: %v", err)
		}
	})

	// (b) Child edits snapshotted file, reverts another back to H, and deletes a snapshotted untracked file.
	t.Run("child_edits_reverts_and_deletes_snapshotted_files", func(t *testing.T) {
		t.Parallel()
		repo, _, mgr, _ := setup(t)
		wt, err := mgr.CreateWithOptions(ctx, repo, "swm-20261207-000000-aa000002", "w-b", CreateOptions{
			ScopedPaths:       []string{"pkg/a/**"},
			IncludeDirtyPaths: true,
		})
		if err != nil {
			t.Fatalf("CreateWithOptions: %v", err)
		}
		if err := os.WriteFile(filepath.Join(wt.Path, "pkg", "a", "wip.go"), []byte("package a // child-v3\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(wt.Path, "pkg", "a", "revert_me.go"), []byte("package a // orig-v1\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, wt.Path, "rm", "pkg/a/drop_me.go")
		runGitTest(t, wt.Path, "add", "pkg/a/wip.go", "pkg/a/revert_me.go")
		runGitTest(t, wt.Path, "commit", "-m", "refine snapshotted files")

		if _, err := mgr.MergeChildWithOptions(ctx, repo, wt, MergeOptions{AllowDisjointDirty: true}); err != nil {
			t.Fatalf("MergeChildWithOptions (b) failed: %v", err)
		}
		if b, err := os.ReadFile(filepath.Join(repo, "pkg", "a", "wip.go")); err != nil || string(b) != "package a // child-v3\n" {
			t.Fatalf("expected parent pkg/a/wip.go to have child-v3, got %q err=%v", b, err)
		}
		if b, err := os.ReadFile(filepath.Join(repo, "pkg", "a", "revert_me.go")); err != nil || string(b) != "package a // orig-v1\n" {
			t.Fatalf("expected parent pkg/a/revert_me.go reverted to orig-v1, got %q err=%v", b, err)
		}
		if _, err := os.Stat(filepath.Join(repo, "pkg", "a", "drop_me.go")); !os.IsNotExist(err) {
			t.Fatalf("expected deleted snapshotted untracked file pkg/a/drop_me.go removed, stat err=%v", err)
		}
		assertPeerIntact(t, repo)
		dirtyAfter, _, err := DirtyPaths(ctx, repo)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(dirtyAfter, []string{"peer/staged.go", "peer/unstaged.go", "peer/untracked.go"}) {
			t.Fatalf("unexpected dirty files after (b): %v", dirtyAfter)
		}
	})

	// (c) Parent edits scoped file AFTER snapshot (disk edit, staged-only third version, or mid-merge race) -> DirtyOverlapError.
	t.Run("parent_edits_after_snapshot_fails_closed", func(t *testing.T) {
		t.Parallel()
		repo, _, mgr, origHEAD := setup(t)
		wt, err := mgr.CreateWithOptions(ctx, repo, "swm-20261207-000000-aa000003", "w-c", CreateOptions{
			ScopedPaths:       []string{"pkg/a/**"},
			IncludeDirtyPaths: true,
		})
		if err != nil {
			t.Fatalf("CreateWithOptions: %v", err)
		}
		if err := os.WriteFile(filepath.Join(wt.Path, "pkg", "a", "wip.go"), []byte("package a // child-v3\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, wt.Path, "add", "pkg/a/wip.go")
		runGitTest(t, wt.Path, "commit", "-m", "child edit")

		// c1: Parent modifies pkg/a/wip.go on disk after snapshot.
		if err := os.WriteFile(filepath.Join(repo, "pkg", "a", "wip.go"), []byte("package a // parent-edited-later\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err = mgr.MergeChildWithOptions(ctx, repo, wt, MergeOptions{AllowDisjointDirty: true})
		var oe *DirtyOverlapError
		if !errors.Is(err, ErrDirtyBase) || !errors.As(err, &oe) || !slices.Equal(oe.Paths, []string{"pkg/a/wip.go"}) {
			t.Fatalf("post-snapshot disk edit: expected DirtyOverlapError[pkg/a/wip.go], got %v (oe=%+v)", err, oe)
		}
		if runGitTest(t, repo, "rev-parse", "HEAD") != origHEAD {
			t.Fatalf("HEAD mutated on post-snapshot overlap")
		}

		// c2: Parent stages a third version into .git/index while restoring disk back to snapshot bytes.
		if err := os.WriteFile(filepath.Join(repo, "pkg", "a", "wip.go"), []byte("package a // staged-third-version\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, repo, "add", "pkg/a/wip.go")
		if err := os.WriteFile(filepath.Join(repo, "pkg", "a", "wip.go"), []byte("package a // scoped-v2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err = mgr.MergeChildWithOptions(ctx, repo, wt, MergeOptions{AllowDisjointDirty: true})
		oe = nil
		if !errors.Is(err, ErrDirtyBase) || !errors.As(err, &oe) || !slices.Equal(oe.Paths, []string{"pkg/a/wip.go"}) {
			t.Fatalf("post-snapshot staged third version: expected DirtyOverlapError[pkg/a/wip.go], got %v (oe=%+v)", err, oe)
		}

		// Restore index to snapshot version and test c3: mid-merge race right before CAS update-ref.
		runGitTest(t, repo, "add", "pkg/a/wip.go")
		setTestCASHookForRepo(repo, func(parentRoot, _ string) error {
			return os.WriteFile(filepath.Join(parentRoot, "pkg", "a", "wip.go"), []byte("package a // raced-after-snap\n"), 0o600)
		})
		t.Cleanup(func() {
			setTestCASHookForRepo(repo, nil)
		})
		_, err = mgr.MergeChildWithOptions(ctx, repo, wt, MergeOptions{AllowDisjointDirty: true})
		setTestCASHookForRepo(repo, nil)
		oe = nil
		if !errors.Is(err, ErrDirtyBase) || !errors.As(err, &oe) || !slices.Equal(oe.Paths, []string{"pkg/a/wip.go"}) {
			t.Fatalf("pre-CAS post-snapshot race: expected DirtyOverlapError[pkg/a/wip.go], got %v (oe=%+v)", err, oe)
		}
		if runGitTest(t, repo, "rev-parse", "HEAD") != origHEAD {
			t.Fatalf("HEAD mutated on pre-CAS race")
		}
		assertPeerIntact(t, repo)
	})

	// (d) Diverged parent (parent HEAD advances H -> H' before merge) with snapshot base S.
	t.Run("diverged_parent_with_snapshot_base", func(t *testing.T) {
		t.Parallel()
		repo, _, mgr, origHEAD := setup(t)
		wt, err := mgr.CreateWithOptions(ctx, repo, "swm-20261207-000000-aa000004", "w-d", CreateOptions{
			ScopedPaths:       []string{"pkg/a/**"},
			IncludeDirtyPaths: true,
		})
		if err != nil {
			t.Fatalf("CreateWithOptions: %v", err)
		}
		// Advance parent HEAD H -> H' via a disjoint child merge (keeping pkg/a/* and peer/* dirty).
		otherChild, err := mgr.Create(ctx, repo, "swm-20261207-000000-aa000005", "other")
		if err != nil {
			t.Fatalf("Create otherChild: %v", err)
		}
		if err := os.WriteFile(filepath.Join(otherChild.Path, "other_committed.txt"), []byte("advanced parent\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, otherChild.Path, "add", "other_committed.txt")
		runGitTest(t, otherChild.Path, "commit", "-m", "advance parent HEAD")
		if _, err := mgr.MergeChildWithOptions(ctx, repo, otherChild, MergeOptions{AllowDisjointDirty: true}); err != nil {
			t.Fatalf("advance parent via MergeChildWithOptions: %v", err)
		}
		advancedHead := runGitTest(t, repo, "rev-parse", "HEAD")
		if advancedHead == origHEAD {
			t.Fatalf("expected parent HEAD to advance")
		}

		// Snapshot child commits an edit built on top of snapshot S's scoped-v2 content.
		if err := os.WriteFile(filepath.Join(wt.Path, "pkg", "a", "wip.go"), []byte("package a // scoped-v2\n// child diverged addition\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, wt.Path, "add", "pkg/a/wip.go")
		runGitTest(t, wt.Path, "commit", "-m", "edit on top of snapshot S")

		merged, err := mgr.MergeChildWithOptions(ctx, repo, wt, MergeOptions{AllowDisjointDirty: true})
		if err != nil {
			t.Fatalf("MergeChildWithOptions (d) diverged snapshot failed: %v", err)
		}
		if merged.MergedCommit == "" || merged.MergedCommit == advancedHead {
			t.Fatalf("expected new diverged merged commit, got %+v", merged)
		}
		if b, err := os.ReadFile(filepath.Join(repo, "other_committed.txt")); err != nil || string(b) != "advanced parent\n" {
			t.Fatalf("other_committed.txt lost: %q err=%v", b, err)
		}
		if b, err := os.ReadFile(filepath.Join(repo, "pkg", "a", "wip.go")); err != nil || string(b) != "package a // scoped-v2\n// child diverged addition\n" {
			t.Fatalf("pkg/a/wip.go diverged merge mismatch: %q err=%v", b, err)
		}
		assertPeerIntact(t, repo)
		if _, err := mgr.Remove(ctx, wt.RepoRoot, wt.Path, wt.BaseCommit, false); err != nil {
			t.Fatalf("Remove(force=false) on diverged merged snapshot child failed: %v", err)
		}
	})

	// (e) User commits the scoped WIP themselves before merging the snapshot child:
	// once with a clean parent via legacy MergeChild, and once with a peer-dirty parent.
	t.Run("user_commits_scoped_wip_before_merge_clean_and_peer_dirty", func(t *testing.T) {
		t.Parallel()
		// e1: Clean parent + legacy MergeChild.
		repoClean := initTestRepo(t)
		if err := os.MkdirAll(filepath.Join(repoClean, "pkg", "a"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(repoClean, "pkg", "a", "wip.go"), []byte("package a // v1\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, repoClean, "add", ".")
		runGitTest(t, repoClean, "commit", "-m", "seed")
		if err := os.WriteFile(filepath.Join(repoClean, "pkg", "a", "wip.go"), []byte("package a // scoped-v2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		mgrClean := NewManager(filepath.Join(t.TempDir(), "wt-clean"))
		wtClean, err := mgrClean.CreateWithOptions(ctx, repoClean, "swm-20261207-000000-aa000006", "w-e1", CreateOptions{
			ScopedPaths:       []string{"pkg/a/**"},
			IncludeDirtyPaths: true,
		})
		if err != nil {
			t.Fatalf("CreateWithOptions e1: %v", err)
		}
		if wtClean.SnapshotParent == "" {
			t.Fatalf("expected SnapshotParent to be recorded on snapshot worktree")
		}
		// User commits the exact same scoped WIP on main.
		runGitTest(t, repoClean, "add", "pkg/a/wip.go")
		runGitTest(t, repoClean, "commit", "-m", "user commits scoped wip")

		// Child builds on top of snapshot S.
		if err := os.WriteFile(filepath.Join(wtClean.Path, "pkg", "a", "wip.go"), []byte("package a // scoped-v2\n// child addition\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, wtClean.Path, "add", "pkg/a/wip.go")
		runGitTest(t, wtClean.Path, "commit", "-m", "child follow-up on wip")

		if _, err := mgrClean.MergeChild(ctx, repoClean, wtClean); err != nil {
			t.Fatalf("legacy MergeChild after user committed scoped WIP failed: %v", err)
		}
		if b, err := os.ReadFile(filepath.Join(repoClean, "pkg", "a", "wip.go")); err != nil || string(b) != "package a // scoped-v2\n// child addition\n" {
			t.Fatalf("e1 pkg/a/wip.go mismatch: %q err=%v", b, err)
		}

		// e2: Peer-dirty parent + MergeChildWithOptions(AllowDisjointDirty: true).
		repoDirty, _, mgrDirty, _ := setup(t)
		wtDirty, err := mgrDirty.CreateWithOptions(ctx, repoDirty, "swm-20261207-000000-aa000007", "w-e2", CreateOptions{
			ScopedPaths:       []string{"pkg/a/**"},
			IncludeDirtyPaths: true,
		})
		if err != nil {
			t.Fatalf("CreateWithOptions e2: %v", err)
		}
		// User commits ONLY the scoped pkg/a/* files while leaving peer/* dirty (including peer/staged.go!).
		runGitTest(t, repoDirty, "commit", "--only", "-m", "user commits scoped wip", "--", "pkg/a/wip.go", "pkg/a/revert_me.go")
		runGitTest(t, repoDirty, "add", "pkg/a/drop_me.go")
		runGitTest(t, repoDirty, "commit", "--only", "-m", "user commits drop_me", "--", "pkg/a/drop_me.go")

		if err := os.WriteFile(filepath.Join(wtDirty.Path, "pkg", "a", "wip.go"), []byte("package a // scoped-v2\n// child e2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, wtDirty.Path, "add", "pkg/a/wip.go")
		runGitTest(t, wtDirty.Path, "commit", "-m", "child e2 commit")

		if _, err := mgrDirty.MergeChildWithOptions(ctx, repoDirty, wtDirty, MergeOptions{AllowDisjointDirty: true}); err != nil {
			t.Fatalf("MergeChildWithOptions e2 after user committed scoped WIP failed: %v", err)
		}
		if b, err := os.ReadFile(filepath.Join(repoDirty, "pkg", "a", "wip.go")); err != nil || string(b) != "package a // scoped-v2\n// child e2\n" {
			t.Fatalf("e2 pkg/a/wip.go mismatch: %q err=%v", b, err)
		}
		assertPeerIntact(t, repoDirty)
	})

	// (f) Legacy contract: plain child created at tip X; parent amends X -> X' (message-only);
	// MergeChild (and disjoint MergeChildWithOptions) picks only child commits without empty-pick conflict.
	t.Run("legacy_parent_amended_tip_picks_child_commits_only", func(t *testing.T) {
		t.Parallel()
		repo := initTestRepo(t)
		if err := os.WriteFile(filepath.Join(repo, "base_x.txt"), []byte("commit X\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, repo, "add", "base_x.txt")
		runGitTest(t, repo, "commit", "-m", "original tip X")

		mgr := NewManager(filepath.Join(t.TempDir(), "wt-amend"))
		childClean, err := mgr.Create(ctx, repo, "swm-20261207-000000-aa000008", "plain-clean")
		if err != nil {
			t.Fatalf("Create plain childClean: %v", err)
		}
		childDirty, err := mgr.Create(ctx, repo, "swm-20261207-000000-aa000008", "plain-dirty")
		if err != nil {
			t.Fatalf("Create plain childDirty: %v", err)
		}
		if childClean.SnapshotParent != "" {
			t.Fatalf("plain child must have empty SnapshotParent, got %q", childClean.SnapshotParent)
		}

		// Parent amends tip X -> X' (message-only).
		runGitTest(t, repo, "commit", "--amend", "-m", "amended tip X'")
		amendedHead := runGitTest(t, repo, "rev-parse", "HEAD")
		if amendedHead == childClean.BaseCommit {
			t.Fatalf("expected amended HEAD to differ from original X")
		}

		if err := os.WriteFile(filepath.Join(childClean.Path, "child_only.txt"), []byte("only child\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, childClean.Path, "add", "child_only.txt")
		runGitTest(t, childClean.Path, "commit", "-m", "child only commit")

		if _, err := mgr.MergeChild(ctx, repo, childClean); err != nil {
			t.Fatalf("legacy MergeChild after parent amend failed: %v", err)
		}
		if b, err := os.ReadFile(filepath.Join(repo, "child_only.txt")); err != nil || string(b) != "only child\n" {
			t.Fatalf("child_only.txt missing after MergeChild: %q err=%v", b, err)
		}

		// Also verify disjoint dirty path with amended parent tip.
		if err := os.WriteFile(filepath.Join(repo, "peer_untracked.txt"), []byte("peer\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(childDirty.Path, "child_dirty_only.txt"), []byte("only child 2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, childDirty.Path, "add", "child_dirty_only.txt")
		runGitTest(t, childDirty.Path, "commit", "-m", "child 2 only commit")

		if _, err := mgr.MergeChildWithOptions(ctx, repo, childDirty, MergeOptions{AllowDisjointDirty: true}); err != nil {
			t.Fatalf("MergeChildWithOptions after parent amend failed: %v", err)
		}
		if b, err := os.ReadFile(filepath.Join(repo, "child_dirty_only.txt")); err != nil || string(b) != "only child 2\n" {
			t.Fatalf("child_dirty_only.txt missing: %q err=%v", b, err)
		}
		if b, err := os.ReadFile(filepath.Join(repo, "peer_untracked.txt")); err != nil || string(b) != "peer\n" {
			t.Fatalf("peer_untracked.txt lost: %q err=%v", b, err)
		}
	})

	// (g) Two children snapshotted from the same dirty state, merged in sequence.
	t.Run("two_children_same_snapshot_merged_in_sequence", func(t *testing.T) {
		t.Parallel()
		repo, _, mgr, _ := setup(t)
		c1, err := mgr.CreateWithOptions(ctx, repo, "swm-20261207-000000-aa000009", "snap-1", CreateOptions{
			ScopedPaths:       []string{"pkg/a/**"},
			IncludeDirtyPaths: true,
		})
		if err != nil {
			t.Fatalf("Create c1: %v", err)
		}
		c2, err := mgr.CreateWithOptions(ctx, repo, "swm-20261207-000000-aa000009", "snap-2", CreateOptions{
			ScopedPaths:       []string{"pkg/a/**"},
			IncludeDirtyPaths: true,
		})
		if err != nil {
			t.Fatalf("Create c2: %v", err)
		}

		if err := os.WriteFile(filepath.Join(c1.Path, "pkg", "a", "from_c1.go"), []byte("package a // c1\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, c1.Path, "add", "pkg/a/from_c1.go")
		runGitTest(t, c1.Path, "commit", "-m", "c1 feature")

		if err := os.WriteFile(filepath.Join(c2.Path, "pkg", "a", "from_c2.go"), []byte("package a // c2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(c2.Path, "pkg", "a", "wip.go"), []byte("package a // scoped-v2\n// refined by c2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, c2.Path, "add", "pkg/a/from_c2.go", "pkg/a/wip.go")
		runGitTest(t, c2.Path, "commit", "-m", "c2 feature + wip refinement")

		if _, err := mgr.MergeChildWithOptions(ctx, repo, c1, MergeOptions{AllowDisjointDirty: true}); err != nil {
			t.Fatalf("MergeChildWithOptions c1 failed: %v", err)
		}
		if _, err := mgr.MergeChildWithOptions(ctx, repo, c2, MergeOptions{AllowDisjointDirty: true}); err != nil {
			t.Fatalf("MergeChildWithOptions c2 (second snapshot child) failed: %v", err)
		}
		if b, err := os.ReadFile(filepath.Join(repo, "pkg", "a", "from_c1.go")); err != nil || string(b) != "package a // c1\n" {
			t.Fatalf("from_c1.go missing: %q err=%v", b, err)
		}
		if b, err := os.ReadFile(filepath.Join(repo, "pkg", "a", "from_c2.go")); err != nil || string(b) != "package a // c2\n" {
			t.Fatalf("from_c2.go missing: %q err=%v", b, err)
		}
		if b, err := os.ReadFile(filepath.Join(repo, "pkg", "a", "wip.go")); err != nil || string(b) != "package a // scoped-v2\n// refined by c2\n" {
			t.Fatalf("wip.go mismatch: %q err=%v", b, err)
		}
		assertPeerIntact(t, repo)
	})

	// (i) Snapshot child with zero worker commits (childTip == S) is a no-op and never silently commits caller's WIP.
	t.Run("zero_commit_snapshot_child_does_not_commit_wip", func(t *testing.T) {
		t.Parallel()
		repo, _, mgr, origHEAD := setup(t)
		wt, err := mgr.CreateWithOptions(ctx, repo, "swm-20261207-000000-aa000010", "w-zero", CreateOptions{
			ScopedPaths:       []string{"pkg/a/**"},
			IncludeDirtyPaths: true,
		})
		if err != nil {
			t.Fatalf("CreateWithOptions zero: %v", err)
		}
		merged, err := mgr.MergeChildWithOptions(ctx, repo, wt, MergeOptions{AllowDisjointDirty: true})
		if err != nil {
			t.Fatalf("MergeChildWithOptions zero-commit snapshot child: %v", err)
		}
		if merged.MergedCommit != origHEAD || runGitTest(t, repo, "rev-parse", "HEAD") != origHEAD {
			t.Fatalf("zero-commit snapshot child silently advanced HEAD: merged=%q head=%q want=%q",
				merged.MergedCommit, runGitTest(t, repo, "rev-parse", "HEAD"), origHEAD)
		}
		if b, err := os.ReadFile(filepath.Join(repo, "pkg", "a", "wip.go")); err != nil || string(b) != "package a // scoped-v2\n" {
			t.Fatalf("caller WIP disturbed: %q err=%v", b, err)
		}
		assertPeerIntact(t, repo)
		if _, err := mgr.Remove(ctx, wt.RepoRoot, wt.Path, wt.BaseCommit, false); err != nil {
			t.Fatalf("Remove(force=false) on zero-commit snapshot child failed: %v", err)
		}
	})

	// (ii) Rollback of unstaged exempted snapshot path preserves both bytes and unstaged .git/index state.
	t.Run("rollback_preserves_unstaged_exempted_snapshot_index_state", func(t *testing.T) {
		t.Parallel()
		repo, _, mgr, origHEAD := setup(t)
		wt, err := mgr.CreateWithOptions(ctx, repo, "swm-20261207-000000-aa000011", "w-rb", CreateOptions{
			ScopedPaths:       []string{"pkg/a/**"},
			IncludeDirtyPaths: true,
		})
		if err != nil {
			t.Fatalf("CreateWithOptions rb: %v", err)
		}
		if err := os.WriteFile(filepath.Join(wt.Path, "pkg", "a", "wip.go"), []byte("package a // child-rb\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, wt.Path, "add", "pkg/a/wip.go")
		runGitTest(t, wt.Path, "commit", "-m", "edit for rollback")

		setTestCheckoutHookForRepo(repo, func(_, _ string) error {
			return errors.New("simulated step-8 checkout failure")
		})
		t.Cleanup(func() {
			setTestCheckoutHookForRepo(repo, nil)
		})
		_, err = mgr.MergeChildWithOptions(ctx, repo, wt, MergeOptions{AllowDisjointDirty: true})
		setTestCheckoutHookForRepo(repo, nil)
		if err == nil {
			t.Fatalf("expected rollback error")
		}
		if runGitTest(t, repo, "rev-parse", "HEAD") != origHEAD {
			t.Fatalf("HEAD not rolled back")
		}
		if b, err := os.ReadFile(filepath.Join(repo, "pkg", "a", "wip.go")); err != nil || string(b) != "package a // scoped-v2\n" {
			t.Fatalf("unstaged exempted wip.go content lost on rollback: %q err=%v", b, err)
		}
		cached := runGitTest(t, repo, "diff", "--cached", "--name-only")
		if strings.Contains(cached, "pkg/a/wip.go") || strings.Contains(cached, "pkg/a/drop_me.go") {
			t.Fatalf("rollback unexpectedly staged exempted unstaged/untracked paths: %q", cached)
		}
		assertPeerIntact(t, repo)
	})
}

func TestHardeningNonBlockingFixes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := initTestRepo(t)

	// 1. Leading / repo-wide wildcard patterns must be rejected; explicit "." and literal-prefix globs succeed.
	for _, bad := range []string{"*", "**", "./**", "*.go", "**/foo.go", "[a-z]/*.go"} {
		if _, _, err := BuildScopedSnapshotCommit(ctx, repo, "HEAD", []string{bad}, "bad", nil); err == nil {
			t.Fatalf("expected leading/repo-wide wildcard %q to be rejected", bad)
		}
	}
	if _, _, err := BuildScopedSnapshotCommit(ctx, repo, "HEAD", []string{"."}, "explicit dot", nil); err != nil {
		t.Fatalf("expected explicit '.' to succeed, got %v", err)
	}
	if _, _, err := BuildScopedSnapshotCommit(ctx, repo, "HEAD", []string{"pkg/a/*.go"}, "literal prefix glob", nil); err != nil {
		t.Fatalf("expected literal prefix glob 'pkg/a/*.go' to succeed, got %v", err)
	}

	// 2. Literal backslash in Linux filename survives DirtyPaths, BuildScopedSnapshotCommit, and MergeChildWithOptions.
	if err := os.MkdirAll(filepath.Join(repo, "pkg"), 0o700); err != nil {
		t.Fatal(err)
	}
	bsFile := `pkg/a\b.txt`
	if err := os.WriteFile(filepath.Join(repo, "pkg", `a\b.txt`), []byte("backslash content\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	dirty, unmerged, err := DirtyPaths(ctx, repo)
	if err != nil || unmerged || !slices.Contains(dirty, bsFile) {
		t.Fatalf("DirtyPaths dropped literal backslash filename: got=%q unmerged=%v err=%v", dirty, unmerged, err)
	}
	snapSHA, matched, err := BuildScopedSnapshotCommit(ctx, repo, "HEAD", []string{"pkg/**"}, "backslash snap", nil)
	if err != nil || !slices.Contains(matched, bsFile) {
		t.Fatalf("BuildScopedSnapshotCommit failed on backslash filename: matched=%q err=%v", matched, err)
	}
	if got := runGitTest(t, repo, "show", snapSHA+":"+bsFile); got != "backslash content" {
		t.Fatalf("snapshot missing literal backslash file: got %q", got)
	}

	// 3. Stale crashed .merge-tmp/<orphan> worktree registered to this repo is swept on next MergeChildWithOptions.
	baseDir := filepath.Join(t.TempDir(), "wt")
	mgr := NewManager(baseDir)
	orphanDir := filepath.Join(baseDir, ".merge-tmp", "deadbeefcrashed")
	if err := os.MkdirAll(filepath.Dir(orphanDir), 0o700); err != nil {
		t.Fatal(err)
	}
	headSHA := runGitTest(t, repo, "rev-parse", "HEAD")
	runGitTest(t, repo, "worktree", "add", "--detach", "--", orphanDir, headSHA)

	child, err := mgr.Create(ctx, repo, "swm-20261207-000000-bb000001", "sweep-child")
	if err != nil {
		t.Fatalf("Create child: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(child.Path, "pkg"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(child.Path, "pkg", `c\d.txt`), []byte("child backslash\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, child.Path, "add", ".")
	runGitTest(t, child.Path, "commit", "-m", "add child backslash file")

	if _, err := mgr.MergeChildWithOptions(ctx, repo, child, MergeOptions{AllowDisjointDirty: true}); err != nil {
		t.Fatalf("MergeChildWithOptions failed with stale orphan + backslash file: %v", err)
	}
	if _, err := os.Stat(orphanDir); !os.IsNotExist(err) {
		t.Fatalf("expected stale crashed .merge-tmp orphan %q to be swept, stat err=%v", orphanDir, err)
	}
	if b, err := os.ReadFile(filepath.Join(repo, "pkg", `c\d.txt`)); err != nil || string(b) != "child backslash\n" {
		t.Fatalf("child backslash file missing: %q err=%v", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(repo, "pkg", `a\b.txt`)); err != nil || string(b) != "backslash content\n" {
		t.Fatalf("dirty backslash file disturbed: %q err=%v", b, err)
	}
}

func TestCleanAbsPathSymlinkResolution(t *testing.T) {
	if got := cleanAbsPath("   "); got != "" {
		t.Fatalf("cleanAbsPath(whitespace) = %q, want empty", got)
	}
	if got := cleanAbsPath(string(filepath.Separator)); got != string(filepath.Separator) {
		t.Fatalf("cleanAbsPath(root) = %q, want %q", got, string(filepath.Separator))
	}

	root := t.TempDir()
	realDir := filepath.Join(root, "real-dir")
	if err := os.MkdirAll(realDir, 0o700); err != nil {
		t.Fatal(err)
	}
	realResolved := cleanAbsPath(realDir)

	linkDir := filepath.Join(root, "link-dir")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Skipf("symlinks unsupported in test env: %v", err)
	}

	// Existing symlinked directory resolves to canonical target.
	if got := cleanAbsPath(linkDir); got != realResolved {
		t.Fatalf("cleanAbsPath(%q) = %q, want %q", linkDir, got, realResolved)
	}

	// Non-existent nested path beneath symlinked ancestor resolves the ancestor.
	nonExistentViaLink := filepath.Join(linkDir, "future-swarm", "worker-1")
	wantNonExistent := filepath.Join(realResolved, "future-swarm", "worker-1")
	if got := cleanAbsPath(nonExistentViaLink); got != wantNonExistent {
		t.Fatalf("cleanAbsPath(non-existent %q) = %q, want %q", nonExistentViaLink, got, wantNonExistent)
	}

	// Relative path inside symlinked cwd resolves cleanly.
	t.Chdir(linkDir)
	if got := cleanAbsPath(filepath.Join(".", "rel", "child")); got != filepath.Join(realResolved, "rel", "child") {
		t.Fatalf("cleanAbsPath(relative in symlink cwd) = %q, want %q", got, filepath.Join(realResolved, "rel", "child"))
	}

	// A broken symlink keeps the lexical path; there is no target to canonicalize.
	brokenLink := filepath.Join(root, "broken-link")
	if err := os.Symlink(filepath.Join(root, "does-not-exist"), brokenLink); err != nil {
		t.Fatal(err)
	}
	wantBroken, err := filepath.Abs(filepath.Join(root, "broken-link", "sub"))
	if err != nil {
		t.Fatal(err)
	}
	if got := cleanAbsPath(filepath.Join(brokenLink, "sub")); got != wantBroken {
		t.Fatalf("cleanAbsPath(broken symlink child) = %q, want %q", got, wantBroken)
	}
}

func TestWorktreeSymlinkedBaseDirAndRepo(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()

	realRepo := filepath.Join(root, "real-repo")
	if err := os.MkdirAll(realRepo, 0o700); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, realRepo, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(realRepo, "README.md"), []byte("hello\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, realRepo, "add", "README.md")
	runGitTest(t, realRepo, "commit", "-m", "initial commit")

	realBase := filepath.Join(root, "real-base")
	if err := os.MkdirAll(realBase, 0o700); err != nil {
		t.Fatal(err)
	}

	repoLink := filepath.Join(root, "repo-link")
	if err := os.Symlink(realRepo, repoLink); err != nil {
		t.Skipf("symlinks unsupported in test env: %v", err)
	}
	baseLink := filepath.Join(root, "base-link")
	if err := os.Symlink(realBase, baseLink); err != nil {
		t.Skipf("symlinks unsupported in test env: %v", err)
	}

	// Non-existent worktrees directory beneath a symlinked base directory.
	wtBase := filepath.Join(baseLink, "worktrees")
	mgr := NewManager(wtBase)

	canonRepo := cleanAbsPath(realRepo)
	canonWTBase := cleanAbsPath(wtBase)

	top, common, _, _, _, err := RepoIdentity(ctx, repoLink)
	if err != nil {
		t.Fatalf("RepoIdentity(repoLink): %v", err)
	}
	if top != canonRepo || top != cleanAbsPath(repoLink) || common != filepath.Join(canonRepo, ".git") {
		t.Fatalf("RepoIdentity mismatch: top=%q common=%q canonRepo=%q", top, common, canonRepo)
	}

	parentSwarm := "swm-20261208-000000-aa11bb22"
	parentWT, err := mgr.Create(ctx, repoLink, parentSwarm, "parent")
	if err != nil {
		t.Fatalf("Create parentWT via symlinked repo/base: %v", err)
	}
	wantParentPath := filepath.Join(canonWTBase, parentSwarm, "parent")
	if parentWT.Path != wantParentPath || parentWT.RepoRoot != canonRepo {
		t.Fatalf("parentWT path/repo not canonicalized: got path=%q root=%q, want path=%q root=%q",
			parentWT.Path, parentWT.RepoRoot, wantParentPath, canonRepo)
	}

	childSwarm := "swm-20261208-000000-cc33dd44"
	unresolvedParentPath := filepath.Join(wtBase, parentSwarm, "parent")
	childWT, err := mgr.Create(ctx, unresolvedParentPath, childSwarm, "child")
	if err != nil {
		t.Fatalf("Create childWT from unresolved parent path: %v", err)
	}
	if childWT.ParentWorktree != parentWT.Path || childWT.CommonGitDir != parentWT.CommonGitDir {
		t.Fatalf("nested childWT mismatch across symlink: child=%+v parent=%+v", childWT, parentWT)
	}

	// Removing parent via either canonical or unresolved symlink path must block with ErrHasActiveChildren.
	restarted := NewManager(wtBase)
	if _, err := restarted.Remove(ctx, repoLink, unresolvedParentPath, parentWT.BaseCommit, true); !errors.Is(err, ErrHasActiveChildren) {
		t.Fatalf("expected ErrHasActiveChildren via unresolved parent path, got %v", err)
	}

	// Simulate pre-fix metadata stored with unresolved symlink keys; restarted manager still normalizes and matches.
	legacyJSON := fmt.Sprintf(`{
  "version": 1,
  "worktrees": {
    %q: {
      "repo_root": %q,
      "common_git_dir": %q,
      "path": %q,
      "uri": %q,
      "branch": %q,
      "base_commit": %q
    },
    %q: {
      "repo_root": %q,
      "common_git_dir": %q,
      "path": %q,
      "uri": %q,
      "branch": %q,
      "base_commit": %q,
      "parent_worktree": %q,
      "parent_branch": %q
    }
  }
}`,
		unresolvedParentPath, repoLink, filepath.Join(repoLink, ".git"), unresolvedParentPath, "file://"+unresolvedParentPath, parentWT.Branch, parentWT.BaseCommit,
		filepath.Join(wtBase, childSwarm, "child"), repoLink, filepath.Join(repoLink, ".git"), filepath.Join(wtBase, childSwarm, "child"), "file://"+filepath.Join(wtBase, childSwarm, "child"), childWT.Branch, childWT.BaseCommit, unresolvedParentPath, parentWT.Branch,
	)
	if err := os.WriteFile(filepath.Join(wtBase, metaFileName), []byte(legacyJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	if meta, ok := restarted.GetMetadata(parentWT.Path); !ok || meta.Path != parentWT.Path {
		t.Fatalf("expected GetMetadata to match legacy symlinked entry, ok=%v meta=%+v", ok, meta)
	}
	if _, err := restarted.Remove(ctx, parentWT.RepoRoot, parentWT.Path, parentWT.BaseCommit, true); !errors.Is(err, ErrHasActiveChildren) {
		t.Fatalf("expected ErrHasActiveChildren on legacy symlinked metadata, got %v", err)
	}

	// Removing child via unresolved symlink path and then parent succeeds and prunes both empty swarm parent dirs under realBase/worktrees.
	unresolvedChildPath := filepath.Join(wtBase, childSwarm, "child")
	if _, err := restarted.Remove(ctx, repoLink, unresolvedChildPath, childWT.BaseCommit, false); err != nil {
		t.Fatalf("Remove childWT via unresolved symlink path: %v", err)
	}
	if _, err := restarted.Remove(ctx, parentWT.RepoRoot, parentWT.Path, parentWT.BaseCommit, false); err != nil {
		t.Fatalf("Remove parentWT: %v", err)
	}
	for _, sw := range []string{childSwarm, parentSwarm} {
		if _, err := os.Stat(filepath.Join(realBase, "worktrees", sw)); !os.IsNotExist(err) {
			t.Fatalf("expected empty swarm dir %q to be pruned across symlinked baseDir, stat err=%v", sw, err)
		}
	}
}

func TestWorktreeValidationAndFailClosedGuards(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := initTestRepo(t)
	mgr := NewManager(filepath.Join(t.TempDir(), "wt"))

	wt, err := mgr.Create(ctx, repo, "swm-20261208-000000-ee55ff66", "guard")
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	// Leading '-' in baseCommit must be rejected by Inspect and Remove (flag-injection guard).
	if _, err := mgr.Inspect(ctx, wt.Path, "--output=/tmp/evil"); err == nil {
		t.Fatalf("expected Inspect to reject flag-like baseCommit")
	}
	if _, err := mgr.Remove(ctx, wt.RepoRoot, wt.Path, "--output=/tmp/evil", false); err == nil {
		t.Fatalf("expected Remove to reject flag-like baseCommit")
	}
	// Empty wtPath must be rejected even with force=true.
	if _, err := mgr.Remove(ctx, wt.RepoRoot, "   ", wt.BaseCommit, true); err == nil {
		t.Fatalf("expected Remove to reject empty wtPath")
	}
	// Non-git existing directory must fail closed on Remove(force=false) instead of proceeding past inspect.
	nonGitDir := t.TempDir()
	if _, err := mgr.Remove(ctx, wt.RepoRoot, nonGitDir, wt.BaseCommit, false); err == nil {
		t.Fatalf("expected Remove(force=false) on non-git dir to fail closed")
	}
	if _, err := mgr.Remove(ctx, wt.RepoRoot, wt.Path, wt.BaseCommit, false); err != nil {
		t.Fatalf("clean Remove failed: %v", err)
	}
}

func TestIsWorktreeMerged_CherryPickRebaseAndSquash(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("cherry_picked_commits_detected_via_git_cherry_without_MergeChild_meta", func(t *testing.T) {
		t.Parallel()
		repo := initTestRepo(t)
		mgr := NewManager(filepath.Join(t.TempDir(), "wt"))
		defer mgr.Close()

		wt, err := mgr.Create(ctx, repo, "swm-20261211-000000-aa001122", "cherry-w")
		if err != nil {
			t.Fatalf("Create wt: %v", err)
		}
		if err := os.WriteFile(filepath.Join(wt.Path, "part1.txt"), []byte("one\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, wt.Path, "add", "part1.txt")
		runGitTest(t, wt.Path, "commit", "-m", "commit part 1")
		c1 := runGitTest(t, wt.Path, "rev-parse", "HEAD")

		if err := os.WriteFile(filepath.Join(wt.Path, "part2.txt"), []byte("two\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, wt.Path, "add", "part2.txt")
		runGitTest(t, wt.Path, "commit", "-m", "commit part 2")
		c2 := runGitTest(t, wt.Path, "rev-parse", "HEAD")

		// Cherry-picking only 1 of 2 commits must keep Remove(force=false) blocked.
		runGitTest(t, repo, "cherry-pick", c1)
		if _, err := mgr.Remove(ctx, wt.RepoRoot, wt.Path, wt.BaseCommit, false); !errors.Is(err, ErrUnmergedChanges) {
			t.Fatalf("expected ErrUnmergedChanges with partial cherry-pick, got %v", err)
		}

		// Install malicious post-checkout hook to verify RCE hardening during isWorktreeMerged/Remove.
		hookMarker := filepath.Join(t.TempDir(), "hook.marker")
		hookPath := filepath.Join(repo, ".git", "hooks", "post-checkout")
		if err := os.MkdirAll(filepath.Dir(hookPath), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(hookPath, []byte(fmt.Sprintf("#!/bin/sh\necho pwn > %q\nexit 1\n", hookMarker)), 0o700); err != nil {
			t.Fatal(err)
		}

		// Cherry-picking the remaining commit makes all patches equivalent in main -> Remove(force=false) succeeds.
		runGitTest(t, repo, "cherry-pick", c2)
		if _, err := mgr.Remove(ctx, wt.RepoRoot, wt.Path, wt.BaseCommit, false); err != nil {
			t.Fatalf("expected Remove(force=false) to succeed after all commits cherry-picked, got %v", err)
		}
		if branchExists(ctx, repo, wt.Branch) {
			t.Fatalf("expected cherry-pick-merged branch %q deleted", wt.Branch)
		}
		if _, err := os.Stat(hookMarker); !os.IsNotExist(err) {
			t.Fatalf("malicious hook executed during Remove")
		}
	})

	t.Run("squashed_commits_detected_via_patch_id_and_divergent_squash_rejected", func(t *testing.T) {
		t.Parallel()
		repo := initTestRepo(t)
		mgr := NewManager(filepath.Join(t.TempDir(), "wt"))
		defer mgr.Close()

		wtSquash, err := mgr.Create(ctx, repo, "swm-20261211-000000-bb001122", "squash-w")
		if err != nil {
			t.Fatalf("Create wtSquash: %v", err)
		}
		for _, f := range []struct{ name, body, msg string }{
			{"sq1.txt", "squash part 1\n", "sq1"},
			{"sq2.txt", "squash part 2\n", "sq2"},
		} {
			if err := os.WriteFile(filepath.Join(wtSquash.Path, f.name), []byte(f.body), 0o600); err != nil {
				t.Fatal(err)
			}
			runGitTest(t, wtSquash.Path, "add", f.name)
			runGitTest(t, wtSquash.Path, "commit", "-m", f.msg)
		}

		// Before squash: must fail closed.
		if _, err := mgr.Remove(ctx, wtSquash.RepoRoot, wtSquash.Path, wtSquash.BaseCommit, false); !errors.Is(err, ErrUnmergedChanges) {
			t.Fatalf("expected ErrUnmergedChanges before squash, got %v", err)
		}

		// Squash-merge into main and commit: net patch-ID matches even though individual commit patch-IDs differ.
		runGitTest(t, repo, "merge", "--squash", wtSquash.Branch)
		runGitTest(t, repo, "commit", "-m", "squash wtSquash")

		if _, err := mgr.Remove(ctx, wtSquash.RepoRoot, wtSquash.Path, wtSquash.BaseCommit, false); err != nil {
			t.Fatalf("expected Remove(force=false) on squash-merged worktree to succeed, got %v", err)
		}
		if branchExists(ctx, repo, wtSquash.Branch) {
			t.Fatalf("expected squash-merged branch %q deleted", wtSquash.Branch)
		}

		// Divergent squash (squash + extra unrelated edits in same commit) must NOT silently auto-approve.
		wtDiv, err := mgr.Create(ctx, repo, "swm-20261211-000000-cc001122", "div-w")
		if err != nil {
			t.Fatalf("Create wtDiv: %v", err)
		}
		if err := os.WriteFile(filepath.Join(wtDiv.Path, "div1.txt"), []byte("d1\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, wtDiv.Path, "add", "div1.txt")
		runGitTest(t, wtDiv.Path, "commit", "-m", "div1")
		if err := os.WriteFile(filepath.Join(wtDiv.Path, "div2.txt"), []byte("d2\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, wtDiv.Path, "add", "div2.txt")
		runGitTest(t, wtDiv.Path, "commit", "-m", "div2")

		runGitTest(t, repo, "merge", "--squash", wtDiv.Branch)
		if err := os.WriteFile(filepath.Join(repo, "extra_in_squash.txt"), []byte("extra\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, repo, "add", "extra_in_squash.txt")
		runGitTest(t, repo, "commit", "-m", "diverged squash")

		if _, err := mgr.Remove(ctx, wtDiv.RepoRoot, wtDiv.Path, wtDiv.BaseCommit, false); !errors.Is(err, ErrUnmergedChanges) {
			t.Fatalf("expected ErrUnmergedChanges on divergent squash, got %v", err)
		}
		if _, err := mgr.Remove(ctx, wtDiv.RepoRoot, wtDiv.Path, wtDiv.BaseCommit, true); err != nil {
			t.Fatalf("force Remove failed: %v", err)
		}
	})
}

func TestCleanupSwarmDir_HardeningAndSafety(t *testing.T) {
	t.Parallel()
	baseDir := filepath.Join(t.TempDir(), "worktrees")
	mgr := NewManager(baseDir)
	defer mgr.Close()

	// Nil manager & empty/traversal inputs are safe no-ops.
	var nilMgr *Manager
	if err := nilMgr.CleanupSwarmDir("swm-1"); err != nil {
		t.Fatalf("nil CleanupSwarmDir: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(baseDir, "wt"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(baseDir, "wt", "keep.txt"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "   ", ".", "..", "../escape", "a/b", `a\b`} {
		if err := mgr.CleanupSwarmDir(bad); err != nil {
			t.Fatalf("CleanupSwarmDir(%q) failed: %v", bad, err)
		}
	}
	if _, err := os.Stat(filepath.Join(baseDir, "wt", "keep.txt")); err != nil {
		t.Fatalf("traversal input touched wt dir: %v", err)
	}

	// Non-empty swarm dir preserved; empty swarm dir removed cleanly.
	nonEmpty := filepath.Join(baseDir, "swm-nonempty")
	if err := os.MkdirAll(nonEmpty, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(nonEmpty, "marker"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := mgr.CleanupSwarmDir("swm-nonempty"); err != nil {
		t.Fatalf("CleanupSwarmDir non-empty: %v", err)
	}
	if _, err := os.Stat(nonEmpty); err != nil {
		t.Fatalf("non-empty swarm dir was removed: %v", err)
	}

	emptySwarm := filepath.Join(baseDir, "swm-empty")
	if err := os.MkdirAll(emptySwarm, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := mgr.CleanupSwarmDir("swm-empty"); err != nil {
		t.Fatalf("CleanupSwarmDir empty: %v", err)
	}
	if _, err := os.Stat(emptySwarm); !os.IsNotExist(err) {
		t.Fatalf("expected empty swarm dir removed, stat err=%v", err)
	}

	// Symlink named like a swarm dir must never be followed or unlinked.
	extTarget := t.TempDir()
	symSwarm := filepath.Join(baseDir, "swm-symlink")
	if err := os.Symlink(extTarget, symSwarm); err == nil {
		if err := mgr.CleanupSwarmDir("swm-symlink"); err != nil {
			t.Fatalf("CleanupSwarmDir symlink: %v", err)
		}
		if _, err := os.Lstat(symSwarm); err != nil {
			t.Fatalf("symlink unexpectedly removed: %v", err)
		}
		if _, err := os.Stat(extTarget); err != nil {
			t.Fatalf("symlink target unexpectedly removed: %v", err)
		}
	}
}

func TestListWorktrees_And_PruneOrphanWorktrees(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := initTestRepo(t)
	baseRoot, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	baseDir := filepath.Join(baseRoot, "worktrees")
	mgr := NewManager(baseDir)
	defer mgr.Close()

	oldTime := time.Now().Add(-3 * time.Hour)

	// 1. Active swarm (must always be skipped).
	wtActive, err := mgr.Create(ctx, repo, "swm-active", "w-active")
	if err != nil {
		t.Fatalf("Create active: %v", err)
	}
	if err := os.Chtimes(wtActive.Path, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	// 2. Orphan clean 0-commit worktree (aged -> prunable).
	wtClean, err := mgr.Create(ctx, repo, "swm-orphan-clean", "w-clean")
	if err != nil {
		t.Fatalf("Create clean: %v", err)
	}
	if err := os.Chtimes(wtClean.Path, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	// 3. Orphan cherry-picked worktree (aged -> prunable via git cherry).
	wtMerged, err := mgr.Create(ctx, repo, "swm-orphan-merged", "w-merged")
	if err != nil {
		t.Fatalf("Create merged: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wtMerged.Path, "m.txt"), []byte("merged\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, wtMerged.Path, "add", "m.txt")
	runGitTest(t, wtMerged.Path, "commit", "-m", "merged commit")
	runGitTest(t, repo, "cherry-pick", runGitTest(t, wtMerged.Path, "rev-parse", "HEAD"))
	if err := os.Chtimes(wtMerged.Path, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	// 4. Orphan dirty worktree (aged -> must be skipped without Force).
	wtDirty, err := mgr.Create(ctx, repo, "swm-orphan-dirty", "w-dirty")
	if err != nil {
		t.Fatalf("Create dirty: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wtDirty.Path, "wip.txt"), []byte("dirty\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(wtDirty.Path, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	// 5. Orphan unmerged worktree (aged -> must be skipped without Force).
	wtUnmerged, err := mgr.Create(ctx, repo, "swm-orphan-unmerged", "w-unmerged")
	if err != nil {
		t.Fatalf("Create unmerged: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wtUnmerged.Path, "unmerged.txt"), []byte("unmerged\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, wtUnmerged.Path, "add", "unmerged.txt")
	runGitTest(t, wtUnmerged.Path, "commit", "-m", "unmerged commit")
	if err := os.Chtimes(wtUnmerged.Path, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	// 6. Recent clean orphan worktree (skipped when maxAge=1h).
	wtRecent, err := mgr.Create(ctx, repo, "swm-orphan-recent", "w-recent")
	if err != nil {
		t.Fatalf("Create recent: %v", err)
	}

	// 7. Nested parent + child clean orphans (multi-pass GC prunes child before parent).
	wtParent, err := mgr.Create(ctx, repo, "swm-orphan-parent", "w-parent")
	if err != nil {
		t.Fatalf("Create parent: %v", err)
	}
	wtChild, err := mgr.Create(ctx, wtParent.Path, "swm-orphan-child", "w-child")
	if err != nil {
		t.Fatalf("Create child: %v", err)
	}
	if err := os.Chtimes(wtParent.Path, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(wtChild.Path, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	// 8. Nested parent + dirty child orphans (child skipped dirty -> parent skipped has_children).
	wtParentBlocked, err := mgr.Create(ctx, repo, "swm-orphan-pblocked", "w-pblocked")
	if err != nil {
		t.Fatalf("Create parentBlocked: %v", err)
	}
	wtChildDirty, err := mgr.Create(ctx, wtParentBlocked.Path, "swm-orphan-cblocked", "w-cblocked")
	if err != nil {
		t.Fatalf("Create childDirty: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wtChildDirty.Path, "dirty.txt"), []byte("dirty child\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(wtParentBlocked.Path, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(wtChildDirty.Path, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	// 9. Stale metadata record whose directory was removed out-of-band.
	wtMissingDir, err := mgr.Create(ctx, repo, "swm-orphan-stale-meta", "w-missing")
	if err != nil {
		t.Fatalf("Create stale-meta: %v", err)
	}
	if err := os.RemoveAll(wtMissingDir.Path); err != nil {
		t.Fatal(err)
	}
	// Age metadata record by updating or setting maxAge=0 on second check; first check verifies Exists=false & Orphan=true.
	if err := os.Remove(filepath.Dir(wtMissingDir.Path)); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}

	// 10. Untracked worktree directory on disk under baseDir (created directly with git without metadata).
	untrackedPath := filepath.Join(baseDir, "swm-untracked", "w-raw")
	if err := os.MkdirAll(filepath.Dir(untrackedPath), 0o700); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, repo, "worktree", "add", "--detach", "--", untrackedPath, runGitTest(t, repo, "rev-parse", "HEAD"))
	if err := os.Chtimes(untrackedPath, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	// 11. Pre-existing aged empty swarm directory.
	emptySwarmDir := filepath.Join(baseDir, "swm-empty-orphan")
	if err := os.MkdirAll(emptySwarmDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(emptySwarmDir, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	// Verify ListWorktrees + concurrent -race safety.
	var listWG sync.WaitGroup
	for range 4 {
		listWG.Go(func() {
			list, lErr := mgr.ListWorktrees(ctx)
			if lErr != nil {
				t.Errorf("concurrent ListWorktrees failed: %v", lErr)
				return
			}
			if len(list) < 10 {
				t.Errorf("expected >=10 worktrees listed, got %d", len(list))
			}
		})
	}
	listWG.Wait()

	listed, err := mgr.ListWorktrees(ctx)
	if err != nil {
		t.Fatalf("ListWorktrees: %v", err)
	}
	byPath := make(map[string]WorktreeEntry, len(listed))
	for _, e := range listed {
		byPath[e.Info.Path] = e
	}
	if e := byPath[wtActive.Path]; !e.Exists || !e.Tracked || e.Dirty || !e.Merged || e.Orphan {
		t.Fatalf("unexpected active entry: %+v", e)
	}
	if e := byPath[wtMerged.Path]; !e.Exists || !e.Tracked || e.Dirty || !e.Merged {
		t.Fatalf("expected cherry-picked wtMerged Merged=true, got %+v", e)
	}
	if e := byPath[wtDirty.Path]; !e.Exists || !e.Dirty {
		t.Fatalf("expected wtDirty Dirty=true, got %+v", e)
	}
	if e := byPath[wtUnmerged.Path]; !e.Exists || e.Dirty || e.Merged {
		t.Fatalf("expected wtUnmerged Merged=false, got %+v", e)
	}
	if e := byPath[wtMissingDir.Path]; e.Exists || !e.Tracked || !e.Orphan {
		t.Fatalf("expected wtMissingDir Exists=false Orphan=true, got %+v", e)
	}
	if e := byPath[untrackedPath]; !e.Exists || e.Tracked || !e.Orphan || !e.Merged {
		t.Fatalf("expected untrackedPath Tracked=false Orphan=true Merged=true, got %+v", e)
	}

	activeIDs := map[string]bool{"swm-active": true}

	// DryRun predicts exact prunes/skips without modifying disk or metadata.
	dryRes, err := mgr.PruneOrphanWorktreesWithOptions(ctx, activeIDs, time.Hour, PruneOptions{DryRun: true})
	if err != nil {
		t.Fatalf("DryRun PruneOrphanWorktreesWithOptions: %v", err)
	}
	for _, wantPruned := range []string{wtClean.Path, wtMerged.Path, wtChild.Path, wtParent.Path, untrackedPath} {
		if !slices.Contains(dryRes.Pruned, wantPruned) {
			t.Fatalf("DryRun missing expected pruned %q: %+v", wantPruned, dryRes)
		}
		if _, statErr := os.Stat(wantPruned); statErr != nil {
			t.Fatalf("DryRun deleted %q on disk: %v", wantPruned, statErr)
		}
	}
	if !slices.Contains(dryRes.SkippedActive, wtActive.Path) {
		t.Fatalf("DryRun missing SkippedActive %q: %+v", wtActive.Path, dryRes)
	}
	if !slices.Contains(dryRes.SkippedRecent, wtRecent.Path) {
		t.Fatalf("DryRun missing SkippedRecent %q: %+v", wtRecent.Path, dryRes)
	}
	if !slices.Contains(dryRes.SkippedDirty, wtDirty.Path) || !slices.Contains(dryRes.SkippedDirty, wtChildDirty.Path) {
		t.Fatalf("DryRun missing SkippedDirty: %+v", dryRes)
	}
	if !slices.Contains(dryRes.SkippedUnmerged, wtUnmerged.Path) {
		t.Fatalf("DryRun missing SkippedUnmerged: %+v", dryRes)
	}
	if !slices.Contains(dryRes.SkippedHasChildren, wtParentBlocked.Path) {
		t.Fatalf("DryRun missing SkippedHasChildren: %+v", dryRes)
	}
	if !slices.Contains(dryRes.EmptyDirsRemoved, emptySwarmDir) {
		t.Fatalf("DryRun missing EmptyDirsRemoved %q: %+v", emptySwarmDir, dryRes)
	}

	// Real PruneOrphanWorktrees with maxAge=1h reaps aged clean/merged/untracked/parent-child & empty dir.
	res, err := mgr.PruneOrphanWorktrees(ctx, activeIDs, time.Hour)
	if err != nil {
		t.Fatalf("PruneOrphanWorktrees: %v", err)
	}
	for _, gone := range []string{wtClean.Path, wtMerged.Path, wtChild.Path, wtParent.Path, untrackedPath, emptySwarmDir} {
		if _, statErr := os.Stat(gone); !os.IsNotExist(statErr) {
			t.Fatalf("expected %q pruned, stat err=%v (res=%+v)", gone, statErr, res)
		}
	}
	if branchExists(ctx, repo, wtMerged.Branch) {
		t.Fatalf("expected pruned merged branch %q deleted", wtMerged.Branch)
	}
	for _, kept := range []string{wtActive.Path, wtDirty.Path, wtUnmerged.Path, wtRecent.Path, wtChildDirty.Path, wtParentBlocked.Path} {
		if _, statErr := os.Stat(kept); statErr != nil {
			t.Fatalf("expected protected/active/recent worktree %q preserved, err=%v", kept, statErr)
		}
	}

	// Prune with maxAge=0 reaps recent clean orphan & stale metadata record, while STILL protecting dirty/unmerged/active!
	resZeroAge, err := mgr.PruneOrphanWorktrees(ctx, activeIDs, 0)
	if err != nil {
		t.Fatalf("PruneOrphanWorktrees(maxAge=0): %v", err)
	}
	if !slices.Contains(resZeroAge.Pruned, wtRecent.Path) {
		t.Fatalf("expected wtRecent pruned at maxAge=0, got %+v", resZeroAge)
	}
	if !slices.Contains(resZeroAge.StaleMetaRemoved, wtMissingDir.Path) {
		t.Fatalf("expected stale metadata %q removed, got %+v", wtMissingDir.Path, resZeroAge)
	}
	for _, stillProtected := range []string{wtActive.Path, wtDirty.Path, wtUnmerged.Path, wtChildDirty.Path, wtParentBlocked.Path} {
		if _, statErr := os.Stat(stillProtected); statErr != nil {
			t.Fatalf("expected %q preserved at maxAge=0, err=%v", stillProtected, statErr)
		}
	}

	// Force=true reaps dirty/unmerged orphans while STILL skipping activeSwarmIDs!
	resForce, err := mgr.PruneOrphanWorktreesWithOptions(ctx, activeIDs, 0, PruneOptions{Force: true})
	if err != nil {
		t.Fatalf("PruneOrphanWorktreesWithOptions(Force=true): %v", err)
	}
	if !slices.Contains(resForce.SkippedActive, wtActive.Path) {
		t.Fatalf("Force prune must still skip active swarm %q: %+v", wtActive.Path, resForce)
	}
	if _, statErr := os.Stat(wtActive.Path); statErr != nil {
		t.Fatalf("active worktree %q was deleted on Force prune: %v", wtActive.Path, statErr)
	}
	for _, forceGone := range []string{wtDirty.Path, wtUnmerged.Path, wtChildDirty.Path, wtParentBlocked.Path} {
		if _, statErr := os.Stat(forceGone); !os.IsNotExist(statErr) {
			t.Fatalf("expected %q force-pruned, stat err=%v (res=%+v)", forceGone, statErr, resForce)
		}
	}
}
