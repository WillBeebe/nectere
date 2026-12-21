package worktree

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func runHygieneGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command(resolvedGitBin(), args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
		"GIT_TERMINAL_PROMPT=0",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, out)
	}
	return string(out)
}

func initHygieneRepo(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("mkdir repo: %v", err)
	}
	runHygieneGit(t, dir, "init", "-b", "main")
	runHygieneGit(t, dir, "config", "core.fsync", "none")
	runHygieneGit(t, dir, "config", "gc.auto", "0")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("hello\n"), 0o600); err != nil {
		t.Fatalf("write README: %v", err)
	}
	runHygieneGit(t, dir, "add", "README.md")
	runHygieneGit(t, dir, "commit", "-m", "init")
}

func agePath(t *testing.T, p string, age time.Duration) {
	t.Helper()
	ts := time.Now().Add(-age)
	if err := os.Chtimes(p, ts, ts); err != nil {
		t.Fatalf("chtimes %s: %v", p, err)
	}
}

func TestAuditHygiene_ClassifiesManagedUnmanagedAndAutoPrune(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	// Include spaces in repo and unmanaged worktree paths.
	repo := filepath.Join(root, "repo with spaces")
	initHygieneRepo(t, repo)
	wtBase := filepath.Join(root, "managed wts")
	mgr := NewManager(wtBase)
	defer mgr.Close()

	// Managed worktrees:
	// 1. clean old orphan -> ManagedClean, pruned on AutoPruneClean.
	mClean, err := mgr.Create(ctx, repo, "swm-old-clean", "w1")
	if err != nil {
		t.Fatalf("create mClean: %v", err)
	}
	agePath(t, mClean.Path, 2*time.Hour)

	// 2. clean recent orphan -> SkippedRecent, preserved.
	mRecent, err := mgr.Create(ctx, repo, "swm-recent", "w1")
	if err != nil {
		t.Fatalf("create mRecent: %v", err)
	}

	// 3. active swarm -> SkippedActive, preserved.
	mActive, err := mgr.Create(ctx, repo, "swm-active", "w1")
	if err != nil {
		t.Fatalf("create mActive: %v", err)
	}
	agePath(t, mActive.Path, 2*time.Hour)

	// 4. locked managed orphan -> SkippedLocked, preserved.
	mLocked, err := mgr.Create(ctx, repo, "swm-locked", "w1")
	if err != nil {
		t.Fatalf("create mLocked: %v", err)
	}
	runHygieneGit(t, repo, "worktree", "lock", mLocked.Path)
	agePath(t, mLocked.Path, 2*time.Hour)

	// 5. dirty old managed orphan -> SkippedDirty + Dirty, preserved.
	mDirty, err := mgr.Create(ctx, repo, "swm-dirty", "w1")
	if err != nil {
		t.Fatalf("create mDirty: %v", err)
	}
	if err := os.WriteFile(filepath.Join(mDirty.Path, "dirty.txt"), []byte("wip"), 0o600); err != nil {
		t.Fatalf("write dirty: %v", err)
	}
	agePath(t, mDirty.Path, 2*time.Hour)

	// 6. unmerged old managed orphan -> SkippedUnmerged + Unmerged, preserved.
	mUnmerged, err := mgr.Create(ctx, repo, "swm-unmerged", "w1")
	if err != nil {
		t.Fatalf("create mUnmerged: %v", err)
	}
	if err := os.WriteFile(filepath.Join(mUnmerged.Path, "feat.txt"), []byte("feat"), 0o600); err != nil {
		t.Fatalf("write feat: %v", err)
	}
	runHygieneGit(t, mUnmerged.Path, "add", "feat.txt")
	runHygieneGit(t, mUnmerged.Path, "commit", "-m", "unmerged commit")
	agePath(t, mUnmerged.Path, 2*time.Hour)

	// Unmanaged linked worktrees:
	// 7. clean merged old with spaces -> UnmanagedClean, preserved even on AutoPruneClean.
	uClean := filepath.Join(root, "unmanaged clean wt")
	runHygieneGit(t, repo, "worktree", "add", "-b", "u-clean", uClean, "HEAD")
	agePath(t, uClean, 2*time.Hour)

	// 8. dirty old unmanaged -> SkippedDirty + Dirty.
	uDirty := filepath.Join(root, "unmanaged dirty wt")
	runHygieneGit(t, repo, "worktree", "add", "-b", "u-dirty", uDirty, "HEAD")
	if err := os.WriteFile(filepath.Join(uDirty, "mod.txt"), []byte("x"), 0o600); err != nil {
		t.Fatalf("write uDirty: %v", err)
	}
	agePath(t, uDirty, 2*time.Hour)

	// 9. unmerged old unmanaged -> SkippedUnmerged + Unmerged.
	uUnmerged := filepath.Join(root, "unmanaged unmerged wt")
	runHygieneGit(t, repo, "worktree", "add", "-b", "u-unmerged", uUnmerged, "HEAD")
	if err := os.WriteFile(filepath.Join(uUnmerged, "u.txt"), []byte("u"), 0o600); err != nil {
		t.Fatalf("write uUnmerged: %v", err)
	}
	runHygieneGit(t, uUnmerged, "add", "u.txt")
	runHygieneGit(t, uUnmerged, "commit", "-m", "u commit")
	agePath(t, uUnmerged, 2*time.Hour)

	// 10. prunable missing unmanaged -> PrunableMeta, admin entry removed on AutoPruneClean.
	uPrunable := filepath.Join(root, "unmanaged prunable wt")
	runHygieneGit(t, repo, "worktree", "add", "-b", "u-prunable", uPrunable, "HEAD")
	if err := os.RemoveAll(uPrunable); err != nil {
		t.Fatalf("remove uPrunable: %v", err)
	}

	// 11. locked unmanaged -> SkippedLocked, preserved.
	uLocked := filepath.Join(root, "unmanaged locked wt")
	runHygieneGit(t, repo, "worktree", "add", "-b", "u-locked", uLocked, "HEAD")
	runHygieneGit(t, repo, "worktree", "lock", uLocked)
	agePath(t, uLocked, 2*time.Hour)

	// 12. active path unmanaged -> SkippedActive, preserved.
	uActive := filepath.Join(root, "unmanaged active wt")
	runHygieneGit(t, repo, "worktree", "add", "-b", "u-active", uActive, "HEAD")
	agePath(t, uActive, 2*time.Hour)

	// 13. recent unmanaged -> SkippedRecent, preserved.
	uRecent := filepath.Join(root, "unmanaged recent wt")
	runHygieneGit(t, repo, "worktree", "add", "-b", "u-recent", uRecent, "HEAD")

	// 14. symlinked unmanaged -> SkippedSymlink, preserved.
	uSym := filepath.Join(root, "unmanaged sym wt")
	uSymTarget := filepath.Join(root, "unmanaged sym target")
	runHygieneGit(t, repo, "worktree", "add", "-b", "u-sym", uSym, "HEAD")
	if err := os.Rename(uSym, uSymTarget); err != nil {
		t.Fatalf("rename uSym: %v", err)
	}
	if err := os.Symlink(uSymTarget, uSym); err != nil {
		t.Fatalf("symlink uSym: %v", err)
	}

	// 15. repo with symlinked .git -> SkippedSymlink.
	symRepo := filepath.Join(root, "sym dotgit repo")
	if err := os.MkdirAll(symRepo, 0o700); err != nil {
		t.Fatalf("mkdir symRepo: %v", err)
	}
	if err := os.Symlink(filepath.Join(repo, ".git"), filepath.Join(symRepo, ".git")); err != nil {
		t.Fatalf("symlink .git: %v", err)
	}

	// 16. partial clone repo with clean old unmanaged worktree -> SkippedPartialClone.
	pcRepo := filepath.Join(root, "partial repo")
	initHygieneRepo(t, pcRepo)
	runHygieneGit(t, pcRepo, "config", "remote.origin.promisor", "true")
	pcWT := filepath.Join(root, "partial wt")
	runHygieneGit(t, pcRepo, "worktree", "add", "-b", "pc-wt", pcWT, "HEAD")
	agePath(t, pcWT, 2*time.Hour)

	opts := HygieneOptions{
		CleanMaxAge:  10 * time.Minute,
		DirtyMaxAge:  time.Hour,
		RepoRoots:    []string{repo, repo, symRepo, pcRepo, filepath.Join(root, "missing")},
		ActiveSwarms: map[string]bool{"swm-active": true},
		ActivePaths:  map[string]bool{uActive: true},
	}

	rep, err := AuditHygiene(ctx, mgr, opts)
	if err != nil {
		t.Fatalf("AuditHygiene dry: %v", err)
	}
	if rep.BudgetExhausted {
		t.Fatalf("unexpected BudgetExhausted")
	}
	repoKey := activeconv.NormalizeWorkspaceKey(filepath.Join(cleanAbsPath(repo), ".git"))
	sum := rep.Repos[repoKey]
	if sum == nil {
		t.Fatalf("missing repo summary for %q; repos=%+v", repoKey, rep.Repos)
	}
	if sum.ManagedClean != 1 || sum.UnmanagedClean != 1 || sum.PrunableMeta != 1 ||
		sum.Dirty != 2 || sum.Unmerged != 2 || sum.StaleMeta != 0 {
		t.Fatalf("unexpected summary: %+v", *sum)
	}
	if rep.SkippedActive != 2 || rep.SkippedLocked != 2 || rep.SkippedRecent != 2 ||
		rep.SkippedDirty != 2 || rep.SkippedUnmerged != 2 || rep.SkippedPartialClone != 1 ||
		rep.SkippedSymlink != 2 {
		t.Fatalf("unexpected report skips: %+v", *rep)
	}
	if len(sum.Fingerprint) != 24 {
		t.Fatalf("expected 24-char fingerprint, got %q", sum.Fingerprint)
	}
	// Deterministic fingerprint on repeat run.
	rep2, err := AuditHygiene(ctx, mgr, opts)
	if err != nil {
		t.Fatalf("AuditHygiene repeat: %v", err)
	}
	if rep2.Repos[repoKey].Fingerprint != sum.Fingerprint {
		t.Fatalf("fingerprint not deterministic: %q vs %q", rep2.Repos[repoKey].Fingerprint, sum.Fingerprint)
	}
	// Shadow run must NOT delete anything.
	if !pathExists(mClean.Path) {
		t.Fatalf("shadow mode must not delete mClean")
	}

	// AutoPruneClean run.
	opts.AutoPruneClean = true
	prunedRep, err := AuditHygiene(ctx, mgr, opts)
	if err != nil {
		t.Fatalf("AuditHygiene auto: %v", err)
	}
	if prunedRep.PrunedManaged != 1 || prunedRep.PrunedAdminMeta != 1 {
		t.Fatalf("unexpected prune counts: %+v", *prunedRep)
	}
	pSum := prunedRep.Repos[repoKey]
	if pSum.ManagedClean != 0 || pSum.PrunableMeta != 0 || pSum.UnmanagedClean != 1 || pSum.Dirty != 2 || pSum.Unmerged != 2 {
		t.Fatalf("unexpected post-prune summary: %+v", *pSum)
	}
	if pSum.Fingerprint == sum.Fingerprint || len(pSum.Fingerprint) != 24 {
		t.Fatalf("expected updated fingerprint after prune: before=%q after=%q", sum.Fingerprint, pSum.Fingerprint)
	}
	if pathExists(mClean.Path) {
		t.Fatalf("mClean should have been pruned")
	}
	for name, keepPath := range map[string]string{
		"mRecent":   mRecent.Path,
		"mActive":   mActive.Path,
		"mLocked":   mLocked.Path,
		"mDirty":    mDirty.Path,
		"mUnmerged": mUnmerged.Path,
		"uClean":    uClean,
		"uDirty":    uDirty,
		"uUnmerged": uUnmerged,
		"uLocked":   uLocked,
		"uActive":   uActive,
		"uRecent":   uRecent,
		"uSym":      uSymTarget,
		"pcWT":      pcWT,
	} {
		if !pathExists(keepPath) {
			t.Fatalf("AutoPruneClean must preserve %s (%s)", name, keepPath)
		}
	}
	// Subsequent audit sees 0 prunable admin metadata left.
	opts.AutoPruneClean = false
	afterRep, err := AuditHygiene(ctx, mgr, opts)
	if err != nil {
		t.Fatalf("AuditHygiene after: %v", err)
	}
	if afterRep.PrunableMeta != 0 || afterRep.ManagedClean != 0 {
		t.Fatalf("expected 0 prunable/managed_clean after auto-prune: %+v", *afterRep)
	}
}

func TestAuditHygiene_StaleMetaAndDirtyAgeGateAndBudget(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	repo := filepath.Join(root, "repo")
	initHygieneRepo(t, repo)
	wtBase := filepath.Join(root, "wts")
	mgr := NewManager(wtBase)
	defer mgr.Close()

	// Managed dirty worktree aged 20m: skipped as dirty, NOT yet counted in advisory Dirty (DirtyMaxAge=1h).
	mDirty, err := mgr.Create(ctx, repo, "swm-young-dirty", "w1")
	if err != nil {
		t.Fatalf("create mDirty: %v", err)
	}
	if err := os.WriteFile(filepath.Join(mDirty.Path, "x"), []byte("1"), 0o600); err != nil {
		t.Fatalf("write dirty: %v", err)
	}
	agePath(t, mDirty.Path, 20*time.Minute)

	// Stale meta: remove dir directly, keep metadata.
	mStale, err := mgr.Create(ctx, repo, "swm-stale", "w1")
	if err != nil {
		t.Fatalf("create mStale: %v", err)
	}
	if err := os.RemoveAll(mStale.Path); err != nil {
		t.Fatalf("rm mStale: %v", err)
	}

	rep, err := AuditHygiene(ctx, mgr, HygieneOptions{
		CleanMaxAge: time.Millisecond,
		DirtyMaxAge: time.Hour,
		RepoRoots:   []string{repo},
		Now:         time.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("AuditHygiene: %v", err)
	}
	if rep.SkippedDirty != 1 || rep.Dirty != 0 || rep.StaleMeta != 1 || rep.PrunableMeta != 0 {
		t.Fatalf("unexpected counts: %+v", *rep)
	}

	// Pre-canceled context sets BudgetExhausted cleanly without error.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	cRep, err := AuditHygiene(canceledCtx, nil, HygieneOptions{RepoRoots: []string{repo}})
	if err != nil || !cRep.BudgetExhausted {
		t.Fatalf("expected BudgetExhausted=true err=nil, got rep=%+v err=%v", cRep, err)
	}
}
