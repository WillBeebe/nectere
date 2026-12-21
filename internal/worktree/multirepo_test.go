package worktree

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestMultiRepoDiscoveryDirtyAndScopedWorktree(t *testing.T) {
	ctx := context.Background()
	parent := t.TempDir()
	repoA := filepath.Join(parent, "alpha")
	repoB := filepath.Join(parent, "beta")
	initHygieneRepo(t, repoA)
	initHygieneRepo(t, repoB)
	if err := os.MkdirAll(filepath.Join(parent, "plaindir"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(parent, ".hidden"), 0o700); err != nil {
		t.Fatal(err)
	}

	if IsGitRepoDir(parent) {
		t.Fatalf("parent %q should not be detected as a git repo", parent)
	}
	if !IsGitRepoDir(repoA) {
		t.Fatalf("repoA %q should be detected as a git repo", repoA)
	}

	names, err := DiscoverChildGitRepos(parent)
	if err != nil {
		t.Fatalf("DiscoverChildGitRepos: %v", err)
	}
	if !slices.Equal(names, []string{"alpha", "beta"}) {
		t.Fatalf("DiscoverChildGitRepos = %v, want [alpha beta]", names)
	}
	if single, err := DiscoverChildGitRepos(repoA); err != nil || len(single) != 0 {
		t.Fatalf("DiscoverChildGitRepos on single repo = %v, %v; want nil, nil", single, err)
	}

	children, err := ChildRepoIdentities(ctx, parent)
	if err != nil {
		t.Fatalf("ChildRepoIdentities: %v", err)
	}
	if len(children) != 2 || children[0].Name != "alpha" || children[1].Name != "beta" ||
		children[0].Fingerprint == "" || children[1].Fingerprint == "" || children[0].CommonDir == children[1].CommonDir {
		t.Fatalf("unexpected ChildRepoIdentities: %+v", children)
	}
	compFP := CompositeRepoFingerprint(children)
	if len(compFP) != 64 {
		t.Fatalf("CompositeRepoFingerprint = %q, want 64-char hex", compFP)
	}

	if err := os.WriteFile(filepath.Join(repoA, "README.md"), []byte("dirty a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoB, "new_b.txt"), []byte("dirty b\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	dirty, unmerged, isMulti, perRepo, err := DirtyPathsOrChildren(ctx, parent)
	if err != nil {
		t.Fatalf("DirtyPathsOrChildren: %v", err)
	}
	if !isMulti || unmerged {
		t.Fatalf("isMulti=%v unmerged=%v", isMulti, unmerged)
	}
	if !slices.Equal(dirty, []string{"alpha/README.md", "beta/new_b.txt"}) {
		t.Fatalf("dirty = %v, want [alpha/README.md beta/new_b.txt]", dirty)
	}
	if perRepo["alpha"] != 1 || perRepo["beta"] != 1 {
		t.Fatalf("perRepo = %+v", perRepo)
	}

	// Cross-repo scoped_paths must fail clearly.
	if _, _, _, _, err := ResolveChildRepoForScopedPaths(parent, []string{"alpha/README.md", "beta/new_b.txt"}); err == nil || !strings.Contains(err.Error(), "multiple git repositories") {
		t.Fatalf("expected multi-repo span error, got %v", err)
	}

	// Scoped worktree targeting one child repo via parent dir must succeed and preserve disjoint dirty files.
	wtBase := filepath.Join(t.TempDir(), "wts")
	mgr := NewManager(wtBase)
	defer mgr.Close()

	if _, err := mgr.Create(ctx, parent, "swm-multi", "w-empty"); err == nil {
		t.Fatalf("expected unscoped Create on multi-repo parent to error")
	}

	info, err := mgr.CreateWithOptions(ctx, parent, "swm-multi", "w-beta", CreateOptions{
		ScopedPaths:        []string{"beta/sub/task.go"},
		AllowDisjointDirty: true,
	})
	if err != nil {
		t.Fatalf("CreateWithOptions on multi-repo parent: %v", err)
	}
	if cleanAbsPath(info.RepoRoot) != cleanAbsPath(repoB) {
		t.Fatalf("info.RepoRoot = %q, want %q", info.RepoRoot, repoB)
	}

	if err := os.WriteFile(filepath.Join(info.Path, "committed.go"), []byte("package beta\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runHygieneGit(t, info.Path, "add", "committed.go")
	runHygieneGit(t, info.Path, "commit", "-m", "add committed.go")

	merged, err := mgr.MergeChildWithOptions(ctx, info.RepoRoot, info, MergeOptions{AllowDisjointDirty: true})
	if err != nil {
		t.Fatalf("MergeChildWithOptions: %v", err)
	}
	if merged.MergedCommit == "" {
		t.Fatalf("expected MergedCommit populated: %+v", merged)
	}
}
