package comlinkbridge

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestMultiRepoParentCodeSyncResolution(t *testing.T) {
	ctx := context.Background()
	parent := t.TempDir()
	initChild := func(name, content string) (string, string) {
		dir := filepath.Join(parent, name)
		must(t, os.MkdirAll(dir, 0o755))
		runRemoteCodingGit(t, parent, "init", "-b", "main", dir)
		runRemoteCodingGit(t, dir, "config", "user.name", "Test")
		runRemoteCodingGit(t, dir, "config", "user.email", "test@example.com")
		writeFileAndMkdir(t, filepath.Join(dir, "pkg", name+".go"), []byte(content), 0o644)
		runRemoteCodingGit(t, dir, "add", ".")
		runRemoteCodingGit(t, dir, "commit", "-m", "init "+name)
		fp, err := ComputeRepoFingerprint(ctx, dir)
		must(t, err)
		return dir, fp
	}
	alphaDir, alphaFP := initChild("alpha", "package pkg\nfunc A() {}\n")
	betaDir, betaFP := initChild("beta", "package pkg\nfunc B() {}\n")
	_, _ = initChild("gamma", "package pkg\nfunc G() {}\n")
	outsideDir := filepath.Join(t.TempDir(), "outside")
	must(t, os.MkdirAll(outsideDir, 0o755))
	runRemoteCodingGit(t, outsideDir, "init", "-b", "main")
	runRemoteCodingGit(t, outsideDir, "config", "user.name", "Test")
	runRemoteCodingGit(t, outsideDir, "config", "user.email", "test@example.com")
	writeFileAndMkdir(t, filepath.Join(outsideDir, "x.go"), []byte("package x\n"), 0o644)
	runRemoteCodingGit(t, outsideDir, "add", ".")
	runRemoteCodingGit(t, outsideDir, "commit", "-m", "init outside")
	must(t, os.Symlink(outsideDir, filepath.Join(parent, "sym")))

	wsURIs := []string{"file://" + parent}

	// Empty paths over a non-git parent do not sweep all child repositories.
	none, err := resolveTaskLocalGitReposFromURIs(ctx, wsURIs, nil, nil)
	must(t, err)
	if len(none) != 0 {
		t.Fatalf("expected 0 repos without paths, got %+v", none)
	}

	// OwnedPaths and ReadPaths select only referenced non-symlink child repos and strip prefixes.
	repos, err := resolveTaskLocalGitReposFromURIs(
		ctx,
		wsURIs,
		[]string{"alpha/pkg/alpha.go", "alpha/pkg/new.go", "sym/x.go", "../escape.go"},
		[]string{"beta/pkg/beta.go"},
	)
	must(t, err)
	if len(repos) != 2 {
		t.Fatalf("expected 2 repos (alpha, beta), got %+v", repos)
	}
	if repos[0].dir != alphaDir || repos[0].fp != alphaFP || !repos[0].fromMultiRepoParent ||
		!slices.Equal(repos[0].scopedPaths, []string{"pkg/alpha.go", "pkg/new.go"}) {
		t.Fatalf("unexpected alpha repo: %+v", repos[0])
	}
	if repos[1].dir != betaDir || repos[1].fp != betaFP || !repos[1].fromMultiRepoParent || len(repos[1].scopedPaths) != 0 {
		t.Fatalf("unexpected beta repo: %+v", repos[1])
	}

	// Reverse-sync fingerprint matching resolves child repos under a non-git parent URI.
	gotDir, gotFP := resolveLocalGitRepoFromURIsMatchingFP(ctx, wsURIs, betaFP)
	if gotDir != betaDir || gotFP != betaFP {
		t.Fatalf("resolveLocalGitRepoFromURIsMatchingFP(beta) = (%q, %q), want (%q, %q)", gotDir, gotFP, betaDir, betaFP)
	}
	if emptyDir, _ := resolveLocalGitRepoFromURIsMatchingFP(ctx, wsURIs, ""); emptyDir != "" {
		t.Fatalf("empty wantFP over non-git parent must not pick an arbitrary child, got %q", emptyDir)
	}
	if missDir, _ := resolveLocalGitRepoFromURIsMatchingFP(ctx, wsURIs, "deadbeef"); missDir != "" {
		t.Fatalf("unknown wantFP must return empty, got %q", missDir)
	}
}
