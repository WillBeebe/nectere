package worktree

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
)

func initOverlayTestRepo(t *testing.T) (repoDir, headSHA string) {
	t.Helper()
	repoDir = t.TempDir()
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repoDir}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}
	runGit("init", "-b", "main")
	runGit("config", "user.name", "Overlay Test")
	runGit("config", "user.email", "overlay@example.com")
	if err := os.MkdirAll(filepath.Join(repoDir, "pkg"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("base-readme\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "pkg", "main.go"), []byte("package pkg\n\nfunc Value() int { return 42 }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "run.sh"), []byte("#!/bin/sh\necho ok\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	runGit("add", ".")
	runGit("commit", "-m", "initial base")
	headSHA = runGit("rev-parse", "HEAD")
	return repoDir, headSHA
}

func TestOverlayOptionPathValidationAndBackendNormalization(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want string
	}{
		{"", BackendAuto},
		{"auto", BackendAuto},
		{"overlay", BackendOverlay},
		{"fuse-overlayfs", BackendOverlay},
		{"FUSE_OVERLAYFS", BackendOverlay},
		{"worktree", BackendWorktree},
		{"git-worktree", BackendWorktree},
		{"unknown", BackendAuto},
	} {
		if got := NormalizeBackendMode(tc.raw); got != tc.want {
			t.Fatalf("NormalizeBackendMode(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}

	for _, bad := range []string{"", "/tmp/a,b", "/tmp/a:b", "/tmp/a\nb", "/tmp/a\x00b"} {
		if _, err := validateOverlayOptionPath(bad); err == nil {
			t.Fatalf("validateOverlayOptionPath(%q) unexpectedly succeeded", bad)
		}
	}
	good, err := validateOverlayOptionPath("/tmp/nectere-ok/slot-1/merged")
	if err != nil || good != "/tmp/nectere-ok/slot-1/merged" {
		t.Fatalf("validateOverlayOptionPath(good) = (%q, %v)", good, err)
	}
}

func TestOverlayProbeFallbackWhenBinaryMissing(t *testing.T) {
	ResetOverlayProbeCache()
	t.Cleanup(ResetOverlayProbeCache)

	t.Setenv(EnvFuseOverlayFSBin, "/nonexistent/fuse-overlayfs-missing")
	res := ProbeOverlaySupport(context.Background())
	if res.Supported {
		t.Fatalf("expected Supported=false when %s points to missing binary, got %+v", EnvFuseOverlayFSBin, res)
	}
	if res.Reason == "" {
		t.Fatalf("expected diagnostic Reason on probe failure")
	}
}

func TestOverlayBaseCache_SingleFlightAndLRUEviction(t *testing.T) {
	repoDir, sha1 := initOverlayTestRepo(t)
	// Create two additional commits to exercise LRU eviction with maxBasesPerRepo=2.
	commitMore := func(file, body string) string {
		if err := os.WriteFile(filepath.Join(repoDir, file), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		for _, args := range [][]string{{"add", file}, {"commit", "-m", "add " + file}} {
			cmd := exec.Command("git", append([]string{"-C", repoDir}, args...)...)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("git %v: %v\n%s", args, err, string(out))
			}
		}
		out, err := exec.Command("git", "-C", repoDir, "rev-parse", "HEAD").Output()
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(string(out))
	}
	sha2 := commitMore("f2.txt", "two\n")
	sha3 := commitMore("f3.txt", "three\n")

	t.Setenv(EnvOverlayBaseCacheMaxBases, "2")
	cache := NewOverlayBaseCache(filepath.Join(t.TempDir(), "bases"))

	// 32 concurrent EnsureBase calls for sha1 MUST coalesce to exactly 1 miss + 31 hits.
	const workers = 32
	var wg sync.WaitGroup
	dirs := make([]string, workers)
	rels := make([]func(), workers)
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			d, rel, err := cache.EnsureBase(context.Background(), repoDir, "fp-test", sha1, UntrustedGitFlags, false)
			dirs[idx], rels[idx], errs[idx] = d, rel, err
		}(i)
	}
	wg.Wait()

	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d EnsureBase error: %v", i, errs[i])
		}
		if dirs[i] != dirs[0] {
			t.Fatalf("worker %d got dir %q, want %q", i, dirs[i], dirs[0])
		}
	}
	// Verify no .git directory leaked into immutable base and exec bit preserved.
	if _, err := os.Stat(filepath.Join(dirs[0], ".git")); err == nil {
		t.Fatalf("immutable base lowerdir must not contain .git")
	}
	if st, err := os.Stat(filepath.Join(dirs[0], "run.sh")); err != nil || st.Mode().Perm()&0o111 == 0 {
		t.Fatalf("expected run.sh executable bit preserved, st=%v err=%v", st, err)
	}
	stats := cache.Stats()
	if stats.Misses != 1 || stats.Hits != workers-1 || stats.ActiveRefs != workers {
		t.Fatalf("unexpected single-flight stats: %+v", stats)
	}
	for _, rel := range rels {
		rel()
	}

	// Materialize sha2 and sha3 -> maxBases=2 evicts oldest unreferenced sha1.
	_, rel2, err := cache.EnsureBase(context.Background(), repoDir, "fp-test", sha2, UntrustedGitFlags, false)
	if err != nil {
		t.Fatalf("EnsureBase(sha2): %v", err)
	}
	rel2()
	_, rel3, err := cache.EnsureBase(context.Background(), repoDir, "fp-test", sha3, UntrustedGitFlags, false)
	if err != nil {
		t.Fatalf("EnsureBase(sha3): %v", err)
	}
	rel3()
	if _, err := os.Stat(dirs[0]); !os.IsNotExist(err) {
		t.Fatalf("expected LRU-evicted base %s to be deleted, stat err=%v", dirs[0], err)
	}
	cache.DrainUnused()
	if st := cache.Stats(); st.CachedBases != 0 || st.ActiveRefs != 0 {
		t.Fatalf("DrainUnused left entries: %+v", st)
	}
}

func TestOverlayWorktreeRegistrationSurvivesPruneDuringMount(t *testing.T) {
	ctx := context.Background()
	repoDir, sha := initOverlayTestRepo(t)
	runGitTest(t, repoDir, "config", "worktree.useRelativePaths", "true")
	root := t.TempDir()
	peer := filepath.Join(root, "existing")
	runGitTest(t, repoDir, "worktree", "add", "--detach", peer, sha)
	peerPointer := filepath.Join(peer, ".git")
	peerBefore, err := os.ReadFile(peerPointer)
	if err != nil {
		t.Fatal(err)
	}
	first := ProvisionOverlayWorktreeRequest{
		BaseRepoDir: repoDir,
		RepoFP:      "registration",
		CommitSHA:   sha,
		BaseCache:   NewOverlayBaseCache(filepath.Join(root, "bases")),
		SlotDir:     filepath.Join(root, "slots", "first"),
		MergedDir:   filepath.Join(root, "workspaces", "first", "nested", "repo"),
	}
	second := first
	second.SlotDir = filepath.Join(root, "slots", "second")
	second.MergedDir = filepath.Join(root, "workspaces", "second", "repo")

	// Expose the upper .git file at the mountpoint so this Git regression
	// test also runs on hosts without FUSE. The live test exercises the mount.
	exposeUpper := func(_ context.Context, spec OverlayMountSpec) error {
		return os.Link(filepath.Join(spec.UpperDir, ".git"), filepath.Join(spec.MergedDir, ".git"))
	}
	a, err := provisionOverlayGitWorktree(ctx, first, func(ctx context.Context, spec OverlayMountSpec) error {
		entries, err := os.ReadDir(spec.MergedDir)
		if err != nil || len(entries) != 0 {
			t.Fatalf("mountpoint before mount: %v (%v)", entries, err)
		}
		runGitTest(t, repoDir, "worktree", "prune", "--expire", "now")
		b, err := provisionOverlayGitWorktree(ctx, second, exposeUpper)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(b.ReleaseBase)
		if err := os.WriteFile(filepath.Join(b.MergedDir, "second.txt"), []byte("second"), 0o600); err != nil {
			t.Fatal(err)
		}
		runGitTest(t, b.MergedDir, "add", "--", "second.txt")
		return exposeUpper(ctx, spec)
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.ReleaseBase)
	if got := runGitTest(t, first.MergedDir, "diff", "--cached", "--name-only"); got != "" {
		t.Fatalf("first worktree inherited staged changes: %q", got)
	}
	if got := runGitTest(t, second.MergedDir, "diff", "--cached", "--name-only"); got != "second.txt" {
		t.Fatalf("second worktree lost staged changes: %q", got)
	}
	registered := runGitTest(t, repoDir, "worktree", "list", "--porcelain")
	for _, dir := range []string{first.MergedDir, second.MergedDir} {
		path, err := filepath.EvalSymlinks(dir)
		if err != nil || !strings.Contains(registered, "worktree "+path+"\n") {
			t.Fatalf("mounted worktree %q missing from registrations:\n%s (%v)", dir, registered, err)
		}
	}
	if after, err := os.ReadFile(peerPointer); err != nil || string(after) != string(peerBefore) {
		t.Fatalf("unrelated worktree pointer changed from %q to %q (%v)", peerBefore, after, err)
	}
}

func TestOverlayProvisionCoWIsolationGitCommitAndSweep(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("live fuse-overlayfs test requires Linux")
	}
	ResetOverlayProbeCache()
	probe := ProbeOverlaySupport(context.Background())
	if !probe.Supported {
		t.Skipf("fuse-overlayfs unavailable in this environment: %s", probe.Reason)
	}

	repoDir, baseSHA := initOverlayTestRepo(t)
	tmpRoot := t.TempDir()
	t.Cleanup(func() {
		_, _ = SweepOrphanOverlays(context.Background(), []string{tmpRoot}, nil)
	})
	cache := NewOverlayBaseCache(filepath.Join(tmpRoot, "bases"))
	var repoMu sync.Mutex
	lockRepo := func(_ context.Context) (func(), error) {
		repoMu.Lock()
		return repoMu.Unlock, nil
	}

	// Provision 16 concurrent CoW overlay workers sharing 1 immutable lowerdir.
	const nWorkers = 16
	results := make([]*OverlayWorktreeResult, nWorkers)
	commitSHAs := make([]string, nWorkers)
	var wg sync.WaitGroup
	errCh := make(chan error, nWorkers)

	for i := 0; i < nWorkers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			slotDir := filepath.Join(tmpRoot, "slots", fmt.Sprintf("w-%02d", idx))
			res, err := ProvisionOverlayGitWorktree(context.Background(), ProvisionOverlayWorktreeRequest{
				BaseRepoDir:      repoDir,
				RepoFP:           "fp-live",
				CommitSHA:        baseSHA,
				SlotDir:          slotDir,
				GitFlags:         UntrustedGitFlags,
				AllowSymlinks:    false,
				LockCommonGitDir: lockRepo,
				BaseCache:        cache,
			})
			if err != nil {
				errCh <- fmt.Errorf("worker %d provision: %w", idx, err)
				return
			}
			results[idx] = res

			// Verify unmodified base file readable, edit worker-specific file, and delete README.md (whiteout).
			baseReadme, err := os.ReadFile(filepath.Join(res.MergedDir, "README.md"))
			if err != nil || string(baseReadme) != "base-readme\n" {
				errCh <- fmt.Errorf("worker %d read base README: %q (%v)", idx, string(baseReadme), err)
				return
			}
			if idx == 0 {
				// Whiteout test: delete README.md in worker 0 only!
				if err := os.Remove(filepath.Join(res.MergedDir, "README.md")); err != nil {
					errCh <- fmt.Errorf("worker 0 remove README: %w", err)
					return
				}
			}
			newFile := filepath.Join(res.MergedDir, "pkg", fmt.Sprintf("worker_%02d.go", idx))
			content := fmt.Sprintf("package pkg\n\nfunc Worker%02d() int { return %d }\n", idx, idx)
			if err := os.WriteFile(newFile, []byte(content), 0o644); err != nil {
				errCh <- fmt.Errorf("worker %d write: %w", idx, err)
				return
			}

			// Commit inside the overlay worktree -> object lands in shared commonGitDir/objects!
			for _, args := range [][]string{
				{"-C", res.MergedDir, "add", "-A"},
				{"-C", res.MergedDir, "-c", "user.name=W", "-c", "user.email=w@example.com", "commit", "-m", fmt.Sprintf("worker %d", idx)},
			} {
				cmd := exec.Command("git", args...)
				if out, err := cmd.CombinedOutput(); err != nil {
					errCh <- fmt.Errorf("worker %d git %v: %v\n%s", idx, args, err, string(out))
					return
				}
			}
			out, err := exec.Command("git", "-C", res.MergedDir, "rev-parse", "HEAD").Output()
			if err != nil {
				errCh <- fmt.Errorf("worker %d rev-parse: %w", idx, err)
				return
			}
			commitSHAs[idx] = strings.TrimSpace(string(out))
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
	if t.Failed() {
		t.FailNow()
	}

	// All 16 workers shared 1 single-flight base checkout!
	if st := cache.Stats(); st.Misses != 1 || st.Hits != nWorkers-1 || st.ActiveRefs != nWorkers {
		t.Fatalf("expected 1 miss + %d hits + %d active refs, got %+v", nWorkers-1, nWorkers, st)
	}
	// Worker 0's whiteout MUST NOT affect worker 1 or the shared lowerdir.
	if _, err := os.Stat(filepath.Join(results[0].LowerDir, "README.md")); err != nil {
		t.Fatalf("worker 0 whiteout mutated shared lowerdir: %v", err)
	}
	if _, err := os.Stat(filepath.Join(results[1].MergedDir, "README.md")); err != nil {
		t.Fatalf("worker 0 whiteout leaked into worker 1: %v", err)
	}
	// All 16 worker commits MUST be directly visible in baseRepoDir's shared object DB!
	for i, sha := range commitSHAs {
		if sha == "" || sha == baseSHA {
			t.Fatalf("worker %d did not advance commit SHA: %q", i, sha)
		}
		if out, err := exec.Command("git", "-C", repoDir, "cat-file", "-t", sha).CombinedOutput(); err != nil || strings.TrimSpace(string(out)) != "commit" {
			t.Fatalf("worker %d commit %s missing from baseRepoDir object DB: %q (%v)", i, sha, string(out), err)
		}
		want := fmt.Sprintf("pkg/worker_%02d.go", i)
		if i == 0 {
			want = "README.md\n" + want
		}
		if got := runGitTest(t, repoDir, "diff", "--name-only", baseSHA, sha); got != want {
			t.Fatalf("worker %d committed paths %q, want %q", i, got, want)
		}
	}

	// Verify SweepOrphanOverlays keeps worker 0 when marked active and reaps worker 1..15!
	keep := map[string]bool{results[0].MergedDir: true}
	sweepRes, err := SweepOrphanOverlays(context.Background(), []string{filepath.Join(tmpRoot, "slots")}, keep)
	if err != nil {
		t.Fatalf("SweepOrphanOverlays: %v", err)
	}
	if len(sweepRes.SkippedActive) != 1 || len(sweepRes.Unmounted) != nWorkers-1 || len(sweepRes.Errors) != 0 {
		t.Fatalf("unexpected SweepOrphanOverlays result: %+v", sweepRes)
	}
	for i := 1; i < nWorkers; i++ {
		if results[i].ReleaseBase != nil {
			results[i].ReleaseBase()
		}
	}

	// Clean teardown for worker 0 -> verify ZERO mounts remain under tmpRoot!
	if err := TeardownOverlayGitWorktree(context.Background(), TeardownOverlayWorktreeRequest{
		BaseRepoDir:      repoDir,
		SlotDir:          results[0].SlotDir,
		MergedDir:        results[0].MergedDir,
		GitFlags:         UntrustedGitFlags,
		LockCommonGitDir: lockRepo,
		ReleaseBase:      results[0].ReleaseBase,
	}); err != nil {
		t.Fatalf("TeardownOverlayGitWorktree(w0): %v", err)
	}
	remaining, err := ListMountedOverlays([]string{tmpRoot})
	if err != nil || len(remaining) != 0 {
		t.Fatalf("expected 0 leaked mounts after teardown, got %+v (err=%v)", remaining, err)
	}
}

func TestTeardownOverlayGitWorktree_DamagedAndAlreadyUnmounted(t *testing.T) {
	ctx := context.Background()
	t.Setenv(EnvFuseOverlayFSBin, "/nonexistent/fuse-overlayfs")
	t.Setenv(EnvFusermountBin, "/nonexistent/fusermount3")
	ResetOverlayProbeCache()
	t.Cleanup(ResetOverlayProbeCache)

	repoDir := t.TempDir()
	runGitTest(t, repoDir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("hi\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitTest(t, repoDir, "add", "-A")
	runGitTest(t, repoDir, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "init")

	slotDir := filepath.Join(t.TempDir(), "slots", "damaged-slot")
	mergedDir := filepath.Join(slotDir, "merged")
	upperDir := filepath.Join(slotDir, "upper")
	if err := os.MkdirAll(mergedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(upperDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mergedDir, "stray.txt"), []byte("no git\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := WriteOverlaySidecar(slotDir, OverlaySidecarMeta{
		Backend:     BackendOverlay,
		SlotDir:     slotDir,
		MergedDir:   mergedDir,
		BaseRepoDir: repoDir,
	}); err != nil {
		t.Fatal(err)
	}

	if err := UnmountOverlay(ctx, mergedDir); err != nil {
		t.Fatalf("UnmountOverlay on already-unmounted dir should succeed even without FUSE tools, got: %v", err)
	}
	if err := TeardownOverlayGitWorktree(ctx, TeardownOverlayWorktreeRequest{
		MergedDir: mergedDir,
	}); err != nil {
		t.Fatalf("TeardownOverlayGitWorktree on damaged unmounted slot failed: %v", err)
	}
	if _, err := os.Stat(slotDir); !os.IsNotExist(err) {
		t.Fatalf("expected damaged slotDir removed, stat err=%v", err)
	}
}
