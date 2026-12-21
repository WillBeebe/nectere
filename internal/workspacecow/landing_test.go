package workspacecow

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

func TestLanding_ConcurrentSamePackageDisjointFiles(t *testing.T) {
	repoDir, baseSHA := initTestGoRepo(t)
	ctx := context.Background()
	goCache := filepath.Join(t.TempDir(), "gocache")

	mgr, err := NewManager(Config{RootDir: t.TempDir(), Backend: BackendAuto, GoCacheDir: goCache})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close(context.Background()) })
	queue, err := NewLandingQueue(mgr)
	if err != nil {
		t.Fatalf("NewLandingQueue: %v", err)
	}

	const workers = 6
	wss := make([]*Workspace, workers)
	for i := 0; i < workers; i++ {
		ws, pErr := mgr.Provision(ctx, ProvisionRequest{
			RepoDir:    repoDir,
			SwarmID:    "swm-pkg",
			WorkerName: fmt.Sprintf("w-%d", i),
			TaskName:   fmt.Sprintf("t_pkg_%d", i),
			BaseCommit: baseSHA,
		})
		if pErr != nil {
			t.Fatalf("Provision w-%d: %v", i, pErr)
		}
		wss[i] = ws
		src := fmt.Sprintf("package pkg\n\nfunc Shard%d() int { return %d }\n", i, i+10)
		tst := fmt.Sprintf("package pkg\n\nimport \"testing\"\n\nfunc TestShard%d(t *testing.T) {\n\tif Shard%d() != %d { t.Fatal(\"mismatch\") }\n}\n", i, i, i+10)
		if err := os.WriteFile(filepath.Join(ws.Path, "pkg", fmt.Sprintf("shard_%d.go", i)), []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ws.Path, "pkg", fmt.Sprintf("shard_%d_test.go", i)), []byte(tst), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// Land all 6 same-package workers concurrently through the Continuous Atomic Landing Queue.
	start := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			res, lErr := queue.Land(ctx, LandingRequest{
				RepoDir:           repoDir,
				SwarmID:           "swm-pkg",
				TaskName:          fmt.Sprintf("t_pkg_%d", idx),
				WorkerName:        fmt.Sprintf("w-%d", idx),
				Generation:        1,
				Workspace:         wss[idx],
				Verify:            IncrementalGoTestVerifier(),
				TeardownAfterLand: true,
			})
			if lErr != nil {
				errCh <- fmt.Errorf("worker %d land failed: %w", idx, lErr)
				return
			}
			if !res.Verified || res.EmptyDiff || res.LandedCommit == "" {
				errCh <- fmt.Errorf("worker %d unexpected result: %+v", idx, res)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}

	if got := queue.Stats().Landed; got != workers {
		t.Fatalf("LandingQueue Landed = %d, want %d", got, workers)
	}
	if got := len(mgr.List("swm-pkg")); got != 0 {
		t.Fatalf("expected all 6 workspaces torn down after landing, %d remain", got)
	}
	for i := 0; i < workers; i++ {
		if _, err := os.Stat(filepath.Join(repoDir, "pkg", fmt.Sprintf("shard_%d.go", i))); err != nil {
			t.Fatalf("missing landed file shard_%d.go: %v", i, err)
		}
	}
	logCount := strings.TrimSpace(runTestGit(t, repoDir, "rev-list", "--count", baseSHA+"..HEAD"))
	if logCount != fmt.Sprintf("%d", workers) {
		t.Fatalf("commits ahead of base = %s, want %d", logCount, workers)
	}
	if err := IncrementalGoTestVerifier()(ctx, repoDir, []string{"pkg/math.go"}, SharedBuildEnv(os.Environ(), goCache, true)); err != nil {
		t.Fatalf("final base repo go test failed: %v", err)
	}
}

func TestLanding_NonOverlappingSameFileThreeWayMerge(t *testing.T) {
	repoDir, baseSHA := initTestGoRepo(t)
	ctx := context.Background()
	goCache := filepath.Join(t.TempDir(), "gocache")

	mgr, err := NewManager(Config{RootDir: t.TempDir(), Backend: BackendAuto, GoCacheDir: goCache})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close(context.Background()) })
	queue, err := NewLandingQueue(mgr)
	if err != nil {
		t.Fatalf("NewLandingQueue: %v", err)
	}

	wsTop, err := mgr.Provision(ctx, ProvisionRequest{RepoDir: repoDir, SwarmID: "swm-3w", WorkerName: "w-top", TaskName: "t-top", BaseCommit: baseSHA})
	if err != nil {
		t.Fatal(err)
	}
	wsBot, err := mgr.Provision(ctx, ProvisionRequest{RepoDir: repoDir, SwarmID: "swm-3w", WorkerName: "w-bot", TaskName: "t-bot", BaseCommit: baseSHA})
	if err != nil {
		t.Fatal(err)
	}

	// Worker 1 edits top hunk of pkg/math.go (Add).
	topRaw, err := os.ReadFile(filepath.Join(wsTop.Path, "pkg", "math.go"))
	if err != nil {
		t.Fatal(err)
	}
	topEdited := strings.Replace(string(topRaw), "func Add(a, b int) int {\n\treturn a + b\n}", "func Add(a, b int) int {\n\treturn a + b\n}\n\nfunc Sub(a, b int) int {\n\treturn a - b\n}", 1)
	if err := os.WriteFile(filepath.Join(wsTop.Path, "pkg", "math.go"), []byte(topEdited), 0o644); err != nil {
		t.Fatal(err)
	}

	// Worker 2 edits bottom hunk of the SAME pkg/math.go (Mul) from the SAME baseSHA.
	botRaw, err := os.ReadFile(filepath.Join(wsBot.Path, "pkg", "math.go"))
	if err != nil {
		t.Fatal(err)
	}
	botEdited := strings.Replace(string(botRaw), "func Mul(a, b int) int {\n\treturn a * b\n}", "func Mul(a, b int) int {\n\treturn a * b\n}\n\nfunc Double(a int) int {\n\treturn Mul(a, 2)\n}", 1)
	if err := os.WriteFile(filepath.Join(wsBot.Path, "pkg", "math.go"), []byte(botEdited), 0o644); err != nil {
		t.Fatal(err)
	}

	res1, err := queue.Land(ctx, LandingRequest{
		RepoDir: repoDir, SwarmID: "swm-3w", TaskName: "t-top", WorkerName: "w-top",
		Workspace: wsTop, Verify: IncrementalGoTestVerifier(), TeardownAfterLand: true,
	})
	if err != nil {
		t.Fatalf("land w-top: %v", err)
	}
	res2, err := queue.Land(ctx, LandingRequest{
		RepoDir: repoDir, SwarmID: "swm-3w", TaskName: "t-bot", WorkerName: "w-bot",
		Workspace: wsBot, Verify: IncrementalGoTestVerifier(), TeardownAfterLand: true,
	})
	if err != nil {
		t.Fatalf("land w-bot (non-overlapping same-file 3-way merge) failed: %v", err)
	}
	if !res2.ThreeWayMerged {
		t.Fatalf("expected ThreeWayMerged=true for same-file non-overlapping hunk, got %+v", res2)
	}
	if !slices.Contains(res2.MergedFiles, "pkg/math.go") {
		t.Fatalf("expected pkg/math.go in MergedFiles, got %v", res2.MergedFiles)
	}
	if res2.PriorHEAD != res1.LandedCommit {
		t.Fatalf("res2.PriorHEAD = %q, want res1.LandedCommit %q", res2.PriorHEAD, res1.LandedCommit)
	}

	finalMath, err := os.ReadFile(filepath.Join(repoDir, "pkg", "math.go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(finalMath), "func Sub(") || !strings.Contains(string(finalMath), "func Double(") {
		t.Fatalf("merged pkg/math.go missing expected functions:\n%s", string(finalMath))
	}
}

func TestLanding_TrueHunkConflictReturnsStructuredDetails(t *testing.T) {
	repoDir, baseSHA := initTestGoRepo(t)
	ctx := context.Background()

	mgr, err := NewManager(Config{RootDir: t.TempDir(), Backend: BackendWorktree})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close(context.Background()) })
	queue, err := NewLandingQueue(mgr)
	if err != nil {
		t.Fatal(err)
	}

	ws1, err := mgr.Provision(ctx, ProvisionRequest{RepoDir: repoDir, SwarmID: "swm-c", WorkerName: "w1", TaskName: "t1", BaseCommit: baseSHA})
	if err != nil {
		t.Fatal(err)
	}
	ws2, err := mgr.Provision(ctx, ProvisionRequest{RepoDir: repoDir, SwarmID: "swm-c", WorkerName: "w2", TaskName: "t2", BaseCommit: baseSHA})
	if err != nil {
		t.Fatal(err)
	}

	// Both workers modify the EXACT same line inside Add().
	orig, err := os.ReadFile(filepath.Join(repoDir, "pkg", "math.go"))
	if err != nil {
		t.Fatal(err)
	}
	edit1 := strings.Replace(string(orig), "\treturn a + b", "\treturn (a + b) + 0 // w1", 1)
	edit2 := strings.Replace(string(orig), "\treturn a + b", "\treturn (b + a) + 0 // w2", 1)
	if err := os.WriteFile(filepath.Join(ws1.Path, "pkg", "math.go"), []byte(edit1), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws2.Path, "pkg", "math.go"), []byte(edit2), 0o644); err != nil {
		t.Fatal(err)
	}

	res1, err := queue.Land(ctx, LandingRequest{RepoDir: repoDir, SwarmID: "swm-c", TaskName: "t1", WorkerName: "w1", Workspace: ws1})
	if err != nil {
		t.Fatalf("land w1: %v", err)
	}

	_, err = queue.Land(ctx, LandingRequest{RepoDir: repoDir, SwarmID: "swm-c", TaskName: "t2", WorkerName: "w2", Generation: 1, Workspace: ws2})
	if !errors.Is(err, ErrHunkConflict) {
		t.Fatalf("expected ErrHunkConflict, got %v", err)
	}
	var hc *HunkConflictError
	if !errors.As(err, &hc) {
		t.Fatalf("expected *HunkConflictError, got %T", err)
	}
	if hc.BaseHEAD != res1.LandedCommit || hc.WorkerBaseCommit != baseSHA {
		t.Fatalf("unexpected conflict SHAs: base=%q workerBase=%q", hc.BaseHEAD, hc.WorkerBaseCommit)
	}
	if !strings.Contains(hc.SuggestedAction, "Scriptum") || !strings.Contains(hc.SuggestedAction, "rebase") {
		t.Fatalf("SuggestedAction should reference Scriptum and 1-turn rebase: %q", hc.SuggestedAction)
	}
	if len(hc.Conflicts) != 1 || hc.Conflicts[0].Path != "pkg/math.go" {
		t.Fatalf("unexpected Conflicts: %+v", hc.Conflicts)
	}
	if len(hc.Conflicts[0].Hunks) == 0 || hc.Conflicts[0].Hunks[0].StartLine <= 0 ||
		!strings.Contains(hc.Conflicts[0].Hunks[0].OursPreview, "// w1") ||
		!strings.Contains(hc.Conflicts[0].Hunks[0].TheirsPreview, "// w2") {
		t.Fatalf("expected structured hunk markers with ours/theirs previews, got %+v", hc.Conflicts[0].Hunks)
	}

	// Critical invariant: baseRepoDir must stay 100% clean with zero conflict markers or unmerged index entries.
	dirty, unmerged, dErr := worktree.DirtyPaths(ctx, repoDir)
	if dErr != nil || unmerged || len(dirty) != 0 {
		t.Fatalf("base repo polluted after conflict: dirty=%v unmerged=%v err=%v", dirty, unmerged, dErr)
	}
	headNow := strings.TrimSpace(runTestGit(t, repoDir, "rev-parse", "HEAD"))
	if headNow != res1.LandedCommit {
		t.Fatalf("base HEAD moved on conflict: got %q, want %q", headNow, res1.LandedCommit)
	}
	if queue.Stats().Conflicts != 1 {
		t.Fatalf("Conflicts stat = %d, want 1", queue.Stats().Conflicts)
	}
}

func TestLanding_VerifyFailureRollsBackAndAllowsCleanRetry(t *testing.T) {
	repoDir, baseSHA := initTestGoRepo(t)
	ctx := context.Background()

	mgr, err := NewManager(Config{RootDir: t.TempDir(), Backend: BackendWorktree})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close(context.Background()) })
	queue, err := NewLandingQueue(mgr)
	if err != nil {
		t.Fatal(err)
	}

	ws, err := mgr.Provision(ctx, ProvisionRequest{RepoDir: repoDir, SwarmID: "swm-v", WorkerName: "w1", TaskName: "t_verify", BaseCommit: baseSHA})
	if err != nil {
		t.Fatal(err)
	}
	// Introduce failing test.
	broken := "package pkg\n\nimport \"testing\"\n\nfunc TestBroken(t *testing.T) { t.Fatal(\"boom\") }\n"
	if err := os.WriteFile(filepath.Join(ws.Path, "pkg", "broken_test.go"), []byte(broken), 0o644); err != nil {
		t.Fatal(err)
	}

	_, err = queue.Land(ctx, LandingRequest{
		RepoDir: repoDir, SwarmID: "swm-v", TaskName: "t_verify", WorkerName: "w1",
		Workspace: ws, Verify: IncrementalGoTestVerifier(),
	})
	if !errors.Is(err, ErrVerifyFailed) {
		t.Fatalf("expected ErrVerifyFailed, got %v", err)
	}
	if head := strings.TrimSpace(runTestGit(t, repoDir, "rev-parse", "HEAD")); head != baseSHA {
		t.Fatalf("base HEAD mutated after failed verification: got %q, want %q", head, baseSHA)
	}
	if _, statErr := os.Stat(filepath.Join(repoDir, "pkg", "broken_test.go")); !os.IsNotExist(statErr) {
		t.Fatalf("failed file leaked into base repo: %v", statErr)
	}

	// Fix test and retry idempotently.
	fixed := "package pkg\n\nimport \"testing\"\n\nfunc TestFixed(t *testing.T) {}\n"
	if err := os.WriteFile(filepath.Join(ws.Path, "pkg", "broken_test.go"), []byte(fixed), 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := queue.Land(ctx, LandingRequest{
		RepoDir: repoDir, SwarmID: "swm-v", TaskName: "t_verify", WorkerName: "w1",
		Workspace: ws, Verify: IncrementalGoTestVerifier(), TeardownAfterLand: true,
	})
	if err != nil {
		t.Fatalf("retry after fix failed: %v", err)
	}
	if !res.Verified || res.LandedCommit == baseSHA {
		t.Fatalf("expected verified commit advance, got %+v", res)
	}
}

func TestLanding_PartialRolloutPreservesDisjointDirtyPeerFiles(t *testing.T) {
	repoDir, baseSHA := initTestGoRepo(t)
	ctx := context.Background()

	mgr, err := NewManager(Config{RootDir: t.TempDir(), Backend: BackendWorktree})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Close(context.Background()) })
	queue, err := NewLandingQueue(mgr)
	if err != nil {
		t.Fatal(err)
	}

	// Unrelated peer has dirty uncommitted file in baseRepoDir.
	peerFile := filepath.Join(repoDir, "PEER_NOTES.md")
	if err := os.WriteFile(peerFile, []byte("peer uncommitted work\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	ws, err := mgr.Provision(ctx, ProvisionRequest{RepoDir: repoDir, SwarmID: "swm-p", WorkerName: "w1", TaskName: "t_disjoint", BaseCommit: baseSHA})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws.Path, "pkg", "landed.go"), []byte("package pkg\n\nfunc Landed() int { return 42 }\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	res, err := queue.Land(ctx, LandingRequest{
		RepoDir: repoDir, SwarmID: "swm-p", TaskName: "t_disjoint", WorkerName: "w1",
		Workspace: ws, TeardownAfterLand: true,
	})
	if err != nil {
		t.Fatalf("disjoint dirty peer should not block atomic landing: %v", err)
	}
	if res.LandedCommit == baseSHA {
		t.Fatalf("expected HEAD advance, got %+v", res)
	}
	peerContent, err := os.ReadFile(peerFile)
	if err != nil || string(peerContent) != "peer uncommitted work\n" {
		t.Fatalf("unrelated dirty peer file disturbed: %q (%v)", string(peerContent), err)
	}
	if _, err := os.Stat(filepath.Join(repoDir, "pkg", "landed.go")); err != nil {
		t.Fatalf("landed file missing: %v", err)
	}

	// Overlapping dirty peer file MUST fail closed with DirtyOverlapError.
	wsOverlap, err := mgr.Provision(ctx, ProvisionRequest{RepoDir: repoDir, SwarmID: "swm-p", WorkerName: "w2", TaskName: "t_overlap"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wsOverlap.Path, "PEER_NOTES.md"), []byte("worker overwrite\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = queue.Land(ctx, LandingRequest{RepoDir: repoDir, SwarmID: "swm-p", TaskName: "t_overlap", WorkerName: "w2", Workspace: wsOverlap})
	var overlapErr *worktree.DirtyOverlapError
	if !errors.As(err, &overlapErr) {
		t.Fatalf("expected *worktree.DirtyOverlapError, got %v", err)
	}
	peerContent2, err := os.ReadFile(peerFile)
	if err != nil || string(peerContent2) != "peer uncommitted work\n" {
		t.Fatalf("overlapping dirty peer file overwritten: %q (%v)", string(peerContent2), err)
	}
}
