package comlinkbridge

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/workspacecow"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

func setupGitSyncLandingRepos(t *testing.T) (bareDir, localRepo, remoteRepoA, remoteRepoB, baseSHA string) {
	t.Helper()
	// Prevent ambient workspace GOWORK (e.g. multi-repo go.work) from leaking into
	// temporary standalone-module repos under workspacecow.IncrementalGoTestVerifier.
	t.Setenv("GOWORK", "off")
	tmp := t.TempDir()
	bareDir = filepath.Join(tmp, "origin.git")
	localRepo = filepath.Join(tmp, "local")
	remoteRepoA = filepath.Join(tmp, "remote-a")
	remoteRepoB = filepath.Join(tmp, "remote-b")

	runTestGit(t, tmp, "init", "--bare", "-b", "main", bareDir)
	runTestGit(t, tmp, "init", "-b", "main", localRepo)
	runTestGit(t, localRepo, "remote", "add", "staging", bareDir)
	runTestGit(t, localRepo, "config", "--local", "user.name", "Local Host")
	runTestGit(t, localRepo, "config", "--local", "user.email", "local@nectere.test")

	files := map[string]string{
		"go.mod": "module example.com/comlinkland\n\ngo 1.22\n",
		"pkg/core.go": strings.Join([]string{
			"package pkg",
			"",
			"func HeadOp(v int) int {",
			"\treturn v + 1",
			"}",
			"",
			"const (",
			"\tPadA = 1",
			"\tPadB = 2",
			"\tPadC = 3",
			"\tPadD = 4",
			"\tPadE = 5",
			")",
			"",
			"func TailOp(v int) int {",
			"\treturn v * 2",
			"}",
			"",
		}, "\n"),
		"pkg/core_test.go": strings.Join([]string{
			"package pkg",
			"",
			"import \"testing\"",
			"",
			"func TestCore(t *testing.T) {",
			"\tif HeadOp(1) <= 0 || TailOp(1) <= 0 {",
			"\t\tt.Fatal(\"unexpected non-positive result\")",
			"\t}",
			"}",
			"",
		}, "\n"),
	}
	for rel, content := range files {
		full := filepath.Join(localRepo, filepath.FromSlash(rel))
		must(t, os.MkdirAll(filepath.Dir(full), 0o755))
		must(t, os.WriteFile(full, []byte(content), 0o644))
	}
	runTestGit(t, localRepo, "add", "-A")
	runTestGit(t, localRepo, "commit", "-m", "base commit")
	runTestGit(t, localRepo, "push", "staging", "HEAD:refs/heads/main")
	baseSHA = strings.TrimSpace(runTestGit(t, localRepo, "rev-parse", "HEAD"))

	for _, dst := range []string{remoteRepoA, remoteRepoB} {
		runTestGit(t, tmp, "clone", "--origin", "staging", bareDir, dst)
		runTestGit(t, dst, "config", "--local", "user.name", "Remote Worker")
		runTestGit(t, dst, "config", "--local", "user.email", "remote@nectere.test")
	}
	return bareDir, localRepo, remoteRepoA, remoteRepoB, baseSHA
}

func TestGitSyncLanding_RemoteGitRefConcurrentSamePackageAndThreeWayMerge(t *testing.T) {
	isolateComlinkEnv(t)
	ctx := context.Background()
	_, localRepo, remoteA, remoteB, baseSHA := setupGitSyncLandingRepos(t)

	goCache := filepath.Join(t.TempDir(), "gocache")
	cowMgr, err := workspacecow.NewManager(workspacecow.Config{
		RootDir:    t.TempDir(),
		Backend:    workspacecow.BackendAuto,
		GoCacheDir: goCache,
	})
	must(t, err)
	t.Cleanup(func() { _ = cowMgr.Close(context.Background()) })
	queue, err := workspacecow.NewLandingQueue(cowMgr)
	must(t, err)
	lander, err := NewGitSyncAutoLander(queue)
	must(t, err)

	// Remote worker A edits top hunk of pkg/core.go + adds pkg/worker_a.go and pushes disjoint git_ref out.
	origCore, err := os.ReadFile(filepath.Join(localRepo, "pkg", "core.go"))
	must(t, err)
	must(t, os.WriteFile(filepath.Join(remoteA, "pkg", "core.go"), []byte(strings.Replace(string(origCore), "return v + 1", "return v + 100", 1)), 0o644))
	must(t, os.WriteFile(filepath.Join(remoteA, "pkg", "worker_a.go"), []byte("package pkg\n\nfunc RemoteA() int { return 1 }\n"), 0o644))
	runTestGit(t, remoteA, "add", "-A")
	runTestGit(t, remoteA, "commit", "-m", "remote worker A")

	prepA, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode:                     CodeSyncModeGitRef,
		RepoDir:                  remoteA,
		SwarmID:                  "swm-rem",
		TaskName:                 "t_remote_a",
		Generation:               1,
		Direction:                CodeSyncDirectionOut,
		PeerTips:                 []string{baseSHA},
		LocalGitRemote:           "staging",
		PeerSupportsGitRefRemote: true,
	})
	must(t, err)
	check(t, prepA.Spec.Mode == CodeSyncModeGitRef && prepA.Spec.RefName == "refs/nectere/swm-rem/t_remote_a/g1/out",
		"unexpected prepA spec: %+v", prepA.Spec)

	// Remote worker B (also branched from baseSHA) edits bottom hunk of pkg/core.go + adds pkg/worker_b.go.
	must(t, os.WriteFile(filepath.Join(remoteB, "pkg", "core.go"), []byte(strings.Replace(string(origCore), "return v * 2", "return v * 200", 1)), 0o644))
	must(t, os.WriteFile(filepath.Join(remoteB, "pkg", "worker_b.go"), []byte("package pkg\n\nfunc RemoteB() int { return 2 }\n"), 0o644))
	runTestGit(t, remoteB, "add", "-A")
	runTestGit(t, remoteB, "commit", "-m", "remote worker B")

	prepB, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode:                     CodeSyncModeGitRef,
		RepoDir:                  remoteB,
		SwarmID:                  "swm-rem",
		TaskName:                 "t_remote_b",
		Generation:               1,
		Direction:                CodeSyncDirectionOut,
		PeerTips:                 []string{baseSHA},
		LocalGitRemote:           "staging",
		PeerSupportsGitRefRemote: true,
	})
	must(t, err)

	// Land remote A then remote B through the shared atomic landing queue with incremental go test.
	resA, err := lander.LandRemoteCodeSync(ctx, LandRemoteCodeSyncRequest{
		RepoDir:        localRepo,
		SwarmID:        "swm-rem",
		TaskName:       "t_remote_a",
		WorkerName:     "w-rem-a",
		Generation:     1,
		Spec:           prepA.Spec,
		LocalGitRemote: "staging",
		Verify:         workspacecow.IncrementalGoTestVerifier(),
	})
	must(t, err)
	check(t, resA.Landing.Verified && !resA.Landing.EmptyDiff && resA.Landing.LandedCommit != baseSHA,
		"unexpected resA: %+v", resA)

	resB, err := lander.LandRemoteCodeSync(ctx, LandRemoteCodeSyncRequest{
		RepoDir:        localRepo,
		SwarmID:        "swm-rem",
		TaskName:       "t_remote_b",
		WorkerName:     "w-rem-b",
		Generation:     1,
		Spec:           prepB.Spec,
		LocalGitRemote: "staging",
		Verify:         workspacecow.IncrementalGoTestVerifier(),
	})
	must(t, err)
	check(t, resB.Landing.Verified && resB.Landing.ThreeWayMerged,
		"expected remote B to 3-way merge cleanly with remote A: %+v", resB.Landing)

	mergedCore, err := os.ReadFile(filepath.Join(localRepo, "pkg", "core.go"))
	must(t, err)
	check(t, strings.Contains(string(mergedCore), "return v + 100") && strings.Contains(string(mergedCore), "return v * 200"),
		"merged pkg/core.go missing edits:\n%s", string(mergedCore))
	for _, f := range []string{"pkg/worker_a.go", "pkg/worker_b.go"} {
		_, sErr := os.Stat(filepath.Join(localRepo, filepath.FromSlash(f)))
		must(t, sErr)
	}
	// Verify temporary isolated fetch refs were cleaned up after landing.
	if _, rErr := resolveCommitSHA(ctx, localRepo, resA.IsolatedRef); rErr == nil {
		t.Fatalf("expected isolated ref %s cleaned up after landing", resA.IsolatedRef)
	}
}

func TestGitSyncLanding_RemoteGitRefHunkConflictAndVerifyRollback(t *testing.T) {
	isolateComlinkEnv(t)
	ctx := context.Background()
	_, localRepo, remoteA, remoteB, baseSHA := setupGitSyncLandingRepos(t)

	cowMgr, err := workspacecow.NewManager(workspacecow.Config{RootDir: t.TempDir(), Backend: workspacecow.BackendWorktree})
	must(t, err)
	t.Cleanup(func() { _ = cowMgr.Close(context.Background()) })
	queue, err := workspacecow.NewLandingQueue(cowMgr)
	must(t, err)
	lander, err := NewGitSyncAutoLander(queue)
	must(t, err)

	origCore, err := os.ReadFile(filepath.Join(localRepo, "pkg", "core.go"))
	must(t, err)

	// Remote A lands a valid edit on HeadOp().
	must(t, os.WriteFile(filepath.Join(remoteA, "pkg", "core.go"), []byte(strings.Replace(string(origCore), "return v + 1", "return v + 77", 1)), 0o644))
	runTestGit(t, remoteA, "add", "-A")
	runTestGit(t, remoteA, "commit", "-m", "remote A edit")
	prepA, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitRef, RepoDir: remoteA, SwarmID: "swm-rc", TaskName: "t_ok", Generation: 1,
		Direction: CodeSyncDirectionOut, PeerTips: []string{baseSHA}, LocalGitRemote: "staging", PeerSupportsGitRefRemote: true,
	})
	must(t, err)
	resA, err := lander.LandRemoteCodeSync(ctx, LandRemoteCodeSyncRequest{
		RepoDir: localRepo, SwarmID: "swm-rc", TaskName: "t_ok", WorkerName: "w-a", Generation: 1,
		Spec: prepA.Spec, LocalGitRemote: "staging", Verify: workspacecow.IncrementalGoTestVerifier(),
	})
	must(t, err)

	// Remote B edits the exact SAME line in HeadOp() -> overlapping hunk conflict!
	must(t, os.WriteFile(filepath.Join(remoteB, "pkg", "core.go"), []byte(strings.Replace(string(origCore), "return v + 1", "return v + 88", 1)), 0o644))
	runTestGit(t, remoteB, "add", "-A")
	runTestGit(t, remoteB, "commit", "-m", "remote B conflicting edit")
	prepB, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitRef, RepoDir: remoteB, SwarmID: "swm-rc", TaskName: "t_conflict", Generation: 1,
		Direction: CodeSyncDirectionOut, PeerTips: []string{baseSHA}, LocalGitRemote: "staging", PeerSupportsGitRefRemote: true,
	})
	must(t, err)
	_, err = lander.LandRemoteCodeSync(ctx, LandRemoteCodeSyncRequest{
		RepoDir: localRepo, SwarmID: "swm-rc", TaskName: "t_conflict", WorkerName: "w-b", Generation: 1,
		Spec: prepB.Spec, LocalGitRemote: "staging",
	})
	var hc *workspacecow.HunkConflictError
	check(t, errors.As(err, &hc), "expected *HunkConflictError, got %v", err)
	check(t, len(hc.Conflicts) == 1 && hc.Conflicts[0].Path == "pkg/core.go", "unexpected conflicts: %+v", hc.Conflicts)
	check(t, strings.TrimSpace(runTestGit(t, localRepo, "rev-parse", "HEAD")) == resA.Landing.LandedCommit,
		"localRepo HEAD moved on conflict")

	// Remote A pushes a broken Go test -> incremental verifier rejects without touching localRepo.
	must(t, os.WriteFile(filepath.Join(remoteA, "pkg", "bad_test.go"), []byte("package pkg\n\nimport \"testing\"\n\nfunc TestBad(t *testing.T) { t.Fatal(\"fail\") }\n"), 0o644))
	runTestGit(t, remoteA, "add", "-A")
	runTestGit(t, remoteA, "commit", "-m", "broken remote test")
	prepBad, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitRef, RepoDir: remoteA, SwarmID: "swm-rc", TaskName: "t_bad", Generation: 1,
		Direction: CodeSyncDirectionOut, PeerTips: []string{prepA.Spec.CommitSHA}, LocalGitRemote: "staging", PeerSupportsGitRefRemote: true,
	})
	must(t, err)
	_, err = lander.LandRemoteCodeSync(ctx, LandRemoteCodeSyncRequest{
		RepoDir: localRepo, SwarmID: "swm-rc", TaskName: "t_bad", WorkerName: "w-a", Generation: 1,
		Spec: prepBad.Spec, LocalGitRemote: "staging", Verify: workspacecow.IncrementalGoTestVerifier(),
	})
	check(t, errors.Is(err, workspacecow.ErrVerifyFailed), "expected ErrVerifyFailed, got %v", err)
	dirty, unmerged, dErr := worktree.DirtyPaths(ctx, localRepo)
	must(t, dErr)
	check(t, !unmerged && len(dirty) == 0, "localRepo polluted after failed verify: dirty=%v unmerged=%v", dirty, unmerged)
}
