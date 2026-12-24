package swarm

import (
	"context"
	"errors"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/workspacecow"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

func initSwarmCoWTestRepo(t *testing.T) (repoDir, baseSHA string) {
	t.Helper()
	repoDir = t.TempDir()
	files := map[string]string{
		"go.mod": "module example.com/swarmcow\n\ngo 1.22\n",
		"pkg/calc.go": strings.Join([]string{
			"package pkg",
			"",
			"func Alpha(x int) int {",
			"\treturn x + 1",
			"}",
			"",
			"const (",
			"\tGap1 = 1",
			"\tGap2 = 2",
			"\tGap3 = 3",
			"\tGap4 = 4",
			"\tGap5 = 5",
			")",
			"",
			"func Beta(x int) int {",
			"\treturn x * 2",
			"}",
			"",
		}, "\n"),
		"pkg/calc_test.go": strings.Join([]string{
			"package pkg",
			"",
			"import \"testing\"",
			"",
			"func TestCalc(t *testing.T) {",
			"\tif Alpha(1) == 0 && Beta(1) == 0 {",
			"\t\tt.Fatal(\"unexpected zero\")",
			"\t}",
			"}",
			"",
		}, "\n"),
	}
	for rel, content := range files {
		full := filepath.Join(repoDir, filepath.FromSlash(rel))
		noErr(t, os.MkdirAll(filepath.Dir(full), 0o755), "mkdir")
		noErr(t, os.WriteFile(full, []byte(content), 0o644), "write")
	}
	runSwarmGit := func(args ...string) string {
		cmd := exec.Command("git", args...)
		cmd.Dir = repoDir
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
		return string(out)
	}
	runSwarmGit("init", "-b", "main")
	runSwarmGit("add", "-A")
	runSwarmGit("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "init")
	return repoDir, strings.TrimSpace(runSwarmGit("rev-parse", "HEAD"))
}

func TestCoW_ManagerProvisionAndTeardown(t *testing.T) {
	repoDir, baseSHA := initSwarmCoWTestRepo(t)
	h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

	repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
	f := h.initSwarm("conv-coord-cow-1", "CoW Provision Test", "Verify Manager CoW workspace lifecycle",
		func(r *InitSwarmRequest) { r.WorkspaceURIs = []string{repoURI}; r.AutoDispatch = boolPtr(false) })

	ws, err := h.mgr.ProvisionWorkerCoW(h.ctx, workspacecow.ProvisionRequest{
		SwarmID: f.id, WorkerName: "w1", TaskName: "t1",
	})
	noErr(t, err, "ProvisionWorkerCoW")
	wantEq(t, ws.BaseCommit, baseSHA, "CoW BaseCommit")
	wantTrue(t, ws.Backend == workspacecow.BackendOverlay || ws.Backend == workspacecow.BackendWorktree, "backend=%s", ws.Backend)
	wantTrue(t, ws.GoCacheDir != "", "expected shared BuildBroker GoCacheDir populated")

	noErr(t, h.mgr.TeardownWorkerCoW(h.ctx, f.id, "w1"), "TeardownWorkerCoW")
	noErr(t, h.mgr.CloseCoW(h.ctx), "CloseCoW")
}

func TestLanding_AcceptedTaskConcurrentSamePackageAndThreeWayMerge(t *testing.T) {
	repoDir, baseSHA := initSwarmCoWTestRepo(t)
	h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

	repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
	f := h.initSwarm("conv-coord-cow-land", "CoW Atomic Landing", "Verify accepted tasks land atomically with 3-way merge",
		func(r *InitSwarmRequest) {
			r.WorkspaceURIs = []string{repoURI}
			r.AutoDispatch = boolPtr(false)
			r.AutoSettle = true
		})
	f.spawn("v1", RoleVerifier, "", parked)
	w1 := f.spawn("w1", RoleWorker, "")
	w2 := f.spawn("w2", RoleWorker, "")
	w3 := f.spawn("w3", RoleWorker, "")

	f.tasks(
		CreateTaskRequest{Name: "t_top", Purpose: "Edit top hunk of calc.go", Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "t_bot", Purpose: "Edit bottom hunk of calc.go", Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "t_pkg", Purpose: "Add sibling file in pkg/", Witnesses: []string{"v1"}},
	)
	f.claim("t_top", w1.Name)
	f.claim("t_bot", w2.Name)
	f.claim("t_pkg", w3.Name)

	ws1, err := h.mgr.ProvisionWorkerCoW(h.ctx, workspacecow.ProvisionRequest{SwarmID: f.id, WorkerName: w1.Name, TaskName: "t_top", BaseCommit: baseSHA})
	noErr(t, err, "provision w1")
	ws2, err := h.mgr.ProvisionWorkerCoW(h.ctx, workspacecow.ProvisionRequest{SwarmID: f.id, WorkerName: w2.Name, TaskName: "t_bot", BaseCommit: baseSHA})
	noErr(t, err, "provision w2")
	ws3, err := h.mgr.ProvisionWorkerCoW(h.ctx, workspacecow.ProvisionRequest{SwarmID: f.id, WorkerName: w3.Name, TaskName: "t_pkg", BaseCommit: baseSHA})
	noErr(t, err, "provision w3")

	orig, err := os.ReadFile(filepath.Join(repoDir, "pkg", "calc.go"))
	noErr(t, err, "read base calc.go")
	noErr(t, os.WriteFile(filepath.Join(ws1.Path, "pkg", "calc.go"), []byte(strings.Replace(string(orig), "return x + 1", "return x + 10", 1)), 0o644), "edit w1")
	noErr(t, os.WriteFile(filepath.Join(ws2.Path, "pkg", "calc.go"), []byte(strings.Replace(string(orig), "return x * 2", "return x * 20", 1)), 0o644), "edit w2")
	noErr(t, os.WriteFile(filepath.Join(ws3.Path, "pkg", "gamma.go"), []byte("package pkg\n\nfunc Gamma() int { return 33 }\n"), 0o644), "edit w3")

	f.report(w1.Name, "t_top", "edited Alpha")
	f.report(w2.Name, "t_bot", "edited Beta")
	f.report(w3.Name, "t_pkg", "added Gamma")

	// Must reject landing before task acceptance.
	_, preErr := h.mgr.LandAcceptedTaskCoW(h.ctx, CoWLandTaskRequest{SwarmID: f.id, TaskName: "t_top"})
	wantErr(t, preErr, "cannot land before acceptance")

	// Independent verifier approves all three -> AutoSettle accepts all three.
	f.review("v1", "t_top", false, "ok")
	f.review("v1", "t_bot", false, "ok")
	f.review("v1", "t_pkg", false, "ok")

	// Land all three concurrently through the Manager's Continuous Atomic Landing Queue.
	var wg sync.WaitGroup
	errCh := make(chan error, 3)
	var mu sync.Mutex
	threeWaySeen := false
	for _, tn := range []string{"t_top", "t_bot", "t_pkg"} {
		wg.Add(1)
		go func(taskName string) {
			defer wg.Done()
			res, lErr := h.mgr.LandAcceptedTaskCoW(h.ctx, CoWLandTaskRequest{
				SwarmID:           f.id,
				TaskName:          taskName,
				Verify:            workspacecow.IncrementalGoTestVerifier(),
				TeardownAfterLand: true,
			})
			if lErr != nil {
				errCh <- lErr
				return
			}
			if res.Landing.ThreeWayMerged {
				mu.Lock()
				threeWaySeen = true
				mu.Unlock()
			}
		}(tn)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent atomic landing failed: %v", e)
	}

	wantTrue(t, threeWaySeen, "expected 3-way merge for concurrent non-overlapping edits on pkg/calc.go")
	merged, err := os.ReadFile(filepath.Join(repoDir, "pkg", "calc.go"))
	noErr(t, err, "read merged calc.go")
	wantContains(t, string(merged), "return x + 10")
	wantContains(t, string(merged), "return x * 20")
	_, statErr := os.Stat(filepath.Join(repoDir, "pkg", "gamma.go"))
	noErr(t, statErr, "gamma.go landed")
	expectCommitmentEntry(t, f, "cow_task_landed", func(e BoardEntry) bool { return e.TaskName == "t_pkg" }, "expected cow_task_landed board entry")
}

func TestLanding_AcceptedTaskHunkConflictPostsRemediationAndPreservesRepo(t *testing.T) {
	repoDir, baseSHA := initSwarmCoWTestRepo(t)
	h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

	repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
	f := h.initSwarm("conv-coord-cow-conflict", "CoW Conflict Remediation", "Verify true hunk conflicts emit structured remediation and preserve base repo",
		func(r *InitSwarmRequest) {
			r.WorkspaceURIs = []string{repoURI}
			r.AutoDispatch = boolPtr(false)
			r.AutoSettle = true
		})
	f.spawn("v1", RoleVerifier, "", parked)
	w1 := f.spawn("w1", RoleWorker, "")
	w2 := f.spawn("w2", RoleWorker, "")
	f.tasks(
		CreateTaskRequest{Name: "t_c1", Purpose: "Edit Alpha variant 1", Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "t_c2", Purpose: "Edit Alpha variant 2", Witnesses: []string{"v1"}},
	)
	f.claim("t_c1", w1.Name)
	f.claim("t_c2", w2.Name)

	ws1, err := h.mgr.ProvisionWorkerCoW(h.ctx, workspacecow.ProvisionRequest{SwarmID: f.id, WorkerName: w1.Name, TaskName: "t_c1", BaseCommit: baseSHA})
	noErr(t, err, "provision w1")
	ws2, err := h.mgr.ProvisionWorkerCoW(h.ctx, workspacecow.ProvisionRequest{SwarmID: f.id, WorkerName: w2.Name, TaskName: "t_c2", BaseCommit: baseSHA})
	noErr(t, err, "provision w2")

	orig, err := os.ReadFile(filepath.Join(repoDir, "pkg", "calc.go"))
	noErr(t, err, "read base calc.go")
	noErr(t, os.WriteFile(filepath.Join(ws1.Path, "pkg", "calc.go"), []byte(strings.Replace(string(orig), "return x + 1", "return x + 111", 1)), 0o644), "edit w1")
	noErr(t, os.WriteFile(filepath.Join(ws2.Path, "pkg", "calc.go"), []byte(strings.Replace(string(orig), "return x + 1", "return x + 222", 1)), 0o644), "edit w2")

	f.report(w1.Name, "t_c1", "v1")
	f.report(w2.Name, "t_c2", "v2")
	f.review("v1", "t_c1", false, "ok")
	f.review("v1", "t_c2", false, "ok")

	_, err = h.mgr.LandAcceptedTaskCoW(h.ctx, CoWLandTaskRequest{SwarmID: f.id, TaskName: "t_c1", TeardownAfterLand: true})
	noErr(t, err, "land t_c1")

	_, err = h.mgr.LandAcceptedTaskCoW(h.ctx, CoWLandTaskRequest{SwarmID: f.id, TaskName: "t_c2"})
	var hc *workspacecow.HunkConflictError
	wantTrue(t, errors.As(err, &hc), "expected *HunkConflictError, got %v", err)
	wantContains(t, hc.SuggestedAction, "Scriptum")
	expectCommitmentEntry(t, f, "cow_landing_conflict", func(e BoardEntry) bool {
		return e.TaskName == "t_c2" && strings.Contains(e.Meta["conflict_paths"], "pkg/calc.go")
	}, "expected cow_landing_conflict board card")

	dirty, unmerged, dErr := worktree.DirtyPaths(h.ctx, repoDir)
	noErr(t, dErr, "DirtyPaths")
	wantTrue(t, !unmerged && len(dirty) == 0, "base repo must stay clean after conflict: dirty=%v unmerged=%v", dirty, unmerged)
}

func expectCommitmentEntry(t *testing.T, f *swarmFixture, action string, match func(BoardEntry) bool, msg string) {
	t.Helper()
	unreadFalse := false
	board, err := f.mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		UnreadOnly:   &unreadFalse,
		Kinds:        []string{BoardKindCommitment},
	})
	noErr(t, err, "ReadBoardWithOptions", action)
	wantTrue(t, slices.ContainsFunc(board.Entries, func(e BoardEntry) bool { return e.Action == action && match(e) }), "%s", msg)
}

func TestCoW_MultiRepoSubRepoRootResolutionAndSiblingReadability(t *testing.T) {
	containerDir, nectereDir, fariDir := initMultiRepoContainerForTest(t)
	h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

	containerURI := (&url.URL{Scheme: "file", Path: containerDir}).String()
	f := h.initSwarm("conv-coord-cow-subrepo", "CoW Multi-Repo Sub-Repo", "Verify sub-repo root resolution and sibling repo readability",
		func(r *InitSwarmRequest) {
			r.WorkspaceURIs = []string{containerURI}
			r.AutoDispatch = boolPtr(false)
			r.AutoSettle = false
		})
	f.spawn("v1", RoleVerifier, "", parked)
	f.tasks(
		CreateTaskRequest{
			Name:       "t_subrepo",
			Purpose:    "Update nectere Alpha while reading sibling fari marker",
			OwnedPaths: []string{"nectere/pkg/calc.go"},
			ReadPaths:  []string{"fari/wire/marker.txt"},
			Witnesses:  []string{"v1"},
		},
		CreateTaskRequest{
			Name:       "t_span_both",
			Purpose:    "Spans two git repos",
			OwnedPaths: []string{"nectere/pkg/calc.go", "fari/README.md"},
			Witnesses:  []string{"v1"},
		},
	)

	// Explicit CoW spawn on multi-repo container resolves to <workspace>/nectere
	// and keeps sibling repo fari readable both via ../fari and WorkspaceURIs.
	w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.Workspace = WorkspaceCoW
		r.TaskName = "t_subrepo"
	})
	wantEq(t, w1.WorkspaceMode, WorkspaceCoW, "w1 WorkspaceMode")
	wantTrue(t, w1.Worktree != nil && w1.Worktree.RepoRoot == nectereDir, "expected RepoRoot=%q, got %+v", nectereDir, w1.Worktree)

	cowMgr, err := h.mgr.CoWManager()
	noErr(t, err, "CoWManager")
	ws, ok := cowMgr.LookupByWorker(f.id, w1.Name)
	wantTrue(t, ok && ws != nil, "expected live CoW workspace for w1")
	wantEq(t, ws.ContainerDir, containerDir, "ws.ContainerDir")
	wantEq(t, ws.SubRepoName, "nectere", "ws.SubRepoName")
	wantEq(t, ws.SiblingReadDirs["fari"], fariDir, "ws.SiblingReadDirs[fari]")

	// Relative ../fari/wire/marker.txt resolves cleanly from inside ws.Path.
	sibMarker, err := os.ReadFile(filepath.Join(ws.Path, "..", "fari", "wire", "marker.txt"))
	noErr(t, err, "read sibling ../fari/wire/marker.txt from CoW slot")
	wantEq(t, strings.TrimSpace(string(sibMarker)), "sibling-fari-ok", "sibling marker content")

	// Multi-repo spanning owned_paths fail closed when explicitly requesting CoW.
	_, spanErr := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		Name:         "w-span",
		Role:         RoleWorker,
		Workspace:    WorkspaceCoW,
		TaskName:     "t_span_both",
		Brief:        "Attempt CoW across multiple repos",
	})
	wantErr(t, spanErr, "multiple git repositories")

	// Worker edits nectere/pkg/calc.go inside isolated CoW checkout and settles via CommitResolve.
	orig, err := os.ReadFile(filepath.Join(ws.Path, "pkg", "calc.go"))
	noErr(t, err, "read calc.go in ws")
	noErr(t, os.WriteFile(filepath.Join(ws.Path, "pkg", "calc.go"),
		[]byte(strings.Replace(string(orig), "return x + 1", "return x + 77", 1)), 0o644), "edit calc.go")

	f.report(w1.Name, "t_subrepo", "updated Alpha to x + 77")
	f.review("v1", "t_subrepo", false, "verified sub-repo diff")

	cp, err := h.mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_subrepo",
		Outcome:      "accept",
		Reason:       "approved sub-repo landing",
	})
	noErr(t, err, "ResolveTask accept on sub-repo")
	wantEq(t, cp.Status, TaskStatusAccepted, "t_subrepo accepted")

	// Landed into <container>/nectere while leaving <container>/fari untouched.
	landed, err := os.ReadFile(filepath.Join(nectereDir, "pkg", "calc.go"))
	noErr(t, err, "read landed nectere calc.go")
	wantContains(t, string(landed), "return x + 77")
	expectCommitmentEntry(t, f, "cow_task_landed", func(e BoardEntry) bool {
		return e.TaskName == "t_subrepo" && e.Meta["sub_repo"] == "nectere" && e.Meta["verified"] == "true"
	}, "expected cow_task_landed with sub_repo=nectere and verified=true")

	// Teardown removes the slot and sibling symlink cleanly without touching <container>/fari.
	noErr(t, h.mgr.TeardownWorkerCoW(h.ctx, f.id, w1.Name), "TeardownWorkerCoW")
	sibAfter, err := os.ReadFile(filepath.Join(fariDir, "wire", "marker.txt"))
	noErr(t, err, "sibling repo preserved after CoW teardown")
	wantEq(t, strings.TrimSpace(string(sibAfter)), "sibling-fari-ok", "sibling content intact after teardown")

	// Direct workspacecow.Manager.Provision + LandingQueue.Land also resolve sub-repo from containerDir.
	directWS, err := cowMgr.Provision(h.ctx, workspacecow.ProvisionRequest{
		RepoDir:      containerDir,
		SwarmID:      f.id,
		WorkerName:   "direct-sub",
		TaskName:     "t_direct",
		OwnedPaths:   []string{"nectere/pkg/calc.go"},
		SiblingRepos: []string{"fari"},
	})
	noErr(t, err, "direct Provision from multi-repo container")
	wantEq(t, directWS.RepoRoot, nectereDir, "direct RepoRoot")
	noErr(t, os.WriteFile(filepath.Join(directWS.Path, "pkg", "extra.go"),
		[]byte("package pkg\n\nfunc Extra() int { return 5 }\n"), 0o644), "write extra.go")
	q, err := h.mgr.CoWLandingQueue()
	noErr(t, err, "CoWLandingQueue")
	directLand, err := q.Land(h.ctx, workspacecow.LandingRequest{
		RepoDir:           containerDir,
		SwarmID:           f.id,
		TaskName:          "t_direct",
		WorkerName:        "direct-sub",
		Workspace:         directWS,
		OwnedPaths:        []string{"nectere/pkg/extra.go"},
		Verify:            workspacecow.IncrementalGoTestVerifier(),
		TeardownAfterLand: true,
	})
	noErr(t, err, "direct Land from multi-repo container")
	wantEq(t, directLand.SubRepoName, "nectere", "directLand.SubRepoName")
	wantTrue(t, directLand.Verified, "directLand.Verified")
	_, statErr := os.Stat(filepath.Join(nectereDir, "pkg", "extra.go"))
	noErr(t, statErr, "extra.go landed in nectere sub-repo")
}

func TestLanding_CommitResolveVerifyFailureConflictAndCrashRecovery(t *testing.T) {
	t.Run("verify_failure_blocks_commit_resolve_and_allows_clean_retry", func(t *testing.T) {
		repoDir, baseSHA := initSwarmCoWTestRepo(t)
		h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

		repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
		f := h.initSwarm("conv-coord-cow-verify", "CoW Verify Gate", "Verify failed incremental check blocks CommitResolve",
			func(r *InitSwarmRequest) {
				r.WorkspaceURIs = []string{repoURI}
				r.AutoDispatch = boolPtr(false)
				r.AutoSettle = false
			})
		f.spawn("v1", RoleVerifier, "", parked)
		w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceCoW })
		f.tasks(CreateTaskRequest{Name: "t_verify", Purpose: "Add test", OwnedPaths: []string{"pkg/broken_test.go"}, Witnesses: []string{"v1"}})
		f.claim("t_verify", w1.Name)

		broken := "package pkg\n\nimport \"testing\"\n\nfunc TestBrokenLanding(t *testing.T) { t.Fatal(\"boom\") }\n"
		noErr(t, os.WriteFile(filepath.Join(w1.Worktree.Path, "pkg", "broken_test.go"), []byte(broken), 0o644), "write broken test")
		f.report(w1.Name, "t_verify", "added test")
		f.review("v1", "t_verify", false, "reviewed")

		_, err := h.mgr.ResolveTask(ResolveTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t_verify",
			Outcome:      "accept",
			Reason:       "attempt accept",
		})
		var vf *workspacecow.VerifyFailedError
		wantTrue(t, errors.As(err, &vf), "expected *VerifyFailedError on broken test, got %v", err)

		// Pre-visibility invariant: task remains reviewed, base HEAD untouched, broken file absent.
		wantEq(t, f.state().Tasks["t_verify"].Status, TaskStatusReviewed, "task must stay reviewed after verify failure")
		headOut, gErr := exec.Command("git", "-C", repoDir, "rev-parse", "HEAD").CombinedOutput()
		noErr(t, gErr, "git rev-parse HEAD")
		wantEq(t, strings.TrimSpace(string(headOut)), baseSHA, "base HEAD unchanged after verify failure")
		_, statErr := os.Stat(filepath.Join(repoDir, "pkg", "broken_test.go"))
		wantTrue(t, os.IsNotExist(statErr), "broken_test.go must not leak into base repo")
		expectCommitmentEntry(t, f, "cow_landing_verify_failed", func(e BoardEntry) bool { return e.TaskName == "t_verify" }, "expected cow_landing_verify_failed board card")

		// Fix test and retry ResolveTask(accept) -> lands cleanly and commits acceptance.
		fixed := "package pkg\n\nimport \"testing\"\n\nfunc TestFixedLanding(t *testing.T) {}\n"
		noErr(t, os.WriteFile(filepath.Join(w1.Worktree.Path, "pkg", "broken_test.go"), []byte(fixed), 0o644), "fix test")
		cp, err := h.mgr.ResolveTask(ResolveTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t_verify",
			Outcome:      "accept",
			Reason:       "retry after fix",
		})
		noErr(t, err, "ResolveTask retry after fix")
		wantEq(t, cp.Status, TaskStatusAccepted, "task accepted on clean retry")
		_, statErr = os.Stat(filepath.Join(repoDir, "pkg", "broken_test.go"))
		noErr(t, statErr, "fixed test landed")
		expectCommitmentEntry(t, f, "cow_task_landed", func(e BoardEntry) bool { return e.TaskName == "t_verify" && e.Meta["verified"] == "true" }, "expected verified cow_task_landed")
	})

	t.Run("hunk_conflict_blocks_commit_resolve_and_preserves_speculative_backup", func(t *testing.T) {
		repoDir, _ := initSwarmCoWTestRepo(t)
		h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

		repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
		f := h.initSwarm("conv-coord-cow-conf-settle", "CoW Conflict Settlement", "Verify hunk conflict fails before CommitResolve and preserves speculative backups",
			func(r *InitSwarmRequest) {
				r.WorkspaceURIs = []string{repoURI}
				r.AutoDispatch = boolPtr(false)
				r.AutoSettle = false
			})
		f.spawn("v1", RoleVerifier, "", parked)
		w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceCoW })
		w2 := f.spawn("w2", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceCoW })
		w3 := f.spawn("w3", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceCoW })

		f.tasks(
			CreateTaskRequest{Name: "t_first", Purpose: "First edit to Alpha", OwnedPaths: []string{"pkg/calc.go"}, Witnesses: []string{"v1"}},
			CreateTaskRequest{Name: "t_race_a", Purpose: "Conflicting racer A", OwnedPaths: []string{"pkg/calc.go"}, Witnesses: []string{"v1"}},
			CreateTaskRequest{Name: "t_race_b", Purpose: "Backup racer B", OwnedPaths: []string{"pkg/calc.go"}, Witnesses: []string{"v1"}},
		)
		lsLive, lErr := h.mgr.getLive(f.id)
		noErr(t, lErr, "getLive")
		noErr(t, h.mgr.lockHydrated(lsLive), "lockHydrated")
		tMap := lsLive.aggregate.Tasks()
		tMap["t_race_a"].SpeculativeGroup = "grp-conf"
		tMap["t_race_a"].SpeculativeAttemptID = "att-a"
		tMap["t_race_b"].SpeculativeGroup = "grp-conf"
		tMap["t_race_b"].SpeculativeAttemptID = "att-b"
		lsLive.aggregate.RestoreTasks(tMap, lsLive.aggregate.TaskOrder())
		lsLive.mu.Unlock()
		f.claim("t_first", w1.Name)
		f.claim("t_race_a", w2.Name)
		f.claim("t_race_b", w3.Name)

		orig, err := os.ReadFile(filepath.Join(repoDir, "pkg", "calc.go"))
		noErr(t, err, "read calc.go")
		noErr(t, os.WriteFile(filepath.Join(w1.Worktree.Path, "pkg", "calc.go"), []byte(strings.Replace(string(orig), "return x + 1", "return x + 101", 1)), 0o644), "edit w1")
		noErr(t, os.WriteFile(filepath.Join(w2.Worktree.Path, "pkg", "calc.go"), []byte(strings.Replace(string(orig), "return x + 1", "return x + 202", 1)), 0o644), "edit w2")

		f.report(w1.Name, "t_first", "edit 101")
		f.review("v1", "t_first", false, "ok")
		_, err = h.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_first", Outcome: "accept", Reason: "ok"})
		noErr(t, err, "accept t_first")

		f.report(w2.Name, "t_race_a", "conflicting edit 202")
		f.review("v1", "t_race_a", false, "ok")
		_, _, err = h.mgr.ResolveTaskWithCleanup(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_race_a", Outcome: "accept", Reason: "attempt racer a"})
		var hc *workspacecow.HunkConflictError
		wantTrue(t, errors.As(err, &hc), "expected *HunkConflictError, got %v", err)

		// t_race_a must stay reviewed (not winner), t_race_b must stay active (not cancelled), base repo clean.
		snap := f.state()
		wantEq(t, snap.Tasks["t_race_a"].Status, TaskStatusReviewed, "conflicting racer stays reviewed")
		wantTrue(t, !snap.Tasks["t_race_a"].SpeculativeWinner, "conflicting racer must not be speculative winner")
		wantEq(t, snap.Tasks["t_race_b"].Status, TaskStatusActive, "backup racer must remain active after conflict")
		dirty, unmerged, dErr := worktree.DirtyPaths(h.ctx, repoDir)
		noErr(t, dErr, "DirtyPaths")
		wantTrue(t, !unmerged && len(dirty) == 0, "base repo clean after conflict")
		expectCommitmentEntry(t, f, "cow_landing_conflict", func(e BoardEntry) bool { return e.TaskName == "t_race_a" }, "expected cow_landing_conflict card")
	})

	t.Run("post_land_pre_commit_resolve_crash_recovery_converges_idempotently", func(t *testing.T) {
		repoDir, baseSHA := initSwarmCoWTestRepo(t)
		// Add an extra tracked file so we test modify + add + delete idempotency across recovery.
		noErr(t, os.WriteFile(filepath.Join(repoDir, "OBSOLETE.md"), []byte("remove me\n"), 0o644), "write obsolete")
		addCmd := exec.Command("git", "-C", repoDir, "add", "OBSOLETE.md")
		noErr(t, addCmd.Run(), "git add OBSOLETE.md")
		commitCmd := exec.Command("git", "-C", repoDir, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "add obsolete")
		noErr(t, commitCmd.Run(), "git commit OBSOLETE.md")
		headBeforeRaw, err := exec.Command("git", "-C", repoDir, "rev-parse", "HEAD").CombinedOutput()
		noErr(t, err, "rev-parse HEAD")
		headBefore := strings.TrimSpace(string(headBeforeRaw))
		_ = baseSHA

		h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

		repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
		f := h.initSwarm("conv-coord-cow-recover", "CoW Recovery", "Verify post-land pre-CommitResolve crash recovery converges to one commit + accepted task",
			func(r *InitSwarmRequest) {
				r.WorkspaceURIs = []string{repoURI}
				r.AutoDispatch = boolPtr(false)
				r.AutoSettle = false
			})
		f.spawn("v1", RoleVerifier, "", parked)
		w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceCoW })
		f.tasks(CreateTaskRequest{Name: "t_rec", Purpose: "Modify, add, and delete files", OwnedPaths: []string{"pkg/calc.go", "pkg/added.go", "OBSOLETE.md"}, Witnesses: []string{"v1"}})
		f.claim("t_rec", w1.Name)

		orig, err := os.ReadFile(filepath.Join(w1.Worktree.Path, "pkg", "calc.go"))
		noErr(t, err, "read calc.go")
		noErr(t, os.WriteFile(filepath.Join(w1.Worktree.Path, "pkg", "calc.go"), []byte(strings.Replace(string(orig), "return x + 1", "return x + 55", 1)), 0o644), "modify calc.go")
		noErr(t, os.WriteFile(filepath.Join(w1.Worktree.Path, "pkg", "added.go"), []byte("package pkg\n\nfunc Added() int { return 55 }\n"), 0o644), "add added.go")
		noErr(t, os.Remove(filepath.Join(w1.Worktree.Path, "OBSOLETE.md")), "delete OBSOLETE.md")

		f.report(w1.Name, "t_rec", "modified, added, deleted")
		f.review("v1", "t_rec", false, "ok")

		// Simulate interruption AFTER LandingQueue.Land committed to git HEAD but BEFORE CommitResolve ran.
		cowMgr, err := h.mgr.CoWManager()
		noErr(t, err, "CoWManager")
		ws, ok := cowMgr.LookupByWorker(f.id, w1.Name)
		wantTrue(t, ok && ws != nil, "lookup ws")
		q, err := h.mgr.CoWLandingQueue()
		noErr(t, err, "CoWLandingQueue")
		preCrashLand, err := q.Land(h.ctx, workspacecow.LandingRequest{
			RepoDir:    repoDir,
			SwarmID:    f.id,
			TaskName:   "t_rec",
			WorkerName: w1.Name,
			Generation: 1,
			Workspace:  ws,
			Verify:     workspacecow.IncrementalGoTestVerifier(),
		})
		noErr(t, err, "simulated pre-crash land")
		wantTrue(t, !preCrashLand.EmptyDiff && preCrashLand.LandedCommit != headBefore, "pre-crash land advanced HEAD")
		wantEq(t, f.state().Tasks["t_rec"].Status, TaskStatusReviewed, "task still reviewed before recovery")

		// Recovery retry of ResolveTask(accept) must converge idempotently to 1 commit + TaskStatusAccepted.
		cp, err := h.mgr.ResolveTask(ResolveTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t_rec",
			Outcome:      "accept",
			Reason:       "recovery retry",
		})
		noErr(t, err, "recovery ResolveTask(accept)")
		wantEq(t, cp.Status, TaskStatusAccepted, "recovered task accepted")

		countRaw, err := exec.Command("git", "-C", repoDir, "rev-list", "--count", headBefore+"..HEAD").CombinedOutput()
		noErr(t, err, "git rev-list --count")
		wantEq(t, strings.TrimSpace(string(countRaw)), "1", "recovery must leave exactly one landed commit")
		_, obsErr := os.Stat(filepath.Join(repoDir, "OBSOLETE.md"))
		wantTrue(t, os.IsNotExist(obsErr), "OBSOLETE.md remains deleted")
		_, addErr := os.Stat(filepath.Join(repoDir, "pkg", "added.go"))
		noErr(t, addErr, "pkg/added.go remains present")
	})
}

func TestLanding_CommitResolveSpeculativeWinnerPreservedWithCoW(t *testing.T) {
	repoDir, _ := initSwarmCoWTestRepo(t)
	h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

	repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
	f := h.initSwarm("conv-coord-cow-spec", "CoW Speculative Winner", "Verify p6 speculative winner + CoW landing cooperate cleanly",
		func(r *InitSwarmRequest) {
			r.WorkspaceURIs = []string{repoURI}
			r.AutoDispatch = boolPtr(false)
			r.AutoSettle = false
		})
	f.spawn("v1", RoleVerifier, "", parked)
	w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceCoW })
	w2 := f.spawn("w2", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceCoW })

	f.tasks(
		CreateTaskRequest{Name: "t_win", Purpose: "Racer 1", OwnedPaths: []string{"pkg/calc.go"}, Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "t_lose", Purpose: "Racer 2", OwnedPaths: []string{"pkg/calc.go"}, Witnesses: []string{"v1"}},
	)
	lsLive, lErr := h.mgr.getLive(f.id)
	noErr(t, lErr, "getLive")
	noErr(t, h.mgr.lockHydrated(lsLive), "lockHydrated")
	tMap := lsLive.aggregate.Tasks()
	tMap["t_win"].SpeculativeGroup = "grp-win"
	tMap["t_win"].SpeculativeAttemptID = "att-1"
	tMap["t_lose"].SpeculativeGroup = "grp-win"
	tMap["t_lose"].SpeculativeAttemptID = "att-2"
	lsLive.aggregate.RestoreTasks(tMap, lsLive.aggregate.TaskOrder())
	lsLive.mu.Unlock()
	f.claim("t_win", w1.Name)
	f.claim("t_lose", w2.Name)

	orig, err := os.ReadFile(filepath.Join(repoDir, "pkg", "calc.go"))
	noErr(t, err, "read calc.go")
	noErr(t, os.WriteFile(filepath.Join(w1.Worktree.Path, "pkg", "calc.go"), []byte(strings.Replace(string(orig), "return x + 1", "return x + 314", 1)), 0o644), "edit winner")
	noErr(t, os.WriteFile(filepath.Join(w2.Worktree.Path, "pkg", "calc.go"), []byte(strings.Replace(string(orig), "return x + 1", "return x + 999", 1)), 0o644), "edit loser")

	f.report(w1.Name, "t_win", "winner diff")
	f.review("v1", "t_win", false, "approved winner")

	cp, actions, err := h.mgr.ResolveTaskWithCleanup(ResolveTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_win",
		Outcome:      "accept",
		Reason:       "first verified winner",
	})
	noErr(t, err, "ResolveTaskWithCleanup winner")
	wantEq(t, cp.Status, TaskStatusAccepted, "winner accepted")
	wantTrue(t, cp.SpeculativeWinner, "winner marked SpeculativeWinner=true")
	wantTrue(t, slices.ContainsFunc(actions, func(a SpeculativeCancellationAction) bool { return a.LoserTask == "t_lose" }), "loser cancellation action emitted")
	wantEq(t, f.state().Tasks["t_lose"].Status, TaskStatusCancelled, "loser task cancelled")

	landed, err := os.ReadFile(filepath.Join(repoDir, "pkg", "calc.go"))
	noErr(t, err, "read landed calc.go")
	wantContains(t, string(landed), "return x + 314")
	expectCommitmentEntry(t, f, "cow_task_landed", func(e BoardEntry) bool { return e.TaskName == "t_win" && e.Meta["verified"] == "true" }, "expected cow_task_landed for winner")
}
