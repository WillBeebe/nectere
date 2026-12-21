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
