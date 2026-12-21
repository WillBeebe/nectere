package swarm

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCoWWire_ExplicitWorkspaceAndAcceptanceLanding(t *testing.T) {
	repoDir, _ := initSwarmCoWTestRepo(t)
	h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

	repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
	f := h.initSwarm("conv-coord-cow-wire", "CoW Wire Test", "Verify explicit workspace=cow and continuous acceptance landing",
		func(r *InitSwarmRequest) {
			r.WorkspaceURIs = []string{repoURI}
			r.AutoDispatch = boolPtr(false)
			r.AutoSettle = false
		})
	f.spawn("v1", RoleVerifier, "", parked)
	w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.Workspace = WorkspaceCoW
	})
	w2 := f.spawn("w2", RoleWorker, "")
	wantEq(t, w1.WorkspaceMode, WorkspaceCoW, "w1 WorkspaceMode")
	wantTrue(t, w1.Worktree != nil && w1.Worktree.Path != "" && w1.Worktree.Path != repoDir, "expected isolated CoW workspace path")

	f.tasks(
		CreateTaskRequest{Name: "t_cow", Purpose: "Update Alpha in CoW workspace", OwnedPaths: []string{"pkg/calc.go"}, Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "t_waiter", Purpose: "Wait for t_cow", OwnedPaths: []string{"pkg/calc_test.go"}, Witnesses: []string{"v1"}},
	)
	f.claim("t_cow", w1.Name)
	f.claim("t_waiter", w2.Name)
	_, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: w2.ConversationID})
	noErr(t, err, "ReadBoardWithOptions w2")

	// w2 parks waiting on t_cow with typed barrier + active lease.
	waitRes, err := h.mgr.MarkWaitWithOptions(f.id, w2.ConversationID, WakeModeMentions, WaitOptions{
		AllowParkWithActiveLease: true,
		BlockedOnTask:            "t_cow",
		MaxWaitSec:               60,
	})
	noErr(t, err, "MarkWaitWithOptions")
	wantTrue(t, waitRes.Parked, "w2 should park cleanly on t_cow")

	orig, err := os.ReadFile(filepath.Join(repoDir, "pkg", "calc.go"))
	noErr(t, err, "read base calc.go")
	noErr(t, os.WriteFile(filepath.Join(w1.Worktree.Path, "pkg", "calc.go"),
		[]byte(strings.Replace(string(orig), "return x + 1", "return x + 42", 1)), 0o644), "edit in CoW workspace")

	// Before acceptance landing, base repo remains unmodified.
	baseBefore, err := os.ReadFile(filepath.Join(repoDir, "pkg", "calc.go"))
	noErr(t, err, "read base before resolve")
	if strings.Contains(string(baseBefore), "return x + 42") {
		t.Fatalf("base repo modified before task acceptance")
	}

	// ReportWork notifies typed waiter barrier.
	f.report(w1.Name, "t_cow", "updated Alpha to x + 42")
	snapAfterReport, foundSnap := h.mgr.GetSwarm(f.id)
	wantTrue(t, foundSnap && snapAfterReport != nil, "GetSwarm after report")
	if m2 := snapAfterReport.Members[w2.Name]; m2 == nil || m2.State != MemberStateWorking || m2.BlockedOnTask != "" {
		t.Fatalf("expected @w2 woken from BlockedOnTask=t_cow on ReportWork, got %+v", m2)
	}

	// Review + ResolveTask(accept) triggers continuous atomic landing.
	f.review("v1", "t_cow", false, "verified diff and tests")
	_, err = h.mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_cow",
		Outcome:      "accept",
		Reason:       "approved",
	})
	noErr(t, err, "ResolveTask accept")

	baseAfter, err := os.ReadFile(filepath.Join(repoDir, "pkg", "calc.go"))
	noErr(t, err, "read base after resolve")
	wantContains(t, string(baseAfter), "return x + 42")
	expectCommitmentEntry(t, f, "cow_task_landed", func(e BoardEntry) bool { return e.TaskName == "t_cow" }, "expected cow_task_landed commitment card")
}

func TestCoWWire_LocalCoWAutoEnvTriggerAndZeroRegressionDefault(t *testing.T) {
	t.Run("default_off_zero_regression", func(t *testing.T) {
		repoDir, _ := initSwarmCoWTestRepo(t)
		h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

		repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
		f := h.initSwarm("conv-coord-cow-def", "Default Off", "Verify default workspace stays inherit",
			func(r *InitSwarmRequest) {
				r.WorkspaceURIs = []string{repoURI}
				r.AutoDispatch = boolPtr(false)
			})
		f.tasks(
			CreateTaskRequest{Name: "t1", Purpose: "A", OwnedPaths: []string{"pkg/calc.go"}},
			CreateTaskRequest{Name: "t2", Purpose: "B", OwnedPaths: []string{"pkg/other.go"}},
		)
		w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.TaskName = "t1" })
		w2 := f.spawn("w2", RoleWorker, "", func(r *SpawnMemberRequest) { r.TaskName = "t2" })
		wantEq(t, w1.WorkspaceMode, WorkspaceInherit, "default w1 WorkspaceMode")
		wantEq(t, w2.WorkspaceMode, WorkspaceInherit, "default w2 WorkspaceMode")
	})

	t.Run("auto_same_pkg_upgrades_disjoint_stays_inherit", func(t *testing.T) {
		t.Setenv(envLocalCoW, "auto")
		repoDir, _ := initSwarmCoWTestRepo(t)
		h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

		repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
		f := h.initSwarm("conv-coord-cow-auto", "CoW Auto", "Verify NECTERE_LOCAL_COW=auto promotes shared-pkg workers",
			func(r *InitSwarmRequest) {
				r.WorkspaceURIs = []string{repoURI}
				r.AutoDispatch = boolPtr(false)
			})
		f.spawn("v1", RoleVerifier, "", parked)
		f.tasks(
			CreateTaskRequest{Name: "t_same_1", Purpose: "Edit pkg/calc.go", OwnedPaths: []string{"pkg/calc.go"}, Witnesses: []string{"v1"}},
			CreateTaskRequest{Name: "t_same_2", Purpose: "Add pkg/helper.go", OwnedPaths: []string{"pkg/helper.go"}, Witnesses: []string{"v1"}},
			CreateTaskRequest{Name: "t_disjoint", Purpose: "Add cmd/app.go", OwnedPaths: []string{"cmd/app.go"}, Witnesses: []string{"v1"}},
		)
		w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.TaskName = "t_same_1" })
		w2 := f.spawn("w2", RoleWorker, "", func(r *SpawnMemberRequest) { r.TaskName = "t_same_2" })
		w3 := f.spawn("w3", RoleWorker, "", func(r *SpawnMemberRequest) { r.TaskName = "t_disjoint" })

		wantEq(t, w1.WorkspaceMode, WorkspaceCoW, "w1 same-pkg promoted to cow")
		wantEq(t, w2.WorkspaceMode, WorkspaceCoW, "w2 same-pkg promoted to cow")
		wantEq(t, w3.WorkspaceMode, WorkspaceInherit, "w3 disjoint pkg stays inherit")
		wantTrue(t, w1.Worktree != nil && w2.Worktree != nil && w1.Worktree.Path != w2.Worktree.Path, "distinct CoW dirs")
		noErr(t, h.mgr.TeardownSwarmCoW(h.ctx, f.id), "TeardownSwarmCoW")
	})
}

func TestCoWWire_PathIndexBypassAndAutoSettleLanding(t *testing.T) {
	repoDir, _ := initSwarmCoWTestRepo(t)
	h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	t.Cleanup(func() { _ = h.mgr.CloseCoW(context.Background()) })

	repoURI := (&url.URL{Scheme: "file", Path: repoDir}).String()
	f := h.initSwarm("conv-coord-cow-autosettle", "CoW Bypass & AutoSettle", "Verify CoW bypasses local pathIndex and lands on AutoSettle acceptance",
		func(r *InitSwarmRequest) {
			r.WorkspaceURIs = []string{repoURI}
			r.AutoDispatch = boolPtr(false)
			r.AutoSettle = true
		})
	f.spawn("v1", RoleVerifier, "", parked)
	w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceCoW })
	w2 := f.spawn("w2", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceCoW })
	wantTrue(t, memberBypassesLocalPathIndex(w1), "CoW worker must bypass local pathIndex")

	// Two CoW workers can concurrently hold overlapping owned_paths without local pathIndex conflict.
	f.tasks(
		CreateTaskRequest{Name: "t_cow_1", Purpose: "Edit calc.go", OwnedPaths: []string{"pkg/calc.go"}, Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "t_cow_2", Purpose: "Also touch pkg/calc.go", OwnedPaths: []string{"pkg/calc.go"}, Witnesses: []string{"v1"}},
	)
	f.claim("t_cow_1", w1.Name)
	f.claim("t_cow_2", w2.Name)

	orig, err := os.ReadFile(filepath.Join(repoDir, "pkg", "calc.go"))
	noErr(t, err, "read base calc.go")
	noErr(t, os.WriteFile(filepath.Join(w1.Worktree.Path, "pkg", "calc.go"),
		[]byte(strings.Replace(string(orig), "return x + 1", "return x + 99", 1)), 0o644), "edit in w1 CoW workspace")

	f.report(w1.Name, "t_cow_1", "updated Alpha to x + 99")
	f.review("v1", "t_cow_1", false, "approved; triggers AutoSettle landing")

	snap := f.state()
	wantEq(t, snap.Tasks["t_cow_1"].Status, TaskStatusAccepted, "AutoSettle accepted t_cow_1")
	baseAfter, err := os.ReadFile(filepath.Join(repoDir, "pkg", "calc.go"))
	noErr(t, err, "read base after AutoSettle")
	wantContains(t, string(baseAfter), "return x + 99")
	expectCommitmentEntry(t, f, "cow_task_landed", func(e BoardEntry) bool { return e.TaskName == "t_cow_1" }, "expected cow_task_landed on AutoSettle")
}
