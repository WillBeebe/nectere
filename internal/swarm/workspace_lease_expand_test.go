package swarm

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
)

func TestExpandTaskLease_DisjointAutoGrantSigningPersistenceAndZeroWake(t *testing.T) {
	dir := t.TempDir()
	wsDir := t.TempDir()
	wsURI := "file://" + wsDir
	lsStub := newStubLS(t)
	mgr, err := NewManager(lsStub, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	var wakeAttempts atomic.Int64
	mgr.waker.SetObserver(func(o swarmruntime.WakeObservation) {
		wakeAttempts.Add(1)
		mgr.onWakeObservation(o)
	})
	ctx := t.Context()

	const coordConv = "conv-coord-exp"
	parentSnap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Expand Parent Swarm",
		GoalPurpose:       "Host child with envelope",
		CoordinatorConvID: coordConv,
		WorkspaceURIs:     []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm parent: %v", err)
	}
	pid := parentSnap.SwarmID
	pWorker, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: pid, CallerConvID: coordConv, Name: "p-w1", Role: RoleWorker, Brief: "Parent worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember p-w1: %v", err)
	}
	pWit, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: pid, CallerConvID: coordConv, Name: "p-v1", Role: RoleVerifier, Brief: "Parent witness", StartParked: true,
	})
	if err != nil {
		t.Fatalf("SpawnMember p-v1: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: pid, CallerConvID: coordConv, Name: "t_parent", Purpose: "Delegate pkg work",
		OwnedPaths: []string{"pkg/**", "other/**"}, Witnesses: []string{pWit.Name},
	}); err != nil {
		t.Fatalf("CreateTask t_parent: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: pid, CallerConvID: coordConv, TaskName: "t_parent", Assignee: pWorker.Name, Witnesses: []string{pWit.Name},
	}); err != nil {
		t.Fatalf("ClaimTask t_parent: %v", err)
	}

	childCoord := pWorker.ConversationID
	childSnap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Child Envelope Swarm",
		GoalPurpose:       "Test self-service ExpandTaskLease",
		CoordinatorConvID: childCoord,
		ParentSwarmID:     pid,
		ParentTaskName:    "t_parent",
		PathEnvelope:      []string{"pkg/**"},
		WorkspaceURIs:     []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm child: %v", err)
	}
	sid := childSnap.SwarmID
	w1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: childCoord, Name: "w1", Role: RoleWorker, Brief: "Worker 1"})
	w2, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: childCoord, Name: "w2", Role: RoleWorker, Brief: "Worker 2"})
	v1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: childCoord, Name: "v1", Role: RoleVerifier, Brief: "Witness 1", StartParked: true})
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: childCoord, Name: "t1", Purpose: "Implement pkg/a",
		OwnedPaths: []string{"pkg/a.go"}, Witnesses: []string{v1.Name},
	}); err != nil {
		t.Fatalf("CreateTask t1: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: childCoord, TaskName: "t1", Assignee: w1.Name, Witnesses: []string{v1.Name},
	}); err != nil {
		t.Fatalf("ClaimTask t1: %v", err)
	}

	wakesBefore := wakeAttempts.Load()
	start := time.Now()
	res, err := mgr.ExpandTaskLease(ExpandTaskLeaseRequest{
		SwarmID:      sid,
		CallerConvID: w1.ConversationID,
		TaskName:     "t1",
		Paths:        []string{"pkg/a.go", "./pkg/./b.go/", `pkg\c.go`},
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("ExpandTaskLease failed: %v", err)
	}
	t.Logf("ExpandTaskLease elapsed=%v", elapsed)
	time.Sleep(15 * time.Millisecond)
	if wakesAfter := wakeAttempts.Load(); wakesAfter != wakesBefore {
		t.Fatalf("expected zero coordinator/peer wakes on self-service ExpandTaskLease, got %d extra wakes", wakesAfter-wakesBefore)
	}
	wantAdded := []string{"pkg/b.go", "pkg/c.go"}
	if !slices.Equal(res.AddedPaths, wantAdded) {
		t.Fatalf("AddedPaths = %v, want %v", res.AddedPaths, wantAdded)
	}
	wantOwned := []string{"pkg/a.go", "pkg/b.go", "pkg/c.go"}
	if !slices.Equal(res.OwnedPaths, wantOwned) {
		t.Fatalf("OwnedPaths = %v, want %v", res.OwnedPaths, wantOwned)
	}

	// Verify signed lease_expanded Commitment Card on the Two-Plane Board.
	lsChild, err := mgr.getLiveShallow(sid)
	if err != nil {
		t.Fatalf("getLiveShallow: %v", err)
	}
	_, w1Pub, ok, err := lsChild.vault.Identity(w1.Name)
	if err != nil || !ok {
		t.Fatalf("vault identity for w1: ok=%v err=%v", ok, err)
	}
	board, err := mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: sid, CallerConvID: v1.ConversationID, Format: "full"})
	if err != nil {
		t.Fatalf("ReadBoardWithOptions: %v", err)
	}
	var card *BoardEntry
	for i := range board.Entries {
		if board.Entries[i].Action == "lease_expanded" && board.Entries[i].Seq == res.BoardSeq {
			card = &board.Entries[i]
			break
		}
	}
	if card == nil {
		t.Fatalf("missing lease_expanded commitment card at seq=%d", res.BoardSeq)
	}
	if card.Kind != BoardKindCommitment || card.Channel != "task:t1" || !slices.Contains(card.Mentions, v1.Name) {
		t.Fatalf("unexpected commitment card metadata: %+v", card)
	}
	if err := VerifyLeaseExpandedEntry(*card, sid, w1Pub); err != nil {
		t.Fatalf("VerifyLeaseExpandedEntry failed: %v", err)
	}
	tampered := *card
	tampered.Meta = map[string]string{
		"generation": card.Meta["generation"], "assignee": card.Meta["assignee"],
		"added_paths": "pkg/evil.go", "owned_paths": card.Meta["owned_paths"],
		"signer_pub": card.Meta["signer_pub"], "signature": card.Meta["signature"], "timestamp": card.Meta["timestamp"],
	}
	if err := VerifyLeaseExpandedEntry(tampered, sid, w1Pub); err == nil {
		t.Fatalf("expected tampered lease_expanded card to fail verification")
	}

	// Reboot fresh Manager and confirm OwnedPaths + pathIndex locks survived persistence.
	mgr.Close()
	mgr2, err := NewManager(lsStub, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(reboot): %v", err)
	}
	defer mgr2.Close()

	snap2, ok := mgr2.GetSwarm(sid)
	if !ok || snap2.Tasks["t1"] == nil || !slices.Equal(snap2.Tasks["t1"].OwnedPaths, wantOwned) {
		t.Fatalf("expected persisted OwnedPaths %v after reboot, got %+v", wantOwned, snap2.Tasks["t1"])
	}
	if _, err := mgr2.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: childCoord, Name: "t_conflict_b", Purpose: "Touch expanded pkg/b.go",
		OwnedPaths: []string{"pkg/b.go"}, Witnesses: []string{v1.Name},
	}); err != nil {
		t.Fatalf("CreateTask t_conflict_b: %v", err)
	}
	if _, err := mgr2.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: childCoord, TaskName: "t_conflict_b", Assignee: w2.Name, Witnesses: []string{v1.Name},
	}); err == nil || !strings.Contains(err.Error(), "owned_paths lease conflict") {
		t.Fatalf("expected post-reboot path conflict on pkg/b.go, got: %v", err)
	}
	if _, err := mgr2.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: childCoord, Name: "t_disjoint_d", Purpose: "Touch pkg/d.go",
		OwnedPaths: []string{"pkg/d.go"}, Witnesses: []string{v1.Name},
	}); err != nil {
		t.Fatalf("CreateTask t_disjoint_d: %v", err)
	}
	if _, err := mgr2.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: childCoord, TaskName: "t_disjoint_d", Assignee: w2.Name, Witnesses: []string{v1.Name},
	}); err != nil {
		t.Fatalf("expected disjoint pkg/d.go claim to succeed, got: %v", err)
	}
}

func TestExpandTaskLease_AuthEnvelopeAndMidFilenameGlobs(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-glob", "Parent", "Parent swarm")
	pw := f.spawn("pw", RoleWorker, "")
	pv := f.spawn("pv", RoleVerifier, "")
	f.tasks(CreateTaskRequest{Name: "t_parent", Purpose: "Own all", OwnedPaths: []string{"pkg/**", "other/**"}, Witnesses: []string{pv.Name}})
	f.claim("t_parent", pw.Name)

	childCoord := pw.ConversationID
	childSnap, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title: "Child", GoalPurpose: "Envelope + globs", CoordinatorConvID: childCoord,
		ParentSwarmID: f.id, ParentTaskName: "t_parent", PathEnvelope: []string{"pkg/**"},
		WorkspaceURIs: []string{"file://" + t.TempDir()},
	})
	if err != nil {
		t.Fatalf("InitSwarm child: %v", err)
	}
	cid := childSnap.SwarmID
	w1, _ := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{SwarmID: cid, CallerConvID: childCoord, Name: "w1", Role: RoleWorker, Brief: "w1"})
	w2, _ := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{SwarmID: cid, CallerConvID: childCoord, Name: "w2", Role: RoleWorker, Brief: "w2"})
	v1, _ := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{SwarmID: cid, CallerConvID: childCoord, Name: "v1", Role: RoleVerifier, Brief: "v1", StartParked: true})
	_, _ = h.mgr.CreateTask(CreateTaskRequest{SwarmID: cid, CallerConvID: childCoord, Name: "t1", Purpose: "Work", OwnedPaths: []string{"pkg/a.go"}, Witnesses: []string{v1.Name}})
	_, _ = h.mgr.CreateTask(CreateTaskRequest{SwarmID: cid, CallerConvID: childCoord, Name: "t_unclaimed", Purpose: "Unclaimed", OwnedPaths: []string{"pkg/z.go"}, Witnesses: []string{v1.Name}})
	_, _ = h.mgr.CreateTask(CreateTaskRequest{SwarmID: cid, CallerConvID: childCoord, Name: "t_ro", Purpose: "Read only", ReadPaths: []string{"pkg/r.go"}, ReadOnly: true, Witnesses: []string{v1.Name}})
	_, _ = h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: cid, CallerConvID: childCoord, TaskName: "t1", Assignee: w1.Name, Witnesses: []string{v1.Name}})
	_, _ = h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: cid, CallerConvID: childCoord, TaskName: "t_ro", Assignee: w2.Name, Witnesses: []string{v1.Name}})

	// 1. Authorization failures.
	if _, err := h.mgr.ExpandTaskLease(ExpandTaskLeaseRequest{SwarmID: cid, CallerConvID: w2.ConversationID, TaskName: "t1", Paths: []string{"pkg/b.go"}}); err == nil {
		t.Fatalf("expected non-owner rejection")
	}
	if _, err := h.mgr.ExpandTaskLease(ExpandTaskLeaseRequest{SwarmID: cid, CallerConvID: childCoord, TaskName: "t1", Paths: []string{"pkg/b.go"}}); err == nil {
		t.Fatalf("expected coordinator rejection when coordinator does not hold active lease")
	}
	if _, err := h.mgr.ExpandTaskLease(ExpandTaskLeaseRequest{SwarmID: cid, CallerConvID: w1.ConversationID, TaskName: "t_unclaimed", Paths: []string{"pkg/z2.go"}}); err == nil {
		t.Fatalf("expected unclaimed task rejection")
	}
	if _, err := h.mgr.ExpandTaskLease(ExpandTaskLeaseRequest{SwarmID: cid, CallerConvID: w2.ConversationID, TaskName: "t_ro", Paths: []string{"pkg/r2.go"}}); err == nil {
		t.Fatalf("expected read_only task rejection")
	}

	// 2. Envelope & traversal rejections.
	for _, bad := range []string{"other/x.go", "../escape.go", "/abs/path.go", "file:///tmp/x.go"} {
		if _, err := h.mgr.ExpandTaskLease(ExpandTaskLeaseRequest{SwarmID: cid, CallerConvID: w1.ConversationID, TaskName: "t1", Paths: []string{bad}}); err == nil {
			t.Fatalf("expected envelope/safety rejection for %q", bad)
		}
	}

	// 3. Mid-filename * globs rejected cleanly instead of collapsing to directory lock.
	for _, glob := range []string{"pkg/*_test.go", "pkg/foo*.go", "*.go", "pkg/*/x.go", "pkg/file?.go", "pkg/file[0-9].go", "pkg/{a,b}.go"} {
		if _, err := h.mgr.ExpandTaskLease(ExpandTaskLeaseRequest{SwarmID: cid, CallerConvID: w1.ConversationID, TaskName: "t1", Paths: []string{glob}}); err == nil {
			t.Fatalf("expected mid-filename glob %q rejected", glob)
		}
	}

	// Confirm failed glob did NOT acquire directory lock on "pkg" — w2 can still claim pkg/unrelated.go.
	if _, err := h.mgr.CreateTask(CreateTaskRequest{SwarmID: cid, CallerConvID: childCoord, Name: "t_other", Purpose: "Disjoint", OwnedPaths: []string{"pkg/unrelated.go"}, Witnesses: []string{v1.Name}}); err != nil {
		t.Fatalf("CreateTask t_other: %v", err)
	}
	if _, err := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: cid, CallerConvID: childCoord, TaskName: "t_other", Assignee: w2.Name, Witnesses: []string{v1.Name}, AllowMultiLease: true}); err != nil {
		t.Fatalf("expected pkg/unrelated.go claim after rejected glob, got: %v", err)
	}
}

func TestExpandTaskLease_StructuredConflictAndWaitingTasks(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	ws := "file://" + t.TempDir()
	f := h.initSwarm("conv-coord-conf", "Conflict Swarm", "Verify ConflictMetadata",
		func(r *InitSwarmRequest) { r.WorkspaceURIs = []string{ws} })
	v1 := f.spawn("v1", RoleVerifier, "")
	w1 := f.spawn("w1", RoleWorker, "")
	w2 := f.spawn("w2", RoleWorker, "")
	w3 := f.spawn("w3", RoleWorker, "")
	f.tasks(
		CreateTaskRequest{Name: "t1", Purpose: "Worker 1", OwnedPaths: []string{"pkg/w1.go"}, Witnesses: []string{v1.Name}},
		CreateTaskRequest{Name: "t2", Purpose: "Active owner", OwnedPaths: []string{"pkg/active.go"}, Witnesses: []string{v1.Name}},
		CreateTaskRequest{Name: "t_pin", Purpose: "Reported review pin", OwnedPaths: []string{"pkg/pin.go"}, Witnesses: []string{v1.Name}},
		CreateTaskRequest{Name: "t_dep_src", Purpose: "Gate", OwnedPaths: []string{"pkg/src.go"}, Witnesses: []string{v1.Name}},
		CreateTaskRequest{Name: "t_wait", Purpose: "Waiting owner", OwnedPaths: []string{"pkg/waiting.go"}, DependsOn: []PendingTaskDep{{TaskName: "t_dep_src"}}, Witnesses: []string{v1.Name}},
	)
	f.claim("t1", w1.Name)
	f.claim("t2", w2.Name)
	f.claim("t_pin", w3.Name)
	f.report(w3.Name, "t_pin", "pin output")

	// Sibling swarm on same workspace owning pkg/cross.go.
	f2 := h.initSwarm("conv-coord-conf2", "Sibling Swarm", "Cross swarm",
		func(r *InitSwarmRequest) { r.WorkspaceURIs = []string{ws} })
	v2 := f2.spawn("v2", RoleVerifier, "")
	wSib := f2.spawn("wsib", RoleWorker, "")
	f2.tasks(CreateTaskRequest{Name: "t_cross", Purpose: "Cross owner", OwnedPaths: []string{"pkg/cross.go"}, Witnesses: []string{v2.Name}})
	f2.claim("t_cross", wSib.Name)

	assertConflict := func(path, wantTask, wantOwner string) {
		t.Helper()
		_, err := h.mgr.ExpandTaskLease(ExpandTaskLeaseRequest{
			SwarmID: f.id, CallerConvID: w1.ConversationID, TaskName: "t1", Paths: []string{"pkg/free.go", path},
		})
		var ce *LeaseExpansionConflictError
		if !errors.As(err, &ce) {
			t.Fatalf("path %q: expected *LeaseExpansionConflictError, got %T: %v", path, err, err)
		}
		if ce.Conflict.ConflictingTask != wantTask {
			t.Fatalf("path %q: ConflictingTask = %q, want %q", path, ce.Conflict.ConflictingTask, wantTask)
		}
		if ce.Conflict.Owner != wantOwner {
			t.Fatalf("path %q: Owner = %q, want %q", path, ce.Conflict.Owner, wantOwner)
		}
		if ce.Conflict.OverlappingPath == "" {
			t.Fatalf("path %q: expected non-empty OverlappingPath", path)
		}
		lowSug := strings.ToLower(ce.Conflict.Suggestion)
		if !strings.Contains(lowSug, "scriptum") || !strings.Contains(lowSug, "wait") {
			t.Fatalf("path %q: suggestion must mention Scriptum and wait, got %q", path, ce.Conflict.Suggestion)
		}
	}

	assertConflict("pkg/active.go", "t2", w2.Name)
	assertConflict("pkg/pin.go", "t_pin", w3.Name)
	assertConflict("pkg/waiting.go", "t_wait", "")
	assertConflict("pkg/cross.go", "t_cross", wSib.Name)

	// Confirm partial batch failure stayed atomic (pkg/free.go was NOT granted to t1).
	f.tasks(CreateTaskRequest{Name: "t_free_check", Purpose: "Check free.go unowned", OwnedPaths: []string{"pkg/free.go"}, Witnesses: []string{v1.Name}})
	f.claim("t_free_check", w3.Name)
}

func TestExpandTaskLease_IncludeMatchingPkgTests(t *testing.T) {
	wsDir := t.TempDir()
	for _, rel := range []string{"pkg/a.go", "pkg/a_test.go", "pkg/b_test.go", "other/c_test.go"} {
		full := filepath.Join(wsDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte("package p\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-pkgtest", "PkgTest Swarm", "IncludeMatchingPkgTests",
		func(r *InitSwarmRequest) { r.WorkspaceURIs = []string{"file://" + wsDir} })
	v1 := f.spawn("v1", RoleVerifier, "")
	w1 := f.spawn("w1", RoleWorker, "")
	w2 := f.spawn("w2", RoleWorker, "")
	f.tasks(
		CreateTaskRequest{Name: "t1", Purpose: "Own pkg/a.go", OwnedPaths: []string{"pkg/a.go"}, Witnesses: []string{v1.Name}},
		CreateTaskRequest{Name: "t_sib", Purpose: "Own pkg/b_test.go", OwnedPaths: []string{"pkg/b_test.go"}, Witnesses: []string{v1.Name}},
	)
	f.claim("t1", w1.Name)
	f.claim("t_sib", w2.Name)

	res, err := h.mgr.ExpandTaskLease(ExpandTaskLeaseRequest{
		SwarmID:                 f.id,
		CallerConvID:            w1.ConversationID,
		TaskName:                "t1",
		IncludeMatchingPkgTests: true,
	})
	if err != nil {
		t.Fatalf("ExpandTaskLease IncludeMatchingPkgTests: %v", err)
	}
	if !slices.Equal(res.AddedPaths, []string{"pkg/a_test.go"}) {
		t.Fatalf("expected only unowned same-package pkg/a_test.go, got AddedPaths=%v", res.AddedPaths)
	}
	if !slices.Equal(res.OwnedPaths, []string{"pkg/a.go", "pkg/a_test.go"}) {
		t.Fatalf("OwnedPaths = %v, want [pkg/a.go pkg/a_test.go]", res.OwnedPaths)
	}
}

func TestPathTrie_TryExpandWritePathsAndSanitizeExpandedPaths(t *testing.T) {
	if _, err := workspace.SanitizeExpandedPaths([]string{"internal/swarm/*_test.go"}, []string{"internal/**"}); err == nil {
		t.Fatalf("expected SanitizeExpandedPaths to reject mid-filename glob")
	}
	clean, err := workspace.SanitizeExpandedPaths([]string{"./internal/swarm/foo.go", "internal/swarm/bar_test.go"}, []string{"internal/**"})
	if err != nil || !slices.Equal(clean, []string{"internal/swarm/foo.go", "internal/swarm/bar_test.go"}) {
		t.Fatalf("SanitizeExpandedPaths = (%v, %v)", clean, err)
	}

	idx := newPathLeaseIndex()
	ws := []string{"file:///repo/nectere"}
	req1 := pathLeaseRequest{RootSwarmID: "s0", SwarmID: "s0", TaskName: "t1", Assignee: "w1", OwnedPaths: []string{"pkg/a.go"}, ReadPaths: []string{"pkg/b.go"}}
	if c, err := idx.TryAcquire(ws, req1); err != nil || c != nil {
		t.Fatalf("TryAcquire req1: c=%+v err=%v", c, err)
	}
	if c, err := idx.TryAcquire(ws, pathLeaseRequest{RootSwarmID: "s0", SwarmID: "s0", TaskName: "t2", Assignee: "w2", OwnedPaths: []string{"pkg/other.go"}}); err != nil || c != nil {
		t.Fatalf("TryAcquire t2: c=%+v err=%v", c, err)
	}
	idx.RegisterWaitingTask(ws, pathLeaseRequest{RootSwarmID: "s0", SwarmID: "s0", TaskName: "t_wait", OwnedPaths: []string{"pkg/waiting.go"}})

	// Self-owned pkg/b.go read lease promotes cleanly; pkg/waiting.go conflicts with waiting task.
	if _, conf, err := idx.TryExpandWritePaths(ws, req1, []string{"pkg/free.go", "pkg/waiting.go"}); err != nil || conf == nil || conf.TaskName != "t_wait" {
		t.Fatalf("expected waiting task conflict t_wait, got conf=%+v err=%v", conf, err)
	}
	added, conf, err := idx.TryExpandWritePaths(ws, req1, []string{"pkg/b.go", "pkg/free.go"})
	if err != nil || conf != nil || !slices.Equal(added, []string{"pkg/b.go", "pkg/free.go"}) {
		t.Fatalf("TryExpandWritePaths promotion/disjoint: added=%v conf=%+v err=%v", added, conf, err)
	}
}

type leaseExpandBoardFault struct {
	SwarmStateStore
}

func (f leaseExpandBoardFault) AppendBoard(e model.BoardEntry) error {
	if e.Action == "lease_expanded" {
		return errors.New("injected lease_expanded board failure")
	}
	return f.SwarmStateStore.AppendBoard(e)
}

func TestExpandTaskLease_RollbackOnBoardFailureAndInFlightOp(t *testing.T) {
	wsDir := t.TempDir()
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-rollback", "Rollback Swarm", "Verify atomic rollback",
		func(r *InitSwarmRequest) { r.WorkspaceURIs = []string{"file://" + wsDir} })
	v1 := f.spawn("v1", RoleVerifier, "")
	w1 := f.spawn("w1", RoleWorker, "")
	w2 := f.spawn("w2", RoleWorker, "")
	f.tasks(CreateTaskRequest{Name: "t1", Purpose: "Own pkg/a.go", OwnedPaths: []string{"pkg/a.go"}, Witnesses: []string{v1.Name}})
	f.claim("t1", w1.Name)

	ls := f.live()
	ls.mu.Lock()
	tok, owned, err := ls.aggregate.AcquireTaskOperation("t1", 0)
	if err != nil {
		ls.mu.Unlock()
		t.Fatalf("AcquireTaskOperation: %v", err)
	}
	ls.mu.Unlock()

	if _, err := h.mgr.ExpandTaskLease(ExpandTaskLeaseRequest{
		SwarmID: f.id, CallerConvID: w1.ConversationID, TaskName: "t1", Paths: []string{"pkg/b.go"},
	}); err == nil || !strings.Contains(err.Error(), "already in progress") {
		t.Fatalf("expected in-flight op error, got %v", err)
	}

	ls.mu.Lock()
	ls.aggregate.ReleaseTaskOperation("t1", tok, owned)
	origStore := ls.ensureStateStoreLocked()
	ls.stateStore = leaseExpandBoardFault{SwarmStateStore: origStore}
	ls.mu.Unlock()

	if _, err := h.mgr.ExpandTaskLease(ExpandTaskLeaseRequest{
		SwarmID: f.id, CallerConvID: w1.ConversationID, TaskName: "t1", Paths: []string{"pkg/b.go"},
	}); err == nil || !strings.Contains(err.Error(), "injected lease_expanded board failure") {
		t.Fatalf("expected injected board append failure, got %v", err)
	}

	// Verify neither aggregate OwnedPaths nor PathIndex retained pkg/b.go.
	ls.mu.Lock()
	rec := ls.aggregate.Task("t1")
	ls.stateStore = origStore
	ls.mu.Unlock()
	if !slices.Equal(rec.OwnedPaths, []string{"pkg/a.go"}) {
		t.Fatalf("expected OwnedPaths unchanged after board failure, got %v", rec.OwnedPaths)
	}
	f.tasks(CreateTaskRequest{Name: "t2", Purpose: "Claim pkg/b.go after rollback", OwnedPaths: []string{"pkg/b.go"}, Witnesses: []string{v1.Name}})
	f.claim("t2", w2.Name)
}

func newStubLS(t *testing.T) lsclient.API {
	t.Helper()
	return newTestHarness(t, withNoLS()).mgr.ls
}
