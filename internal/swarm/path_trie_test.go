package swarm

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestOwnedPathsEnvelopeNarrowingAndGlobs(t *testing.T) {
	// 1. Forbidden absolute paths & traversal fail closed.
	for _, raw := range []string{
		"", "   ", "/etc/passwd", "file:///usr/local/repo/a.go", `C:\repo\a.go`,
		"../secret.go", "internal/swarm/../../etc/passwd", "internal/swarm/../server/usage.go", "internal/\x00evil.go",
	} {
		_, err := func() (string, error) { c, _, e := SanitizePathPattern(raw); return c, e }()
		wantErr(t, err, "")
		wantTrue(t, !pathCoveredByEnvelope(raw, []string{"."}), "pathCoveredByEnvelope(%q) must fail closed", raw)
	}

	// 2. Wildcards & partial globs collapse conservatively.
	for _, tc := range []struct {
		raw, want string
		wantGlob  bool
	}{
		{"internal/swarm/engine.go", "internal/swarm/engine.go", false},
		{"./internal/swarm/", "internal/swarm", false},
		{"internal/swarm/**", "internal/swarm", false},
		{"internal/swarm/*", "internal/swarm", false},
		{"internal/swarm/*_test.go", "internal/swarm", true},
		{"internal/*/engine.go", "internal", true},
		{"internal/swarm/file[0-9].go", "internal/swarm", true},
		{"internal/{swarm,server}/x.go", "internal", true},
		{"*.go", ".", true},
		{".", ".", false},
		{"**", ".", false},
	} {
		got, collapsed, err := SanitizePathPattern(tc.raw)
		noErr(t, err, tc.raw)
		wantTrue(t, got == tc.want && collapsed == tc.wantGlob, "SanitizePathPattern(%q) = (%q,%v), want (%q,%v)", tc.raw, got, collapsed, tc.want, tc.wantGlob)
	}

	// 3. Collapsed glob conflicts with exact file inside collapsed directory.
	idx := newPathLeaseIndex()
	ws := []string{"file:///repo/nectere"}
	c1, err := idx.TryAcquire(ws, pathLeaseRequest{RootSwarmID: "s0", SwarmID: "s0", TaskName: "t_glob", Assignee: "w1", OwnedPaths: []string{"internal/swarm/*_test.go"}})
	wantTrue(t, err == nil && c1 == nil, "TryAcquire t_glob: conf=%+v err=%v", c1, err)
	c2, err := idx.TryAcquire(ws, pathLeaseRequest{RootSwarmID: "s0", SwarmID: "s0", TaskName: "t_exact", Assignee: "w2", OwnedPaths: []string{"internal/swarm/engine_test.go"}})
	wantTrue(t, err == nil && c2 != nil && c2.TaskName == "t_glob", "expected glob conflict, got conf=%+v err=%v", c2, err)

	// 4. PathEnvelope narrowing fail-closed checks (including sibling prefix & globs).
	env := []string{"internal/swarm/**"}
	wantTrue(t, pathCoveredByEnvelope("internal/swarm/engine.go", env), "inside env")
	wantTrue(t, pathCoveredByEnvelope("internal/swarm", env), "dir inside env")
	wantTrue(t, !pathCoveredByEnvelope("internal/swarm2/engine.go", env), "sibling prefix must not match")
	wantTrue(t, !pathCoveredByEnvelope("internal/server/usage.go", env), "unrelated dir must not match")
	wantTrue(t, !pathCoveredByEnvelope("internal/swarm/*_test.go", []string{"internal/swarm/engine_test.go"}), "wider glob must not fit narrow file")
	_, envErr := ValidatePathEnvelope([]string{"src/*.go"}, nil)
	wantErr(t, envErr)
	wantTrue(t, !pathCoveredByEnvelope("src/other.go", []string{"src/*.go"}), "non-trailing glob envelope must not match")
	gotEnv, err := ValidatePathEnvelope([]string{"internal/swarm/**"}, []string{"internal/**"})
	noErr(t, err, "narrow envelope")
	wantTrue(t, len(gotEnv) == 1 && gotEnv[0] == "internal/swarm", "gotEnv=%v", gotEnv)

	// 5. Child depth>0 on WorkspaceInherit requires non-empty OwnedPaths unless ReadOnly=true.
	for _, tc := range []struct {
		owned, read []string
		ro          bool
		wsMode      string
		wantOK      bool
	}{
		{nil, nil, false, WorkspaceInherit, false},
		{nil, []string{"internal/swarm/types.go"}, true, WorkspaceInherit, true},
		{nil, nil, false, WorkspaceWorktree, true},
		{[]string{"internal/swarm/types.go"}, nil, true, WorkspaceInherit, false},
	} {
		_, _, err := ValidateTaskPathsAgainstEnvelope("c1", tc.owned, tc.read, tc.ro, 1, env, tc.wsMode, true)
		wantEq(t, err == nil, tc.wantOK, fmt.Sprintf("ValidateTaskPaths(%+v)", tc))
	}
}

func TestPathTrie_LineageExemptionAllowParallelBranchAndWorkspaces(t *testing.T) {
	idx := newPathLeaseIndex()
	wsA := []string{"file:///tmp/repo-a/"}
	wsB := []string{"file:///tmp/repo-b"}
	anc0 := []TaskRef{{SwarmID: "s0", TaskName: "t_parent"}}
	anc1 := []TaskRef{{SwarmID: "s0", TaskName: "t_parent"}, {SwarmID: "s1", TaskName: "c1"}}

	for _, tc := range []struct {
		ws          []string
		swm, tn, w  string
		anc         []TaskRef
		path        string
		wantConfSwm string // "" = no conflict, "*" = any conflict, "swm/task" = exact conflict
	}{
		{wsA, "s0", "t_parent", "w_cap", nil, "capacity/**", ""},
		{wsA, "s1", "c1", "sub1", anc0, "capacity/core.go", ""},
		{wsA, "s2", "c1", "sub2", anc0, "capacity/views.go", ""},
		{wsA, "s2", "c2", "sub3", anc0, "capacity/core.go", "s1/c1"},
		{wsA, "s0", "t_other", "w_other", nil, "capacity/core.go", "*"},
		{wsB, "s9", "t_other_repo", "w9", nil, "capacity/core.go", ""},
		{wsA, "s1_1", "gc1", "gsub1", anc1, "capacity/core.go", ""},
	} {
		c, err := idx.TryAcquire(tc.ws, pathLeaseRequest{
			RootSwarmID: "s0", SwarmID: tc.swm, AncestorTasks: tc.anc, TaskName: tc.tn, Assignee: tc.w, OwnedPaths: []string{tc.path},
		})
		noErr(t, err, tc.swm+"/"+tc.tn)
		switch tc.wantConfSwm {
		case "":
			wantTrue(t, c == nil, "%s/%s unexpected conflict %+v", tc.swm, tc.tn, c)
		case "*":
			wantTrue(t, c != nil, "%s/%s expected conflict", tc.swm, tc.tn)
		default:
			wantTrue(t, c != nil && c.SwarmID+"/"+c.TaskName == tc.wantConfSwm, "%s/%s got conf=%+v want %s", tc.swm, tc.tn, c, tc.wantConfSwm)
		}
	}
}

func TestPathTrie_C3DowngradeReviewPinWriterPreferenceAndCleanup(t *testing.T) {
	idx := newPathLeaseIndex()
	ws := []string{"file:///repo/app"}
	req := func(task, assignee string, owned, read []string) pathLeaseRequest {
		return pathLeaseRequest{RootSwarmID: "s0", SwarmID: "s0", TaskName: task, Assignee: assignee, OwnedPaths: owned, ReadPaths: read}
	}

	c, err := idx.TryAcquire(ws, req("t1", "w1", []string{"pkg/api.go"}, nil))
	wantTrue(t, err == nil && c == nil, "t1 acquire: %+v %v", c, err)
	c, err = idx.TryAcquire(ws, req("r1", "w_r1", nil, []string{"pkg/api.go"}))
	wantTrue(t, err == nil && c != nil && c.TaskName == "t1", "r1 blocked by t1: %+v %v", c, err)

	wantTrue(t, len(idx.DowngradeWriteToReviewPin("s0", "t1")) > 0, "expected affected swarms")
	c, err = idx.TryAcquire(ws, req("r1", "w_r1", nil, []string{"pkg/api.go"}))
	wantTrue(t, err == nil && c == nil, "r1 unblocked under review_pin: %+v %v", c, err)
	c, err = idx.TryAcquire(ws, req("w2", "w2", []string{"pkg/api.go"}, nil))
	wantTrue(t, err == nil && c != nil, "w2 blocked by review_pin/reader: %+v %v", c, err)

	acq, conf, _, err := idx.ReclaimOrQueueWrite(ws, req("t1", "w1", []string{"pkg/api.go"}, nil))
	wantTrue(t, err == nil && !acq && conf != nil && conf.TaskName == "r1", "reclaim blocked by r1: acq=%v conf=%+v err=%v", acq, conf, err)
	wantEq(t, idx.PendingWriterCount("s0"), 1, "PendingWriterCount")
	acq, _, _, err = idx.ReclaimOrQueueWrite(ws, req("t1", "w1", []string{"pkg/api.go"}, nil))
	wantTrue(t, err == nil && !acq && idx.PendingWriterCount("s0") == 1, "idempotent pendingWriters=1")

	c, err = idx.TryAcquire(ws, req("r2", "w_r2", nil, []string{"pkg/api.go"}))
	wantTrue(t, err == nil && c != nil && c.Pending && c.TaskName == "t1", "writer preference blocks r2: %+v %v", c, err)

	idx.DowngradeWriteToReviewPin("s0", "r1")
	acq, conf, _, err = idx.ReclaimOrQueueWrite(ws, req("t1", "w1", []string{"pkg/api.go"}, nil))
	wantTrue(t, err == nil && acq && conf == nil && idx.PendingWriterCount("s0") == 0, "t1 reclaim after r1: acq=%v conf=%+v err=%v", acq, conf, err)

	idx.DowngradeWriteToReviewPin("s0", "t1")
	acq, conf, _, err = idx.ReclaimOrQueueWrite(ws, req("t1", "w1", []string{"pkg/api.go"}, nil))
	wantTrue(t, err == nil && acq && conf == nil, "self review_pin drop without deadlock: acq=%v conf=%+v err=%v", acq, conf, err)

	idx.ReleaseSwarm("s0")
	stats := idx.Stats()
	rootCount, taskCount := stats.Workspaces, stats.Tasks
	wantTrue(t, rootCount == 0 && taskCount == 0, "expected pruned trie, got roots=%d tasks=%d", rootCount, taskCount)
}

func TestPathTrie_ConcurrentRace(t *testing.T) {
	idx := newPathLeaseIndex()
	ws := []string{"file:///repo/race"}
	var wg sync.WaitGroup
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			tn := fmt.Sprintf("task_%d", id)
			req := pathLeaseRequest{
				RootSwarmID: "s0", SwarmID: "s0", TaskName: tn, Assignee: fmt.Sprintf("w%d", id),
				OwnedPaths: []string{fmt.Sprintf("pkg/bucket_%d/file.go", id%4)},
			}
			for iter := 0; iter < 50; iter++ {
				_, _ = idx.CheckConflict(ws, req)
				if c, _ := idx.TryAcquire(ws, req); c == nil {
					idx.DowngradeWriteToReviewPin("s0", tn)
					_, _, _, _ = idx.ReclaimOrQueueWrite(ws, req)
					idx.ReleaseTask("s0", tn)
				}
			}
		}(g)
	}
	wg.Wait()
	idx.ReleaseSwarm("s0")
}

func TestPathLeaseModeDowngradeToReadWithWaitingPaths(t *testing.T) {
	h := newTestHarness(t, withTiming(30*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("conv-coord-c3", "C3 Downgrade & WaitingPaths Test",
		"Verify downgrade_to_read_on_report, concurrent ReadPaths, review_pin, and waiting_paths drain",
		func(r *InitSwarmRequest) { r.AutoSettle = true; r.MaxAutoRework = 2; r.AutoDispatch = boolPtr(false) })
	wantEq(t, f.snap.PathLeaseMode, PathLeaseModeDowngradeToReadOnReport, "default PathLeaseMode")

	f.spawnMixed(nil,
		SpawnMemberRequest{Name: "v1", Role: RoleVerifier, Brief: "Verifier 1", StartParked: true},
		SpawnMemberRequest{Name: "v2", Role: RoleVerifier, Brief: "Verifier 2", StartParked: true},
		SpawnMemberRequest{Name: "w1", Role: RoleWorker, Brief: "Writer 1"},
		SpawnMemberRequest{Name: "w2", Role: RoleWorker, Brief: "Reader 1", StartParked: true},
		SpawnMemberRequest{Name: "w3", Role: RoleWorker, Brief: "Writer/Reader 2", StartParked: true},
	)
	f.tasks(
		CreateTaskRequest{Name: "t1", Purpose: "Edit pkg/core", OwnedPaths: []string{"pkg/core"}, Witnesses: []string{"v1", "v2"}},
		CreateTaskRequest{Name: "t_read", Purpose: "Read pkg/core concurrently during review", ReadPaths: []string{"pkg/core"}, ReadOnly: true, Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "t_writer2", Purpose: "Competing writer on pkg/core", OwnedPaths: []string{"pkg/core/sub.go"}, Witnesses: []string{"v1"}},
	)
	for _, bad := range []string{"/etc/passwd", "../escape.go"} {
		_, err := h.mgr.CreateTask(CreateTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "t_bad", Purpose: "bad", OwnedPaths: []string{bad}})
		wantErr(t, err)
	}

	f.claim("t1", "w1")
	_, err := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_read", Assignee: "w2"})
	wantErr(t, err, "owned_paths lease conflict")

	// This test assigns the writer explicitly. Start automatic dispatch only
	// after its conflicting reader has been checked.
	active := f.live()
	active.mu.Lock()
	mutateMetadataForTest(active, func(st *SwarmSnapshot) { st.AutoDispatch = true })
	active.mu.Unlock()
	f.report("w1", "t1", "v1 deliverable")
	waitFor(t, 2*time.Second, "t_read auto-dispatched under t1 review_pin", func() bool {
		st, ok := h.mgr.GetSwarm(f.id)
		return ok && st.Tasks["t_read"].Status == TaskStatusActive
	})
	_, err = h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_writer2", Assignee: "w3"})
	wantErr(t, err, "owned_paths lease conflict")

	revRec := f.review("v1", "t1", true, "Needs nil check on line 42")
	wantTrue(t, revRec.Status == TaskStatusWaitingPaths && revRec.PendingReclaim != nil && revRec.PendingReclaim.Assignee == "w1",
		"expected waiting_paths for w1, got %+v", revRec)
	wantEq(t, h.mgr.pathIndex.PendingWriterCount(f.id), 1, "PendingWriterCount")

	f.task("t_read2", "Late reader", func(r *CreateTaskRequest) {
		r.ReadPaths = []string{"pkg/core"}
		r.ReadOnly = true
		r.Witnesses = []string{"v1"}
	})
	_, err = h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_read2", Assignee: "w3"})
	wantErr(t, err, "owned_paths lease conflict")

	f.report(f.state().Tasks["t_read"].Assignee, "t_read", "read report")
	waitFor(t, 2*time.Second, "t1 drained from waiting_paths to active gen 2", func() bool {
		st, ok := h.mgr.GetSwarm(f.id)
		return ok && st.Tasks["t1"].Status == TaskStatusActive && st.Tasks["t1"].Generation == 2 && st.Tasks["t1"].PendingReclaim == nil
	})
	wantEq(t, h.mgr.pathIndex.PendingWriterCount(f.id), 0, "PendingWriterCount after drain")

	live, _ := h.mgr.getLiveShallow(f.id)
	live.mu.Lock()
	live.depth = 1
	mutateMetadataForTest(live, func(st *SwarmSnapshot) {
		st.Lineage = &SwarmLineage{RootSwarmID: f.id, Depth: 1, PathEnvelope: []string{"pkg/core"}}
	})
	live.mu.Unlock()

	_, escErr := h.mgr.CreateTask(CreateTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "t_escape_env", Purpose: "Escape", OwnedPaths: []string{"pkg/other"}})
	wantErr(t, escErr)
	f.task("t_child_empty", "Empty owned paths in child")
	_, empErr := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_child_empty", Assignee: "w3"})
	wantErr(t, empErr)
}

func TestPathLeaseModeHoldAndReleaseOptIn(t *testing.T) {
	t.Run("hold_through_review", func(t *testing.T) {
		h := newTestHarness(t, withTiming(30*time.Millisecond, 10*time.Millisecond))
		f := h.initSwarm("conv-coord-hold", "Hold Through Review", "Verify hold_through_review",
			func(r *InitSwarmRequest) { r.PathLeaseMode = PathLeaseModeHoldThroughReview })
		f.spawnMixed(nil,
			SpawnMemberRequest{Name: "v1", Role: RoleVerifier, Brief: "Verifier", StartParked: true},
			SpawnMemberRequest{Name: "w1", Role: RoleWorker, Brief: "Writer"},
			SpawnMemberRequest{Name: "w2", Role: RoleWorker, Brief: "Reader"},
		)
		f.tasks(
			CreateTaskRequest{Name: "t_hold", Purpose: "Write pkg/hold", OwnedPaths: []string{"pkg/hold"}, Witnesses: []string{"v1"}},
			CreateTaskRequest{Name: "t_rd", Purpose: "Read pkg/hold", ReadPaths: []string{"pkg/hold"}, ReadOnly: true, Witnesses: []string{"v1"}},
		)
		f.claim("t_hold", "w1")
		f.report("w1", "t_hold", "hold out")

		_, err := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_rd", Assignee: "w2"})
		wantErr(t, err, "owned_paths lease conflict")
		f.review("v1", "t_hold", false, "LGTM")
		f.resolve("t_hold", "accept", "ok")
		f.claim("t_rd", "w2")
	})

	t.Run("release_on_report", func(t *testing.T) {
		h := newTestHarness(t, withTiming(30*time.Millisecond, 10*time.Millisecond))
		f := h.initSwarm("conv-coord-rel", "Release On Report", "Verify release_on_report",
			func(r *InitSwarmRequest) { r.PathLeaseMode = PathLeaseModeReleaseOnReport })
		f.spawnMixed(nil,
			SpawnMemberRequest{Name: "v1", Role: RoleVerifier, Brief: "Verifier", StartParked: true},
			SpawnMemberRequest{Name: "w1", Role: RoleWorker, Brief: "Writer 1"},
			SpawnMemberRequest{Name: "w2", Role: RoleWorker, Brief: "Writer 2"},
		)
		f.tasks(
			CreateTaskRequest{Name: "t_rel1", Purpose: "Write pkg/rel", OwnedPaths: []string{"pkg/rel"}, Witnesses: []string{"v1"}},
			CreateTaskRequest{Name: "t_rel2", Purpose: "Second writer pkg/rel", OwnedPaths: []string{"pkg/rel"}, Witnesses: []string{"v1"}},
		)
		f.claim("t_rel1", "w1")
		f.report("w1", "t_rel1", "rel1 out")

		f.claim("t_rel2", "w2")
		f.review("v1", "t_rel1", true, "Retry needed")
		resRec := f.resolve("t_rel1", "reject", "rework", func(r *ResolveTaskRequest) { r.AutoReclaim = true })
		wantTrue(t, resRec.Status == TaskStatusWaitingPaths && resRec.PendingReclaim != nil, "expected waiting_paths: %+v", resRec)

		f.report("w2", "t_rel2", "rel2 out")
		waitFor(t, 2*time.Second, "t_rel1 drained to active gen 2", func() bool {
			st, ok := h.mgr.GetSwarm(f.id)
			return ok && st.Tasks["t_rel1"].Status == TaskStatusActive && st.Tasks["t_rel1"].Generation == 2
		})
	})
}

func TestPathTrie_ReadBypassPendingWriterBlockedOnReviewPin(t *testing.T) {
	idx := newPathLeaseIndex()
	ws := []string{"file:///repo/nectere"}

	// Writer acquires pkg/a/file.go and downgrades to ReviewPin upon reporting.
	c1, err := idx.TryAcquire(ws, pathLeaseRequest{RootSwarmID: "s0", SwarmID: "s0", TaskName: "t_pin", Assignee: "w1", OwnedPaths: []string{"pkg/a/file.go"}})
	wantTrue(t, err == nil && c1 == nil, "TryAcquire t_pin: conf=%+v err=%v", c1, err)
	idx.DowngradeWriteToReviewPin("s0", "t_pin")

	// A pending writer queues behind the ReviewPin on the exact file.
	acq, cWrite, _, err := idx.ReclaimOrQueueWrite(ws, pathLeaseRequest{RootSwarmID: "s0", SwarmID: "s0", TaskName: "t_write", Assignee: "w2", OwnedPaths: []string{"pkg/a/file.go"}})
	wantTrue(t, err == nil && !acq && cWrite != nil && cWrite.TaskName == "t_pin", "expected ReviewPin conflict on t_write, got acq=%v conf=%+v err=%v", acq, cWrite, err)

	// New read-only leases MUST bypass pendingWriters blocked solely on ReviewPin (exact file + parent/sibling).
	cRead1, err := idx.TryAcquire(ws, pathLeaseRequest{RootSwarmID: "s0", SwarmID: "s0", TaskName: "t_rd_exact", Assignee: "w3", ReadPaths: []string{"pkg/a/file.go"}})
	wantTrue(t, err == nil && cRead1 == nil, "expected read bypass on exact path, got %+v err=%v", cRead1, err)
	cRead2, err := idx.TryAcquire(ws, pathLeaseRequest{RootSwarmID: "s0", SwarmID: "s0", TaskName: "t_rd_parent", Assignee: "w4", ReadPaths: []string{"pkg/a"}})
	wantTrue(t, err == nil && cRead2 == nil, "expected read bypass on parent dir, got %+v err=%v", cRead2, err)

	// Once the ReviewPin drops while t_rd_exact is still reading, t_write is now blocked by a
	// normal active reader — writer preference MUST resume and block new readers.
	idx.DropReviewPin("s0", "t_pin")
	cRead3, err := idx.TryAcquire(ws, pathLeaseRequest{RootSwarmID: "s0", SwarmID: "s0", TaskName: "t_rd_after", Assignee: "w5", ReadPaths: []string{"pkg/a/file.go"}})
	wantTrue(t, err == nil && cRead3 != nil && cRead3.TaskName == "t_write", "expected writer preference after ReviewPin drop, got %+v err=%v", cRead3, err)
}

func TestPathTrie_InspectReviewPinIncludesCrossSwarmWaitingTasks(t *testing.T) {
	idx := newPathLeaseIndex()
	ws := []string{"file:///repo/nectere"}

	c1, err := idx.TryAcquire(ws, pathLeaseRequest{RootSwarmID: "s0", SwarmID: "s1", TaskName: "t_pin", Assignee: "w1", OwnedPaths: []string{"pkg/shared/api.go"}})
	wantTrue(t, err == nil && c1 == nil, "TryAcquire t_pin: conf=%+v err=%v", c1, err)
	idx.DowngradeWriteToReviewPin("s1", "t_pin")

	// Sibling swarm registers both a waiting writer and a waiting reader; same-swarm registers a waiting writer.
	idx.RegisterWaitingTask(ws, pathLeaseRequest{RootSwarmID: "s0", SwarmID: "s2", TaskName: "w_sib_write", OwnedPaths: []string{"pkg/shared/api.go"}})
	idx.RegisterWaitingTask(ws, pathLeaseRequest{RootSwarmID: "s0", SwarmID: "s2", TaskName: "w_sib_read", ReadPaths: []string{"pkg/shared/api.go"}})
	idx.RegisterWaitingTask(ws, pathLeaseRequest{RootSwarmID: "s0", SwarmID: "s1", TaskName: "w_same_write", OwnedPaths: []string{"pkg/shared/api.go"}})

	hasPin, pinnedPaths, blockedWriters := idx.InspectReviewPin("s1", "t_pin")
	wantTrue(t, hasPin && len(pinnedPaths) == 1 && pinnedPaths[0] == "pkg/shared/api.go", "unexpected pin state: hasPin=%v paths=%v", hasPin, pinnedPaths)
	wantTrue(t, len(blockedWriters) == 1 && blockedWriters[0] == "s2:w_sib_write", "expected only cross-swarm waiting writer, got %v", blockedWriters)
}
