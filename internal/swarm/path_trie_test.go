package swarm

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestOwnedPathsEnvelopeNarrowingAndGlobs(t *testing.T) {
	// 1. Forbidden absolute paths & parent-directory traversal MUST fail closed.
	invalid := []string{
		"",
		"   ",
		"/etc/passwd",
		"file:///usr/local/repo/a.go",
		`C:\repo\a.go`,
		"../secret.go",
		"internal/swarm/../../etc/passwd",
		"internal/swarm/../server/usage.go",
		"internal/\x00evil.go",
	}
	for _, raw := range invalid {
		if canon, _, err := SanitizePathPattern(raw); err == nil {
			t.Fatalf("SanitizePathPattern(%q) unexpectedly succeeded -> %q", raw, canon)
		}
		if pathCoveredByEnvelope(raw, []string{"."}) {
			t.Fatalf("pathCoveredByEnvelope(%q, [\".\"]) must fail closed", raw)
		}
	}

	// 2. Trailing wildcards & non-trailing / partial globs collapse conservatively.
	cases := []struct {
		raw       string
		wantCanon string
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
	}
	for _, tc := range cases {
		got, collapsed, err := SanitizePathPattern(tc.raw)
		if err != nil {
			t.Fatalf("SanitizePathPattern(%q) err=%v", tc.raw, err)
		}
		if got != tc.wantCanon || collapsed != tc.wantGlob {
			t.Fatalf("SanitizePathPattern(%q) = (%q, %v), want (%q, %v)", tc.raw, got, collapsed, tc.wantCanon, tc.wantGlob)
		}
	}

	// 3. Collapsed glob internal/swarm/*_test.go MUST conflict with internal/swarm/engine_test.go!
	idx := newPathLeaseIndex()
	ws := []string{"file:///repo/nectere"}
	if c, err := idx.TryAcquire(ws, pathLeaseRequest{
		RootSwarmID: "s0", SwarmID: "s0", TaskName: "t_glob", Assignee: "w1",
		OwnedPaths: []string{"internal/swarm/*_test.go"},
	}); err != nil || c != nil {
		t.Fatalf("TryAcquire t_glob: conflict=%+v err=%v", c, err)
	}
	if c, err := idx.TryAcquire(ws, pathLeaseRequest{
		RootSwarmID: "s0", SwarmID: "s0", TaskName: "t_exact", Assignee: "w2",
		OwnedPaths: []string{"internal/swarm/engine_test.go"},
	}); err != nil || c == nil || c.TaskName != "t_glob" {
		t.Fatalf("expected collapsed glob internal/swarm/*_test.go to block internal/swarm/engine_test.go, got conflict=%+v err=%v", c, err)
	}

	// 4. PathEnvelope narrowing fail-closed checks (including sibling-prefix safety).
	env := []string{"internal/swarm/**"}
	if !pathCoveredByEnvelope("internal/swarm/engine.go", env) {
		t.Fatal("expected internal/swarm/engine.go inside internal/swarm/**")
	}
	if !pathCoveredByEnvelope("internal/swarm", env) {
		t.Fatal("expected internal/swarm inside internal/swarm/**")
	}
	if pathCoveredByEnvelope("internal/swarm2/engine.go", env) {
		t.Fatal("sibling prefix internal/swarm2/engine.go must NOT match internal/swarm/**")
	}
	if pathCoveredByEnvelope("internal/server/usage.go", env) {
		t.Fatal("internal/server/usage.go must NOT match internal/swarm/**")
	}
	// Narrow file envelope rejects wider collapsed glob.
	if pathCoveredByEnvelope("internal/swarm/*_test.go", []string{"internal/swarm/engine_test.go"}) {
		t.Fatal("collapsed glob internal/swarm/*_test.go -> internal/swarm must NOT fit inside narrow file envelope")
	}
	// Non-trailing glob in envelope itself MUST fail closed (preventing src/*.go -> src widening).
	if _, err := ValidatePathEnvelope([]string{"src/*.go"}, nil); err == nil {
		t.Fatal("expected ValidatePathEnvelope to reject non-trailing glob src/*.go")
	}
	if pathCoveredByEnvelope("src/other.go", []string{"src/*.go"}) {
		t.Fatal("non-trailing glob envelope src/*.go must NOT match src/other.go")
	}
	if got, err := ValidatePathEnvelope([]string{"internal/swarm/**"}, []string{"internal/**"}); err != nil || len(got) != 1 || got[0] != "internal/swarm" {
		t.Fatalf("expected valid trailing directory wildcard envelope to narrow cleanly, got (%v, %v)", got, err)
	}

	// 5. Child depth>0 on WorkspaceInherit MUST fail closed on empty OwnedPaths unless ReadOnly=true.
	if _, _, err := ValidateTaskPathsAgainstEnvelope("c1", nil, nil, false, 1, env, WorkspaceInherit, true); err == nil {
		t.Fatal("expected empty OwnedPaths at depth=1 WorkspaceInherit to fail closed")
	}
	if _, _, err := ValidateTaskPathsAgainstEnvelope("c1", nil, []string{"internal/swarm/types.go"}, true, 1, env, WorkspaceInherit, true); err != nil {
		t.Fatalf("expected ReadOnly=true child task with ReadPaths to pass, got %v", err)
	}
	if _, _, err := ValidateTaskPathsAgainstEnvelope("c1", nil, nil, false, 1, env, WorkspaceWorktree, true); err != nil {
		t.Fatalf("expected WorkspaceWorktree child task with empty OwnedPaths to pass, got %v", err)
	}
	if _, _, err := ValidateTaskPathsAgainstEnvelope("c1", []string{"internal/swarm/types.go"}, nil, true, 1, env, WorkspaceInherit, true); err == nil {
		t.Fatal("expected ReadOnly=true with non-empty OwnedPaths to fail closed")
	}
}

func TestPathTrie_LineageExemptionAllowParallelBranchAndWorkspaces(t *testing.T) {
	idx := newPathLeaseIndex()
	wsA := []string{"file:///tmp/repo-a/"}
	wsB := []string{"file:///tmp/repo-b"}

	// Root task T_parent in S0 holds exclusive write on capacity/**.
	if c, err := idx.TryAcquire(wsA, pathLeaseRequest{
		RootSwarmID: "s0", SwarmID: "s0", TaskName: "t_parent", Assignee: "w_cap",
		OwnedPaths: []string{"capacity/**"},
	}); err != nil || c != nil {
		t.Fatalf("TryAcquire parent: conflict=%+v err=%v", c, err)
	}

	// Child S1 task c1 carrying immutable AncestorTasks=[{s0, t_parent}] is EXEMPT from T_parent!
	if c, err := idx.TryAcquire(wsA, pathLeaseRequest{
		RootSwarmID:   "s0",
		SwarmID:       "s1",
		AncestorTasks: []TaskRef{{SwarmID: "s0", TaskName: "t_parent"}},
		TaskName:      "c1",
		Assignee:      "sub1",
		OwnedPaths:    []string{"capacity/core.go"},
	}); err != nil || c != nil {
		t.Fatalf("expected child s1/c1 exempt from ancestor s0/t_parent, got conflict=%+v err=%v", c, err)
	}

	// Parallel branch S2 (AllowParallelBranch=true) also descends from s0/t_parent:
	// - Disjoint path capacity/views.go MUST succeed!
	if c, err := idx.TryAcquire(wsA, pathLeaseRequest{
		RootSwarmID:   "s0",
		SwarmID:       "s2",
		AncestorTasks: []TaskRef{{SwarmID: "s0", TaskName: "t_parent"}},
		TaskName:      "c1",
		Assignee:      "sub2",
		OwnedPaths:    []string{"capacity/views.go"},
	}); err != nil || c != nil {
		t.Fatalf("expected disjoint parallel branch s2/c1 to succeed, got conflict=%+v err=%v", c, err)
	}
	// - Overlapping path capacity/core.go in S2 MUST conflict with S1/c1!
	if c, err := idx.TryAcquire(wsA, pathLeaseRequest{
		RootSwarmID:   "s0",
		SwarmID:       "s2",
		AncestorTasks: []TaskRef{{SwarmID: "s0", TaskName: "t_parent"}},
		TaskName:      "c2",
		Assignee:      "sub3",
		OwnedPaths:    []string{"capacity/core.go"},
	}); err != nil || c == nil || c.SwarmID != "s1" || c.TaskName != "c1" {
		t.Fatalf("expected parallel branch s2/c2 to conflict with s1/c1, got conflict=%+v err=%v", c, err)
	}

	// Unrelated sibling in S0 MUST conflict with parent/children on capacity/core.go.
	if c, err := idx.TryAcquire(wsA, pathLeaseRequest{
		RootSwarmID: "s0", SwarmID: "s0", TaskName: "t_other", Assignee: "w_other",
		OwnedPaths: []string{"capacity/core.go"},
	}); err != nil || c == nil {
		t.Fatalf("expected unrelated sibling s0/t_other to conflict, got conflict=%+v err=%v", c, err)
	}

	// Distinct workspace wsB MUST NOT conflict on capacity/core.go.
	if c, err := idx.TryAcquire(wsB, pathLeaseRequest{
		RootSwarmID: "s9", SwarmID: "s9", TaskName: "t_other_repo", Assignee: "w9",
		OwnedPaths: []string{"capacity/core.go"},
	}); err != nil || c != nil {
		t.Fatalf("expected distinct workspace wsB not to conflict, got conflict=%+v err=%v", c, err)
	}

	// Grandchild depth-2 S1_1 carrying AncestorTasks=[{s0, t_parent}, {s1, c1}] is exempt from both!
	if c, err := idx.TryAcquire(wsA, pathLeaseRequest{
		RootSwarmID:   "s0",
		SwarmID:       "s1_1",
		AncestorTasks: []TaskRef{{SwarmID: "s0", TaskName: "t_parent"}, {SwarmID: "s1", TaskName: "c1"}},
		TaskName:      "gc1",
		Assignee:      "gsub1",
		OwnedPaths:    []string{"capacity/core.go"},
	}); err != nil || c != nil {
		t.Fatalf("expected grandchild exempt from chain of ancestors, got conflict=%+v err=%v", c, err)
	}
}

func TestPathTrie_C3DowngradeReviewPinWriterPreferenceAndCleanup(t *testing.T) {
	idx := newPathLeaseIndex()
	ws := []string{"file:///repo/app"}

	// 1. T1 acquires exclusive write on pkg/api.go.
	if c, err := idx.TryAcquire(ws, pathLeaseRequest{
		RootSwarmID: "s0", SwarmID: "s0", TaskName: "t1", Assignee: "w1",
		OwnedPaths: []string{"pkg/api.go"},
	}); err != nil || c != nil {
		t.Fatalf("TryAcquire t1: conflict=%+v err=%v", c, err)
	}

	// While T1 holds exclusive write, reader R1 (ReadPaths) MUST be blocked.
	if c, err := idx.TryAcquire(ws, pathLeaseRequest{
		RootSwarmID: "s0", SwarmID: "s0", TaskName: "r1", Assignee: "w_r1",
		ReadPaths: []string{"pkg/api.go"},
	}); err != nil || c == nil || c.TaskName != "t1" {
		t.Fatalf("expected reader r1 blocked by active writer t1, got conflict=%+v err=%v", c, err)
	}

	// 2. T1 reports work -> downgrade exclusive write to shared review_pin read lease!
	affected := idx.DowngradeWriteToReviewPin("s0", "t1")
	if len(affected) == 0 {
		t.Fatal("expected DowngradeWriteToReviewPin to report affected swarms")
	}

	// Concurrent ReadPaths reader R1 MUST immediately unblock under review_pin!
	if c, err := idx.TryAcquire(ws, pathLeaseRequest{
		RootSwarmID: "s0", SwarmID: "s0", TaskName: "r1", Assignee: "w_r1",
		ReadPaths: []string{"pkg/api.go"},
	}); err != nil || c != nil {
		t.Fatalf("expected reader r1 to unblock once t1 downgraded to review_pin, got conflict=%+v err=%v", c, err)
	}

	// Competing writer W2 MUST stay blocked while review_pin holds disk frozen!
	if c, err := idx.TryAcquire(ws, pathLeaseRequest{
		RootSwarmID: "s0", SwarmID: "s0", TaskName: "w2", Assignee: "w2",
		OwnedPaths: []string{"pkg/api.go"},
	}); err != nil || c == nil {
		t.Fatalf("expected competing writer w2 blocked by review_pin/reader, got conflict=%+v err=%v", c, err)
	}

	// 3. T1 gets blocking dissent -> ReclaimOrQueueWrite drops T1's own review_pin,
	//    sees sibling reader R1, queues T1 idempotently in pendingWriters!
	acquired, conflict, _, err := idx.ReclaimOrQueueWrite(ws, pathLeaseRequest{
		RootSwarmID: "s0", SwarmID: "s0", TaskName: "t1", Assignee: "w1",
		OwnedPaths: []string{"pkg/api.go"},
	})
	if err != nil || acquired || conflict == nil || conflict.TaskName != "r1" {
		t.Fatalf("expected ReclaimOrQueueWrite blocked by r1 (not self review_pin!), got acquired=%v conflict=%+v err=%v", acquired, conflict, err)
	}
	if got := idx.PendingWriterCount("s0"); got != 1 {
		t.Fatalf("PendingWriterCount=%d, want 1", got)
	}
	// Idempotent retry must NOT inflate pendingWriters!
	acquired, _, _, err = idx.ReclaimOrQueueWrite(ws, pathLeaseRequest{
		RootSwarmID: "s0", SwarmID: "s0", TaskName: "t1", Assignee: "w1",
		OwnedPaths: []string{"pkg/api.go"},
	})
	if err != nil || acquired || idx.PendingWriterCount("s0") != 1 {
		t.Fatalf("expected idempotent pendingWriters=1 on retry, got acquired=%v count=%d err=%v", acquired, idx.PendingWriterCount("s0"), err)
	}

	// 4. Writer preference: brand-new reader R2 MUST be blocked while T1 is in pendingWriters!
	if c, err := idx.TryAcquire(ws, pathLeaseRequest{
		RootSwarmID: "s0", SwarmID: "s0", TaskName: "r2", Assignee: "w_r2",
		ReadPaths: []string{"pkg/api.go"},
	}); err != nil || c == nil || !c.Pending || c.TaskName != "t1" {
		t.Fatalf("expected writer-preference pendingWriters to block new reader r2, got conflict=%+v err=%v", c, err)
	}

	// 5. Existing reader R1 reports/releases -> T1 reclaims write cleanly and clears pendingWriters!
	idx.DowngradeWriteToReviewPin("s0", "r1")
	acquired, conflict, _, err = idx.ReclaimOrQueueWrite(ws, pathLeaseRequest{
		RootSwarmID: "s0", SwarmID: "s0", TaskName: "t1", Assignee: "w1",
		OwnedPaths: []string{"pkg/api.go"},
	})
	if err != nil || !acquired || conflict != nil {
		t.Fatalf("expected t1 to reclaim write once r1 released, got acquired=%v conflict=%+v err=%v", acquired, conflict, err)
	}
	if got := idx.PendingWriterCount("s0"); got != 0 {
		t.Fatalf("expected pendingWriters cleared after reclaim, got %d", got)
	}

	// 6. Self-drop without sibling readers: downgrade T1 again -> immediate reclaim MUST NOT self-deadlock!
	idx.DowngradeWriteToReviewPin("s0", "t1")
	acquired, conflict, _, err = idx.ReclaimOrQueueWrite(ws, pathLeaseRequest{
		RootSwarmID: "s0", SwarmID: "s0", TaskName: "t1", Assignee: "w1",
		OwnedPaths: []string{"pkg/api.go"},
	})
	if err != nil || !acquired || conflict != nil {
		t.Fatalf("expected self review_pin drop to reclaim immediately with zero self-deadlock, got acquired=%v conflict=%+v err=%v", acquired, conflict, err)
	}

	// 7. ReleaseSwarm prunes all leases, pendingWriters, and empty trie nodes.
	idx.ReleaseSwarm("s0")
	idx.mu.Lock()
	rootCount := len(idx.roots)
	taskCount := len(idx.byTask)
	idx.mu.Unlock()
	if rootCount != 0 || taskCount != 0 {
		t.Fatalf("expected trie completely pruned after ReleaseSwarm, got roots=%d tasks=%d", rootCount, taskCount)
	}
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
			path := fmt.Sprintf("pkg/bucket_%d/file.go", id%4)
			req := pathLeaseRequest{
				RootSwarmID: "s0", SwarmID: "s0", TaskName: tn, Assignee: fmt.Sprintf("w%d", id),
				OwnedPaths: []string{path},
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

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestPathLeaseModeDowngradeToReadWithWaitingPaths(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(30*time.Millisecond, 10*time.Millisecond)

	coordConv := "conv-coord-c3"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "C3 Downgrade & WaitingPaths Test",
		GoalPurpose:       "Verify downgrade_to_read_on_report, concurrent ReadPaths, review_pin, and waiting_paths drain",
		CoordinatorConvID: coordConv,
		AutoSettle:        true,
		MaxAutoRework:     2,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID
	if snap.PathLeaseMode != PathLeaseModeDowngradeToReadOnReport {
		t.Fatalf("expected default PathLeaseMode=%q, got %q", PathLeaseModeDowngradeToReadOnReport, snap.PathLeaseMode)
	}

	// Spawn 2 workers + 2 verifiers (block_fast triggers on first dissent under AutoSettle).
	_, err = mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Members: []SpawnMemberRequest{
			{Name: "v1", Role: RoleVerifier, Brief: "Verifier 1", StartParked: true},
			{Name: "v2", Role: RoleVerifier, Brief: "Verifier 2", StartParked: true},
			{Name: "w1", Role: RoleWorker, Brief: "Writer 1"},
			{Name: "w2", Role: RoleWorker, Brief: "Reader 1", StartParked: true},
			{Name: "w3", Role: RoleWorker, Brief: "Writer/Reader 2", StartParked: true},
		},
	})
	if err != nil {
		t.Fatalf("SpawnMembersMixed: %v", err)
	}
	curSnap, _ := mgr.GetSwarm(sid)
	w1Conv := curSnap.Members["w1"].ConversationID
	w2Conv := curSnap.Members["w2"].ConversationID
	v1Conv := curSnap.Members["v1"].ConversationID

	// Create T1 (exclusive writer on pkg/core) and T_read (ReadPaths on pkg/core).
	if _, err := mgr.CreateTasksBatch(sid, coordConv, []CreateTaskRequest{
		{
			Name:       "t1",
			Purpose:    "Edit pkg/core",
			OwnedPaths: []string{"pkg/core"},
			Witnesses:  []string{"v1", "v2"},
		},
		{
			Name:      "t_read",
			Purpose:   "Read pkg/core concurrently during review",
			ReadPaths: []string{"pkg/core"},
			ReadOnly:  true,
			Witnesses: []string{"v1"},
		},
		{
			Name:       "t_writer2",
			Purpose:    "Competing writer on pkg/core",
			OwnedPaths: []string{"pkg/core/sub.go"},
			Witnesses:  []string{"v1"},
		},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	// Reject invalid absolute or .. paths fail-closed at CreateTask.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_bad_abs", Purpose: "bad", OwnedPaths: []string{"/etc/passwd"},
	}); err == nil {
		t.Fatal("expected absolute path in OwnedPaths to be rejected")
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_bad_dotdot", Purpose: "bad", OwnedPaths: []string{"../escape.go"},
	}); err == nil {
		t.Fatal("expected .. path in OwnedPaths to be rejected")
	}

	// 1. w1 claims t1 -> exclusive write lease on pkg/core.
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t1", Assignee: "w1"}); err != nil {
		t.Fatalf("ClaimTask(t1): %v", err)
	}
	// While t1 is active, t_read MUST be blocked by t1's exclusive write lease.
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_read", Assignee: "w2"}); err == nil || !strings.Contains(err.Error(), "owned_paths lease conflict") {
		t.Fatalf("expected t_read blocked while t1 active, got err=%v", err)
	}

	// 2. w1 reports work -> t1 downgrades exclusive write to shared review_pin read lease!
	//    AutoDispatch asynchronously unblocks t_read -> w2 claims t_read while t1 is under review!
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1Conv, TaskName: "t1", Content: "v1 deliverable", Summary: "v1 ready",
	}); err != nil {
		t.Fatalf("ReportWork(t1): %v", err)
	}
	waitForCondition(t, 2*time.Second, "t_read auto-dispatched under t1 review_pin", func() bool {
		st, ok := mgr.GetSwarm(sid)
		return ok && st.Tasks["t_read"].Status == TaskStatusActive
	})

	// Competing writer t_writer2 MUST STILL be blocked by t1's review_pin (+ t_read)!
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_writer2", Assignee: "w3"}); err == nil || !strings.Contains(err.Error(), "owned_paths lease conflict") {
		t.Fatalf("expected t_writer2 blocked while review_pin/t_read active, got err=%v", err)
	}

	// 3. v1 submits blocking dissent on t1 (block_fast AutoSettle -> reject + AutoReclaim=true):
	//    ReclaimOrQueueWrite drops t1's own review_pin, sees active reader t_read,
	//    registers t1 in pendingWriters, and transitions t1 cleanly into TaskStatusWaitingPaths!
	revRec, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1Conv, TaskName: "t1", Dissent: true, Assessment: "Needs nil check on line 42",
	})
	if err != nil {
		t.Fatalf("WitnessReview(t1 dissent): %v", err)
	}
	if revRec.Status != TaskStatusWaitingPaths || revRec.PendingReclaim == nil {
		t.Fatalf("expected t1 parked cleanly in waiting_paths with PendingReclaim, got status=%s pending=%+v", revRec.Status, revRec.PendingReclaim)
	}
	if revRec.PendingReclaim.Assignee != "w1" {
		t.Fatalf("expected PendingReclaim.Assignee=w1, got %+v", revRec.PendingReclaim)
	}
	if got := mgr.pathIndex.PendingWriterCount(sid); got != 1 {
		t.Fatalf("expected PendingWriterCount=1, got %d", got)
	}

	// 4. Writer preference: brand-new reader t_read2 MUST be blocked while t1 waits in pendingWriters!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_read2", Purpose: "Late reader", ReadPaths: []string{"pkg/core"}, ReadOnly: true, Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("CreateTask(t_read2): %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_read2", Assignee: "w3"}); err == nil || !strings.Contains(err.Error(), "owned_paths lease conflict") {
		t.Fatalf("expected writer-preference pendingWriters to block late reader t_read2, got err=%v", err)
	}

	// 5. Active reader t_read reports work (releasing its explicit ReadPaths lease) ->
	//    t1 MUST drain automatically from TaskStatusWaitingPaths -> TaskStatusActive (gen 2)!
	tReadAssignee := mgr.GetSwarmOrNil(sid).Tasks["t_read"].Assignee
	readerConv := w2Conv
	if tReadAssignee != "w2" {
		readerConv = curSnap.Members[tReadAssignee].ConversationID
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: readerConv, TaskName: "t_read", Content: "read report", Summary: "read ok",
	}); err != nil {
		t.Fatalf("ReportWork(t_read): %v", err)
	}
	waitForCondition(t, 2*time.Second, "t1 drained from waiting_paths to active gen 2", func() bool {
		st, ok := mgr.GetSwarm(sid)
		return ok && st.Tasks["t1"].Status == TaskStatusActive && st.Tasks["t1"].Generation == 2 && st.Tasks["t1"].PendingReclaim == nil
	})
	if got := mgr.pathIndex.PendingWriterCount(sid); got != 0 {
		t.Fatalf("expected PendingWriterCount=0 after drain, got %d", got)
	}

	// 6. Verify child depth>0 PathEnvelope + WorkspaceInherit non-empty OwnedPaths fail-closed enforcement in engine.
	live, _ := mgr.getLiveShallow(sid)
	live.mu.Lock()
	live.depth = 1
	live.state.Lineage = &SwarmLineage{
		RootSwarmID:  sid,
		Depth:        1,
		PathEnvelope: []string{"pkg/core"},
	}
	live.mu.Unlock()

	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_escape_env", Purpose: "Escape envelope", OwnedPaths: []string{"pkg/other"},
	}); err == nil {
		t.Fatal("expected CreateTask outside Lineage.PathEnvelope to fail closed")
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_child_empty", Purpose: "Empty owned paths in child",
	}); err != nil {
		t.Fatalf("CreateTask(t_child_empty) before workspace check: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_child_empty", Assignee: "w3",
	}); err == nil {
		t.Fatal("expected WorkspaceInherit child task with empty OwnedPaths and ReadOnly=false to fail closed at ClaimTask")
	}
}

func TestPathLeaseModeHoldAndReleaseOptIn(t *testing.T) {
	ctx := context.Background()

	t.Run("hold_through_review", func(t *testing.T) {
		ls := newFakeSwarmLS()
		dir := t.TempDir()
		mgr, err := NewManager(ls, dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer mgr.Close()
		mgr.SetTimingForTests(30*time.Millisecond, 10*time.Millisecond)

		coordConv := "conv-coord-hold"
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             "Hold Through Review",
			GoalPurpose:       "Verify hold_through_review blocks ReadPaths until settlement",
			CoordinatorConvID: coordConv,
			PathLeaseMode:     PathLeaseModeHoldThroughReview,
		})
		if err != nil {
			t.Fatalf("InitSwarm: %v", err)
		}
		sid := snap.SwarmID
		_, err = mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
			SwarmID: sid, CallerConvID: coordConv,
			Members: []SpawnMemberRequest{
				{Name: "v1", Role: RoleVerifier, Brief: "Verifier", StartParked: true},
				{Name: "w1", Role: RoleWorker, Brief: "Writer"},
				{Name: "w2", Role: RoleWorker, Brief: "Reader"},
			},
		})
		if err != nil {
			t.Fatalf("SpawnMembersMixed: %v", err)
		}
		cur := mgr.GetSwarmOrNil(sid)
		w1Conv := cur.Members["w1"].ConversationID
		v1Conv := cur.Members["v1"].ConversationID

		if _, err := mgr.CreateTasksBatch(sid, coordConv, []CreateTaskRequest{
			{Name: "t_hold", Purpose: "Write pkg/hold", OwnedPaths: []string{"pkg/hold"}, Witnesses: []string{"v1"}},
			{Name: "t_rd", Purpose: "Read pkg/hold", ReadPaths: []string{"pkg/hold"}, ReadOnly: true, Witnesses: []string{"v1"}},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_hold", Assignee: "w1"}); err != nil {
			t.Fatalf("ClaimTask(t_hold): %v", err)
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: w1Conv, TaskName: "t_hold", Content: "hold out"}); err != nil {
			t.Fatalf("ReportWork(t_hold): %v", err)
		}

		// Under hold_through_review, ReadPaths MUST remain blocked while t_hold is reported!
		if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_rd", Assignee: "w2"}); err == nil || !strings.Contains(err.Error(), "owned_paths lease conflict") {
			t.Fatalf("expected t_rd blocked under hold_through_review while reported, got err=%v", err)
		}
		if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: v1Conv, TaskName: "t_hold", Dissent: false, Assessment: "LGTM"}); err != nil {
			t.Fatalf("WitnessReview: %v", err)
		}
		if _, err := mgr.ResolveTask(ResolveTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_hold", Outcome: "accept", Reason: "ok"}); err != nil {
			t.Fatalf("ResolveTask: %v", err)
		}
		// Now settled -> t_rd MUST succeed!
		if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_rd", Assignee: "w2"}); err != nil {
			t.Fatalf("expected t_rd to succeed after t_hold settled, got err=%v", err)
		}
	})

	t.Run("release_on_report", func(t *testing.T) {
		ls := newFakeSwarmLS()
		dir := t.TempDir()
		mgr, err := NewManager(ls, dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer mgr.Close()
		mgr.SetTimingForTests(30*time.Millisecond, 10*time.Millisecond)

		coordConv := "conv-coord-rel"
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             "Release On Report",
			GoalPurpose:       "Verify release_on_report allows concurrent writer and parks gen+1 rework in waiting_paths",
			CoordinatorConvID: coordConv,
			PathLeaseMode:     PathLeaseModeReleaseOnReport,
		})
		if err != nil {
			t.Fatalf("InitSwarm: %v", err)
		}
		sid := snap.SwarmID
		_, err = mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
			SwarmID: sid, CallerConvID: coordConv,
			Members: []SpawnMemberRequest{
				{Name: "v1", Role: RoleVerifier, Brief: "Verifier", StartParked: true},
				{Name: "w1", Role: RoleWorker, Brief: "Writer 1"},
				{Name: "w2", Role: RoleWorker, Brief: "Writer 2"},
			},
		})
		if err != nil {
			t.Fatalf("SpawnMembersMixed: %v", err)
		}
		cur := mgr.GetSwarmOrNil(sid)
		w1Conv := cur.Members["w1"].ConversationID
		w2Conv := cur.Members["w2"].ConversationID
		v1Conv := cur.Members["v1"].ConversationID

		if _, err := mgr.CreateTasksBatch(sid, coordConv, []CreateTaskRequest{
			{Name: "t_rel1", Purpose: "Write pkg/rel", OwnedPaths: []string{"pkg/rel"}, Witnesses: []string{"v1"}},
			{Name: "t_rel2", Purpose: "Second writer pkg/rel", OwnedPaths: []string{"pkg/rel"}, Witnesses: []string{"v1"}},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_rel1", Assignee: "w1"}); err != nil {
			t.Fatalf("ClaimTask(t_rel1): %v", err)
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: w1Conv, TaskName: "t_rel1", Content: "rel1 out"}); err != nil {
			t.Fatalf("ReportWork(t_rel1): %v", err)
		}

		// Under release_on_report, another writer CAN immediately claim pkg/rel while t_rel1 is reported!
		if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_rel2", Assignee: "w2"}); err != nil {
			t.Fatalf("expected t_rel2 to claim pkg/rel immediately under release_on_report, got err=%v", err)
		}
		// Reject t_rel1 with AutoReclaim=true while t_rel2 holds pkg/rel -> MUST park cleanly in waiting_paths!
		if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: v1Conv, TaskName: "t_rel1", Dissent: true, Assessment: "Retry needed"}); err != nil {
			t.Fatalf("WitnessReview(t_rel1): %v", err)
		}
		resRec, err := mgr.ResolveTask(ResolveTaskRequest{
			SwarmID: sid, CallerConvID: coordConv, TaskName: "t_rel1", Outcome: "reject", AutoReclaim: true, Reason: "rework",
		})
		if err != nil {
			t.Fatalf("ResolveTask(t_rel1 reject+auto_reclaim): %v", err)
		}
		if resRec.Status != TaskStatusWaitingPaths || resRec.PendingReclaim == nil {
			t.Fatalf("expected t_rel1 in waiting_paths while t_rel2 holds pkg/rel, got status=%s pending=%+v", resRec.Status, resRec.PendingReclaim)
		}
		// Once w2 reports t_rel2 (releasing pkg/rel under release_on_report), t_rel1 MUST drain to gen 2!
		if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: w2Conv, TaskName: "t_rel2", Content: "rel2 out"}); err != nil {
			t.Fatalf("ReportWork(t_rel2): %v", err)
		}
		waitForCondition(t, 2*time.Second, "t_rel1 drained to active gen 2", func() bool {
			st, ok := mgr.GetSwarm(sid)
			return ok && st.Tasks["t_rel1"].Status == TaskStatusActive && st.Tasks["t_rel1"].Generation == 2
		})
	})
}
