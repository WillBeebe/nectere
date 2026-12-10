package swarm

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nexum/v3/nex"
)

func testSQLBackend(t *testing.T, mgr *Manager) *SQLStoreBackend {
	t.Helper()
	switch b := mgr.backend.(type) {
	case *SQLStoreBackend:
		return b
	case *autoDetectStoreBackend:
		return b.SQLBackend()
	default:
		t.Fatalf("unexpected backend type %T", mgr.backend)
		return nil
	}
}

func TestWakeParkImmediateFlush(t *testing.T) {
	ls := newLineageFakeLS()
	ls.statuses["conv-w1"] = "IDLE"
	delivered := make(chan string, 4)
	wr := newWakeRouter(ls, 5*time.Second, func(swarmID, memberName string, seq uint64, reason string) {
		delivered <- swarmID + ":" + memberName
	})
	defer wr.Stop()
	wr.SetAdaptiveDebounces(10*time.Millisecond, 5*time.Second, 5*time.Second)

	// Queue with a very long normal debounce, simulating a deferred retry timer waiting seconds.
	wr.ScheduleEvent(wakeRequest{
		swarmID:    "sw-1",
		memberName: "ver-1",
		convID:     "conv-w1",
		seq:        7,
		reason:     "review ready",
		commitment: true,
		debounce:   5 * time.Second,
	})
	if !wr.FlushDeferredForMember("sw-1", "ver-1") {
		t.Fatal("expected FlushDeferredForMember to match pending wake")
	}
	select {
	case got := <-delivered:
		if got != "sw-1:ver-1" {
			t.Fatalf("unexpected wake target %q", got)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for immediate park-triggered wake flush")
	}
	if len(defaultRunningRetryBackoffs) < 6 {
		t.Fatalf("expected extended RUNNING backoff schedule (>=6 entries), got %v", defaultRunningRetryBackoffs)
	}
}

func TestWakeTrajCacheZeroCloneImmutable(t *testing.T) {
	ls := newLineageFakeLS()
	ls.statuses["conv-a"] = "IDLE"
	ls.statuses["conv-b"] = "RUNNING"
	wr := newWakeRouter(ls, 10*time.Millisecond, nil)
	defer wr.Stop()

	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				m, err := wr.cachedSummaries(ctx, false)
				if err != nil {
					t.Errorf("cachedSummaries: %v", err)
					return
				}
				if m["conv-a"].Status != "IDLE" || m["conv-b"].Status != "RUNNING" {
					t.Errorf("unexpected trajectory summary map: %+v", m)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestAutoScaleVerifierInheritsModel(t *testing.T) {
	mgr, ls, _ := newLineageTestManager(t)
	ls.mu.Lock()
	ls.models = []lsclient.ModelInfo{
		{Label: "Claude Opus 5.5 (Low)", ModelEnum: "MODEL_CLAUDE_OPUS_5_5_LOW", QuotaKnown: true, QuotaPct: 80},
		{Label: "Claude Opus 5.5 (High)", ModelEnum: "MODEL_CLAUDE_OPUS_5_5_HIGH", QuotaKnown: true, QuotaPct: 80},
		{Label: "Gemini 4 Hydrogen (High)", ModelEnum: "MODEL_GEMINI_4_HYDROGEN_HIGH", QuotaKnown: true, QuotaPct: 95},
	}
	ls.mu.Unlock()
	ctx := context.Background()
	root, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID:      "coord-tier",
		Title:                  "Tier Parity Root",
		GoalPurpose:            "Verify auto-scale inherits opus-low",
		AutoSettle:             true,
		DefaultWitnessStrategy: "cross_family",
		DefaultWitnessCount:    2,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	_, err = mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      root.SwarmID,
		CallerConvID: "coord-tier",
		Name:         "ver-opus-1",
		Role:         RoleVerifier,
		Model:        "opus-low",
		StartParked:  true,
		Brief:        "Anthropic verifier pinned to opus-low",
	})
	if err != nil {
		t.Fatalf("SpawnMember: %v", err)
	}

	mgr.autoScalePoolVerifierAsync(root.SwarmID, "anthropic")

	snap, ok := mgr.GetSwarm(root.SwarmID)
	if !ok {
		t.Fatal("GetSwarm returned not found")
	}
	scaled := snap.Members["ver-anthropic-auto-2"]
	if scaled == nil {
		t.Fatalf("expected auto-scaled member ver-anthropic-auto-2, members=%v", snap.Members)
	}
	if scaled.ModelEnum != "MODEL_CLAUDE_OPUS_5_5_LOW" {
		t.Fatalf("expected inherited opus-low (MODEL_CLAUDE_OPUS_5_5_LOW), got %s (%s)", scaled.ModelEnum, scaled.ModelLabel)
	}
}

func TestScoreVerifierLatencyOverFreshness(t *testing.T) {
	lt := NewLatencyTracker()
	for i := 0; i < 6; i++ {
		lt.Record("google", 2*time.Second)
		lt.Record("anthropic", 3500*time.Millisecond)
	}
	// Established idle google verifier (10 reviews) must still beat brand-new slower anthropic verifier (0 reviews).
	sGoogle := lt.Score("google", 0, 10)
	sAnth := lt.Score("anthropic", 0, 0)
	if !(sGoogle < sAnth) {
		t.Fatalf("expected google(inFlight=0,reviews=10)=%.1f < anthropic(inFlight=0,reviews=0)=%.1f", sGoogle, sAnth)
	}
	// Within the same family, fresher verifier still wins gently and in-flight dominates.
	if !(lt.Score("google", 0, 0) < sGoogle && sGoogle < lt.Score("google", 1, 0)) {
		t.Fatalf("expected intra-family ordering Score(0,0) < Score(0,10) < Score(1,0)")
	}
}

func TestWatchdogTickNotBlockedByPeriodic(t *testing.T) {
	mgr, _, _ := newLineageTestManager(t)
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	mgr.watchdog.mu.Lock()
	mgr.watchdog.periodicHook = func(ctx context.Context, _ time.Time) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
		case <-ctx.Done():
		}
	}
	mgr.watchdog.mu.Unlock()
	defer close(release)

	t0 := time.Now()
	mgr.watchdog.tick()
	elapsed := time.Since(t0)
	if elapsed > 250*time.Millisecond {
		t.Fatalf("watchdog.tick() blocked on periodic maintenance: %v", elapsed)
	}
	select {
	case <-started:
	case <-time.After(1 * time.Second):
		t.Fatal("expected async periodic maintenance hook to start")
	}
	// Second immediate tick while first is still running must not launch an overlapping pass.
	mgr.watchdog.mu.Lock()
	mgr.watchdog.lastPeriodicAt = time.Time{}
	mgr.watchdog.mu.Unlock()
	mgr.watchdog.tick()
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected non-overlapping periodic hook (calls=1), got %d", got)
	}
}

func TestFinishRootSwarmClosesDBAndTruncatesWAL(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	ctx := context.Background()
	mgr, _, dir := newLineageTestManager(t)
	root, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID: "coord-root-close",
		Title:             "Root Close Test",
		GoalPurpose:       "Ensure finishing root closes SQLite DB and truncates WAL",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sb := testSQLBackend(t, mgr)
	if !sb.HasOpenSwarmDB(root.SwarmID) {
		t.Fatal("expected open SQLite DB while root swarm is active")
	}
	if _, err := mgr.FinishSwarmWithOptions(context.Background(), root.SwarmID, "coord-root-close", SwarmStatusCompleted, true); err != nil {
		t.Fatalf("FinishSwarmWithOptions: %v", err)
	}
	if sb.HasOpenSwarmDB(root.SwarmID) {
		t.Fatal("expected root SQLite DB handle to close immediately on finish")
	}
	walPath := filepath.Join(dir, "swarms", root.SwarmID, "nexum.db-wal")
	if info, statErr := os.Stat(walPath); statErr == nil && info.Size() != 0 {
		t.Fatalf("expected truncated/removed root WAL file after close, got %d bytes", info.Size())
	}
	// Post-finish offline verification lazily reopens stores and must auto-close on release.
	rep, err := mgr.VerifySwarmTree(root.SwarmID, false)
	if err != nil || !rep.AllVerified {
		t.Fatalf("VerifySwarmTree: err=%v rep=%+v", err, rep)
	}
	if sb.HasOpenSwarmDB(root.SwarmID) {
		t.Fatal("expected lazily reopened terminal root SQLite DB to auto-close after VerifySwarmTree")
	}
}

func TestReportWorkSingleSlotValidationAndFullDissent(t *testing.T) {
	mgr, ls, _ := newLineageTestManager(t)
	ctx := context.Background()
	root, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID: "coord-slot",
		Title:             "Slot & Dissent Test",
		GoalPurpose:       "Validate single-slot errors and non-truncated gen+1 rework dissent",
		AutoSettle:        true,
		MaxAutoRework:     2,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	ver, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: root.SwarmID, CallerConvID: "coord-slot", Name: "ver-1", Role: RoleVerifier, StartParked: true, Brief: "verify",
	})
	if err != nil {
		t.Fatalf("spawn ver: %v", err)
	}
	wrk, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: root.SwarmID, CallerConvID: "coord-slot", Name: "w-1", Role: RoleWorker, Brief: "work",
	})
	if err != nil {
		t.Fatalf("spawn worker: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: root.SwarmID, CallerConvID: "coord-slot", Name: "t1", Purpose: "produce output", Witnesses: []string{ver.Name}, ReadOnly: true,
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: root.SwarmID, CallerConvID: wrk.ConversationID, TaskName: "t1",
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}

	// Bogus slot on default single-slot ["output"] task must fail pre-flight with actionable message.
	_, err = mgr.ReportWork(ReportWorkRequest{
		SwarmID: root.SwarmID, CallerConvID: wrk.ConversationID, TaskName: "t1", Slot: "rust_spec", Content: "hello", Summary: "bad slot",
	})
	if err == nil || !strings.Contains(err.Error(), "not declared in task") || !strings.Contains(err.Error(), `use "output"`) {
		t.Fatalf("expected actionable single-slot validation error, got: %v", err)
	}

	// Valid report + long blocking dissent (>400 chars) must survive past char 400 in gen-2 wake prompt.
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: root.SwarmID, CallerConvID: wrk.ConversationID, TaskName: "t1", Content: "v1 deliverable", Summary: "v1",
	}); err != nil {
		t.Fatalf("ReportWork valid: %v", err)
	}
	sentinel := "UNIQUE_FIX_MARKER_AT_CHAR_700"
	longAssessment := strings.Repeat("detailed defect context ", 28) + sentinel
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: root.SwarmID, CallerConvID: ver.ConversationID, TaskName: "t1", Dissent: true, Assessment: longAssessment,
	}); err != nil {
		t.Fatalf("WitnessReview dissent: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	found := false
	for time.Now().Before(deadline) && !found {
		ls.mu.Lock()
		for _, msg := range ls.sent {
			if msg.CascadeID == wrk.ConversationID && strings.Contains(msg.Prompt, sentinel) {
				found = true
				break
			}
		}
		ls.mu.Unlock()
		if !found {
			time.Sleep(15 * time.Millisecond)
		}
	}
	if !found {
		t.Fatalf("expected gen-2 auto-rework wake prompt to include %q without 160-char truncation", sentinel)
	}
}

func TestWorkspaceHookCollapsesTreeAndRanksRelevantLeases(t *testing.T) {
	mgr, _, _ := newLineageTestManager(t)
	ctx := context.Background()
	wsDir := t.TempDir()
	wsURI := "file://" + wsDir

	r1, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID: "coord-r1", Title: "Root One", GoalPurpose: "work on zpkg", WorkspaceURIs: []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm r1: %v", err)
	}
	w1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: r1.SwarmID, CallerConvID: "coord-r1", Name: "w1", Role: RoleWorker, Brief: "w1"})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: r1.SwarmID, CallerConvID: "coord-r1", Name: "t_z", Purpose: "edit zpkg", OwnedPaths: []string{"zpkg/a.go"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: r1.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_z"})

	// Sprout a child swarm under r1 — must NOT bump r.version and must NOT appear as an external peer to coord-r1.
	mgr.wsBus.mu.Lock()
	verBeforeChild := mgr.wsBus.rooms[wsDir].version
	mgr.wsBus.mu.Unlock()
	child, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID: w1.ConversationID, ParentSwarmID: r1.SwarmID, ParentTaskName: "t_z", Title: "R1 Child", GoalPurpose: "sub",
	})
	if err != nil {
		t.Fatalf("InitSwarm child: %v", err)
	}
	mgr.wsBus.mu.Lock()
	verAfterChild := mgr.wsBus.rooms[wsDir].version
	mgr.wsBus.mu.Unlock()
	if verAfterChild != verBeforeChild {
		t.Fatalf("expected lease-less child registration not to bump room version (%d -> %d)", verBeforeChild, verAfterChild)
	}
	if block := mgr.BuildWorkspaceContextForHook("coord-r1", "", []string{wsDir}, "session-start", 1); strings.Contains(block, child.SwarmID) {
		t.Fatalf("expected same-tree child %s excluded from peer hook context, got:\n%s", child.SwarmID, block)
	}

	// Register peer root r2 holding 15 unrelated "aaa_*" read leases plus 1 relevant "zpkg/b.go" lease.
	r2, _ := mgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID: "coord-r2", Title: "Root Two", GoalPurpose: "peer", WorkspaceURIs: []string{wsURI},
	})
	w2, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: r2.SwarmID, CallerConvID: "coord-r2", Name: "w2", Role: RoleWorker, Brief: "w2"})
	reads := make([]string, 0, 16)
	for i := 0; i < 15; i++ {
		reads = append(reads, "aaa/file_"+string(rune('a'+i))+".go")
	}
	reads = append(reads, "zpkg/b.go")
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: r2.SwarmID, CallerConvID: "coord-r2", Name: "t_peer", Purpose: "read many", ReadPaths: reads})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: r2.SwarmID, CallerConvID: w2.ConversationID, TaskName: "t_peer"})

	hook := mgr.BuildWorkspaceContextForHook(w1.ConversationID, "", []string{wsDir}, "session-start", 1)
	if !strings.Contains(hook, "zpkg/b.go") {
		t.Fatalf("expected path-relevant lease zpkg/b.go ranked inside top 12 lines, got:\n%s", hook)
	}
	if !strings.Contains(hook, "peers=1>") {
		t.Fatalf("expected peer count collapsed to 1 external root, got:\n%s", hook)
	}
}

func TestOrderSwarmsFairlyAndDepthDescUnderPressure(t *testing.T) {
	swarms := []*liveSwarm{
		{swarmID: "r1-d0"}, {swarmID: "r1-d5"},
		{swarmID: "r2-d0"}, {swarmID: "r2-d5"},
		{swarmID: "r3-d0"}, {swarmID: "r3-d5"},
	}
	roots := map[string]string{
		"r1-d0": "r1", "r1-d5": "r1",
		"r2-d0": "r2", "r2-d5": "r2",
		"r3-d0": "r3", "r3-d5": "r3",
	}
	depths := map[string]int{
		"r1-d0": 0, "r1-d5": 5,
		"r2-d0": 0, "r2-d5": 5,
		"r3-d0": 0, "r3-d5": 5,
	}
	// Under pressure (preferDeep=true) starting at cursor=2 -> r3-d5, r1-d5, r2-d5 first!
	orderSwarmsFairlyWithMeta(swarms, roots, depths, 2, true)
	want := []string{"r3-d5", "r1-d5", "r2-d5", "r3-d0", "r1-d0", "r2-d0"}
	for i, w := range want {
		if swarms[i].swarmID != w {
			t.Fatalf("pos %d: got %s want %s", i, swarms[i].swarmID, w)
		}
	}
}

func TestPerTreeSQLiteLayoutRoundTripAndVerify(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLiteLayout, SQLiteLayoutPerTree)
	mgr, _, dir := newLineageTestManager(t)
	ctx := context.Background()

	root, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID:   "coord-pt",
		Title:               "PerTree Root",
		GoalPurpose:         "6-depth shared SQLite tree",
		AutoSettle:          true,
		DefaultWitnessCount: 1,
		Recursion:           &RecursionPolicy{MaxDepth: 8, MaxActiveSwarms: 32, MaxTreeMembers: 64, MaxChildrenPerNode: 8, MaxConcurrentActive: 64},
	})
	if err != nil {
		t.Fatalf("InitSwarm root: %v", err)
	}
	ver, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: root.SwarmID, CallerConvID: "coord-pt", Name: "ver-1", Role: RoleVerifier, StartParked: true, Brief: "verify",
	})
	if err != nil {
		t.Fatalf("spawn ver: %v", err)
	}

	type frame struct {
		swarmID    string
		coordConv  string
		workerConv string
		taskName   string
		childID    string
	}
	var stack []frame
	curSwarm, curCoord := root.SwarmID, "coord-pt"
	for d := 0; d < 6; d++ {
		tn := "t_d" + string(rune('0'+d))
		w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: curSwarm, CallerConvID: curCoord, Name: "w", Role: RoleWorker, Brief: "work",
		})
		if err != nil {
			t.Fatalf("depth %d spawn: %v", d, err)
		}
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: curSwarm, CallerConvID: curCoord, Name: tn, Purpose: "level task", ReadOnly: true,
		}); err != nil {
			t.Fatalf("depth %d create: %v", d, err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: curSwarm, CallerConvID: w.ConversationID, TaskName: tn,
		}); err != nil {
			t.Fatalf("depth %d claim: %v", d, err)
		}
		f := frame{swarmID: curSwarm, coordConv: curCoord, workerConv: w.ConversationID, taskName: tn}
		if d < 5 {
			inherit := true
			ch, err := mgr.InitSwarm(ctx, InitSwarmRequest{
				CoordinatorConvID:   w.ConversationID,
				ParentSwarmID:       curSwarm,
				ParentTaskName:      tn,
				Title:               "Child " + tn,
				GoalPurpose:         "nested",
				AutoSettle:          true,
				InheritVerifiers:    &inherit,
				DefaultWitnessCount: 1,
			})
			if err != nil {
				t.Fatalf("depth %d sprout: %v", d+1, err)
			}
			f.childID = ch.SwarmID
			if _, statErr := os.Stat(filepath.Join(dir, "swarms", ch.SwarmID, "nexum.db")); !os.IsNotExist(statErr) {
				t.Fatalf("expected child %s not to create its own nexum.db under per_tree layout", ch.SwarmID)
			}
			curSwarm, curCoord = ch.SwarmID, w.ConversationID
		}
		stack = append(stack, f)
	}

	sb := testSQLBackend(t, mgr)
	if got := sb.OpenHandleCount(); got != 1 {
		t.Fatalf("expected exactly 1 shared SQLite handle for 6-level per_tree swarm, got %d", got)
	}

	// Unwind leaf -> root.
	for i := len(stack) - 1; i >= 0; i-- {
		f := stack[i]
		var children []string
		if f.childID != "" {
			if _, err := mgr.FinishSwarmWithOptions(ctx, f.childID, f.workerConv, SwarmStatusCompleted, true); err != nil {
				t.Fatalf("finish child %s: %v", f.childID, err)
			}
			children = []string{f.childID}
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: f.swarmID, CallerConvID: f.workerConv, TaskName: f.taskName, Content: "verified output " + f.taskName, Summary: "ok", ChildSwarmIDs: children,
		}); err != nil {
			t.Fatalf("report %s/%s: %v", f.swarmID, f.taskName, err)
		}
		if _, err := mgr.WitnessReview(WitnessReviewRequest{
			SwarmID: f.swarmID, CallerConvID: ver.ConversationID, TaskName: f.taskName, Dissent: false, Assessment: "approved",
		}); err != nil {
			t.Fatalf("review %s/%s: %v", f.swarmID, f.taskName, err)
		}
	}
	if _, err := mgr.FinishSwarmWithOptions(ctx, root.SwarmID, "coord-pt", SwarmStatusCompleted, true); err != nil {
		t.Fatalf("finish root: %v", err)
	}
	if got := sb.OpenHandleCount(); got != 0 {
		t.Fatalf("expected 0 open SQLite handles after root finish, got %d", got)
	}
	rep, err := mgr.VerifySwarmTree(root.SwarmID, false)
	if err != nil || !rep.AllVerified || !rep.CrossTreeIndependent || !rep.DelegationVerified {
		t.Fatalf("VerifySwarmTree failed: err=%v rep=%+v", err, rep)
	}
	if got := sb.OpenHandleCount(); got != 0 {
		t.Fatalf("expected 0 open SQLite handles after post-finish VerifySwarmTree, got %d", got)
	}
}

func TestWorkspaceBroadcastToAllTargetsRootsOnly(t *testing.T) {
	mgr, ls, _ := newLineageTestManager(t)
	mgr.SetTimingForTests(10*time.Millisecond, 5*time.Millisecond)
	ctx := context.Background()
	repoDir := initWorkspaceTestRepo(t)
	wsURI := "file://" + repoDir

	hasPeerMsg := func(swarmID, substr string) bool {
		t.Helper()
		snap, ok := mgr.GetSwarm(swarmID)
		if !ok {
			t.Fatalf("swarm %s not found", swarmID)
		}
		entries, _, err := mgr.ReadBoard(swarmID, snap.CoordinatorConvID, 0, "", "", "", 100)
		if err != nil {
			t.Fatalf("ReadBoard(%s): %v", swarmID, err)
		}
		for _, e := range entries {
			if e.Action == "workspace_peer_message" && strings.Contains(e.Text, substr) {
				return true
			}
		}
		return false
	}

	// Root A + active child A-c1.
	rootA, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID: "coord-ws-a", Title: "Root A", GoalPurpose: "work pkg", WorkspaceURIs: []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	wA, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: rootA.SwarmID, CallerConvID: "coord-ws-a", Name: "wa", Role: RoleWorker, Brief: "wa"})
	if err != nil {
		t.Fatalf("SpawnMember wa: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: rootA.SwarmID, CallerConvID: "coord-ws-a", Name: "ta", Purpose: "own pkg/a.go", OwnedPaths: []string{"pkg/a.go"},
	}); err != nil {
		t.Fatalf("CreateTask ta: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: rootA.SwarmID, CallerConvID: wA.ConversationID, TaskName: "ta"}); err != nil {
		t.Fatalf("ClaimTask ta: %v", err)
	}
	childA, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID: wA.ConversationID, ParentSwarmID: rootA.SwarmID, ParentTaskName: "ta", Title: "Child A-c1", GoalPurpose: "sub A",
	})
	if err != nil {
		t.Fatalf("InitSwarm A-c1: %v", err)
	}

	// Root B + active child B-c1.
	rootB, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID: "coord-ws-b", Title: "Root B", GoalPurpose: "work B", WorkspaceURIs: []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm B: %v", err)
	}
	wB, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: rootB.SwarmID, CallerConvID: "coord-ws-b", Name: "wb", Role: RoleWorker, Brief: "wb"})
	if err != nil {
		t.Fatalf("SpawnMember wb: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: rootB.SwarmID, CallerConvID: "coord-ws-b", Name: "tb", Purpose: "read aaa/first.go", ReadPaths: []string{"aaa/first.go"},
	}); err != nil {
		t.Fatalf("CreateTask tb: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: rootB.SwarmID, CallerConvID: wB.ConversationID, TaskName: "tb"}); err != nil {
		t.Fatalf("ClaimTask tb: %v", err)
	}
	childB, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID: wB.ConversationID, ParentSwarmID: rootB.SwarmID, ParentTaskName: "tb", Title: "Child B-c1", GoalPurpose: "sub B",
	})
	if err != nil {
		t.Fatalf("InitSwarm B-c1: %v", err)
	}

	// Solo session in the same workspace.
	soloConv := "conv-ws-solo"
	if _, err := mgr.WorkspaceJoin(WorkspaceJoinRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: soloConv, Label: "solo-peer",
	}); err != nil {
		t.Fatalf("WorkspaceJoin solo: %v", err)
	}

	// 1. A -> "all" delivers to Root B and solo, skips A, A-c1, and B-c1.
	msgAAll := "broadcast-from-A-to-all"
	if _, err := mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsURI},
		SwarmID:       rootA.SwarmID,
		CallerConvID:  "coord-ws-a",
		To:            "all",
		Intent:        "request_reply",
		Text:          msgAAll,
	}); err != nil {
		t.Fatalf("WorkspaceMessage A->all: %v", err)
	}
	if !hasPeerMsg(rootB.SwarmID, msgAAll) {
		t.Fatalf("expected Root B to receive A->all broadcast")
	}
	if hasPeerMsg(rootA.SwarmID, msgAAll) || hasPeerMsg(childA.SwarmID, msgAAll) || hasPeerMsg(childB.SwarmID, msgAAll) {
		t.Fatalf("expected A, A-c1, and B-c1 to skip A->all broadcast")
	}
	soloRead, err := mgr.WorkspaceRead(WorkspaceReadRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: soloConv, UnreadOnly: true,
	})
	if err != nil || !slices.ContainsFunc(soloRead.Events, func(ev WorkspaceEvent) bool { return strings.Contains(ev.Body, msgAAll) }) {
		t.Fatalf("expected solo session to read A->all broadcast, err=%v events=%+v", err, soloRead)
	}
	deadline := time.Now().Add(1 * time.Second)
	soloWoken := false
	for time.Now().Before(deadline) && !soloWoken {
		for _, m := range ls.sentFor(soloConv) {
			if strings.Contains(m.Prompt, msgAAll) {
				soloWoken = true
				break
			}
		}
		if !soloWoken {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if !soloWoken {
		t.Fatalf("expected solo session %s to receive wake for A->all request_reply", soloConv)
	}

	// 2. A-c1 -> "all" delivers to Root B, skips own Root A and B-c1.
	msgAc1All := "broadcast-from-Ac1-to-all"
	if _, err := mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsURI},
		SwarmID:       childA.SwarmID,
		CallerConvID:  wA.ConversationID,
		To:            "all",
		Intent:        "fyi",
		Text:          msgAc1All,
	}); err != nil {
		t.Fatalf("WorkspaceMessage A-c1->all: %v", err)
	}
	if !hasPeerMsg(rootB.SwarmID, msgAc1All) {
		t.Fatalf("expected Root B to receive A-c1->all broadcast")
	}
	if hasPeerMsg(rootA.SwarmID, msgAc1All) || hasPeerMsg(childA.SwarmID, msgAc1All) || hasPeerMsg(childB.SwarmID, msgAc1All) {
		t.Fatalf("expected own Root A, A-c1, and B-c1 to skip A-c1->all broadcast")
	}

	// 3. Direct A -> B-c1 still delivers to B-c1 (and not B or A-c1).
	msgDirect := "direct-from-A-to-Bc1"
	if _, err := mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsURI},
		SwarmID:       rootA.SwarmID,
		CallerConvID:  "coord-ws-a",
		To:            childB.SwarmID,
		Intent:        "fyi",
		Text:          msgDirect,
	}); err != nil {
		t.Fatalf("WorkspaceMessage A->B-c1: %v", err)
	}
	if !hasPeerMsg(childB.SwarmID, msgDirect) {
		t.Fatalf("expected direct message A->B-c1 to deliver to B-c1")
	}
	if hasPeerMsg(rootB.SwarmID, msgDirect) || hasPeerMsg(childA.SwarmID, msgDirect) {
		t.Fatalf("expected direct message A->B-c1 not to deliver to Root B or A-c1")
	}

	// 4. Inbound remote IngestRemoteWorkspaceMessage with to="all" delivers to roots A & B only.
	stWS, err := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WorkspaceURIs: []string{wsURI}})
	if err != nil || stWS.RepoFingerprint == "" {
		t.Fatalf("WorkspaceStatus repo fingerprint: err=%v fp=%q", err, stWS.RepoFingerprint)
	}
	msgRemoteAll := "inbound-remote-to-all"
	if err := mgr.IngestRemoteWorkspaceMessage("peer-remote-01", "pub-remote-01", WorkspaceEvent{
		RepoFingerprint: stWS.RepoFingerprint,
		FromSession:     "swm-remote-origin",
		ToSession:       "all",
		Intent:          "fyi",
		Body:            msgRemoteAll,
		OriginMsgID:     "origin-remote-all-1",
	}); err != nil {
		t.Fatalf("IngestRemoteWorkspaceMessage: %v", err)
	}
	if !hasPeerMsg(rootA.SwarmID, msgRemoteAll) || !hasPeerMsg(rootB.SwarmID, msgRemoteAll) {
		t.Fatalf("expected inbound remote to=all to deliver to roots A and B")
	}
	if hasPeerMsg(childA.SwarmID, msgRemoteAll) || hasPeerMsg(childB.SwarmID, msgRemoteAll) {
		t.Fatalf("expected inbound remote to=all to skip child swarms A-c1 and B-c1")
	}

	// 5. [lease:write] sorts before [lease:read] at equal path-relevance rank in BuildWorkspaceContextForHook.
	// Root B already holds [lease:read] on "aaa/first.go" (which beats "zzz/second.go" and "[lease:write]"
	// lexicographically). Register Root C holding [lease:write] on "zzz/second.go" at equal rank (unrelated to pkg/a.go).
	rootC, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID: "coord-ws-c", Title: "Root C", GoalPurpose: "write zzz", WorkspaceURIs: []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm C: %v", err)
	}
	wC, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: rootC.SwarmID, CallerConvID: "coord-ws-c", Name: "wc", Role: RoleWorker, Brief: "wc"})
	if err != nil {
		t.Fatalf("SpawnMember wc: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: rootC.SwarmID, CallerConvID: "coord-ws-c", Name: "tc", Purpose: "write zzz/second.go", OwnedPaths: []string{"zzz/second.go"},
	}); err != nil {
		t.Fatalf("CreateTask tc: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: rootC.SwarmID, CallerConvID: wC.ConversationID, TaskName: "tc"}); err != nil {
		t.Fatalf("ClaimTask tc: %v", err)
	}

	hook := mgr.BuildWorkspaceContextForHook(wA.ConversationID, "", []string{repoDir}, "session-start", 1)
	writeIdx := strings.Index(hook, "[lease:write] "+rootC.SwarmID)
	readIdx := strings.Index(hook, "[lease:read] "+rootB.SwarmID)
	if writeIdx < 0 || readIdx < 0 {
		t.Fatalf("expected both [lease:write] and [lease:read] lines in hook context, got:\n%s", hook)
	}
	if writeIdx >= readIdx {
		t.Fatalf("expected [lease:write] (idx=%d) to sort before [lease:read] (idx=%d) at equal relevance rank:\n%s", writeIdx, readIdx, hook)
	}
}

func TestWatchdogRecoversEmptyChildSwarmOnIdleAndError(t *testing.T) {
	mgr, ls, _ := newLineageTestManager(t)
	mgr.SetTimingForTests(25*time.Millisecond, 5*time.Millisecond)
	ctx := context.Background()
	rootCoord := "conv-wd-empty-root"
	autoEsc := true

	root, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "WD Empty Child Root",
		GoalPurpose:       "Recover stalled empty child swarms on IDLE/ERROR/FAILED",
		CoordinatorConvID: rootCoord,
		AutoSettle:        true,
		AutoEscalate:      &autoEsc,
	})
	if err != nil {
		t.Fatalf("InitSwarm root: %v", err)
	}

	old := time.Now().UTC().Add(-10 * time.Minute)
	ageTaskAndSwarm := func(parentID, taskName, workerName, childID string) {
		lsParent, err := mgr.getLiveShallow(parentID)
		if err != nil {
			t.Fatalf("getLiveShallow parent: %v", err)
		}
		lsParent.mu.Lock()
		if tRec := lsParent.state.Tasks[taskName]; tRec != nil {
			tRec.UpdatedAt = old
		}
		if mRec := lsParent.state.Members[workerName]; mRec != nil {
			mRec.LastActiveAt = old
		}
		lsParent.mu.Unlock()
		if childID != "" {
			if lsChild, cErr := mgr.getLiveShallow(childID); cErr == nil && lsChild != nil {
				lsChild.mu.Lock()
				lsChild.state.UpdatedAt = old
				if cm := lsChild.state.Members[RoleCoordinator]; cm != nil {
					cm.LastActiveAt = old
				}
				lsChild.mu.Unlock()
			}
		}
	}

	statuses := []string{
		"CASCADE_RUN_STATUS_IDLE",
		"CASCADE_RUN_STATUS_ERROR",
		"CASCADE_RUN_STATUS_FAILED",
	}
	type caseRec struct {
		workerName string
		convID     string
		childID    string
	}
	var cases []caseRec
	for i, st := range statuses {
		wn := "w_empty_" + string(rune('a'+i))
		tn := "t_empty_" + string(rune('a'+i))
		w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: root.SwarmID, CallerConvID: rootCoord, Name: wn, Role: RoleWorker, Model: "flash-lite", Brief: "empty child parent",
		})
		if err != nil {
			t.Fatalf("SpawnMember %s: %v", wn, err)
		}
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: root.SwarmID, CallerConvID: rootCoord, Name: tn, Purpose: "delegate", ReadOnly: true,
		}); err != nil {
			t.Fatalf("CreateTask %s: %v", tn, err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: root.SwarmID, CallerConvID: rootCoord, TaskName: tn, Assignee: wn,
		}); err != nil {
			t.Fatalf("ClaimTask %s: %v", tn, err)
		}
		ch, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			CoordinatorConvID: w.ConversationID,
			ParentSwarmID:     root.SwarmID,
			ParentTaskName:    tn,
			Title:             "Empty Child " + tn,
			GoalPurpose:       "0-task child",
		})
		if err != nil {
			t.Fatalf("InitSwarm empty child %s: %v", tn, err)
		}
		ls.mu.Lock()
		ls.statuses[w.ConversationID] = st
		ls.mu.Unlock()
		ageTaskAndSwarm(root.SwarmID, tn, wn, ch.SwarmID)
		cases = append(cases, caseRec{workerName: wn, convID: w.ConversationID, childID: ch.SwarmID})
	}

	// Control 1: 1-task local child swarm must remain suppressed.
	wNonEmpty, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: root.SwarmID, CallerConvID: rootCoord, Name: "w_nonempty", Role: RoleWorker, Model: "flash-lite", Brief: "nonempty parent",
	})
	if err != nil {
		t.Fatalf("SpawnMember w_nonempty: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: root.SwarmID, CallerConvID: rootCoord, Name: "t_nonempty", Purpose: "delegate 1-task child", ReadOnly: true,
	}); err != nil {
		t.Fatalf("CreateTask t_nonempty: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: root.SwarmID, CallerConvID: rootCoord, TaskName: "t_nonempty", Assignee: "w_nonempty",
	}); err != nil {
		t.Fatalf("ClaimTask t_nonempty: %v", err)
	}
	chNonEmpty, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID: wNonEmpty.ConversationID,
		ParentSwarmID:     root.SwarmID,
		ParentTaskName:    "t_nonempty",
		Title:             "1-Task Child",
		GoalPurpose:       "has task",
	})
	if err != nil {
		t.Fatalf("InitSwarm 1-task child: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: chNonEmpty.SwarmID, CallerConvID: wNonEmpty.ConversationID, Name: "sub_t1", Purpose: "child work", ReadOnly: true,
	}); err != nil {
		t.Fatalf("CreateTask sub_t1: %v", err)
	}
	ls.mu.Lock()
	ls.statuses[wNonEmpty.ConversationID] = "CASCADE_RUN_STATUS_IDLE"
	ls.mu.Unlock()
	ageTaskAndSwarm(root.SwarmID, "t_nonempty", "w_nonempty", chNonEmpty.SwarmID)

	// Control 2: Remote child ID registered active on treeTracker but absent from m.swarms remains suppressed.
	wRemote, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: root.SwarmID, CallerConvID: rootCoord, Name: "w_remote", Role: RoleWorker, Model: "flash-lite", Brief: "remote parent",
	})
	if err != nil {
		t.Fatalf("SpawnMember w_remote: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: root.SwarmID, CallerConvID: rootCoord, Name: "t_remote", Purpose: "delegate remote", ReadOnly: true,
	}); err != nil {
		t.Fatalf("CreateTask t_remote: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: root.SwarmID, CallerConvID: rootCoord, TaskName: "t_remote", Assignee: "w_remote",
	}); err != nil {
		t.Fatalf("ClaimTask t_remote: %v", err)
	}
	remoteChildID := "swm-remote-child-active-only"
	lsRoot, _ := mgr.getLiveShallow(root.SwarmID)
	lsRoot.mu.Lock()
	lsRoot.state.Tasks["t_remote"].DelegatedChildSwarmID = remoteChildID
	lsRoot.treeTracker.RegisterSwarm(remoteChildID, root.SwarmID, nil, true, old)
	lsRoot.mu.Unlock()
	ls.mu.Lock()
	ls.statuses[wRemote.ConversationID] = "CASCADE_RUN_STATUS_IDLE"
	ls.mu.Unlock()
	ageTaskAndSwarm(root.SwarmID, "t_remote", "w_remote", "")

	// Verify collectWatchdogState emits the 3 empty-child tasks and suppresses both controls.
	_, _, _, stalled := mgr.collectWatchdogState(45*time.Second, 60*time.Second)
	for _, sa := range stalled {
		if sa.taskName == "t_nonempty" || sa.taskName == "t_remote" {
			t.Fatalf("expected control task %q to remain suppressed, got %+v", sa.taskName, sa)
		}
	}

	// Run watchdog tick and verify all 3 statuses (IDLE, ERROR, FAILED) escalate and include child swarm ID in recovery wake.
	mgr.watchdog.tick()

	deadline := time.Now().Add(2 * time.Second)
	for _, tc := range cases {
		var foundWake bool
		for time.Now().Before(deadline) {
			for _, msg := range ls.sentFor(tc.convID) {
				if strings.Contains(msg.Prompt, "ACTIVE LEASE RECOVERY") && strings.Contains(msg.Prompt, tc.childID) {
					foundWake = true
					break
				}
			}
			if foundWake {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if !foundWake {
			t.Fatalf("expected ACTIVE LEASE RECOVERY wake mentioning empty child %s for worker %s (%s)", tc.childID, tc.workerName, tc.convID)
		}
	}

	snap, ok := mgr.GetSwarm(root.SwarmID)
	if !ok {
		t.Fatal("root swarm missing")
	}
	for _, tc := range cases {
		mem := snap.Members[tc.workerName]
		if mem == nil || mem.ModelRequested != "flash-next" {
			t.Fatalf("expected %s escalated to flash-next, got %+v", tc.workerName, mem)
		}
	}
	if mem := snap.Members["w_nonempty"]; mem == nil || mem.ModelRequested != "flash-lite" {
		t.Fatalf("expected 1-task child control w_nonempty NOT escalated, got %+v", mem)
	}
	if mem := snap.Members["w_remote"]; mem == nil || mem.ModelRequested != "flash-lite" {
		t.Fatalf("expected remote-child control w_remote NOT escalated, got %+v", mem)
	}
	for _, ctrlConv := range []string{wNonEmpty.ConversationID, wRemote.ConversationID} {
		for _, msg := range ls.sentFor(ctrlConv) {
			if strings.Contains(msg.Prompt, "ACTIVE LEASE RECOVERY") {
				t.Fatalf("expected suppressed control %s not to receive recovery wake, got %q", ctrlConv, msg.Prompt)
			}
		}
	}
}

func TestFinishSwarmRejectsNonTerminalCompletedWithoutForce(t *testing.T) {
	mgr, ls, _ := newLineageTestManager(t)
	ctx := context.Background()
	coord := "conv-finish-guard"

	// 1. Swarm with unclaimed -> active -> reported task + active member + active child swarm.
	root, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Finish Guard Root", GoalPurpose: "Guard completed status", CoordinatorConvID: coord, DefaultWitnessCount: 1,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	ver, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: root.SwarmID, CallerConvID: coord, Name: "ver-1", Role: RoleVerifier, StartParked: true, Brief: "verify",
	})
	if err != nil {
		t.Fatalf("SpawnMember ver-1: %v", err)
	}
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: root.SwarmID, CallerConvID: coord, Name: "w1", Role: RoleWorker, Brief: "worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember w1: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: root.SwarmID, CallerConvID: coord, Name: "t_guard", Purpose: "work", Witnesses: []string{ver.Name}, ReadOnly: true,
	}); err != nil {
		t.Fatalf("CreateTask t_guard: %v", err)
	}

	var childID string
	assertUntouched := func(phase string) {
		t.Helper()
		cur, ok := mgr.GetSwarm(root.SwarmID)
		if !ok || cur.Status != SwarmStatusActive {
			t.Fatalf("%s: expected root swarm active, got ok=%v status=%v", phase, ok, cur)
		}
		if cur.Members["w1"] == nil || cur.Members["w1"].State == MemberStateKilled {
			t.Fatalf("%s: expected w1 alive after rejected finish, got %+v", phase, cur.Members["w1"])
		}
		if cur.Members["ver-1"] == nil || cur.Members["ver-1"].State == MemberStateKilled {
			t.Fatalf("%s: expected ver-1 alive after rejected finish, got %+v", phase, cur.Members["ver-1"])
		}
		if slices.Contains(ls.cancelledList(), w1.ConversationID) || slices.Contains(ls.cancelledList(), ver.ConversationID) {
			t.Fatalf("%s: expected zero LS cancellations on rejected finish, got %v", phase, ls.cancelledList())
		}
		if childID != "" {
			chCur, chOK := mgr.GetSwarm(childID)
			if !chOK || chCur.Status != SwarmStatusActive {
				t.Fatalf("%s: expected child swarm still active after rejected finish, got ok=%v status=%v", phase, chOK, chCur)
			}
		}
	}

	// (a) Unclaimed task blocks completed without force.
	if _, err := mgr.FinishSwarmWithOptions(ctx, root.SwarmID, coord, SwarmStatusCompleted, true); err == nil || !strings.Contains(err.Error(), "t_guard (unclaimed)") {
		t.Fatalf("expected unclaimed task rejection, got: %v", err)
	}
	assertUntouched("unclaimed")

	// (b) Active task (with active child swarm) blocks completed without force.
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: root.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_guard"}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	child, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Active Child", GoalPurpose: "must survive rejected finish", CoordinatorConvID: w1.ConversationID,
		ParentSwarmID: root.SwarmID, ParentTaskName: "t_guard",
	})
	if err != nil {
		t.Fatalf("InitSwarm child: %v", err)
	}
	childID = child.SwarmID
	if _, err := mgr.FinishSwarmWithOptions(ctx, root.SwarmID, coord, SwarmStatusCompleted, true); err == nil || !strings.Contains(err.Error(), "t_guard (active)") {
		t.Fatalf("expected active task rejection, got: %v", err)
	}
	assertUntouched("active")

	// (c) Reported task blocks completed without force (finish child first so ReportWork succeeds).
	if _, err := mgr.FinishSwarmWithOptions(ctx, child.SwarmID, w1.ConversationID, SwarmStatusCompleted, true); err != nil {
		t.Fatalf("finish child before ReportWork: %v", err)
	}
	childID = ""
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: root.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_guard", Content: "done", Summary: "done"}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	if _, err := mgr.FinishSwarmWithOptions(ctx, root.SwarmID, coord, SwarmStatusCompleted, true); err == nil || !strings.Contains(err.Error(), "t_guard (reported)") {
		t.Fatalf("expected reported task rejection, got: %v", err)
	}
	assertUntouched("reported")

	// Accept t_guard so zero non-terminal tasks remain, then open an AccordGate.
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: root.SwarmID, CallerConvID: ver.ConversationID, TaskName: "t_guard", Assessment: "ok"}); err != nil {
		t.Fatalf("WitnessReview: %v", err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{SwarmID: root.SwarmID, CallerConvID: coord, TaskName: "t_guard", Outcome: "accept", Reason: "ok"}); err != nil {
		t.Fatalf("ResolveTask: %v", err)
	}
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      root.SwarmID,
		CallerConvID: coord,
		GateID:       "g_open",
		Purpose:      "Block completed while open",
		Voters:       []string{w1.Name},
		Options:      []AccordOptionSpec{{ID: "opt_a", Title: "Option A"}},
	}); err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}
	snapWithAccord, _ := mgr.GetSwarm(root.SwarmID)
	if ac := snapWithAccord.Accords["g_open"]; ac == nil || ac.Phase != nex.AccordPhaseOpen {
		t.Fatalf("expected open Accord g_open, got %+v", ac)
	}

	// (d) Open AccordGate alone blocks completed without force (still zero member kill).
	if _, err := mgr.FinishSwarmWithOptions(ctx, root.SwarmID, coord, SwarmStatusCompleted, true); err == nil || !strings.Contains(err.Error(), "g_open") {
		t.Fatalf("expected open AccordGate rejection, got: %v", err)
	}
	assertUntouched("open_accord")

	// (e) FinishSwarmWithForce(..., force=true) succeeds even with active child + open AccordGate, killing members and cascading child.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: root.SwarmID, CallerConvID: coord, Name: "t_forced", Purpose: "active during forced finish", ReadOnly: true,
	}); err != nil {
		t.Fatalf("CreateTask t_forced: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: root.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_forced",
	}); err != nil {
		t.Fatalf("ClaimTask t_forced: %v", err)
	}
	childForced, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Forced Child", GoalPurpose: "cascaded by force=true", CoordinatorConvID: w1.ConversationID,
		ParentSwarmID: root.SwarmID, ParentTaskName: "t_forced",
	})
	if err != nil {
		t.Fatalf("InitSwarm childForced: %v", err)
	}
	finForced, err := mgr.FinishSwarmWithForce(ctx, root.SwarmID, coord, SwarmStatusCompleted, true, true, true)
	if err != nil {
		t.Fatalf("FinishSwarmWithForce: %v", err)
	}
	if finForced.Status != SwarmStatusCompleted {
		t.Fatalf("expected status=%s, got %s", SwarmStatusCompleted, finForced.Status)
	}
	chAfter, _ := mgr.GetSwarm(childForced.SwarmID)
	if chAfter.Status == SwarmStatusActive {
		t.Fatalf("expected child swarm cascaded on forced finish, still active")
	}

	// (f) SwarmStatusCancelled succeeds without force even with an active task + open Accord.
	coordCancel := "conv-finish-cancel"
	sCancel, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Cancel Allowed", GoalPurpose: "Cancel with open work", CoordinatorConvID: coordCancel,
	})
	if err != nil {
		t.Fatalf("InitSwarm cancel: %v", err)
	}
	wCancel, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sCancel.SwarmID, CallerConvID: coordCancel, Name: "wc", Role: RoleWorker, Brief: "wc"})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: sCancel.SwarmID, CallerConvID: coordCancel, Name: "t_open", Purpose: "open", ReadOnly: true})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: sCancel.SwarmID, CallerConvID: wCancel.ConversationID, TaskName: "t_open"})
	finCancel, err := mgr.FinishSwarmWithOptions(ctx, sCancel.SwarmID, coordCancel, SwarmStatusCancelled, true)
	if err != nil || finCancel.Status != SwarmStatusCancelled {
		t.Fatalf("expected SwarmStatusCancelled without force to succeed, err=%v fin=%+v", err, finCancel)
	}

	// (g) Empty 0-task / 0-accord swarm succeeds with SwarmStatusCompleted and force=false.
	coordEmpty := "conv-finish-empty"
	sEmpty, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Empty Completed", GoalPurpose: "0 tasks 0 accords", CoordinatorConvID: coordEmpty,
	})
	if err != nil {
		t.Fatalf("InitSwarm empty: %v", err)
	}
	finEmpty, err := mgr.FinishSwarmWithForce(ctx, sEmpty.SwarmID, coordEmpty, SwarmStatusCompleted, true, true, false)
	if err != nil || finEmpty.Status != SwarmStatusCompleted {
		t.Fatalf("expected empty 0-task swarm completed with force=false, err=%v fin=%+v", err, finEmpty)
	}
}

func TestDefaultSQLiteLayoutPerTreeAndRemoteRootGuard(t *testing.T) {
	ctx := context.Background()

	// 1. Default EnvSQLiteLayout="" resolves to per_tree and nested local child shares root's nexum.db.
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLiteLayout, "")
	if got := SQLiteLayoutFromEnv(); got != SQLiteLayoutPerTree {
		t.Fatalf("expected default SQLiteLayoutFromEnv() == %q, got %q", SQLiteLayoutPerTree, got)
	}
	mgrTree, _, dirTree := newLineageTestManager(t)
	root, err := mgrTree.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID: "coord-def-pt", Title: "Default PerTree", GoalPurpose: "Share root DB",
	})
	if err != nil {
		t.Fatalf("InitSwarm root: %v", err)
	}
	w1, _ := mgrTree.SpawnMember(ctx, SpawnMemberRequest{SwarmID: root.SwarmID, CallerConvID: "coord-def-pt", Name: "w1", Role: RoleWorker, Brief: "w1"})
	_, _ = mgrTree.CreateTask(CreateTaskRequest{SwarmID: root.SwarmID, CallerConvID: "coord-def-pt", Name: "t1", Purpose: "sub", ReadOnly: true})
	t1Claimed, err := mgrTree.ClaimTask(ClaimTaskRequest{SwarmID: root.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t1"})
	if err != nil {
		t.Fatalf("ClaimTask t1: %v", err)
	}
	child, err := mgrTree.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID: w1.ConversationID, ParentSwarmID: root.SwarmID, ParentTaskName: "t1", Title: "Local Child", GoalPurpose: "share DB",
	})
	if err != nil {
		t.Fatalf("InitSwarm child: %v", err)
	}
	sbTree := testSQLBackend(t, mgrTree)
	if got := sbTree.OpenHandleCount(); got != 1 {
		t.Fatalf("expected OpenHandleCount()==1 under default per_tree layout, got %d", got)
	}
	if _, statErr := os.Stat(filepath.Join(dirTree, "swarms", child.SwarmID, "nexum.db")); !os.IsNotExist(statErr) {
		t.Fatalf("expected no child nexum.db under default per_tree, statErr=%v", statErr)
	}
	if owner, err := readDBOwnerMarker(filepath.Join(dirTree, "swarms", child.SwarmID)); err != nil || owner != root.SwarmID {
		t.Fatalf("expected child .db_owner=%q, got %q err=%v", root.SwarmID, owner, err)
	}

	// 2. Explicit EnvSQLiteLayout=per_swarm creates child's own nexum.db.
	t.Run("explicit_per_swarm", func(t *testing.T) {
		t.Setenv(EnvStoreBackend, StoreBackendSQLite)
		t.Setenv(EnvSQLiteLayout, SQLiteLayoutPerSwarm)
		if got := SQLiteLayoutFromEnv(); got != SQLiteLayoutPerSwarm {
			t.Fatalf("expected SQLiteLayoutFromEnv() == %q, got %q", SQLiteLayoutPerSwarm, got)
		}
		mgrPS, _, dirPS := newLineageTestManager(t)
		rPS, err := mgrPS.InitSwarm(ctx, InitSwarmRequest{
			CoordinatorConvID: "coord-ps", Title: "PerSwarm Root", GoalPurpose: "Separate DBs",
		})
		if err != nil {
			t.Fatalf("InitSwarm rPS: %v", err)
		}
		wPS, _ := mgrPS.SpawnMember(ctx, SpawnMemberRequest{SwarmID: rPS.SwarmID, CallerConvID: "coord-ps", Name: "wps", Role: RoleWorker, Brief: "wps"})
		_, _ = mgrPS.CreateTask(CreateTaskRequest{SwarmID: rPS.SwarmID, CallerConvID: "coord-ps", Name: "tps", Purpose: "sub", ReadOnly: true})
		_, _ = mgrPS.ClaimTask(ClaimTaskRequest{SwarmID: rPS.SwarmID, CallerConvID: wPS.ConversationID, TaskName: "tps"})
		cPS, err := mgrPS.InitSwarm(ctx, InitSwarmRequest{
			CoordinatorConvID: wPS.ConversationID, ParentSwarmID: rPS.SwarmID, ParentTaskName: "tps", Title: "PerSwarm Child", GoalPurpose: "own DB",
		})
		if err != nil {
			t.Fatalf("InitSwarm cPS: %v", err)
		}
		info, statErr := os.Stat(filepath.Join(dirPS, "swarms", cPS.SwarmID, "nexum.db"))
		if statErr != nil || info.IsDir() || info.Size() <= 0 {
			t.Fatalf("expected child nexum.db under per_swarm layout, info=%v err=%v", info, statErr)
		}
		if got := testSQLBackend(t, mgrPS).OpenHandleCount(); got != 2 {
			t.Fatalf("expected OpenHandleCount()==2 under per_swarm layout, got %d", got)
		}
	})

	// 3. Remote-root guard: bindBackendSwarmDBOwner with missing remote root creates NO phantom dir or .db_owner,
	//    and a local grandchild under an inbound remote child subtree root binds .db_owner to that local subtree root.
	remoteMgr, _, remoteDir := newLineageTestManager(t)
	missingRoot := "swm-remote-root-nonexistent"
	missingParent := "swm-remote-parent-nonexistent"
	probeDir := filepath.Join(remoteDir, "swarms", "swm-probe-child")
	if err := os.MkdirAll(probeDir, 0o700); err != nil {
		t.Fatalf("MkdirAll probeDir: %v", err)
	}
	if err := bindBackendSwarmDBOwner(remoteMgr.backend, probeDir, "swm-probe-child", missingParent, missingRoot); err != nil {
		t.Fatalf("bindBackendSwarmDBOwner missing remote root: %v", err)
	}
	if _, err := os.Stat(filepath.Join(remoteDir, "swarms", missingRoot)); !os.IsNotExist(err) {
		t.Fatalf("expected NO phantom directory for missing remote root %s, err=%v", missingRoot, err)
	}
	if _, err := os.Stat(filepath.Join(remoteDir, "swarms", missingParent)); !os.IsNotExist(err) {
		t.Fatalf("expected NO phantom directory for missing remote parent %s, err=%v", missingParent, err)
	}
	if _, err := os.Stat(filepath.Join(probeDir, dbOwnerMarkerFile)); !os.IsNotExist(err) {
		t.Fatalf("expected NO .db_owner when neither remote root nor parent exists locally, err=%v", err)
	}

	// Now initialize an inbound remote child subtree root on remoteMgr using a grant from mgrTree's root,
	// then sprout a local grandchild under it -> grandchild .db_owner MUST point to remoteChildID (NOT root.SwarmID)!
	lsRoot, _ := mgrTree.getLiveShallow(root.SwarmID)
	w1ID, w1Pub, ok, err := lsRoot.vault.Identity("w1")
	if err != nil || !ok {
		t.Fatalf("missing w1 identity: ok=%v err=%v", ok, err)
	}
	remoteChildID := "swm-remote-subtree-root"
	grantDraft := DelegationGrant{
		Version:           1,
		RootSwarmID:       root.SwarmID,
		ParentSwarmID:     root.SwarmID,
		ParentGoalID:      root.NexumGoalID,
		ParentTaskID:      t1Claimed.TaskID,
		ParentGeneration:  t1Claimed.Generation,
		DelegatePubID:     w1Pub.ID(),
		ChildSwarmID:      remoteChildID,
		Depth:             1,
		PathEnvelope:      []string{"sub/**"},
		Policy:            defaultRecursionPolicy(),
		RemoteMemberQuota: 10,
	}
	signedGrant, _, err := signDelegationGrant(lsRoot.vault, RoleCoordinator, grantDraft)
	if err != nil {
		t.Fatalf("signDelegationGrant: %v", err)
	}
	remoteCoord := "conv-remote-subtree-coord"
	if _, err := remoteMgr.InitRemoteChildSwarm(ctx, InitRemoteChildSwarmRequest{
		Grant:               signedGrant,
		GrantChain:          []DelegationGrant{signedGrant},
		RootAuthorityPub:    &signedGrant.ParentAuthorityPub,
		ParentTaskName:      "t1",
		Title:               "Remote Subtree Root",
		GoalPurpose:         "Local subtree root for remote grant",
		CoordinatorConvID:   remoteCoord,
		CoordinatorIdentity: &w1ID,
	}); err != nil {
		t.Fatalf("InitRemoteChildSwarm: %v", err)
	}
	if _, err := os.Stat(filepath.Join(remoteDir, "swarms", root.SwarmID)); !os.IsNotExist(err) {
		t.Fatalf("expected NO phantom remote root dir %s after InitRemoteChildSwarm, err=%v", root.SwarmID, err)
	}
	rVer, err := remoteMgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: remoteChildID, CallerConvID: remoteCoord, Name: "r-ver", Role: RoleVerifier, StartParked: true, Brief: "r-ver",
	})
	if err != nil {
		t.Fatalf("SpawnMember r-ver: %v", err)
	}
	rw, err := remoteMgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: remoteChildID, CallerConvID: remoteCoord, Name: "rw", Role: RoleWorker, Brief: "rw",
	})
	if err != nil {
		t.Fatalf("SpawnMember rw: %v", err)
	}
	if _, err := remoteMgr.CreateTask(CreateTaskRequest{
		SwarmID: remoteChildID, CallerConvID: remoteCoord, Name: "rt1", Purpose: "grandchild", ReadOnly: true,
	}); err != nil {
		t.Fatalf("CreateTask rt1: %v", err)
	}
	if _, err := remoteMgr.ClaimTask(ClaimTaskRequest{
		SwarmID: remoteChildID, CallerConvID: remoteCoord, TaskName: "rt1", Assignee: rw.Name, Witness: rVer.Name,
	}); err != nil {
		t.Fatalf("ClaimTask rt1: %v", err)
	}
	grandchild, err := remoteMgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID: rw.ConversationID,
		ParentSwarmID:     remoteChildID,
		ParentTaskName:    "rt1",
		Title:             "Grandchild Under Remote Subtree Root",
		GoalPurpose:       "Share local subtree root DB",
	})
	if err != nil {
		t.Fatalf("InitSwarm grandchild: %v", err)
	}
	if _, err := os.Stat(filepath.Join(remoteDir, "swarms", root.SwarmID)); !os.IsNotExist(err) {
		t.Fatalf("expected NO phantom remote root dir %s after grandchild sprout, err=%v", root.SwarmID, err)
	}
	gcDir := filepath.Join(remoteDir, "swarms", grandchild.SwarmID)
	if owner, err := readDBOwnerMarker(gcDir); err != nil || owner != remoteChildID {
		t.Fatalf("expected grandchild .db_owner == %q, got %q err=%v", remoteChildID, owner, err)
	}
	if _, statErr := os.Stat(filepath.Join(gcDir, "nexum.db")); !os.IsNotExist(statErr) {
		t.Fatalf("expected grandchild not to create its own nexum.db, statErr=%v", statErr)
	}
	if got := testSQLBackend(t, remoteMgr).OpenHandleCount(); got != 1 {
		t.Fatalf("expected OpenHandleCount()==1 on remoteMgr sharing local subtree root DB, got %d", got)
	}
}
