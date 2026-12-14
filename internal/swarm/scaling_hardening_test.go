package swarm

import (
	"context"
	"fmt"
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

func TestWakeParkImmediateFlush(t *testing.T) {
	ls := newTestFakeLS()
	ls.setStatus("conv-w1", "IDLE")
	delivered := make(chan string, 4)
	wr := newWakeRouter(ls, 5*time.Second, func(swarmID, memberName string, _ uint64, _ string) {
		delivered <- swarmID + ":" + memberName
	})
	defer wr.Stop()
	wr.SetAdaptiveDebounces(10*time.Millisecond, 5*time.Second, 5*time.Second)

	wr.ScheduleEvent(wakeRequest{
		swarmID: "sw-1", memberName: "ver-1", convID: "conv-w1", seq: 7,
		reason: "review ready", commitment: true, debounce: 5 * time.Second,
	})
	wantTrue(t, wr.FlushDeferredForMember("sw-1", "ver-1"), "FlushDeferredForMember")
	select {
	case got := <-delivered:
		wantEq(t, got, "sw-1:ver-1", "wake target")
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for immediate park-triggered wake flush")
	}
}

func TestWakeTrajCacheZeroCloneImmutable(t *testing.T) {
	ls := newTestFakeLS()
	ls.setStatus("conv-a", "IDLE")
	ls.setStatus("conv-b", "RUNNING")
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
				if err != nil || m["conv-a"].Status != "IDLE" || m["conv-b"].Status != "RUNNING" {
					t.Errorf("cachedSummaries err=%v m=%+v", err, m)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestAutoScaleVerifierInheritsModel(t *testing.T) {
	h := newFastHarness(t)
	h.ls.setModels([]lsclient.ModelInfo{
		{Label: "Claude Opus (Low)", ModelEnum: "opus-low", QuotaKnown: true, QuotaPct: 80},
		{Label: "Claude Opus (High)", ModelEnum: "opus-high", QuotaKnown: true, QuotaPct: 80},
		{Label: "Gemini Pro", ModelEnum: "pro", QuotaKnown: true, QuotaPct: 95},
	})
	root := h.initSwarm("coord-tier", "Tier Parity Root", "Verify auto-scale inherits opus-low", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.DefaultWitnessStrategy = "cross_family"
		r.DefaultWitnessCount = 2
	})
	root.spawn("ver-opus-1", RoleVerifier, "opus-low", parked)

	h.mgr.autoScalePoolVerifierAsync(root.id, "anthropic")
	scaled := root.state().Members["ver-anthropic-auto-2"]
	wantTrue(t, scaled != nil && scaled.ModelEnum == "opus-low", "scaled=%+v", scaled)
}

func TestScoreVerifierLatencyOverFreshness(t *testing.T) {
	lt := NewLatencyTracker()
	for i := 0; i < 6; i++ {
		lt.Record("google", 2*time.Second)
		lt.Record("anthropic", 3500*time.Millisecond)
	}
	sGoogle, sAnth := lt.Score("google", 0, 10), lt.Score("anthropic", 0, 0)
	wantTrue(t, sGoogle < sAnth, "google=%.1f >= anth=%.1f", sGoogle, sAnth)
	wantTrue(t, lt.Score("google", 0, 0) < sGoogle && sGoogle < lt.Score("google", 1, 0), "intra-family ordering")
}

func TestWatchdogTickNotBlockedByPeriodic(t *testing.T) {
	h := newFastHarness(t)
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	h.mgr.watchdog.SetPeriodicHookForTests(func(ctx context.Context, _ time.Time) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
		case <-ctx.Done():
		}
	})
	defer close(release)

	t0 := time.Now()
	h.mgr.watchdog.tick()
	wantTrue(t, time.Since(t0) <= 250*time.Millisecond, "watchdog.tick blocked: %v", time.Since(t0))
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("expected async periodic hook to start")
	}
	h.mgr.watchdog.ResetPeriodicForTests()
	h.mgr.watchdog.tick()
	wantEq(t, calls.Load(), int32(1), "non-overlapping periodic hook")
}

func TestFinishRootSwarmClosesDBAndTruncatesWAL(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	h := newFastHarness(t)
	root := h.initSwarm("coord-root-close", "Root Close Test", "Ensure finishing root closes SQLite DB and truncates WAL")
	sb := h.sqlBackend()
	wantTrue(t, sb.HasOpenSwarmDB(root.id), "expected open DB while active")

	root.finish(SwarmStatusCompleted, true)
	wantTrue(t, !sb.HasOpenSwarmDB(root.id), "expected DB closed immediately on finish")
	if info, statErr := os.Stat(filepath.Join(h.dir, "swarms", root.id, "nexum.db-wal")); statErr == nil && info.Size() != 0 {
		t.Fatalf("expected truncated WAL, got %d bytes", info.Size())
	}
	wantTrue(t, root.verifyTree(false).AllVerified, "VerifySwarmTree failed")
	wantTrue(t, !sb.HasOpenSwarmDB(root.id), "expected lazily reopened terminal DB closed")
}

func TestReportWorkSingleSlotValidationAndFullDissent(t *testing.T) {
	h := newFastHarness(t)
	root := h.initSwarm("coord-slot", "Slot & Dissent Test", "Validate single-slot errors and non-truncated gen+1 rework dissent",
		func(r *InitSwarmRequest) { r.AutoSettle = true; r.MaxAutoRework = 2 })
	ver := root.spawn("ver-1", RoleVerifier, "", parked)
	wrk := root.spawn("w-1", RoleWorker, "")
	root.task("t1", "produce output", func(r *CreateTaskRequest) { r.Witnesses = []string{ver.Name}; r.ReadOnly = true })
	root.selfClaim("t1", "w-1")

	_, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: root.id, CallerConvID: wrk.ConversationID, TaskName: "t1", Slot: "rust_spec", Content: "hello", Summary: "bad slot",
	})
	wantErr(t, err, "not declared in task", `use "output"`)

	root.report("w-1", "t1", "v1 deliverable")
	sentinel := "UNIQUE_FIX_MARKER_AT_CHAR_700"
	root.review("ver-1", "t1", true, strings.Repeat("detailed defect context ", 28)+sentinel)
	h.ls.waitSentContains(t, wrk.ConversationID, sentinel, 2*time.Second)
}

func TestWorkspaceHookCollapsesTreeAndRanksRelevantLeases(t *testing.T) {
	h := newFastHarness(t)
	wsDir := t.TempDir()
	wsURI := "file://" + wsDir

	r1 := h.initSwarm("coord-r1", "Root One", "work on zpkg", func(r *InitSwarmRequest) { r.WorkspaceURIs = []string{wsURI} })
	w1 := r1.spawn("w1", RoleWorker, "")
	r1.task("t_z", "edit zpkg", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"zpkg/a.go"} })
	r1.claim("t_z", "", func(r *ClaimTaskRequest) { r.CallerConvID = w1.ConversationID })

	verBefore := h.mgr.wsBus.RoomSnapshot(wsDir).Version
	child := r1.sprout("w1", "t_z", "R1 Child")
	verAfter := h.mgr.wsBus.RoomSnapshot(wsDir).Version
	wantEq(t, verAfter, verBefore, "lease-less child must not bump version")
	wantTrue(t, !strings.Contains(h.mgr.BuildWorkspaceContextForHook("coord-r1", "", []string{wsDir}, "session-start", 1), child.id),
		"same-tree child must be excluded")

	r2 := h.initSwarm("coord-r2", "Root Two", "peer", func(r *InitSwarmRequest) { r.WorkspaceURIs = []string{wsURI} })
	w2 := r2.spawn("w2", RoleWorker, "")
	reads := make([]string, 0, 16)
	for i := 0; i < 15; i++ {
		reads = append(reads, "aaa/file_"+string(rune('a'+i))+".go")
	}
	reads = append(reads, "zpkg/b.go")
	r2.task("t_peer", "read many", func(r *CreateTaskRequest) { r.ReadPaths = reads })
	r2.claim("t_peer", "", func(r *ClaimTaskRequest) { r.CallerConvID = w2.ConversationID })

	hook := h.mgr.BuildWorkspaceContextForHook(w1.ConversationID, "", []string{wsDir}, "session-start", 1)
	wantContains(t, hook, "zpkg/b.go", "relevant lease")
	wantContains(t, hook, "peers=1>", "collapsed peer count")
}

func TestOrderSwarmsFairlyAndDepthDescUnderPressure(t *testing.T) {
	swarms := []*liveSwarm{
		{swarmID: "r1-d0"}, {swarmID: "r1-d5"},
		{swarmID: "r2-d0"}, {swarmID: "r2-d5"},
		{swarmID: "r3-d0"}, {swarmID: "r3-d5"},
	}
	roots := map[string]string{"r1-d0": "r1", "r1-d5": "r1", "r2-d0": "r2", "r2-d5": "r2", "r3-d0": "r3", "r3-d5": "r3"}
	depths := map[string]int{"r1-d0": 0, "r1-d5": 5, "r2-d0": 0, "r2-d5": 5, "r3-d0": 0, "r3-d5": 5}
	orderSwarmsFairlyWithMeta(swarms, roots, depths, 2, true)
	for i, w := range []string{"r3-d5", "r1-d5", "r2-d5", "r3-d0", "r1-d0", "r2-d0"} {
		wantEq(t, swarms[i].swarmID, w, fmt.Sprintf("pos %d", i))
	}
}

func TestPerTreeSQLiteLayoutRoundTripAndVerify(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLiteLayout, SQLiteLayoutPerTree)
	h := newFastHarness(t)
	root := h.initSwarm("coord-pt", "PerTree Root", "6-depth shared SQLite tree", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.DefaultWitnessCount = 1
		r.Recursion = &RecursionPolicy{MaxDepth: 8, MaxActiveSwarms: 32, MaxTreeMembers: 64, MaxChildrenPerNode: 8, MaxConcurrentActive: 64}
	})
	ver := root.spawn("ver-1", RoleVerifier, "", parked)

	type frame struct {
		fix        *swarmFixture
		workerName string
		taskName   string
		childID    string
	}
	var stack []frame
	cur := root
	for d := 0; d < 6; d++ {
		tn := "t_d" + string(rune('0'+d))
		cur.spawn("w", RoleWorker, "")
		cur.task(tn, "level task", roTask)
		cur.claim(tn, "", func(r *ClaimTaskRequest) { r.CallerConvID = cur.conv("w") })
		fr := frame{fix: cur, workerName: "w", taskName: tn}
		if d < 5 {
			ch := cur.sprout("w", tn, "Child "+tn, func(r *InitSwarmRequest) {
				r.AutoSettle = true
				r.InheritVerifiers = boolPtr(true)
				r.DefaultWitnessCount = 1
			})
			fr.childID = ch.id
			_, statErr := os.Stat(filepath.Join(h.dir, "swarms", ch.id, "nexum.db"))
			wantTrue(t, os.IsNotExist(statErr), "child %s created own nexum.db", ch.id)
			cur = ch
		}
		stack = append(stack, fr)
	}

	sb := h.sqlBackend()
	wantEq(t, sb.OpenHandleCount(), 1, "shared SQLite handle count")

	for i := len(stack) - 1; i >= 0; i-- {
		f := stack[i]
		var children []string
		if f.childID != "" {
			noErr(t, drop(h.mgr.FinishSwarmWithOptions(h.ctx, f.childID, f.fix.conv(f.workerName), SwarmStatusCompleted, true)), "finish child")
			children = []string{f.childID}
		}
		f.fix.report(f.workerName, f.taskName, "verified output "+f.taskName, func(r *ReportWorkRequest) { r.ChildSwarmIDs = children })
		f.fix.review(ver.ConversationID, f.taskName, false, "approved")
	}
	root.finish(SwarmStatusCompleted, true)
	wantEq(t, sb.OpenHandleCount(), 0, "handles after root finish")
	rep := root.verifyTree(false)
	wantTrue(t, rep.AllVerified && rep.CrossTreeIndependent && rep.DelegationVerified, "VerifySwarmTree: %+v", rep)
	wantEq(t, sb.OpenHandleCount(), 0, "handles after VerifySwarmTree")
}

func TestWorkspaceBroadcastToAllTargetsRootsOnly(t *testing.T) {
	h := newTestHarness(t, withTiming(10*time.Millisecond, 5*time.Millisecond), withIdleWait(true))
	repoDir := initTestGitRepo(t)
	wsURI := "file://" + repoDir

	hasPeerMsg := func(f *swarmFixture, substr string) bool {
		t.Helper()
		entries, _, err := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 100)
		noErr(t, err, "ReadBoard "+f.id)
		return slices.ContainsFunc(entries, func(e BoardEntry) bool {
			return e.Action == "workspace_peer_message" && strings.Contains(e.Text, substr)
		})
	}

	mkTree := func(label, tn, owned, read string) (*swarmFixture, *swarmFixture, *MemberRecord) {
		r := h.initSwarm("coord-ws-"+label, "Root "+label, "work "+label, func(req *InitSwarmRequest) { req.WorkspaceURIs = []string{wsURI} })
		w := r.spawn("w"+label, RoleWorker, "")
		r.task(tn, "path task", func(req *CreateTaskRequest) {
			if owned != "" {
				req.OwnedPaths = []string{owned}
			}
			if read != "" {
				req.ReadPaths = []string{read}
			}
		})
		r.claim(tn, "", func(req *ClaimTaskRequest) { req.CallerConvID = w.ConversationID })
		return r, r.sprout(w.Name, tn, "Child "+label), w
	}
	rootA, childA, wA := mkTree("a", "ta", "pkg/a.go", "")
	rootB, childB, wB := mkTree("b", "tb", "", "aaa/first.go")
	_ = wB

	soloConv := "conv-ws-solo"
	noErr(t, drop(h.mgr.WorkspaceJoin(WorkspaceJoinRequest{WorkspaceURIs: []string{wsURI}, CallerConvID: soloConv, Label: "solo-peer"})), "WorkspaceJoin")

	msgAAll := "broadcast-from-A-to-all"
	noErr(t, drop(h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsURI}, SwarmID: rootA.id, CallerConvID: rootA.coordConv, To: "all", Intent: "request_reply", Text: msgAAll,
	})), "A->all")
	wantTrue(t, hasPeerMsg(rootB, msgAAll) && !hasPeerMsg(rootA, msgAAll) && !hasPeerMsg(childA, msgAAll) && !hasPeerMsg(childB, msgAAll), "A->all routing")
	soloRead, err := h.mgr.WorkspaceRead(WorkspaceReadRequest{WorkspaceURIs: []string{wsURI}, CallerConvID: soloConv, UnreadOnly: true})
	noErr(t, err, "solo read")
	wantTrue(t, slices.ContainsFunc(soloRead.Events, func(ev WorkspaceEvent) bool { return strings.Contains(ev.Body, msgAAll) }), "solo missed A->all")
	h.ls.waitSentContains(t, soloConv, msgAAll, time.Second)

	msgAc1All := "broadcast-from-Ac1-to-all"
	noErr(t, drop(h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsURI}, SwarmID: childA.id, CallerConvID: wA.ConversationID, To: "all", Intent: "fyi", Text: msgAc1All,
	})), "Ac1->all")
	wantTrue(t, hasPeerMsg(rootB, msgAc1All) && !hasPeerMsg(rootA, msgAc1All) && !hasPeerMsg(childA, msgAc1All) && !hasPeerMsg(childB, msgAc1All), "Ac1->all routing")

	msgDirect := "direct-from-A-to-Bc1"
	noErr(t, drop(h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsURI}, SwarmID: rootA.id, CallerConvID: rootA.coordConv, To: childB.id, Intent: "fyi", Text: msgDirect,
	})), "A->Bc1")
	wantTrue(t, hasPeerMsg(childB, msgDirect) && !hasPeerMsg(rootB, msgDirect) && !hasPeerMsg(childA, msgDirect), "direct routing")

	stWS, err := h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WorkspaceURIs: []string{wsURI}})
	noErr(t, err, "WorkspaceStatus")
	wantTrue(t, stWS.RepoFingerprint != "", "empty RepoFingerprint")
	msgRemoteAll := "inbound-remote-to-all"
	noErr(t, h.mgr.IngestRemoteWorkspaceMessage("peer-remote-01", "pub-remote-01", WorkspaceEvent{
		RepoFingerprint: stWS.RepoFingerprint, FromSession: "swm-remote-origin", ToSession: "all", Intent: "fyi", Body: msgRemoteAll, OriginMsgID: "origin-remote-all-1",
	}), "IngestRemoteWorkspaceMessage")
	wantTrue(t, hasPeerMsg(rootA, msgRemoteAll) && hasPeerMsg(rootB, msgRemoteAll) && !hasPeerMsg(childA, msgRemoteAll) && !hasPeerMsg(childB, msgRemoteAll), "remote to=all routing")

	rootC := h.initSwarm("coord-ws-c", "Root C", "write zzz", func(r *InitSwarmRequest) { r.WorkspaceURIs = []string{wsURI} })
	wC := rootC.spawn("wc", RoleWorker, "")
	rootC.task("tc", "write zzz/second.go", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"zzz/second.go"} })
	rootC.claim("tc", "", func(r *ClaimTaskRequest) { r.CallerConvID = wC.ConversationID })

	hook := h.mgr.BuildWorkspaceContextForHook(wA.ConversationID, "", []string{repoDir}, "session-start", 1)
	writeIdx, readIdx := strings.Index(hook, "[lease:write] "+rootC.id), strings.Index(hook, "[lease:read] "+rootB.id)
	wantTrue(t, writeIdx >= 0 && readIdx >= 0 && writeIdx < readIdx, "expected write(%d) < read(%d) in:\n%s", writeIdx, readIdx, hook)
}

func TestWatchdogRecoversEmptyChildSwarmOnIdleAndError(t *testing.T) {
	// Drive the watchdog with the explicit tick below, after every child
	// and both controls have their final state.
	h := newTestHarness(t, withTiming(time.Hour, 5*time.Millisecond), withIdleWait(true))
	root := h.initSwarm("conv-wd-empty-root", "WD Empty Child Root", "Recover stalled empty child swarms on IDLE/ERROR/FAILED",
		func(r *InitSwarmRequest) { r.AutoSettle = true; r.AutoEscalate = boolPtr(true) })

	old := time.Now().UTC().Add(-10 * time.Minute)
	age := func(taskName, workerName, childID string) {
		lsParent, _ := h.mgr.getLiveShallow(root.id)
		lsParent.mu.Lock()
		mutateTaskForTest(lsParent, taskName, func(task *TaskRecord) { task.UpdatedAt = old })
		mutateMemberForTest(lsParent, workerName, func(member *MemberRecord) { member.LastActiveAt = old })
		lsParent.mu.Unlock()
		if lsChild, err := h.mgr.getLiveShallow(childID); err == nil && lsChild != nil {
			lsChild.mu.Lock()
			mutateMetadataForTest(lsChild, func(st *SwarmSnapshot) { st.UpdatedAt = old })
			if cm := lsChild.aggregate.Member(RoleCoordinator); cm != nil {
				mutateMemberForTest(lsChild, RoleCoordinator, func(m *MemberRecord) { m.LastActiveAt = old })
			}
			lsChild.mu.Unlock()
		}
	}

	type caseRec struct{ workerName, convID, childID string }
	var cases []caseRec
	// Delegation is simulated synchronously. A delayed claim notification
	// would refresh LastActiveAt after we age the lease. Recovery wakes
	// remain enabled and must reach all three workers.
	delegated := func(r *ClaimTaskRequest) { r.SuppressWake = true }
	for i, st := range []string{"CASCADE_RUN_STATUS_IDLE", "CASCADE_RUN_STATUS_ERROR", "CASCADE_RUN_STATUS_FAILED"} {
		wn, tn := "w_empty_"+string(rune('a'+i)), "t_empty_"+string(rune('a'+i))
		w := root.spawn(wn, RoleWorker, "flash-lite")
		root.task(tn, "delegate", roTask)
		root.claim(tn, wn, delegated)
		ch := root.sprout(wn, tn, "Empty Child "+tn)
		h.ls.setStatus(w.ConversationID, st)
		age(tn, wn, ch.id)
		cases = append(cases, caseRec{wn, w.ConversationID, ch.id})
	}

	wNonEmpty := root.spawn("w_nonempty", RoleWorker, "flash-lite")
	root.task("t_nonempty", "delegate 1-task child", roTask)
	root.claim("t_nonempty", "w_nonempty", delegated)
	chNonEmpty := root.sprout("w_nonempty", "t_nonempty", "1-Task Child")
	chNonEmpty.task("sub_t1", "child work", roTask)
	h.ls.setStatus(wNonEmpty.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	age("t_nonempty", "w_nonempty", chNonEmpty.id)

	wRemote := root.spawn("w_remote", RoleWorker, "flash-lite")
	root.task("t_remote", "delegate remote", roTask)
	root.claim("t_remote", "w_remote", delegated)
	lsRoot, err := h.mgr.getLiveShallow(root.id)
	noErr(t, err, "lsRoot")
	lsRoot.mu.Lock()
	mutateTaskForTest(lsRoot, "t_remote", func(task *TaskRecord) { task.DelegatedChildSwarmID = "swm-remote-child-active-only" })
	lsRoot.treeTracker.RegisterSwarm("swm-remote-child-active-only", root.id, nil, true, old)
	lsRoot.mu.Unlock()
	h.ls.setStatus(wRemote.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	age("t_remote", "w_remote", "")

	_, _, _, stalled := h.mgr.collectWatchdogState(45*time.Second, 60*time.Second)
	wantEq(t, len(stalled), len(cases), "all empty child leases eligible for recovery")
	for _, sa := range stalled {
		wantTrue(t, sa.taskName != "t_nonempty" && sa.taskName != "t_remote", "control %q leaked: %+v", sa.taskName, sa)
	}

	h.mgr.watchdog.tick()
	for _, tc := range cases {
		prompt := h.ls.waitSentContains(t, tc.convID, "ACTIVE LEASE RECOVERY", 2*time.Second)
		wantContains(t, prompt, tc.childID, tc.workerName+" childID")
	}

	snap := root.state()
	wantEscalated := ModelForCostTier(CostTierStandard)
	for _, tc := range cases {
		wantEq(t, snap.Members[tc.workerName].ModelRequested, wantEscalated, tc.workerName+" escalated")
	}
	wantEq(t, snap.Members["w_nonempty"].ModelRequested, "flash-lite", "w_nonempty untouched")
	wantEq(t, snap.Members["w_remote"].ModelRequested, "flash-lite", "w_remote untouched")
	for _, ctrlConv := range []string{wNonEmpty.ConversationID, wRemote.ConversationID} {
		for _, m := range h.ls.sentFor(ctrlConv) {
			wantTrue(t, !strings.Contains(m.Prompt, "ACTIVE LEASE RECOVERY"), "control %s got recovery wake", ctrlConv)
		}
	}
}

func TestFinishSwarmRejectsNonTerminalCompletedWithoutForce(t *testing.T) {
	h := newFastHarness(t)
	root := h.initSwarm("conv-finish-guard", "Finish Guard Root", "Guard completed status",
		func(r *InitSwarmRequest) { r.DefaultWitnessCount = 1 })
	ver := root.spawn("ver-1", RoleVerifier, "", parked)
	w1 := root.spawn("w1", RoleWorker, "")
	root.task("t_guard", "work", func(r *CreateTaskRequest) { r.Witnesses = []string{ver.Name}; r.ReadOnly = true })

	var childID string
	mustRejectFinish := func(phase, wantErrSub string) {
		t.Helper()
		_, err := h.mgr.FinishSwarmWithOptions(h.ctx, root.id, root.coordConv, SwarmStatusCompleted, true)
		wantErr(t, err, wantErrSub)
		cur := root.state()
		wantTrue(t, cur.Status == SwarmStatusActive && cur.Members["w1"].State != MemberStateKilled && cur.Members["ver-1"].State != MemberStateKilled,
			"%s: swarm/members modified", phase)
		wantTrue(t, !slices.Contains(h.ls.cancelledList(), w1.ConversationID) && !slices.Contains(h.ls.cancelledList(), ver.ConversationID),
			"%s: unexpected cancellations %v", phase, h.ls.cancelledList())
		if childID != "" {
			chCur, ok := h.mgr.GetSwarm(childID)
			wantTrue(t, ok && chCur.Status == SwarmStatusActive, "%s: child not active", phase)
		}
	}

	mustRejectFinish("unclaimed", "t_guard (unclaimed)")

	root.selfClaim("t_guard", "w1")
	child := root.sprout("w1", "t_guard", "Active Child")
	childID = child.id
	mustRejectFinish("active", "t_guard (active)")

	child.finish(SwarmStatusCompleted, true)
	childID = ""
	root.report("w1", "t_guard", "done")
	mustRejectFinish("reported", "t_guard (reported)")

	root.review("ver-1", "t_guard", false, "ok")
	root.resolve("t_guard", "accept", "ok")
	root.openAccord("g_open", "Block completed while open", []string{w1.Name}, []AccordOptionSpec{{ID: "opt_a", Title: "Option A"}})
	wantEq(t, root.state().Accords["g_open"].Phase, nex.AccordPhaseOpen, "open accord")
	mustRejectFinish("open_accord", "g_open")

	root.task("t_forced", "active during forced finish", roTask)
	root.selfClaim("t_forced", "w1")
	childForced := root.sprout("w1", "t_forced", "Forced Child")
	finForced, err := h.mgr.FinishSwarmWithForce(h.ctx, root.id, root.coordConv, SwarmStatusCompleted, true, true, true)
	noErr(t, err, "FinishSwarmWithForce")
	wantEq(t, finForced.Status, SwarmStatusCompleted, "forced status")
	wantTrue(t, childForced.state().Status != SwarmStatusActive, "childForced cascaded")

	sCancel := h.initSwarm("conv-finish-cancel", "Cancel Allowed", "Cancel with open work")
	sCancel.spawn("wc", RoleWorker, "")
	sCancel.task("t_open", "open", roTask)
	sCancel.selfClaim("t_open", "wc")
	wantEq(t, sCancel.finish(SwarmStatusCancelled, true).Status, SwarmStatusCancelled, "cancelled status")

	sEmpty := h.initSwarm("conv-finish-empty", "Empty Completed", "0 tasks 0 accords")
	finEmpty, err := h.mgr.FinishSwarmWithForce(h.ctx, sEmpty.id, sEmpty.coordConv, SwarmStatusCompleted, true, true, false)
	noErr(t, err, "empty force=false")
	wantEq(t, finEmpty.Status, SwarmStatusCompleted, "empty status")
}

func TestDefaultSQLiteLayoutPerTreeAndRemoteRootGuard(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLiteLayout, "")
	wantEq(t, SQLiteLayoutFromEnv(), SQLiteLayoutPerTree, "default SQLiteLayoutFromEnv")

	hTree := newFastHarness(t)
	root := hTree.initSwarm("coord-def-pt", "Default PerTree", "Share root DB")
	root.spawn("w1", RoleWorker, "")
	root.task("t1", "sub", roTask)
	t1Claimed := root.selfClaim("t1", "w1")
	child := root.sprout("w1", "t1", "Local Child")
	wantEq(t, hTree.sqlBackend().OpenHandleCount(), 1, "per_tree OpenHandleCount")
	_, statErr := os.Stat(filepath.Join(hTree.dir, "swarms", child.id, "nexum.db"))
	wantTrue(t, os.IsNotExist(statErr), "child created nexum.db")
	owner, err := readDBOwnerMarker(filepath.Join(hTree.dir, "swarms", child.id))
	wantTrue(t, err == nil && owner == root.id, "owner=%q err=%v", owner, err)

	t.Run("explicit_per_swarm", func(t *testing.T) {
		t.Setenv(EnvStoreBackend, StoreBackendSQLite)
		t.Setenv(EnvSQLiteLayout, SQLiteLayoutPerSwarm)
		wantEq(t, SQLiteLayoutFromEnv(), SQLiteLayoutPerSwarm, "per_swarm env")
		hPS := newFastHarness(t)
		rPS := hPS.initSwarm("coord-ps", "PerSwarm Root", "Separate DBs")
		rPS.spawn("wps", RoleWorker, "")
		rPS.task("tps", "sub", roTask)
		rPS.selfClaim("tps", "wps")
		cPS := rPS.sprout("wps", "tps", "PerSwarm Child")
		info, sErr := os.Stat(filepath.Join(hPS.dir, "swarms", cPS.id, "nexum.db"))
		wantTrue(t, sErr == nil && !info.IsDir() && info.Size() > 0, "expected child nexum.db, err=%v", sErr)
		wantEq(t, hPS.sqlBackend().OpenHandleCount(), 2, "per_swarm OpenHandleCount")
	})

	hRem := newFastHarness(t)
	missingRoot, missingParent := "swm-remote-root-nonexistent", "swm-remote-parent-nonexistent"
	probeDir := filepath.Join(hRem.dir, "swarms", "swm-probe-child")
	noErr(t, os.MkdirAll(probeDir, 0o700), "MkdirAll probeDir")
	noErr(t, bindBackendSwarmDBOwner(hRem.mgr.backend, probeDir, "swm-probe-child", missingParent, missingRoot), "bindBackendSwarmDBOwner")
	for _, p := range []string{
		filepath.Join(hRem.dir, "swarms", missingRoot),
		filepath.Join(hRem.dir, "swarms", missingParent),
		filepath.Join(probeDir, dbOwnerMarkerFile),
	} {
		_, sErr := os.Stat(p)
		wantTrue(t, os.IsNotExist(sErr), "unexpected phantom path %s", p)
	}

	lsRoot, err := hTree.mgr.getLiveShallow(root.id)
	noErr(t, err, "lsRoot")
	w1ID, w1Pub, ok, err := lsRoot.vault.Identity("w1")
	wantTrue(t, err == nil && ok, "w1 identity")
	remoteChildID := "swm-remote-subtree-root"
	signedGrant, _, err := signDelegationGrant(lsRoot.vault, RoleCoordinator, DelegationGrant{
		Version: 1, RootSwarmID: root.id, ParentSwarmID: root.id, ParentGoalID: root.snap.NexumGoalID,
		ParentTaskID: t1Claimed.TaskID, ParentGeneration: t1Claimed.Generation, DelegatePubID: w1Pub.ID(),
		ChildSwarmID: remoteChildID, Depth: 1, PathEnvelope: []string{"sub/**"}, Policy: defaultRecursionPolicy(), RemoteMemberQuota: 10,
	})
	noErr(t, err, "signDelegationGrant")
	remoteCoord := "conv-remote-subtree-coord"
	noErr(t, drop(hRem.mgr.InitRemoteChildSwarm(hRem.ctx, InitRemoteChildSwarmRequest{
		Grant: signedGrant, GrantChain: []DelegationGrant{signedGrant}, RootAuthorityPub: &signedGrant.ParentAuthorityPub,
		ParentTaskName: "t1", Title: "Remote Subtree Root", GoalPurpose: "Local subtree root",
		CoordinatorConvID: remoteCoord, CoordinatorIdentity: &w1ID,
	})), "InitRemoteChildSwarm")
	_, sErr := os.Stat(filepath.Join(hRem.dir, "swarms", root.id))
	wantTrue(t, os.IsNotExist(sErr), "phantom remote root dir")

	remSub := &swarmFixture{t: t, h: hRem, mgr: hRem.mgr, ls: hRem.ls, id: remoteChildID, coordConv: remoteCoord, convs: map[string]string{RoleCoordinator: remoteCoord}}
	rVer := remSub.spawn("r-ver", RoleVerifier, "", parked)
	rw := remSub.spawn("rw", RoleWorker, "")
	remSub.task("rt1", "grandchild", roTask)
	remSub.claim("rt1", rw.Name, func(r *ClaimTaskRequest) { r.Witness = rVer.Name })
	grandchild := remSub.sprout("rw", "rt1", "Grandchild Under Remote Subtree Root")

	_, sErr2 := os.Stat(filepath.Join(hRem.dir, "swarms", root.id))
	wantTrue(t, os.IsNotExist(sErr2), "phantom remote root dir after grandchild")
	gcDir := filepath.Join(hRem.dir, "swarms", grandchild.id)
	gcOwner, err := readDBOwnerMarker(gcDir)
	wantTrue(t, err == nil && gcOwner == remoteChildID, "gcOwner=%q err=%v", gcOwner, err)
	_, sErr3 := os.Stat(filepath.Join(gcDir, "nexum.db"))
	wantTrue(t, os.IsNotExist(sErr3), "grandchild created own nexum.db")
	wantEq(t, hRem.sqlBackend().OpenHandleCount(), 1, "remoteMgr OpenHandleCount")
}
