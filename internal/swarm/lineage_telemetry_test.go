package swarm

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

type lineageEventRecorder struct {
	mu     sync.Mutex
	events []telemetry.Event
	onEmit func(telemetry.Event)
}

func (r *lineageEventRecorder) setOnEmit(fn func(telemetry.Event)) {
	r.mu.Lock()
	r.onEmit = fn
	r.mu.Unlock()
}

func (r *lineageEventRecorder) Emit(ev telemetry.Event) {
	r.mu.Lock()
	fn := r.onEmit
	r.mu.Unlock()
	if fn != nil {
		fn(ev)
	}
	r.mu.Lock()
	r.events = append(r.events, ev)
	r.mu.Unlock()
}

func (r *lineageEventRecorder) snapshot() []telemetry.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]telemetry.Event, len(r.events))
	copy(out, r.events)
	return out
}

func (r *lineageEventRecorder) count(action, outcome string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, ev := range r.events {
		if ev.Component == "nexum" && ev.Action == action && ev.Outcome == outcome {
			n++
		}
	}
	return n
}

func TestLineageTelemetry_CryptoEventsAndLockFreeEmit(t *testing.T) {
	prevSink := telemetry.Default().Sink()
	rec := &lineageEventRecorder{}
	telemetry.Default().SetSink(rec)
	t.Cleanup(func() {
		telemetry.Default().SetSink(prevSink)
	})

	mgr, _, _ := newLineageTestManager(t)
	mgr.promptSupervisor.Stop()
	remoteMgr, _, _ := newLineageTestManager(t)
	remoteMgr.promptSupervisor.Stop()
	ctx := context.Background()

	rootCoord := "conv-lt-root"
	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "LT Root",
		GoalPurpose:       "Verify lineage crypto telemetry",
		CoordinatorConvID: rootCoord,
	})
	if err != nil {
		t.Fatalf("InitSwarm root: %v", err)
	}
	va, vg := spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		Name:         "w1",
		Role:         RoleWorker,
		Brief:        "child coordinator",
	})
	if err != nil {
		t.Fatalf("SpawnMember w1: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		Name:         "t1",
		Purpose:      "delegate child work",
		OwnedPaths:   []string{"pkg/**"},
	}); err != nil {
		t.Fatalf("CreateTask t1: %v", err)
	}
	t1Claimed, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		TaskName:     "t1",
		Assignee:     "w1",
		Witnesses:    []string{va.Name, vg.Name},
	})
	if err != nil {
		t.Fatalf("ClaimTask t1: %v", err)
	}

	ls0, err := mgr.getLiveShallow(s0.SwarmID)
	if err != nil {
		t.Fatalf("getLiveShallow root: %v", err)
	}
	var parentLockHeldDuringEmit atomic.Bool
	rec.setOnEmit(func(ev telemetry.Event) {
		if ev.Action != "delegation_sign" {
			return
		}
		// Bounded TryLock retry ignores transient locks from background waker/flusher
		// goroutines while reliably flagging if the emitting goroutine still holds ls0.mu.
		deadline := time.Now().Add(500 * time.Millisecond)
		for !ls0.mu.TryLock() {
			if time.Now().After(deadline) {
				parentLockHeldDuringEmit.Store(true)
				return
			}
			time.Sleep(time.Millisecond)
		}
		ls0.mu.Unlock()
	})

	// 1. Local child init -> delegation_sign (ok) emitted strictly after parentLS.mu.Unlock().
	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "LT Child",
		GoalPurpose:       "subwork",
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t1",
		CoordinatorConvID: w1.ConversationID,
	})
	if err != nil {
		t.Fatalf("InitSwarm child: %v", err)
	}
	rec.setOnEmit(nil)
	if parentLockHeldDuringEmit.Load() {
		t.Fatalf("parentLS.mu was held while emitting delegation_sign telemetry event")
	}

	ls1, err := mgr.getLiveShallow(s1.SwarmID)
	if err != nil {
		t.Fatalf("getLiveShallow child: %v", err)
	}
	ls1.mu.RLock()
	rm1 := SnapshotRuntimeMetrics(ls1.snapshotLocked(), time.Now().UTC())
	ls1.mu.RUnlock()
	if rm1.PeakConcurrentWorking != 1 || rm1.PeakTotalMembers != 1 || rm1.LastSampleAt == nil {
		t.Fatalf("child InitSwarm RuntimeMetrics = %+v, want peak working=1, total=1, non-nil LastSampleAt", rm1)
	}

	// Direct delegation_sign error path (nil vault).
	if _, _, err := signDelegationGrant(nil, RoleCoordinator, DelegationGrant{}); err == nil {
		t.Fatalf("expected error from signDelegationGrant(nil, ...)")
	}

	// 2. VerifyDelegationGrant ok + error paths.
	if err := VerifyDelegationGrant(s1.Lineage.DelegationGrant, &s1.Lineage.DelegationGrant.ParentAuthorityPub, time.Now().UTC()); err != nil {
		t.Fatalf("VerifyDelegationGrant valid: %v", err)
	}
	if err := VerifyDelegationGrant(nil, nil, time.Now().UTC()); err == nil {
		t.Fatalf("expected error from VerifyDelegationGrant(nil, ...)")
	}

	// 3. InitRemoteChildSwarm member init occupancy sample.
	w1ID, w1Pub, ok, err := ls0.vault.Identity("w1")
	if err != nil || !ok {
		t.Fatalf("missing w1 identity: %v", err)
	}
	remoteGrant, _, err := signDelegationGrant(ls0.vault, RoleCoordinator, DelegationGrant{
		Version:           1,
		RootSwarmID:       s0.SwarmID,
		ParentSwarmID:     s0.SwarmID,
		ParentGoalID:      s0.NexumGoalID,
		ParentTaskID:      t1Claimed.TaskID,
		ParentGeneration:  t1Claimed.Generation,
		DelegatePubID:     w1Pub.ID(),
		ChildSwarmID:      "swm-lt-remote-001",
		Depth:             1,
		PathEnvelope:      []string{"pkg/**"},
		Policy:            defaultRecursionPolicy(),
		RemoteMemberQuota: 4,
	})
	if err != nil {
		t.Fatalf("signDelegationGrant remote: %v", err)
	}
	if _, err := remoteMgr.InitRemoteChildSwarm(ctx, InitRemoteChildSwarmRequest{
		Grant:               remoteGrant,
		GrantChain:          []DelegationGrant{remoteGrant},
		RootAuthorityPub:    &remoteGrant.ParentAuthorityPub,
		ParentTaskName:      "t1",
		Title:               "LT Remote Child",
		GoalPurpose:         "remote subwork",
		CoordinatorConvID:   "conv-lt-remote-coord",
		CoordinatorIdentity: &w1ID,
		AncestorWitnessIDs:  []string{va.ConversationID, va.PublicID, vg.ConversationID, vg.PublicID},
	}); err != nil {
		t.Fatalf("InitRemoteChildSwarm: %v", err)
	}
	lsRem, err := remoteMgr.getLiveShallow("swm-lt-remote-001")
	if err != nil {
		t.Fatalf("getLiveShallow remote child: %v", err)
	}
	lsRem.mu.RLock()
	rmRem := SnapshotRuntimeMetrics(lsRem.snapshotLocked(), time.Now().UTC())
	lsRem.mu.RUnlock()
	if rmRem.PeakConcurrentWorking != 1 || rmRem.PeakTotalMembers != 1 || rmRem.LastSampleAt == nil {
		t.Fatalf("InitRemoteChildSwarm RuntimeMetrics = %+v, want peak working=1, total=1, non-nil LastSampleAt", rmRem)
	}

	// 4. Child rollup sealing ok (after finishing s1) + error (on root s0).
	if _, err := mgr.finishSwarmCascade(ctx, s1.SwarmID, w1.ConversationID, SwarmStatusCompleted, false, false); err != nil {
		t.Fatalf("finishSwarmCascade s1: %v", err)
	}
	if _, _, err := mgr.buildChildSwarmProofRollup(s0.SwarmID, "t1", t1Claimed.TaskID, t1Claimed.Generation, s1.SwarmID); err != nil {
		t.Fatalf("buildChildSwarmProofRollup s1: %v", err)
	}
	if _, _, err := mgr.buildChildSwarmProofRollup("", "", "", 0, s0.SwarmID); err == nil {
		t.Fatalf("expected error from buildChildSwarmProofRollup on root swarm")
	}

	// 5. VerifySwarmTree ok (clean root swarm) + error (unfinalized child task & missing swarm)
	// without double-counting ObserveVerifySwarmProofs.
	sClean, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "LT Clean Root",
		GoalPurpose:       "Verify clean tree telemetry",
		CoordinatorConvID: "conv-lt-clean-root",
	})
	if err != nil {
		t.Fatalf("InitSwarm clean root: %v", err)
	}
	beforeVerify := telemetry.Default().Nexum.Snapshot().VerifySwarmProofs.Count
	repClean, err := mgr.VerifySwarmTree(sClean.SwarmID, false)
	if err != nil || repClean == nil || !repClean.AllVerified {
		t.Fatalf("VerifySwarmTree clean root: rep=%+v err=%v", repClean, err)
	}
	afterVerify := telemetry.Default().Nexum.Snapshot().VerifySwarmProofs.Count
	if delta := afterVerify - beforeVerify; delta > 1 {
		t.Fatalf("VerifySwarmProofs count delta = %d, want <= 1 (VerifySwarmTree must not double-count)", delta)
	}
	repUnfin, err := mgr.VerifySwarmTree(s0.SwarmID, false)
	if err != nil || repUnfin == nil || repUnfin.AllVerified {
		t.Fatalf("expected VerifySwarmTree on swarm with unfinalized child task to return AllVerified=false, got rep=%+v err=%v", repUnfin, err)
	}
	if rec.count("verify_swarm_tree", "error") < 1 {
		t.Fatalf("expected verify_swarm_tree outcome=error when AllVerified=false")
	}
	if _, err := mgr.VerifySwarmTree("swm-lt-nonexistent", false); err == nil {
		t.Fatalf("expected error from VerifySwarmTree on missing swarm")
	}
	if rec.count("verify_swarm_tree", "error") < 2 {
		t.Fatalf("expected verify_swarm_tree outcome=error when swarm lookup fails")
	}

	// Assert all 4 closed-vocabulary actions recorded both ok and error outcomes cleanly.
	allowed := map[string]bool{
		"delegation_sign":   true,
		"delegation_verify": true,
		"rollup_seal":       true,
		"verify_swarm_tree": true,
	}
	for action := range allowed {
		if rec.count(action, "ok") == 0 {
			t.Errorf("expected >=1 nexum event for action=%q outcome=ok", action)
		}
		if rec.count(action, "error") == 0 {
			t.Errorf("expected >=1 nexum event for action=%q outcome=error", action)
		}
	}
	for _, ev := range rec.snapshot() {
		if !allowed[ev.Action] {
			continue
		}
		if ev.Component != "nexum" || (ev.Outcome != "ok" && ev.Outcome != "error") {
			t.Errorf("unexpected non-closed-vocabulary lineage event: %+v", ev)
		}
		if ev.DurationMs < 0 {
			t.Errorf("negative duration_ms in lineage event: %+v", ev)
		}
		if len(ev.Extra) != 0 {
			t.Errorf("expected nil/empty Extra map (zero PII/IDs), got %+v", ev.Extra)
		}
	}
}

func TestLineageTelemetry_StateAndPhaseTransitions(t *testing.T) {
	mgr, _, _ := newLineageTestManager(t)
	// Stop and drain background watchdog before overriding the lineage clock so
	// watchdog.tick() -> nowForLineage() cannot race with SetLineageClockForTests.
	mgr.promptSupervisor.Stop()
	var clockMu sync.Mutex
	curTime := time.Now().UTC().Add(time.Minute)
	mgr.SetLineageClockForTests(func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curTime
	})
	advance := func(d time.Duration) {
		clockMu.Lock()
		curTime = curTime.Add(d)
		clockMu.Unlock()
	}

	ctx := context.Background()
	rootCoord := "conv-lts-root"
	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "LTS Root",
		GoalPurpose:       "Verify transition telemetry helpers",
		CoordinatorConvID: rootCoord,
	})
	if err != nil {
		t.Fatalf("InitSwarm root: %v", err)
	}
	va, vg := spawnDualVerifiers(t, mgr, s0.SwarmID, rootCoord)
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		Name:         "w1",
		Role:         RoleWorker,
		Brief:        "child 1 coordinator",
	})
	if err != nil {
		t.Fatalf("SpawnMember w1: %v", err)
	}
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      s0.SwarmID,
		CallerConvID: rootCoord,
		Name:         "w2",
		Role:         RoleWorker,
		Brief:        "child 2 coordinator",
	})
	if err != nil {
		t.Fatalf("SpawnMember w2: %v", err)
	}
	for _, tn := range []string{"t1", "t2"} {
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID:      s0.SwarmID,
			CallerConvID: rootCoord,
			Name:         tn,
			Purpose:      "subwork " + tn,
			OwnedPaths:   []string{tn + "/**"},
		}); err != nil {
			t.Fatalf("CreateTask %s: %v", tn, err)
		}
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t1", Assignee: "w1", Witnesses: []string{va.Name, vg.Name},
	}); err != nil {
		t.Fatalf("ClaimTask t1: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t2", Assignee: "w2", Witnesses: []string{va.Name, vg.Name},
	}); err != nil {
		t.Fatalf("ClaimTask t2: %v", err)
	}

	autoSettle := true
	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "LTS Child 1",
		GoalPurpose:       "waitmulti + finish + pool verifier attach",
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t1",
		CoordinatorConvID: w1.ConversationID,
		AutoSettle:        autoSettle,
	})
	if err != nil {
		t.Fatalf("InitSwarm s1: %v", err)
	}
	ls1, err := mgr.getLiveShallow(s1.SwarmID)
	if err != nil {
		t.Fatalf("getLiveShallow s1: %v", err)
	}

	// 1. Lazy pool verifier attachment samples prior working interval before inserting waiting verifier.
	advance(200 * time.Millisecond)
	cw1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: w1.ConversationID,
		Name:         "cw1",
		Role:         RoleWorker,
		Brief:        "child worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember cw1: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: w1.ConversationID,
		Name:         "c1",
		Purpose:      "trigger inherited verifier attachment",
		OwnedPaths:   []string{"t1/a.go"},
	}); err != nil {
		t.Fatalf("CreateTask c1: %v", err)
	}
	advance(300 * time.Millisecond)
	ls1.mu.Lock()
	attached := mgr.attachLazyPoolVerifiersLocked(ls1, cw1.Name, ls1.aggregate.Member(cw1.Name), ClaimTaskRequest{WitnessCount: 1})
	rmAfterAttach := *ls1.aggregate.RuntimeMetrics()
	ls1.mu.Unlock()
	if len(attached) != 1 {
		t.Fatalf("expected 1 lazily attached pool verifier, got %v", attached)
	}
	if rmAfterAttach.PeakConcurrentWaiting < 1 || rmAfterAttach.PeakTotalMembers < 3 {
		t.Fatalf("expected occupancy peaks updated after lazy attach, got %+v", rmAfterAttach)
	}
	if rmAfterAttach.WaitingMemberMs != 0 {
		t.Fatalf("expected WaitingMemberMs=0 (prior interval must not be attributed to newly inserted waiting verifier), got %d", rmAfterAttach.WaitingMemberMs)
	}

	// 2. MarkWaitMulti Phase 2 parks dual-enrolled w1 (parent worker + child coordinator) -> MemberStateWaiting.
	advance(400 * time.Millisecond)
	waitRes, err := mgr.MarkWaitMulti(w1.ConversationID, "all", "")
	if err != nil || !waitRes.Parked {
		t.Fatalf("MarkWaitMulti park: res=%+v err=%v", waitRes, err)
	}
	ls1.mu.RLock()
	coordState := ls1.aggregate.Member(RoleCoordinator).State
	workMsAfterPark := ls1.aggregate.RuntimeMetrics().WorkingMemberMs
	ls1.mu.RUnlock()
	if coordState != MemberStateWaiting || workMsAfterPark <= 0 {
		t.Fatalf("after MarkWaitMulti park: state=%q WorkingMemberMs=%d", coordState, workMsAfterPark)
	}

	// 3. MarkWaitMulti Phase 1 refusal on unread blocking mention -> MemberStateWorking.
	advance(500 * time.Millisecond)
	if _, err := mgr.PostBoard(PostBoardRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: cw1.ConversationID,
		Text:         "@coordinator please review",
		Notify:       []string{RoleCoordinator},
	}); err != nil {
		t.Fatalf("PostBoard mention: %v", err)
	}
	refuseMention, err := mgr.MarkWaitMulti(w1.ConversationID, "all", "")
	if err != nil || refuseMention.Parked {
		t.Fatalf("expected MarkWaitMulti refusal on blocking mention, got res=%+v err=%v", refuseMention, err)
	}
	ls1.mu.RLock()
	coordState = ls1.aggregate.Member(RoleCoordinator).State
	waitMsAfterRefuse := ls1.aggregate.RuntimeMetrics().WaitingMemberMs
	ls1.mu.RUnlock()
	if coordState != MemberStateWorking || waitMsAfterRefuse <= 0 {
		t.Fatalf("after MarkWaitMulti mention refusal: state=%q WaitingMemberMs=%d", coordState, waitMsAfterRefuse)
	}

	// 4. MarkWaitMulti Phase 1 refusal on AutoSettle when all tasks terminal -> MemberStateWorking.
	ls1.mu.Lock()
	ls1.aggregate.SampleMemberOccupancy(mgr.nowForLineage().UTC())
	mutateMemberForTest(ls1, RoleCoordinator, func(member *MemberRecord) { member.State = MemberStateWaiting })
	ls1.aggregate.SampleMemberOccupancy(mgr.nowForLineage().UTC())
	mutateTaskForTest(ls1, "c1", func(task *TaskRecord) { setTaskStatusLocked(task, TaskStatusAccepted, mgr.nowForLineage().UTC()) })
	ls1.mu.Unlock()
	advance(250 * time.Millisecond)
	refuseSettle, err := mgr.MarkWaitMulti(w1.ConversationID, "all", "")
	if err != nil || refuseSettle.Parked {
		t.Fatalf("expected MarkWaitMulti refusal on AutoSettle all-terminal, got res=%+v err=%v", refuseSettle, err)
	}
	ls1.mu.RLock()
	coordState = ls1.aggregate.Member(RoleCoordinator).State
	waitMsAfterSettle := ls1.aggregate.RuntimeMetrics().WaitingMemberMs
	ls1.mu.RUnlock()
	if coordState != MemberStateWorking || waitMsAfterSettle <= waitMsAfterRefuse {
		t.Fatalf("after MarkWaitMulti auto-settle refusal: state=%q WaitingMemberMs=%d (prev %d)", coordState, waitMsAfterSettle, waitMsAfterRefuse)
	}

	// 5. finishSwarmCascade samples occupancy prior to marking terminal and sets working members to waiting.
	advance(350 * time.Millisecond)
	ls1.mu.RLock()
	workBeforeFinish := ls1.aggregate.RuntimeMetrics().WorkingMemberMs
	ls1.mu.RUnlock()
	finishSnap, err := mgr.finishSwarmCascade(ctx, s1.SwarmID, w1.ConversationID, SwarmStatusCompleted, false, false)
	if err != nil {
		t.Fatalf("finishSwarmCascade s1: %v", err)
	}
	ls1.mu.RLock()
	workAfterFinish := ls1.aggregate.RuntimeMetrics().WorkingMemberMs
	ls1.mu.RUnlock()
	if finishSnap.Members[RoleCoordinator].State != MemberStateWaiting || finishSnap.Members["cw1"].State != MemberStateWaiting || workAfterFinish <= workBeforeFinish {
		t.Fatalf("after finishSwarmCascade: coord=%q cw1=%q WorkingMemberMs=%d (prev %d)",
			finishSnap.Members[RoleCoordinator].State, finishSnap.Members["cw1"].State, workAfterFinish, workBeforeFinish)
	}

	// 6. PruneChildSwarm transitions non-coordinator -> killed, coordinator -> waiting, and waiting_paths task -> incomplete with phase duration recorded.
	s2, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "LTS Child 2",
		GoalPurpose:       "prune transition check",
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t2",
		CoordinatorConvID: w2.ConversationID,
	})
	if err != nil {
		t.Fatalf("InitSwarm s2: %v", err)
	}
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      s2.SwarmID,
		CallerConvID: w2.ConversationID,
		Name:         "cw2",
		Role:         RoleWorker,
		Brief:        "to be pruned",
	}); err != nil {
		t.Fatalf("SpawnMember cw2: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      s2.SwarmID,
		CallerConvID: w2.ConversationID,
		Name:         "p1",
		Purpose:      "waiting paths task",
		OwnedPaths:   []string{"t2/a.go"},
	}); err != nil {
		t.Fatalf("CreateTask p1: %v", err)
	}
	ls2, err := mgr.getLiveShallow(s2.SwarmID)
	if err != nil {
		t.Fatalf("getLiveShallow s2: %v", err)
	}
	ls2.mu.Lock()
	mutateTaskForTest(ls2, "p1", func(task *TaskRecord) { initTaskPhaseLocked(task, TaskStatusWaitingPaths, mgr.nowForLineage().UTC()) })
	workBeforePrune := ls2.aggregate.RuntimeMetrics().WorkingMemberMs
	ls2.mu.Unlock()

	advance(600 * time.Millisecond)
	if _, err := mgr.PruneChildSwarm(ctx, w2.ConversationID, s2.SwarmID, "branch_lost", false); err != nil {
		t.Fatalf("PruneChildSwarm s2: %v", err)
	}
	ls2.mu.RLock()
	p1 := ls2.aggregate.Task("p1")
	p1Status := p1.Status
	p1WaitPathsMs := p1.PhaseDurationsMs[TaskStatusWaitingPaths]
	cw2State := ls2.aggregate.Member("cw2").State
	coord2State := ls2.aggregate.Member(RoleCoordinator).State
	workAfterPrune := ls2.aggregate.RuntimeMetrics().WorkingMemberMs
	ls2.mu.RUnlock()

	if p1Status != TaskStatusIncomplete {
		t.Fatalf("p1 status after prune = %q, want %q", p1Status, TaskStatusIncomplete)
	}
	if p1WaitPathsMs < 600 {
		t.Fatalf("p1 PhaseDurationsMs[waiting_paths] = %d, want >= 600", p1WaitPathsMs)
	}
	if cw2State != MemberStateKilled || coord2State != MemberStateWaiting {
		t.Fatalf("member states after prune: cw2=%q coordinator=%q, want killed/waiting", cw2State, coord2State)
	}
	if workAfterPrune <= workBeforePrune {
		t.Fatalf("expected WorkingMemberMs to increase on prune, got %d (prev %d)", workAfterPrune, workBeforePrune)
	}
}
