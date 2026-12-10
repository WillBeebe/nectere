package swarm

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestRoleHealer_AttenuationAndWitnessBan(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })

	coordConv := "conv-coord-healer-att"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Healer Attenuation Test",
		GoalPurpose:       "Verify RoleHealer cannot spawn, create tasks, kill, resolve, or witness-review",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	healer, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "healer-1",
		Role:         RoleHealer,
		Brief:        "Attenuated liveness healer",
	})
	if err != nil {
		t.Fatalf("SpawnMember(healer-1): %v", err)
	}
	if healer.Agent != "liveness-deadlock-healer" {
		t.Fatalf("expected default RoleHealer agent liveness-deadlock-healer, got %q", healer.Agent)
	}
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "w1",
		Role:         RoleWorker,
		Brief:        "Worker 1",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}

	// 1. RoleHealer CANNOT spawn members or create tasks or kill members.
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: healer.ConversationID, Name: "bad-w", Role: RoleWorker, Brief: "forbidden",
	}); err == nil {
		t.Fatal("expected RoleHealer SpawnMember rejected")
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: healer.ConversationID, Name: "t-bad", Purpose: "forbidden",
	}); err == nil {
		t.Fatal("expected RoleHealer CreateTask rejected")
	}
	if _, err := mgr.KillMember(ctx, sid, healer.ConversationID, w1.Name, false); err == nil {
		t.Fatal("expected RoleHealer KillMember rejected")
	}
	if _, err := mgr.FinishSwarm(sid, healer.ConversationID, SwarmStatusCompleted); err == nil {
		t.Fatal("expected RoleHealer FinishSwarm rejected")
	}

	// 2. RoleHealer CANNOT be assigned as a witness on CreateTask or ClaimTask.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "t-healer-wit",
		Purpose:      "Must reject healer witness",
		Witnesses:    []string{healer.Name},
	}); err == nil || !strings.Contains(err.Error(), "independence violation") {
		t.Fatalf("expected CreateTask to ban RoleHealer witness, got err=%v", err)
	}

	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "t-healer-claim",
		Purpose:      "Must reject healer witness on claim",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t-healer-claim",
		Assignee:     w1.Name,
		Witnesses:    []string{healer.Name},
	}); err == nil || !strings.Contains(err.Error(), "independence violation") {
		t.Fatalf("expected ClaimTask to ban RoleHealer witness, got err=%v", err)
	}

	// 3. isCrossTreeWitnessDisjointLocked rejects RoleHealer directly.
	ls, err := mgr.getLive(sid)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}
	ls.mu.RLock()
	disjoint := ls.isCrossTreeWitnessDisjointLocked(healer.Name, healer.PublicID, healer.ConversationID, ls.state.Members[w1.Name])
	ls.mu.RUnlock()
	if disjoint {
		t.Fatal("expected isCrossTreeWitnessDisjointLocked to reject RoleHealer")
	}
}

func TestHealer_SwapStalledWitness_KernelGuardsAndSignedRollover(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })

	fakeNow := time.Date(2026, 12, 9, 5, 0, 0, 0, time.UTC)
	mgr.lineageClockNow = func() time.Time { return fakeNow }

	coordConv := "conv-coord-healer-swap"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:                    "Healer Witness Swap Test",
		GoalPurpose:              "Verify >90s stall, cross-tree SoD, RequireStrictCrossFamily, signed receipt, and gen+1 Nexum rollover",
		CoordinatorConvID:        coordConv,
		RequireStrictCrossFamily: true,
		AutoSettle:               true,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	spawn := func(name, role, model string) *MemberRecord {
		t.Helper()
		m, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      sid,
			CallerConvID: coordConv,
			Name:         name,
			Role:         role,
			Model:        model,
			StartParked:  role == RoleVerifier,
			Brief:        "member " + name,
		})
		if err != nil {
			t.Fatalf("SpawnMember(%s): %v", name, err)
		}
		return m
	}

	healer := spawn("healer-1", RoleHealer, "")
	w1 := spawn("w1", RoleWorker, "neon-high")
	planner := spawn("plan-1", RolePlanner, "hydrogen-high")
	vAnth1 := spawn("ver-anth-1", RoleVerifier, "opus-high")
	vAnth2 := spawn("ver-anth-2", RoleVerifier, "opus-high")
	vGoog1 := spawn("ver-goog-1", RoleVerifier, "hydrogen-high")
	vGoog2 := spawn("ver-goog-2", RoleVerifier, "hydrogen-high")
	vFallback := spawn("ver-fallback", RoleVerifier, "opus-high")
	vForked := spawn("ver-forked", RoleVerifier, "opus-high")

	// Inject FallbackFrom3P and ForkRootConvID directly on test verifiers to verify kernel guards.
	ls, err := mgr.getLive(sid)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}
	ls.mu.Lock()
	ls.state.Members[vFallback.Name].FallbackFrom3P = true
	ls.state.Members[vForked.Name].ForkRootConvID = w1.ConversationID
	ls.mu.Unlock()

	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:            sid,
		CallerConvID:       coordConv,
		Name:               "t_swap",
		Purpose:            "Cross-family verified deliverable",
		AcceptanceCriteria: "Both Anthropic and Google witnesses approve",
		Witnesses:          []string{vAnth1.Name, vGoog1.Name},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_swap",
		Assignee:     w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      sid,
		CallerConvID: w1.ConversationID,
		TaskName:     "t_swap",
		Content:      "Signed deliverable content preserved across witness swap.",
		Summary:      "Deliverable ready",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}

	// 1. Non-healer / non-coordinator callers MUST fail closed (worker, verifier, planner).
	for _, badCaller := range []string{w1.ConversationID, vGoog1.ConversationID, planner.ConversationID} {
		if _, err := mgr.SwapStalledWitness(ctx, SwapStalledWitnessRequest{
			SwarmID: sid, CallerConvID: badCaller, TaskName: "t_swap", StalledWitness: vAnth1.Name, ReplacementWitness: vAnth2.Name,
		}); err == nil || !strings.Contains(err.Error(), "only healer or coordinator") {
			t.Fatalf("expected non-healer caller rejected, got err=%v", err)
		}
	}

	// 2. Kernel >90s stall guard: reject at 30s AND at exactly 90s!
	fakeNow = fakeNow.Add(30 * time.Second)
	if _, err := mgr.SwapStalledWitness(ctx, SwapStalledWitnessRequest{
		SwarmID: sid, CallerConvID: healer.ConversationID, TaskName: "t_swap", StalledWitness: vAnth1.Name, ReplacementWitness: vAnth2.Name,
	}); err == nil || !strings.Contains(err.Error(), "kernel stall guard") {
		t.Fatalf("expected 30s stall rejected by >90s guard, got err=%v", err)
	}
	fakeNow = fakeNow.Add(60 * time.Second) // exactly 90s
	if _, err := mgr.SwapStalledWitness(ctx, SwapStalledWitnessRequest{
		SwarmID: sid, CallerConvID: healer.ConversationID, TaskName: "t_swap", StalledWitness: vAnth1.Name, ReplacementWitness: vAnth2.Name,
	}); err == nil || !strings.Contains(err.Error(), "kernel stall guard") {
		t.Fatalf("expected exactly 90s stall rejected by strictly >90s guard, got err=%v", err)
	}

	// Advance clock to 95s (>90s).
	fakeNow = fakeNow.Add(5 * time.Second)

	// 3. Reject non-verifier / non-disjoint replacement witnesses (worker, planner, healer, forked witness).
	for _, badRep := range []string{w1.Name, planner.Name, healer.Name, vForked.Name} {
		if _, err := mgr.SwapStalledWitness(ctx, SwapStalledWitnessRequest{
			SwarmID: sid, CallerConvID: healer.ConversationID, TaskName: "t_swap", StalledWitness: vAnth1.Name, ReplacementWitness: badRep,
		}); err == nil || !strings.Contains(err.Error(), "independence violation") {
			t.Fatalf("expected replacement @%s rejected by independence/SoD check, got err=%v", badRep, err)
		}
	}

	// 4. Reject replacements violating RequireStrictCrossFamily (Google replacing sole Anthropic, or 3P fallback).
	if _, err := mgr.SwapStalledWitness(ctx, SwapStalledWitnessRequest{
		SwarmID: sid, CallerConvID: healer.ConversationID, TaskName: "t_swap", StalledWitness: vAnth1.Name, ReplacementWitness: vGoog2.Name,
	}); err == nil || !strings.Contains(err.Error(), "strict cross-family violation") {
		t.Fatalf("expected Google replacing sole Anthropic rejected under RequireStrictCrossFamily, got err=%v", err)
	}
	if _, err := mgr.SwapStalledWitness(ctx, SwapStalledWitnessRequest{
		SwarmID: sid, CallerConvID: healer.ConversationID, TaskName: "t_swap", StalledWitness: vAnth1.Name, ReplacementWitness: vFallback.Name,
	}); err == nil || !strings.Contains(err.Error(), "strict cross-family violation") {
		t.Fatalf("expected FallbackFrom3P replacement rejected under RequireStrictCrossFamily, got err=%v", err)
	}

	// 5. Valid replacement @ver-anth-2 succeeds, rolls to gen 2 preserving SHA-256 artifact, and emits signed receipt!
	res, err := mgr.SwapStalledWitness(ctx, SwapStalledWitnessRequest{
		SwarmID:            sid,
		CallerConvID:       healer.ConversationID,
		TaskName:           "t_swap",
		StalledWitness:     vAnth1.Name,
		ReplacementWitness: vAnth2.Name,
		Reason:             "ver-anth-1 unresponsive for 95s",
	})
	if err != nil {
		t.Fatalf("SwapStalledWitness valid swap failed: %v", err)
	}
	if res.PriorGeneration != 1 || res.NewGeneration != 2 || res.StalledSeconds < 95 {
		t.Fatalf("unexpected swap result metadata: %+v", res)
	}
	if res.ReplacementWitness != vAnth2.Name || res.Task.Status != TaskStatusReported {
		t.Fatalf("unexpected swapped task state: %+v", res.Task)
	}

	// Verify Ed25519 HealerActionReceipt offline against healer's public key!
	healerPub, ok, err := ls.vault.PublicKey(healer.Name)
	if err != nil || !ok {
		t.Fatalf("load healer public key: ok=%v err=%v", ok, err)
	}
	if !VerifyHealerActionReceipt(healerPub, res.Receipt) {
		t.Fatalf("VerifyHealerActionReceipt failed on valid receipt: %+v", res.Receipt)
	}
	tampered := res.Receipt
	tampered.Reason = "tampered reason"
	if VerifyHealerActionReceipt(healerPub, tampered) {
		t.Fatal("VerifyHealerActionReceipt unexpectedly accepted tampered receipt!")
	}

	// 6. Both @ver-anth-2 and @ver-goog-1 submit real Ed25519 WitnessReviews on gen 2 -> AutoSettle accepts & VerifySwarmProofs passes!
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      sid,
		CallerConvID: vAnth2.ConversationID,
		TaskName:     "t_swap",
		Dissent:      false,
		Assessment:   "Anthropic replacement witness verified preserved artifact digest.",
	}); err != nil {
		t.Fatalf("WitnessReview(ver-anth-2): %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      sid,
		CallerConvID: vGoog1.ConversationID,
		TaskName:     "t_swap",
		Dissent:      false,
		Assessment:   "Google witness verified preserved artifact digest.",
	}); err != nil {
		t.Fatalf("WitnessReview(ver-goog-1): %v", err)
	}

	after, _ := mgr.GetSwarm(sid)
	if after.Tasks["t_swap"].Status != TaskStatusAccepted {
		t.Fatalf("expected t_swap accepted after gen-2 witness reviews, got status=%s", after.Tasks["t_swap"].Status)
	}
	vRep, err := mgr.VerifySwarmProofs(sid, false)
	if err != nil || !vRep.AllVerified {
		t.Fatalf("VerifySwarmProofs offline proof failed after witness swap: err=%v report=%+v", err, vRep)
	}
}

func TestHealer_BreakReviewPinLivelock_KernelGuardsAndDrain(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })

	fakeNow := time.Date(2026, 12, 9, 5, 10, 0, 0, time.UTC)
	mgr.lineageClockNow = func() time.Time { return fakeNow }

	coordConv := "conv-coord-healer-pin"
	autoDisp := true
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Healer ReviewPin Livelock Test",
		GoalPurpose:       "Verify break_review_pin_livelock drops contested review_pin with signed log and drains waiting_paths",
		CoordinatorConvID: coordConv,
		WorkspaceURIs:     []string{"file:///tmp/nectere-healer-ws"},
		PathLeaseMode:     PathLeaseModeDowngradeToReadOnReport,
		AutoDispatch:      &autoDisp,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	healer, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "healer-1", Role: RoleHealer, Brief: "Healer",
	})
	if err != nil {
		t.Fatalf("SpawnMember(healer-1): %v", err)
	}
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Worker 1",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "w2", Role: RoleWorker, StartParked: true, Brief: "Worker 2",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w2): %v", err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, StartParked: true, Brief: "Verifier 1",
	})
	if err != nil {
		t.Fatalf("SpawnMember(v1): %v", err)
	}

	// Create two tasks on the same shared OwnedPaths.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_pin", Purpose: "Task holding review_pin",
		OwnedPaths: []string{"shared/core.go"}, Witnesses: []string{v1.Name},
	}); err != nil {
		t.Fatalf("CreateTask(t_pin): %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_waiter", Purpose: "Writer blocked by review_pin",
		OwnedPaths: []string{"shared/core.go"}, Witnesses: []string{v1.Name},
	}); err != nil {
		t.Fatalf("CreateTask(t_waiter): %v", err)
	}

	// Claim and report t_pin -> downgrades exclusive write to shared review_pin!
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_pin", Assignee: w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask(t_pin): %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_pin", Content: "t_pin done", Summary: "t_pin reported",
	}); err != nil {
		t.Fatalf("ReportWork(t_pin): %v", err)
	}

	// 1. Fresh review_pin with 0 blocked writers MUST fail closed (not livelocked!).
	if _, err := mgr.BreakReviewPinLivelock(ctx, BreakReviewPinLivelockRequest{
		SwarmID: sid, CallerConvID: healer.ConversationID, TaskName: "t_pin", Reason: "premature",
	}); err == nil || !strings.Contains(err.Error(), "not livelocked") {
		t.Fatalf("expected uncontested fresh review_pin rejected, got err=%v", err)
	}

	// 2. Worker caller MUST fail closed.
	if _, err := mgr.BreakReviewPinLivelock(ctx, BreakReviewPinLivelockRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_pin",
	}); err == nil || !strings.Contains(err.Error(), "only healer or coordinator") {
		t.Fatalf("expected worker caller rejected, got err=%v", err)
	}

	// 3. Park t_waiter in TaskStatusWaitingPaths with PendingReclaim & pendingWriter in pathIndex
	//    (modeling a contested review_pin livelock where t_waiter cannot acquire shared/core.go).
	ls, err := mgr.getLive(sid)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}
	ls.mu.Lock()
	wtRec := ls.state.Tasks["t_waiter"]
	acquired, conflict, _, pErr := mgr.pathIndex.ReclaimOrQueueWrite(ls.state.WorkspaceURIs, ls.buildPathLeaseReqLocked(wtRec, w2.Name))
	if pErr != nil || acquired || conflict == nil {
		ls.mu.Unlock()
		t.Fatalf("expected t_waiter blocked by t_pin review_pin, got acquired=%v conflict=%+v err=%v", acquired, conflict, pErr)
	}
	setTaskStatusLocked(wtRec, TaskStatusWaitingPaths, fakeNow)
	wtRec.PendingReclaim = &PendingReclaimSpec{
		Caller:    RoleCoordinator,
		Assignee:  w2.Name,
		Witnesses: []string{v1.Name},
		Reason:    "waiting on shared/core.go",
		QueuedAt:  fakeNow,
	}
	ls.mu.Unlock()

	// 4. Healer invokes BreakReviewPinLivelock(t_pin) -> drops ONLY review_pin, emits signed receipt, and drains t_waiter!
	res, err := mgr.BreakReviewPinLivelock(ctx, BreakReviewPinLivelockRequest{
		SwarmID:      sid,
		CallerConvID: healer.ConversationID,
		TaskName:     "t_pin",
		Reason:       "t_waiter livelocked on shared/core.go review_pin",
	})
	if err != nil {
		t.Fatalf("BreakReviewPinLivelock failed: %v", err)
	}
	if len(res.DroppedPaths) != 1 || res.DroppedPaths[0] != "shared/core.go" {
		t.Fatalf("unexpected dropped paths: %+v", res.DroppedPaths)
	}
	if len(res.UnblockedWriters) == 0 || !strings.Contains(strings.Join(res.UnblockedWriters, ","), "t_waiter") {
		t.Fatalf("expected t_waiter in unblocked writers, got %+v", res.UnblockedWriters)
	}

	// Verify Ed25519 receipt offline.
	healerPub, ok, err := ls.vault.PublicKey(healer.Name)
	if err != nil || !ok {
		t.Fatalf("load healer public key: ok=%v err=%v", ok, err)
	}
	if !VerifyHealerActionReceipt(healerPub, res.Receipt) {
		t.Fatalf("VerifyHealerActionReceipt failed: %+v", res.Receipt)
	}

	// Verify t_pin no longer holds a review_pin AND t_waiter drained to TaskStatusActive!
	hasPin, _, _ := mgr.pathIndex.InspectReviewPin(sid, "t_pin")
	if hasPin {
		t.Fatal("expected t_pin review_pin dropped after BreakReviewPinLivelock")
	}
	waitForCondition(t, 2*time.Second, "t_waiter drained to active for @w2", func() bool {
		st, ok := mgr.GetSwarm(sid)
		return ok && st.Tasks["t_waiter"].Status == TaskStatusActive && st.Tasks["t_waiter"].Assignee == w2.Name
	})
}

func TestHealer_SwapStalledWitness_RefusesWhenDissentRecorded(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })

	fakeNow := time.Date(2026, 12, 9, 5, 30, 0, 0, time.UTC)
	mgr.lineageClockNow = func() time.Time { return fakeNow }

	coordConv := "conv-coord-healer-dissent"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Healer Preserve Dissent Test",
		GoalPurpose:       "Ensure swap_stalled_witness never erases an already-recorded blocking dissent",
		CoordinatorConvID: coordConv,
		AutoSettle:        false,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	healer, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "h1", Role: RoleHealer, Brief: "healer"})
	if err != nil {
		t.Fatalf("SpawnMember(h1): %v", err)
	}
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "worker"})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Model: "opus-high", StartParked: true, Brief: "v1"})
	if err != nil {
		t.Fatalf("SpawnMember(v1): %v", err)
	}
	v2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v2", Role: RoleVerifier, Model: "hydrogen-high", StartParked: true, Brief: "v2"})
	if err != nil {
		t.Fatalf("SpawnMember(v2): %v", err)
	}
	v3, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v3", Role: RoleVerifier, Model: "hydrogen-high", StartParked: true, Brief: "v3"})
	if err != nil {
		t.Fatalf("SpawnMember(v3): %v", err)
	}

	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_dissent", Purpose: "Explicit block policy task",
		Witnesses: []string{v1.Name, v2.Name}, DissentPolicy: "block",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_dissent", Assignee: w1.Name}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_dissent", Content: "buggy work", Summary: "done"}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	// v1 records blocking dissent while v2 stays stalled >90s.
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_dissent", Dissent: true, Assessment: "Blocking defect found",
	}); err != nil {
		t.Fatalf("WitnessReview(v1 dissent): %v", err)
	}

	fakeNow = fakeNow.Add(120 * time.Second)
	if _, err := mgr.SwapStalledWitness(ctx, SwapStalledWitnessRequest{
		SwarmID: sid, CallerConvID: healer.ConversationID, TaskName: "t_dissent",
		StalledWitness: v2.Name, ReplacementWitness: v3.Name, Reason: "v2 stalled",
	}); err == nil || !strings.Contains(err.Error(), "already recorded dissent") {
		t.Fatalf("expected SwapStalledWitness to refuse erasing recorded dissent, got err=%v", err)
	}
}
