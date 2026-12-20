package swarm

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestRoleHealer_AttenuationAndWitnessBan(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-healer-att", "Healer Attenuation Test",
		"Verify RoleHealer cannot spawn, create tasks, kill, resolve, or witness-review")

	healer := f.spawn("healer-1", RoleHealer, "")
	wantEq(t, healer.Agent, "liveness-deadlock-healer", "default RoleHealer agent")
	w1 := f.spawn("w1", RoleWorker, "")

	_, spErr := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{SwarmID: f.id, CallerConvID: healer.ConversationID, Name: "bad-w", Role: RoleWorker, Brief: "forbidden"})
	wantErr(t, spErr)
	_, ctErr := h.mgr.CreateTask(CreateTaskRequest{SwarmID: f.id, CallerConvID: healer.ConversationID, Name: "t-bad", Purpose: "forbidden"})
	wantErr(t, ctErr)
	_, kmErr := h.mgr.KillMember(h.ctx, f.id, healer.ConversationID, w1.Name, false)
	wantErr(t, kmErr)
	_, fnErr := h.mgr.FinishSwarm(f.id, healer.ConversationID, SwarmStatusCompleted)
	wantErr(t, fnErr)

	_, twErr := h.mgr.CreateTask(CreateTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, Name: "t-healer-wit", Purpose: "Must reject healer witness", Witnesses: []string{healer.Name},
	})
	wantErr(t, twErr, "independence violation")

	f.task("t-healer-claim", "Must reject healer witness on claim")
	_, cwErr := h.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t-healer-claim", Assignee: w1.Name, Witnesses: []string{healer.Name},
	})
	wantErr(t, cwErr, "independence violation")

	ls := f.live()
	ls.mu.RLock()
	disjoint := ls.isCrossTreeWitnessDisjointLocked(healer.Name, healer.PublicID, healer.ConversationID, ls.aggregate.Member(w1.Name))
	ls.mu.RUnlock()
	wantTrue(t, !disjoint, "expected isCrossTreeWitnessDisjointLocked to reject RoleHealer")
}

func TestHealer_SwapStalledWitness_KernelGuardsAndSignedRollover(t *testing.T) {
	h := newTestHarness(t, withNoLS(), withClock(time.Date(2026, 12, 9, 5, 0, 0, 0, time.UTC)))
	f := h.initSwarm("conv-coord-healer-swap", "Healer Witness Swap Test",
		"Verify >90s stall, cross-tree SoD, RequireStrictCrossFamily, signed receipt, and gen+1 Nexum rollover",
		func(r *InitSwarmRequest) { r.RequireStrictCrossFamily = true; r.AutoSettle = true })

	spawn := func(name, role, model string) *MemberRecord {
		return f.spawn(name, role, model, func(r *SpawnMemberRequest) { r.StartParked = role == RoleVerifier })
	}
	healer := spawn("healer-1", RoleHealer, "")
	w1 := spawn("w1", RoleWorker, "pro")
	planner := spawn("plan-1", RolePlanner, "pro")
	vAnth1 := spawn("ver-anth-1", RoleVerifier, "opus-high")
	vAnth2 := spawn("ver-anth-2", RoleVerifier, "opus-high")
	vGoog1 := spawn("ver-goog-1", RoleVerifier, "pro")
	vGoog2 := spawn("ver-goog-2", RoleVerifier, "pro")
	vFallback := spawn("ver-fallback", RoleVerifier, "opus-high")
	vForked := spawn("ver-forked", RoleVerifier, "opus-high")

	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, vFallback.Name, func(member *MemberRecord) { member.FallbackFrom3P = true })
	mutateMemberForTest(ls, vForked.Name, func(member *MemberRecord) { member.ForkRootConvID = w1.ConversationID })
	ls.mu.Unlock()

	f.task("t_swap", "Cross-family verified deliverable", func(r *CreateTaskRequest) {
		r.AcceptanceCriteria = "Both Anthropic and Google witnesses approve"
		r.Witnesses = []string{vAnth1.Name, vGoog1.Name}
	})
	f.claim("t_swap", w1.Name)
	f.report("w1", "t_swap", "Signed deliverable content preserved across witness swap.")

	swap := func(caller, rep string) (*SwapStalledWitnessResult, error) {
		return h.mgr.SwapStalledWitness(h.ctx, SwapStalledWitnessRequest{
			SwarmID: f.id, CallerConvID: caller, TaskName: "t_swap", StalledWitness: vAnth1.Name, ReplacementWitness: rep,
		})
	}

	// 1. Non-healer/non-coordinator callers fail closed.
	for _, bad := range []string{w1.ConversationID, vGoog1.ConversationID, planner.ConversationID} {
		_, err := swap(bad, vAnth2.Name)
		wantErr(t, err, "only healer or coordinator")
	}

	// 2. Kernel >90s stall guard: reject at 30s and at exactly 90s.
	for _, adv := range []time.Duration{30 * time.Second, 60 * time.Second} {
		h.advance(adv)
		_, err := swap(healer.ConversationID, vAnth2.Name)
		wantErr(t, err, "kernel stall guard")
	}
	h.advance(5 * time.Second) // 95s > 90s

	// 3-4. Reject non-disjoint or cross-family/fallback replacements.
	for _, tc := range []struct{ rep, want string }{
		{w1.Name, "independence violation"},
		{planner.Name, "independence violation"},
		{healer.Name, "independence violation"},
		{vForked.Name, "independence violation"},
		{vGoog2.Name, "strict cross-family violation"},
		{vFallback.Name, "strict cross-family violation"},
	} {
		_, err := swap(healer.ConversationID, tc.rep)
		wantErr(t, err, tc.want)
	}

	// 5. Valid swap succeeds, emits verifiable Ed25519 receipt, and rolls gen 1 -> 2.
	res, err := h.mgr.SwapStalledWitness(h.ctx, SwapStalledWitnessRequest{
		SwarmID: f.id, CallerConvID: healer.ConversationID, TaskName: "t_swap",
		StalledWitness: vAnth1.Name, ReplacementWitness: vAnth2.Name, Reason: "ver-anth-1 unresponsive for 95s",
	})
	noErr(t, err, "SwapStalledWitness")
	wantTrue(t, res.PriorGeneration == 1 && res.NewGeneration == 2 && res.StalledSeconds >= 95, "unexpected swap result: %+v", res)
	wantTrue(t, res.ReplacementWitness == vAnth2.Name && res.Task.Status == TaskStatusReported, "unexpected task: %+v", res.Task)

	healerPub, ok, err := ls.vault.PublicKey(healer.Name)
	noErr(t, err, "load healer public key")
	wantTrue(t, ok && VerifyHealerActionReceipt(healerPub, res.Receipt), "VerifyHealerActionReceipt failed: %+v", res.Receipt)
	tampered := res.Receipt
	tampered.Reason = "tampered reason"
	wantTrue(t, !VerifyHealerActionReceipt(healerPub, tampered), "VerifyHealerActionReceipt accepted tampered receipt")

	// 6. Both gen-2 witnesses approve -> AutoSettle accepts & VerifySwarmProofs passes.
	f.review(vAnth2.Name, "t_swap", false, "Anthropic replacement witness verified preserved artifact digest.")
	f.review(vGoog1.Name, "t_swap", false, "Google witness verified preserved artifact digest.")
	wantEq(t, f.state().Tasks["t_swap"].Status, TaskStatusAccepted, "t_swap status")
	wantTrue(t, f.verifyProofs(false).AllVerified, "VerifySwarmProofs failed after swap")
}

func TestHealer_BreakReviewPinLivelock_KernelGuardsAndDrain(t *testing.T) {
	t0 := time.Date(2026, 12, 9, 5, 10, 0, 0, time.UTC)
	h := newTestHarness(t, withNoLS(), withClock(t0))
	f := h.initSwarm("conv-coord-healer-pin", "Healer ReviewPin Livelock Test",
		"Verify break_review_pin_livelock drops contested review_pin with signed log and drains waiting_paths",
		func(r *InitSwarmRequest) {
			r.WorkspaceURIs = []string{"file:///tmp/nectere-healer-ws"}
			r.PathLeaseMode = PathLeaseModeDowngradeToReadOnReport
			r.AutoDispatch = boolPtr(true)
		})

	healer := f.spawn("healer-1", RoleHealer, "")
	w1 := f.spawn("w1", RoleWorker, "")
	w2 := f.spawn("w2", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	v1 := f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })

	f.tasks(
		CreateTaskRequest{Name: "t_pin", Purpose: "Task holding review_pin", OwnedPaths: []string{"shared/core.go"}, Witnesses: []string{v1.Name}},
		CreateTaskRequest{Name: "t_waiter", Purpose: "Writer blocked by review_pin", OwnedPaths: []string{"shared/core.go"}, Witnesses: []string{v1.Name}},
	)
	f.claim("t_pin", w1.Name)
	f.report("w1", "t_pin", "t_pin done")

	_, err := h.mgr.BreakReviewPinLivelock(h.ctx, BreakReviewPinLivelockRequest{
		SwarmID: f.id, CallerConvID: healer.ConversationID, TaskName: "t_pin", Reason: "premature",
	})
	wantErr(t, err, "not livelocked")
	_, err = h.mgr.BreakReviewPinLivelock(h.ctx, BreakReviewPinLivelockRequest{
		SwarmID: f.id, CallerConvID: w1.ConversationID, TaskName: "t_pin",
	})
	wantErr(t, err, "only healer or coordinator")

	ls := f.live()
	ls.mu.Lock()
	wtRec := ls.aggregate.Task("t_waiter")
	acquired, conflict, _, pErr := h.mgr.pathIndex.ReclaimOrQueueWrite(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(wtRec, w2.Name))
	if pErr != nil || acquired || conflict == nil {
		ls.mu.Unlock()
		t.Fatalf("expected t_waiter blocked by review_pin, got acq=%v conf=%+v err=%v", acquired, conflict, pErr)
	}
	mutateTaskForTest(ls, "t_waiter", func(wtRec *TaskRecord) {
		setTaskStatusLocked(wtRec, TaskStatusWaitingPaths, t0)
		wtRec.PendingReclaim = &PendingReclaimSpec{Caller: RoleCoordinator, Assignee: w2.Name, Witnesses: []string{v1.Name}, Reason: "waiting on shared/core.go", QueuedAt: t0}
	})
	ls.mu.Unlock()

	res, err := h.mgr.BreakReviewPinLivelock(h.ctx, BreakReviewPinLivelockRequest{
		SwarmID: f.id, CallerConvID: healer.ConversationID, TaskName: "t_pin", Reason: "t_waiter livelocked on shared/core.go review_pin",
	})
	noErr(t, err, "BreakReviewPinLivelock")
	wantTrue(t, len(res.DroppedPaths) == 1 && res.DroppedPaths[0] == "shared/core.go", "dropped: %+v", res.DroppedPaths)
	wantTrue(t, len(res.UnblockedWriters) > 0, "expected unblocked writers")
	healerPub, ok, err := ls.vault.PublicKey(healer.Name)
	noErr(t, err, "load healer key")
	wantTrue(t, ok && VerifyHealerActionReceipt(healerPub, res.Receipt), "VerifyHealerActionReceipt failed")

	hasPin, _, _ := h.mgr.pathIndex.InspectReviewPin(f.id, "t_pin")
	wantTrue(t, !hasPin, "expected t_pin review_pin dropped")
	waitFor(t, 2*time.Second, "t_waiter drained to active for @w2", func() bool {
		st, ok := h.mgr.GetSwarm(f.id)
		return ok && st.Tasks["t_waiter"].Status == TaskStatusActive && st.Tasks["t_waiter"].Assignee == w2.Name
	})
}

func TestHealer_SwapStalledWitness_RefusesWhenDissentRecorded(t *testing.T) {
	h := newTestHarness(t, withNoLS(), withClock(time.Date(2026, 12, 9, 5, 30, 0, 0, time.UTC)))
	f := h.initSwarm("conv-coord-healer-dissent", "Healer Preserve Dissent Test",
		"Ensure swap_stalled_witness never erases an already-recorded blocking dissent")

	healer := f.spawn("h1", RoleHealer, "")
	w1 := f.spawn("w1", RoleWorker, "")
	v1 := f.spawn("v1", RoleVerifier, "opus-high", func(r *SpawnMemberRequest) { r.StartParked = true })
	v2 := f.spawn("v2", RoleVerifier, "pro", func(r *SpawnMemberRequest) { r.StartParked = true })
	v3 := f.spawn("v3", RoleVerifier, "pro", func(r *SpawnMemberRequest) { r.StartParked = true })

	f.task("t_dissent", "Explicit block policy task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{v1.Name, v2.Name}
		r.DissentPolicy = "block"
	})
	f.claim("t_dissent", w1.Name)
	f.report("w1", "t_dissent", "buggy work")
	f.review(v1.Name, "t_dissent", true, "Blocking defect found")

	h.advance(120 * time.Second)
	_, err := h.mgr.SwapStalledWitness(h.ctx, SwapStalledWitnessRequest{
		SwarmID: f.id, CallerConvID: healer.ConversationID, TaskName: "t_dissent",
		StalledWitness: v2.Name, ReplacementWitness: v3.Name, Reason: "v2 stalled",
	})
	wantErr(t, err, "already recorded dissent")
}

func TestHealer_SwapStalledWitness_StaticDependenciesAutoSettleAndFinalize(t *testing.T) {
	h := newTestHarness(t, withNoLS(), withClock(time.Date(2026, 12, 9, 6, 0, 0, 0, time.UTC)))
	f := h.initSwarm("conv-coord-healer-static-deps", "Healer Static Deps Swap Test",
		"Verify static TaskSpec.Dependencies survive repeated witness swaps, AutoSettle, and ExportHandoffRaw",
		func(r *InitSwarmRequest) { r.RequireStrictCrossFamily = true; r.AutoSettle = true })

	spawn := func(name, role, model string) *MemberRecord {
		return f.spawn(name, role, model, func(r *SpawnMemberRequest) { r.StartParked = role == RoleVerifier })
	}
	healer := spawn("healer-1", RoleHealer, "")
	w1 := spawn("w1", RoleWorker, "pro")
	vAnth1 := spawn("ver-anth-1", RoleVerifier, "opus-high")
	vAnth2 := spawn("ver-anth-2", RoleVerifier, "opus-high")
	vGoog1 := spawn("ver-goog-1", RoleVerifier, "pro")
	vGoog2 := spawn("ver-goog-2", RoleVerifier, "pro")

	// Settle upstream task u1 before declaring t_down so t_down anchors with static Dependencies.
	f.task("u1", "Upstream prerequisite", func(r *CreateTaskRequest) {
		r.Witnesses = []string{vAnth1.Name}
	})
	f.claim("u1", w1.Name)
	f.report(w1.Name, "u1", "Upstream signed output content.")
	f.review(vAnth1.Name, "u1", false, "Approved upstream deliverable.")
	wantEq(t, f.state().Tasks["u1"].Status, TaskStatusAccepted, "u1 status")

	down := f.task("t_down", "Downstream depending on already-accepted u1", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{Input: "u1", TaskName: "u1", Outcome: nex.TaskAccepted, Slot: "output"}}
		r.Witnesses = []string{vAnth1.Name, vGoog1.Name}
	})

	ls := f.live()
	ls.mu.RLock()
	goalID := ls.aggregate.NexumGoalID()
	ls.mu.RUnlock()
	stores, _, rel, err := ls.residency.Acquire()
	noErr(t, err, "acquire stores for TaskSpec check")
	taskSpec, err := stores.Goals.Task(goalID, down.TaskID)
	rel()
	noErr(t, err, "load t_down TaskSpec")
	wantEq(t, len(taskSpec.Dependencies), 1, "static TaskSpec.Dependencies length")
	wantEq(t, len(taskSpec.PlannedDependencies), 0, "TaskSpec.PlannedDependencies length")

	f.claim("t_down", w1.Name)
	f.report(w1.Name, "t_down", "Downstream deliverable consuming u1.")

	// Swap stalled witness twice: gen 1 -> 2 -> 3.
	h.advance(95 * time.Second)
	res1, err := h.mgr.SwapStalledWitness(h.ctx, SwapStalledWitnessRequest{
		SwarmID: f.id, CallerConvID: healer.ConversationID, TaskName: "t_down",
		StalledWitness: vAnth1.Name, ReplacementWitness: vAnth2.Name, Reason: "ver-anth-1 stalled",
	})
	noErr(t, err, "first SwapStalledWitness")
	wantTrue(t, res1.PriorGeneration == 1 && res1.NewGeneration == 2, "expected gen 1->2, got %d->%d", res1.PriorGeneration, res1.NewGeneration)

	h.advance(95 * time.Second)
	res2, err := h.mgr.SwapStalledWitness(h.ctx, SwapStalledWitnessRequest{
		SwarmID: f.id, CallerConvID: healer.ConversationID, TaskName: "t_down",
		StalledWitness: vGoog1.Name, ReplacementWitness: vGoog2.Name, Reason: "ver-goog-1 stalled",
	})
	noErr(t, err, "second SwapStalledWitness")
	wantTrue(t, res2.PriorGeneration == 2 && res2.NewGeneration == 3, "expected gen 2->3, got %d->%d", res2.PriorGeneration, res2.NewGeneration)

	// Both gen-3 witnesses approve -> AutoSettle accepts t_down.
	f.review(vAnth2.Name, "t_down", false, "Anthropic replacement approved gen 3.")
	f.review(vGoog2.Name, "t_down", false, "Google replacement approved gen 3.")
	settled := f.state().Tasks["t_down"]
	wantEq(t, settled.Status, TaskStatusAccepted, "t_down status")
	wantEq(t, settled.Generation, uint64(3), "t_down generation")
	wantTrue(t, settled.Result != nil, "t_down finalized result missing")

	claimV3, ok := ls.vault.ClaimV3(settled.ProtocolID)
	wantTrue(t, ok, "missing V3 claim signature for settled gen-3 protocol")
	stores, _, rel, err = ls.residency.Acquire()
	noErr(t, err, "acquire stores for ExportHandoffV3")
	sodCtx := nex.TrustedSoDContextV3{RequireCausalSoD: claimV3.RequireCausalSoD}
	handoff, err := stores.Coordination.ExportHandoffV3(claimV3, settled.Result.Head, sodCtx)
	rel()
	noErr(t, err, "ExportHandoffV3 t_down")
	_, _, err = nex.VerifyTaskHandoffV3(handoff, nex.TaskHandoffV3Pins{
		ExpectedTaskID:     settled.TaskID,
		ExpectedResultHash: nex.Hash(*settled.Result),
		ExpectedAuthority:  claimV3.AuthorityID,
		SoDContext:         sodCtx,
	})
	noErr(t, err, "VerifyTaskHandoffV3 t_down")
	wantEq(t, handoff.Task.ID(), settled.TaskID, "handoff.Task.ID()")
	wantEq(t, handoff.Claim.Generation, uint64(3), "handoff.Claim.Generation")

	var reportInputs []nex.NamedArtifact
	if handoff.Terminal.Manifest != nil {
		reportInputs = handoff.Terminal.Manifest.Inputs
	}
	wantEq(t, len(reportInputs), 1, "deduplicated gen-3 Manifest.Inputs length")
	wantEq(t, reportInputs[0].Name, taskSpec.Dependencies[0].Input, "manifest input name")
	wantEq(t, reportInputs[0].Ref.Digest, taskSpec.Dependencies[0].Digest, "manifest input digest")
	wantTrue(t, f.verifyProofs(false).AllVerified, "VerifySwarmProofs failed after repeated swaps")
}

func TestHealer_BreakReviewPinLivelock_CrossSwarmWaitingTasks(t *testing.T) {
	t0 := time.Date(2026, 12, 9, 5, 15, 0, 0, time.UTC)
	h := newTestHarness(t, withNoLS(), withClock(t0))
	ws := []string{"file:///tmp/nectere-healer-cross-ws"}

	f1 := h.initSwarm("conv-coord-cross-1", "Healer Cross Pin 1",
		"Hold downgraded review_pin on shared/cross.go",
		func(r *InitSwarmRequest) {
			r.WorkspaceURIs = ws
			r.PathLeaseMode = PathLeaseModeDowngradeToReadOnReport
			r.AutoDispatch = boolPtr(true)
		})
	healer1 := f1.spawn("healer-1", RoleHealer, "")
	w1 := f1.spawn("w1", RoleWorker, "")
	v1 := f1.spawn("v1", RoleVerifier, "", parked)
	f1.task("t_pin", "Hold review_pin", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"shared/cross.go"}
		r.Witnesses = []string{v1.Name}
	})
	f1.claim("t_pin", w1.Name)
	f1.report("w1", "t_pin", "t_pin done")

	// With zero local or cross-swarm waiting writers, pin is not livelocked.
	_, err := h.mgr.BreakReviewPinLivelock(h.ctx, BreakReviewPinLivelockRequest{
		SwarmID: f1.id, CallerConvID: healer1.ConversationID, TaskName: "t_pin", Reason: "premature",
	})
	wantErr(t, err, "not livelocked")

	// Sibling swarm on the same normalized workspace enters waiting_paths behind f1/t_pin.
	f2 := h.initSwarm("conv-coord-cross-2", "Healer Cross Pin 2",
		"Sibling waiting_paths writer blocked on f1/t_pin",
		func(r *InitSwarmRequest) {
			r.WorkspaceURIs = ws
			r.AutoDispatch = boolPtr(true)
		})
	w2 := f2.spawn("w2", RoleWorker, "", parked)
	v2 := f2.spawn("v2", RoleVerifier, "", parked)
	f2.task("t_sib_wait", "Sibling blocked writer", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"shared/cross.go"}
		r.Witnesses = []string{v2.Name}
	})

	ls2 := f2.live()
	ls2.mu.Lock()
	wt2 := ls2.aggregate.Task("t_sib_wait")
	acq, conf, _, pErr := h.mgr.pathIndex.ReclaimOrQueueWrite(ls2.aggregate.WorkspaceURIs(), ls2.buildPathLeaseReqLocked(wt2, w2.Name))
	if pErr != nil || acq || conf == nil || conf.SwarmID != f1.id {
		ls2.mu.Unlock()
		t.Fatalf("expected cross-swarm conflict with f1, got acq=%v conf=%+v err=%v", acq, conf, pErr)
	}
	mutateTaskForTest(ls2, "t_sib_wait", func(r *TaskRecord) {
		setTaskStatusLocked(r, TaskStatusWaitingPaths, t0)
		r.PendingReclaim = &PendingReclaimSpec{Caller: RoleCoordinator, Assignee: w2.Name, Witnesses: []string{v2.Name}, Reason: "blocked on sibling review_pin", QueuedAt: t0}
	})
	ls2.mu.Unlock()

	hasPin, _, blockedWriters := h.mgr.pathIndex.InspectReviewPin(f1.id, "t_pin")
	wantTrue(t, hasPin && slices.Contains(blockedWriters, f2.id+":t_sib_wait"),
		"InspectReviewPin should include sibling waiting writer, got hasPin=%v blocked=%v", hasPin, blockedWriters)

	res, err := h.mgr.BreakReviewPinLivelock(h.ctx, BreakReviewPinLivelockRequest{
		SwarmID: f1.id, CallerConvID: healer1.ConversationID, TaskName: "t_pin", Reason: "unblock cross-swarm waiting_paths",
	})
	noErr(t, err, "BreakReviewPinLivelock cross-swarm")
	wantTrue(t, slices.Contains(res.AffectedSwarms, f2.id), "AffectedSwarms missing f2: %v", res.AffectedSwarms)
	wantTrue(t, slices.Contains(res.UnblockedWriters, f2.id+":t_sib_wait"), "UnblockedWriters=%v", res.UnblockedWriters)

	waitFor(t, 2*time.Second, "sibling t_sib_wait drained to active", func() bool {
		st, ok := h.mgr.GetSwarm(f2.id)
		return ok && st.Tasks["t_sib_wait"].Status == TaskStatusActive && st.Tasks["t_sib_wait"].Assignee == w2.Name
	})
}

func TestWatchdog_AutoSwapStalledWitness_UnguidedVsGuided(t *testing.T) {
	backdateReport := func(f *swarmFixture, taskName string, age time.Duration) {
		past := time.Now().UTC().Add(-age)
		ls := f.live()
		ls.mu.Lock()
		mutateTaskForTest(ls, taskName, func(r *TaskRecord) {
			r.ReportedAt = &past
			r.UpdatedAt = past
		})
		ls.mu.Unlock()
	}

	t.Run("unguided_local_auto_swap_without_coordinator_wake", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		h := newFastHarness(t, withStoppedWatchdog())
		wd := newSwarmWatchdog(h.mgr, h.ls, 20*time.Millisecond)
		t.Cleanup(wd.Stop)
		wd.SetWitnessStallTimeout(10 * time.Millisecond)
		wd.SetWitnessEscalateTimeout(20 * time.Millisecond)
		wd.SetLocalWitnessMaxReviewTimeout(30 * time.Second)

		f := h.initSwarm("conv-coord-autoswap-local", "AutoSwap Local",
			"Auto-swap non-idle local witness when guided_review=false",
			func(r *InitSwarmRequest) { r.GuidedReview = false; r.AutoDispatch = boolPtr(false) })
		w1 := f.spawn("w1", RoleWorker, "flash-next")
		v1 := f.spawn("v1", RoleVerifier, "pro", parked)
		v2 := f.spawn("v2", RoleVerifier, "pro", parked)
		f.task("t1", "Needs review", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
		f.claim("t1", w1.Name)
		f.report("w1", "t1", "deliverable")
		backdateReport(f, "t1", 2*time.Minute)
		h.ls.setStatus(v1.ConversationID, "CASCADE_RUN_STATUS_RUNNING")

		wd.tick()
		wd.Join()

		st := f.state()
		tk := st.Tasks["t1"]
		wantEq(t, tk.Generation, uint64(2), "t1 generation after auto-swap")
		wantTrue(t, slices.Equal(tk.RequiredWitnesses, []string{v2.Name}), "expected v2 replacement, got %v", tk.RequiredWitnesses)
		h.ls.waitSentContains(t, v2.ConversationID, "t1", 2*time.Second)
		wantEq(t, len(h.ls.sentPrompts(f.coordConv)), 0, "coordinator must not be woken after successful auto-swap")
		wantTrue(t, slices.ContainsFunc(st.Attention, func(ev AttentionEvent) bool {
			return ev.ID == "witness-stall-t1-1-v1" && strings.Contains(ev.Summary, "Auto-swapped")
		}), "expected auto-swap attention summary, got %+v", st.Attention)
	})

	t.Run("unguided_verifier_pool_auto_swap", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		h := newFastHarness(t, withStoppedWatchdog())
		wd := newSwarmWatchdog(h.mgr, h.ls, 20*time.Millisecond)
		t.Cleanup(wd.Stop)
		wd.SetWitnessStallTimeout(10 * time.Millisecond)
		wd.SetWitnessEscalateTimeout(20 * time.Millisecond)
		wd.SetLocalWitnessMaxReviewTimeout(30 * time.Second)

		s0 := h.initSwarm("conv-coord-autoswap-pool-root", "Pool Root", "Root with pool verifier",
			func(r *InitSwarmRequest) { r.GuidedReview = false; r.AutoDispatch = boolPtr(false) })
		s0.spawn("w-root", RoleWorker, "flash-next")
		vPool := s0.spawn("v-pool", RoleVerifier, "pro", parked)
		s0.task("t-root", "Parent", roTask)
		s0.claim("t-root", "w-root")

		s1 := s0.sprout("w-root", "t-root", "Child AutoSwap",
			func(r *InitSwarmRequest) { r.GuidedReview = false; r.AutoDispatch = boolPtr(false) })
		cw := s1.spawn("cw", RoleWorker, "flash-next")
		vc := s1.spawn("vc1", RoleVerifier, "pro", parked)
		s1.task("c1", "Child task", func(r *CreateTaskRequest) {
			r.Witnesses = []string{vc.Name}
			r.OwnedPaths = []string{"pkg/c.go"}
		})
		s1.claim("c1", cw.Name)
		s1.report("cw", "c1", "child out")
		backdateReport(s1, "c1", 2*time.Minute)
		h.ls.setStatus(vc.ConversationID, "CASCADE_RUN_STATUS_RUNNING")

		wd.tick()
		wd.Join()

		st := s1.state()
		tk := st.Tasks["c1"]
		wantEq(t, tk.Generation, uint64(2), "c1 generation after pool auto-swap")
		wantTrue(t, slices.Equal(tk.RequiredWitnesses, []string{vPool.Name}), "expected pool replacement %s, got %v", vPool.Name, tk.RequiredWitnesses)
		wantTrue(t, st.Members[vPool.Name] != nil && st.Members[vPool.Name].Inherited, "expected v-pool enrolled as inherited member")
		s1.review(vPool.Name, "c1", false, "Pool verifier approved swapped gen 2")
	})

	t.Run("guided_review_keeps_named_pins_immutable_and_wakes_coordinator", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		h := newFastHarness(t, withStoppedWatchdog())
		wd := newSwarmWatchdog(h.mgr, h.ls, 20*time.Millisecond)
		t.Cleanup(wd.Stop)
		wd.SetWitnessStallTimeout(10 * time.Millisecond)
		wd.SetWitnessEscalateTimeout(20 * time.Millisecond)
		wd.SetLocalWitnessMaxReviewTimeout(30 * time.Second)

		f := h.initSwarm("conv-coord-guided-noswap", "Guided Immutable Pin",
			"Keep named pins immutable under guided_review=true",
			func(r *InitSwarmRequest) { r.GuidedReview = true; r.AutoDispatch = boolPtr(false) })
		w1 := f.spawn("w1", RoleWorker, "flash-next")
		v1 := f.spawn("v1", RoleVerifier, "pro", parked)
		_ = f.spawn("v2", RoleVerifier, "pro", parked)
		f.task("t1", "Guided pin", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
		f.claim("t1", w1.Name)
		f.report("w1", "t1", "guided deliverable")
		backdateReport(f, "t1", 2*time.Minute)
		h.ls.setStatus(v1.ConversationID, "CASCADE_RUN_STATUS_RUNNING")

		wd.tick()
		wd.Join()

		st := f.state()
		tk := st.Tasks["t1"]
		wantEq(t, tk.Generation, uint64(1), "guided_review=true must not swap named pin")
		wantTrue(t, slices.Equal(tk.RequiredWitnesses, []string{v1.Name}), "named pin v1 must stay immutable, got %v", tk.RequiredWitnesses)
		prompt := h.ls.waitSentContains(t, f.coordConv, "WITNESS LIVENESS ESCALATION", 2*time.Second)
		wantContains(t, prompt, "guided_review=true keeps named witness pins immutable")
	})
}
