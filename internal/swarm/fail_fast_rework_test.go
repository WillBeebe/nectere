package swarm

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

type spyEscalationNotifier struct {
	mu     sync.Mutex
	events []EscalationEvent
}

func (s *spyEscalationNotifier) NotifyEscalation(ev EscalationEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, ev)
}

func (s *spyEscalationNotifier) snapshot() []EscalationEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events)
}

func annealWorkerToFlashLite(t *testing.T, f *swarmFixture, workerName string) {
	t.Helper()
	enum, label, fam, _, ok := CanonicalModelSpec("flash-lite")
	wantTrue(t, ok, "CanonicalModelSpec(flash-lite)")
	ls := f.live()
	ls.mu.Lock()
	defer ls.mu.Unlock()
	if cur := ls.aggregate.Member(workerName); cur != nil {
		next, err := ls.aggregate.AdaptMemberModel(lifecycle.AutomaticModelChange{
			Expected: lifecycle.ObserveMemberModel(cur), Kind: lifecycle.ModelAnneal,
			Requested: "flash-lite", Enum: enum, Label: nonEmpty(label, "Gemini Flash Lite"), Family: nonEmpty(fam, "google"), CostTier: CostTierTrivial,
			Now: time.Now().UTC(),
		})
		noErr(t, err, "AdaptMemberModel flash-lite")
		*cur = *next
	}
}

func assertNoPendingReworkAttention(t *testing.T, st *SwarmSnapshot, taskName string) {
	t.Helper()
	var sawHistory bool
	for _, ev := range st.Attention {
		if ev.Kind == EscalationKindReworkExhausted && (taskName == "" || ev.TaskName == taskName) {
			if ev.Pending {
				t.Fatalf("unexpected pending rework_exhausted attention event: %+v", ev)
			}
			sawHistory = true
		}
	}
	wantTrue(t, sawHistory, "expected informational (Pending:false) rework_exhausted attention history for %s", taskName)
}

func TestFailFastRework_FinalTopRungReheat_GrantedOnceAndCanSucceed(t *testing.T) {
	h := newFastHarness(t)
	notifier := &spyEscalationNotifier{}
	h.mgr.SetEscalationNotifier(notifier)

	f := h.initSwarm("conv-coord-ff-ok", "Fail-Fast Final Reheat Succeeds", "Verify 1-time top-rung re-heat succeeds without premature exhaustion", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.AutoEscalate = boolPtr(true)
		r.MaxAutoRework = 1
	})
	f.spawn("w1", RoleWorker, "flash-lite", parked)
	f.spawn("v1", RoleVerifier, "pro-max", parked)
	f.task("t1", "Implement standard helper", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"helper.go"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t1", "w1")

	// Gen 1 dissent consumes max_auto_rework (CodeReworkCount -> 1) and steps 1 rung: flash-lite -> flash.
	f.report("w1", "t1", "gen1 output")
	f.review("v1", "t1", true, "edge case bug on empty input")

	st := f.state()
	wantEq(t, st.Tasks["t1"].Generation, uint64(2), "gen after regular rework")
	wantEq(t, st.Tasks["t1"].CodeReworkCount, 1, "CodeReworkCount after gen1 dissent")
	wantTrue(t, !st.Tasks["t1"].FinalReheatGranted, "FinalReheatGranted must stay false before exhaustion")
	wantEq(t, st.Members["w1"].ModelLabel, "Gemini Flash", "w1 stepped to Gemini Flash on regular rework")

	// Gen 2 dissent reaches max_auto_rework=1 (Exhausted), but w1 is not at top rung yet:
	// MUST grant exactly one final generation re-heated straight to top rung (pro-max).
	ensureTaskClaimedForTest(f, "t1", "w1")
	f.report("w1", "t1", "gen2 output")
	f.review("v1", "t1", true, "still failing nil guard")

	st = f.state()
	rec := st.Tasks["t1"]
	wantEq(t, rec.Status, TaskStatusActive, "t1 reclaimed for final top-rung generation")
	wantEq(t, rec.Generation, uint64(3), "final top-rung generation")
	wantTrue(t, rec.FinalReheatGranted, "FinalReheatGranted recorded")
	wantEq(t, st.Members["w1"].ModelLabel, "Gemini Pro Max", "w1 re-heated to top rung Gemini Pro Max")
	wantTrue(t, st.Members["w1"].AnnealBlockedGen >= 3, "AnnealBlockedGen protects final re-heat gen")

	for _, ev := range st.Attention {
		if ev.Kind == EscalationKindReworkExhausted {
			t.Fatalf("unexpected rework_exhausted attention during final re-heat: %+v", ev)
		}
	}
	wantEq(t, len(notifier.snapshot()), 0, "zero NotifyEscalation calls")
	wantEq(t, len(h.ls.sentPrompts("conv-coord-ff-ok")), 0, "coordinator not woken prematurely on final re-heat")

	entries, _, err := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "t1", "", 100)
	noErr(t, err, "ReadBoard t1")
	var sawFinalReheatBoard bool
	for _, e := range entries {
		if e.Kind == BoardKindSystem && e.Action == "rework_final_reheat" {
			sawFinalReheatBoard = true
			wantEq(t, e.Meta["budget_kind"], "max_auto_rework", "rework_final_reheat budget_kind")
		}
	}
	wantTrue(t, sawFinalReheatBoard, "expected rework_final_reheat system board entry")

	// Final gen 3 succeeds -> auto-settled accepted, proofs valid.
	f.report("w1", "t1", "gen3 fixed output")
	accepted := f.review("v1", "t1", false, "verified all edge cases")
	wantEq(t, accepted.Status, TaskStatusAccepted, "final re-heat gen3 accepted")
	wantEq(t, len(notifier.snapshot()), 0, "zero NotifyEscalation calls after accept")
	proofs := f.verifyProofs(false)
	wantTrue(t, proofs.AllVerified, "proofs verified")
}

func TestFailFastRework_FinalTopRungReheat_FailsAgainAutoSettlesIncompleteAndWakesCoordinator(t *testing.T) {
	h := newFastHarness(t)
	notifier := &spyEscalationNotifier{}
	h.mgr.SetEscalationNotifier(notifier)

	f := h.initSwarm("conv-coord-ff-fail", "Fail-Fast Final Reheat Exhausts", "Verify second exhaustion auto-settles incomplete without repeating re-heat or pending attention", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.AutoEscalate = boolPtr(true)
		r.MaxAutoRework = 1
	})
	f.spawn("w1", RoleWorker, "flash-lite", parked)
	f.spawn("v1", RoleVerifier, "pro-max", parked)
	f.task("t1", "Hard failing task", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"hard.go"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t1", "w1")

	// Gen 1 -> Rework (flash-lite -> flash).
	f.report("w1", "t1", "gen1 output")
	f.review("v1", "t1", true, "first failure")

	// Gen 2 -> Exhausted -> grants single final re-heat gen 3 at pro-max.
	ensureTaskClaimedForTest(f, "t1", "w1")
	f.report("w1", "t1", "gen2 output")
	f.review("v1", "t1", true, "second failure")
	wantEq(t, f.state().Tasks["t1"].Generation, uint64(3), "final reheat gen 3")
	wantEq(t, f.state().Members["w1"].ModelLabel, "Gemini Pro Max", "top rung Gemini Pro Max")

	// Even if thermostat somehow annealed w1 before gen 3 report, FinalReheatGranted=true MUST prevent a 2nd extra gen!
	annealWorkerToFlashLite(t, f, "w1")

	// Gen 3 dissent -> must NOT grant gen 4; must auto-settle incomplete and wake coordinator urgently.
	ensureTaskClaimedForTest(f, "t1", "w1")
	f.report("w1", "t1", "gen3 output")
	resRec := f.review("v1", "t1", true, "critical invariant still broken in foo()")

	wantEq(t, resRec.Status, TaskStatusIncomplete, "gen3 dissent auto-settled incomplete")
	wantEq(t, resRec.Generation, uint64(3), "no gen4 granted after FinalReheatGranted")
	wantTrue(t, resRec.FinalReheatGranted, "FinalReheatGranted preserved")
	wantContains(t, resRec.ResolutionReason, "max_auto_rework=1", "ResolutionReason includes budget")
	wantContains(t, resRec.ResolutionReason, "critical invariant still broken in foo()", "ResolutionReason preserves last dissent summary")

	st := f.state()
	assertNoPendingReworkAttention(t, st, "t1")
	wantEq(t, len(notifier.snapshot()), 0, "zero NotifyEscalation calls on rework_exhausted")

	entries, _, err := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "t1", "", 100)
	noErr(t, err, "ReadBoard t1")
	var sawAudit bool
	for _, e := range entries {
		if e.Kind == BoardKindSystem && e.Action == EscalationKindReworkExhausted {
			sawAudit = true
			wantTrue(t, slices.Contains(e.Mentions, RoleCoordinator), "audit entry mentions @coordinator")
			wantEq(t, e.Meta["outcome"], "incomplete", "audit meta outcome=incomplete")
			wantEq(t, e.Meta["final_reheat_used"], "true", "audit meta final_reheat_used=true")
		}
	}
	wantTrue(t, sawAudit, "expected rework_exhausted system audit entry")

	h.ls.waitSentContains(t, "conv-coord-ff-fail", "AUTO-SETTLED INCOMPLETE", time.Second)
	coordPrompts := h.ls.sentPrompts("conv-coord-ff-fail")
	wantTrue(t, len(coordPrompts) >= 1, "expected urgent coordinator wake")
	lastPrompt := coordPrompts[len(coordPrompts)-1]
	wantContains(t, lastPrompt, "nex_task_mutate", "wake mentions re-split option")
	wantContains(t, lastPrompt, "reassign", "wake mentions reassign option")
	wantContains(t, lastPrompt, "renegotiate", "wake mentions renegotiate option")

	proofs := f.verifyProofs(false)
	wantTrue(t, proofs.AllVerified, "IncompleteReturn proofs verify cleanly")
}

func TestFailFastRework_AnnealedWorkerReheatsToTopRungOnce(t *testing.T) {
	h := newFastHarness(t)
	notifier := &spyEscalationNotifier{}
	h.mgr.SetEscalationNotifier(notifier)

	f := h.initSwarm("conv-coord-anneal-ff", "Annealed Worker Final Reheat", "Annealed worker reheats to top rung once on rework exhaustion", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.AutoEscalate = boolPtr(true)
		r.MaxAutoRework = 1
		// Keep start-routing off so w1 stays on pro-max until explicit annealWorkerToFlashLite below.
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = false })
	})
	f.spawn("w1", RoleWorker, "pro-max", parked)
	f.spawn("v1", RoleVerifier, "pro-max", parked)
	f.task("t_ann", "Task worked by annealed worker", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"anneal.go"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_ann", "w1")

	// Simulate thermostat annealing of w1 down to flash-lite before gen 1 review.
	annealWorkerToFlashLite(t, f, "w1")
	wantEq(t, f.state().Members["w1"].AnnealStep, 1, "w1 annealed")
	wantEq(t, f.state().Members["w1"].ModelLabel, "Gemini Flash Lite", "w1 downgraded to Flash Lite")

	f.report("w1", "t_ann", "gen1 output")
	f.review("v1", "t_ann", true, "gen1 dissent")
	wantEq(t, f.state().Tasks["t_ann"].CodeReworkCount, 1, "CodeReworkCount=1")

	// Manually step w1 down via anneal again to simulate post-rework annealing before exhaustion.
	annealWorkerToFlashLite(t, f, "w1")

	ensureTaskClaimedForTest(f, "t_ann", "w1")
	f.report("w1", "t_ann", "gen2 output")
	f.review("v1", "t_ann", true, "gen2 dissent triggers final top-rung reheat")

	st := f.state()
	wantEq(t, st.Tasks["t_ann"].Status, TaskStatusActive, "final gen3 granted for annealed worker")
	wantEq(t, st.Tasks["t_ann"].Generation, uint64(3), "Generation=3")
	wantTrue(t, st.Tasks["t_ann"].FinalReheatGranted, "FinalReheatGranted=true")
	wantEq(t, st.Members["w1"].ModelLabel, "Gemini Pro Max", "annealed worker re-heated back to top rung")
	wantEq(t, len(notifier.snapshot()), 0, "zero NotifyEscalation calls")
}

func TestFailFastRework_InfraRetryBudgetExhaustion_FinalReheatThenIncomplete(t *testing.T) {
	h := newFastHarness(t)
	notifier := &spyEscalationNotifier{}
	h.mgr.SetEscalationNotifier(notifier)

	f := h.initSwarm("conv-coord-infra-ff", "Fail-Fast Infra Budget", "Infra exhaustion grants one top-rung reheat before auto-settling incomplete", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.AutoEscalate = boolPtr(true)
		r.MaxAutoRework = 3
		r.InfraRetryBudget = 1
	})
	f.spawn("w1", RoleWorker, "flash-lite", parked)
	f.spawn("v1", RoleVerifier, "pro-max", parked)
	f.task("t_infra", "Remote build task", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"infra.go"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_infra", "w1")

	// Gen 1 infra blip -> InfraRetry gen 2 (model stays flash-lite).
	f.report("w1", "t_infra", "gen1", func(r *ReportWorkRequest) {
		r.Outcome = nex.WorkFailedSafely
		r.Summary = "credential expired; SSO authentication failed"
	})
	f.review("v1", "t_infra", true, "infra credential expired")
	wantEq(t, f.state().Tasks["t_infra"].Generation, uint64(2), "gen2 after infra retry")
	wantEq(t, f.state().Tasks["t_infra"].InfraRetryCount, 1, "InfraRetryCount=1")
	wantEq(t, f.state().Members["w1"].ModelLabel, "Gemini Flash Lite", "model unchanged during normal infra retry")

	// Gen 2 infra blip reaches infra_retry_budget=1 (Exhausted) while w1 is at flash:
	// MUST grant one final gen 3 re-heated to top rung pro-max with AnnealBlockedGen protection.
	ensureTaskClaimedForTest(f, "t_infra", "w1")
	f.report("w1", "t_infra", "gen2", func(r *ReportWorkRequest) {
		r.Outcome = nex.WorkFailedSafely
		r.Summary = "rpc error: context deadline exceeded in WaitForConversationFullyIdle"
	})
	f.review("v1", "t_infra", true, "infra timeout persisted")

	st := f.state()
	wantEq(t, st.Tasks["t_infra"].Status, TaskStatusActive, "final reheat gen3 active")
	wantEq(t, st.Tasks["t_infra"].Generation, uint64(3), "Generation=3")
	wantTrue(t, st.Tasks["t_infra"].FinalReheatGranted, "FinalReheatGranted=true")
	wantEq(t, st.Members["w1"].ModelLabel, "Gemini Pro Max", "w1 re-heated to top rung on infra budget exhaustion")
	wantTrue(t, st.Members["w1"].AnnealBlockedGen >= 3, "AnnealBlockedGen protects infra final reheat")

	entries, _, err := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "t_infra", "", 100)
	noErr(t, err, "ReadBoard t_infra")
	var sawInfraReheat bool
	for _, e := range entries {
		if e.Kind == BoardKindSystem && e.Action == "rework_final_reheat" {
			sawInfraReheat = true
			wantEq(t, e.Meta["budget_kind"], "infra_retry_budget", "rework_final_reheat budget_kind=infra_retry_budget")
		}
	}
	wantTrue(t, sawInfraReheat, "expected rework_final_reheat board entry for infra_retry_budget")

	// Gen 3 infra failure again -> must auto-settle incomplete without gen 4.
	ensureTaskClaimedForTest(f, "t_infra", "w1")
	f.report("w1", "t_infra", "gen3", func(r *ReportWorkRequest) {
		r.Outcome = nex.WorkFailedSafely
		r.Summary = "credential expired; SSO authentication failed"
	})
	settled := f.review("v1", "t_infra", true, "still hitting SSO credential expiry")
	wantEq(t, settled.Status, TaskStatusIncomplete, "gen3 infra failure settles incomplete")
	wantEq(t, settled.Generation, uint64(3), "no gen4 granted")
	wantContains(t, settled.ResolutionReason, "infra_retry_budget=1", "reason names infra_retry_budget")
	wantContains(t, settled.ResolutionReason, "still hitting SSO credential expiry", "reason preserves last dissent")

	assertNoPendingReworkAttention(t, f.state(), "t_infra")
	wantEq(t, len(notifier.snapshot()), 0, "zero NotifyEscalation calls")
	h.ls.waitSentContains(t, "conv-coord-infra-ff", "AUTO-SETTLED INCOMPLETE", time.Second)
}

func TestFailFastRework_NoFinalReheatWhenTopRungStrictPinnedOrAutoEscalateDisabled(t *testing.T) {
	cases := []struct {
		name         string
		autoEscalate bool
		ladder       []string
		workerModel  string
		strictPin    bool
	}{
		{
			name:         "already_top_rung_default",
			autoEscalate: true,
			workerModel:  "pro-max",
		},
		{
			name:         "already_top_rung_custom_ladder",
			autoEscalate: true,
			ladder:       []string{"flash-lite", "flash", "pro"},
			workerModel:  "pro",
		},
		{
			name:         "strict_pinned_worker",
			autoEscalate: true,
			workerModel:  "flash-lite",
			strictPin:    true,
		},
		{
			name:         "auto_escalate_disabled",
			autoEscalate: false,
			workerModel:  "flash-lite",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			h := newFastHarness(t)
			notifier := &spyEscalationNotifier{}
			h.mgr.SetEscalationNotifier(notifier)
			coordConv := "conv-coord-" + tc.name

			f := h.initSwarm(coordConv, "Skip Reheat "+tc.name, "Verify immediate incomplete settlement", func(r *InitSwarmRequest) {
				r.AutoSettle = true
				r.AutoDispatch = boolPtr(false)
				r.AutoEscalate = boolPtr(tc.autoEscalate)
				r.EscalationLadder = tc.ladder
				r.MaxAutoRework = 1
			})
			f.spawnMixed(nil,
				SpawnMemberRequest{Name: "w1", Role: RoleWorker, Model: tc.workerModel, StrictModelPin: tc.strictPin, Brief: "worker", StartParked: true},
				SpawnMemberRequest{Name: "v1", Role: RoleVerifier, Model: "pro-max", Brief: "verifier", StartParked: true},
			)
			f.task("t1", "Task", func(r *CreateTaskRequest) {
				r.CostTier = CostTierStandard
				r.OwnedPaths = []string{"a.go"}
				r.Witnesses = []string{"v1"}
			})
			f.claim("t1", "w1")

			// Gen 1 dissent -> CodeReworkCount=1 -> Gen 2.
			f.report("w1", "t1", "gen1")
			f.review("v1", "t1", true, "gen1 dissent")
			wantEq(t, f.state().Tasks["t1"].Generation, uint64(2), tc.name+" gen2")

			// Gen 2 dissent hits MaxAutoRework=1 -> MUST immediately settle incomplete (no gen 3).
			ensureTaskClaimedForTest(f, "t1", "w1")
			f.report("w1", "t1", "gen2")
			settled := f.review("v1", "t1", true, "gen2 final dissent")

			wantEq(t, settled.Status, TaskStatusIncomplete, tc.name+" immediate incomplete")
			wantEq(t, settled.Generation, uint64(2), tc.name+" no extra generation granted")
			wantTrue(t, !settled.FinalReheatGranted, "%s FinalReheatGranted must stay false", tc.name)
			assertNoPendingReworkAttention(t, f.state(), "t1")
			wantEq(t, len(notifier.snapshot()), 0, tc.name+" zero NotifyEscalation calls")
			h.ls.waitSentContains(t, coordConv, "AUTO-SETTLED INCOMPLETE", time.Second)
		})
	}
}

func TestFailFastRework_DownstreamBypassUnlockAndReopenPersistence(t *testing.T) {
	// Part 1: Downstream outcome="incomplete" unlocks while hard dep auto-bypasses.
	h := newFastHarness(t)
	f := h.initSwarm("conv-coord-dag-ff", "Downstream Incomplete/Bypass", "Verify incomplete unlocks fallback and bypasses hard downstream task", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.AutoEscalate = boolPtr(false)
		r.MaxAutoRework = 1
	})
	f.spawn("w1", RoleWorker, "pro-max", parked)
	f.spawn("v1", RoleVerifier, "pro-max", parked)
	f.tasks(
		CreateTaskRequest{Name: "t_root", Purpose: "Root task", OwnedPaths: []string{"root.go"}, Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "t_hard", Purpose: "Hard dependent", OwnedPaths: []string{"hard.go"}, DependsOn: []PendingTaskDep{{TaskName: "t_root"}}},
		CreateTaskRequest{Name: "t_fallback", Purpose: "Incomplete recovery", OwnedPaths: []string{"fb.go"}, DependsOn: []PendingTaskDep{{TaskName: "t_root", Outcome: nex.TaskOutcome("incomplete")}}},
	)
	f.claim("t_root", "w1")
	f.report("w1", "t_root", "gen1")
	f.review("v1", "t_root", true, "gen1 failed")
	ensureTaskClaimedForTest(f, "t_root", "w1")
	f.report("w1", "t_root", "gen2")
	settled := f.review("v1", "t_root", true, "gen2 failed")
	wantEq(t, settled.Status, TaskStatusIncomplete, "t_root incomplete")

	st := f.state()
	wantEq(t, st.Tasks["t_hard"].Status, TaskStatusBypassed, "t_hard auto-bypassed")
	wantEq(t, st.Tasks["t_fallback"].Status, TaskStatusUnclaimed, "t_fallback unlocked ready")

	// Part 2: Persistence of FinalReheatGranted across Manager reopen prevents duplicate re-heat.
	h2 := newFastHarness(t)
	f2 := h2.initSwarm("conv-coord-reopen-ff", "Reopen Persistence", "FinalReheatGranted survives reopen", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.AutoEscalate = boolPtr(true)
		r.MaxAutoRework = 1
	})
	f2.spawn("w1", RoleWorker, "flash-lite", parked)
	f2.spawn("v1", RoleVerifier, "pro-max", parked)
	f2.task("t_persist", "Task", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"p.go"}
		r.Witnesses = []string{"v1"}
	})
	f2.claim("t_persist", "w1")
	f2.report("w1", "t_persist", "g1")
	f2.review("v1", "t_persist", true, "g1 dissent")
	ensureTaskClaimedForTest(f2, "t_persist", "w1")
	f2.report("w1", "t_persist", "g2")
	f2.review("v1", "t_persist", true, "g2 grants final reheat")
	wantEq(t, f2.state().Tasks["t_persist"].Generation, uint64(3), "gen3 granted before reopen")
	wantTrue(t, f2.state().Tasks["t_persist"].FinalReheatGranted, "FinalReheatGranted before reopen")

	reopened := h2.reopen(withTiming(50*time.Millisecond, 10*time.Millisecond), withIdleWait(true))
	snap2, ok := reopened.GetSwarm(f2.id)
	wantTrue(t, ok, "reloaded swarm")
	wantTrue(t, snap2.Tasks["t_persist"].FinalReheatGranted, "FinalReheatGranted persisted across reopen")

	// Submit gen3 dissent against reopened manager; must immediately settle incomplete.
	_, err := reopened.ReportWork(ReportWorkRequest{SwarmID: f2.id, CallerConvID: snap2.Members["w1"].ConversationID, TaskName: "t_persist", Content: "g3 output", Summary: "g3"})
	noErr(t, err, "ReportWork g3 on reopened manager")
	rev3, err := reopened.WitnessReview(WitnessReviewRequest{SwarmID: f2.id, CallerConvID: snap2.Members["v1"].ConversationID, TaskName: "t_persist", Dissent: true, Assessment: "g3 failed after reopen"})
	noErr(t, err, "WitnessReview g3 on reopened manager")
	wantEq(t, rev3.Status, TaskStatusIncomplete, "gen3 fails directly to incomplete after reopen")
	wantEq(t, rev3.Generation, uint64(3), "no gen4 after reopen")
}

func TestFailFastRework_JEVHooksPreservedAcrossFinalReheatAndIncomplete(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var mu sync.Mutex
	var seenReqs []decisions.CreateDecisionRequest
	runner := newTestJevRunner(t, defaultJevAnswerTransport(&mu, &seenReqs))
	defer func() { _ = runner.Close() }()

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	h.mgr.SetJevRunner(runner)

	// Swarm A: Exhausts -> auto-settles incomplete -> JEV marks plan_lint unsound & dissent_triage finalized.
	fFail := h.initSwarm("conv-coord-jev-fail", "JEV Exhausted Incomplete", "JEV hooks fire on autonomous incomplete settlement", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.AutoEscalate = boolPtr(false)
		r.MaxAutoRework = 1
	})
	fFail.spawn("w1", RoleWorker, "pro-max", parked)
	fFail.spawn("v1", RoleVerifier, "pro-max", parked)
	fFail.task("t_jev_fail", "Mutate a.go", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"a.go"}
		r.Witnesses = []string{"v1"}
	})
	fFail.claim("t_jev_fail", "w1")
	fFail.report("w1", "t_jev_fail", "g1")
	fFail.review("v1", "t_jev_fail", true, "dissent 1")
	ensureTaskClaimedForTest(fFail, "t_jev_fail", "w1")
	fFail.report("w1", "t_jev_fail", "g2")
	settled := fFail.review("v1", "t_jev_fail", true, "dissent 2")
	wantEq(t, settled.Status, TaskStatusIncomplete, "t_jev_fail incomplete")
	assertNoPendingReworkAttention(t, fFail.state(), "t_jev_fail")

	// Swarm B: Reaches max_auto_rework=1, grants final top-rung reheat, succeeds -> plan_lint stays sound!
	fWin := h.initSwarm("conv-coord-jev-win", "JEV Final Reheat Wins", "JEV plan_lint remains sound when final reheat succeeds", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.AutoEscalate = boolPtr(true)
		r.MaxAutoRework = 1
	})
	fWin.spawn("w1", RoleWorker, "flash-lite", parked)
	fWin.spawn("v1", RoleVerifier, "pro-max", parked)
	fWin.task("t_jev_win", "Mutate b.go", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"b.go"}
		r.Witnesses = []string{"v1"}
	})
	fWin.claim("t_jev_win", "w1")
	fWin.report("w1", "t_jev_win", "g1")
	fWin.review("v1", "t_jev_win", true, "dissent 1")
	ensureTaskClaimedForTest(fWin, "t_jev_win", "w1")

	// Simulate thermostat annealing down before gen 2 exhaustion so gen 2 dissent triggers final top-rung reheat.
	annealWorkerToFlashLite(t, fWin, "w1")

	fWin.report("w1", "t_jev_win", "g2")
	reheated := fWin.review("v1", "t_jev_win", true, "dissent 2 grants final reheat")
	wantEq(t, reheated.Generation, uint64(3), "t_jev_win final reheat gen 3")
	wantTrue(t, reheated.FinalReheatGranted, "t_jev_win FinalReheatGranted")
	ensureTaskClaimedForTest(fWin, "t_jev_win", "w1")
	fWin.report("w1", "t_jev_win", "g3 fixed")
	won := fWin.review("v1", "t_jev_win", false, "verified fix")
	wantEq(t, won.Status, TaskStatusAccepted, "t_jev_win accepted")

	noErr(t, h.mgr.flushJevHooks(ctx), "flushJevHooks")
	noErr(t, runner.Flush(ctx), "runner.Flush")

	planEvals, err := runner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{Hook: decisions.HookPlanLint})
	noErr(t, err, "ListJoinedEvaluations plan_lint")
	bySwarmPlan := make(map[string]decisions.JoinedEvaluation)
	for _, ev := range planEvals {
		bySwarmPlan[ev.Observation.SwarmID] = ev
	}

	evFail, ok := bySwarmPlan[fFail.id]
	wantTrue(t, ok, "missing plan_lint for fFail")
	wantTrue(t, evFail.Outcome != nil && evFail.Outcome.ActualBool != nil && !*evFail.Outcome.ActualBool, "fFail plan_lint expected unsound, got %+v", evFail.Outcome)

	evWin, ok := bySwarmPlan[fWin.id]
	wantTrue(t, ok, "missing plan_lint for fWin")
	wantTrue(t, evWin.Outcome != nil && evWin.Outcome.ActualBool != nil && *evWin.Outcome.ActualBool, "fWin plan_lint expected sound after final reheat win, got %+v", evWin.Outcome)

	dissentEvals, err := runner.Store().ListJoinedEvaluations(ctx, decisions.ScorecardFilter{Hook: decisions.HookDissentTriage})
	noErr(t, err, "ListJoinedEvaluations dissent_triage")
	var failTriageCount int
	var lastFailActual string
	for _, ev := range dissentEvals {
		if ev.Observation.SwarmID == fFail.id && ev.Outcome != nil {
			failTriageCount++
			lastFailActual = ev.Outcome.ActualLabel
			wantTrue(t, !strings.EqualFold(lastFailActual, ""), "expected recorded dissent_triage ActualLabel")
		}
	}
	wantEq(t, failTriageCount, 2, "expected 1 dissent_triage outcome per failing generation (no duplicate from attention_resolved)")
	wantEq(t, lastFailActual, "escalate_witness", "final incomplete triage recorded")
}
