package swarm

import (
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

type failFastEscCapture struct {
	mu     sync.Mutex
	events []EscalationEvent
}

func (c *failFastEscCapture) NotifyEscalation(ev EscalationEvent) {
	c.mu.Lock()
	c.events = append(c.events, ev)
	c.mu.Unlock()
}

func (c *failFastEscCapture) snapshot() []EscalationEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.events)
}

func TestSelectDeadlockFallbackOrdering(t *testing.T) {
	// Zero approvals -> no fallback.
	if w, r := lifecycle.SelectDeadlockFallback(nex.AccordPhaseDeadlocked, &model.AccordOutcome{
		Phase:          nex.AccordPhaseDeadlocked,
		DeadlockReason: nex.DeadlockNoQuorum,
		Tallies: []nex.OptionTally{
			{OptionID: "opt_a", ApproveCount: 0, ApproveWeight: 0, DissentCount: 1, DissentWeight: 1},
			{OptionID: "opt_b", ApproveCount: 0, ApproveWeight: 0, AbstainCount: 1, AbstainWeight: 1},
		},
	}); w != "" || r != "" {
		t.Fatalf("expected empty fallback when zero approvals, got winner=%q reason=%q", w, r)
	}

	// Non-deadlocked phase -> no fallback.
	if w, r := lifecycle.SelectDeadlockFallback(nex.AccordPhaseDecided, &model.AccordOutcome{
		Phase:           nex.AccordPhaseDecided,
		WinningOptionID: "opt_a",
		Tallies:         []nex.OptionTally{{OptionID: "opt_a", ApproveCount: 1, ApproveWeight: 2}},
	}); w != "" || r != "" {
		t.Fatalf("expected empty fallback when decided, got winner=%q reason=%q", w, r)
	}

	// 1) ApproveWeight beats higher ApproveCount.
	w, r := lifecycle.SelectDeadlockFallback(nex.AccordPhaseDeadlocked, &model.AccordOutcome{
		Phase:          nex.AccordPhaseDeadlocked,
		DeadlockReason: nex.DeadlockNoThresholdMet,
		Tallies: []nex.OptionTally{
			{OptionID: "opt_a", ApproveCount: 2, ApproveWeight: 3, DissentCount: 0, DissentWeight: 0},
			{OptionID: "opt_b", ApproveCount: 1, ApproveWeight: 4, DissentCount: 1, DissentWeight: 2},
		},
	})
	if w != "opt_b" || !strings.Contains(r, "approve_weight=4") {
		t.Fatalf("expected opt_b by ApproveWeight, got winner=%q reason=%q", w, r)
	}

	// 2) Equal ApproveWeight -> higher ApproveCount wins.
	w, _ = lifecycle.SelectDeadlockFallback(nex.AccordPhaseDeadlocked, &model.AccordOutcome{
		Phase:          nex.AccordPhaseDeadlocked,
		DeadlockReason: nex.DeadlockTie,
		Tallies: []nex.OptionTally{
			{OptionID: "opt_a", ApproveCount: 1, ApproveWeight: 4, DissentCount: 0, DissentWeight: 0},
			{OptionID: "opt_b", ApproveCount: 2, ApproveWeight: 4, DissentCount: 1, DissentWeight: 1},
		},
	})
	if w != "opt_b" {
		t.Fatalf("expected opt_b by ApproveCount, got %q", w)
	}

	// 3a) Equal ApproveWeight & ApproveCount -> fewest DissentWeight wins.
	w, _ = lifecycle.SelectDeadlockFallback(nex.AccordPhaseDeadlocked, &model.AccordOutcome{
		Phase:          nex.AccordPhaseDeadlocked,
		DeadlockReason: nex.DeadlockTie,
		Tallies: []nex.OptionTally{
			{OptionID: "opt_a", ApproveCount: 2, ApproveWeight: 4, DissentCount: 1, DissentWeight: 3},
			{OptionID: "opt_b", ApproveCount: 2, ApproveWeight: 4, DissentCount: 2, DissentWeight: 2},
		},
	})
	if w != "opt_b" {
		t.Fatalf("expected opt_b by lower DissentWeight, got %q", w)
	}

	// 3b) Equal ApproveWeight, ApproveCount, DissentWeight -> fewest DissentCount wins.
	w, _ = lifecycle.SelectDeadlockFallback(nex.AccordPhaseDeadlocked, &model.AccordOutcome{
		Phase:          nex.AccordPhaseDeadlocked,
		DeadlockReason: nex.DeadlockTie,
		Tallies: []nex.OptionTally{
			{OptionID: "opt_a", ApproveCount: 2, ApproveWeight: 4, DissentCount: 2, DissentWeight: 2},
			{OptionID: "opt_b", ApproveCount: 2, ApproveWeight: 4, DissentCount: 1, DissentWeight: 2},
		},
	})
	if w != "opt_b" {
		t.Fatalf("expected opt_b by lower DissentCount, got %q", w)
	}

	// 4) All vote/dissent metrics equal -> lexicographically smallest OptionID wins.
	w, _ = lifecycle.SelectDeadlockFallback(nex.AccordPhaseDeadlocked, &model.AccordOutcome{
		Phase:          nex.AccordPhaseDeadlocked,
		DeadlockReason: nex.DeadlockTie,
		Tallies: []nex.OptionTally{
			{OptionID: "opt_zeta", ApproveCount: 1, ApproveWeight: 2, DissentCount: 0, DissentWeight: 0},
			{OptionID: "opt_alpha", ApproveCount: 1, ApproveWeight: 2, DissentCount: 0, DissentWeight: 0},
			{OptionID: "opt_beta", ApproveCount: 1, ApproveWeight: 2, DissentCount: 0, DissentWeight: 0},
		},
	})
	if w != "opt_alpha" {
		t.Fatalf("expected opt_alpha by lexicographic order, got %q", w)
	}
}

func TestEvaluateGateTaskDeadlockFallbackOptionWildcard(t *testing.T) {
	accordsWithFallback := map[string]*model.AccordRecord{
		"g1": {
			GateID:         "g1",
			Phase:          nex.AccordPhaseDeadlocked,
			FallbackWinner: "opt_b",
			FallbackReason: "engine auto tie-break",
			Outcome:        &model.AccordOutcome{Phase: nex.AccordPhaseDeadlocked, DeadlockReason: nex.DeadlockTie},
		},
	}
	taskWildcard := &model.TaskRecord{
		Name:           "t_wild",
		Status:         model.TaskStatusWaitingGate,
		PlanRegistered: true,
		GateDeps:       []model.TaskGateDepSpec{{GateID: "g1", RequiredPhase: nex.AccordPhaseDecided}},
	}
	if d := lifecycle.EvaluateGateTask(taskWildcard, accordsWithFallback, "g1"); d != lifecycle.GateReady {
		t.Fatalf("decided with empty OptionID should return GateReady when FallbackWinner exists, got %v", d)
	}
	if ready, mismatch := lifecycle.EvaluateGates(accordsWithFallback, taskWildcard); !ready || mismatch {
		t.Fatalf("EvaluateGates wildcard with FallbackWinner: ready=%v mismatch=%v, want true,false", ready, mismatch)
	}

	accordsNoFallback := map[string]*model.AccordRecord{
		"g1": {
			GateID:  "g1",
			Phase:   nex.AccordPhaseDeadlocked,
			Outcome: &model.AccordOutcome{Phase: nex.AccordPhaseDeadlocked, DeadlockReason: nex.DeadlockNoQuorum},
		},
	}
	if d := lifecycle.EvaluateGateTask(taskWildcard, accordsNoFallback, "g1"); d != lifecycle.GateBlocked {
		t.Fatalf("decided with empty OptionID must block when FallbackWinner is empty, got %v", d)
	}
}

func TestFailFastAccordDeadlockFallbackUnlockVerifyAndExport(t *testing.T) {
	h := newTestHarness(t)
	capEsc := &failFastEscCapture{}
	h.mgr.SetEscalationNotifier(capEsc)

	f := h.initSwarm("coord-ff-fallback", "Fail-fast accord fallback", "Auto tie-break deadlock without rewriting signed tallies")
	va, _ := f.spawnDualVerifiers()
	f.spawn("v1", RoleWorker, "")
	f.spawn("v2", RoleWorker, "")
	f.spawn("v3", RoleWorker, "")
	wExec := f.spawn("w_exec", RoleWorker, "")

	// Open public Accord with TieBreakDeadlock and AutoActuateBinding=true BEFORE declaring gated tasks.
	// AutoActuateBinding must NOT run on deadlocked fallback (fails closed on signed Phase != decided).
	f.openAccord("g_fb", "Choose branch via tie deadlock", []string{"v1", "v2", "v3"}, []AccordOptionSpec{
		{ID: "opt_a", Title: "Option A"},
		{ID: "opt_b", Title: "Option B"},
	}, func(r *OpenAccordRequest) {
		r.Privacy = nex.BallotPrivacyPublic
		r.TieBreak = nex.TieBreakDeadlock
		r.AutoActuateBinding = true
		r.Quorum = 1
		r.MinApprovalCount = 1
		r.MinApprovalW = 2
		r.Weights = map[string]uint64{"v1": 2, "v2": 2, "v3": 1}
		r.OptionBindings = map[string]nex.OptionBinding{
			"opt_a": {Kind: nex.BindingDisposition, Disposition: nex.DispositionContinue, ActionHash: nex.Hash("g_fb:opt_a"), ParametersHash: nex.Hash("p_a")},
			"opt_b": {Kind: nex.BindingDisposition, Disposition: nex.DispositionContinue, ActionHash: nex.Hash("g_fb:opt_b"), ParametersHash: nex.Hash("p_b")},
		}
	})

	f.tasks(
		CreateTaskRequest{
			Name:      "u_running",
			Purpose:   "Upstream work in progress during Accord deadlock",
			Outputs:   []string{"output"},
			Witnesses: []string{va.Name},
		},
		CreateTaskRequest{
			Name:             "t_opt_b",
			Purpose:          "Unlocked when fallback winner is opt_b",
			Outputs:          []string{"output"},
			GateDependencies: []TaskGateDepSpec{{GateID: "g_fb", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_b"}},
			Witnesses:        []string{va.Name},
		},
		CreateTaskRequest{
			Name:      "t_downstream",
			Purpose:   "Downstream of t_opt_b to verify PlannedDependencies re-anchor",
			Outputs:   []string{"output"},
			DependsOn: []PendingTaskDep{{Input: "in", TaskName: "t_opt_b", Outcome: nex.TaskAccepted, Slot: "output"}},
			Witnesses: []string{va.Name},
		},
		CreateTaskRequest{
			Name:             "t_deadlocked_phase",
			Purpose:          "Explicit required_phase=deadlocked listener keeps unlocking",
			Outputs:          []string{"output"},
			GateDependencies: []TaskGateDepSpec{{GateID: "g_fb", RequiredPhase: nex.AccordPhaseDeadlocked}},
			Witnesses:        []string{va.Name},
		},
		CreateTaskRequest{
			Name:             "t_opt_a",
			Purpose:          "Losing branch must auto-bypass cleanly",
			Outputs:          []string{"output"},
			GateDependencies: []TaskGateDepSpec{{GateID: "g_fb", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_a"}},
			Witnesses:        []string{va.Name},
		},
		CreateTaskRequest{
			Name:             "t_dep_and_gate",
			Purpose:          "Requires both u_running completion and fallback opt_b",
			Outputs:          []string{"output"},
			DependsOn:        []PendingTaskDep{{Input: "up", TaskName: "u_running", Outcome: nex.TaskAccepted, Slot: "output"}},
			GateDependencies: []TaskGateDepSpec{{GateID: "g_fb", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_b"}},
			Witnesses:        []string{va.Name},
		},
	)
	f.claim("u_running", wExec.Name)

	// Tie ApproveWeight=2, ApproveCount=1 between opt_a and opt_b, while v3 dissents on opt_a.
	// Signed tally deadlocks (TieBreakDeadlock); engine fallback selects opt_b (fewer dissents).
	f.vote("v1", "g_fb", "opt_b", nex.BallotApprove, "opt_b has clean path")
	f.vote("v2", "g_fb", "opt_a", nex.BallotApprove, "opt_a alternative")
	finalize := true
	f.vote("v3", "g_fb", "opt_a", nex.BallotDissent, "opt_a breaks invariant", func(r *CastBallotRequest) {
		r.FinalizeBallot = &finalize
	})

	rec := f.resolveAccord("g_fb", "tie deadlock trigger")
	if rec.Phase != nex.AccordPhaseDeadlocked {
		t.Fatalf("expected signed AccordPhaseDeadlocked preserved, got %q", rec.Phase)
	}
	if rec.Outcome == nil || rec.Outcome.WinningOptionID != "" || rec.Outcome.DeadlockReason != nex.DeadlockTie {
		t.Fatalf("signed Outcome must stay deadlocked with empty WinningOptionID, got %+v", rec.Outcome)
	}
	if rec.GateResolution == nil || rec.GateResolution.Phase != nex.AccordPhaseDeadlocked || rec.GateResolution.WinningOptionID != "" {
		t.Fatalf("signed GateResolution must stay deadlocked with empty WinningOptionID, got %+v", rec.GateResolution)
	}
	if rec.FallbackWinner != "opt_b" || !strings.Contains(rec.FallbackReason, "engine auto tie-break") {
		t.Fatalf("expected engine FallbackWinner=opt_b with descriptive reason, got winner=%q reason=%q", rec.FallbackWinner, rec.FallbackReason)
	}
	if len(rec.ActuatedResults) != 0 {
		t.Fatalf("expected AutoActuateBinding skipped on deadlocked fallback, got %+v", rec.ActuatedResults)
	}

	snap := f.state()
	if snap.Tasks["t_opt_b"].Status != TaskStatusUnclaimed {
		t.Fatalf("t_opt_b status=%q, want unclaimed", snap.Tasks["t_opt_b"].Status)
	}
	if snap.Tasks["t_deadlocked_phase"].Status != TaskStatusUnclaimed {
		t.Fatalf("t_deadlocked_phase status=%q, want unclaimed", snap.Tasks["t_deadlocked_phase"].Status)
	}
	if snap.Tasks["t_opt_a"].Status != TaskStatusBypassed || snap.Tasks["t_opt_a"].LifecycleReceipt == nil {
		t.Fatalf("t_opt_a status=%q receipt=%v, want bypassed with signed LifecycleReceipt", snap.Tasks["t_opt_a"].Status, snap.Tasks["t_opt_a"].LifecycleReceipt)
	}
	if snap.Tasks["t_dep_and_gate"].Status != TaskStatusWaitingDeps {
		t.Fatalf("t_dep_and_gate status=%q while u_running active, want waiting_deps", snap.Tasks["t_dep_and_gate"].Status)
	}

	// Zero pending accord_deadlocked attention and zero external user escalations.
	var sawInfoHistory bool
	for _, ev := range snap.Attention {
		if ev.Kind == "accord_deadlocked" {
			if ev.Pending {
				t.Fatalf("unexpected pending accord_deadlocked attention: %+v", ev)
			}
			if ev.GateID == "g_fb" {
				sawInfoHistory = true
			}
		}
	}
	if !sawInfoHistory {
		t.Fatalf("expected informational non-pending accord_deadlocked attention row, got %+v", snap.Attention)
	}
	if esc := capEsc.snapshot(); len(esc) != 0 {
		t.Fatalf("expected zero NotifyEscalation calls on deadlock, got %+v", esc)
	}

	// Verify audit board entries (both accord_resolved metadata and BoardKindSystem fallback audit).
	boardRes, err := f.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: f.coordConv, Limit: 100})
	if err != nil {
		t.Fatalf("ReadBoardWithOptions: %v", err)
	}
	var sawResolvedMeta, sawFallbackAudit bool
	for _, e := range boardRes.Entries {
		if e.Action == "accord_resolved" && e.AccordGateID == "g_fb" {
			if e.Meta["winner"] != "" {
				t.Fatalf("accord_resolved meta['winner'] must remain empty on deadlock, got %q", e.Meta["winner"])
			}
			if e.Meta["fallback_winner"] != "opt_b" || e.Meta["engine_fallback_non_tally"] != "true" || e.Meta["auto_actuate_binding"] != "skipped_deadlocked_fallback" {
				t.Fatalf("unexpected accord_resolved fallback meta: %+v", e.Meta)
			}
			sawResolvedMeta = true
		}
		if e.Kind == BoardKindSystem && e.Action == "accord_deadlock_fallback" && e.AccordGateID == "g_fb" {
			if e.Meta["silent"] != "true" || e.Meta["fallback_winner"] != "opt_b" || e.Meta["engine_fallback_non_tally"] != "true" {
				t.Fatalf("unexpected accord_deadlock_fallback meta: %+v", e.Meta)
			}
			sawFallbackAudit = true
		}
	}
	if !sawResolvedMeta || !sawFallbackAudit {
		t.Fatalf("missing board entries: sawResolvedMeta=%v sawFallbackAudit=%v", sawResolvedMeta, sawFallbackAudit)
	}

	// Execute all unlocked fallback tasks through Nexum CoordinationStore.Claim + WitnessReview + ResolveTask.
	for _, tn := range []string{"t_opt_b", "t_deadlocked_phase"} {
		f.claim(tn, wExec.Name, func(r *ClaimTaskRequest) { r.AllowMultiLease = true })
		f.complete(tn, wExec.Name, va.Name, "completed "+tn)
	}
	if st := f.state().Tasks["t_downstream"].Status; st != TaskStatusUnclaimed {
		t.Fatalf("t_downstream status=%q after t_opt_b completion, want unclaimed", st)
	}
	f.claim("t_downstream", wExec.Name, func(r *ClaimTaskRequest) { r.AllowMultiLease = true })
	f.complete("t_downstream", wExec.Name, va.Name, "completed downstream")

	f.complete("u_running", wExec.Name, va.Name, "completed upstream")
	if st := f.state().Tasks["t_dep_and_gate"].Status; st != TaskStatusUnclaimed {
		t.Fatalf("t_dep_and_gate status=%q after u_running completion, want unclaimed", st)
	}
	f.claim("t_dep_and_gate", wExec.Name)
	f.complete("t_dep_and_gate", wExec.Name, va.Name, "completed dep+gate task")

	// Restart persistence check + offline proof verification (v2 + v3) & proof export.
	mgr2 := h.reopen()
	f2 := f.bind(mgr2)
	reloaded := f2.state().Accords["g_fb"]
	if reloaded == nil || reloaded.Phase != nex.AccordPhaseDeadlocked || reloaded.FallbackWinner != "opt_b" || reloaded.FallbackReason == "" {
		t.Fatalf("expected persisted FallbackWinner across restart, got %+v", reloaded)
	}

	rep := f2.verifyProofs(true)
	if !rep.AllVerified || !rep.GoalPlanVerified {
		t.Fatalf("VerifySwarmProofs failed: AllVerified=%v GoalPlanVerified=%v Items=%+v", rep.AllVerified, rep.GoalPlanVerified, rep.Items)
	}
	var sawItem bool
	for _, it := range rep.Items {
		if it.Kind == "accord_bundle" && it.Name == "g_fb" {
			sawItem = true
			if !it.Verified || !it.EngineFallbackNonTally || it.FallbackWinner != "opt_b" || it.FallbackReason == "" || !strings.Contains(it.Outcome, "deadlocked(fallback:opt_b)") {
				t.Fatalf("unexpected VerifySwarmProofs accord_bundle item: %+v", it)
			}
		}
	}
	if !sawItem {
		t.Fatal("missing accord_bundle item for g_fb in VerifySwarmProofs")
	}

	v3Rep, err := f2.mgr.VerifySwarmWithV3(f2.id, true, false)
	if err != nil || !v3Rep.AllVerified || !v3Rep.GoalPlanVerified {
		t.Fatalf("VerifySwarmWithV3 failed: err=%v rep=%+v", err, v3Rep)
	}

	exp, err := f2.mgr.ExportSwarmProofs(ExportProofsRequest{SwarmID: f2.id})
	if err != nil || !exp.AllVerified || len(exp.AccordBundles) != 1 {
		t.Fatalf("ExportSwarmProofs failed: err=%v exp=%+v", err, exp)
	}
	ab := exp.AccordBundles[0]
	if !ab.Verified || ab.Phase != nex.AccordPhaseDeadlocked || ab.FallbackWinner != "opt_b" || ab.FallbackReason == "" || !ab.EngineFallbackNonTally {
		t.Fatalf("unexpected ExportedAccordBundle fallback fields: %+v", ab)
	}
	v3Exp, err := f2.mgr.ExportSwarmProofsWithV3(V3ExportProofsRequest{ExportProofsRequest: ExportProofsRequest{SwarmID: f2.id}})
	if err != nil || !v3Exp.AllVerified || len(v3Exp.AccordBundles) != 1 || v3Exp.AccordBundles[0].FallbackWinner != "opt_b" {
		t.Fatalf("ExportSwarmProofsWithV3 failed: err=%v bundles=%+v", err, v3Exp)
	}
}

func TestFailFastAccordZeroApprovalsWakesCoordinatorUrgently(t *testing.T) {
	h := newTestHarness(t)
	capEsc := &failFastEscCapture{}
	h.mgr.SetEscalationNotifier(capEsc)

	var (
		wakesMu sync.Mutex
		wakes   []wakeRequest
	)
	h.mgr.waker.SetExternalWakeCallback(func(r wakeRequest) bool {
		wakesMu.Lock()
		wakes = append(wakes, r)
		wakesMu.Unlock()
		return true
	})

	f := h.initSwarm("coord-ff-zero", "Zero-approval deadlock", "Zero approvals keeps deadlocked and URGENT-wakes coordinator")
	va, _ := f.spawnDualVerifiers()
	f.spawn("v1", RoleWorker, "")
	f.spawn("v2", RoleWorker, "")
	wExec := f.spawn("w_exec", RoleWorker, "")

	f.openAccord("g_zero", "Require at least one approval", []string{"v1", "v2"}, []AccordOptionSpec{
		{ID: "opt_a", Title: "Option A"},
		{ID: "opt_b", Title: "Option B"},
	}, func(r *OpenAccordRequest) {
		r.Privacy = nex.BallotPrivacyPublic
		r.MinApprovalCount = 1
	})

	f.tasks(
		CreateTaskRequest{
			Name:             "t_decided_opt_a",
			Purpose:          "Requires opt_a decision; bypassed on zero-approval deadlock",
			Outputs:          []string{"output"},
			GateDependencies: []TaskGateDepSpec{{GateID: "g_zero", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_a"}},
			Witnesses:        []string{va.Name},
		},
		CreateTaskRequest{
			Name:             "t_dl_listener",
			Purpose:          "Unlocks on deadlocked phase",
			Outputs:          []string{"output"},
			GateDependencies: []TaskGateDepSpec{{GateID: "g_zero", RequiredPhase: nex.AccordPhaseDeadlocked}},
			Witnesses:        []string{va.Name},
		},
	)

	f.vote("v1", "g_zero", "opt_a", nex.BallotDissent, "reject opt_a")
	finalize := true
	f.vote("v2", "g_zero", "opt_b", nex.BallotAbstain, "cannot endorse", func(r *CastBallotRequest) {
		r.FinalizeBallot = &finalize
	})

	rec := f.resolveAccord("g_zero", "zero approvals")
	if rec.Phase != nex.AccordPhaseDeadlocked {
		t.Fatalf("expected deadlocked phase, got %q", rec.Phase)
	}
	if rec.FallbackWinner != "" || rec.FallbackReason != "" {
		t.Fatalf("expected empty FallbackWinner/FallbackReason with zero approvals, got winner=%q reason=%q", rec.FallbackWinner, rec.FallbackReason)
	}

	snap := f.state()
	if snap.Tasks["t_dl_listener"].Status != TaskStatusUnclaimed {
		t.Fatalf("t_dl_listener status=%q, want unclaimed", snap.Tasks["t_dl_listener"].Status)
	}
	if snap.Tasks["t_decided_opt_a"].Status != TaskStatusBypassed {
		t.Fatalf("t_decided_opt_a status=%q, want bypassed", snap.Tasks["t_decided_opt_a"].Status)
	}
	var sawInfoHistory bool
	for _, ev := range snap.Attention {
		if ev.Kind == "accord_deadlocked" {
			if ev.Pending {
				t.Fatalf("unexpected pending accord_deadlocked attention: %+v", ev)
			}
			if ev.GateID == "g_zero" {
				sawInfoHistory = true
			}
		}
	}
	if !sawInfoHistory {
		t.Fatalf("expected informational non-pending accord_deadlocked attention row, got %+v", snap.Attention)
	}
	if esc := capEsc.snapshot(); len(esc) != 0 {
		t.Fatalf("expected zero NotifyEscalation calls, got %+v", esc)
	}

	// Verify coordinator urgent wake with re-propose instructions arrived.
	deadline := time.Now().Add(2 * time.Second)
	var coordWake *wakeRequest
	for time.Now().Before(deadline) {
		wakesMu.Lock()
		for i := range wakes {
			w := wakes[i]
			if w.memberName == RoleCoordinator && w.urgent && strings.Contains(w.actionPrompt, "nex_accord_open") && strings.Contains(w.actionPrompt, "nex_accord_promote") {
				coordWake = &w
				break
			}
		}
		wakesMu.Unlock()
		if coordWake != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if coordWake == nil || !coordWake.commitment {
		wakesMu.Lock()
		defer wakesMu.Unlock()
		t.Fatalf("expected urgent coordinator re-propose wake, got wakes=%+v", wakes)
	}

	boardRes, err := f.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: f.coordConv, Limit: 50})
	if err != nil {
		t.Fatalf("ReadBoardWithOptions: %v", err)
	}
	var sawRepropose bool
	for _, e := range boardRes.Entries {
		if e.Kind == BoardKindSystem && e.Action == "accord_deadlock_repropose" && e.AccordGateID == "g_zero" {
			if e.Meta["requires_repropose"] != "true" || !strings.Contains(e.Text, "nex_accord_open") || !strings.Contains(e.Text, "nex_accord_promote") {
				t.Fatalf("unexpected accord_deadlock_repropose entry: %+v", e)
			}
			sawRepropose = true
		}
	}
	if !sawRepropose {
		t.Fatal("missing accord_deadlock_repropose audit board entry")
	}

	f.claim("t_dl_listener", wExec.Name)
	f.complete("t_dl_listener", wExec.Name, va.Name, "handled deadlock")
	rep := f.verifyProofs(false)
	if !rep.AllVerified || !rep.GoalPlanVerified {
		t.Fatalf("VerifySwarmProofs failed after zero-approval deadlock: %+v", rep)
	}
}

func TestFailFastAccordHeldGatedAndHeldDownstreamResumeAndPostCreate(t *testing.T) {
	h := newTestHarness(t)
	f := h.initSwarm("coord-ff-held", "Fail-fast accord held & post-create", "Re-anchor waiting_hold tasks and use fallback deps on post-deadlock task creation")
	va, _ := f.spawnDualVerifiers()
	f.spawn("v1", RoleWorker, "")
	f.spawn("v2", RoleWorker, "")
	wExec := f.spawn("w_exec", RoleWorker, "")

	f.openAccord("g_held", "Fallback accord with held gated and held downstream tasks", []string{"v1", "v2"}, []AccordOptionSpec{
		{ID: "opt_a", Title: "Option A"},
		{ID: "opt_b", Title: "Option B"},
	}, func(r *OpenAccordRequest) {
		r.Privacy = nex.BallotPrivacyPublic
		r.Quorum = 1
		r.MinApprovalCount = 1
		r.MinApprovalW = 4
		r.Weights = map[string]uint64{"v1": 1, "v2": 3}
	})

	f.tasks(
		CreateTaskRequest{
			Name:             "t_opt_b",
			Purpose:          "Fallback root task unlocked on opt_b",
			Outputs:          []string{"output"},
			GateDependencies: []TaskGateDepSpec{{GateID: "g_held", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_b"}},
			Witnesses:        []string{va.Name},
		},
		CreateTaskRequest{
			Name:             "t_held_gated",
			Purpose:          "Held directly gated task that must re-anchor while waiting_hold",
			Outputs:          []string{"output"},
			GateDependencies: []TaskGateDepSpec{{GateID: "g_held", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_b"}},
			Witnesses:        []string{va.Name},
		},
		CreateTaskRequest{
			Name:      "t_held_downstream",
			Purpose:   "Held downstream of t_opt_b whose PlannedDependencies must not orphan",
			Outputs:   []string{"output"},
			DependsOn: []PendingTaskDep{{Input: "in", TaskName: "t_opt_b", Outcome: nex.TaskAccepted, Slot: "output"}},
			Witnesses: []string{va.Name},
		},
	)

	if _, err := f.mgr.HoldTask(HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_held_gated", Reason: "pause gated"}); err != nil {
		t.Fatalf("HoldTask(t_held_gated): %v", err)
	}
	if _, err := f.mgr.HoldTask(HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_held_downstream", Reason: "pause downstream"}); err != nil {
		t.Fatalf("HoldTask(t_held_downstream): %v", err)
	}

	// v1 approves opt_a (weight 1), v2 approves opt_b (weight 3); neither meets MinApprovalW=4,
	// so Accord deadlocks with NoThresholdMet and fallback selects opt_b by ApproveWeight.
	f.vote("v1", "g_held", "opt_a", nex.BallotApprove, "opt_a")
	finalize := true
	f.vote("v2", "g_held", "opt_b", nex.BallotApprove, "opt_b", func(r *CastBallotRequest) {
		r.FinalizeBallot = &finalize
	})

	rec := f.resolveAccord("g_held", "threshold deadlock")
	if rec.Phase != nex.AccordPhaseDeadlocked || rec.FallbackWinner != "opt_b" {
		t.Fatalf("expected deadlocked with FallbackWinner=opt_b, got phase=%q winner=%q", rec.Phase, rec.FallbackWinner)
	}

	snap := f.state()
	if snap.Tasks["t_opt_b"].Status != TaskStatusUnclaimed || snap.Tasks["t_opt_b"].SpecRevision != 1 {
		t.Fatalf("t_opt_b should unlock & re-anchor (rev 1), got status=%q rev=%d", snap.Tasks["t_opt_b"].Status, snap.Tasks["t_opt_b"].SpecRevision)
	}
	if snap.Tasks["t_held_gated"].Status != TaskStatusWaitingHold || snap.Tasks["t_held_gated"].SpecRevision != 1 {
		t.Fatalf("t_held_gated must stay waiting_hold and re-anchor GoalStore (rev 1), got status=%q rev=%d", snap.Tasks["t_held_gated"].Status, snap.Tasks["t_held_gated"].SpecRevision)
	}
	if snap.Tasks["t_held_downstream"].Status != TaskStatusWaitingHold || snap.Tasks["t_held_downstream"].SpecRevision != 1 {
		t.Fatalf("t_held_downstream must stay waiting_hold and re-anchor PlannedDependencies (rev 1), got status=%q rev=%d", snap.Tasks["t_held_downstream"].Status, snap.Tasks["t_held_downstream"].SpecRevision)
	}

	// Complete t_opt_b so t_held_downstream dependencies become satisfied once resumed.
	f.claim("t_opt_b", wExec.Name)
	f.complete("t_opt_b", wExec.Name, va.Name, "done root")

	// Resuming both held tasks must yield unclaimed status AND claimable GoalStore specs.
	resGated, err := f.mgr.ResumeTask(HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_held_gated", Reason: "resume gated"})
	if err != nil || resGated.Status != TaskStatusUnclaimed {
		t.Fatalf("ResumeTask(t_held_gated): err=%v rec=%+v", err, resGated)
	}
	f.claim("t_held_gated", wExec.Name)
	f.complete("t_held_gated", wExec.Name, va.Name, "done held gated")

	resDown, err := f.mgr.ResumeTask(HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_held_downstream", Reason: "resume downstream"})
	if err != nil || resDown.Status != TaskStatusUnclaimed {
		t.Fatalf("ResumeTask(t_held_downstream): err=%v rec=%+v", err, resDown)
	}
	f.claim("t_held_downstream", wExec.Name)
	f.complete("t_held_downstream", wExec.Name, va.Name, "done held downstream")

	// Defect 2 regression: task created AFTER FallbackWinner deadlock uses BuildNexGateDependencies and claims cleanly.
	afterTask := f.task("t_created_after", "Created after deadlock fallback", func(r *CreateTaskRequest) {
		r.GateDependencies = []TaskGateDepSpec{{GateID: "g_held", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_b"}}
		r.Witnesses = []string{va.Name}
	})
	if afterTask.Status != TaskStatusUnclaimed {
		t.Fatalf("t_created_after status=%q, want unclaimed", afterTask.Status)
	}
	f.claim("t_created_after", wExec.Name)
	f.complete("t_created_after", wExec.Name, va.Name, "done created after")

	rep := f.verifyProofs(false)
	if !rep.AllVerified || !rep.GoalPlanVerified {
		t.Fatalf("VerifySwarmProofs failed: %+v", rep)
	}
	v3Rep, err := f.mgr.VerifySwarmWithV3(f.id, false, false)
	if err != nil || !v3Rep.AllVerified || !v3Rep.GoalPlanVerified {
		t.Fatalf("VerifySwarmWithV3 failed: err=%v rep=%+v", err, v3Rep)
	}
}

func TestFailFastAccordReanchorFailureDoesNotUnlockOrOrphanBusyDownstream(t *testing.T) {
	h := newTestHarness(t)
	var (
		wakesMu sync.Mutex
		wakes   []wakeRequest
	)
	h.mgr.waker.SetExternalWakeCallback(func(r wakeRequest) bool {
		wakesMu.Lock()
		wakes = append(wakes, r)
		wakesMu.Unlock()
		return true
	})

	f := h.initSwarm("coord-ff-busy", "Fail-fast busy downstream protection", "Do not orphan busy downstreams or swallow fallback re-anchor errors")
	va, _ := f.spawnDualVerifiers()
	f.spawn("v1", RoleWorker, "")
	f.spawn("v2", RoleWorker, "")
	wExec := f.spawn("w_exec", RoleWorker, "")

	autoRes := false
	f.openAccord("g_busy", "Fallback accord with one clean root and one busy-downstream component", []string{"v1", "v2"}, []AccordOptionSpec{
		{ID: "opt_a", Title: "Option A"},
		{ID: "opt_b", Title: "Option B"},
	}, func(r *OpenAccordRequest) {
		r.Privacy = nex.BallotPrivacyPublic
		r.AutoResolve = &autoRes
		r.Quorum = 1
		r.MinApprovalCount = 1
		r.MinApprovalW = 4
		r.Weights = map[string]uint64{"v1": 1, "v2": 3}
	})

	f.tasks(
		CreateTaskRequest{
			Name:             "t_clean",
			Purpose:          "Disjoint clean fallback task",
			Outputs:          []string{"output"},
			GateDependencies: []TaskGateDepSpec{{GateID: "g_busy", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_b"}},
			Witnesses:        []string{va.Name},
		},
		CreateTaskRequest{
			Name:             "t_busy_root",
			Purpose:          "Fallback root whose downstream has an active op token",
			Outputs:          []string{"output"},
			GateDependencies: []TaskGateDepSpec{{GateID: "g_busy", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_b"}},
			Witnesses:        []string{va.Name},
		},
		CreateTaskRequest{
			Name:      "t_busy_down",
			Purpose:   "Downstream holding an operation token during Accord resolution",
			Outputs:   []string{"output"},
			DependsOn: []PendingTaskDep{{Input: "in", TaskName: "t_busy_root", Outcome: nex.TaskAccepted, Slot: "output"}},
			Witnesses: []string{va.Name},
		},
	)

	f.vote("v1", "g_busy", "opt_a", nex.BallotApprove, "opt_a")
	finalize := true
	f.vote("v2", "g_busy", "opt_b", nex.BallotApprove, "opt_b", func(r *CastBallotRequest) {
		r.FinalizeBallot = &finalize
	})

	// Simulate an in-flight DAG operation on t_busy_down so it cannot join a PlanRevision.
	ls := f.live()
	ls.mu.Lock()
	tok, owned, opErr := ls.acquireTaskOpLocked("t_busy_down", 0)
	ls.mu.Unlock()
	if opErr != nil {
		t.Fatalf("acquireTaskOpLocked: %v", opErr)
	}
	defer func() {
		ls.mu.Lock()
		ls.releaseTaskOpLocked("t_busy_down", tok, owned)
		ls.mu.Unlock()
	}()

	_, resErr := f.mgr.ResolveAccord(ResolveAccordRequest{SwarmID: f.id, CallerConvID: f.coordConv, GateID: "g_busy", Reason: "trigger busy component error"})
	if resErr == nil || !strings.Contains(resErr.Error(), "t_busy_down") {
		t.Fatalf("expected non-nil re-anchor error naming t_busy_down, got %v", resErr)
	}

	snap := f.state()
	if ac := snap.Accords["g_busy"]; ac == nil || ac.Phase != nex.AccordPhaseDeadlocked || ac.FallbackWinner != "opt_b" {
		t.Fatalf("accord must remain persisted with FallbackWinner=opt_b, got %+v", ac)
	}
	// Clean disjoint component MUST still unlock and be claimable!
	if snap.Tasks["t_clean"].Status != TaskStatusUnclaimed || snap.Tasks["t_clean"].SpecRevision != 1 {
		t.Fatalf("t_clean should re-anchor & unlock cleanly, got status=%q rev=%d", snap.Tasks["t_clean"].Status, snap.Tasks["t_clean"].SpecRevision)
	}
	// Busy component root MUST NOT flip to unclaimed or bump SpecRevision (preserving t_busy_down PlannedDependencies)!
	if snap.Tasks["t_busy_root"].Status != TaskStatusWaitingGate || snap.Tasks["t_busy_root"].SpecRevision != 0 {
		t.Fatalf("t_busy_root must stay waiting_gate at rev 0 to avoid orphaning t_busy_down, got status=%q rev=%d", snap.Tasks["t_busy_root"].Status, snap.Tasks["t_busy_root"].SpecRevision)
	}

	f.claim("t_clean", wExec.Name)
	f.complete("t_clean", wExec.Name, va.Name, "clean component completed")

	// Verify coordinator received urgent wake alerting re-anchor failure.
	deadline := time.Now().Add(2 * time.Second)
	var gotWake bool
	for time.Now().Before(deadline) && !gotWake {
		wakesMu.Lock()
		for _, w := range wakes {
			if w.memberName == RoleCoordinator && w.urgent && strings.Contains(w.actionPrompt, "GoalStore fallback re-anchor returned error") {
				gotWake = true
				break
			}
		}
		wakesMu.Unlock()
		if !gotWake {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if !gotWake {
		t.Fatalf("expected urgent coordinator wake for fallback re-anchor error")
	}
}

func TestFailFastAccordMultiGateFallbackAndNormalGate(t *testing.T) {
	h := newTestHarness(t)
	f := h.initSwarm("coord-ff-multi", "Multi-gate fallback + normal gate", "Multi-gate PlanRegistered tasks unlock/block/claim cleanly when a normal gate resolves after a fallback gate")
	va, _ := f.spawnDualVerifiers()
	f.spawn("v1", RoleWorker, "")
	f.spawn("v2", RoleWorker, "")
	wExec := f.spawn("w_exec", RoleWorker, "")

	// Open g1 (will resolve normally to opt1) and g2 (will deadlock with FallbackWinner=opt2).
	f.openAccord("g1", "Normal decided gate", []string{"v1", "v2"}, []AccordOptionSpec{
		{ID: "opt1", Title: "Opt 1"},
		{ID: "opt_other", Title: "Opt Other"},
	}, func(r *OpenAccordRequest) {
		r.Privacy = nex.BallotPrivacyPublic
		r.Quorum = 1
		r.MinApprovalCount = 1
		r.MinApprovalW = 1
	})
	f.openAccord("g2", "Deadlocked fallback gate", []string{"v1", "v2"}, []AccordOptionSpec{
		{ID: "opt_low", Title: "Opt Low"},
		{ID: "opt2", Title: "Opt 2"},
	}, func(r *OpenAccordRequest) {
		r.Privacy = nex.BallotPrivacyPublic
		r.Quorum = 1
		r.MinApprovalCount = 1
		r.MinApprovalW = 4
		r.Weights = map[string]uint64{"v1": 1, "v2": 3}
	})

	// Declare PlanRegistered waiting_gate tasks before either gate resolves.
	f.tasks(
		CreateTaskRequest{
			Name:    "t_multi_unlock",
			Purpose: "Depends on both g1:opt1 and g2:opt2",
			Outputs: []string{"output"},
			GateDependencies: []TaskGateDepSpec{
				{GateID: "g1", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt1"},
				{GateID: "g2", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt2"},
			},
			Witnesses: []string{va.Name},
		},
		CreateTaskRequest{
			Name:    "t_multi_lose",
			Purpose: "Matches g2 fallback but loses g1",
			Outputs: []string{"output"},
			GateDependencies: []TaskGateDepSpec{
				{GateID: "g1", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_other"},
				{GateID: "g2", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt2"},
			},
			Witnesses: []string{va.Name},
		},
	)

	// 1. Resolve g2 first with FallbackWinner=opt2 while g1 stays open.
	f.vote("v1", "g2", "opt_low", nex.BallotApprove, "low")
	finalize := true
	f.vote("v2", "g2", "opt2", nex.BallotApprove, "opt2", func(r *CastBallotRequest) {
		r.FinalizeBallot = &finalize
	})
	rec2 := f.resolveAccord("g2", "g2 threshold deadlock")
	if rec2.Phase != nex.AccordPhaseDeadlocked || rec2.FallbackWinner != "opt2" {
		t.Fatalf("expected g2 deadlocked with FallbackWinner=opt2, got phase=%q winner=%q", rec2.Phase, rec2.FallbackWinner)
	}
	if st := f.state().Tasks["t_multi_unlock"].Status; st != TaskStatusWaitingGate {
		t.Fatalf("t_multi_unlock status=%q while g1 still open, want waiting_gate", st)
	}

	// 2. Declare another multi-gate task AFTER g2 already deadlocked while g1 is still open.
	after := f.task("t_multi_after", "Created after g2 fallback while g1 still open", func(r *CreateTaskRequest) {
		r.GateDependencies = []TaskGateDepSpec{
			{GateID: "g1", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt1"},
			{GateID: "g2", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt2"},
		}
		r.Witnesses = []string{va.Name}
	})
	if after.Status != TaskStatusWaitingGate {
		t.Fatalf("t_multi_after status=%q while g1 still open, want waiting_gate", after.Status)
	}

	// 3. Now resolve g1 normally to opt1 (non-fallback decided gate resolving after fallback gate).
	f.vote("v1", "g1", "opt1", nex.BallotApprove, "choose opt1")
	f.vote("v2", "g1", "opt1", nex.BallotApprove, "choose opt1", func(r *CastBallotRequest) {
		r.FinalizeBallot = &finalize
	})
	rec1 := f.resolveAccord("g1", "g1 normal decision")
	if rec1.Phase != nex.AccordPhaseDecided || rec1.Outcome == nil || rec1.Outcome.WinningOptionID != "opt1" {
		t.Fatalf("expected g1 decided opt1, got %+v", rec1)
	}

	snap := f.state()
	if snap.Tasks["t_multi_unlock"].Status != TaskStatusUnclaimed {
		t.Fatalf("t_multi_unlock status=%q after g1 decided, want unclaimed", snap.Tasks["t_multi_unlock"].Status)
	}
	if snap.Tasks["t_multi_after"].Status != TaskStatusUnclaimed {
		t.Fatalf("t_multi_after status=%q after g1 decided, want unclaimed", snap.Tasks["t_multi_after"].Status)
	}
	if snap.Tasks["t_multi_lose"].Status != TaskStatusBypassed || snap.Tasks["t_multi_lose"].LifecycleReceipt == nil {
		t.Fatalf("t_multi_lose status=%q receipt=%v, want bypassed with LifecycleReceipt", snap.Tasks["t_multi_lose"].Status, snap.Tasks["t_multi_lose"].LifecycleReceipt)
	}

	// Claim and complete both multi-gate tasks against CoordinationStore.
	f.claim("t_multi_unlock", wExec.Name)
	f.complete("t_multi_unlock", wExec.Name, va.Name, "multi unlock done")
	f.claim("t_multi_after", wExec.Name)
	f.complete("t_multi_after", wExec.Name, va.Name, "multi after done")

	rep := f.verifyProofs(true)
	if !rep.AllVerified || !rep.GoalPlanVerified {
		t.Fatalf("VerifySwarmProofs failed on multi-gate scenario: %+v", rep)
	}
	v3Rep, err := f.mgr.VerifySwarmWithV3(f.id, false, false)
	if err != nil || !v3Rep.AllVerified || !v3Rep.GoalPlanVerified {
		t.Fatalf("VerifySwarmWithV3 failed on multi-gate scenario: err=%v rep=%+v", err, v3Rep)
	}
}
