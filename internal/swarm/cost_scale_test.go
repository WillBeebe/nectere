package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

func TestCostOptimalRoutingAndAutoEscalationLadder(t *testing.T) {
	dir := t.TempDir()
	fakeLS := newFakeSwarmLS()
	mgr, err := NewManager(fakeLS, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)
	mgr.watchdog.mu.Lock()
	mgr.watchdog.lastPeriodicAt = time.Now()
	mgr.watchdog.periodicInterval = time.Hour // prevent periodic AutoDispatch from racing explicit ClaimTask(s0_triv)
	mgr.watchdog.mu.Unlock()

	autoDispatch := true
	// Omit AutoEscalate (nil): must default to true whenever AutoSettle is true!
	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:                  "Cost Ladder & Auto-Escalate Swarm",
		GoalPurpose:            "Verify cheapest-capable routing and auto escalation up to neon-xhigh",
		CoordinatorConvID:      "conv-cost-coord",
		AutoSettle:             true,
		AutoDispatch:           &autoDispatch,
		MaxAutoRework:          3,
		DefaultWitnessStrategy: "cross_family",
		DefaultWitnessCount:    2,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID
	if !snap.AutoEscalate || len(snap.EscalationLadder) != 4 || snap.EscalationLadder[0] != "flash-lite" || snap.EscalationLadder[1] != "flash-next" || snap.EscalationLadder[2] != "hydrogen-high" || snap.EscalationLadder[3] != "neon-xhigh" {
		t.Fatalf("expected auto_settle=true to default auto_escalate=true with default ladder: auto=%v ladder=%v", snap.AutoEscalate, snap.EscalationLadder)
	}
	// Verify explicit auto_escalate=false opts out cleanly even when auto_settle=true.
	optOut := false
	optOutSnap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:             "Opt-Out Escalation Swarm",
		GoalPurpose:       "Verify explicit auto_escalate=false disables escalation",
		CoordinatorConvID: "conv-optout-coord",
		AutoSettle:        true,
		AutoEscalate:      &optOut,
	})
	if err != nil {
		t.Fatal(err)
	}
	if optOutSnap.AutoEscalate {
		t.Fatalf("expected explicit auto_escalate=false to remain false, got true")
	}

	// Verify shorthand string depends_on JSON unmarshaling alongside full object syntax.
	var deps []PendingTaskDep
	if err := json.Unmarshal([]byte(`["t_triv", {"task_name": "t_std", "outcome": "accepted"}]`), &deps); err != nil {
		t.Fatalf("shorthand PendingTaskDep unmarshal failed: %v", err)
	}
	if len(deps) != 2 || deps[0].TaskName != "t_triv" || deps[1].TaskName != "t_std" {
		t.Fatalf("unexpected unmarshaled deps: %+v", deps)
	}

	// Spawn 2 dual-family verifiers + 4 cost-tiered workers (unprefixed!) so routing is driven purely by CostTier.
	_, err = mgr.SpawnMembersMixed(context.Background(), SpawnMembersMixedRequest{
		SwarmID:      sid,
		CallerConvID: "conv-cost-coord",
		Members: []SpawnMemberRequest{
			{Name: "vo-1", Role: RoleVerifier, Model: "opus-low", Brief: "Anthropic reviewer", StartParked: true},
			{Name: "vg-1", Role: RoleVerifier, Model: "hydrogen-low", Brief: "Google reviewer", StartParked: true},
			{Name: "w-lite", Role: RoleWorker, Model: "flash-lite", Brief: "Trivial worker", StartParked: true},
			{Name: "w-next", Role: RoleWorker, Model: "hydrogen-medium", Brief: "Standard worker", StartParked: true},
			{Name: "w-hydro", Role: RoleWorker, Model: "hydrogen-high", Brief: "Complex worker", StartParked: true},
			{Name: "w-crit", Role: RoleWorker, Model: "neon-xhigh", Brief: "Critical worker", StartParked: true},
		},
	})
	if err != nil {
		t.Fatalf("SpawnMembersMixed: %v", err)
	}

	// Create 4-stage DAG with cost tiers trivial -> standard -> complex -> critical.
	_, err = mgr.CreateTasksBatch(sid, "conv-cost-coord", []CreateTaskRequest{
		{Name: "s0_triv", Purpose: "Trivial step", CostTier: "trivial", DissentPolicy: "block"},
		{Name: "s1_std", Purpose: "Standard step", CostTier: "standard", DependsOn: []PendingTaskDep{{TaskName: "s0_triv"}}, DissentPolicy: "block"},
		{Name: "s2_cplx", Purpose: "Complex step", CostTier: "complex", DependsOn: []PendingTaskDep{{TaskName: "s1_std"}}, DissentPolicy: "block"},
		{Name: "s3_crit", Purpose: "Critical step", CostTier: "critical", DependsOn: []PendingTaskDep{{TaskName: "s2_cplx"}}, DissentPolicy: "block"},
	})
	if err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	// Claim s0_triv on w-lite, report, and submit a blocking dissent -> verify auto-escalation flash-lite -> hydrogen-medium!
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: "conv-cost-coord", TaskName: "s0_triv", Assignee: "w-lite"}); err != nil {
		t.Fatalf("ClaimTask s0_triv: %v", err)
	}
	curSnap, _ := mgr.GetSwarm(sid)
	wLiteConv := curSnap.Members["w-lite"].ConversationID
	voConv := curSnap.Members["vo-1"].ConversationID
	vgConv := curSnap.Members["vg-1"].ConversationID

	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: wLiteConv, TaskName: "s0_triv", Content: "gen1 buggy output", Summary: "gen1"}); err != nil {
		t.Fatalf("ReportWork gen1: %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: voConv, TaskName: "s0_triv", Dissent: true, Assessment: "BUG: wrong formula"}); err != nil {
		t.Fatalf("vo dissent: %v", err)
	}
	rev2, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: vgConv, TaskName: "s0_triv", Dissent: false, Assessment: "looks ok"})
	if err != nil {
		t.Fatalf("vg review: %v", err)
	}
	if rev2.Status != TaskStatusActive || rev2.Generation != 2 {
		t.Fatalf("expected auto-rework gen=2 after blocking dissent, got status=%s gen=%d", rev2.Status, rev2.Generation)
	}
	curSnap, _ = mgr.GetSwarm(sid)
	if curSnap.Members["w-lite"].ModelRequested != "flash-next" || curSnap.Members["w-lite"].ModelLabel != "Gemini Flash Next" {
		t.Fatalf("expected w-lite auto-escalated to flash-next, got req=%q enum=%q label=%q",
			curSnap.Members["w-lite"].ModelRequested, curSnap.Members["w-lite"].ModelEnum, curSnap.Members["w-lite"].ModelLabel)
	}

	// Second dissent -> escalates hydrogen-medium -> hydrogen-high; third dissent -> hydrogen-high -> neon-xhigh!
	for _, step := range []struct {
		wantGen   uint64
		wantAlias string
	}{
		{3, "hydrogen-high"},
		{4, "neon-xhigh"},
	} {
		wantGen, wantAlias := step.wantGen, step.wantAlias
		if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: wLiteConv, TaskName: "s0_triv", Content: "attempt", Summary: "retry"}); err != nil {
			t.Fatalf("ReportWork before gen %d: %v", wantGen, err)
		}
		if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: voConv, TaskName: "s0_triv", Dissent: true, Assessment: "still needs fix"}); err != nil {
			t.Fatalf("vo dissent before gen %d: %v", wantGen, err)
		}
		r, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: vgConv, TaskName: "s0_triv", Dissent: false, Assessment: "ok"})
		if err != nil {
			t.Fatalf("vg review before gen %d: %v", wantGen, err)
		}
		if r.Generation != wantGen {
			t.Fatalf("expected gen=%d, got %d", wantGen, r.Generation)
		}
		curSnap, _ = mgr.GetSwarm(sid)
		if curSnap.Members["w-lite"].ModelRequested != wantAlias {
			t.Fatalf("expected w-lite escalated to %q at gen=%d, got %q", wantAlias, wantGen, curSnap.Members["w-lite"].ModelRequested)
		}
	}

	// Now approve s0_triv -> s1_std MUST auto-dispatch to cheapest qualifying idle worker w-next (standard), NOT w-hydro or w-crit!
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: wLiteConv, TaskName: "s0_triv", Content: "fixed on neon-xhigh", Summary: "fixed"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: voConv, TaskName: "s0_triv", Dissent: false, Assessment: "verified"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: vgConv, TaskName: "s0_triv", Dissent: false, Assessment: "verified"}); err != nil {
		t.Fatal(err)
	}
	curSnap, _ = mgr.GetSwarm(sid)
	if curSnap.Tasks["s1_std"].Status != TaskStatusActive || curSnap.Tasks["s1_std"].Assignee != "w-next" {
		t.Fatalf("expected s1_std (standard) auto-dispatched to w-next, got status=%s assignee=%q",
			curSnap.Tasks["s1_std"].Status, curSnap.Tasks["s1_std"].Assignee)
	}

	// Complete s1_std -> s2_cplx MUST auto-dispatch to w-hydro (complex, rank 3), NOT w-crit (rank 4)!
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: curSnap.Members["w-next"].ConversationID, TaskName: "s1_std", Content: "std ok", Summary: "ok"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: voConv, TaskName: "s1_std", Dissent: false, Assessment: "ok"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: vgConv, TaskName: "s1_std", Dissent: false, Assessment: "ok"}); err != nil {
		t.Fatal(err)
	}
	curSnap, _ = mgr.GetSwarm(sid)
	if curSnap.Tasks["s2_cplx"].Status != TaskStatusActive || curSnap.Tasks["s2_cplx"].Assignee != "w-hydro" {
		t.Fatalf("expected s2_cplx (complex) auto-dispatched to w-hydro, got status=%s assignee=%q",
			curSnap.Tasks["s2_cplx"].Status, curSnap.Tasks["s2_cplx"].Assignee)
	}

	// Complete s2_cplx -> s3_crit MUST auto-dispatch to w-crit (critical, rank 4 -> neon-xhigh)!
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: curSnap.Members["w-hydro"].ConversationID, TaskName: "s2_cplx", Content: "cplx ok", Summary: "ok"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: voConv, TaskName: "s2_cplx", Dissent: false, Assessment: "ok"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: vgConv, TaskName: "s2_cplx", Dissent: false, Assessment: "ok"}); err != nil {
		t.Fatal(err)
	}
	curSnap, _ = mgr.GetSwarm(sid)
	if curSnap.Tasks["s3_crit"].Status != TaskStatusActive || curSnap.Tasks["s3_crit"].Assignee != "w-crit" {
		t.Fatalf("expected s3_crit (critical) auto-dispatched to w-crit, got status=%s assignee=%q",
			curSnap.Tasks["s3_crit"].Status, curSnap.Tasks["s3_crit"].Assignee)
	}

	// Complete s3_crit -> coordinator MarkWait MUST refuse to park with SWARM COMPLETE!
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: curSnap.Members["w-crit"].ConversationID, TaskName: "s3_crit", Content: "neon-xhigh verified", Summary: "ok"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: voConv, TaskName: "s3_crit", Dissent: false, Assessment: "ok"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: vgConv, TaskName: "s3_crit", Dissent: false, Assessment: "ok"}); err != nil {
		t.Fatal(err)
	}
	wr, err := mgr.MarkWait(sid, "conv-cost-coord", WakeModeEvents)
	if err != nil {
		t.Fatal(err)
	}
	if wr.Parked || !strings.Contains(wr.Reason, "SWARM COMPLETE") {
		t.Fatalf("expected coordinator MarkWait to refuse parking once all tasks terminal, got parked=%v reason=%q", wr.Parked, wr.Reason)
	}
}

func TestCrossFamilyWitnessRotatingBalance(t *testing.T) {
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:                  "Rotating Cross-Family Balance",
		GoalPurpose:            "Ensure sequential tasks balance evenly across all verifiers without alphabetical starvation",
		CoordinatorConvID:      "conv-rot-coord",
		AutoSettle:             true,
		DefaultWitnessStrategy: "cross_family",
		DefaultWitnessCount:    2,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID
	_, err = mgr.SpawnMembersMixed(context.Background(), SpawnMembersMixedRequest{
		SwarmID:      sid,
		CallerConvID: "conv-rot-coord",
		Members: []SpawnMemberRequest{
			{Name: "vo-1", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
			{Name: "vo-2", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
			{Name: "vo-3", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
			{Name: "vo-4", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
			{Name: "vg-1", Role: RoleVerifier, Model: "hydrogen-low", Brief: "v", StartParked: true},
			{Name: "vg-2", Role: RoleVerifier, Model: "hydrogen-low", Brief: "v", StartParked: true},
			{Name: "vg-3", Role: RoleVerifier, Model: "hydrogen-low", Brief: "v", StartParked: true},
			{Name: "vg-4", Role: RoleVerifier, Model: "hydrogen-low", Brief: "v", StartParked: true},
			{Name: "w-1", Role: RoleWorker, Model: "hydrogen-medium", Brief: "w"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	curSnap, _ := mgr.GetSwarm(sid)
	wConv := curSnap.Members["w-1"].ConversationID

	counts := make(map[string]int)
	// Run 16 SEQUENTIAL tasks (all verifiers have load=0 at each claim — worst case for alphabetical tie-break!).
	for i := 0; i < 16; i++ {
		tn := "seq_" + string(rune('a'+i))
		if _, err := mgr.CreateTask(CreateTaskRequest{SwarmID: sid, CallerConvID: "conv-rot-coord", Name: tn, Purpose: "seq task"}); err != nil {
			t.Fatal(err)
		}
		claimed, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: "conv-rot-coord", TaskName: tn, Assignee: "w-1"})
		if err != nil {
			t.Fatal(err)
		}
		if len(claimed.RequiredWitnesses) != 2 {
			t.Fatalf("expected 2 cross-family witnesses, got %v", claimed.RequiredWitnesses)
		}
		for _, w := range claimed.RequiredWitnesses {
			counts[w]++
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: wConv, TaskName: tn, Content: "done", Summary: "done"}); err != nil {
			t.Fatal(err)
		}
		for _, w := range claimed.RequiredWitnesses {
			if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: curSnap.Members[w].ConversationID, TaskName: tn, Dissent: false, Assessment: "ok"}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, v := range []string{"vo-1", "vo-2", "vo-3", "vo-4", "vg-1", "vg-2", "vg-3", "vg-4"} {
		if counts[v] != 4 {
			t.Fatalf("expected perfectly balanced 4 reviews for %s across 16 sequential tasks, got counts=%v", v, counts)
		}
	}
}

func TestWatchdogActiveLeaseIdleRecoveryAndEscalation(t *testing.T) {
	dir := t.TempDir()
	fakeLS := newFakeSwarmLS()
	mgr, err := NewManager(fakeLS, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)
	mgr.SetActiveStallTimeoutForTests(40 * time.Millisecond)

	autoEsc := true
	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:             "Active Lease Watchdog Recovery",
		GoalPurpose:       "Recover IDLE flash-lite worker holding active lease by auto-escalating and re-waking",
		CoordinatorConvID: "conv-act-coord",
		AutoSettle:        true,
		AutoEscalate:      &autoEsc,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID
	wMem, err := mgr.SpawnMember(context.Background(), SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: "conv-act-coord",
		Name:         "fl-stall",
		Role:         RoleWorker,
		Model:        "flash-lite",
		Brief:        "Trivial worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{SwarmID: sid, CallerConvID: "conv-act-coord", Name: "t_stall", Purpose: "Run check"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: "conv-act-coord", TaskName: "t_stall", Assignee: "fl-stall"}); err != nil {
		t.Fatal(err)
	}

	// Simulate fl-stall going IDLE in LS without calling nex_work_report.
	fakeLS.setStatus(wMem.ConversationID, "CASCADE_RUN_STATUS_IDLE")

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cur, _ := mgr.GetSwarm(sid)
		if cur.Members["fl-stall"].ModelRequested == "flash-next" {
			// Verify recovery wake was sent using the escalated PlanModel!
			fakeLS.mu.Lock()
			foundEscalatedWake := false
			for _, msg := range fakeLS.sent {
				if msg.CascadeID == wMem.ConversationID && msg.PlanModel == "MODEL_TEST_FLASH_NEXT" && strings.Contains(msg.Prompt, "ACTIVE LEASE RECOVERY") {
					foundEscalatedWake = true
					break
				}
			}
			fakeLS.mu.Unlock()
			if foundEscalatedWake {
				return
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	cur, _ := mgr.GetSwarm(sid)
	t.Fatalf("expected watchdog to escalate fl-stall to flash-next and send ACTIVE LEASE RECOVERY wake; model=%q enum=%q",
		cur.Members["fl-stall"].ModelRequested, cur.Members["fl-stall"].ModelEnum)
}

func TestFamilyQuotaUnknownNotFrozenAndAIMD(t *testing.T) {
	now := time.Date(2026, 12, 7, 5, 0, 0, 0, time.UTC)
	qc := NewFamilyQuotaController(64)
	qc.nowFn = func() time.Time { return now }

	if got := qc.Window("google"); got != 16 {
		t.Fatalf("expected initWindow=16 for maxLocal=64, got %d", got)
	}
	if got := qc.Window("anthropic"); got != 16 {
		t.Fatalf("expected initWindow=16 for maxLocal=64, got %d", got)
	}
	if small := NewFamilyQuotaController(6); small.Window("google") != 3 {
		t.Fatalf("expected initWindow=3 for maxLocal=6, got %d", small.Window("google"))
	}
	if tiny := NewFamilyQuotaController(2); tiny.Window("google") != 2 {
		t.Fatalf("expected initWindow=2 clamped at min=2 for maxLocal=2, got %d", tiny.Window("google"))
	}

	// 1. QuotaKnown==false with QuotaPct==0 must NEVER freeze or shrink AIMD window.
	qc.UpdateFromModels([]lsclient.ModelInfo{
		{Label: "Gemini 4 Neon (High)", ModelEnum: "MODEL_TEST_NEON_HIGH", QuotaKnown: false, QuotaPct: 0},
		{Label: "Claude Opus 5.5 (High)", ModelEnum: "MODEL_TEST_OPUS_HIGH", QuotaKnown: false, QuotaPct: 0},
	})
	if qc.IsFrozen("google") || qc.IsFrozen("anthropic") {
		t.Fatalf("omitted quota (QuotaKnown=false) must never freeze families")
	}
	if qc.Window("google") != 16 || qc.Window("anthropic") != 16 {
		t.Fatalf("omitted quota must not shrink AIMD window: google=%d anthropic=%d", qc.Window("google"), qc.Window("anthropic"))
	}

	// 2. Multiplicative decrease x0.6 on 429 gated by 2s cooldown (burst of 429s must only halve once per 2s).
	qc.Record429("google")
	if got := qc.Window("google"); got != 9 { // int(16 * 0.6) = 9
		t.Fatalf("expected window 16 * 0.6 -> 9 after first 429, got %d", got)
	}
	for i := 0; i < 10; i++ {
		qc.Record429("google")
	}
	if got := qc.Window("google"); got != 9 {
		t.Fatalf("expected 2s decrease cooldown to hold window at 9 on burst 429s, got %d", got)
	}
	now = now.Add(2500 * time.Millisecond)
	qc.Record429("google")
	if got := qc.Window("google"); got != 5 { // int(9 * 0.6) = 5
		t.Fatalf("expected window 9 * 0.6 -> 5 after 2s cooldown elapsed, got %d", got)
	}

	// 3. Additive increase +1 per 4 consecutive successes.
	for i := 0; i < 4; i++ {
		if !qc.TryAcquire("google") {
			t.Fatalf("TryAcquire google[%d] unexpectedly failed", i)
		}
		qc.Release("google", false)
	}
	if got := qc.Window("google"); got != 6 {
		t.Fatalf("expected +1 additive increase after 4 successes (5->6), got %d", got)
	}

	// 4. QuotaKnown && QuotaPct < 15% triggers decrease; <= 2% freezes; ResetTime unfreezes after passing.
	now = now.Add(3 * time.Second)
	qc.UpdateFromModels([]lsclient.ModelInfo{
		{Label: "Gemini 4 Neon (High)", ModelEnum: "MODEL_TEST_NEON_HIGH", QuotaKnown: true, QuotaPct: 12.0},
		{
			Label:      "Claude Opus 5.5 (High)",
			ModelEnum:  "MODEL_TEST_OPUS_HIGH",
			QuotaKnown: true,
			QuotaPct:   1.5,
			ResetTime:  now.Add(10 * time.Second).Format(time.RFC3339),
		},
	})
	if got := qc.Window("google"); got != 3 { // int(6 * 0.6) = 3
		t.Fatalf("expected low quota <15%% to decrease google window 6->3, got %d", got)
	}
	if qc.IsFrozen("google") {
		t.Fatalf("google at 12%% must not be frozen")
	}
	if !qc.IsFrozen("anthropic") || qc.TryAcquire("anthropic") {
		t.Fatalf("anthropic at 1.5%% must be frozen and reject TryAcquire")
	}

	// Worker-only SpilloverModel switches frozen anthropic -> healthy google at equivalent rank!
	if got := SpilloverModel("opus-high", "", qc); got != "neon-xhigh" {
		t.Fatalf("expected SpilloverModel(opus-high) -> neon-xhigh when anthropic frozen, got %q", got)
	}
	if got := SpilloverModel("opus-medium", "", qc); got != "hydrogen-high" {
		t.Fatalf("expected SpilloverModel(opus-medium) -> hydrogen-high when anthropic frozen, got %q", got)
	}
	// When google is unfrozen and no spillover needed, returns "".
	if got := SpilloverModel("hydrogen-high", "", qc); got != "" {
		t.Fatalf("expected no spillover for healthy google model, got %q", got)
	}

	// Waiters / deferred tracking.
	if qc.HasWaiters() {
		t.Fatalf("expected no waiters initially")
	}
	qc.MarkDeferred("anthropic")
	if !qc.HasWaiters() {
		t.Fatalf("expected HasWaiters=true after MarkDeferred")
	}
	qc.ClearDeferred("anthropic")
	if qc.HasWaiters() {
		t.Fatalf("expected HasWaiters=false after ClearDeferred")
	}

	// Advance past ResetTime -> anthropic unfreezes.
	now = now.Add(11 * time.Second)
	if qc.IsFrozen("anthropic") || !qc.TryAcquire("anthropic") {
		t.Fatalf("expected anthropic to unfreeze once ResetTime passed")
	}
	qc.Release("anthropic", false)

	// Disabled catalog model (only model in family) freezes family even if QuotaKnown==false.
	qc.UpdateFromModels([]lsclient.ModelInfo{
		{Label: "Claude Opus 5.5 (High)", ModelEnum: "MODEL_TEST_OPUS_HIGH", Disabled: true},
	})
	if !qc.IsFrozen("anthropic") {
		t.Fatalf("expected Disabled model to freeze anthropic")
	}
	// If both families frozen, SpilloverModel returns "".
	qc.UpdateFromModels([]lsclient.ModelInfo{
		{Label: "Gemini 4 Neon (High)", ModelEnum: "MODEL_TEST_NEON_HIGH", Disabled: true},
	})
	if got := SpilloverModel("opus-high", "", qc); got != "" {
		t.Fatalf("expected empty spillover when both families frozen, got %q", got)
	}

	// 5. CostTierWeight checks.
	for tier, want := range map[string]uint64{
		"trivial":  1,
		"tier1":    1,
		"standard": 2,
		"tier2":    2,
		"complex":  4,
		"tier3":    4,
		"critical": 8,
		"tier4":    8,
	} {
		if got := CostTierWeight(tier); got != want {
			t.Fatalf("CostTierWeight(%q) = %d, want %d", tier, got, want)
		}
	}

	// 6. LatencyTracker EMA scoring & 2:1 Anthropic:Google hint.
	lt := NewLatencyTracker()
	lt.Record("google", 1000*time.Millisecond)
	lt.Record("anthropic", 2500*time.Millisecond) // 2.5x > 1.8x
	if !lt.PreferTwoToOneAnthropic(3) {
		t.Fatalf("expected 2:1 Anthropic hint when Anthropic EMA > 1.8x Google EMA for >=3 verifiers")
	}
	if lt.PreferTwoToOneAnthropic(2) {
		t.Fatalf("expected no 2:1 hint for <3 verifiers")
	}
	if lt.VerifierFamilyForSlot(0, 3) != "anthropic" || lt.VerifierFamilyForSlot(1, 3) != "anthropic" || lt.VerifierFamilyForSlot(2, 3) != "google" {
		t.Fatalf("expected 2:1 slot pattern anthropic, anthropic, google")
	}
	s0 := lt.Score("google", 0, 0)
	s1 := lt.Score("google", 1, 0)
	s2 := lt.Score("google", 0, 10)
	if !(s0 < s2 && s2 < s1) {
		t.Fatalf("expected Score(0,0)=%v < Score(0,10)=%v < Score(1,0)=%v", s0, s2, s1)
	}
}

func TestSelectHighestLiteModel_ThinkingOrderAndGeneration(t *testing.T) {
	// 1. Thinking order: highest(6) > max(5) > xhigh(4) > high(3) > unsuffixed(2) > medium(1) > low(0).
	// Critically, xhigh must beat high (never falsely matched as high).
	tiers := []lsclient.ModelInfo{
		{Label: "Gemini 4 Flash Lite (Low)", ModelEnum: "MODEL_TEST_LITE_LOW", QuotaKnown: true, QuotaPct: 100},
		{Label: "Gemini 4 Flash Lite (Medium)", ModelEnum: "MODEL_TEST_LITE_MED", QuotaKnown: true, QuotaPct: 100},
		{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_TEST_LITE_UNSUF", QuotaKnown: true, QuotaPct: 100},
		{Label: "Gemini 4 Flash Lite (High)", ModelEnum: "MODEL_TEST_LITE_HIGH", QuotaKnown: true, QuotaPct: 100},
		{Label: "Gemini 4 Flash Lite (XHigh)", ModelEnum: "MODEL_TEST_LITE_XHIGH", QuotaKnown: true, QuotaPct: 60},
	}
	best, ok := SelectHighestLiteModel(tiers, 5.0)
	if !ok || best.ModelEnum != "MODEL_TEST_LITE_XHIGH" {
		t.Fatalf("expected XHigh to beat High/unsuffixed/Medium/Low, got ok=%v model=%+v", ok, best)
	}

	tiers = append(tiers,
		lsclient.ModelInfo{Label: "Gemini 4 Flash Lite (Max)", ModelEnum: "MODEL_TEST_LITE_MAX", QuotaKnown: true, QuotaPct: 50},
		lsclient.ModelInfo{Label: "Gemini 4 Flash Lite (Highest)", ModelEnum: "MODEL_TEST_LITE_HIGHEST", QuotaKnown: true, QuotaPct: 40},
	)
	best, ok = SelectHighestLiteModel(tiers, 5.0)
	if !ok || best.ModelEnum != "MODEL_TEST_LITE_HIGHEST" {
		t.Fatalf("expected Highest to beat Max/XHigh/High, got ok=%v model=%+v", ok, best)
	}

	// Verify exact thinking scores directly.
	wantScores := map[string]int{
		"Gemini 4 Flash Lite (Highest)": 6,
		"Gemini 4 Flash Lite (Max)":     5,
		"Gemini 4 Flash Lite (XHigh)":   4,
		"Gemini 4 Flash Lite (High)":    3,
		"Gemini 4 Flash Lite":           2,
		"Gemini 4 Flash Lite (Medium)":  1,
		"Gemini 4 Flash Lite (Low)":     0,
	}
	for label, want := range wantScores {
		if got := liteThinkingScore(label); got != want {
			t.Fatalf("liteThinkingScore(%q) = %d, want %d", label, got, want)
		}
	}

	// 2. Generation ordering: Gemini 5 (500) > Gemini 4.5 (450) > Gemini 4 (400) > unversioned (300).
	gens := []lsclient.ModelInfo{
		{Label: "Gemini Flash Lite (Highest)", ModelEnum: "MODEL_TEST_LITE_UNVER", QuotaKnown: true, QuotaPct: 100},
		{Label: "Gemini 4 Flash Lite (Highest)", ModelEnum: "MODEL_TEST_LITE_40", QuotaKnown: true, QuotaPct: 100},
		{Label: "Gemini 4.5 Flash Lite (Low)", ModelEnum: "MODEL_TEST_LITE_45", QuotaKnown: true, QuotaPct: 100},
	}
	best, ok = SelectHighestLiteModel(gens, 5.0)
	if !ok || best.ModelEnum != "MODEL_TEST_LITE_45" {
		t.Fatalf("expected Gemini 4.5 Flash Lite (450) to beat Gemini 4 (400) and unversioned (300), got %+v", best)
	}

	gens = append(gens, lsclient.ModelInfo{Label: "Gemini 5 Flash Lite (Low)", ModelEnum: "MODEL_TEST_LITE_50", QuotaKnown: true, QuotaPct: 25})
	best, ok = SelectHighestLiteModel(gens, 5.0)
	if !ok || best.ModelEnum != "MODEL_TEST_LITE_50" {
		t.Fatalf("expected Gemini 5 Flash Lite (500) to beat Gemini 4.5 Flash Lite, got %+v", best)
	}

	// 3. QuotaKnown==false with QuotaPct==0 must be treated as having headroom, while QuotaKnown==true at <=floor is skipped.
	omitted := []lsclient.ModelInfo{
		{Label: "Gemini 4 Flash Lite (High)", ModelEnum: "MODEL_TEST_LITE_EXHAUST", QuotaKnown: true, QuotaPct: 5.0},
		{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_TEST_LITE_UNKNOWN", QuotaKnown: false, QuotaPct: 0},
	}
	best, ok = SelectHighestLiteModel(omitted, 5.0)
	if !ok || best.ModelEnum != "MODEL_TEST_LITE_UNKNOWN" {
		t.Fatalf("expected QuotaKnown=false model selected when QuotaKnown=true model is at <=5%% floor, got ok=%v model=%+v", ok, best)
	}
}

func TestResolveLiteWithCascade_SpilloverAndExplicitPins(t *testing.T) {
	ctx := context.Background()

	// Env clamping & invalid fallback for LiteQuotaFloorPct.
	t.Setenv(EnvLiteQuotaFloorPct, "")
	if got := LiteQuotaFloorPct(); got != DefaultLiteQuotaFloorPct {
		t.Fatalf("empty env: got %v, want %v", got, DefaultLiteQuotaFloorPct)
	}
	t.Setenv(EnvLiteQuotaFloorPct, "not-a-float")
	if got := LiteQuotaFloorPct(); got != DefaultLiteQuotaFloorPct {
		t.Fatalf("invalid env: got %v, want %v", got, DefaultLiteQuotaFloorPct)
	}
	t.Setenv(EnvLiteQuotaFloorPct, "-12")
	if got := LiteQuotaFloorPct(); got != 0 {
		t.Fatalf("negative env clamp: got %v, want 0", got)
	}
	t.Setenv(EnvLiteQuotaFloorPct, "142")
	if got := LiteQuotaFloorPct(); got != 100 {
		t.Fatalf("high env clamp: got %v, want 100", got)
	}
	t.Setenv(EnvLiteQuotaFloorPct, "5")

	// 0. nil LS client MUST return an explicit error (no hardcoded enum!).
	if res, _, _, err := ResolveLiteWithCascade(ctx, nil, "flash-lite"); err == nil || res.Enum != "" {
		t.Fatalf("expected nil lsclient to error with empty enum, got res=%+v err=%v", res, err)
	}

	// 1. Above floor -> returns highest lite with empty cascadeNote.
	ls := newFakeSwarmLS()
	ls.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_TEST_FLASH_LITE", QuotaKnown: true, QuotaPct: 45},
		{Label: "Gemini 4 Hydrogen (Low)", ModelEnum: "MODEL_TEST_HYDROGEN_LOW", QuotaKnown: true, QuotaPct: 90},
	})
	res, alias, note, err := ResolveLiteWithCascade(ctx, ls, "flash-lite")
	if err != nil || res.Enum != "MODEL_TEST_FLASH_LITE" || alias != "flash-lite" || note != "" {
		t.Fatalf("above floor: got res=%+v alias=%q note=%q err=%v", res, alias, note, err)
	}

	// 2. At/below <=5% floor -> spills over to hydrogen-low.
	ls.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_TEST_FLASH_LITE", QuotaKnown: true, QuotaPct: 5.0},
		{Label: "Gemini 4 Hydrogen (Low)", ModelEnum: "MODEL_TEST_HYDROGEN_LOW", QuotaKnown: true, QuotaPct: 80},
		{Label: "Gemini 4 Hydrogen (Medium)", ModelEnum: "MODEL_TEST_HYDROGEN_MED", QuotaKnown: true, QuotaPct: 95},
	})
	res, alias, note, err = ResolveLiteWithCascade(ctx, ls, "flash-lite")
	if err != nil || res.Enum != "MODEL_TEST_HYDROGEN_LOW" || alias != "hydrogen-low" || note == "" {
		t.Fatalf("<=5%% spillover: got res=%+v alias=%q note=%q err=%v", res, alias, note, err)
	}

	// 3. Double depletion (lite <=5% AND hydrogen-low <=5%) -> hydrogen-medium.
	ls.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_TEST_FLASH_LITE", QuotaKnown: true, QuotaPct: 2.0},
		{Label: "Gemini 4 Hydrogen (Low)", ModelEnum: "MODEL_TEST_HYDROGEN_LOW", QuotaKnown: true, QuotaPct: 4.0},
		{Label: "Gemini 4 Hydrogen (Medium)", ModelEnum: "MODEL_TEST_HYDROGEN_MED", QuotaKnown: true, QuotaPct: 75},
		{Label: "Gemini 4 Hydrogen (High)", ModelEnum: "MODEL_TEST_HYDROGEN_HIGH", QuotaKnown: true, QuotaPct: 90},
	})
	res, alias, note, err = ResolveLiteWithCascade(ctx, ls, "flash-lite")
	if err != nil || res.Enum != "MODEL_TEST_HYDROGEN_MED" || alias != "hydrogen-medium" || note == "" {
		t.Fatalf("double depletion: got res=%+v alias=%q note=%q err=%v", res, alias, note, err)
	}

	// 4. Disabled Flash Lite -> spills over to hydrogen-low.
	ls.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_TEST_FLASH_LITE", Disabled: true},
		{Label: "Gemini 4 Hydrogen (Low)", ModelEnum: "MODEL_TEST_HYDROGEN_LOW", QuotaKnown: true, QuotaPct: 60},
	})
	res, alias, note, err = ResolveLiteWithCascade(ctx, ls, "flash-lite")
	if err != nil || res.Enum != "MODEL_TEST_HYDROGEN_LOW" || alias != "hydrogen-low" || !strings.Contains(strings.ToLower(note), "disabled") {
		t.Fatalf("disabled lite spillover: got res=%+v alias=%q note=%q err=%v", res, alias, note, err)
	}

	// 5. QuotaKnown==false with QuotaPct==0 must NOT falsely spill over.
	ls.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_TEST_FLASH_LITE", QuotaKnown: false, QuotaPct: 0},
		{Label: "Gemini 4 Hydrogen (Low)", ModelEnum: "MODEL_TEST_HYDROGEN_LOW", QuotaKnown: true, QuotaPct: 100},
	})
	res, alias, note, err = ResolveLiteWithCascade(ctx, ls, "flash-lite")
	if err != nil || res.Enum != "MODEL_TEST_FLASH_LITE" || alias != "flash-lite" || note != "" {
		t.Fatalf("QuotaKnown=false safe: got res=%+v alias=%q note=%q err=%v", res, alias, note, err)
	}

	// 6. Explicit pins MUST return IsLiteCascadeQuery==false and bypass cascade on SpawnMember!
	for _, q := range []string{"flash-lite", "flash-lite-highest", "flash-lite-high", "lite", "  LITE  "} {
		if !IsLiteCascadeQuery(q) {
			t.Fatalf("expected IsLiteCascadeQuery(%q)=true", q)
		}
	}
	for _, pin := range []string{"gemini-4-flash-lite", "MODEL_TEST_FLASH_LITE", "hydrogen-low", "MODEL_TEST_HYDROGEN_LOW"} {
		if IsLiteCascadeQuery(pin) {
			t.Fatalf("expected explicit pin IsLiteCascadeQuery(%q)=false", pin)
		}
	}

	dir := t.TempDir()
	ls.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_TEST_FLASH_LITE", QuotaKnown: true, QuotaPct: 0},
		{Label: "Gemini 4 Hydrogen (Low)", ModelEnum: "MODEL_TEST_HYDROGEN_LOW", QuotaKnown: true, QuotaPct: 80},
	})
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "Pin Bypass", GoalPurpose: "Test pin bypass", CoordinatorConvID: "conv-pin-coord"})
	if err != nil {
		t.Fatal(err)
	}
	pinned, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-pin-coord", Name: "w-pin", Role: RoleWorker,
		Model: "gemini-4-flash-lite", Brief: "Explicitly pinned", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if pinned.ModelEnum != "MODEL_TEST_FLASH_LITE" || pinned.ModelRequested != "gemini-4-flash-lite" {
		t.Fatalf("expected explicit pin gemini-4-flash-lite to bypass cascade, got req=%q enum=%q", pinned.ModelRequested, pinned.ModelEnum)
	}
	cascaded, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-pin-coord", Name: "w-casc", Role: RoleWorker,
		Model: "flash-lite", Brief: "Logical lite", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if cascaded.ModelEnum != "MODEL_TEST_HYDROGEN_LOW" || cascaded.ModelRequested != "hydrogen-low" {
		t.Fatalf("expected logical flash-lite at 0%% to cascade to hydrogen-low (MODEL_TEST_HYDROGEN_LOW), got req=%q enum=%q", cascaded.ModelRequested, cascaded.ModelEnum)
	}
	unreadFalse := false
	board, err := mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: snap.SwarmID, CallerConvID: "conv-pin-coord", UnreadOnly: &unreadFalse, Kinds: []string{BoardKindSystem}})
	if err != nil {
		t.Fatal(err)
	}
	foundCascadeEntry := false
	for _, e := range board.Entries {
		if e.Action == "model_cascaded" && strings.Contains(e.Text, "@w-casc") {
			foundCascadeEntry = true
			break
		}
	}
	if !foundCascadeEntry {
		t.Fatalf("expected BoardKindSystem model_cascaded entry for @w-casc, got entries=%+v", board.Entries)
	}
}

func TestSpilloverWorkerDissentJumpsToHydrogenHigh(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ls := newFakeSwarmLS()
	ls.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_TEST_FLASH_LITE", QuotaKnown: true, QuotaPct: 0},
		{Label: "Gemini 4 Hydrogen (Low)", ModelEnum: "MODEL_TEST_HYDROGEN_LOW", QuotaKnown: true, QuotaPct: 90},
		{Label: "Gemini 4 Hydrogen (Medium)", ModelEnum: "MODEL_TEST_HYDROGEN_MED", QuotaKnown: true, QuotaPct: 90},
		{Label: "Gemini 4 Hydrogen (High)", ModelEnum: "MODEL_TEST_HYDROGEN_HIGH", QuotaKnown: true, QuotaPct: 90},
	})
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)

	autoEsc := true
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Spillover Dissent Jump",
		GoalPurpose:       "Verify spillover hydrogen-low worker escalates past hydrogen-medium straight to hydrogen-high",
		CoordinatorConvID: "conv-sp-coord",
		AutoSettle:        true,
		AutoEscalate:      &autoEsc,
		MaxAutoRework:     2,
	})
	if err != nil {
		t.Fatal(err)
	}
	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-sp-coord", Name: "w-spill", Role: RoleWorker,
		Model: "flash-lite", Brief: "Spillover worker", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if w.ModelRequested != "hydrogen-low" || w.ModelEnum != "MODEL_TEST_HYDROGEN_LOW" || w.EscalationRung != 0 {
		t.Fatalf("expected horizontal spillover to hydrogen-low with rung=0, got req=%q enum=%q rung=%d", w.ModelRequested, w.ModelEnum, w.EscalationRung)
	}
	v, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-sp-coord", Name: "v1", Role: RoleVerifier,
		Model: "opus-high", Brief: "Witness", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{SwarmID: snap.SwarmID, CallerConvID: "conv-sp-coord", Name: "t_sp", Purpose: "Test", Witnesses: []string{"v1"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: "conv-sp-coord", TaskName: "t_sp", Assignee: "w-spill", Witnesses: []string{"v1"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, TaskName: "t_sp", Content: "bad", Summary: "bad"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: snap.SwarmID, CallerConvID: v.ConversationID, TaskName: "t_sp", Dissent: true, Assessment: "defect"}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cur, _ := mgr.GetSwarm(snap.SwarmID)
		mem := cur.Members["w-spill"]
		if mem.ModelRequested == "hydrogen-high" && mem.ModelEnum == "MODEL_TEST_HYDROGEN_HIGH" && mem.EscalationRung == 1 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	cur, _ := mgr.GetSwarm(snap.SwarmID)
	t.Fatalf("expected rank-2 spillover worker dissent to jump straight to hydrogen-high (MODEL_TEST_HYDROGEN_HIGH, rung 1), got req=%q enum=%q rung=%d",
		cur.Members["w-spill"].ModelRequested, cur.Members["w-spill"].ModelEnum, cur.Members["w-spill"].EscalationRung)
}

func TestResolveAutoModel_TaskCostTierAndPrefixInference(t *testing.T) {
	// Direct resolveAutoModel unit matrix.
	if got := resolveAutoModel(RoleWorker, 2, 0, "trivial"); got != "flash-lite" {
		t.Fatalf("trivial -> %q, want flash-lite", got)
	}
	if got := resolveAutoModel(RoleWorker, 2, 0, "standard"); got != "flash-next" {
		t.Fatalf("standard -> %q, want flash-next", got)
	}
	if got := resolveAutoModel(RoleWorker, 2, 0, "critical"); got != "neon-xhigh" {
		t.Fatalf("critical -> %q, want neon-xhigh", got)
	}
	if got := resolveAutoModel(RoleWorker, 3, 0, "complex"); got != "hydrogen-xhigh" {
		t.Fatalf("complex narrow -> %q, want hydrogen-xhigh", got)
	}
	if got := resolveAutoModel(RoleWorker, 6, 0, "complex"); got != "flash-next" {
		t.Fatalf("complex wide -> %q, want flash-next", got)
	}
	if got := resolveAutoModel(RoleWorker, 3, 0, ""); got != "flash-next" {
		t.Fatalf("unset narrow -> %q, want flash-next", got)
	}
	if got := resolveAutoModel(RoleWorker, 6, 0, ""); got != "flash-next" {
		t.Fatalf("unset wide -> %q, want flash-next", got)
	}
	if got := resolveAutoModel(RoleVerifier, 2, 0, "trivial"); got != "opus-low" {
		t.Fatalf("verifier trivial slot 0 -> %q, want opus-low", got)
	}
	if got := resolveAutoModel(RoleVerifier, 2, 1, "trivial"); got != "flash-next" {
		t.Fatalf("verifier trivial slot 1 -> %q, want flash-next", got)
	}
	if got := resolveAutoModel(RoleVerifier, 2, 0, "critical"); got != "opus-high" {
		t.Fatalf("verifier critical slot 0 -> %q, want opus-high", got)
	}
	if got := resolveAutoModel(RoleVerifier, 2, 1, "critical"); got != "hydrogen-xhigh" {
		t.Fatalf("verifier critical slot 1 -> %q, want hydrogen-xhigh", got)
	}

	// End-to-end spawn inference across SpawnMember, SpawnMemberBatch, and SpawnMembersMixed.
	ctx := context.Background()
	dir := t.TempDir()
	ls := newFakeSwarmLS()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "Auto Tier Spawn", GoalPurpose: "Verify inferSpawnCostTierLocked", CoordinatorConvID: "conv-auto-coord"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.CreateTasksBatch(snap.SwarmID, "conv-auto-coord", []CreateTaskRequest{
		{Name: "scout_a", Purpose: "Scout A", CostTier: "trivial"},
		{Name: "scout_b", Purpose: "Scout B", CostTier: "trivial"},
		{Name: "std_1", Purpose: "Standard task", CostTier: "standard"},
		{Name: "mix_1", Purpose: "Mixed 1", CostTier: "trivial"},
		{Name: "mix_2", Purpose: "Mixed 2", CostTier: "complex"},
		{Name: "untyped_1", Purpose: "Untyped"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Single spawn bound to standard TaskName -> hydrogen-medium.
	wStd, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-auto-coord", Name: "w-std", Role: RoleWorker,
		Model: "auto", TaskName: "std_1", Brief: "Standard",
	})
	if err != nil {
		t.Fatal(err)
	}
	if wStd.ModelRequested != "flash-next" {
		t.Fatalf("expected bound standard task -> flash-next, got %q", wStd.ModelRequested)
	}

	// Batch spawn with uniform trivial TaskPrefix ("scout_") -> flash-lite.
	scouts, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-auto-coord", Name: "scout", N: 2,
		Role: RoleWorker, Model: "auto", TaskPrefix: "scout_", Brief: "Scout pool", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range scouts {
		if s.ModelRequested != "flash-lite" {
			t.Fatalf("expected uniform trivial task_prefix -> flash-lite for @%s, got %q", s.Name, s.ModelRequested)
		}
	}

	// Mixed spawn: mixed TaskPrefix ("mix_") and untyped TaskName default to flash-next.
	mixed, err := mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-auto-coord",
		Members: []SpawnMemberRequest{
			{Name: "w-mix", Role: RoleWorker, Model: "auto", TaskPrefix: "mix_", Brief: "Mixed prefix", StartParked: true},
			{Name: "w-untyped", Role: RoleWorker, Model: "auto", TaskName: "untyped_1", Brief: "Untyped"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range mixed {
		if m.ModelRequested != "flash-next" {
			t.Fatalf("expected mixed/untyped worker @%s to default to flash-next, got %q", m.Name, m.ModelRequested)
		}
	}
}

func TestRecoverStalledActiveTask_QuotaCascadeVsCapabilityEscalation(t *testing.T) {
	ctx := context.Background()

	// Part A: Flash Lite at 0% quota -> horizontal quota cascade to hydrogen-low WITHOUT incrementing EscalationRung.
	dirA := t.TempDir()
	lsA := newFakeSwarmLS()
	lsA.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_TEST_FLASH_LITE", QuotaKnown: true, QuotaPct: 80},
		{Label: "Gemini 4 Hydrogen (Low)", ModelEnum: "MODEL_TEST_HYDROGEN_LOW", QuotaKnown: true, QuotaPct: 90},
	})
	mgrA, err := NewManager(lsA, dirA, dirA, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgrA.Close()
	mgrA.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)
	mgrA.SetActiveStallTimeoutForTests(150 * time.Millisecond)

	autoEsc := true
	snapA, err := mgrA.InitSwarm(ctx, InitSwarmRequest{
		Title: "Stall Quota Cascade", GoalPurpose: "Horizontal spillover on stall",
		CoordinatorConvID: "conv-sq-coord", AutoSettle: true, AutoEscalate: &autoEsc,
	})
	if err != nil {
		t.Fatal(err)
	}
	wA, err := mgrA.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snapA.SwarmID, CallerConvID: "conv-sq-coord", Name: "fl-quota", Role: RoleWorker,
		Model: "flash-lite", Brief: "Lite worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgrA.CreateTask(CreateTaskRequest{SwarmID: snapA.SwarmID, CallerConvID: "conv-sq-coord", Name: "t_sq", Purpose: "Work"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgrA.ClaimTask(ClaimTaskRequest{SwarmID: snapA.SwarmID, CallerConvID: "conv-sq-coord", TaskName: "t_sq", Assignee: "fl-quota"}); err != nil {
		t.Fatal(err)
	}

	// Deplete Flash Lite quota to 0% and mark worker IDLE.
	lsA.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_TEST_FLASH_LITE", QuotaKnown: true, QuotaPct: 0},
		{Label: "Gemini 4 Hydrogen (Low)", ModelEnum: "MODEL_TEST_HYDROGEN_LOW", QuotaKnown: true, QuotaPct: 90},
	})
	lsA.setStatus(wA.ConversationID, "CASCADE_RUN_STATUS_IDLE")

	deadline := time.Now().Add(3 * time.Second)
	cascadedOK := false
	for time.Now().Before(deadline) {
		cur, _ := mgrA.GetSwarm(snapA.SwarmID)
		mem := cur.Members["fl-quota"]
		if mem.ModelRequested == "hydrogen-low" && mem.ModelEnum == "MODEL_TEST_HYDROGEN_LOW" {
			if mem.EscalationRung != 0 {
				t.Fatalf("quota cascade must NOT increment EscalationRung, got %d", mem.EscalationRung)
			}
			hasAtt := false
			for _, ev := range cur.Attention {
				if ev.Kind == "model_cascaded" && ev.MemberName == "fl-quota" {
					hasAtt = true
					break
				}
			}
			if hasAtt {
				cascadedOK = true
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !cascadedOK {
		cur, _ := mgrA.GetSwarm(snapA.SwarmID)
		t.Fatalf("expected stall quota cascade to hydrogen-low + model_cascaded attention; member=%+v", cur.Members["fl-quota"])
	}
	unreadFalse := false
	boardA, err := mgrA.ReadBoardWithOptions(ReadBoardOptions{SwarmID: snapA.SwarmID, CallerConvID: "conv-sq-coord", UnreadOnly: &unreadFalse, Kinds: []string{BoardKindSystem}})
	if err != nil {
		t.Fatal(err)
	}
	hasBoardCasc := false
	for _, e := range boardA.Entries {
		if e.Action == "model_cascaded" {
			hasBoardCasc = true
			break
		}
	}
	if !hasBoardCasc {
		t.Fatalf("expected BoardKindSystem model_cascaded entry, got %+v", boardA.Entries)
	}

	// Part B: Healthy Flash Lite quota (80%) -> vertical capability escalation to flash-next WITH EscalationRung=1.
	dirB := t.TempDir()
	lsB := newFakeSwarmLS()
	lsB.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_TEST_FLASH_LITE", QuotaKnown: true, QuotaPct: 80},
		{Label: "Gemini Flash Next", ModelEnum: "MODEL_TEST_FLASH_NEXT", QuotaKnown: true, QuotaPct: 90},
	})
	mgrB, err := NewManager(lsB, dirB, dirB, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgrB.Close()
	mgrB.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)
	mgrB.SetActiveStallTimeoutForTests(150 * time.Millisecond)

	snapB, err := mgrB.InitSwarm(ctx, InitSwarmRequest{
		Title: "Stall Capability Escalation", GoalPurpose: "Vertical escalation when lite healthy",
		CoordinatorConvID: "conv-sc-coord", AutoSettle: true, AutoEscalate: &autoEsc,
	})
	if err != nil {
		t.Fatal(err)
	}
	wB, err := mgrB.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snapB.SwarmID, CallerConvID: "conv-sc-coord", Name: "fl-cap", Role: RoleWorker,
		Model: "flash-lite", Brief: "Lite worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgrB.CreateTask(CreateTaskRequest{SwarmID: snapB.SwarmID, CallerConvID: "conv-sc-coord", Name: "t_sc", Purpose: "Work"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgrB.ClaimTask(ClaimTaskRequest{SwarmID: snapB.SwarmID, CallerConvID: "conv-sc-coord", TaskName: "t_sc", Assignee: "fl-cap"}); err != nil {
		t.Fatal(err)
	}
	lsB.setStatus(wB.ConversationID, "CASCADE_RUN_STATUS_IDLE")

	deadline = time.Now().Add(3 * time.Second)
	escalatedOK := false
	for time.Now().Before(deadline) {
		cur, _ := mgrB.GetSwarm(snapB.SwarmID)
		mem := cur.Members["fl-cap"]
		if mem != nil && mem.EscalationRung >= 1 && (mem.EscalationRung > 1 || mem.ModelEnum == "MODEL_TEST_FLASH_NEXT") {
			escalatedOK = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !escalatedOK {
		cur, _ := mgrB.GetSwarm(snapB.SwarmID)
		t.Fatalf("expected healthy lite stall to escalate vertically (rung>=1), got %+v", cur.Members["fl-cap"])
	}
	// Verify via the durable system board log that no quota cascade occurred and rung 1 targeted flash-next
	// (robust against multi-rung progression if -race CI stalls between watchdog ticks).
	boardB, err := mgrB.ReadBoardWithOptions(ReadBoardOptions{SwarmID: snapB.SwarmID, CallerConvID: "conv-sc-coord", UnreadOnly: &unreadFalse, Kinds: []string{BoardKindSystem}})
	if err != nil {
		t.Fatal(err)
	}
	var firstEsc *BoardEntry
	for i := range boardB.Entries {
		e := &boardB.Entries[i]
		if e.Action == "model_cascaded" {
			t.Fatalf("healthy lite stall must NOT trigger horizontal model_cascaded, got %+v", e)
		}
		if e.Action == "model_escalated" && firstEsc == nil {
			firstEsc = e
		}
	}
	if firstEsc == nil || firstEsc.Meta["to_alias"] != "flash-next" || firstEsc.Meta["to_model"] != "Gemini Flash Next" {
		t.Fatalf("expected first capability escalation to flash-next (Gemini Flash Next), got %+v", firstEsc)
	}
}

func TestLiteHelpers_SuggestRoleTagNormalizeFamily(t *testing.T) {
	// SuggestLiteCostTier
	for _, pfx := range []string{"scout_", "explore_", "inv_", "inventory_", "sum_", "summary_", "extract_", "lint_", "index_", "map_", "triage_", "catalog_"} {
		if !SuggestLiteCostTier(pfx+"task", "some purpose") {
			t.Fatalf("expected SuggestLiteCostTier(%q)=true", pfx+"task")
		}
	}
	if SuggestLiteCostTier("impl_auth", "implement oauth") {
		t.Fatalf("expected SuggestLiteCostTier(impl_auth)=false")
	}

	// ModelRoleTag
	cases := []struct {
		m    lsclient.ModelInfo
		want string
	}{
		{lsclient.ModelInfo{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_TEST_FLASH_LITE"}, "trivial · primary lite"},
		{lsclient.ModelInfo{Label: "Gemini 4 Flash", ModelEnum: "MODEL_TEST_FLASH"}, "standard"},
		{lsclient.ModelInfo{Label: "Gemini 4 Hydrogen (Low)", ModelEnum: "MODEL_TEST_HYDROGEN_LOW"}, "standard"},
		{lsclient.ModelInfo{Label: "Gemini 4 Hydrogen (Medium)", ModelEnum: "MODEL_TEST_HYDROGEN_MED"}, "standard"},
		{lsclient.ModelInfo{Label: "Gemini 4 Hydrogen (High)", ModelEnum: "MODEL_TEST_HYDROGEN_HIGH"}, "complex"},
		{lsclient.ModelInfo{Label: "Gemini 4 Neon (XHigh)", ModelEnum: "MODEL_TEST_NEON_XHIGH"}, "critical"},
		{lsclient.ModelInfo{Label: "Gemini 4 Carbon (High)", ModelEnum: "MODEL_TEST_CARBON_HIGH"}, "critical"},
		{lsclient.ModelInfo{Label: "Gemini 4 Pro", ModelEnum: "MODEL_TEST_PRO"}, "critical"},
		{lsclient.ModelInfo{Label: "Claude Opus 5.5 (High)", ModelEnum: "MODEL_TEST_OPUS_HIGH"}, "critical"},
	}
	for _, tc := range cases {
		if got := ModelRoleTag(tc.m); got != tc.want {
			t.Fatalf("ModelRoleTag(%+v) = %q, want %q", tc.m, got, tc.want)
		}
	}

	// Standalone "pro" token must NOT match words like "prompt".
	if got := InferModelCostRank("Custom Prompt Helper", "MODEL_TEST_PROMPT", ""); got != 3 {
		t.Fatalf("expected non-pro substring 'Prompt' to remain rank 3, got %d", got)
	}
	if got := InferModelCostRank("Gemini 4 Pro", "MODEL_TEST_PRO", ""); got != 4 {
		t.Fatalf("expected standalone 'Pro' token to classify rank 4, got %d", got)
	}

	// CanonicalModelSpec returns empty enum (wire enums are resolved live from LS).
	for _, alias := range []string{"flash-lite", "hydrogen-medium", "hydrogen-high", "neon-xhigh", "opus-high", "sonnet-high", "carbon-high"} {
		enum, label, fam, rank, ok := CanonicalModelSpec(alias)
		if !ok || enum != "" || label == "" || fam == "" || rank <= 0 {
			t.Fatalf("CanonicalModelSpec(%q) = (%q,%q,%q,%d,%v), want ok=true with empty wire enum", alias, enum, label, fam, rank, ok)
		}
	}

	// NormalizeCostTier trivial aliases, ModelForCostTier, and public inferModelFamily tokens.
	for _, alias := range []string{"explore", "exploratory", "scout", "summary", "summarize", "extract", "triage", "fast", "simple", "boilerplate", "lint"} {
		if got := NormalizeCostTier(alias); got != CostTierTrivial {
			t.Fatalf("NormalizeCostTier(%q) = %q, want %q", alias, got, CostTierTrivial)
		}
	}
	if got := ModelForCostTier(CostTierStandard); got != "flash-next" {
		t.Fatalf("ModelForCostTier(standard) = %q, want flash-next", got)
	}
	if got := ModelForCostTier(CostTierCritical); got != "neon-xhigh" {
		t.Fatalf("ModelForCostTier(critical) = %q, want neon-xhigh", got)
	}
	for _, gModel := range []string{"Gemini 4 Argon (High)", "Gemini 4 Carbon (High)", "Gemini 4 Hydrogen (High)", "Gemini 4 Neon (XHigh)", "Gemini 4 Flash"} {
		if got := inferModelFamily(gModel, "", ""); got != "google" {
			t.Fatalf("inferModelFamily(%q) = %q, want google", gModel, got)
		}
	}
	for _, aModel := range []string{"Claude Opus 5.5 (High)", "Claude Sonnet 5.5 (Medium)", "Anthropic Custom"} {
		if got := inferModelFamily(aModel, "", ""); got != "anthropic" {
			t.Fatalf("inferModelFamily(%q) = %q, want anthropic", aModel, got)
		}
	}
}

func TestResolveLiteWithCascade_ZeroLiteCatalogFallback(t *testing.T) {
	ctx := context.Background()
	t.Setenv(EnvLiteQuotaFloorPct, "5")

	// 1. Zero lite entries in live catalog -> cascades cleanly through hydrogen-low -> hydrogen-medium -> hydrogen-high
	//    without fabricating any hardcoded enum.
	ls := newFakeSwarmLS()
	ls.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 4 Hydrogen (Medium)", ModelEnum: "MODEL_TEST_HYDROGEN_MED", QuotaKnown: true, QuotaPct: 90},
		{Label: "Gemini 4 Hydrogen (High)", ModelEnum: "MODEL_TEST_HYDROGEN_HIGH", QuotaKnown: true, QuotaPct: 95},
		{Label: "Claude Opus 5.5 (High)", ModelEnum: "MODEL_TEST_OPUS_HIGH", QuotaKnown: true, QuotaPct: 100},
	})
	res, alias, note, err := ResolveLiteWithCascade(ctx, ls, "flash-lite")
	if err != nil {
		t.Fatalf("zero-lite catalog with hydrogen-medium: unexpected err=%v", err)
	}
	if res.Enum != "MODEL_TEST_HYDROGEN_MED" || alias != "hydrogen-medium" {
		t.Fatalf("expected fallback to MODEL_TEST_HYDROGEN_MED (hydrogen-medium), got res=%+v alias=%q", res, alias)
	}
	if !strings.Contains(strings.ToLower(note), "catalog") {
		t.Fatalf("expected cascadeNote to explain missing lite catalog entry, got %q", note)
	}

	// 2. Zero lite and zero hydrogen entries -> picks enabled catalog IsDefault model.
	ls.setModels([]lsclient.ModelInfo{
		{Label: "Claude Opus 5.5 (High)", ModelEnum: "MODEL_TEST_OPUS_HIGH", QuotaKnown: true, QuotaPct: 100},
		{Label: "Gemini 4 Neon (High)", ModelEnum: "MODEL_TEST_DEFAULT_NEON", IsDefault: true, QuotaKnown: true, QuotaPct: 80},
	})
	res, alias, note, err = ResolveLiteWithCascade(ctx, ls, "flash-lite")
	if err != nil || res.Enum != "MODEL_TEST_DEFAULT_NEON" || alias != "neon-high" || note == "" {
		t.Fatalf("expected fallback to catalog IsDefault MODEL_TEST_DEFAULT_NEON, got res=%+v alias=%q note=%q err=%v", res, alias, note, err)
	}

	// 3. Zero lite, zero hydrogen, no IsDefault -> picks first enabled Google model over Anthropic.
	ls.setModels([]lsclient.ModelInfo{
		{Label: "Claude Opus 5.5 (High)", ModelEnum: "MODEL_TEST_OPUS_HIGH", QuotaKnown: true, QuotaPct: 100},
		{Label: "Gemini 4 Argon (High)", ModelEnum: "MODEL_TEST_ARGON_HIGH", QuotaKnown: true, QuotaPct: 70},
	})
	res, alias, note, err = ResolveLiteWithCascade(ctx, ls, "flash-lite")
	if err != nil || res.Enum != "MODEL_TEST_ARGON_HIGH" || alias == "" || note == "" {
		t.Fatalf("expected fallback to first enabled Google model MODEL_TEST_ARGON_HIGH, got res=%+v alias=%q note=%q err=%v", res, alias, note, err)
	}

	// 4. All catalog entries disabled or empty -> returns error (never fabricates hardcoded enum).
	ls.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 4 Hydrogen (High)", ModelEnum: "MODEL_TEST_HYDROGEN_HIGH", Disabled: true},
	})
	if res, _, _, err := ResolveLiteWithCascade(ctx, ls, "flash-lite"); err == nil || res.Enum != "" {
		t.Fatalf("expected error when no enabled model exists, got res=%+v err=%v", res, err)
	}

	// 5. nil LS client -> explicit error, empty enum.
	if res, _, _, err := ResolveLiteWithCascade(ctx, nil, "flash-lite"); err == nil || res.Enum != "" {
		t.Fatalf("expected explicit error when ls==nil, got res=%+v err=%v", res, err)
	}
}

func TestAutoEscalation_LiveEnumRefreshAndNeverRawAliasPlanModel(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ls := newFakeSwarmLS()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)

	autoEsc := true
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Live Enum Refresh On Escalation",
		GoalPurpose:       "Verify escalation clears ModelEnum, resolves live wire enum before wake, and never sends raw alias slugs",
		CoordinatorConvID: "conv-esc-coord",
		AutoSettle:        true,
		AutoEscalate:      &autoEsc,
		MaxAutoRework:     3,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID
	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: "conv-esc-coord", Name: "w-esc", Role: RoleWorker,
		Model: "flash-lite", Brief: "Escalation target worker", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if w.ModelEnum != "MODEL_TEST_FLASH_LITE" {
		t.Fatalf("expected initial wire enum MODEL_TEST_FLASH_LITE, got %q", w.ModelEnum)
	}
	v, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: "conv-esc-coord", Name: "v1", Role: RoleVerifier,
		Model: "opus-high", Brief: "Verifier", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Direct check: NextEscalationTarget returns empty wire enum for logical aliases,
	//    and escalateMemberLocked records ModelRequested="flash-next" with ModelEnum=""
	//    and clean board text without empty "()".
	alias, nextEnum, nextLabel, nextFam, ok := NextEscalationTarget(w.ModelEnum, w.ModelLabel, w.ModelRequested, DefaultEscalationLadder)
	if !ok || alias != "flash-next" || nextEnum != "" || nextLabel != "Gemini Flash Next" || nextFam != "google" {
		t.Fatalf("NextEscalationTarget mismatch: alias=%q enum=%q label=%q fam=%q ok=%v", alias, nextEnum, nextLabel, nextFam, ok)
	}

	live, err := mgr.getLiveShallow(sid)
	if err != nil {
		t.Fatal(err)
	}
	live.mu.Lock()
	lbl, escOK := live.escalateMemberLocked("w-esc", "unit check empty enum")
	memAfterEsc := cloneMember(live.state.Members["w-esc"])
	live.mu.Unlock()
	if !escOK || lbl != "Gemini Flash Next" {
		t.Fatalf("escalateMemberLocked failed: lbl=%q ok=%v", lbl, escOK)
	}
	if memAfterEsc.ModelRequested != "flash-next" || memAfterEsc.ModelEnum != "" {
		t.Fatalf("expected escalateMemberLocked to set ModelRequested=flash-next and clear ModelEnum=\"\", got req=%q enum=%q",
			memAfterEsc.ModelRequested, memAfterEsc.ModelEnum)
	}
	unreadFalse := false
	board, err := mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: sid, CallerConvID: "conv-esc-coord", UnreadOnly: &unreadFalse, Kinds: []string{BoardKindSystem}})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range board.Entries {
		if e.Action == "model_escalated" && strings.Contains(e.Text, "()") {
			t.Fatalf("escalation board log must not print empty (): %q", e.Text)
		}
	}

	// 2. Wake delivery resolves "flash-next" live via ResolveModel outside ls.mu,
	//    sends real wire enum MODEL_TEST_FLASH_NEXT as PlanModel, and persists it onto mem.
	if _, err := mgr.CreateTask(CreateTaskRequest{SwarmID: sid, CallerConvID: "conv-esc-coord", Name: "t_esc", Purpose: "Test escalation", Witnesses: []string{"v1"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: "conv-esc-coord", TaskName: "t_esc", Assignee: "w-esc", Witnesses: []string{"v1"}}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	gotLiveWake := false
	for time.Now().Before(deadline) {
		for _, msg := range ls.sentFor(w.ConversationID) {
			if msg.PlanModel == "MODEL_TEST_FLASH_NEXT" {
				gotLiveWake = true
				break
			}
		}
		if gotLiveWake {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !gotLiveWake {
		t.Fatalf("expected wake delivery to resolve flash-next -> MODEL_TEST_FLASH_NEXT, sent=%+v calls=%v", ls.sentFor(w.ConversationID), ls.resolveCalls())
	}
	curSnap, _ := mgr.GetSwarm(sid)
	if curSnap.Members["w-esc"].ModelEnum != "MODEL_TEST_FLASH_NEXT" {
		t.Fatalf("expected resolved wire enum persisted onto w-esc, got %q", curSnap.Members["w-esc"].ModelEnum)
	}

	// 3. Failure path: inject ResolveModel error for next rung ("hydrogen-high").
	//    Trigger blocking dissent -> escalates w-esc to hydrogen-high (ModelEnum="") -> wake MUST omit PlanModel ("")
	//    and NEVER send the raw alias slug "hydrogen-high" (or stale MODEL_TEST_HYDROGEN_MED)!
	ls.setResolveErr("hydrogen-high", errors.New("simulated live catalog lookup failure"))
	beforeCount := len(ls.sentFor(w.ConversationID))
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: w.ConversationID, TaskName: "t_esc", Content: "attempt", Summary: "attempt"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: v.ConversationID, TaskName: "t_esc", Dissent: true, Assessment: "needs rework"}); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(ls.sentFor(w.ConversationID)) > beforeCount {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	sentAfter := ls.sentFor(w.ConversationID)
	if len(sentAfter) <= beforeCount {
		t.Fatalf("expected rework wake after dissent even when ResolveModel fails")
	}
	lastWake := sentAfter[len(sentAfter)-1]
	if lastWake.PlanModel != "" {
		t.Fatalf("expected omitted PlanModel (\"\") when ResolveModel fails for escalated alias, got %q (must never send raw alias slug or stale enum)", lastWake.PlanModel)
	}
	for _, msg := range sentAfter {
		if msg.PlanModel == "hydrogen-medium" || msg.PlanModel == "hydrogen-high" || msg.PlanModel == "neon-xhigh" || msg.PlanModel == "flash-lite" {
			t.Fatalf("raw alias slug %q was sent as PlanModel!", msg.PlanModel)
		}
	}
}
