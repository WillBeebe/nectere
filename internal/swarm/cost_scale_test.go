package swarm

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

func TestCostOptimalRoutingAndAutoEscalationLadder(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t)
	snap := h.initSwarm("conv-cost-coord", "Cost Ladder", "Cost routing & escalation", func(r *InitSwarmRequest) {
		r.AutoSettle, r.AutoDispatch, r.MaxAutoRework, r.DefaultWitnessStrategy, r.DefaultWitnessCount = true, boolPtr(true), 3, "cross_family", 2
	})
	wantTrue(t, snap.snap.AutoEscalate && strings.Join(snap.snap.EscalationLadder, ",") == "flash-lite,flash-next,alpha-high,pro-next", "InitSwarm ladder mismatch: %+v", snap.snap)
	if optOut := h.initSwarm("conv-optout", "OptOut", "OptOut", func(r *InitSwarmRequest) { r.AutoSettle, r.AutoEscalate = true, boolPtr(false) }); optOut.snap.AutoEscalate {
		t.Fatalf("explicit auto_escalate=false failed: %+v", optOut.snap)
	}
	var deps []PendingTaskDep
	noErr(t, json.Unmarshal([]byte(`["t_triv", {"task_name": "t_std", "outcome": "accepted"}]`), &deps), "unmarshal deps")
	wantTrue(t, len(deps) == 2 && deps[0].TaskName == "t_triv" && deps[1].TaskName == "t_std", "PendingTaskDep mismatch: %+v", deps)

	snap.spawnMixed(nil,
		SpawnMemberRequest{Name: "vo-1", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
		SpawnMemberRequest{Name: "vg-1", Role: RoleVerifier, Model: "flash-next", Brief: "v", StartParked: true},
		SpawnMemberRequest{Name: "w-lite", Role: RoleWorker, Model: "flash-lite", Brief: "w", StartParked: true},
		SpawnMemberRequest{Name: "w-next", Role: RoleWorker, Model: "flash-next", Brief: "w", StartParked: true},
		SpawnMemberRequest{Name: "w-alpha", Role: RoleWorker, Model: "alpha-high", Brief: "w", StartParked: true},
		SpawnMemberRequest{Name: "w-pro", Role: RoleWorker, Model: "pro-next", Brief: "w", StartParked: true},
	)
	snap.tasks(
		CreateTaskRequest{Name: "s0_triv", Purpose: "Trivial", CostTier: "trivial", DissentPolicy: "block"},
		CreateTaskRequest{Name: "s1_std", Purpose: "Standard", CostTier: "standard", DependsOn: []PendingTaskDep{{TaskName: "s0_triv"}}, DissentPolicy: "block"},
		CreateTaskRequest{Name: "s2_cplx", Purpose: "Complex", CostTier: "complex", DependsOn: []PendingTaskDep{{TaskName: "s1_std"}}, DissentPolicy: "block"},
		CreateTaskRequest{Name: "s3_crit", Purpose: "Critical", CostTier: "critical", DependsOn: []PendingTaskDep{{TaskName: "s2_cplx"}}, DissentPolicy: "block"},
	)
	snap.claim("s0_triv", "w-lite")
	for _, step := range []struct {
		wantGen   uint64
		wantAlias string
	}{{2, "flash-next"}, {3, "alpha-high"}, {4, "pro-next"}} {
		snap.report("w-lite", "s0_triv", "try", func(r *ReportWorkRequest) { r.Summary = "try" })
		snap.review("vo-1", "s0_triv", true, "fix")
		r := snap.review("vg-1", "s0_triv", false, "ok")
		wantTrue(t, r.Status == TaskStatusActive && r.Generation == step.wantGen, "expected gen=%d active, got status=%s gen=%d", step.wantGen, r.Status, r.Generation)
		wantEq(t, snap.state().Members["w-lite"].ModelRequested, step.wantAlias, "w-lite escalated")
	}
	for _, leg := range []struct{ w, done, next, wantAss string }{
		{"w-lite", "s0_triv", "s1_std", "w-next"}, {"w-next", "s1_std", "s2_cplx", "w-alpha"}, {"w-alpha", "s2_cplx", "s3_crit", "w-pro"}, {"w-pro", "s3_crit", "", ""},
	} {
		snap.report(leg.w, leg.done, "ok", func(r *ReportWorkRequest) { r.Summary = "ok" })
		snap.review("vo-1", leg.done, false, "ok")
		snap.review("vg-1", leg.done, false, "ok")
		if after := snap.state(); leg.next != "" {
			wantTrue(t, after.Tasks[leg.next].Status == TaskStatusActive && after.Tasks[leg.next].Assignee == leg.wantAss, "%s: status=%s assignee=%q, want active/%q", leg.next, after.Tasks[leg.next].Status, after.Tasks[leg.next].Assignee, leg.wantAss)
		}
	}
	wr, err := h.mgr.MarkWait(snap.id, "conv-cost-coord", WakeModeEvents)
	wantTrue(t, err == nil && !wr.Parked && strings.Contains(wr.Reason, "SWARM COMPLETE"), "MarkWait terminal: err=%v wr=%+v", err, wr)
}

func TestCrossFamilyWitnessRotatingBalance(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t, withNoLS())
	f := h.initSwarm("conv-rot-coord", "Rotating Balance", "Balanced witness rotation", func(r *InitSwarmRequest) {
		r.AutoSettle, r.DefaultWitnessStrategy, r.DefaultWitnessCount = true, "cross_family", 2
	})
	members := []SpawnMemberRequest{{Name: "w-1", Role: RoleWorker, Model: "flash-next", Brief: "w"}}
	for i := 1; i <= 4; i++ {
		s := string(rune('0' + i))
		members = append(members, SpawnMemberRequest{Name: "vo-" + s, Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true}, SpawnMemberRequest{Name: "vg-" + s, Role: RoleVerifier, Model: "flash-next", Brief: "v", StartParked: true})
	}
	f.spawnMixed(nil, members...)
	counts := make(map[string]int)
	for i := range 16 {
		tn := "seq_" + string(rune('a'+i))
		f.task(tn, "seq")
		claimed := f.claim(tn, "w-1")
		wantEq(t, len(claimed.RequiredWitnesses), 2, "RequiredWitnesses len")
		f.report("w-1", tn, "done", func(r *ReportWorkRequest) { r.Summary = "done" })
		for _, w := range claimed.RequiredWitnesses {
			counts[w]++
			f.review(w, tn, false, "ok")
		}
	}
	for _, v := range []string{"vo-1", "vo-2", "vo-3", "vo-4", "vg-1", "vg-2", "vg-3", "vg-4"} {
		wantEq(t, counts[v], 4, v)
	}
}

func TestWatchdogActiveLeaseIdleRecoveryAndEscalation(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t, withTiming(20*time.Millisecond, 10*time.Millisecond))
	h.mgr.SetActiveStallTimeoutForTests(40 * time.Millisecond)
	f := h.initSwarm("conv-act-coord", "Active Lease Recovery", "Recover IDLE flash-lite", func(r *InitSwarmRequest) {
		r.AutoSettle, r.AutoEscalate = true, boolPtr(true)
		// The fixture claims explicitly; periodic dispatch must not claim the same task.
		r.AutoDispatch = boolPtr(false)
	})
	wMem := spawnParked(f, "fl-stall", RoleWorker, "flash-lite")
	f.task("t_stall", "Run")
	f.claim("t_stall", "fl-stall")
	h.ls.setStatus(wMem.ConversationID, "CASCADE_RUN_STATUS_IDLE")

	waitFor(t, 2*time.Second, "watchdog recovery escalation to flash-next + ACTIVE LEASE RECOVERY wake", func() bool {
		if mem := f.state().Members["fl-stall"]; mem == nil || mem.EscalationRung < 1 {
			return false
		}
		return slices.ContainsFunc(h.ls.sentFor(wMem.ConversationID), func(msg lsclient.SendMessageParams) bool {
			return msg.PlanModel == synthCodeFlashNext && strings.Contains(msg.Prompt, "ACTIVE LEASE RECOVERY")
		})
	})
	expectSysEntry(t, f, "model_escalated", func(e BoardEntry) bool {
		return e.Meta["to_alias"] == "flash-next" && e.Meta["to_model"] == "Gemini Flash Next"
	}, "missing/unexpected model_escalated board entry")
}

func TestFamilyQuotaUnknownNotFrozenAndAIMD(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 7, 5, 0, 0, 0, time.UTC)
	qc := NewFamilyQuotaController(64)
	qc.SetClockForTests(func() time.Time { return now })
	wantTrue(t, qc.Window("google") == 16 && qc.Window("anthropic") == 16 && NewFamilyQuotaController(6).Window("google") == 3 && NewFamilyQuotaController(2).Window("google") == 2, "initWindow bounds mismatch")
	qc.UpdateFromModels([]lsclient.ModelInfo{{Label: "Gemini Beta (High)", ModelEnum: synthCodeBetaHigh}, {Label: "Claude Opus (High)", ModelEnum: synthCodeOpusHigh}})
	wantTrue(t, !qc.IsFrozen("google") && !qc.IsFrozen("anthropic") && qc.Window("google") == 16 && qc.Window("anthropic") == 16, "QuotaKnown=false must never freeze or shrink AIMD window")
	qc.Record429("google")
	wantEq(t, qc.Window("google"), 9, "first 429")
	for range 10 {
		qc.Record429("google")
	}
	wantEq(t, qc.Window("google"), 9, "2s cooldown")
	now = now.Add(2500 * time.Millisecond)
	qc.Record429("google")
	wantEq(t, qc.Window("google"), 5, "post-cooldown")
	for range 4 {
		wantTrue(t, qc.TryAcquire("google"), "TryAcquire google failed")
		qc.Release("google", false)
	}
	wantEq(t, qc.Window("google"), 6, "additive increase")
	now = now.Add(3 * time.Second)
	qc.UpdateFromModels([]lsclient.ModelInfo{{Label: "Gemini Beta (High)", ModelEnum: synthCodeBetaHigh, QuotaKnown: true, QuotaPct: 12}, {Label: "Claude Opus (High)", ModelEnum: synthCodeOpusHigh, QuotaKnown: true, QuotaPct: 1.5, ResetTime: now.Add(10 * time.Second).Format(time.RFC3339)}})
	wantTrue(t, qc.Window("google") == 6 && !qc.IsFrozen("google") && qc.IsFrozen("anthropic") && !qc.TryAcquire("anthropic"), "12%% above floor must not shrink window")
	qc.UpdateFromModels([]lsclient.ModelInfo{{Label: "Gemini Beta (High)", ModelEnum: synthCodeBetaHigh, QuotaKnown: true, QuotaPct: 3.5}, {Label: "Claude Opus (High)", ModelEnum: synthCodeOpusHigh, QuotaKnown: true, QuotaPct: 1.5, ResetTime: now.Add(10 * time.Second).Format(time.RFC3339)}})
	wantTrue(t, qc.Window("google") == 6 && !qc.IsFrozen("google") && qc.IsFrozen("anthropic") && !qc.TryAcquire("anthropic"), "default 0%% non-3P soft floor must keep google window at 6 while anthropic stays frozen")
	t.Setenv(EnvSoftQuotaFloorPct, "4")
	qc.UpdateFromModels([]lsclient.ModelInfo{{Label: "Gemini Beta (High)", ModelEnum: synthCodeBetaHigh, QuotaKnown: true, QuotaPct: 3.5}, {Label: "Claude Opus (High)", ModelEnum: synthCodeOpusHigh, QuotaKnown: true, QuotaPct: 1.5, ResetTime: now.Add(10 * time.Second).Format(time.RFC3339)}})
	wantTrue(t, qc.Window("google") == 3 && !qc.IsFrozen("google") && qc.IsFrozen("anthropic") && !qc.TryAcquire("anthropic"), "unexpected low-quota / freeze state under explicit 4%% soft floor")
	t.Setenv(EnvSoftQuotaFloorPct, "")
	for _, sc := range []struct{ cur, want string }{{"opus-high", "pro-next"}, {"opus-medium", "alpha-high"}, {"opus-low", "flash-next"}, {"alpha-high", ""}} {
		wantEq(t, SpilloverModel(sc.cur, "", qc), sc.want, sc.cur)
	}
	qc.MarkDeferred("anthropic")
	wantTrue(t, qc.HasWaiters(), "expected HasWaiters=true")
	qc.ClearDeferred("anthropic")
	wantTrue(t, !qc.HasWaiters(), "expected HasWaiters=false")
	now = now.Add(11 * time.Second)
	wantTrue(t, !qc.IsFrozen("anthropic") && qc.TryAcquire("anthropic"), "expected anthropic unfreeze after ResetTime")
	qc.Release("anthropic", false)
	qc.UpdateFromModels([]lsclient.ModelInfo{{Label: "Claude Opus (High)", ModelEnum: synthCodeOpusHigh, Disabled: true}})
	wantTrue(t, qc.IsFrozen("anthropic"), "Disabled should freeze anthropic")
	qc.UpdateFromModels([]lsclient.ModelInfo{{Label: "Gemini Beta (High)", ModelEnum: synthCodeBetaHigh, Disabled: true}})
	wantEq(t, SpilloverModel("opus-high", "", qc), "", "both frozen")
	for tier, want := range map[string]uint64{"trivial": 1, "tier1": 1, "standard": 2, "tier2": 2, "complex": 4, "tier3": 4, "critical": 8, "tier4": 8} {
		wantEq(t, CostTierWeight(tier), want, tier)
	}
	lt := NewLatencyTracker()
	lt.Record("google", time.Second)
	lt.Record("anthropic", 2500*time.Millisecond)
	wantTrue(t, lt.PreferTwoToOneAnthropic(3) && !lt.PreferTwoToOneAnthropic(2) &&
		lt.VerifierFamilyForSlot(0, 3) == "anthropic" && lt.VerifierFamilyForSlot(1, 3) == "anthropic" && lt.VerifierFamilyForSlot(2, 3) == "google" &&
		lt.Score("google", 0, 0) < lt.Score("google", 0, 10) && lt.Score("google", 0, 10) < lt.Score("google", 1, 0),
		"LatencyTracker EMA/2:1/Score check failed")
}

func TestSelectHighestLiteModel_ThinkingOrderAndNextGenPromotion(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	tiers := []lsclient.ModelInfo{
		{Label: "Gemini 3.5 Flash Lite (Low)", ModelEnum: "M_LOW", QuotaKnown: true, QuotaPct: 100},
		{Label: "Gemini 3.5 Flash Lite (Medium)", ModelEnum: "M_MED", QuotaKnown: true, QuotaPct: 100},
		{Label: "Gemini 3.5 Flash Lite", ModelEnum: "M_UNSUF", QuotaKnown: true, QuotaPct: 100},
		{Label: "Gemini 3.5 Flash Lite (High)", ModelEnum: "M_HIGH", QuotaKnown: true, QuotaPct: 100},
		{Label: "Gemini 3.5 Flash Lite (XHigh)", ModelEnum: "M_XHIGH", QuotaKnown: true, QuotaPct: 60},
	}
	best, ok := SelectHighestLiteModel(tiers, 5.0)
	wantTrue(t, ok && best.ModelEnum == "M_XHIGH", "expected XHigh, got %+v", best)
	tiers = append(tiers, lsclient.ModelInfo{Label: "Gemini 3.5 Flash Lite (Max)", ModelEnum: "M_MAX", QuotaKnown: true, QuotaPct: 50}, lsclient.ModelInfo{Label: "Gemini 3.5 Flash Lite (Highest)", ModelEnum: "M_HIGHEST", QuotaKnown: true, QuotaPct: 40})
	best, ok = SelectHighestLiteModel(tiers, 5.0)
	wantTrue(t, ok && best.ModelEnum == "M_HIGHEST", "expected Highest, got %+v", best)
	for label, want := range map[string]int{"Gemini 3.5 Flash Lite (Highest)": 6, "Gemini 3.5 Flash Lite (Max)": 5, "Gemini 3.5 Flash Lite (XHigh)": 4, "Gemini 3.5 Flash Lite (High)": 3, "Gemini 3.5 Flash Lite": 2, "Gemini 3.5 Flash Lite (Medium)": 1, "Gemini 3.5 Flash Lite (Low)": 0} {
		wantEq(t, liteThinkingScore(label), want, label)
	}
	gens := []lsclient.ModelInfo{
		{Label: "Gemini Flash Lite (Highest)", ModelEnum: "M_UNVER", QuotaKnown: true, QuotaPct: 100},
		{Label: "Gemini 3.5 Flash Lite (Highest)", ModelEnum: "M_35", QuotaKnown: true, QuotaPct: 100},
		{Label: "Gemini 4 Flash Lite (Low)", ModelEnum: "M_40", QuotaKnown: true, QuotaPct: 100},
		{Label: "Anthropic Nova-Lite (Highest)", ModelEnum: "M_NON_GEMINI", QuotaKnown: true, QuotaPct: 100},
	}
	best, ok = SelectHighestLiteModel(gens, 5.0)
	wantTrue(t, ok && best.ModelEnum == "M_40", "expected Gemini 4 Flash Lite, got %+v", best)
	gens = append(gens, lsclient.ModelInfo{Label: "Gemini Nova-Lite (Low)", ModelEnum: "M_NOVA", QuotaKnown: true, QuotaPct: 25})
	best, ok = SelectHighestLiteModel(gens, 5.0)
	wantTrue(t, ok && best.ModelEnum == "M_NOVA", "expected next-gen lite promotion, got %+v", best)
	best, ok = SelectHighestLiteModel([]lsclient.ModelInfo{{Label: "Gemini 3.5 Flash Lite (High)", ModelEnum: "M_EXHAUST", QuotaKnown: true, QuotaPct: 5}, {Label: "Gemini 3.5 Flash Lite", ModelEnum: "M_UNKNOWN"}}, 5.0)
	wantTrue(t, ok && best.ModelEnum == "M_UNKNOWN", "expected QuotaKnown=false selected, got %+v", best)
}

func TestResolveLiteWithCascade_SpilloverAndExplicitPins(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	for _, tc := range []struct {
		env  string
		want float64
	}{{"", DefaultLiteQuotaFloorPct}, {"not-a-float", DefaultLiteQuotaFloorPct}, {"-12", 0}, {"142", 100}, {"5", 5}} {
		t.Setenv(EnvLiteQuotaFloorPct, tc.env)
		wantEq(t, LiteQuotaFloorPct(), tc.want, tc.env)
	}
	ls := newFakeSwarmLS()
	// Explicit NECTERE_LITE_QUOTA_FLOOR_PCT=5 from the last table entry drives 5% spillover cases.
	for _, tc := range []struct {
		name, wantEnum, wantAl, wantNoteSub string
		wantEmptyNote                       bool
		models                              []lsclient.ModelInfo
	}{
		{"above_floor", synthCodeLite, "flash-lite", "", true, []lsclient.ModelInfo{mkInfo("Gemini 3.5 Flash Lite", synthCodeLite, 45), mkInfo("Gemini Flash Next", synthCodeFlashNext, 90)}},
		{"at_floor_spill", synthCodeFlashNext, "flash-next", "", false, []lsclient.ModelInfo{mkInfo("Gemini 3.5 Flash Lite", synthCodeLite, 5), mkInfo("Gemini Flash Next", synthCodeFlashNext, 80), mkInfo("Gemini Alpha (Medium)", synthCodeAlphaMed, 95)}},
		{"double_deplete", synthCodeAlphaMed, "alpha-medium", "", false, []lsclient.ModelInfo{mkInfo("Gemini 3.5 Flash Lite", synthCodeLite, 2), mkInfo("Gemini Flash Next", synthCodeFlashNext, 4), mkInfo("Gemini Alpha (Medium)", synthCodeAlphaMed, 75)}},
		{"disabled_lite", synthCodeFlashNext, "flash-next", "disabled", false, []lsclient.ModelInfo{{Label: "Gemini 3.5 Flash Lite", ModelEnum: synthCodeLite, Disabled: true}, mkInfo("Gemini Flash Next", synthCodeFlashNext, 60)}},
		{"quota_unknown_safe", synthCodeLite, "flash-lite", "", true, []lsclient.ModelInfo{mkInfo("Gemini 3.5 Flash Lite", synthCodeLite, -1), mkInfo("Gemini Flash Next", synthCodeFlashNext, 100)}},
		{"no_lite_catalog", synthCodeLite, "flash-lite", "", true, []lsclient.ModelInfo{mkInfo("Gemini Alpha (High)", synthCodeAlphaHigh, 100)}},
	} {
		ls.setModels(tc.models)
		res, al, note, err := ResolveLiteWithCascade(ctx, ls, "flash-lite")
		wantTrue(t, err == nil && res.Enum == tc.wantEnum && al == tc.wantAl && (!tc.wantEmptyNote || note == "") && (tc.wantEmptyNote || note != "") && (tc.wantNoteSub == "" || strings.Contains(strings.ToLower(note), tc.wantNoteSub)), "%s: got res=%+v al=%q note=%q err=%v", tc.name, res, al, note, err)
	}
	// Default 0% lite floor: 0.5% stays on flash-lite, 0% spills to flash-next.
	t.Setenv(EnvLiteQuotaFloorPct, "")
	ls.setModels([]lsclient.ModelInfo{mkInfo("Gemini 3.5 Flash Lite", synthCodeLite, 0.5), mkInfo("Gemini Flash Next", synthCodeFlashNext, 80)})
	if res, al, note, err := ResolveLiteWithCascade(ctx, ls, "flash-lite"); err != nil || res.Enum != synthCodeLite || al != "flash-lite" || note != "" {
		t.Fatalf("default 0%% lite floor at 0.5%% = (%+v,%q,%q,%v)", res, al, note, err)
	}
	ls.setModels([]lsclient.ModelInfo{mkInfo("Gemini 3.5 Flash Lite", synthCodeLite, 0), mkInfo("Gemini Flash Next", synthCodeFlashNext, 80)})
	if res, al, note, err := ResolveLiteWithCascade(ctx, ls, "flash-lite"); err != nil || res.Enum != synthCodeFlashNext || al != "flash-next" || note == "" {
		t.Fatalf("default 0%% lite floor at 0%% = (%+v,%q,%q,%v)", res, al, note, err)
	}
	for _, q := range []string{"flash-lite", "flash-lite-highest", "flash-lite-high", "lite", "  LITE  "} {
		wantTrue(t, IsLiteCascadeQuery(q), "IsLiteCascadeQuery(%q) = false", q)
	}
	for _, pin := range []string{"gemini-3.5-flash-lite", "flash-3.5-lite", synthCodeLite, "flash-next", synthCodeFlashNext} {
		wantTrue(t, !IsLiteCascadeQuery(pin), "IsLiteCascadeQuery(%q) = true", pin)
	}
	h := newCascadeHarness(t)
	h.ls.setModels([]lsclient.ModelInfo{mkInfo("Gemini 3.5 Flash Lite", synthCodeLite, 0), mkInfo("Gemini Flash Next", synthCodeFlashNext, 80)})
	f := h.initSwarm("c-pin", "Pin", "Pin")
	pinned := spawnParked(f, "w-pin", RoleWorker, "gemini-3.5-flash-lite", func(r *SpawnMemberRequest) { r.StrictModelPin = true })
	soft := spawnParked(f, "w-soft", RoleWorker, "gemini-3.5-flash-lite")
	cascaded := spawnParked(f, "w-casc", RoleWorker, "flash-lite")
	wantTrue(t, pinned.ModelEnum == synthCodeLite && pinned.ModelRequested == "gemini-3.5-flash-lite" && pinned.ExplicitModelPin && !pinned.AllowSpillover &&
		cascaded.ModelEnum == synthCodeFlashNext && cascaded.ModelRequested == "flash-next", "unexpected pin/cascade: pinned=%+v casc=%+v", pinned, cascaded)
	wantTrue(t, soft.ModelEnum == synthCodeFlashNext && soft.ModelRequested == "flash-next" && soft.ExplicitModelPin && soft.AllowSpillover, "expected bare concrete worker model to default to soft spillover: %+v", soft)
	expectSysEntry(t, f, "model_cascaded", func(e BoardEntry) bool { return strings.Contains(e.Text, "@w-casc") }, "expected BoardKindSystem model_cascaded for @w-casc")
	expectSysEntry(t, f, "model_cascaded", func(e BoardEntry) bool { return strings.Contains(e.Text, "@w-soft") }, "expected BoardKindSystem model_cascaded for @w-soft")
}

func TestSpilloverWorkerDissentJumpsToComplexTier(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t)
	h.ls.setModels([]lsclient.ModelInfo{mkInfo("Gemini 3.5 Flash Lite", synthCodeLite, 0), mkInfo("Gemini Flash Next", synthCodeFlashNext, 90), mkInfo("Gemini Alpha (Medium)", synthCodeAlphaMed, 90), mkInfo("Gemini Alpha (High)", synthCodeAlphaHigh, 90)})
	f := h.initSwarm("c-sp", "SpillDissent", "SpillDissent", func(r *InitSwarmRequest) {
		r.AutoSettle, r.AutoEscalate, r.MaxAutoRework = true, boolPtr(true), 2
		// This test claims explicitly; automatic dispatch would race that
		// claim once the parked worker sees the new task.
		r.AutoDispatch = boolPtr(false)
	})
	w := spawnParked(f, "w-spill", RoleWorker, "flash-lite")
	wantTrue(t, w.ModelRequested == "flash-next" && w.ModelEnum == synthCodeFlashNext && w.EscalationRung == 0, "unexpected spillover worker: %+v", w)
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("t_sp", "Test", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t_sp", "w-spill", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })
	f.report("w-spill", "t_sp", "bad", func(r *ReportWorkRequest) { r.Summary = "bad" })
	f.review("v1", "t_sp", true, "defect")
	if cur := f.state(); cur.Members["w-spill"].ModelRequested != "alpha-high" || cur.Members["w-spill"].ModelEnum != synthCodeAlphaHigh || cur.Members["w-spill"].EscalationRung != 1 {
		t.Fatalf("expected jump to alpha-high rung 1, got %+v", cur.Members["w-spill"])
	}
}

func TestResolveAutoModel_TaskCostTierAndPrefixInference(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	for _, tc := range []struct {
		role, tier  string
		width, slot int
		want        string
	}{
		{RoleWorker, "trivial", 2, 0, "flash-lite"}, {RoleWorker, "standard", 2, 0, "flash-next"}, {RoleWorker, "critical", 2, 0, "pro-next"},
		{RoleWorker, "complex", 3, 0, "pro-next"}, {RoleWorker, "complex", 6, 0, "flash-next"}, {RoleWorker, "", 3, 0, "flash-next"}, {RoleWorker, "", 6, 0, "flash-next"},
		{RoleVerifier, "trivial", 2, 0, "opus-low"}, {RoleVerifier, "trivial", 2, 1, "flash-next"}, {RoleVerifier, "standard", 2, 0, "opus-low"}, {RoleVerifier, "standard", 2, 1, "flash-next"},
		{RoleVerifier, "complex", 2, 0, "opus-medium"}, {RoleVerifier, "complex", 2, 1, "flash-next"}, {RoleVerifier, "critical", 2, 0, "opus-high"}, {RoleVerifier, "critical", 2, 1, "pro-next"},
		{RoleVerifier, "", 2, 0, "opus-low"}, {RoleVerifier, "", 2, 1, "flash-next"},
	} {
		wantEq(t, resolveAutoModel(tc.role, tc.width, tc.slot, tc.tier), tc.want, tc.role+":"+tc.tier)
	}
	h := newCascadeHarness(t)
	h.ls.setModels(makeCatalogWith(time.Now(), map[string]float64{synthBucketAlpha: 95}))
	f := h.initSwarm("c-auto", "AutoTier", "AutoTier")
	f.tasks(
		CreateTaskRequest{Name: "scout_a", Purpose: "A", CostTier: "trivial"}, CreateTaskRequest{Name: "scout_b", Purpose: "B", CostTier: "trivial"},
		CreateTaskRequest{Name: "std_1", Purpose: "S", CostTier: "standard"}, CreateTaskRequest{Name: "mix_1", Purpose: "M1", CostTier: "trivial"},
		CreateTaskRequest{Name: "mix_2", Purpose: "M2", CostTier: "complex"}, CreateTaskRequest{Name: "untyped_1", Purpose: "U"},
	)
	wStd := f.spawn("w-std", RoleWorker, "auto", func(r *SpawnMemberRequest) { r.TaskName = "std_1" })
	scouts, _ := h.mgr.SpawnMemberBatch(h.ctx, SpawnMemberBatchRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "scout", N: 2, Role: RoleWorker, Model: "auto", TaskPrefix: "scout_", Brief: "s", StartParked: true})
	mixed := f.spawnMixed(nil, SpawnMemberRequest{Name: "w-mix", Role: RoleWorker, Model: "auto", TaskPrefix: "mix_", Brief: "m", StartParked: true}, SpawnMemberRequest{Name: "w-untyped", Role: RoleWorker, Model: "auto", TaskName: "untyped_1", Brief: "u"})
	wantEq(t, wStd.ModelRequested, "flash-next", "wStd")
	for _, s := range scouts {
		wantEq(t, s.ModelRequested, "flash-lite", s.Name)
	}
	for _, m := range mixed {
		wantEq(t, m.ModelRequested, "flash-next", m.Name)
	}
}

func TestRecoverStalledActiveTask_QuotaCascadeVsCapabilityEscalation(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	for _, tc := range []struct {
		name, wantAction             string
		depleteQuota, noEscRungCheck bool
	}{{"quota_cascade", "model_cascaded", true, true}, {"capability_escalation", "model_escalated", false, false}} {
		t.Run(tc.name, func(t *testing.T) {
			h := newCascadeHarness(t, withTiming(20*time.Millisecond, 10*time.Millisecond))
			h.ls.setModels([]lsclient.ModelInfo{mkInfo("Gemini 3.5 Flash Lite", synthCodeLite, 80), mkInfo("Gemini Flash Next", synthCodeFlashNext, 90)})
			h.mgr.SetActiveStallTimeoutForTests(150 * time.Millisecond)
			f := h.initSwarm("c-sq", tc.name, tc.name, func(r *InitSwarmRequest) {
				r.AutoSettle, r.AutoEscalate = true, boolPtr(true)
				// Keep watchdog recovery live while the fixture owns the initial claim.
				r.AutoDispatch = boolPtr(false)
			})
			w := spawnParked(f, "fl", RoleWorker, "flash-lite")
			f.task("t_sq", "Work")
			f.claim("t_sq", "fl")
			if tc.depleteQuota {
				h.ls.setModels([]lsclient.ModelInfo{mkInfo("Gemini 3.5 Flash Lite", synthCodeLite, 0), mkInfo("Gemini Flash Next", synthCodeFlashNext, 90)})
			}
			h.ls.setStatus(w.ConversationID, "CASCADE_RUN_STATUS_IDLE")
			waitFor(t, 3*time.Second, tc.name+" recovery", func() bool {
				cur := f.state()
				mem := cur.Members["fl"]
				if !tc.noEscRungCheck {
					return mem != nil && mem.EscalationRung >= 1 && (mem.EscalationRung > 1 || mem.ModelEnum == synthCodeFlashNext)
				}
				if mem.ModelRequested == "flash-next" && mem.ModelEnum == synthCodeFlashNext {
					wantEq(t, mem.EscalationRung, 0, "quota cascade EscalationRung")
					return slices.ContainsFunc(cur.Attention, func(ev AttentionEvent) bool {
						return ev.Kind == "model_cascaded" && ev.MemberName == "fl"
					})
				}
				return false
			})
			unreadFalse := false
			board, _ := h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: f.coordConv, UnreadOnly: &unreadFalse, Kinds: []string{BoardKindSystem}})
			var first *BoardEntry
			for i := range board.Entries {
				e := &board.Entries[i]
				wantTrue(t, tc.noEscRungCheck || e.Action != "model_cascaded", "healthy stall triggered model_cascaded: %+v", e)
				if e.Action == tc.wantAction && first == nil {
					first = e
				}
			}
			wantTrue(t, first != nil && (tc.noEscRungCheck || (first.Meta["to_alias"] == "flash-next" && first.Meta["to_model"] == "Gemini Flash Next")), "missing/unexpected %s board entry: %+v", tc.wantAction, first)
		})
	}
}

func TestLiteHelpers_SuggestRoleTagNormalizeFamily(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	for _, pfx := range []string{"scout_", "explore_", "inv_", "inventory_", "sum_", "summary_", "extract_", "lint_", "index_", "map_", "triage_", "catalog_"} {
		if !SuggestLiteCostTier(pfx+"task", "some purpose") {
			t.Fatalf("SuggestLiteCostTier(%q) = false", pfx+"task")
		}
	}
	if SuggestLiteCostTier("impl_auth", "implement oauth") {
		t.Fatal("SuggestLiteCostTier(impl_auth) = true")
	}
	for _, tc := range []struct {
		m    lsclient.ModelInfo
		want string
	}{
		{lsclient.ModelInfo{Label: "Gemini 3.5 Flash Lite", ModelEnum: synthCodeLite}, "trivial · primary lite"},
		{lsclient.ModelInfo{Label: "Gemini Nova-Lite (High)", ModelEnum: "MODEL_NOVA_1"}, "trivial · primary lite"},
		{lsclient.ModelInfo{Label: "Google Pulse-Lite (Medium)", ModelEnum: "MODEL_PULSE_1"}, "trivial · primary lite"},
		{lsclient.ModelInfo{Label: "Gemini Flash Next", ModelEnum: synthCodeFlashNext}, "standard · primary flash"},
		{lsclient.ModelInfo{Label: "Gemini Alpha (Medium)", ModelEnum: synthCodeAlphaMed}, "standard"},
		{lsclient.ModelInfo{Label: "Gemini Alpha (High)", ModelEnum: synthCodeAlphaHigh}, "complex"},
		{lsclient.ModelInfo{Label: "Gemini Alpha (XHigh)", ModelEnum: synthCodeAlphaXHigh}, "complex/critical · call-metered flash trust"},
		{lsclient.ModelInfo{Label: "alpha-xhigh"}, "complex/critical · call-metered flash trust"},
		{lsclient.ModelInfo{Label: "Gemini Pro Next", ModelEnum: synthCodeProNext}, "complex/critical · primary pro next"},
	} {
		if got := ModelRoleTag(tc.m); got != tc.want {
			t.Fatalf("ModelRoleTag(%+v) = %q, want %q", tc.m, got, tc.want)
		}
	}
	for _, alias := range []string{"explore", "exploratory", "scout", "summary", "summarize", "extract", "triage", "fast", "simple", "boilerplate", "lint"} {
		if got := NormalizeCostTier(alias); got != CostTierTrivial {
			t.Fatalf("NormalizeCostTier(%q) = %q", alias, got)
		}
	}
	if ModelForCostTier(CostTierStandard) != "flash-next" || inferModelFamily("Gemini Nova-Lite (High)", "MODEL_NOVA_1", "") != "google" {
		t.Fatal("ModelForCostTier/inferModelFamily check failed")
	}
}

func TestNextGenLite_MatcherAutoPromotion(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	for _, token := range []string{"nova-lite", "pulse-lite", "4.0-flash-lite", "4-flash-lite"} {
		if InferModelCostRank("", "", token) != 1 || !IsNextGenLiteModel(lsclient.ModelInfo{Label: "Gemini Next", ModelEnum: "MODEL_" + strings.ToUpper(token), AliasHints: []string{token}}) {
			t.Fatalf("next-gen lite check failed for %q", token)
		}
	}
	for _, nonNG := range []lsclient.ModelInfo{{Label: "Gemini 3.5 Flash Lite", ModelEnum: synthCodeLite}, {Label: "Gemini Flash Next", ModelEnum: synthCodeFlashNext}, {Label: "Anthropic Nova-Lite (Highest)", ModelEnum: "M_NON_GEMINI"}} {
		if IsNextGenLiteModel(nonNG) {
			t.Fatalf("IsNextGenLiteModel(%+v) = true", nonNG)
		}
	}
	baseHighest := lsclient.ModelInfo{Label: "Gemini 3.5 Flash Lite (Highest)", ModelEnum: synthCodeLite, QuotaKnown: true, QuotaPct: 100}
	for _, cand := range []lsclient.ModelInfo{
		{Label: "Gemini Nova-Lite (Low)", ModelEnum: "MODEL_NOVA_1", QuotaKnown: true, QuotaPct: 20},
		{Label: "Google Pulse-Lite (Low)", ModelEnum: "MODEL_PULSE_1", QuotaKnown: true, QuotaPct: 20},
		{Label: "Gemini 4.0 Flash Lite (Low)", ModelEnum: "MODEL_4_0_FL", AliasHints: []string{"4.0-flash-lite"}, QuotaKnown: true, QuotaPct: 20},
		{Label: "Flash Lite Next", ModelEnum: "4-flash-lite", QuotaKnown: true, QuotaPct: 20},
	} {
		if best, ok := SelectHighestLiteModel([]lsclient.ModelInfo{baseHighest, cand}, 5.0); !ok || best.ModelEnum != cand.ModelEnum {
			t.Fatalf("expected %s to outrank base Flash Lite Highest, got %+v", cand.ModelEnum, best)
		}
	}
	if bestFB, okFB := SelectHighestLiteModel([]lsclient.ModelInfo{baseHighest, {Label: "Gemini Nova-Lite (Highest)", ModelEnum: "MODEL_NOVA_DIS", Disabled: true, QuotaKnown: true, QuotaPct: 100}, {Label: "Google Pulse-Lite (Highest)", ModelEnum: "MODEL_PULSE_LOW", QuotaKnown: true, QuotaPct: 3}}, 5.0); !okFB || bestFB.ModelEnum != synthCodeLite {
		t.Fatalf("expected fallback to %s, got %+v", synthCodeLite, bestFB)
	}
	ls := newFakeSwarmLS()
	ls.setModels([]lsclient.ModelInfo{baseHighest, {Label: "Google Pulse-Lite (Medium)", ModelEnum: "MODEL_PULSE_LIVE", QuotaKnown: true, QuotaPct: 85}})
	if res, al, note, err := ResolveLiteWithCascade(context.Background(), ls, "flash-lite"); err != nil || res.Enum != "MODEL_PULSE_LIVE" || al != "flash-lite" || note != "" {
		t.Fatalf("ResolveLiteWithCascade Pulse-Lite: res=%+v al=%q note=%q err=%v", res, al, note, err)
	}
}

func TestSuggestAutoTaskCostTier_MutatingStandardAndComplexCore(t *testing.T) {
	for _, tc := range []struct {
		taskName, purpose, want string
		readOnly                bool
	}{
		{"implement_helper", "Add helper function", CostTierStandard, false}, {"fix_typo", "Fix minor typo in README", CostTierStandard, false},
		{"add_metrics", "Add counter for task retries", CostTierStandard, false}, {"update_config", "Update default timeout", CostTierStandard, false},
		{"patch_handler", "Patch edge case in handler", CostTierStandard, false}, {"impl_core", "Implement core routing logic", "", false},
		{"fix_auth_bug", "Fix OAuth token refresh", "", false}, {"refactor_engine", "Refactor swarm engine", "", false},
		{"audit_logs", "Inspect recent logs", CostTierTrivial, false}, {"implement_helper", "Add helper function", CostTierTrivial, true},
	} {
		if got := SuggestAutoTaskCostTier(tc.taskName, tc.purpose, tc.readOnly); got != tc.want {
			t.Fatalf("SuggestAutoTaskCostTier(%q,%q,%v) = %q, want %q", tc.taskName, tc.purpose, tc.readOnly, got, tc.want)
		}
	}
}
