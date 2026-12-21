package swarm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/swarm/runtime/host"
	"github.com/WillBeebe/nexum/v3/nex"
)

type annealLS struct {
	*testFakeLS
	extraResolve map[string]lsclient.ResolvedModel
}

func (a *annealLS) ResolveModel(ctx context.Context, query string) (lsclient.ResolvedModel, error) {
	a.mu.Lock()
	r, ok := a.extraResolve[strings.ToLower(strings.TrimSpace(query))]
	a.mu.Unlock()
	if ok {
		return r, nil
	}
	return a.testFakeLS.ResolveModel(ctx, query)
}

func (a *annealLS) GetAllCascadeTrajectoriesFresh(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return a.GetAllCascadeTrajectories(ctx)
}

func newAnnealHarness(t *testing.T) (*testHarness, *annealLS) {
	t.Helper()
	withSyntheticMultiBucketProfile(t)
	if baseGuide, err := modelguide.BuiltinCatalog(); err == nil {
		prevGuide := modelguide.Active()
		modelguide.SetActive(baseGuide)
		t.Cleanup(func() { modelguide.SetActive(prevGuide) })
	}
	if baseTaper, err := modeltaper.BuiltinCatalog(); err == nil {
		prevTaper := modeltaper.Active()
		modeltaper.SetActive(baseTaper)
		t.Cleanup(func() { modeltaper.SetActive(prevTaper) })
	}
	als := &annealLS{testFakeLS: newTestFakeLS(), extraResolve: make(map[string]lsclient.ResolvedModel)}
	als.setModels(makeCatalogWith(time.Now().UTC(), map[string]float64{synthBucketAlpha: 95}))
	mgr := newCascadeMgr(t, als)
	// Active tapering takes precedence over the legacy annealing ladder.
	mgr.SetDynamicModelPolicy(&DynamicModelPolicy{Mode: TaperModeOff})
	mgr.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)
	return &testHarness{t: t, ctx: context.Background(), ls: als.testFakeLS, mgr: mgr}, als
}

func pastCooldown(ls *liveSwarm, memberName string) {
	ls.mu.Lock()
	if ls.aggregate.HasMember(memberName) {
		editMemberFixtureLocked(ls, memberName, func(m *MemberRecord) { m.LastModelSwitchAt = time.Now().UTC().Add(-5 * time.Minute) })
	}
	ls.mu.Unlock()
}

func mustTryAnneal(manager *Manager, ls *liveSwarm, member, taskName, reason string) (bool, string, *MemberRecord) {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	ok, trig := manager.tryAnnealMemberModelLocked(ls, ls.aggregate.Member(member), taskName, reason)
	return ok, trig, cloneMember(ls.aggregate.Member(member))
}

func TestAnnealingConfigDefaultsAndCloneMember(t *testing.T) {
	h, _ := newAnnealHarness(t)
	for _, tc := range []struct {
		name, mode string
		autoSettle bool
		decayPtr   *bool
		wantMode   string
		wantDecay  bool
		wantWTU    int
		wantErr    bool
	}{
		{"balanced_default", "", true, nil, AnnealingModeBalanced, true, DefaultWTUOffloadCtxTokens, false},
		{"no_decay", "", true, boolPtr(false), AnnealingModeBalanced, false, DefaultWTUOffloadCtxTokens, false},
		{"explicit_off", AnnealingModeOff, true, nil, AnnealingModeOff, false, 0, false},
		{"aggressive", AnnealingModeAggressive, false, nil, AnnealingModeAggressive, true, AggressiveWTUOffloadCtxTokens, false},
		{"invalid_mode", "hyperdrive", false, nil, "", false, 0, true},
	} {
		s, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{Title: tc.name, GoalPurpose: tc.name, CoordinatorConvID: "coord-" + tc.name, AutoSettle: tc.autoSettle, AnnealingMode: tc.mode, AutoDepthDecay: tc.decayPtr})
		wantTrue(t, (err != nil) == tc.wantErr, "%s: err=%v wantErr=%v", tc.name, err, tc.wantErr)
		if err == nil {
			wantTrue(t, s.AnnealingMode == tc.wantMode && s.AutoDepthDecay == tc.wantDecay && s.WTUOffloadCtxTokens == tc.wantWTU, "%s: got (%q,%v,%d)", tc.name, s.AnnealingMode, s.AutoDepthDecay, s.WTUOffloadCtxTokens)
		}
	}
	orig := &MemberRecord{Name: "w-clone", Role: RoleWorker, AllowSpillover: true, AnnealingMode: AnnealingModeBalanced, InitialModel: synthCodeAlphaXHigh, AnnealStep: 2, AnnealedFrom: synthCodeAlphaHigh, AnnealBlockedGen: 3, TasksCompleted: 4, ContractPosted: true, StepAnnealEligible: true, ExplicitModelPin: true}
	if cp := cloneMember(orig); cp == nil || cp == orig || !cp.AllowSpillover || cp.AnnealingMode != orig.AnnealingMode || cp.InitialModel != orig.InitialModel || cp.AnnealStep != 2 || cp.AnnealedFrom != orig.AnnealedFrom || cp.AnnealBlockedGen != 3 || cp.TasksCompleted != 4 || !cp.ContractPosted || !cp.StepAnnealEligible || !cp.ExplicitModelPin {
		t.Fatalf("cloneMember did not preserve annealing fields: %+v", cp)
	}
	f := h.initSwarm("conv-pin", "Pin", "Pin", func(r *InitSwarmRequest) { r.AutoSettle = true })
	wAuto := spawnParked(f, "w-auto", RoleWorker, "auto")
	wPin := spawnParked(f, "w-pin", RoleWorker, "alpha-high")
	wantTrue(t, !wAuto.ExplicitModelPin && wAuto.InitialModel != "" && wPin.ExplicitModelPin, "ExplicitModelPin mismatch: auto=(%v,%q) pin=%v", wAuto.ExplicitModelPin, wAuto.InitialModel, wPin.ExplicitModelPin)
}

func TestResolveAutoModel_TierMatchedVerifiersAndNarrowWorkers(t *testing.T) {
	h, als := newAnnealHarness(t)
	freshLT := NewLatencyTracker()
	for _, tc := range []struct {
		role, qc, tier string
		width, slot    int
		ro             bool
		want           string
	}{
		{RoleVerifier, QuotaClassVerifier, CostTierTrivial, 2, 1, false, "flash-next"},
		{RoleVerifier, QuotaClassVerifier, CostTierStandard, 2, 1, false, "flash-next"},
		{RoleVerifier, QuotaClassVerifier, CostTierComplex, 2, 1, false, "flash-next"},
		{RoleVerifier, QuotaClassVerifier, CostTierCritical, 2, 1, false, "pro-next"},
		{RoleVerifier, QuotaClassVerifier, "", 2, 1, false, "flash-next"},
		{RoleVerifier, QuotaClassVerifier, CostTierTrivial, 2, 0, false, "opus-low"},
		{RoleVerifier, QuotaClassVerifier, CostTierStandard, 2, 0, false, "opus-low"},
		{RoleVerifier, QuotaClassVerifier, CostTierComplex, 2, 0, false, "opus-medium"},
		{RoleVerifier, QuotaClassVerifier, CostTierCritical, 2, 0, false, "opus-high"},
		{RoleVerifier, QuotaClassVerifier, "", 2, 0, false, "opus-low"},
		{RoleWorker, QuotaClassWorker, CostTierTrivial, 2, 0, false, "flash-lite"},
		{RoleWorker, QuotaClassWorker, CostTierStandard, 2, 0, false, "flash-next"},
		{RoleWorker, QuotaClassWorker, CostTierCritical, 8, 0, false, "pro-next"},
		{RoleWorker, QuotaClassWorker, CostTierComplex, 2, 0, false, "pro-next"},
		{RoleWorker, QuotaClassWorker, CostTierComplex, 5, 0, false, "pro-next"},
		{RoleWorker, QuotaClassWorker, CostTierComplex, 6, 0, false, "flash-next"},
		{RoleWorker, QuotaClassWorker, CostTierComplex, 10, 0, false, "flash-next"},
		{RoleWorker, QuotaClassWorker, "", 1, 0, false, "flash-next"},
		{RoleWorker, QuotaClassWorker, "", 6, 0, false, "flash-next"},
		{RoleWorker, QuotaClassComplex, "", 3, 0, false, "pro-next"},
		{RoleWorker, QuotaClassComplex, "", 6, 0, false, "flash-next"},
		{RoleWorker, QuotaClassWorker, "", 2, 0, true, "flash-lite"},
		{RoleVerifier, QuotaClassVerifier, "", 2, 1, true, "flash-next"},
	} {
		wantEq(t, resolveAutoModelWithReadOnly(tc.role, tc.qc, tc.width, tc.slot, 2, tc.tier, tc.ro, freshLT), tc.want, fmt.Sprintf("resolveAuto(%s,%s,w=%d,slot=%d,tier=%q,ro=%v)", tc.role, tc.qc, tc.width, tc.slot, tc.tier, tc.ro))
	}
	for range 2 {
		h.mgr.latencyTracker.Record("anthropic", 9*time.Second)
		h.mgr.latencyTracker.Record("google", 1200*time.Millisecond)
	}
	wantTrue(t, h.mgr.latencyTracker.PreferTwoToOneAnthropic(3) &&
		resolveAutoModelWithQuotaClass(RoleVerifier, QuotaClassVerifier, 2, 1, 3, CostTierComplex, h.mgr.latencyTracker) == "opus-medium" &&
		resolveAutoModelWithQuotaClass(RoleVerifier, QuotaClassVerifier, 2, 2, 3, CostTierComplex, h.mgr.latencyTracker) == "flash-next",
		"PreferTwoToOneAnthropic(3) slot routing mismatch")
	fExh := h.initSwarm("conv-3p-exh", "3P Exhausted", "3P fallback", func(r *InitSwarmRequest) { r.AutoSettle = true })
	als.locked(func() { setBucketQuota(als.models, synthBucket3P, 1.0, time.Now().Add(time.Hour)) })
	if vExh := spawnParked(fExh, "vexh", RoleVerifier, "auto"); vExh.ModelFamily == "anthropic" || strings.Contains(strings.ToLower(vExh.ModelLabel), "opus") {
		t.Errorf("expected 3P exhausted fallback to Google, got %+v", vExh)
	}
}

func TestSpatialAutoDepthDecayAndGrantEnforcement(t *testing.T) {
	h, _ := newAnnealHarness(t)
	f0 := h.initSwarm("conv-depth-root", "Depth Root", "AutoDepthDecay", func(r *InitSwarmRequest) {
		r.AutoSettle, r.AutoDispatch, r.Recursion = true, boolPtr(false), &RecursionPolicy{MaxDepth: 5, MaxChildrenPerNode: 5, MaxActiveSwarms: 16}
	})
	wantTrue(t, f0.snap.AutoDepthDecay && f0.snap.AnnealingMode == AnnealingModeBalanced, "InitSwarm root: %+v", f0.snap)
	sproutChild := func(parent *swarmFixture, wName, wModel, verModel, tName, path, title string, readOnly bool, rec *RecursionPolicy) (*swarmFixture, *MemberRecord) {
		w := spawnParked(parent, wName, RoleWorker, wModel)
		var wits []string
		if verModel != "" {
			vName := "v-" + tName
			spawnParked(parent, vName, RoleVerifier, verModel)
			wits = []string{vName}
		}
		parent.task(tName, title, func(r *CreateTaskRequest) {
			r.ReadOnly = readOnly
			if readOnly {
				r.CostTier, r.ReadPaths = CostTierTrivial, []string{path}
			} else {
				r.OwnedPaths = []string{path}
			}
		})
		parent.claim(tName, wName, func(r *ClaimTaskRequest) { r.Witnesses = wits })
		child := parent.sprout(wName, tName, title, func(r *InitSwarmRequest) { r.ReadOnly, r.Recursion = readOnly, rec })
		return child, w
	}

	f1, w0 := sproutChild(f0, "w0", "pro-next", "", "t0", "p/**", "D1", false, nil)
	wantTrue(t, f1.snap.Recursion != nil && f1.snap.Recursion.MaxCostTierRank == 3 && f1.snap.Lineage.DelegationGrant.Policy.MaxCostTierRank == 3, "depth 1 cap = %+v", f1.snap.Recursion)
	if _, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{SwarmID: f1.id, CallerConvID: w0.ConversationID, Name: "w1-big", Role: RoleWorker, Model: "pro-next", StartParked: true, Brief: "over"}); err == nil {
		t.Fatal("expected rank-4 worker in rank-3 child to fail")
	}
	w1 := spawnParked(f1, "w1", RoleWorker, "auto")
	wantTrue(t, InferModelCostRank(w1.ModelLabel, w1.ModelEnum, w1.ModelRequested) <= 3, "d1 auto worker rank > 3")
	f2, _ := sproutChild(f1, "w1p", "auto", "alpha-high", "t1", "p/sub/**", "D2", false, nil)
	w2 := spawnParked(f2, "w2", RoleWorker, "auto")
	f3, _ := sproutChild(f2, "w2p", "auto", "flash-next", "t2", "p/sub/leaf/**", "D3", false, nil)
	fRO, _ := sproutChild(f0, "wro", "alpha-high", "", "t_ro", "docs/**", "RO", true, nil)
	fOv, _ := sproutChild(f0, "wov", "alpha-high", "", "t_ov", "ov/**", "Override", false, &RecursionPolicy{MaxDepth: 5, MaxCostTierRank: 4})
	for name, tc := range map[string]struct {
		s    *SwarmSnapshot
		want int
	}{"d2": {f2.snap, 2}, "d3": {f3.snap, 2}, "ro": {fRO.snap, 1}, "override": {fOv.snap, 4}} {
		wantTrue(t, tc.s.Recursion != nil && tc.s.Recursion.MaxCostTierRank == tc.want, "%s cap = %+v, want %d", name, tc.s.Recursion, tc.want)
	}
	wantTrue(t, InferModelCostRank(w2.ModelLabel, w2.ModelEnum, w2.ModelRequested) <= 2, "d2 auto worker rank > 2")
	rep := f0.verifyTree(false)
	wantTrue(t, rep.GoalPlanVerified && rep.DelegationVerified && rep.CrossTreeIndependent, "VerifySwarmTree failed: %+v", rep)
	fND := h.initSwarm("conv-nd", "NoDecay", "NoDecay", func(r *InitSwarmRequest) {
		r.AutoSettle, r.AutoDispatch, r.AutoDepthDecay = true, boolPtr(false), boolPtr(false)
	})
	cND, _ := sproutChild(fND, "wnd", "pro-next", "", "tnd", "nd/**", "NoDecayChild", false, nil)
	wantTrue(t, cND.snap.Recursion == nil || cND.snap.Recursion.MaxCostTierRank == 0, "expected MaxCostTierRank=0 when AutoDepthDecay=false")
}

func TestThermostatTriggersAndSafeBoundaryApplication(t *testing.T) {
	t.Run("ContractPosted_TasksCompleted_ClaimNextReady", func(t *testing.T) {
		h, als := newAnnealHarness(t)
		// Exercise the dispatch triggered by WitnessReview in isolation. The
		// periodic sweep can otherwise race the wait and settlement below.
		h.mgr.promptSupervisor.Stop()
		f := h.initSwarm("conv-thermo-1", "Thermo", "Triggers", func(r *InitSwarmRequest) { r.AutoSettle, r.AutoDispatch = true, boolPtr(false) })
		ls := f.live()
		w1 := spawnParked(f, "w1", RoleWorker, "auto", func(r *SpawnMemberRequest) { r.QuotaClass = QuotaClassComplex })
		w2 := spawnParked(f, "w2", RoleWorker, "auto", func(r *SpawnMemberRequest) { r.QuotaClass = QuotaClassComplex })
		spawnParked(f, "wpin", RoleWorker, "alpha-xhigh", func(r *SpawnMemberRequest) { r.TaskPrefix = "pin_only_" })
		spawnParked(f, "ver1", RoleVerifier, "auto")
		for _, bb := range []struct{ who, kind, title string }{{"w1", BlackboardKindContract, "v1 schema"}, {"w2", BlackboardKindInterfaceReservation, "lock iface"}, {"ver1", BlackboardKindContract, "verifier note"}} {
			noErr(t, drop(h.mgr.PutBlackboardEntry(h.ctx, PutBlackboardRequest{SwarmID: f.id, CallerConvID: f.conv(bb.who), Kind: bb.kind, Domain: "api", Title: bb.title, Body: "b"})), "PutBlackboardEntry")
		}
		sc := f.state()
		wantTrue(t, sc.Members["w1"].ContractPosted && sc.Members["w2"].ContractPosted, "expected ContractPosted=true on w1 & w2")
		pastCooldown(ls, "wpin")
		pastCooldown(ls, "ver1")
		ls.mu.Lock()
		editMemberFixtureLocked(ls, "wpin", func(m *MemberRecord) { m.ContractPosted, m.TasksCompleted = true, 3 })
		pinMoved, _ := h.mgr.tryAnnealMemberModelLocked(ls, ls.aggregate.Member("wpin"), "", "test")
		verMoved, _ := h.mgr.tryAnnealMemberModelLocked(ls, ls.aggregate.Member("ver1"), "", "test")
		ls.mu.Unlock()
		wantTrue(t, !pinMoved && !verMoved, "pinned (%v) and verifier (%v) must never anneal", pinMoved, verMoved)

		f.tasks(CreateTaskRequest{Name: "t_c1", Purpose: "std", CostTier: CostTierStandard, OwnedPaths: []string{"a/**"}}, CreateTaskRequest{Name: "t_c2", Purpose: "cplx", CostTier: CostTierComplex, OwnedPaths: []string{"b/**"}})
		claimed, err := h.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: w1.ConversationID, TaskPrefix: "t_c"})
		wantTrue(t, err == nil && claimed.Claimed && claimed.Task.Name == "t_c1", "ClaimNextReady: %+v err=%v", claimed, err)
		if sClaim := f.state(); sClaim.Members["w1"].AnnealStep < 1 || sClaim.Members["w1"].ModelEnum == w1.ModelEnum || sClaim.Members["w1"].InitialModel != w1.InitialModel || sClaim.Members["w1"].AnnealedFrom == "" {
			t.Fatalf("expected w1 annealed cleanly: %+v", sClaim.Members["w1"])
		}
		if again, _, _ := mustTryAnneal(h.mgr, ls, "w1", "", "cooldown"); again {
			t.Fatal("expected 90s cooldown to block immediate second anneal")
		}

		f.claim("t_c2", "w2", func(r *ClaimTaskRequest) { r.Witnesses = []string{"ver1"} })
		f.waitForKickoff("w2")
		f.report("w2", "t_c2", "ok", func(r *ReportWorkRequest) { r.Outcome, r.Summary = nex.WorkCompleted, "" })
		wantEq(t, f.state().Members["w2"].TasksCompleted, 1, "w2.TasksCompleted")
		f.task("t_c3", "next", func(r *CreateTaskRequest) {
			r.CostTier, r.DependsOn, r.OwnedPaths = CostTierStandard, []PendingTaskDep{{TaskName: "t_c2", Outcome: nex.TaskAccepted}}, []string{"c/**"}
		})
		park, err := h.mgr.MarkWait(f.id, w2.ConversationID, WakeModeMentions)
		noErr(t, err, "MarkWait")
		wantTrue(t, park.Parked, "w2 did not park: %s", park.Reason)
		pastCooldown(ls, "w2")
		prevSent := len(als.sentFor(w2.ConversationID))
		ls.mu.Lock()
		mutateMetadataForTest(ls, func(st *SwarmSnapshot) { st.AutoDispatch = true })
		ls.mu.Unlock()
		f.review("ver1", "t_c2", false, "accept")
		if next := f.state().Tasks["t_c3"]; next.Status != TaskStatusActive || next.Assignee != "w2" {
			t.Fatalf("review did not dispatch t_c3 to w2: status=%s assignee=%q", next.Status, next.Assignee)
		}
		waitFor(t, 2*time.Second, "autoDispatch", func() bool { return len(als.sentFor(w2.ConversationID)) > prevSent })
		msgs := als.sentFor(w2.ConversationID)
		if sDisp := f.state(); sDisp.Members["w2"].AnnealStep < 1 || msgs[len(msgs)-1].PlanModel != sDisp.Members["w2"].ModelEnum {
			t.Fatalf("autoDispatch anneal/PlanModel mismatch: mem=%+v plan=%q", sDisp.Members["w2"], msgs[len(msgs)-1].PlanModel)
		}
		ls.mu.Lock()
		mutateMetadataForTest(ls, func(st *SwarmSnapshot) { st.AutoDispatch = false })
		ls.mu.Unlock()
		f.report("w1", "t_c1", "partial", func(r *ReportWorkRequest) { r.Outcome, r.Summary = nex.WorkAttempted, "" })
		wantEq(t, f.state().Members["w1"].TasksCompleted, 0, "WorkAttempted must not increment TasksCompleted")

		spawnParked(f, "wtask", RoleWorker, "auto", func(r *SpawnMemberRequest) { r.QuotaClass = QuotaClassComplex })
		f.task("t_only_done", "done", func(r *CreateTaskRequest) { r.CostTier, r.OwnedPaths = CostTierComplex, []string{"d/**"} })
		f.claim("t_only_done", "wtask", func(r *ClaimTaskRequest) { r.Witnesses = []string{"ver1"} })
		f.report("wtask", "t_only_done", "done", func(r *ReportWorkRequest) { r.Outcome, r.Summary = nex.WorkCompleted, "" })
		pastCooldown(ls, "wtask")
		ok, _, mem := mustTryAnneal(h.mgr, ls, "wtask", "", "tasks_completed_only")
		wantTrue(t, ok && mem.TasksCompleted == 1 && !mem.ContractPosted, "TasksCompleted==1 alone failed: ok=%v mem=%+v", ok, mem)
	})

	t.Run("StepAnnealEligible_WatchdogNonInterruptive", func(t *testing.T) {
		h, als := newAnnealHarness(t)
		f := h.initSwarm("conv-step-coord", "Steps", "Step triggers", func(r *InitSwarmRequest) { r.AutoSettle, r.AutoDispatch = true, boolPtr(false) })
		w1 := spawnParked(f, "w1", RoleWorker, "auto", func(r *SpawnMemberRequest) { r.QuotaClass = QuotaClassComplex })
		wro := spawnParked(f, "wro", RoleWorker, "auto")
		v1 := spawnParked(f, "v1", RoleVerifier, "auto")
		f.tasks(CreateTaskRequest{Name: "t_long", Purpose: "long", OwnedPaths: []string{"s/**"}}, CreateTaskRequest{Name: "t_ro_step", Purpose: "ro", ReadOnly: true, ReadPaths: []string{"ro/**"}})
		f.claim("t_long", "w1", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })
		f.claim("t_ro_step", "wro", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })

		als.setStepCount(w1.ConversationID, 12)
		als.setStepCount(wro.ConversationID, 5)
		als.setStepCount(v1.ConversationID, 20)
		wd := newSwarmPromptSupervisor(h.mgr, als, host.New(als), 10*time.Millisecond)
		defer wd.Stop()
		wd.tick()
		wd.Join()
		if mid := f.state(); !mid.Members["w1"].StepAnnealEligible || mid.Members["wro"].StepAnnealEligible || mid.Members["w1"].ModelEnum != w1.ModelEnum || mid.Members["v1"].StepAnnealEligible {
			t.Fatalf("unexpected StepAnnealEligible state: %+v", mid.Members)
		}
		ls := f.live()
		pastCooldown(ls, "w1")
		ok, trig, _ := mustTryAnneal(h.mgr, ls, "w1", "", "step_boundary")
		wantTrue(t, ok, "w1 step anneal failed: %q", trig)
		als.setStepCount(wro.ConversationID, 6)
		wd.tick()
		wd.Join()
		if mid2 := f.state(); !mid2.Members["wro"].StepAnnealEligible || mid2.Members["wro"].ModelEnum != wro.ModelEnum {
			t.Fatalf("unexpected read-only wro state: %+v", mid2.Members["wro"])
		}
		pastCooldown(ls, "wro")
		okRO, trigRO, wroA := mustTryAnneal(h.mgr, ls, "wro", "", "step_boundary")
		wantTrue(t, okRO && wroA.ModelEnum == synthCodeLite, "wro R2->R1 lite failed: ok=%v trig=%q mem=%+v", okRO, trigRO, wroA)
	})

	t.Run("WTUContextOffload_Balanced80kAndAggressive48k", func(t *testing.T) {
		h, als := newAnnealHarness(t)
		// Keep Next buckets well ahead of Beta WTU so beta-xhigh starts on Beta WTU at spawn,
		// then verify Thermostat WTU context offload fires at >=80k (balanced) and >=48k (aggressive).
		als.setModels(makeCatalogWith(time.Now().UTC(), map[string]float64{
			synthBucketBetaWTU:   80,
			synthBucketProNext:   25,
			synthBucketFlashNext: 25,
			synthBucketAlpha:     40,
		}))
		fBal := h.initSwarm("c-bal", "WTUBal", "80k", func(r *InitSwarmRequest) { r.AutoSettle = true })
		wBal := spawnParked(fBal, "wbal", RoleWorker, "beta-xhigh", func(r *SpawnMemberRequest) { r.AllowSpillover = true })
		lsBal := fBal.live()
		pastCooldown(lsBal, "wbal")
		h.mgr.UsageTracker().ApplyMonotonicUsage(wBal.ConversationID, lsclient.TokenUsage{InputTokens: 79000})
		movedLow, _, _ := mustTryAnneal(h.mgr, lsBal, "wbal", "", "below_80k")
		wantTrue(t, !movedLow, "balanced WTU offload should not fire at 79k")
		als.locked(func() {
			als.usageByConv[wBal.ConversationID] = &lsclient.TokenUsage{InputTokens: 70000, CacheReadTokens: 15000}
		})
		_ = h.mgr.UsageTracker().Aggregate(h.ctx, als, map[string]string{wBal.ConversationID: wBal.ConversationID})
		movedHigh, _, wA := mustTryAnneal(h.mgr, lsBal, "wbal", "", "above_80k")
		wantTrue(t, movedHigh && wA.ModelEnum != wBal.ModelEnum && wA.AnnealStep >= 1, "expected WTU offload at 85k: moved=%v mem=%+v", movedHigh, wA)

		fAgg := h.initSwarm("c-agg", "WTUAgg", "48k", func(r *InitSwarmRequest) { r.AnnealingMode = AnnealingModeAggressive })
		wAgg := spawnParked(fAgg, "wagg", RoleWorker, "beta-xhigh", func(r *SpawnMemberRequest) { r.AllowSpillover = true })
		lsAgg := fAgg.live()
		pastCooldown(lsAgg, "wagg")
		h.mgr.UsageTracker().ApplyMonotonicUsage(wAgg.ConversationID, lsclient.TokenUsage{InputTokens: 50000})
		movedAgg, _, _ := mustTryAnneal(h.mgr, lsAgg, "wagg", "", "agg_50k")
		wantTrue(t, movedAgg, "expected aggressive WTU offload at 50k >= 48k")
	})
}

func TestAnnealWarmLeaseRank2FloorAndNextGenLite(t *testing.T) {
	h, als := newAnnealHarness(t)
	for _, tc := range []struct{ name, coord, mode, prefix string }{{"balanced_floor", "conv-floor", "", "code_"}, {"agg_no_next_lite", "conv-agg-nonext", AnnealingModeAggressive, ""}} {
		f := h.initSwarm(tc.coord, tc.name, tc.name, func(r *InitSwarmRequest) { r.AutoSettle, r.AnnealingMode = true, tc.mode })
		spawnParked(f, "w", RoleWorker, "auto", func(r *SpawnMemberRequest) { r.TaskPrefix = tc.prefix })
		ls := f.live()
		ls.mu.Lock()
		editMemberFixtureLocked(ls, "w", func(m *MemberRecord) { m.ContractPosted, m.TasksCompleted = true, 3 })
		ls.mu.Unlock()
		for step := range 5 {
			pastCooldown(ls, "w")
			_, _, cur := mustTryAnneal(h.mgr, ls, "w", "", "floor_step")
			wantTrue(t, cur.ModelEnum != synthCodeLite && InferModelCostRank(cur.ModelLabel, cur.ModelEnum, cur.ModelRequested) >= 2, "%s step %d dropped below rank-2 floor: %+v", tc.name, step, cur)
		}
	}
	als.locked(func() {
		als.models = append(als.models, lsclient.ModelInfo{Label: "Gemini 4 Nova-Lite", ModelEnum: "MODEL_SYNTH_NOVA_LITE", BucketID: "synth-nova-lite", QuotaKnown: true, QuotaPct: 95, AliasHints: []string{"nova-lite"}, ResetTime: time.Now().UTC().Add(8 * time.Hour).Format(time.RFC3339)})
		for _, k := range []string{"nova-lite", "gemini 4 nova-lite", "model_gemini_next_alt"} {
			als.extraResolve[k] = lsclient.ResolvedModel{Enum: "MODEL_SYNTH_NOVA_LITE", Label: "Gemini 4 Nova-Lite"}
		}
		if h.mgr.bucketCtrl != nil {
			h.mgr.bucketCtrl.UpdateFromModels(slices.Clone(als.models))
		}
	})
	fAgg := h.initSwarm("conv-nova", "AggNova", "Next-gen lite step", func(r *InitSwarmRequest) { r.AnnealingMode = AnnealingModeAggressive })
	spawnParked(fAgg, "wno", RoleWorker, "auto")
	lsAgg := fAgg.live()
	lsAgg.mu.Lock()
	editMemberFixtureLocked(lsAgg, "wno", func(m *MemberRecord) { m.ContractPosted, m.TasksCompleted = true, 3 })
	lsAgg.mu.Unlock()
	for range 4 {
		pastCooldown(lsAgg, "wno")
		_, _, cur := mustTryAnneal(h.mgr, lsAgg, "wno", "", "with_next_lite_step")
		wantTrue(t, cur.ModelEnum != synthCodeLite, "warm worker dropped to base lite instead of next-gen lite")
	}
	wantEq(t, fAgg.state().Members["wno"].ModelEnum, "MODEL_SYNTH_NOVA_LITE", "aggressive next-gen lite step")
}

func TestSymmetricReheatAndAnnealBlockedGenAntiThrash(t *testing.T) {
	h, _ := newAnnealHarness(t)
	f := h.initSwarm("conv-reheat", "Reheat", "Symmetric reheat", func(r *InitSwarmRequest) { r.AutoSettle, r.AutoDispatch = true, boolPtr(false) })
	ls := f.live()
	w1 := spawnParked(f, "w1", RoleWorker, "auto", func(r *SpawnMemberRequest) { r.QuotaClass = QuotaClassComplex })
	spawnParked(f, "v1", RoleVerifier, "auto")
	f.task("t_reheat", "gen1->gen2", func(r *CreateTaskRequest) {
		r.DissentPolicy, r.Witnesses, r.OwnedPaths = "block", []string{"v1"}, []string{"rh/**"}
	})
	f.claim("t_reheat", "w1", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })

	pastCooldown(ls, "w1")
	ls.mu.Lock()
	editMemberFixtureLocked(ls, "w1", func(m *MemberRecord) { m.ContractPosted = true })
	ls.mu.Unlock()
	annealed, _, wMid := mustTryAnneal(h.mgr, ls, "w1", "t_reheat", "contract_posted")
	wantTrue(t, annealed && wMid.AnnealStep == 1 && wMid.AnnealedFrom == w1.InitialModel, "expected gen-1 anneal: %v %+v", annealed, wMid)
	ls.mu.Lock()
	newModel, okReheat := h.mgr.escalateMemberLocked(ls, "w1", "complexity spike", nil)
	wReheat, boardSeq := cloneMember(ls.aggregate.Member("w1")), ls.aggregate.BoardSeq()
	ls.mu.Unlock()
	wantTrue(t, okReheat && newModel != "" && wReheat.AnnealStep == 0 && wReheat.ModelEnum == w1.ModelEnum && wReheat.AnnealBlockedGen == 1, "symmetric reheat mismatch: ok=%v model=%q mem=%+v", okReheat, newModel, wReheat)
	entries, _, _ := h.mgr.ReadBoard(f.id, f.coordConv, boardSeq-1, "", "", "", 20)
	wantTrue(t, slices.ContainsFunc(entries, func(e BoardEntry) bool { return e.Meta["reheated_from_anneal"] == "true" }), "missing reheated_from_anneal=true board metadata: %+v", entries)
	pastCooldown(ls, "w1")
	ls.mu.Lock()
	editMemberFixtureLocked(ls, "w1", func(m *MemberRecord) { m.TasksCompleted = 3 })
	ls.mu.Unlock()
	thrashBlocked, _, _ := mustTryAnneal(h.mgr, ls, "w1", "t_reheat", "anti_thrash_gen1")
	wantTrue(t, !thrashBlocked, "AnnealBlockedGen==1 should block re-anneal on gen 1")
	f.report("w1", "t_reheat", "gen1", func(r *ReportWorkRequest) { r.Summary = "gen1" })
	f.review("v1", "t_reheat", true, "rework gen2")
	if sG2 := f.state(); sG2.Tasks["t_reheat"].Generation != 2 || sG2.Members["w1"].AnnealBlockedGen != 2 {
		t.Fatalf("expected gen=2 & AnnealBlockedGen=2: task=%+v mem=%+v", sG2.Tasks["t_reheat"], sG2.Members["w1"])
	}
	pastCooldown(ls, "w1")
	blockedGen2, _, _ := mustTryAnneal(h.mgr, ls, "w1", "t_reheat", "anti_thrash_gen2")
	wantTrue(t, !blockedGen2, "AnnealBlockedGen==2 should block re-anneal during gen 2")
	f.report("w1", "t_reheat", "gen2", func(r *ReportWorkRequest) { r.Summary = "gen2" })
	f.review("v1", "t_reheat", false, "verified")
	if sAcc := f.state(); sAcc.Tasks["t_reheat"].Status != TaskStatusAccepted || sAcc.Members["w1"].AnnealBlockedGen != 0 {
		t.Fatalf("expected accepted & AnnealBlockedGen=0: %+v", sAcc.Members["w1"])
	}

	f.task("t_reheat_dissent", "auto reheat", func(r *CreateTaskRequest) {
		r.DissentPolicy, r.Witnesses, r.OwnedPaths = "block", []string{"v1"}, []string{"rh2/**"}
	})
	f.claim("t_reheat_dissent", "w1", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })
	ls.mu.Lock()
	wBefore := cloneMember(ls.aggregate.Member("w1"))
	ls.mu.Unlock()
	wantTrue(t, wBefore.AnnealStep == 1 && wBefore.AnnealedFrom != "", "expected ClaimTask to anneal w1 before dissent: %+v", wBefore)
	f.report("w1", "t_reheat_dissent", "weak", func(r *ReportWorkRequest) { r.Summary = "weak" })
	f.review("v1", "t_reheat_dissent", true, "auto reheat")
	if sRD := f.state(); sRD.Members["w1"].AnnealStep != 0 || sRD.Members["w1"].ModelEnum != w1.ModelEnum || sRD.Members["w1"].AnnealBlockedGen != 2 {
		t.Fatalf("expected WitnessReview dissent to symmetrically re-heat w1: %+v", sRD.Members["w1"])
	}
}

func TestAnnealingConcurrentBlackboardAndDispatchRace(t *testing.T) {
	h, als := newAnnealHarness(t)
	f := h.initSwarm("conv-race", "Race", "Race", func(r *InitSwarmRequest) { r.AutoSettle = true })
	ls := f.live()
	workers := make([]*MemberRecord, 4)
	for i := range workers {
		workers[i] = spawnParked(f, fmt.Sprintf("wr-%d", i), RoleWorker, "auto")
	}
	wd := newSwarmPromptSupervisor(h.mgr, als, host.New(als), 5*time.Millisecond)
	defer wd.Stop()
	var wg sync.WaitGroup
	for i, w := range workers {
		wg.Go(func() {
			for j := range 5 {
				_, _ = h.mgr.PutBlackboardEntry(h.ctx, PutBlackboardRequest{SwarmID: f.id, CallerConvID: w.ConversationID, Kind: BlackboardKindContract, Domain: "d", Title: fmt.Sprintf("c-%d-%d", i, j), Body: "contract"})
				als.setStepCount(w.ConversationID, uint32(12+j))
				h.mgr.UsageTracker().ApplyMonotonicUsage(w.ConversationID, lsclient.TokenUsage{InputTokens: int64(82000 + j*100)})
				pastCooldown(ls, w.Name)
				ls.mu.Lock()
				if m := ls.aggregate.Member(w.Name); m != nil {
					_, _ = h.mgr.tryAnnealMemberModelLocked(ls, m, "", "race")
				}
				ls.mu.Unlock()
			}
		})
	}
	wg.Go(func() {
		for range 5 {
			wd.tick()
		}
	})
	wg.Wait()
	wd.Join()
	finalSnap := f.state()
	for _, w := range workers {
		mem := finalSnap.Members[w.Name]
		wantTrue(t, mem != nil && mem.ContractPosted && mem.ModelEnum != synthCodeLite, "unexpected concurrent state for %s: %+v", w.Name, mem)
	}
}
