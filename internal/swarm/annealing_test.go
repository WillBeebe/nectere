package swarm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nexum/v3/nex"
)

type annealSentMsg struct {
	CascadeID string
	PlanModel string
	Prompt    string
}

type annealLS struct {
	*fakeSwarmLS
	amu          sync.Mutex
	models       []lsclient.ModelInfo
	extraResolve map[string]lsclient.ResolvedModel
	stepCounts   map[string]uint32
	tokenUsage   map[string]lsclient.TokenUsage
	sentMsgs     []annealSentMsg
}

func newAnnealLS() *annealLS {
	now := time.Now().UTC()
	r10 := now.Add(10 * time.Hour).Format(time.RFC3339)
	models := makeFullCascadeTestCatalog(now)
	for i := range models {
		if models[i].ModelEnum == "MODEL_TEST_FLASH_LITE" {
			models[i].Label = "Gemini 3.5 Flash Lite"
		}
		if models[i].ModelEnum == "MODEL_TEST_HYDROGEN_XHIGH" {
			models[i].BucketID = BucketGeminiFlash
		}
	}
	models = append(models, lsclient.ModelInfo{
		Label:         "Gemini Flash Next",
		ModelEnum:     "MODEL_TEST_FLASH_NEXT",
		BucketID:      BucketGeminiFlashNext,
		QuotaUnit:     "calls",
		QuotaCapacity: 20000,
		QuotaKnown:    true,
		QuotaPct:      95,
		AliasHints:    []string{"flash-next", "gemini-flash-next"},
		ResetTime:     r10,
	})
	setBucketQuota(models, BucketGeminiFlash, 95.0, now.Add(10*time.Hour))
	return &annealLS{
		fakeSwarmLS:  newFakeSwarmLS(),
		models:       models,
		extraResolve: make(map[string]lsclient.ResolvedModel),
		stepCounts:   make(map[string]uint32),
		tokenUsage:   make(map[string]lsclient.TokenUsage),
	}
}

func (a *annealLS) GetModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	a.amu.Lock()
	defer a.amu.Unlock()
	if len(a.models) > 0 {
		out := make([]lsclient.ModelInfo, len(a.models))
		copy(out, a.models)
		return out, nil
	}
	return a.fakeSwarmLS.GetModels(ctx)
}

func (a *annealLS) ResolveModel(ctx context.Context, query string) (lsclient.ResolvedModel, error) {
	low := strings.ToLower(strings.TrimSpace(query))
	a.amu.Lock()
	if r, ok := a.extraResolve[low]; ok {
		a.amu.Unlock()
		return r, nil
	}
	a.amu.Unlock()
	return a.fakeSwarmLS.ResolveModel(ctx, query)
}

func (a *annealLS) GetAllCascadeTrajectories(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	out, err := a.fakeSwarmLS.GetAllCascadeTrajectories(ctx)
	if err != nil {
		return nil, err
	}
	a.amu.Lock()
	defer a.amu.Unlock()
	for cid, sc := range a.stepCounts {
		ts := out[cid]
		ts.CascadeID = cid
		ts.StepCount = sc
		out[cid] = ts
	}
	return out, nil
}

func (a *annealLS) GetAllCascadeTrajectoriesFresh(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return a.GetAllCascadeTrajectories(ctx)
}

func (a *annealLS) GetCascadeTokenUsage(_ context.Context, cascadeID string) (*lsclient.TokenUsage, error) {
	a.amu.Lock()
	defer a.amu.Unlock()
	u, ok := a.tokenUsage[cascadeID]
	if !ok {
		return &lsclient.TokenUsage{}, nil
	}
	cp := u
	return &cp, nil
}

func (a *annealLS) SendUserCascadeMessage(ctx context.Context, params lsclient.SendMessageParams) error {
	a.amu.Lock()
	a.sentMsgs = append(a.sentMsgs, annealSentMsg{
		CascadeID: params.CascadeID,
		PlanModel: params.PlanModel,
		Prompt:    params.Prompt,
	})
	a.amu.Unlock()
	return a.fakeSwarmLS.SendUserCascadeMessage(ctx, params)
}

func (a *annealLS) setStepCount(convID string, steps uint32) {
	a.amu.Lock()
	a.stepCounts[convID] = steps
	a.amu.Unlock()
}

func (a *annealLS) setTokenUsage(convID string, usage lsclient.TokenUsage) {
	a.amu.Lock()
	a.tokenUsage[convID] = usage
	a.amu.Unlock()
}

func (a *annealLS) lastPlanModel(convID string) string {
	a.amu.Lock()
	defer a.amu.Unlock()
	for i := len(a.sentMsgs) - 1; i >= 0; i-- {
		if a.sentMsgs[i].CascadeID == convID {
			return a.sentMsgs[i].PlanModel
		}
	}
	return ""
}

func (a *annealLS) sentCount(convID string) int {
	a.amu.Lock()
	defer a.amu.Unlock()
	n := 0
	for _, m := range a.sentMsgs {
		if m.CascadeID == convID {
			n++
		}
	}
	return n
}

func newAnnealTestManager(t *testing.T) (*Manager, *annealLS) {
	t.Helper()
	dir := t.TempDir()
	als := newAnnealLS()
	mgr, err := NewManager(als, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })
	mgr.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)
	return mgr, als
}

func annealBoolPtr(v bool) *bool { return &v }

func pastCooldown(ls *liveSwarm, memberName string) {
	ls.mu.Lock()
	if m := ls.state.Members[memberName]; m != nil {
		m.LastModelSwitchAt = time.Now().UTC().Add(-5 * time.Minute)
	}
	ls.mu.Unlock()
}

func TestAnnealingConfigDefaultsAndCloneMember(t *testing.T) {
	ctx := context.Background()
	mgr, _ := newAnnealTestManager(t)

	// 1. AutoSettle=true defaults AnnealingMode="balanced", AutoDepthDecay=true, WTUOffloadCtxTokens=80000.
	sBal, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Balanced Default",
		GoalPurpose:       "Verify balanced annealing defaults",
		CoordinatorConvID: "conv-bal",
		AutoSettle:        true,
	})
	if err != nil {
		t.Fatalf("InitSwarm balanced: %v", err)
	}
	if sBal.AnnealingMode != AnnealingModeBalanced || !sBal.AutoDepthDecay || sBal.WTUOffloadCtxTokens != DefaultWTUOffloadCtxTokens {
		t.Fatalf("balanced defaults = (mode=%q decay=%v wtu=%d), want (balanced, true, %d)",
			sBal.AnnealingMode, sBal.AutoDepthDecay, sBal.WTUOffloadCtxTokens, DefaultWTUOffloadCtxTokens)
	}

	// 2. AutoSettle=true with explicit AutoDepthDecay=false keeps false while keeping balanced mode.
	sNoDecay, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "No Depth Decay",
		GoalPurpose:       "Verify explicit auto_depth_decay=false",
		CoordinatorConvID: "conv-nodecay",
		AutoSettle:        true,
		AutoDepthDecay:    annealBoolPtr(false),
	})
	if err != nil {
		t.Fatalf("InitSwarm nodecay: %v", err)
	}
	if sNoDecay.AnnealingMode != AnnealingModeBalanced || sNoDecay.AutoDepthDecay || sNoDecay.WTUOffloadCtxTokens != DefaultWTUOffloadCtxTokens {
		t.Fatalf("nodecay config = (mode=%q decay=%v wtu=%d), want (balanced, false, %d)",
			sNoDecay.AnnealingMode, sNoDecay.AutoDepthDecay, sNoDecay.WTUOffloadCtxTokens, DefaultWTUOffloadCtxTokens)
	}

	// 3. AutoSettle=true with explicit AnnealingMode="off" disables both annealing and AutoDepthDecay.
	sOff, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Explicit Off",
		GoalPurpose:       "Verify annealing_mode=off",
		CoordinatorConvID: "conv-off",
		AutoSettle:        true,
		AnnealingMode:     AnnealingModeOff,
	})
	if err != nil {
		t.Fatalf("InitSwarm off: %v", err)
	}
	if sOff.AnnealingMode != AnnealingModeOff || sOff.AutoDepthDecay {
		t.Fatalf("off config = (mode=%q decay=%v), want (off, false)", sOff.AnnealingMode, sOff.AutoDepthDecay)
	}

	// 4. Aggressive mode defaults WTUOffloadCtxTokens to AggressiveWTUOffloadCtxTokens (48000) and AutoDepthDecay=true.
	sAgg, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Aggressive",
		GoalPurpose:       "Verify aggressive defaults",
		CoordinatorConvID: "conv-agg",
		AnnealingMode:     AnnealingModeAggressive,
	})
	if err != nil {
		t.Fatalf("InitSwarm aggressive: %v", err)
	}
	if sAgg.AnnealingMode != AnnealingModeAggressive || !sAgg.AutoDepthDecay || sAgg.WTUOffloadCtxTokens != AggressiveWTUOffloadCtxTokens {
		t.Fatalf("aggressive config = (mode=%q decay=%v wtu=%d), want (aggressive, true, %d)",
			sAgg.AnnealingMode, sAgg.AutoDepthDecay, sAgg.WTUOffloadCtxTokens, AggressiveWTUOffloadCtxTokens)
	}

	// 5. Invalid annealing_mode is rejected.
	if _, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Bad Mode",
		GoalPurpose:       "Reject invalid mode",
		CoordinatorConvID: "conv-bad-mode",
		AnnealingMode:     "hyperdrive",
	}); err == nil {
		t.Fatal("expected invalid annealing_mode error")
	}

	// 6. cloneMember preserves all annealing & pin fields.
	orig := &MemberRecord{
		Name:               "w-clone",
		Role:               RoleWorker,
		AllowSpillover:     true,
		AnnealingMode:      AnnealingModeBalanced,
		InitialModel:       "MODEL_GEMINI_4_HYDROGEN_XHIGH",
		AnnealStep:         2,
		AnnealedFrom:       "MODEL_GEMINI_4_HYDROGEN_HIGH",
		AnnealBlockedGen:   3,
		TasksCompleted:     4,
		ContractPosted:     true,
		StepAnnealEligible: true,
		ExplicitModelPin:   true,
	}
	cp := cloneMember(orig)
	if cp == nil || cp == orig {
		t.Fatalf("cloneMember returned nil or aliased pointer")
	}
	if !cp.AllowSpillover || cp.AnnealingMode != AnnealingModeBalanced ||
		cp.InitialModel != orig.InitialModel || cp.AnnealStep != 2 ||
		cp.AnnealedFrom != orig.AnnealedFrom || cp.AnnealBlockedGen != 3 ||
		cp.TasksCompleted != 4 || !cp.ContractPosted ||
		!cp.StepAnnealEligible || !cp.ExplicitModelPin {
		t.Fatalf("cloneMember did not preserve all annealing fields: got %+v, want %+v", cp, orig)
	}

	// 7. SpawnMember ExplicitModelPin: explicit model -> true; auto -> false.
	wAuto, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sBal.SwarmID, CallerConvID: "conv-bal", Name: "w-auto",
		Role: RoleWorker, Model: "auto", Brief: "auto worker", StartParked: true,
	})
	if err != nil {
		t.Fatalf("spawn w-auto: %v", err)
	}
	if wAuto.ExplicitModelPin || wAuto.InitialModel == "" {
		t.Fatalf("expected w-auto ExplicitModelPin=false and non-empty InitialModel, got pin=%v init=%q",
			wAuto.ExplicitModelPin, wAuto.InitialModel)
	}
	wPin, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sBal.SwarmID, CallerConvID: "conv-bal", Name: "w-pin",
		Role: RoleWorker, Model: "hydrogen-high", Brief: "pinned worker", StartParked: true,
	})
	if err != nil {
		t.Fatalf("spawn w-pin: %v", err)
	}
	if !wPin.ExplicitModelPin {
		t.Fatalf("expected w-pin ExplicitModelPin=true, got false")
	}
}

func TestResolveAutoModel_TierMatchedVerifiersAndNarrowWorkers(t *testing.T) {
	ctx := context.Background()
	mgr, als := newAnnealTestManager(t)
	freshLT := NewLatencyTracker()

	// Case A: Google verifiers (slot 1 when balanced) across all cost tiers.
	googleCases := []struct {
		tier string
		want string
	}{
		{CostTierTrivial, "flash-next"},
		{CostTierStandard, "flash-next"},
		{CostTierComplex, "flash-next"},
		{CostTierCritical, "hydrogen-xhigh"},
		{"", "flash-next"},
	}
	for _, tc := range googleCases {
		got := resolveAutoModelWithQuotaClass(RoleVerifier, QuotaClassVerifier, 2, 1, 2, tc.tier, freshLT)
		if got != tc.want {
			t.Errorf("Google verifier tier=%q -> %q, want %q", tc.tier, got, tc.want)
		}
	}

	// Case B: Anthropic verifiers (slot 0 when balanced) across all cost tiers & PreferTwoToOneAnthropic.
	anthCases := []struct {
		tier string
		want string
	}{
		{CostTierTrivial, "opus-low"},
		{CostTierStandard, "opus-low"},
		{CostTierComplex, "opus-medium"},
		{CostTierCritical, "opus-high"},
		{"", "opus-high"},
	}
	for _, tc := range anthCases {
		got := resolveAutoModelWithQuotaClass(RoleVerifier, QuotaClassVerifier, 2, 0, 1, tc.tier, freshLT)
		if got != tc.want {
			t.Errorf("Anthropic verifier tier=%q -> %q, want %q", tc.tier, got, tc.want)
		}
	}

	// With PreferTwoToOneAnthropic=true (anthropic EMA > 1.8x google EMA and >=3 verifiers),
	// slot=1 picks Anthropic (2:1 ratio) and slot=2 picks Google.
	mgr.latencyTracker.Record("anthropic", 9*time.Second)
	mgr.latencyTracker.Record("anthropic", 9*time.Second)
	mgr.latencyTracker.Record("google", 1200*time.Millisecond)
	mgr.latencyTracker.Record("google", 1200*time.Millisecond)
	if !mgr.latencyTracker.PreferTwoToOneAnthropic(3) {
		t.Fatalf("expected PreferTwoToOneAnthropic(3) == true when Anthropic latency > 1.8x Google latency")
	}
	if got := resolveAutoModelWithQuotaClass(RoleVerifier, QuotaClassVerifier, 2, 1, 3, CostTierComplex, mgr.latencyTracker); got != "opus-medium" {
		t.Errorf("with PreferTwoToOneAnthropic=true at slot=1, expected opus-medium, got %q", got)
	}
	if got := resolveAutoModelWithQuotaClass(RoleVerifier, QuotaClassVerifier, 2, 2, 3, CostTierComplex, mgr.latencyTracker); got != "flash-next" {
		t.Errorf("with PreferTwoToOneAnthropic=true at slot=2, expected flash-next, got %q", got)
	}

	// Case C: Complex narrow (<6) -> hydrogen-xhigh; complex wide (>=6) -> hydrogen-high;
	// untagged QuotaClassWorker -> flash-next regardless of width; ReadOnly untagged/trivial -> flash-lite.
	workerCases := []struct {
		tier  string
		qc    string
		width int
		want  string
	}{
		{CostTierTrivial, QuotaClassWorker, 2, "flash-lite"},
		{CostTierStandard, QuotaClassWorker, 2, "flash-next"},
		{CostTierCritical, QuotaClassWorker, 8, "neon-xhigh"},
		{CostTierComplex, QuotaClassWorker, 2, "hydrogen-xhigh"},
		{CostTierComplex, QuotaClassWorker, 5, "hydrogen-xhigh"},
		{CostTierComplex, QuotaClassWorker, 6, "flash-next"},
		{CostTierComplex, QuotaClassWorker, 10, "flash-next"},
		{"", QuotaClassWorker, 1, "flash-next"},
		{"", QuotaClassWorker, 6, "flash-next"},
		{"", QuotaClassComplex, 3, "hydrogen-xhigh"},
		{"", QuotaClassComplex, 6, "flash-next"},
	}
	for _, tc := range workerCases {
		got := resolveAutoModelWithQuotaClass(RoleWorker, tc.qc, tc.width, 0, 0, tc.tier, freshLT)
		if got != tc.want {
			t.Errorf("worker(qc=%q tier=%q width=%d) -> %q, want %q", tc.qc, tc.tier, tc.width, got, tc.want)
		}
	}
	if got := resolveAutoModelWithReadOnly(RoleWorker, QuotaClassWorker, 2, 0, 0, "", true, freshLT); got != "flash-lite" {
		t.Errorf("read-only untagged worker -> %q, want flash-lite", got)
	}
	if got := resolveAutoModelWithReadOnly(RoleVerifier, QuotaClassVerifier, 2, 1, 2, "", true, freshLT); got != "flash-next" {
		t.Errorf("read-only verifier must keep flash-next, got %q", got)
	}

	// End-to-end SpawnMember with exhausted 3P bucket avoids Opus/Sonnet and falls back to Google.
	sExh, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "3P Exhausted Verifier Swarm",
		GoalPurpose:       "Verify 3P exhaustion falls back to Google verifier",
		CoordinatorConvID: "conv-3p-exh",
		AutoSettle:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	als.amu.Lock()
	setBucketQuota(als.models, "bucket-anthropic-wtu", 1.0, time.Now().Add(time.Hour))
	als.amu.Unlock()
	vExh, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sExh.SwarmID, CallerConvID: "conv-3p-exh", Name: "vexh",
		Role: RoleVerifier, Model: "auto", Brief: "3P exhausted verifier", StartParked: true,
	})
	if err != nil {
		t.Fatalf("SpawnMember verifier during 3P exhaustion: %v", err)
	}
	if vExh.ModelFamily == "anthropic" || strings.Contains(strings.ToLower(vExh.ModelLabel), "opus") {
		t.Errorf("expected 3P exhausted verifier fallback to avoid anthropic/opus, got %+v", vExh)
	}
}

func TestSpatialAutoDepthDecayAndGrantEnforcement(t *testing.T) {
	ctx := context.Background()
	mgr, _ := newAnnealTestManager(t)

	rootCoord := "conv-depth-root"
	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Depth Root",
		GoalPurpose:       "Verify spatial AutoDepthDecay across depths 0..3",
		CoordinatorConvID: rootCoord,
		AutoSettle:        true,
		Recursion:         &RecursionPolicy{MaxDepth: 5, MaxChildrenPerNode: 5, MaxActiveSwarms: 16},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !s0.AutoDepthDecay || s0.AnnealingMode != AnnealingModeBalanced {
		t.Fatalf("expected root AutoDepthDecay=true balanced, got %+v", s0)
	}

	// Root worker on rank-4 neon-xhigh claims t0 and sprouts depth-1 child without explicit MaxCostTierRank.
	w0, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w0",
		Role: RoleWorker, Model: "neon-xhigh", Brief: "root rank-4 worker", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t0", Purpose: "depth0", OwnedPaths: []string{"p/**"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t0", Assignee: "w0",
	}); err != nil {
		t.Fatal(err)
	}

	// Depth 1 from Rank 4 parent -> MaxCostTierRank == 3 (max(2, 4-1)).
	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Child D1",
		GoalPurpose:       "Depth 1 child",
		CoordinatorConvID: w0.ConversationID,
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t0",
	})
	if err != nil {
		t.Fatalf("InitSwarm d1: %v", err)
	}
	if s1.Recursion == nil || s1.Recursion.MaxCostTierRank != 3 {
		t.Fatalf("depth 1 MaxCostTierRank = %v, want 3", s1.Recursion)
	}
	if s1.Lineage == nil || s1.Lineage.DelegationGrant == nil || s1.Lineage.DelegationGrant.Policy.MaxCostTierRank != 3 {
		t.Fatalf("DelegationGrant.Policy.MaxCostTierRank = %+v, want 3", s1.Lineage)
	}

	// Explicit pin above depth-decayed cap (rank 4 > cap 3) MUST fail, while Model="auto" clamps cleanly.
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s1.SwarmID, CallerConvID: w0.ConversationID, Name: "w1-too-big",
		Role: RoleWorker, Model: "neon-xhigh", Brief: "over cap", StartParked: true,
	}); err == nil {
		t.Fatal("expected explicit rank-4 worker in rank-3 child swarm to fail")
	}
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s1.SwarmID, CallerConvID: w0.ConversationID, Name: "w1",
		Role: RoleWorker, Model: "auto", TaskName: "t1", Brief: "clamped auto worker", StartParked: true,
	})
	if err != nil {
		t.Fatalf("auto worker in d1 failed: %v", err)
	}
	if gotRank := InferModelCostRank(w1.ModelLabel, w1.ModelEnum, w1.ModelRequested); gotRank > 3 {
		t.Fatalf("expected auto worker clamped to rank <= 3 in d1, got rank %d (%s)", gotRank, w1.ModelEnum)
	}

	// Depth 2 from Depth 1 (cap 3) -> MaxCostTierRank == 2.
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s1.SwarmID, CallerConvID: w0.ConversationID, Name: "v1",
		Role: RoleVerifier, Model: "hydrogen-high", Brief: "d1 verifier", StartParked: true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: s1.SwarmID, CallerConvID: w0.ConversationID, Name: "t1", Purpose: "depth1", OwnedPaths: []string{"p/sub/**"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: s1.SwarmID, CallerConvID: w0.ConversationID, TaskName: "t1", Assignee: "w1", Witness: "v1",
	}); err != nil {
		t.Fatal(err)
	}
	s2, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Child D2",
		GoalPurpose:       "Depth 2 child",
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     s1.SwarmID,
		ParentTaskName:    "t1",
	})
	if err != nil {
		t.Fatalf("InitSwarm d2: %v", err)
	}
	if s2.Recursion == nil || s2.Recursion.MaxCostTierRank != 2 {
		t.Fatalf("depth 2 MaxCostTierRank = %+v, want 2", s2.Recursion)
	}

	// Auto worker in d2 MUST clamp to rank <= 2 (not rank 3/4).
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s2.SwarmID, CallerConvID: w1.ConversationID, Name: "w2",
		Role: RoleWorker, Model: "auto", Brief: "d2 worker", StartParked: true,
	})
	if err != nil {
		t.Fatalf("auto worker in d2 failed: %v", err)
	}
	if gotRank := InferModelCostRank(w2.ModelLabel, w2.ModelEnum, w2.ModelRequested); gotRank > 2 {
		t.Fatalf("expected auto worker clamped to rank <= 2 in d2, got rank %d (%s)", gotRank, w2.ModelEnum)
	}

	// Depth 3 from Depth 2 -> stays at Rank-2 floor.
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s2.SwarmID, CallerConvID: w1.ConversationID, Name: "v2",
		Role: RoleVerifier, Model: "flash-next", Brief: "d2 verifier", StartParked: true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: s2.SwarmID, CallerConvID: w1.ConversationID, Name: "t2", Purpose: "depth2", OwnedPaths: []string{"p/sub/leaf/**"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: s2.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t2", Assignee: "w2", Witness: "v2",
	}); err != nil {
		t.Fatal(err)
	}
	s3, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Child D3",
		GoalPurpose:       "Depth 3 child",
		CoordinatorConvID: w2.ConversationID,
		ParentSwarmID:     s2.SwarmID,
		ParentTaskName:    "t2",
	})
	if err != nil {
		t.Fatalf("InitSwarm d3: %v", err)
	}
	if s3.Recursion == nil || s3.Recursion.MaxCostTierRank != 2 {
		t.Fatalf("depth 3 MaxCostTierRank = %+v, want 2", s3.Recursion)
	}

	// Trivial ReadOnly child decays to Rank 1.
	wRO, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "wro",
		Role: RoleWorker, Model: "hydrogen-high", Brief: "ro parent", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t_ro", Purpose: "ro",
		ReadOnly: true, CostTier: CostTierTrivial, ReadPaths: []string{"docs/**"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_ro", Assignee: "wro",
	}); err != nil {
		t.Fatal(err)
	}
	sRO, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Child ReadOnly",
		GoalPurpose:       "Readonly scout",
		CoordinatorConvID: wRO.ConversationID,
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t_ro",
		ReadOnly:          true,
	})
	if err != nil {
		t.Fatalf("InitSwarm readonly child: %v", err)
	}
	if sRO.Recursion == nil || sRO.Recursion.MaxCostTierRank != 1 {
		t.Fatalf("readonly child MaxCostTierRank = %+v, want 1", sRO.Recursion)
	}

	// Explicit override from depth 0 (Rank 4 override stays 4, vs from depth 1 cap 3 narrows to 3).
	wOv, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "wov",
		Role: RoleWorker, Model: "hydrogen-high", Brief: "override parent", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t_ov", Purpose: "override", OwnedPaths: []string{"ov/**"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_ov", Assignee: "wov",
	}); err != nil {
		t.Fatal(err)
	}
	sOv, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Explicit Cap Override",
		GoalPurpose:       "Explicit MaxCostTierRank overrides depth decay",
		CoordinatorConvID: wOv.ConversationID,
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t_ov",
		Recursion:         &RecursionPolicy{MaxDepth: 5, MaxCostTierRank: 4},
	})
	if err != nil {
		t.Fatalf("InitSwarm explicit override: %v", err)
	}
	if sOv.Recursion == nil || sOv.Recursion.MaxCostTierRank != 4 {
		t.Fatalf("explicit MaxCostTierRank override = %+v, want 4", sOv.Recursion)
	}

	// Offline delegation & goal-plan verification MUST pass across the entire decayed lineage tree.
	rep, err := mgr.VerifySwarmTree(s0.SwarmID, false)
	if err != nil || !rep.GoalPlanVerified || !rep.DelegationVerified || !rep.CrossTreeIndependent {
		t.Fatalf("VerifySwarmTree delegation verification failed after AutoDepthDecay: err=%v rep=%+v", err, rep)
	}

	// Parent with AutoDepthDecay=false leaves child MaxCostTierRank=0 when omitted.
	sNoDec, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "NoDecay Root",
		GoalPurpose:       "No decay",
		CoordinatorConvID: "conv-nd-root",
		AutoSettle:        true,
		AutoDepthDecay:    annealBoolPtr(false),
	})
	if err != nil {
		t.Fatal(err)
	}
	wND, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sNoDec.SwarmID, CallerConvID: "conv-nd-root", Name: "wnd",
		Role: RoleWorker, Model: "neon-xhigh", Brief: "nd", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: sNoDec.SwarmID, CallerConvID: "conv-nd-root", Name: "tnd", Purpose: "nd", OwnedPaths: []string{"nd/**"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: sNoDec.SwarmID, CallerConvID: "conv-nd-root", TaskName: "tnd", Assignee: "wnd"})
	cND, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "NoDecay Child",
		GoalPurpose:       "No decay child",
		CoordinatorConvID: wND.ConversationID,
		ParentSwarmID:     sNoDec.SwarmID,
		ParentTaskName:    "tnd",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cND.Recursion != nil && cND.Recursion.MaxCostTierRank != 0 {
		t.Fatalf("expected MaxCostTierRank=0 when parent AutoDepthDecay=false, got %d", cND.Recursion.MaxCostTierRank)
	}
}

func TestThermostatTriggersAndSafeBoundaryApplication(t *testing.T) {
	ctx := context.Background()

	t.Run("ContractPosted_TasksCompleted_ClaimNextReady", func(t *testing.T) {
		mgr, als := newAnnealTestManager(t)
		coordConv := "conv-thermo-1"
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             "Thermo Swarm",
			GoalPurpose:       "Verify contract & task triggers at safe claim boundaries",
			CoordinatorConvID: coordConv,
			AutoSettle:        true,
		})
		if err != nil {
			t.Fatal(err)
		}
		ls, _ := mgr.getLiveShallow(snap.SwarmID)

		// Complex auto narrow workers start on hydrogen-xhigh (Rank 4).
		w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1",
			Role: RoleWorker, QuotaClass: QuotaClassComplex, Model: "auto", Brief: "contract worker", StartParked: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w2",
			Role: RoleWorker, QuotaClass: QuotaClassComplex, Model: "auto", Brief: "iface reservation worker", StartParked: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		wPin, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "wpin",
			Role: RoleWorker, Model: "hydrogen-xhigh", Brief: "explicit pinned", StartParked: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		ver, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver1",
			Role: RoleVerifier, Model: "auto", Brief: "verifier never anneals", StartParked: true,
		})
		if err != nil {
			t.Fatal(err)
		}

		// Blackboard contract & interface_reservation hooks set ContractPosted outside s.mu.
		if _, err := mgr.PutBlackboardEntry(ctx, PutBlackboardRequest{
			SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID,
			Kind: BlackboardKindContract, Domain: "api", Title: "v1 schema", Body: "contract body",
		}); err != nil {
			t.Fatalf("PutBlackboardEntry contract: %v", err)
		}
		if _, err := mgr.PutBlackboardEntry(ctx, PutBlackboardRequest{
			SwarmID: snap.SwarmID, CallerConvID: w2.ConversationID,
			Kind: BlackboardKindInterfaceReservation, Domain: "api", Title: "lock iface", Body: "iface body",
		}); err != nil {
			t.Fatalf("PutBlackboardEntry iface: %v", err)
		}
		if _, err := mgr.PutBlackboardEntry(ctx, PutBlackboardRequest{
			SwarmID: snap.SwarmID, CallerConvID: ver.ConversationID,
			Kind: BlackboardKindContract, Domain: "api", Title: "verifier note", Body: "body",
		}); err != nil {
			t.Fatalf("PutBlackboardEntry verifier: %v", err)
		}

		sCheck, _ := mgr.GetSwarm(snap.SwarmID)
		if !sCheck.Members["w1"].ContractPosted || !sCheck.Members["w2"].ContractPosted {
			t.Fatalf("expected ContractPosted=true on w1 & w2, got w1=%v w2=%v",
				sCheck.Members["w1"].ContractPosted, sCheck.Members["w2"].ContractPosted)
		}

		// ExplicitModelPin and RoleVerifier MUST NOT anneal!
		pastCooldown(ls, "wpin")
		pastCooldown(ls, "ver1")
		ls.mu.Lock()
		ls.state.Members["wpin"].ContractPosted = true
		ls.state.Members["wpin"].TasksCompleted = 3
		pinMoved, _ := ls.tryAnnealMemberModelLocked(ls.state.Members["wpin"], "", "test")
		verMoved, _ := ls.tryAnnealMemberModelLocked(ls.state.Members["ver1"], "", "test")
		ls.mu.Unlock()
		if pinMoved || verMoved {
			t.Fatalf("expected pinned (%v) and verifier (%v) never to anneal", pinMoved, verMoved)
		}
		_ = wPin

		// Create t_std (standard) and ClaimNextReady -> anneals w1 on ContractPosted, then cooldown blocks immediate repeat.
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t_c1", Purpose: "standard follow-up", CostTier: CostTierStandard, OwnedPaths: []string{"a/**"}},
			{Name: "t_c2", Purpose: "complex follow-up", CostTier: CostTierComplex, OwnedPaths: []string{"b/**"}},
		}); err != nil {
			t.Fatal(err)
		}
		claimed, err := mgr.ClaimNextReady(ClaimTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID, TaskPrefix: "t_c",
		})
		if err != nil {
			t.Fatalf("ClaimNextReady: %v", err)
		}
		if claimed == nil || !claimed.Claimed || claimed.Task == nil || claimed.Task.Name != "t_c1" {
			t.Fatalf("expected ClaimNextReady to claim t_c1, got %+v", claimed)
		}
		sAfterClaim, _ := mgr.GetSwarm(snap.SwarmID)
		w1After := sAfterClaim.Members["w1"]
		if w1After.AnnealStep < 1 || w1After.ModelEnum == w1.ModelEnum {
			t.Fatalf("expected w1 to anneal at ClaimNextReady, got step=%d enum=%q (was %q)",
				w1After.AnnealStep, w1After.ModelEnum, w1.ModelEnum)
		}
		if w1After.InitialModel != w1.InitialModel || w1After.AnnealedFrom == "" {
			t.Fatalf("expected InitialModel=%q preserved and AnnealedFrom set, got init=%q from=%q",
				w1.InitialModel, w1After.InitialModel, w1After.AnnealedFrom)
		}
		// Immediately after switching (within 90s cooldown), tryAnnealMemberModelLocked MUST NOT move w1 again.
		ls.mu.Lock()
		withinCooldown, _ := ls.tryAnnealMemberModelLocked(ls.state.Members["w1"], "", "cooldown")
		ls.mu.Unlock()
		if withinCooldown {
			t.Fatal("expected cooldown to block immediate second anneal within 90s")
		}

		// Leave w1 actively holding t_c1 while w2 completes t_c2 -> TasksCompleted increments to 1!
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_c2", Assignee: "w2", Witnesses: []string{"ver1"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: snap.SwarmID, CallerConvID: w2.ConversationID, TaskName: "t_c2",
			Outcome: nex.WorkCompleted, Content: "completed deliverable",
		}); err != nil {
			t.Fatalf("ReportWork completed: %v", err)
		}
		sW2Done, _ := mgr.GetSwarm(snap.SwarmID)
		if sW2Done.Members["w2"].TasksCompleted != 1 {
			t.Fatalf("expected w2.TasksCompleted == 1 after WorkCompleted, got %d", sW2Done.Members["w2"].TasksCompleted)
		}

		// Park w2, create t_c3 depending on t_c2, accept t_c2 -> autoDispatch claims t_c3 onto w2, anneals w2, and sends PlanModel.
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t_c3", CostTier: CostTierStandard,
			Purpose:    "next dispatch",
			DependsOn:  []PendingTaskDep{{TaskName: "t_c2", Outcome: nex.TaskAccepted}},
			OwnedPaths: []string{"c/**"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.MarkWait(snap.SwarmID, w2.ConversationID, WakeModeMentions); err != nil {
			t.Fatalf("MarkWait w2: %v", err)
		}
		pastCooldown(ls, "w2")
		prevSent := als.sentCount(w2.ConversationID)
		if _, err := mgr.WitnessReview(WitnessReviewRequest{
			SwarmID: snap.SwarmID, CallerConvID: ver.ConversationID, TaskName: "t_c2",
			Dissent: false, Assessment: "Accept t_c2 to unlock t_c3",
		}); err != nil {
			t.Fatalf("WitnessReview accept t_c2: %v", err)
		}
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if als.sentCount(w2.ConversationID) > prevSent {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		sW2Dispatched, _ := mgr.GetSwarm(snap.SwarmID)
		if sW2Dispatched.Members["w2"].AnnealStep < 1 {
			t.Fatalf("expected autoDispatch to anneal w2 on TasksCompleted>=1, got %+v", sW2Dispatched.Members["w2"])
		}
		if pm := als.lastPlanModel(w2.ConversationID); pm != sW2Dispatched.Members["w2"].ModelEnum {
			t.Fatalf("expected SendUserCascadeMessage PlanModel=%q, got %q", sW2Dispatched.Members["w2"].ModelEnum, pm)
		}

		// Non-completed ReportWork (attempted) on t_c1 MUST NOT increment TasksCompleted.
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_c1",
			Outcome: nex.WorkAttempted, Content: "partial attempt",
		}); err == nil {
			sAttempt, _ := mgr.GetSwarm(snap.SwarmID)
			if sAttempt.Members["w1"].TasksCompleted != 0 {
				t.Fatalf("expected TasksCompleted=0 after WorkAttempted, got %d", sAttempt.Members["w1"].TasksCompleted)
			}
		}

		// Verify TasksCompleted==1 ALONE (with ContractPosted==false) also triggers thermostat anneal.
		wTaskOnly, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "wtask",
			Role: RoleWorker, QuotaClass: QuotaClassComplex, Model: "auto", Brief: "tasks completed only worker", StartParked: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t_only_done", CostTier: CostTierComplex,
			Purpose: "complete without posting contract", OwnedPaths: []string{"d/**"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_only_done", Assignee: "wtask", Witnesses: []string{"ver1"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: snap.SwarmID, CallerConvID: wTaskOnly.ConversationID, TaskName: "t_only_done",
			Outcome: nex.WorkCompleted, Content: "done without contract",
		}); err != nil {
			t.Fatal(err)
		}
		pastCooldown(ls, "wtask")
		ls.mu.Lock()
		okTaskOnly, _ := ls.tryAnnealMemberModelLocked(ls.state.Members["wtask"], "", "tasks_completed_only")
		wTaskAfter := cloneMember(ls.state.Members["wtask"])
		ls.mu.Unlock()
		if !okTaskOnly || wTaskAfter.TasksCompleted != 1 || wTaskAfter.ContractPosted {
			t.Fatalf("expected TasksCompleted==1 alone to trigger anneal, ok=%v mem=%+v", okTaskOnly, wTaskAfter)
		}
	})

	t.Run("StepAnnealEligible_WatchdogNonInterruptive", func(t *testing.T) {
		mgr, als := newAnnealTestManager(t)
		coordConv := "conv-step-coord"
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             "Step Trigger Swarm",
			GoalPurpose:       "Verify watchdog StepCount>=12 (default) and >=6 (read_only) set StepAnnealEligible non-interruptively",
			CoordinatorConvID: coordConv,
			AutoSettle:        true,
		})
		if err != nil {
			t.Fatal(err)
		}
		w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1",
			Role: RoleWorker, QuotaClass: QuotaClassComplex, Model: "auto", Brief: "long turn worker", StartParked: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		wro, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "wro",
			Role: RoleWorker, Model: "auto", Brief: "read-only R2 worker", StartParked: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1",
			Role: RoleVerifier, Model: "auto", Brief: "verifier", StartParked: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
			{Name: "t_long", Purpose: "long turn", OwnedPaths: []string{"s/**"}},
			{Name: "t_ro_step", Purpose: "read-only step anneal", ReadOnly: true, ReadPaths: []string{"ro/**"}},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_long", Assignee: "w1", Witnesses: []string{"v1"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_ro_step", Assignee: "wro", Witnesses: []string{"v1"},
		}); err != nil {
			t.Fatal(err)
		}

		// Set StepCount >= 12 for w1 and 5 (<6) for wro first; watchdog marks ONLY w1 non-interruptively.
		als.setStepCount(w1.ConversationID, 12)
		als.setStepCount(wro.ConversationID, 5)
		als.setStepCount(v1.ConversationID, 20)
		wd := newSwarmWatchdog(mgr, als, 10*time.Millisecond)
		wd.tick()
		wd.wg.Wait()

		mid, _ := mgr.GetSwarm(snap.SwarmID)
		if !mid.Members["w1"].StepAnnealEligible {
			t.Fatalf("expected w1.StepAnnealEligible=true at StepCount=12")
		}
		if mid.Members["wro"].StepAnnealEligible {
			t.Fatalf("expected read-only wro.StepAnnealEligible=false at StepCount=5 (<6)")
		}
		if mid.Members["w1"].ModelEnum != w1.ModelEnum {
			t.Fatalf("watchdog must NOT mutate active worker ModelEnum mid-turn: got %q, want %q", mid.Members["w1"].ModelEnum, w1.ModelEnum)
		}
		if mid.Members["v1"].StepAnnealEligible {
			t.Fatalf("verifier MUST NOT get StepAnnealEligible=true")
		}

		ls, _ := mgr.getLiveShallow(snap.SwarmID)
		pastCooldown(ls, "w1")
		ls.mu.Lock()
		ok, trig := ls.tryAnnealMemberModelLocked(ls.state.Members["w1"], "", "step_boundary")
		ls.mu.Unlock()
		if !ok {
			t.Fatalf("expected tryAnnealMemberModelLocked on StepAnnealEligible=true to succeed, trig=%q", trig)
		}

		// Bump read-only R2 worker wro to StepCount=6 (ReadOnlyAnnealStepThreshold) and verify R2->R1 annealing to flash-lite.
		als.setStepCount(wro.ConversationID, 6)
		wd.tick()
		wd.wg.Wait()
		mid2, _ := mgr.GetSwarm(snap.SwarmID)
		if !mid2.Members["wro"].StepAnnealEligible {
			t.Fatalf("expected read-only R2 worker wro.StepAnnealEligible=true at StepCount=6")
		}
		if mid2.Members["wro"].ModelEnum != wro.ModelEnum {
			t.Fatalf("watchdog must NOT mutate active read-only worker ModelEnum mid-turn: got %q, want %q", mid2.Members["wro"].ModelEnum, wro.ModelEnum)
		}

		pastCooldown(ls, "wro")
		ls.mu.Lock()
		okRO, trigRO := ls.tryAnnealMemberModelLocked(ls.state.Members["wro"], "", "step_boundary")
		wroAfter := cloneMember(ls.state.Members["wro"])
		ls.mu.Unlock()
		if !okRO || wroAfter.ModelEnum != "MODEL_TEST_FLASH_LITE" {
			t.Fatalf("expected read-only R2 worker to warm-anneal R2->R1 (Flash Lite) at 6 steps, got ok=%v trig=%q mem=%+v", okRO, trigRO, wroAfter)
		}
	})

	t.Run("WTUContextOffload_Balanced80kAndAggressive48k", func(t *testing.T) {
		mgr, als := newAnnealTestManager(t)

		// Balanced swarm: 80,000 token threshold.
		sBal, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             "WTU Balanced",
			GoalPurpose:       "Verify WTU context offload at 80k vs below threshold",
			CoordinatorConvID: "conv-wtu-bal",
			AutoSettle:        true,
		})
		if err != nil {
			t.Fatal(err)
		}
		wBal, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: sBal.SwarmID, CallerConvID: "conv-wtu-bal", Name: "wbal",
			Role: RoleWorker, Model: "neon-xhigh", AllowSpillover: true, Brief: "wtu balanced worker", StartParked: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Mark non-pinned auto-annealable for WTU spillover.
		lsBal, _ := mgr.getLiveShallow(sBal.SwarmID)
		pastCooldown(lsBal, "wbal")

		// Below threshold (79k): no trigger fired -> returns false.
		mgr.UsageTracker().ApplyMonotonicUsage(wBal.ConversationID, lsclient.TokenUsage{InputTokens: 79000})
		lsBal.mu.Lock()
		movedLow, _ := lsBal.tryAnnealMemberModelLocked(lsBal.state.Members["wbal"], "", "below_80k")
		lsBal.mu.Unlock()
		if movedLow {
			t.Fatalf("expected balanced WTU offload NOT to fire at 79k < 80k")
		}

		// Cross 80k via UsageTracker / GetCascadeTokenUsage: MUST offload from neon-xhigh!
		als.setTokenUsage(wBal.ConversationID, lsclient.TokenUsage{InputTokens: 70000, CacheReadTokens: 15000})
		_ = mgr.UsageTracker().Aggregate(ctx, als, map[string]string{wBal.ConversationID: wBal.ConversationID})
		lsBal.mu.Lock()
		movedHigh, _ := lsBal.tryAnnealMemberModelLocked(lsBal.state.Members["wbal"], "", "above_80k")
		wBalAfter := cloneMember(lsBal.state.Members["wbal"])
		lsBal.mu.Unlock()
		if !movedHigh || wBalAfter.ModelEnum == wBal.ModelEnum || wBalAfter.AnnealStep < 1 {
			t.Fatalf("expected WTU offload at 85k ctx tokens, moved=%v after=%+v", movedHigh, wBalAfter)
		}

		// Aggressive swarm: 48,000 token threshold fires at 50k.
		sAgg, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             "WTU Aggressive",
			GoalPurpose:       "Verify aggressive 48k WTU threshold",
			CoordinatorConvID: "conv-wtu-agg",
			AnnealingMode:     AnnealingModeAggressive,
		})
		if err != nil {
			t.Fatal(err)
		}
		wAgg, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: sAgg.SwarmID, CallerConvID: "conv-wtu-agg", Name: "wagg",
			Role: RoleWorker, Model: "neon-xhigh", AllowSpillover: true, Brief: "wtu agg worker", StartParked: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		lsAgg, _ := mgr.getLiveShallow(sAgg.SwarmID)
		pastCooldown(lsAgg, "wagg")
		mgr.UsageTracker().ApplyMonotonicUsage(wAgg.ConversationID, lsclient.TokenUsage{InputTokens: 50000})
		lsAgg.mu.Lock()
		movedAgg, _ := lsAgg.tryAnnealMemberModelLocked(lsAgg.state.Members["wagg"], "", "agg_50k")
		lsAgg.mu.Unlock()
		if !movedAgg {
			t.Fatalf("expected aggressive mode to trigger WTU offload at 50k >= 48k")
		}
	})
}

func TestAnnealWarmLeaseRank2FloorAndNextGenLite(t *testing.T) {
	ctx := context.Background()

	// 1. Balanced mode warm coding worker NEVER drops to legacy Flash Lite (Rank 1), stopping at Rank 2 floor.
	mgr, als := newAnnealTestManager(t)
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Rank2 Floor",
		GoalPurpose:       "Verify warm coding worker never drops to legacy Flash Lite in balanced mode",
		CoordinatorConvID: "conv-floor",
		AutoSettle:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-floor", Name: "wfloor",
		Role: RoleWorker, Model: "auto", TaskPrefix: "code_", Brief: "warm coder", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	ls, _ := mgr.getLiveShallow(snap.SwarmID)
	ls.mu.Lock()
	ls.state.Members["wfloor"].ContractPosted = true
	ls.state.Members["wfloor"].TasksCompleted = 2
	ls.mu.Unlock()

	for step := 0; step < 5; step++ {
		pastCooldown(ls, "wfloor")
		ls.mu.Lock()
		ls.tryAnnealMemberModelLocked(ls.state.Members["wfloor"], "", "floor_step")
		cur := cloneMember(ls.state.Members["wfloor"])
		ls.mu.Unlock()
		if cur.ModelEnum == "MODEL_TEST_FLASH_LITE" {
			t.Fatalf("step %d dropped warm coding worker to legacy Flash Lite!", step)
		}
		if r := InferModelCostRank(cur.ModelLabel, cur.ModelEnum, cur.ModelRequested); r < 2 {
			t.Fatalf("step %d dropped warm coding worker below rank-2 floor: rank=%d enum=%q", step, r, cur.ModelEnum)
		}
	}

	// 2. Aggressive mode WITHOUT Next-Gen Lite in catalog STILL refuses to drop warm coding worker to legacy Flash Lite.
	sAggNoNextLite, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Agg No NextGen Lite",
		GoalPurpose:       "Verify aggressive mode without NextGen Lite also protects Rank-2 floor",
		CoordinatorConvID: "conv-agg-nonext",
		AnnealingMode:     AnnealingModeAggressive,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sAggNoNextLite.SwarmID, CallerConvID: "conv-agg-nonext", Name: "wno",
		Role: RoleWorker, Model: "auto", Brief: "warm coder agg", StartParked: true,
	}); err != nil {
		t.Fatal(err)
	}
	lsNoNext, _ := mgr.getLiveShallow(sAggNoNextLite.SwarmID)
	lsNoNext.mu.Lock()
	lsNoNext.state.Members["wno"].ContractPosted = true
	lsNoNext.state.Members["wno"].TasksCompleted = 3
	lsNoNext.mu.Unlock()
	for step := 0; step < 5; step++ {
		pastCooldown(lsNoNext, "wno")
		lsNoNext.mu.Lock()
		lsNoNext.tryAnnealMemberModelLocked(lsNoNext.state.Members["wno"], "", "no_next_step")
		cur := cloneMember(lsNoNext.state.Members["wno"])
		lsNoNext.mu.Unlock()
		if cur.ModelEnum == "MODEL_TEST_FLASH_LITE" {
			t.Fatalf("aggressive without Next-Gen Lite MUST NOT drop warm worker to legacy Flash Lite!")
		}
	}

	// 3. Aggressive mode WITH live Next-Gen Lite (Gemini 4.0 Flash Lite) MAY step down to it (still never legacy Flash Lite).
	als.amu.Lock()
	als.models = append(als.models, lsclient.ModelInfo{
		Label:      "Gemini 4.0 Flash Lite",
		ModelEnum:  "MODEL_GEMINI_4_FLASH_LITE",
		BucketID:   "bucket-next-lite",
		QuotaKnown: true,
		QuotaPct:   95,
		AliasHints: []string{"gemini-4-flash-lite"},
		ResetTime:  time.Now().UTC().Add(8 * time.Hour).Format(time.RFC3339),
	})
	als.extraResolve["gemini-4-flash-lite"] = lsclient.ResolvedModel{Enum: "MODEL_GEMINI_4_FLASH_LITE", Label: "Gemini 4.0 Flash Lite"}
	als.extraResolve["gemini 4.0 flash lite"] = lsclient.ResolvedModel{Enum: "MODEL_GEMINI_4_FLASH_LITE", Label: "Gemini 4.0 Flash Lite"}
	als.extraResolve["model_gemini_4_flash_lite"] = lsclient.ResolvedModel{Enum: "MODEL_GEMINI_4_FLASH_LITE", Label: "Gemini 4.0 Flash Lite"}
	modelsCopy := append([]lsclient.ModelInfo(nil), als.models...)
	als.amu.Unlock()
	if mgr.bucketCtrl != nil {
		mgr.bucketCtrl.UpdateFromModels(modelsCopy)
	}
	_ = w

	pastCooldown(lsNoNext, "wno")
	for step := 0; step < 3; step++ {
		pastCooldown(lsNoNext, "wno")
		lsNoNext.mu.Lock()
		lsNoNext.tryAnnealMemberModelLocked(lsNoNext.state.Members["wno"], "", "with_next_step")
		cur := cloneMember(lsNoNext.state.Members["wno"])
		lsNoNext.mu.Unlock()
		if cur.ModelEnum == "MODEL_TEST_FLASH_LITE" {
			t.Fatalf("warm worker dropped to legacy Flash Lite instead of Gemini 4.0 Flash Lite!")
		}
	}
	sFin, _ := mgr.GetSwarm(sAggNoNextLite.SwarmID)
	if sFin.Members["wno"].ModelEnum != "MODEL_GEMINI_4_FLASH_LITE" {
		t.Fatalf("expected aggressive warm worker with live Next-Gen Lite to step to MODEL_GEMINI_4_FLASH_LITE, got %+v", sFin.Members["wno"])
	}
}

func TestSymmetricReheatAndAnnealBlockedGenAntiThrash(t *testing.T) {
	ctx := context.Background()
	mgr, _ := newAnnealTestManager(t)

	coordConv := "conv-reheat"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Symmetric Reheat Swarm",
		GoalPurpose:       "Verify escalateMemberLocked re-heat and AnnealBlockedGen anti-thrash",
		CoordinatorConvID: coordConv,
		AutoSettle:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	ls, _ := mgr.getLiveShallow(snap.SwarmID)

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1",
		Role: RoleWorker, QuotaClass: QuotaClassComplex, Model: "auto", Brief: "anneal-reheat worker", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1",
		Role: RoleVerifier, Model: "auto", Brief: "independent witness", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t_reheat", Purpose: "work under gen1->gen2",
		DissentPolicy: "block", Witnesses: []string{"v1"}, OwnedPaths: []string{"rh/**"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_reheat", Assignee: "w1", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}

	// Step 1: Anneal w1 down while holding gen 1.
	pastCooldown(ls, "w1")
	ls.mu.Lock()
	ls.state.Members["w1"].ContractPosted = true
	annealed, trig := ls.tryAnnealMemberModelLocked(ls.state.Members["w1"], "t_reheat", "contract_posted")
	wMid := cloneMember(ls.state.Members["w1"])
	ls.mu.Unlock()
	if !annealed || wMid.AnnealStep != 1 || wMid.AnnealedFrom != w1.InitialModel {
		t.Fatalf("expected gen-1 anneal from %q, got annealed=%v trig=%q member=%+v", w1.InitialModel, annealed, trig, wMid)
	}

	// Step 2: Symmetric re-heat via escalateMemberLocked restores AnnealedFrom/InitialModel and sets AnnealBlockedGen=1.
	ls.mu.Lock()
	newModel, okReheat := ls.escalateMemberLocked("w1", "complexity spike on annealed task")
	wReheat := cloneMember(ls.state.Members["w1"])
	boardSeq := ls.state.BoardSeq
	ls.mu.Unlock()
	if !okReheat || newModel == "" {
		t.Fatalf("expected escalateMemberLocked symmetric re-heat to succeed, got ok=%v model=%q", okReheat, newModel)
	}
	if wReheat.AnnealStep != 0 || wReheat.ModelEnum != w1.ModelEnum || wReheat.AnnealBlockedGen != 1 {
		t.Fatalf("after re-heat: step=%d enum=%q (want %q) blockedGen=%d (want 1)",
			wReheat.AnnealStep, wReheat.ModelEnum, w1.ModelEnum, wReheat.AnnealBlockedGen)
	}

	// Verify board event recorded reheated_from_anneal="true".
	entries, _, _ := mgr.ReadBoard(snap.SwarmID, coordConv, boardSeq-1, "", "", "", 20)
	foundReheatMeta := false
	for _, e := range entries {
		if e.Meta["reheated_from_anneal"] == "true" {
			foundReheatMeta = true
			break
		}
	}
	if !foundReheatMeta {
		t.Fatalf("expected board metadata reheated_from_anneal=true, got entries=%+v", entries)
	}

	// Step 3: Anti-thrash — trying to re-anneal on same task gen 1 even past cooldown MUST be blocked!
	pastCooldown(ls, "w1")
	ls.mu.Lock()
	ls.state.Members["w1"].TasksCompleted = 3
	thrashBlocked, _ := ls.tryAnnealMemberModelLocked(ls.state.Members["w1"], "t_reheat", "anti_thrash_gen1")
	ls.mu.Unlock()
	if thrashBlocked {
		t.Fatalf("expected AnnealBlockedGen==1 to prevent re-anneal on gen 1!")
	}

	// Step 4: Full WitnessReview dissent loop -> task bumps to gen 2, accept clears AnnealBlockedGen to 0.
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_reheat",
		Content: "gen1 draft", Summary: "gen1",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: v1.ConversationID, TaskName: "t_reheat",
		Dissent: true, Assessment: "Needs stronger proof -> rework gen 2",
	}); err != nil {
		t.Fatalf("WitnessReview dissent: %v", err)
	}

	sGen2, _ := mgr.GetSwarm(snap.SwarmID)
	if sGen2.Tasks["t_reheat"].Generation != 2 {
		t.Fatalf("expected t_reheat Generation=2 after blocking dissent, got %d", sGen2.Tasks["t_reheat"].Generation)
	}
	// On gen 2, verify WitnessReview set AnnealBlockedGen = gen 2 (anti-thrash across dissent rework).
	if sGen2.Members["w1"].AnnealBlockedGen != 2 {
		t.Fatalf("expected AnnealBlockedGen=2 after WitnessReview dissent rework, got %d", sGen2.Members["w1"].AnnealBlockedGen)
	}
	pastCooldown(ls, "w1")
	ls.mu.Lock()
	blockedGen2, _ := ls.tryAnnealMemberModelLocked(ls.state.Members["w1"], "t_reheat", "anti_thrash_gen2")
	ls.mu.Unlock()
	if blockedGen2 {
		t.Fatalf("expected AnnealBlockedGen==2 to stay re-heated during gen 2 rework")
	}

	// Report gen 2 and accept -> AnnealBlockedGen resets to 0 when no other active tasks exist.
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_reheat",
		Content: "gen2 fixed deliverable", Summary: "gen2 fixed",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: v1.ConversationID, TaskName: "t_reheat",
		Dissent: false, Assessment: "Verified on gen 2",
	}); err != nil {
		t.Fatalf("WitnessReview accept: %v", err)
	}
	sAccepted, _ := mgr.GetSwarm(snap.SwarmID)
	if sAccepted.Tasks["t_reheat"].Status != TaskStatusAccepted {
		t.Fatalf("expected t_reheat accepted, got %s", sAccepted.Tasks["t_reheat"].Status)
	}
	if sAccepted.Members["w1"].AnnealBlockedGen != 0 {
		t.Fatalf("expected AnnealBlockedGen cleared to 0 on task accept, got %d", sAccepted.Members["w1"].AnnealBlockedGen)
	}

	// Step 5: Automatic symmetric re-heat triggered directly by WitnessReview blocking dissent on an annealed worker.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t_reheat_dissent", Purpose: "anneal then witness dissent",
		DissentPolicy: "block", Witnesses: []string{"v1"}, OwnedPaths: []string{"rh2/**"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_reheat_dissent", Assignee: "w1", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	ls.mu.Lock()
	wBeforeDissent := cloneMember(ls.state.Members["w1"])
	ls.mu.Unlock()
	if wBeforeDissent.AnnealStep != 1 || wBeforeDissent.AnnealedFrom == "" {
		t.Fatalf("expected ClaimTask to anneal w1 before dissent, got step=%d from=%q", wBeforeDissent.AnnealStep, wBeforeDissent.AnnealedFrom)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_reheat_dissent",
		Content: "weak draft on annealed model", Summary: "weak",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: v1.ConversationID, TaskName: "t_reheat_dissent",
		Dissent: true, Assessment: "Annealed model missed proof -> auto re-heat on gen 2",
	}); err != nil {
		t.Fatal(err)
	}
	sReheatDissent, _ := mgr.GetSwarm(snap.SwarmID)
	wAfterDissent := sReheatDissent.Members["w1"]
	if wAfterDissent.AnnealStep != 0 || wAfterDissent.ModelEnum != w1.ModelEnum || wAfterDissent.AnnealBlockedGen != 2 {
		t.Fatalf("expected WitnessReview dissent to symmetrically re-heat w1 (step=0 enum=%q blockedGen=2), got step=%d enum=%q blockedGen=%d",
			w1.ModelEnum, wAfterDissent.AnnealStep, wAfterDissent.ModelEnum, wAfterDissent.AnnealBlockedGen)
	}
}

func TestAnnealingConcurrentBlackboardAndDispatchRace(t *testing.T) {
	ctx := context.Background()
	mgr, als := newAnnealTestManager(t)

	coordConv := "conv-race-coord"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Race Swarm",
		GoalPurpose:       "Hammer blackboard hook, watchdog, and thermostat concurrently under -race",
		CoordinatorConvID: coordConv,
		AutoSettle:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	ls, _ := mgr.getLiveShallow(snap.SwarmID)
	workers := make([]*MemberRecord, 0, 4)
	for i := 0; i < 4; i++ {
		w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: fmt.Sprintf("wr-%d", i),
			Role: RoleWorker, Model: "auto", Brief: "race worker", StartParked: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		workers = append(workers, w)
	}

	wd := newSwarmWatchdog(mgr, als, 5*time.Millisecond)
	var wg sync.WaitGroup
	for i, w := range workers {
		i, w := i, w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				_, _ = mgr.PutBlackboardEntry(ctx, PutBlackboardRequest{
					SwarmID: snap.SwarmID, CallerConvID: w.ConversationID,
					Kind: BlackboardKindContract, Domain: "d", Title: fmt.Sprintf("c-%d-%d", i, j), Body: "contract",
				})
				als.setStepCount(w.ConversationID, uint32(12+j))
				mgr.UsageTracker().ApplyMonotonicUsage(w.ConversationID, lsclient.TokenUsage{InputTokens: int64(82000 + j*100)})
				pastCooldown(ls, w.Name)
				ls.mu.Lock()
				if m := ls.state.Members[w.Name]; m != nil {
					_, _ = ls.tryAnnealMemberModelLocked(m, "", "race")
				}
				ls.mu.Unlock()
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for k := 0; k < 5; k++ {
			wd.tick()
		}
	}()
	wg.Wait()
	wd.wg.Wait()

	finalSnap, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatal("GetSwarm failed")
	}
	for _, w := range workers {
		mem := finalSnap.Members[w.Name]
		if mem == nil || !mem.ContractPosted {
			t.Fatalf("expected ContractPosted=true for %s after concurrent writes, got %+v", w.Name, mem)
		}
		if mem.ModelEnum == "MODEL_GEMINI_FLASH_LITE" {
			t.Fatalf("warm worker %s illegally dropped to flash-lite under concurrency", w.Name)
		}
	}
	_ = slices.Clone(finalSnap.TaskOrder)
}
