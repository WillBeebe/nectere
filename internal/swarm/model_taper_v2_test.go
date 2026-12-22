package swarm

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/codevents"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
)

func makeHealthyV2Models() []lsclient.ModelInfo {
	return makeCatalogWith(time.Now().UTC(), map[string]float64{
		synthBucketAlpha:     90,
		synthBucketBetaWTU:   90,
		synthBucketFlashNext: 90,
		synthBucketProNext:   90,
		synthBucketLite:      90,
		synthBucket3P:        90,
	})
}

func setHealthyV2Catalog(tls *taperTestLS) []lsclient.ModelInfo {
	models := makeHealthyV2Models()
	tls.setModels(models)
	return models
}

func spawnExactTaperable(f *swarmFixture, tls *taperTestLS, role, name, alias, enum string) *MemberRecord {
	f.t.Helper()
	setThinkingCatalog(tls)
	m := f.spawn(name, role, alias, func(r *SpawnMemberRequest) {
		r.StartParked = true
		r.AllowSpillover = true
	})
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, m.Name, func(mr *MemberRecord) {
		mr.ModelEnum = enum
		mr.ModelRequested = alias
		mr.ModelLabel = alias
		mr.AllowSpillover = true
	})
	ls.mu.Unlock()
	setHealthyV2Catalog(tls)
	wantEq(f.t, f.state().Members[m.Name].ModelEnum, enum, "initial model for "+name)
	return f.state().Members[m.Name]
}

func TestModelTaperV2_CacheBreakEvenAndSingleJump(t *testing.T) {
	var remLevel atomic.Int32
	tr := &taperTestTransport{
		handler: func(_ string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			return makeModelTaperResp("taper_thinking", 0.94, false, int(remLevel.Load()))
		},
	}
	h, tls, _ := newTaperTestHarness(t, tr)
	setHealthyV2Catalog(tls)
	h.mgr.dynamicModel.safeStepGraceTimeout = 500 * time.Millisecond
	h.mgr.SetTimingForTests(10*time.Minute, 10*time.Millisecond) // disable periodic watchdog ticker for deterministic synchronous evals

	f := h.initSwarm("conv-coord-v2-be", "Taper V2 Break-Even", "Verify break-even gate and single-jump", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.MinStepsBeforeTaper = 3
			p.MinModelCallsBeforeTaper = 1
			p.CheckIntervalSteps = 1
			p.CheckIntervalCalls = 1
			p.MaxSwitchesPerGen = 3
			p.CacheBreakEvenGate = true
			p.SingleJumpOnCacheBust = true
		})
	})

	// 1. Warm 200k context with tiny thinking tokens (remLevel=0 -> 1 call) -> blocked by cache-bust gate.
	wBlock := spawnExactTaperable(f, tls, RoleWorker, "w-block", "alpha-xhigh", synthCodeAlphaXHigh)
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("t_block", "Small savings warm context", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"a/b.go"} })
	claimAndWake(f, "t_block", wBlock.Name)
	wBlockConv := f.conv(wBlock.Name)
	remLevel.Store(0)
	tls.setSessionState(wBlockConv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 8,
		Usage: &lsclient.TokenUsage{
			InputTokens:             20_000,
			CacheReadTokens:         180_000,
			OutputTokens:            1_000,
			ThinkingTokens:          1_000,
			ModelCalls:              2,
			LastCallContextTokens:   200_000,
			LastCallCacheReadTokens: 180_000,
			LastCallInputTokens:     20_000,
			LastCallOutputTokens:    500,
		},
	})
	sw, act, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_block", wBlock.Name)
	noErr(t, err, "break-even block eval")
	wantTrue(t, !sw && act == "keep", "expected cache-bust block -> keep, got sw=%v act=%q", sw, act)
	wantEq(t, f.state().Members[wBlock.Name].ModelEnum, synthCodeAlphaXHigh, "model unchanged when blocked by cache bust")
	wantEq(t, len(tls.cancelledList()), 0, "0 cancels when blocked by cache bust")

	h.mgr.dynamicModel.mu.Lock()
	stBlock := h.mgr.dynamicModel.trials[taperTaskKey{swarmID: f.id, taskName: "t_block"}]
	var blockNotes string
	if stBlock != nil {
		blockNotes = stBlock.Notes
	}
	h.mgr.dynamicModel.mu.Unlock()
	wantContains(t, blockNotes, "cache_bust_blocked", "trial note records cache_bust_blocked")

	reqs := tr.snapshotReqs(decisions.HookModelTaper)
	wantTrue(t, len(reqs) >= 1, "expected at least 1 model_taper prompt")
	pTxt := promptInputText(reqs[len(reqs)-1])
	wantContains(t, pTxt, "ctx_tokens: 200000", "prompt includes ctx_tokens")
	wantContains(t, pTxt, "WARM KV-CACHE BUST", "prompt includes cache_bust_warning")

	// 2. Warm 100k context with large thinking tokens (remLevel=3 -> 7 calls) -> single-jump alpha-xhigh -> alpha-low!
	wJump := spawnExactTaperable(f, tls, RoleWorker, "w-jump", "alpha-xhigh", synthCodeAlphaXHigh)
	f.task("t_jump", "High savings single jump", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"a/j.go"} })
	claimAndWake(f, "t_jump", wJump.Name)
	wJumpConv := f.conv(wJump.Name)
	remLevel.Store(3)
	tls.setSessionState(wJumpConv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 8,
		Usage: &lsclient.TokenUsage{
			InputTokens:             20_000,
			CacheReadTokens:         80_000,
			OutputTokens:            4_000,
			ThinkingTokens:          200_000,
			ModelCalls:              2,
			LastCallContextTokens:   100_000,
			LastCallCacheReadTokens: 80_000,
			LastCallInputTokens:     20_000,
			LastCallOutputTokens:    2_000,
		},
	})
	sw, act, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_jump", wJump.Name)
	noErr(t, err, "single-jump eval")
	wantTrue(t, sw && act == "taper_thinking", "expected taper_thinking switch, got sw=%v act=%q", sw, act)
	wantEq(t, f.state().Members[wJump.Name].ModelEnum, synthCodeAlphaLow, "warm bust single-jumps directly alpha-xhigh -> alpha-low")

	h.mgr.dynamicModel.mu.Lock()
	stJump := h.mgr.dynamicModel.trials[taperTaskKey{swarmID: f.id, taskName: "t_jump"}]
	wantTrue(t, stJump != nil && len(stJump.Switches) == 1, "expected 1 switch event on t_jump")
	evJump := stJump.Switches[0]
	hasPendingObs := stJump.HasPendingCacheObservation
	h.mgr.dynamicModel.mu.Unlock()
	wantTrue(t, evJump.IsSingleJump, "IsSingleJump=true")
	wantTrue(t, !evJump.CacheColdBefore, "CacheColdBefore=false")
	wantEq(t, evJump.ContextTokens, int64(100_000), "ContextTokens recorded")
	wantEq(t, evJump.CacheBustTokens, int64(100_000), "CacheBustTokens recorded")
	wantTrue(t, evJump.EstimatedBustUSD > 0 && evJump.EstimatedSavingsUSD > evJump.EstimatedBustUSD,
		"expected positive bust/savings telemetry: bust=%v savings=%v", evJump.EstimatedBustUSD, evJump.EstimatedSavingsUSD)
	wantTrue(t, hasPendingObs, "warm switch arms HasPendingCacheObservation")

	// 3. Single-jump respects floorRank (alpha-low is CostRank 2 in synthetic profile, so floorRank=3 stops at alpha-high;
	// on model_tier read-only, floorRank=2 stops at flash-next while floorRank=0 jumps to lite).
	models := makeHealthyV2Models()
	floorDec, ok := selectLowestEligibleDownRung(TaperRungRequest{
		CurrentEnum:   synthCodeAlphaXHigh,
		Role:          RoleWorker,
		Models:        models,
		Now:           time.Now().UTC(),
		AllowLiteTail: false,
	}, ModelExpCategoryThinkingEffort, InferModelCostRank("", synthCodeAlphaXHigh, ""), 3)
	wantTrue(t, ok && floorDec.Enum == synthCodeAlphaHigh, "floorRank=3 stops single jump at alpha-high, got ok=%v dec=%+v", ok, floorDec)
	tierFloorDec, ok := selectLowestEligibleDownRung(TaperRungRequest{
		CurrentEnum: synthCodeProNext,
		Role:        RoleWorker,
		Models:      models,
		Now:         time.Now().UTC(),
		ReadOnly:    true,
	}, ModelExpCategoryModelTier, 4, 2)
	wantTrue(t, ok && tierFloorDec.Enum == synthCodeFlashNext, "model_tier floorRank=2 stops at flash-next, got ok=%v dec=%+v", ok, tierFloorDec)
	tierNoFloorDec, ok := selectLowestEligibleDownRung(TaperRungRequest{
		CurrentEnum: synthCodeProNext,
		Role:        RoleWorker,
		Models:      models,
		Now:         time.Now().UTC(),
		ReadOnly:    true,
	}, ModelExpCategoryModelTier, 4, 0)
	wantTrue(t, ok && tierNoFloorDec.Enum == synthCodeLite, "model_tier floorRank=0 single-jumps to lite, got ok=%v dec=%+v", ok, tierNoFloorDec)

	// 4. Cold cache (LastCallCacheReadTokens==0) takes a single step (alpha-xhigh -> alpha-high), not a single-jump.
	wCold := spawnExactTaperable(f, tls, RoleWorker, "w-cold", "alpha-xhigh", synthCodeAlphaXHigh)
	f.task("t_cold", "Cold cache single step", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"a/c.go"} })
	claimAndWake(f, "t_cold", wCold.Name)
	wColdConv := f.conv(wCold.Name)
	remLevel.Store(0)
	tls.setSessionState(wColdConv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 8,
		Usage: &lsclient.TokenUsage{
			InputTokens:             100_000,
			OutputTokens:            1_000,
			ThinkingTokens:          500,
			ModelCalls:              2,
			LastCallContextTokens:   100_000,
			LastCallCacheReadTokens: 0,
			LastCallInputTokens:     100_000,
		},
	})
	sw, act, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_cold", wCold.Name)
	noErr(t, err, "cold cache eval")
	wantTrue(t, sw && act == "taper_thinking", "cold cache allows taper without bust block")
	wantEq(t, f.state().Members[wCold.Name].ModelEnum, synthCodeAlphaHigh, "cold cache steps down 1 rung alpha-xhigh -> alpha-high")

	h.mgr.dynamicModel.mu.Lock()
	evCold := h.mgr.dynamicModel.trials[taperTaskKey{swarmID: f.id, taskName: "t_cold"}].Switches[0]
	h.mgr.dynamicModel.mu.Unlock()
	wantTrue(t, evCold.CacheColdBefore && !evCold.IsSingleJump, "cold cache sets CacheColdBefore=true, IsSingleJump=false")
	wantEq(t, evCold.CacheBustTokens, int64(0), "cold cache has 0 CacheBustTokens")

	// Idle >= CacheColdIdleSec also marks cacheCold=true even when LastCallCacheReadTokens > 0.
	idleEval := h.mgr.dynamicModel.evaluateSwitchCache(
		h.ctx, DefaultDynamicModelPolicy(), taperTaskKey{swarmID: f.id, taskName: "t_cold"}, 1,
		TaperRungRequest{CurrentEnum: synthCodeAlphaXHigh, Role: RoleWorker, Models: models, Now: time.Now().UTC()},
		ModelExpCategoryThinkingEffort, "alpha",
		synthCodeAlphaXHigh, "", "alpha-xhigh",
		TaperRungDecision{Enum: synthCodeAlphaHigh, Alias: "alpha-high", CostRank: 3},
		4, 0,
		&lsclient.TokenUsage{LastCallContextTokens: 100_000, LastCallCacheReadTokens: 90_000, LastCallInputTokens: 10_000, ModelCalls: 2},
		lsclient.TokenUsage{ThinkingTokens: 100, ModelCalls: 2},
		2, 1, int64(DefaultCompactCacheColdIdleSec+10), models, false, false, true,
	)
	wantTrue(t, idleEval.cacheCold && !idleEval.isSingleJump && idleEval.breakEven.CacheBustUSD == 0,
		"idle >= CacheColdIdleSec treats cache as cold: %+v", idleEval)
}

func TestModelTaperV2_EmpiricalKVCacheLearning(t *testing.T) {
	tr := &taperTestTransport{
		handler: func(_ string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			return makeModelTaperResp("taper_thinking", 0.94, false, 3)
		},
	}
	h, tls, _ := newTaperTestHarness(t, tr)
	setHealthyV2Catalog(tls)
	h.mgr.SetTimingForTests(10*time.Minute, 10*time.Millisecond) // disable periodic watchdog ticker for deterministic synchronous evals
	f := h.initSwarm("conv-coord-v2-kv", "Taper V2 KV Learning", "Verify empirical KV-cache learning", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.MinStepsBeforeTaper = 2
			p.MinModelCallsBeforeTaper = 1
			p.CheckIntervalSteps = 1
			p.CheckIntervalCalls = 1
			p.CacheBreakEvenGate = true
			p.SingleJumpOnCacheBust = false // isolate pair alpha-xhigh -> alpha-high
		})
	})
	spawnParked(f, "v1", RoleVerifier, "opus-high")

	// 1. Warm switch alpha-xhigh -> alpha-high, then observe preserved KV cache on callDelta==1.
	w1 := spawnExactTaperable(f, tls, RoleWorker, "w1", "alpha-xhigh", synthCodeAlphaXHigh)
	f.task("t_pres", "Preserved KV cache", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"kv/1.go"} })
	claimAndWake(f, "t_pres", w1.Name)
	w1Conv := f.conv(w1.Name)
	tls.setSessionState(w1Conv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 6,
		Usage: &lsclient.TokenUsage{
			InputTokens:             20_000,
			CacheReadTokens:         80_000,
			ThinkingTokens:          200_000,
			ModelCalls:              2,
			LastCallContextTokens:   100_000,
			LastCallCacheReadTokens: 80_000,
			LastCallInputTokens:     20_000,
		},
	})
	sw, _, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_pres", w1.Name)
	noErr(t, err, "switch t_pres")
	wantTrue(t, sw, "t_pres switched")
	wantEq(t, f.state().Members[w1.Name].ModelEnum, synthCodeAlphaHigh, "t_pres switched to alpha-high")

	// Report task with callDelta==1 showing 90k cache read out of 100k context -> preserved=true.
	tls.setSessionState(w1Conv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 8,
		Usage: &lsclient.TokenUsage{
			InputTokens:             30_000,
			CacheReadTokens:         170_000,
			ThinkingTokens:          210_000,
			ModelCalls:              3,
			LastCallContextTokens:   100_000,
			LastCallCacheReadTokens: 90_000,
			LastCallInputTokens:     10_000,
		},
	})
	f.report(w1.Name, "t_pres", "done")
	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush pending cache observation for t_pres")

	h.mgr.dynamicModel.mu.Lock()
	evPres := h.mgr.dynamicModel.trials[taperTaskKey{swarmID: f.id, taskName: "t_pres"}].Switches[0]
	h.mgr.dynamicModel.mu.Unlock()
	wantTrue(t, evPres.CachePreserved != nil && *evPres.CachePreserved, "CachePreserved=true recorded on switch event")
	pres, known := h.mgr.dynamicModel.kvCacheObservedPreserved(synthCodeAlphaXHigh, synthCodeAlphaHigh)
	wantTrue(t, known && pres, "kvCachePreserved map learned true for alpha-xhigh->alpha-high")

	// Subsequent switch with tiny savings and 200k warm context is NOT blocked or single-jumped because pair is proven preserved!
	models := makeHealthyV2Models()
	polSJ := DefaultDynamicModelPolicy()
	polSJ.CacheBreakEvenGate = true
	polSJ.SingleJumpOnCacheBust = true
	evNext := h.mgr.dynamicModel.evaluateSwitchCache(
		h.ctx, polSJ, taperTaskKey{swarmID: f.id, taskName: "t_pres"}, 1,
		TaperRungRequest{CurrentEnum: synthCodeAlphaXHigh, Role: RoleWorker, Models: models, Now: time.Now().UTC()},
		ModelExpCategoryThinkingEffort, "alpha",
		synthCodeAlphaXHigh, "", "alpha-xhigh",
		TaperRungDecision{Enum: synthCodeAlphaHigh, Alias: "alpha-high", CostRank: 3},
		4, 0,
		&lsclient.TokenUsage{LastCallContextTokens: 200_000, LastCallCacheReadTokens: 190_000, LastCallInputTokens: 10_000, ModelCalls: 2},
		lsclient.TokenUsage{ThinkingTokens: 100, ModelCalls: 2},
		2, 1, 0, models, false, false, true,
	)
	wantTrue(t, evNext.cachePreserved && !evNext.isSingleJump && !evNext.breakEven.BlockedByCacheBust && evNext.target.Enum == synthCodeAlphaHigh,
		"learned preserved pair skips bust penalty and single-jump: %+v", evNext)
	wantTrue(t, !evNext.cacheCold && evNext.fariAdvice.State.CacheState == "warm",
		"warm preserved pair must not be classified as cold in Fari advice: %+v", evNext.fariAdvice.State)

	// Cold preserved pair still reports CacheState="cold" when cache is actually cold.
	evColdPreserved := h.mgr.dynamicModel.evaluateSwitchCache(
		h.ctx, polSJ, taperTaskKey{swarmID: f.id, taskName: "t_pres"}, 1,
		TaperRungRequest{CurrentEnum: synthCodeAlphaXHigh, Role: RoleWorker, Models: models, Now: time.Now().UTC()},
		ModelExpCategoryThinkingEffort, "alpha",
		synthCodeAlphaXHigh, "", "alpha-xhigh",
		TaperRungDecision{Enum: synthCodeAlphaHigh, Alias: "alpha-high", CostRank: 3},
		4, 0,
		&lsclient.TokenUsage{LastCallContextTokens: 200_000, LastCallCacheReadTokens: 0, LastCallInputTokens: 200_000, ModelCalls: 2},
		lsclient.TokenUsage{ThinkingTokens: 100, ModelCalls: 2},
		2, 1, 0, models, false, false, true,
	)
	wantTrue(t, evColdPreserved.cacheCold && evColdPreserved.cachePreserved && evColdPreserved.fariAdvice.State.CacheState == "cold",
		"cold preserved pair reports cold Fari CacheState: %+v", evColdPreserved.fariAdvice.State)

	// 2. Busted case: callDelta==1 with 0 cache read, 100k uncached input -> preserved=false.
	w2 := spawnExactTaperable(f, tls, RoleWorker, "w2", "alpha-xhigh", synthCodeAlphaXHigh)
	f.task("t_bust", "Busted KV cache", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"kv/2.go"} })
	claimAndWake(f, "t_bust", w2.Name)
	w2Conv := f.conv(w2.Name)
	tls.setSessionState(w2Conv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 6,
		Usage: &lsclient.TokenUsage{
			InputTokens:             20_000,
			CacheReadTokens:         80_000,
			ThinkingTokens:          200_000,
			ModelCalls:              2,
			LastCallContextTokens:   100_000,
			LastCallCacheReadTokens: 80_000,
			LastCallInputTokens:     20_000,
		},
	})
	sw, _, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_bust", w2.Name)
	noErr(t, err, "switch t_bust")
	wantTrue(t, sw, "t_bust switched")

	tls.setSessionState(w2Conv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 8,
		Usage: &lsclient.TokenUsage{
			InputTokens:             120_000,
			CacheReadTokens:         80_000,
			ThinkingTokens:          210_000,
			ModelCalls:              3,
			LastCallContextTokens:   100_000,
			LastCallCacheReadTokens: 0,
			LastCallInputTokens:     100_000,
		},
	})
	f.report(w2.Name, "t_bust", "done")
	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush pending cache observation for t_bust")

	h.mgr.dynamicModel.mu.Lock()
	evBust := h.mgr.dynamicModel.trials[taperTaskKey{swarmID: f.id, taskName: "t_bust"}].Switches[0]
	h.mgr.dynamicModel.mu.Unlock()
	wantTrue(t, evBust.CachePreserved != nil && !*evBust.CachePreserved, "CachePreserved=false recorded on switch event")
	pres, known = h.mgr.dynamicModel.kvCacheObservedPreserved(synthCodeAlphaXHigh, synthCodeAlphaHigh)
	wantTrue(t, known && !pres, "kvCachePreserved map updated to false after bust")
}

func TestModelTaperV2_DeferredPlannerBoundarySwitch(t *testing.T) {
	tr := &taperTestTransport{
		handler: func(_ string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			return makeModelTaperResp("taper_model", 0.94, false, 1)
		},
	}
	h, tls, _ := newTaperTestHarness(t, tr)
	setHealthyV2Catalog(tls)
	h.mgr.dynamicModel.safeStepGraceTimeout = 2 * time.Second
	h.mgr.SetTimingForTests(10*time.Minute, 10*time.Millisecond) // drive watchdog ticks deterministically

	f := h.initSwarm("conv-coord-v2-def", "Taper V2 Deferred", "Verify non-interrupting planner-boundary defer", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.MinStepsBeforeTaper = 3
			p.MinModelCallsBeforeTaper = 1
			p.CheckIntervalSteps = 1
			p.CheckIntervalCalls = 1
			p.SafeStepGate = true
		})
	})
	spawnParked(f, "v1", RoleVerifier, "opus-high")

	// 1. ActivePlannerResponse=true on downward taper defers immediately (no cancel, no grace wait), then flushes on watchdog tick.
	w1 := spawnTaperable(f, "w1", "pro-next")
	f.task("t_def1", "Defer via watchdog", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"d/1.go"} })
	claimAndWake(f, "t_def1", w1.Name)
	w1Conv := f.conv(w1.Name)
	tls.setSessionState(w1Conv, lsclient.SessionState{
		Status:                "CASCADE_RUN_STATUS_RUNNING",
		StepCount:             6,
		ActivePlannerResponse: true,
		Usage:                 &lsclient.TokenUsage{ModelCalls: 3, InputTokens: 5_000},
	})
	start := time.Now()
	sw, act, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_def1", w1.Name)
	elapsed := time.Since(start)
	noErr(t, err, "defer eval w1")
	wantTrue(t, !sw && act == "", "downward taper with ActivePlannerResponse defers without switching")
	wantTrue(t, elapsed < time.Second, "downward ActivePlannerResponse defer must not sleep grace period, took %v", elapsed)
	wantEq(t, len(tls.cancelledList()), 0, "0 cancels while ActivePlannerResponse=true")

	scKey1 := f.id + ":" + w1.Name
	h.mgr.dynamicModel.mu.Lock()
	p1 := h.mgr.dynamicModel.pendingSwitches[scKey1]
	wantTrue(t, p1 != nil && p1.DeferredForPlanner && p1.ExpiresAt.Sub(p1.QueuedAt) == defaultPendingTaperSwitchTTL,
		"pending switch queued with 60s TTL and DeferredForPlanner=true: %+v", p1)
	h.mgr.dynamicModel.mu.Unlock()

	// Clear ActivePlannerResponse (read-only tool boundary, RUNNING) and tick watchdog -> flushes!
	tls.setSessionState(w1Conv, lsclient.SessionState{
		Status:                "CASCADE_RUN_STATUS_RUNNING",
		StepCount:             7,
		ActivePlannerResponse: false,
		Usage:                 &lsclient.TokenUsage{ModelCalls: 3, InputTokens: 5_000},
	})
	h.mgr.promptSupervisor.tick()
	waitFor(t, 2*time.Second, "watchdog flushes deferred switch for w1", func() bool {
		return f.state().Members[w1.Name].ModelEnum == synthCodeFlashNext && !h.mgr.dynamicModel.hasPendingSwitch(scKey1)
	})
	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "wait for w1 deferred flush goroutine to record switch event")
	h.mgr.dynamicModel.mu.Lock()
	ev1 := h.mgr.dynamicModel.trials[taperTaskKey{swarmID: f.id, taskName: "t_def1"}].Switches[0]
	h.mgr.dynamicModel.mu.Unlock()
	wantTrue(t, ev1.DeferredForPlanner, "TaperSwitchEvent records DeferredForPlanner=true")

	// 2. Flush via NotifyPostToolUse when IDLE -> switches with 0 CancelCascadeInvocation calls!
	w2 := spawnTaperable(f, "w2", "pro-next")
	f.task("t_def2", "Defer via PostToolUse IDLE", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"d/2.go"} })
	claimAndWake(f, "t_def2", w2.Name)
	w2Conv := f.conv(w2.Name)
	tls.setSessionState(w2Conv, lsclient.SessionState{
		Status:                "CASCADE_RUN_STATUS_RUNNING",
		StepCount:             6,
		ActivePlannerResponse: true,
		Usage:                 &lsclient.TokenUsage{ModelCalls: 3, InputTokens: 5_000},
	})
	sw, _, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_def2", w2.Name)
	noErr(t, err, "defer eval w2")
	wantTrue(t, !sw, "w2 deferred")

	cancelsBefore := len(tls.cancelledList())
	tls.setSessionState(w2Conv, lsclient.SessionState{
		Status:                "CASCADE_RUN_STATUS_IDLE",
		StepCount:             7,
		ActivePlannerResponse: false,
		Usage:                 &lsclient.TokenUsage{ModelCalls: 3, InputTokens: 5_000},
	})
	h.mgr.NotifyPostToolUse(w2Conv)
	waitFor(t, 2*time.Second, "NotifyPostToolUse flushes deferred switch for w2", func() bool {
		return f.state().Members[w2.Name].ModelEnum == synthCodeFlashNext
	})
	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "wait for w2 deferred flush goroutine to record switch event")
	wantEq(t, len(tls.cancelledList()), cancelsBefore, "IDLE flush must NOT call CancelCascadeInvocation")
	h.mgr.dynamicModel.mu.Lock()
	ev2 := h.mgr.dynamicModel.trials[taperTaskKey{swarmID: f.id, taskName: "t_def2"}].Switches[0]
	h.mgr.dynamicModel.mu.Unlock()
	wantEq(t, ev2.CanceledCalls, 0, "IDLE flush records CanceledCalls=0")
	wantTrue(t, ev2.DeferredForPlanner, "w2 event records DeferredForPlanner=true")

	// 3. TTL expiry and task/generation mismatch drop pending switch without switching.
	w3 := spawnTaperable(f, "w3", "pro-next")
	f.task("t_def3", "TTL and gen mismatch", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"d/3.go"} })
	claimAndWake(f, "t_def3", w3.Name)
	w3Conv := f.conv(w3.Name)
	scKey3 := f.id + ":" + w3.Name
	tls.setSessionState(w3Conv, lsclient.SessionState{
		Status:                "CASCADE_RUN_STATUS_IDLE",
		StepCount:             6,
		ActivePlannerResponse: false,
		Usage:                 &lsclient.TokenUsage{ModelCalls: 3},
	})
	past := h.mgr.dynamicModel.nowUTC().Add(-2 * time.Second)
	h.mgr.dynamicModel.queuePendingSwitch(scKey3, &pendingTaperSwitch{
		SwarmID: f.id, TaskName: "t_def3", MemberName: w3.Name, ConvID: w3Conv,
		Action: "taper_model", FromEnum: synthCodeProNext,
		Target:     TaperRungDecision{Enum: synthCodeFlashNext, Alias: "flash-next", CostRank: 2},
		Generation: 1, QueuedAt: past.Add(-time.Minute), ExpiresAt: past,
	})
	wantEq(t, h.mgr.FlushDeferredTaperSwitches(h.ctx), 0, "expired pending switch not applied")
	wantTrue(t, !h.mgr.dynamicModel.hasPendingSwitch(scKey3), "expired pending switch evicted")
	wantEq(t, f.state().Members[w3.Name].ModelEnum, synthCodeProNext, "w3 model unchanged after TTL expiry")

	future := h.mgr.dynamicModel.nowUTC().Add(time.Minute)
	h.mgr.dynamicModel.queuePendingSwitch(scKey3, &pendingTaperSwitch{
		SwarmID: f.id, TaskName: "t_def3", MemberName: w3.Name, ConvID: w3Conv,
		Action: "taper_model", FromEnum: synthCodeProNext,
		Target:     TaperRungDecision{Enum: synthCodeFlashNext, Alias: "flash-next", CostRank: 2},
		Generation: 99, QueuedAt: future.Add(-time.Minute), ExpiresAt: future,
	})
	wantEq(t, h.mgr.FlushDeferredTaperSwitches(h.ctx), 0, "mismatched generation pending switch not applied")
	wantTrue(t, !h.mgr.dynamicModel.hasPendingSwitch(scKey3), "mismatched generation pending switch evicted")
	wantEq(t, f.state().Members[w3.Name].ModelEnum, synthCodeProNext, "w3 model unchanged after gen mismatch")
}

func TestModelTaperV2_BidirectionalAndCrossTierEscalation(t *testing.T) {
	var actionChoice atomic.Value
	actionChoice.Store("escalate")
	tr := &taperTestTransport{
		handler: func(_ string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			return makeModelTaperResp(actionChoice.Load().(string), 0.95, true, 4)
		},
	}
	h, tls, _ := newTaperTestHarness(t, tr)
	setHealthyV2Catalog(tls)
	h.mgr.SetTimingForTests(10*time.Minute, 10*time.Millisecond) // disable periodic watchdog ticker for deterministic synchronous evals

	f := h.initSwarm("conv-coord-v2-esc", "Taper V2 Escalation", "Verify upward, cross-tier, and all-role escalation", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.MinStepsBeforeTaper = 2
			p.MinModelCallsBeforeTaper = 1
			p.CheckIntervalSteps = 1
			p.CheckIntervalCalls = 1
			p.CacheBreakEvenGate = true
			p.CrossTierEscalation = true
			p.EscalationAllRoles = false
		})
	})

	// 1. Upward escalation inside thinking_effort is NEVER blocked by warm 200k KV-cache bust gate.
	wUp := spawnExactTaperable(f, tls, RoleWorker, "w-up", "alpha-medium", synthCodeAlphaMed)
	f.task("t_up", "Warm escalate", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"e/up.go"} })
	claimAndWake(f, "t_up", wUp.Name)
	tls.setSessionState(f.conv(wUp.Name), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 6,
		Usage: &lsclient.TokenUsage{
			ModelCalls:              3,
			LastCallContextTokens:   200_000,
			LastCallCacheReadTokens: 195_000,
			LastCallInputTokens:     5_000,
		},
	})
	sw, act, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_up", wUp.Name)
	noErr(t, err, "upward escalate eval")
	wantTrue(t, sw && act == "escalate", "upward escalate must never be blocked by cache-bust gate")
	wantEq(t, f.state().Members[wUp.Name].ModelEnum, synthCodeAlphaHigh, "alpha-medium -> alpha-high")

	// 2. Cross-tier escalation from top rung alpha-xhigh (rank 2) -> pro-next (rank 4).
	wCT := spawnExactTaperable(f, tls, RoleWorker, "w-ct", "alpha-xhigh", synthCodeAlphaXHigh)
	f.task("t_ct", "Cross-tier from alpha-xhigh", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"e/ct.go"} })
	claimAndWake(f, "t_ct", wCT.Name)
	tls.setSessionState(f.conv(wCT.Name), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 6,
		Usage:     &lsclient.TokenUsage{ModelCalls: 3, InputTokens: 4_000},
	})
	sw, act, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_ct", wCT.Name)
	noErr(t, err, "cross-tier eval")
	wantTrue(t, sw && act == "escalate", "cross-tier escalate succeeded")
	wantEq(t, f.state().Members[wCT.Name].ModelEnum, synthCodeProNext, "alpha-xhigh -> pro-next")

	// With CrossTierEscalation=false, top rung alpha-xhigh does NOT escalate cross-tier.
	ls := f.live()
	ls.mu.Lock()
	noCTPol := *ls.aggregate.DynamicModelPolicy()
	noCTPol.CrossTierEscalation = false
	ls.aggregate.SetDynamicModelPolicy(&noCTPol)
	ls.mu.Unlock()
	wNoCT := spawnExactTaperable(f, tls, RoleWorker, "w-noct", "alpha-xhigh", synthCodeAlphaXHigh)
	f.task("t_noct", "Cross-tier disabled", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"e/noct.go"} })
	claimAndWake(f, "t_noct", wNoCT.Name)
	tls.setSessionState(f.conv(wNoCT.Name), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 6,
		Usage:     &lsclient.TokenUsage{ModelCalls: 3, InputTokens: 4_000},
	})
	sw, _, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_noct", wNoCT.Name)
	noErr(t, err, "cross-tier disabled eval")
	wantTrue(t, !sw, "cross-tier escalation blocked when CrossTierEscalation=false")
	wantEq(t, f.state().Members[wNoCT.Name].ModelEnum, synthCodeAlphaXHigh, "w-noct remains alpha-xhigh")

	// Re-enable CrossTierEscalation and test flash-lite -> flash-next on non-read-only task.
	ls.mu.Lock()
	noCTPol.CrossTierEscalation = true
	ls.aggregate.SetDynamicModelPolicy(&noCTPol)
	ls.mu.Unlock()
	wLite := spawnExactTaperable(f, tls, RoleWorker, "w-lite", "flash-lite", synthCodeLite)
	f.task("t_lite", "Lite cross-tier escalate", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"e/lite.go"} })
	claimAndWake(f, "t_lite", wLite.Name)
	tls.setSessionState(f.conv(wLite.Name), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 6,
		Usage:     &lsclient.TokenUsage{ModelCalls: 3, InputTokens: 4_000},
	})
	sw, act, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_lite", wLite.Name)
	noErr(t, err, "lite escalate eval")
	wantTrue(t, sw && act == "escalate", "flash-lite escalated cross-tier")
	wantEq(t, f.state().Members[wLite.Name].ModelEnum, synthCodeFlashNext, "flash-lite -> flash-next")

	// 3. Non-worker role (RolePlanner) gets bidirectional evaluation.
	planner := spawnExactTaperable(f, tls, RolePlanner, "p1", "pro-next", synthCodeProNext)
	f.task("t_plan", "Planner task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"e/plan.go"} })
	claimAndWake(f, "t_plan", planner.Name)
	actionChoice.Store("taper_model")
	tls.setSessionState(f.conv(planner.Name), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 6,
		Usage:     &lsclient.TokenUsage{ModelCalls: 3, InputTokens: 4_000},
	})
	sw, act, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_plan", planner.Name)
	noErr(t, err, "planner taper_model eval")
	wantTrue(t, sw && act == "taper_model", "RolePlanner eligible for mid-task taper")
	wantEq(t, f.state().Members[planner.Name].ModelEnum, synthCodeFlashNext, "RolePlanner pro-next -> flash-next")

	// 4. Verifier excluded when EscalationAllRoles=false; same-family upward-only when EscalationAllRoles=true; coordinator always protected.
	v1 := spawnExactTaperable(f, tls, RoleVerifier, "v-esc", "opus-low", synthCodeOpusLow)
	wRev := spawnExactTaperable(f, tls, RoleWorker, "w-rev", "flash-next", synthCodeFlashNext)
	f.task("t_rev", "Verifier review task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"e/rev.go"}
		r.Witnesses = []string{v1.Name}
	})
	claimAndWake(f, "t_rev", wRev.Name)
	f.report(wRev.Name, "t_rev", "ready for review")
	waitFor(t, 2*time.Second, "verifier woken for t_rev", func() bool {
		m := f.state().Members[v1.Name]
		return m != nil && !m.WaitingExplicit
	})
	actionChoice.Store("escalate")
	tls.setSessionState(f.conv(v1.Name), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 6,
		Usage:     &lsclient.TokenUsage{ModelCalls: 3, InputTokens: 4_000},
	})
	sw, _, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_rev", v1.Name)
	noErr(t, err, "verifier excluded when EscalationAllRoles=false")
	wantTrue(t, !sw, "verifier excluded by default")

	// Downgrade attempt on verifier MUST be blocked even with EscalationAllRoles=true.
	actionChoice.Store("taper_thinking")
	ls.mu.Lock()
	allRolesPol := *ls.aggregate.DynamicModelPolicy()
	allRolesPol.EscalationAllRoles = true
	ls.aggregate.SetDynamicModelPolicy(&allRolesPol)
	coordMem := ls.aggregate.Member(RoleCoordinator)
	ls.mu.Unlock()
	wantTrue(t, isMemberProtectedFromTaper(coordMem, allRolesPol), "coordinator remains protected even with EscalationAllRoles=true")

	sw, _, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_rev", v1.Name)
	noErr(t, err, "verifier downgrade blocked")
	wantTrue(t, !sw, "verifier must never downgrade")
	wantEq(t, f.state().Members[v1.Name].ModelEnum, synthCodeOpusLow, "verifier stayed on opus-low")

	// Upward escalation on verifier climbs same-family opus-low -> opus-med and tags verifier_only=true.
	actionChoice.Store("escalate")
	sw, act, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_rev", v1.Name)
	noErr(t, err, "verifier upward escalate")
	wantTrue(t, sw && act == "escalate", "verifier escalated upward same-family")
	wantEq(t, f.state().Members[v1.Name].ModelEnum, synthCodeOpusMed, "verifier opus-low -> opus-med")
	expectSysEntry(t, f, "model_escalated_mid_task", func(e BoardEntry) bool {
		return e.TaskName == "t_rev" &&
			e.Meta["verifier_only"] == "true" && e.Meta["to_enum"] == synthCodeOpusMed
	}, "board entry tags verifier_only=true")

	// Same-family guard in SelectCrossTierEscalationRung blocks cross-family jump when only google models exist above rank 2.
	googleOnly := makeCatalogWith(time.Now().UTC(), map[string]float64{synthBucketProNext: 90})
	if dec, ok := SelectCrossTierEscalationRung(TaperRungRequest{
		CurrentEnum:  synthCodeOpusMax,
		CurrentLabel: "Claude Opus (Max)",
		Role:         RoleVerifier,
		Models:       googleOnly,
		Now:          time.Now().UTC(),
	}, true); ok {
		t.Fatalf("expected no cross-family escalation from opus-max, got %+v", dec)
	}
	if dec, ok := SelectCrossTierEscalationRung(TaperRungRequest{
		CurrentEnum:  "MODEL_CLAUDE_HAIKU_SYNTH",
		CurrentLabel: "Claude Haiku",
		Role:         RoleVerifier,
		Models:       googleOnly,
		Now:          time.Now().UTC(),
	}, true); ok {
		t.Fatalf("expected sameFamilyOnly=true to refuse google candidate for anthropic haiku, got %+v", dec)
	}
}

func TestModelTaperV2_SeedKVCacheFromCodeventsAndCrossTierSingleJump(t *testing.T) {
	t.Run("seeds_kvCachePreserved_from_persisted_codevents_on_startup", func(t *testing.T) {
		withSyntheticMultiBucketProfile(t)
		dataDir := t.TempDir()
		store1, err := codevents.OpenStore(dataDir, nil)
		noErr(t, err, "OpenStore1")
		sink1 := codevents.NewSink(store1, 64)
		tls1 := newTaperTestLS()
		mgr1, err := NewManager(tls1, dataDir, dataDir, nil)
		noErr(t, err, "NewManager1")
		mgr1.SetCongestionLoaderForTests(nil)
		mgr1.SetCodifiableSink(sink1)

		mgr1.dynamicModel.mu.Lock()
		stPres := &taperTrialState{
			SwarmID:                    "swm-seed",
			TaskName:                   "t_pres",
			Category:                   ModelExpCategoryThinkingEffort,
			LastSwitchIndex:            0,
			LastSwitchAccountedCalls:   1,
			LastSwitchPreContextTokens: 80_000,
			HasPendingCacheObservation: true,
			Switches:                   []decisions.TaperSwitchEvent{{FromModel: synthCodeAlphaXHigh, ToModel: synthCodeAlphaHigh}},
		}
		mgr1.dynamicModel.observeSwitchCacheLocked(stPres, lsclient.TokenUsage{
			ModelCalls:              2,
			LastCallCacheReadTokens: 60_000,
			LastCallInputTokens:     5_000,
		}, routing.UsageDelta{})

		stBust := &taperTrialState{
			SwarmID:                    "swm-seed",
			TaskName:                   "t_bust",
			Category:                   ModelExpCategoryModelTier,
			LastSwitchIndex:            0,
			LastSwitchAccountedCalls:   1,
			LastSwitchPreContextTokens: 80_000,
			HasPendingCacheObservation: true,
			Switches:                   []decisions.TaperSwitchEvent{{FromModel: synthCodeBetaXHigh, ToModel: synthCodeFlashNext}},
		}
		mgr1.dynamicModel.observeSwitchCacheLocked(stBust, lsclient.TokenUsage{
			ModelCalls:              2,
			LastCallCacheReadTokens: 0,
			LastCallInputTokens:     80_000,
		}, routing.UsageDelta{})
		mgr1.dynamicModel.mu.Unlock()

		noErr(t, sink1.Flush(context.Background()), "sink1 Flush")
		sink1.Close()
		mgr1.Close()

		// Fresh Manager over the same dataDir must re-seed kvCachePreserved from codevents.
		tls2 := newTaperTestLS()
		mgr2, err := NewManager(tls2, dataDir, dataDir, nil)
		noErr(t, err, "NewManager2")
		defer mgr2.Close()

		if pres, known := mgr2.dynamicModel.kvCacheObservedPreserved(synthCodeAlphaXHigh, synthCodeAlphaHigh); !known || !pres {
			t.Fatalf("expected seeded preserve for %s->%s, got preserved=%v known=%v", synthCodeAlphaXHigh, synthCodeAlphaHigh, pres, known)
		}
		if pres, known := mgr2.dynamicModel.kvCacheObservedPreserved(synthCodeBetaXHigh, synthCodeFlashNext); !known || pres {
			t.Fatalf("expected seeded bust for %s->%s, got preserved=%v known=%v", synthCodeBetaXHigh, synthCodeFlashNext, pres, known)
		}
	})

	t.Run("positive_NetSavingsUSD_unlocks_cross_tier_SingleJumpOnCacheBust", func(t *testing.T) {
		var remLevel atomic.Int32
		tr := &taperTestTransport{
			handler: func(_ string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
				return makeModelTaperResp("taper_thinking", 0.94, false, int(remLevel.Load()))
			},
		}
		h, tls, _ := newTaperTestHarness(t, tr)
		setHealthyV2Catalog(tls)
		h.mgr.dynamicModel.safeStepGraceTimeout = 500 * time.Millisecond
		h.mgr.SetTimingForTests(10*time.Minute, 10*time.Millisecond)

		f := h.initSwarm("conv-coord-v2-xjump", "Taper V2 Cross-Tier SingleJump", "Verify positive NetSavingsUSD cross-tier jump", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
				p.Mode = TaperModeActive
				p.TreatmentPct = 100
				p.MinStepsBeforeTaper = 3
				p.MinModelCallsBeforeTaper = 1
				p.CheckIntervalSteps = 1
				p.CheckIntervalCalls = 1
				p.MaxSwitchesPerGen = 3
				p.CacheBreakEvenGate = true
				p.SingleJumpOnCacheBust = true
			})
		})

		// Intra-group thinking taper beta-xhigh -> beta-low has zero token savings
		// when ThinkingTokens == 0 (same base pricing rank 3 on WTU secondary), while
		// cross-tier jump to flash-next (Rank 2) delivers positive NetSavingsUSD across 7 calls.
		wCross := spawnExactTaperable(f, tls, RoleWorker, "w-xjump", "beta-xhigh", synthCodeBetaXHigh)
		spawnParked(f, "v-xjump", RoleVerifier, "opus-high")
		f.task("t_xjump", "Cross-tier single jump profitable", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"x/jump.go"} })
		claimAndWake(f, "t_xjump", wCross.Name)
		remLevel.Store(3)
		tls.setSessionState(f.conv(wCross.Name), lsclient.SessionState{
			Status:    "CASCADE_RUN_STATUS_RUNNING",
			StepCount: 8,
			Usage: &lsclient.TokenUsage{
				InputTokens:             25_000,
				CacheReadTokens:         40_000,
				OutputTokens:            16_000,
				ThinkingTokens:          0,
				ModelCalls:              2,
				LastCallContextTokens:   60_000,
				LastCallCacheReadTokens: 40_000,
				LastCallInputTokens:     20_000,
				LastCallOutputTokens:    8_000,
			},
		})
		sw, act, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_xjump", wCross.Name)
		noErr(t, err, "cross-tier single jump eval")
		wantTrue(t, sw && act == "taper_thinking", "expected cross-tier single jump switch, got sw=%v act=%q", sw, act)
		wantEq(t, f.state().Members[wCross.Name].ModelEnum, synthCodeFlashNext, "beta-xhigh cross-tier single-jumps to flash-next")

		h.mgr.dynamicModel.mu.Lock()
		st := h.mgr.dynamicModel.trials[taperTaskKey{swarmID: f.id, taskName: "t_xjump"}]
		var ev decisions.TaperSwitchEvent
		hasSwitch := st != nil && len(st.Switches) == 1
		if hasSwitch {
			ev = st.Switches[0]
		}
		h.mgr.dynamicModel.mu.Unlock()
		wantTrue(t, hasSwitch && ev.IsSingleJump && ev.EstimatedBustUSD > 0 && ev.EstimatedSavingsUSD > ev.EstimatedBustUSD, "expected single-jump switch with positive NetSavingsUSD, got %+v", ev)
	})
}
