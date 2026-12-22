package swarm

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

func TestFariTaperPolicyLiveWiringAndPerModelTTL(t *testing.T) {
	// 1. DefaultDynamicModelPolicy reflects hot-reloaded Fari 2 modeltaper catalog params.
	prev := modeltaper.Active()
	t.Cleanup(func() { modeltaper.SetActive(prev) })

	b := prev.Bundle()
	def := b.Tapers["default"]
	def.Params.MinConfThinking = 82
	def.Params.CacheMarginPct = 140
	def.Params.SwitchCooldownSec = 55
	src, err := taperpolicy.RenderFari("hot-reload test", def.Params, def.Rules, def.Pairs)
	noErr(t, err, "RenderFari")
	def.Source = src
	def.Digest = taperpolicy.Digest(src)
	b.Tapers["default"] = def
	cat, err := modeltaper.FromBundle(b)
	noErr(t, err, "FromBundle")
	modeltaper.SetActive(cat)

	pol := DefaultDynamicModelPolicy()
	wantEq(t, pol.MinConfThinking, 0.82, "Fari hot-reload min_conf_thinking")
	wantEq(t, pol.SwitchCooldownSec, 55, "Fari hot-reload switch_cooldown_sec")

	// Restore builtin catalog to check Opus 1800s TTL vs standard 300s TTL in evaluateSwitchCache.
	modeltaper.SetActive(prev)
	h, tls, _ := newTaperTestHarness(t, nil)
	models := setHealthyV2Catalog(tls)

	// Opus idle for 900s (< 1800s Fari TTL) MUST remain warm (cacheCold == false) and use 1.15x margin!
	// Without cross-tier single-jump, intra-checkpoint opus-high -> opus-medium is blocked by cache bust.
	noJumpPol := DefaultDynamicModelPolicy()
	noJumpPol.SingleJumpOnCacheBust = false
	opusEval := h.mgr.dynamicModel.evaluateSwitchCache(
		h.ctx, noJumpPol, taperTaskKey{swarmID: "s", taskName: "t"}, 1,
		TaperRungRequest{CurrentLabel: "opus-high", Role: RoleWorker, Models: models, Now: time.Now().UTC()},
		ModelExpCategoryThinkingEffort, "opus",
		"MODEL_OPUS_HIGH", "opus-high", "opus-high",
		TaperRungDecision{Enum: "MODEL_OPUS_MED", Label: "opus-medium", Alias: "opus-medium", CostRank: 4},
		4, 0,
		&lsclient.TokenUsage{LastCallContextTokens: 150_000, LastCallCacheReadTokens: 140_000, LastCallInputTokens: 10_000, ModelCalls: 3},
		lsclient.TokenUsage{ThinkingTokens: 3000, ModelCalls: 3},
		3, 6, 900, models, false, false, false,
	)
	wantTrue(t, !opusEval.cacheCold, "opus at 900s idle (< 1800s Fari TTL) must stay warm")
	wantEq(t, opusEval.breakEven.Margin, 1.15, "opus Fari cache_margin_pct=115 applied")
	wantTrue(t, opusEval.breakEven.BlockedByCacheBust, "warm opus intra-checkpoint thinking switch blocked by cache bust")

	// With SingleJumpOnCacheBust enabled, warm opus unlocks a net-positive cross-tier jump while still keeping 1.15x Fari margin.
	opusCrossEval := h.mgr.dynamicModel.evaluateSwitchCache(
		h.ctx, DefaultDynamicModelPolicy(), taperTaskKey{swarmID: "s", taskName: "t"}, 1,
		TaperRungRequest{CurrentLabel: "opus-high", Role: RoleWorker, Models: models, Now: time.Now().UTC()},
		ModelExpCategoryThinkingEffort, "opus",
		"MODEL_OPUS_HIGH", "opus-high", "opus-high",
		TaperRungDecision{Enum: "MODEL_OPUS_MED", Label: "opus-medium", Alias: "opus-medium", CostRank: 4},
		4, 0,
		&lsclient.TokenUsage{LastCallContextTokens: 150_000, LastCallCacheReadTokens: 140_000, LastCallInputTokens: 10_000, ModelCalls: 3},
		lsclient.TokenUsage{ThinkingTokens: 3000, ModelCalls: 3},
		3, 6, 900, models, false, false, false,
	)
	wantTrue(t, !opusCrossEval.cacheCold && opusCrossEval.crossTier && opusCrossEval.breakEven.Allow, "warm opus cross-tier single-jump unlocks net-positive savings")
	wantEq(t, opusCrossEval.breakEven.Margin, 1.15, "opus Fari cache_margin_pct=115 preserved on cross-tier jump")

	// Opus idle for 1900s (> 1800s Fari TTL) turns cold!
	opusCold := h.mgr.dynamicModel.evaluateSwitchCache(
		h.ctx, DefaultDynamicModelPolicy(), taperTaskKey{swarmID: "s", taskName: "t"}, 1,
		TaperRungRequest{CurrentLabel: "opus-high", Role: RoleWorker, Models: models, Now: time.Now().UTC()},
		ModelExpCategoryThinkingEffort, "opus",
		"MODEL_OPUS_HIGH", "opus-high", "opus-high",
		TaperRungDecision{Enum: "MODEL_OPUS_MED", Label: "opus-medium", Alias: "opus-medium", CostRank: 4},
		4, 0,
		&lsclient.TokenUsage{LastCallContextTokens: 150_000, LastCallCacheReadTokens: 140_000, LastCallInputTokens: 10_000, ModelCalls: 3},
		lsclient.TokenUsage{ThinkingTokens: 3000, ModelCalls: 3},
		3, 6, 1900, models, false, false, false,
	)
	wantTrue(t, opusCold.cacheCold && opusCold.breakEven.CacheBustUSD == 0, "opus past 1800s Fari TTL is cold")
}

func TestStartV2HandsOffExpectMidTaskTaperAndExhaustedBudgetConservesCost(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "")
	t.Setenv("NECTERE_COGITAMUS_TAPER", "")
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "")
	t.Setenv("NECTERE_COGITAMUS_ARBITER", "")

	h, _, _ := newTaperTestHarness(t, nil)
	f := h.initSwarm("coord-handoff", "Cost and taper handoff", "Implement a module and verify", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = true
		})
	})
	w := spawnTaperable(f, "w1", "pro-next")
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("core", "Refactor module layout", func(r *CreateTaskRequest) {
		r.CostTier = CostTierComplex
		r.OwnedPaths = []string{"internal/a.go", "internal/b.go"}
	})
	f.claim("core", w.Name)

	c := h.mgr.dynamicModel
	c.mu.Lock()
	trial := c.trials[taperTaskKey{swarmID: f.id, taskName: "core"}]
	gotExpect := trial != nil && trial.StartExpectedTaper
	c.mu.Unlock()
	wantTrue(t, gotExpect, "StartV2 expect_mid_task_taper must flow onto taperTrialState")

	// Verify exhausted swarm budget conserves non-critical cost routing while protecting critical security tasks.
	fBud := h.initSwarm("coord-budget", "Budget conservation", "Manage work under exhausted budget", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeOff
		})
		r.Budget = &TreeBudget{MaxTokens: 1000, UsedTokens: 1000} // 0% remaining (exhausted!)
	})
	tasks := fBud.tasks(
		CreateTaskRequest{Name: "race", Purpose: "Debug intermittent worker race during shutdown"},
		CreateTaskRequest{Name: "sec", Purpose: "Audit authorization and cryptographic signature enforcement"},
	)
	if tasks[0].CostTier == CostTierComplex || tasks[0].CostTier == CostTierCritical {
		t.Fatalf("exhausted budget should conserve non-critical race task, got %q", tasks[0].CostTier)
	}
	wantEq(t, tasks[1].CostTier, CostTierCritical, "exhausted budget must NEVER downgrade critical security task")

	// Also verify BudgetConfigured flag propagates into live prompt builder.
	spec := decisions.BuildTaskStartRouterPrompt(decisions.TaskStartRouterInput{
		TaskName:           "check",
		Purpose:            "verify budget string",
		BudgetConfigured:   true,
		BudgetRemainingPct: 0,
	})
	wantTrue(t, len(spec.Request.Input) > 0 && spec.Request.Input[0].Text != nil && containsString(spec.Request.Input[0].Text.Text, "0.0% (exhausted)"), "exhausted budget renders explicitly in prompt")
}

func containsString(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexString(s, sub) >= 0)
}

func indexString(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
