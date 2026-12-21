package decisions

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

func withCustomDefaultFariParams(t *testing.T, mutate func(*taperpolicy.Params)) {
	t.Helper()
	prev := modeltaper.Active()
	t.Cleanup(func() { modeltaper.SetActive(prev) })

	b := prev.Bundle()
	def := b.Tapers["default"]
	mutate(&def.Params)
	src, err := taperpolicy.RenderFari("test override", def.Params, def.Rules, def.Pairs)
	if err != nil {
		t.Fatalf("RenderFari: %v", err)
	}
	def.Source = src
	def.Digest = taperpolicy.Digest(src)
	b.Tapers["default"] = def
	cat, err := modeltaper.FromBundle(b)
	if err != nil {
		t.Fatalf("FromBundle: %v", err)
	}
	modeltaper.SetActive(cat)
}

func TestFariConfigFlagsDefaultOnAndHotReloadable(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "")
	t.Setenv("NECTERE_COGITAMUS_TAPER", "")
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "")
	t.Setenv("NECTERE_COGITAMUS_ARBITER", "")

	// Default ON from embedded Fari 2 policy with zero env vars.
	if !UseResidentTaper(true) || CogitamusTaperShadowOnly() || CogitamusCostMode() != "1" || CogitamusArbiterMode() != "1" {
		t.Fatalf("expected default-on Fari flags: resident=%t shadow=%t cost=%q arbiter=%q",
			UseResidentTaper(true), CogitamusTaperShadowOnly(), CogitamusCostMode(), CogitamusArbiterMode())
	}

	// Hot-swap Fari overlay to shadow/off without touching env or restarting.
	withCustomDefaultFariParams(t, func(p *taperpolicy.Params) {
		p.TaperModelMode = taperpolicy.ModelModeShadow
		p.CostModelMode = taperpolicy.ModelModeOff
		p.ArbiterMode = taperpolicy.ModelModeShadow
	})
	if !CogitamusTaperShadowOnly() {
		t.Fatal("Fari taper_model_mode=shadow did not activate shadow mode")
	}
	if got := CogitamusCostMode(); got != "" {
		t.Fatalf("Fari cost_model_mode=off returned %q, want empty", got)
	}
	if got := CogitamusArbiterMode(); got != "shadow" {
		t.Fatalf("Fari arbiter_mode=shadow returned %q, want shadow", got)
	}

	// Fari taper_model_mode=off disables resident taper even when default is true.
	withCustomDefaultFariParams(t, func(p *taperpolicy.Params) {
		p.TaperModelMode = taperpolicy.ModelModeOff
	})
	if UseResidentTaper(true) {
		t.Fatal("Fari taper_model_mode=off did not disable resident taper")
	}

	// Explicit env override still takes precedence over Fari config.
	t.Setenv("NECTERE_COGITAMUS_TAPER", "1")
	if !UseResidentTaper(true) {
		t.Fatal("explicit env override should take precedence over Fari off")
	}
}

func TestArbiterBudgetExhaustedVsUnlimitedAndKVEconomics(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "")
	t.Setenv("NECTERE_COGITAMUS_TAPER", "")
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "")
	t.Setenv("NECTERE_COGITAMUS_ARBITER", "")

	// 1. Cost routing: unlimited budget preserves complex tier; exhausted budget conserves to standard,
	//    while critical security task is NEVER downgraded even at 0% exhausted budget.
	complexIn := CostRouterInput{
		Purpose: "Debug intermittent worker race during shutdown",
	}
	unlim, err := EvaluateCogitamusCost(t.Context(), nil, complexIn, ShadowMeta{})
	if err != nil || unlim.Observation.PredictedLabel != "complex" || unlim.UsedModel != cogitamus.CostV2ModelID() {
		t.Fatalf("unlimited complex cost failed: %+v, err=%v", unlim, err)
	}
	exhaustedComplex := complexIn
	exhaustedComplex.BudgetConfigured = true
	exhaustedComplex.BudgetRemainingPct = 0 // 0% left, NOT unlimited!
	conserved, err := EvaluateCogitamusCost(t.Context(), nil, exhaustedComplex, ShadowMeta{})
	if err != nil || conserved.Observation.PredictedLabel != "standard" {
		t.Fatalf("exhausted budget should conserve non-critical complex -> standard: %+v, err=%v", conserved, err)
	}
	exhaustedSecurity := CostRouterInput{
		Purpose:            "Audit authorization and cryptographic signature enforcement",
		BudgetConfigured:   true,
		BudgetRemainingPct: 0,
	}
	secRes, err := EvaluateCogitamusCost(t.Context(), nil, exhaustedSecurity, ShadowMeta{})
	if err != nil || secRes.Observation.PredictedLabel != "critical" {
		t.Fatalf("exhausted budget must NEVER downgrade critical security task: %+v, err=%v", secRes, err)
	}

	// 2. Mid-task taper: warm Opus thinking switch with net-loss bust is HELD (keep)
	//    by TaperV2 + Arbiter + Fari policy; cold Opus thinking switch steps down.
	b := TaperBackend{Resident: true}
	warmOpus := ModelTaperInput{
		CurrentModelLabel:       "opus-high",
		ExperimentCategory:      "thinking_effort",
		EditCount:               3,
		TestRunCount:            2,
		ModelCalls:              5,
		StepCount:               16,
		ContextTokens:           150_000,
		CacheCold:               false,
		CacheBustUSD:            1.35,
		ExpectedSavingsUSD:      0.29,
		FromPricingRank:         4,
		ToPricingRank:           4,
		EstimatedRemainingCalls: 6,
		CanTaperThinking:        true,
		CanEscalate:             true,
	}
	wRes, err := b.EvaluateTaper(t.Context(), warmOpus, ShadowMeta{TaskName: "opus-warm"})
	if err != nil || wRes.Observation.PredictedLabel != "keep" {
		t.Fatalf("warm opus KV-bust net-loss must keep: %+v, err=%v", wRes, err)
	}

	coldOpus := warmOpus
	coldOpus.CacheCold = true
	coldOpus.CacheBustUSD = 0
	coldOpus.ExpectedSavingsUSD = 0.29
	cRes, err := b.EvaluateTaper(t.Context(), coldOpus, ShadowMeta{TaskName: "opus-cold"})
	if err != nil || cRes.Observation.PredictedLabel != "taper_thinking" {
		t.Fatalf("cold opus thinking switch should taper_thinking: %+v, err=%v", cRes, err)
	}

	// 3. Distressed worker escalates with still_hard=true even on exhausted budget.
	distressed := warmOpus
	distressed.RecentErrorCount = 3
	distressed.Generation = 2
	distressed.BudgetConfigured = true
	distressed.BudgetRemainingPct = 0
	eRes, err := b.EvaluateTaper(t.Context(), distressed, ShadowMeta{TaskName: "opus-distressed"})
	if err != nil || eRes.Observation.PredictedLabel != "escalate" {
		t.Fatalf("distressed worker must escalate: %+v, err=%v", eRes, err)
	}
	if hard, _, _, ok := eRes.NoulAnswer("still_hard"); !ok || !hard {
		t.Fatalf("expected still_hard=true on distressed worker, got ok=%t val=%t", ok, hard)
	}
	if _, rem, _, ok := eRes.ScoreAnswer("remaining_difficulty"); !ok || rem < 2 {
		t.Fatalf("expected remaining_difficulty>=2 on distressed worker, got ok=%t level=%d", ok, rem)
	}
}
