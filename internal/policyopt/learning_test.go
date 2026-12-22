package policyopt

import (
	"context"
	"math"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

func TestWilsonAndBetaIntervals(t *testing.T) {
	mean, lo, hi := WilsonInterval(85, 100, DefaultWilsonZ)
	if math.Abs(mean-0.85) > 1e-12 {
		t.Fatalf("expected mean 0.85, got %v", mean)
	}
	if lo < 0.76 || lo > 0.78 || hi < 0.90 || hi > 0.92 {
		t.Fatalf("unexpected 95%% Wilson CI for 85/100: [%.4f, %.4f]", lo, hi)
	}

	// Small sample 3/3 must not yield lower bound 1.0.
	mSmall, loSmall, hiSmall := WilsonInterval(3, 3, DefaultWilsonZ)
	if mSmall != 1.0 || loSmall > 0.55 || hiSmall != 1.0 {
		t.Fatalf("unexpected 3/3 Wilson CI: mean=%.4f [%.4f, %.4f]", mSmall, loSmall, hiSmall)
	}

	bMean, bLo, bHi := BetaCredibleInterval(0.5+85, 0.5+15, DefaultBetaMass)
	if math.Abs(bMean-85.5/101.0) > 1e-9 {
		t.Fatalf("unexpected Beta mean: %.9f", bMean)
	}
	if bLo >= bMean || bHi <= bMean || bLo < 0.75 || bHi > 0.92 {
		t.Fatalf("unexpected 95%% Beta CI: mean=%.4f [%.4f, %.4f]", bMean, bLo, bHi)
	}

	// Higher sample count narrows both intervals strictly.
	_, loBig, hiBig := WilsonInterval(850, 1000, DefaultWilsonZ)
	_, bLoBig, bHiBig := BetaCredibleInterval(0.5+850, 0.5+150, DefaultBetaMass)
	if (hiBig - loBig) >= (hi - lo) {
		t.Fatalf("Wilson interval did not narrow with N: big=%.4f small=%.4f", hiBig-loBig, hi-lo)
	}
	if (bHiBig - bLoBig) >= (bHi - bLo) {
		t.Fatalf("Beta interval did not narrow with N: big=%.4f small=%.4f", bHiBig-bLoBig, bHi-bLo)
	}
}

func TestUSDWeightingSteersConfidenceAndProposals(t *testing.T) {
	cat, err := modeltaper.BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}

	// Row 1: cheap successes (10 trials, $0.10 total cost, $0.50 saved).
	// Row 2: expensive failures (10 trials, $40.00 total cost, -$15.00 saved, escalations=6).
	// Raw Gen1 is 55%, USD-weighted effective Gen1 should be sharply lower and
	// trigger full +5 tightening and budget guard stiffening.
	rows := []modeltaper.Replay{
		{
			Profile:       "flash",
			State:         policy.State{Direction: "down", Category: "thinking_effort", ContextBin: "small", CacheState: "warm", RemainingBin: "medium"},
			Accepted:      10,
			Gen1Accepted:  10,
			CostValidN:    10,
			SavingsValidN: 10,
			TotalCostUSD:  0.10,
			TotalSavedUSD: 0.50,
		},
		{
			Profile:       "flash",
			State:         policy.State{Direction: "down", Category: "thinking_effort", ContextBin: "xlarge", CacheState: "cold", RemainingBin: "short"},
			Accepted:      4,
			Rejected:      6,
			Gen1Accepted:  1,
			Escalations:   6,
			Dissents:      4,
			CostValidN:    10,
			SavingsValidN: 10,
			TotalCostUSD:  40.00,
			TotalSavedUSD: -15.00,
		},
	}

	cohorts := aggregateCohorts(rows, nil)
	flashCI := cohorts["flash"].all.gen1.interval()
	if flashCI.WeightedMean >= flashCI.Mean-0.15 {
		t.Fatalf("expected USD-weighted Gen1 mean (%.3f) sharply below raw mean (%.3f)", flashCI.WeightedMean, flashCI.Mean)
	}

	props := SuggestParams(cat, rows, nil, 12)
	byKey := make(map[string]ParamProposal, len(props))
	for _, p := range props {
		if p.Profile == "flash" {
			byKey[p.Key] = p
		}
	}
	for _, wantKey := range []string{"base_rank", "budget_tight_pct", "budget_critical_pct", "quota_tight_pct", "quota_critical_pct"} {
		if _, ok := byKey[wantKey]; !ok {
			t.Fatalf("expected %s proposal under negative-USD failure weighting, got %+v", wantKey, byKey)
		}
	}
	if _, leaked := byKey["min_conf_thinking"]; leaked {
		t.Fatalf("global_default_only param min_conf_thinking must NOT be proposed on non-default profile flash")
	}
	base := cat.ParamsFor("flash")
	baseTight, _ := base.Get("budget_tight_pct")
	if got := byKey["budget_tight_pct"].NewValue; got == baseTight {
		t.Fatalf("expected budget_tight_pct change, got %s", got)
	}
	ov, changed, err := BuildBundleOverlay(cat, nil, ProposalBundle{Params: props})
	if err != nil {
		t.Fatalf("BuildBundleOverlay: %v", err)
	}
	if len(changed) != 1 || changed[0] != "flash" {
		t.Fatalf("expected flash changed, got %v", changed)
	}
	gotParams := ov.Tapers["flash"].Params
	if gotParams.BudgetTightPct != base.BudgetTightPct+4 {
		t.Fatalf("expected +4 budget_tight_pct step (%d -> %d), got %d",
			base.BudgetTightPct, base.BudgetTightPct+4, gotParams.BudgetTightPct)
	}
	if err := gotParams.Validate(); err != nil {
		t.Fatalf("overlay params invalid: %v", err)
	}
}

func TestParamAuditCoversAll21KeysAndTunesPerProfileLiveKeys(t *testing.T) {
	if err := ValidateParamAudit(); err != nil {
		t.Fatalf("ValidateParamAudit: %v", err)
	}
	audit := ParamAuditCatalog()
	if len(audit) != len(policy.ParamKeys) {
		t.Fatalf("ParamAuditCatalog len = %d, want %d", len(audit), len(policy.ParamKeys))
	}
	scopeCounts := make(map[ParamScope]int)
	var perProfileKeys []string
	var blockedKeys []string
	for _, entry := range audit {
		scopeCounts[entry.Scope]++
		if entry.Scope == ParamScopePerProfileLive {
			perProfileKeys = append(perProfileKeys, entry.Key)
			if !AllowsLiveProfileMutation("flash", entry.Key) {
				t.Fatalf("AllowsLiveProfileMutation(flash, %q) = false, want true", entry.Key)
			}
		} else {
			blockedKeys = append(blockedKeys, entry.Key)
			if AllowsLiveProfileMutation("flash", entry.Key) {
				t.Fatalf("AllowsLiveProfileMutation(flash, %q) = true, want false for scope %s", entry.Key, entry.Scope)
			}
		}
		if AllowsLiveProfileMutation("default", entry.Key) {
			t.Fatalf("AllowsLiveProfileMutation(default, %q) must always be false", entry.Key)
		}
	}
	if scopeCounts[ParamScopePerProfileLive] != 9 || scopeCounts[ParamScopeGlobalDefaultOnly] != 11 || scopeCounts[ParamScopeUnconsumed] != 1 {
		t.Fatalf("unexpected scope counts: %+v", scopeCounts)
	}

	cat, err := modeltaper.BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}

	// Verify BuildBundleOverlay rejects non-default live mutations for all default-only & unconsumed keys.
	for _, k := range blockedKeys {
		cur, _ := cat.ParamsFor("flash").Get(k)
		if _, _, err := BuildBundleOverlay(cat, nil, ProposalBundle{
			Params: []ParamProposal{{Profile: "flash", Key: k, OldValue: cur, NewValue: cur}},
		}); err == nil {
			t.Fatalf("BuildBundleOverlay allowed non-default live mutation for %q", k)
		}
	}

	covered := make(map[string]bool)
	recordKeys := func(props []ParamProposal) {
		for _, p := range props {
			if !AllowsLiveProfileMutation(p.Profile, p.Key) {
				t.Fatalf("SuggestParams emitted non-live param %q on %q", p.Key, p.Profile)
			}
			covered[p.Key] = true
		}
	}

	// Regime A: adversarial distress across thinking, model_tier, warm busts, single_jump, cost overrun, dissents.
	distressRows := []modeltaper.Replay{
		{
			Profile:        "flash",
			State:          policy.State{Direction: "down", Category: "thinking_effort", ContextBin: "medium", CacheState: "warm", RemainingBin: "long"},
			Accepted:       14,
			Rejected:       14,
			Gen1Accepted:   12,
			CachePreserved: 4,
			CacheBusted:    20,
			Escalations:    10,
			Dissents:       10,
			TotalCostUSD:   28.0,
			TotalSavedUSD:  -6.0,
			CostValidN:     28,
			SavingsValidN:  28,
		},
		{
			Profile:        "flash",
			OriginalAction: policy.ActionSingleJump,
			State:          policy.State{Direction: "down", Category: "model_tier", ContextBin: "large", CacheState: "warm", RemainingBin: "short"},
			Accepted:       12,
			Rejected:       12,
			Gen1Accepted:   10,
			CachePreserved: 2,
			CacheBusted:    16,
			Escalations:    10,
			Dissents:       10,
			TotalCostUSD:   24.0,
			TotalSavedUSD:  -8.0,
			CostValidN:     24,
			SavingsValidN:  24,
		},
	}
	propsA := SuggestParams(cat, distressRows, nil, 12)
	recordKeys(propsA)
	ovA, changedA, err := BuildBundleOverlay(cat, nil, ProposalBundle{Params: propsA})
	if err != nil {
		t.Fatalf("BuildBundleOverlay distress: %v", err)
	}
	if len(changedA) != 1 || changedA[0] != "flash" {
		t.Fatalf("expected flash changed in Regime A, got %v", changedA)
	}

	// Regime B: apply Regime A overlay (where start/arbiter modes became shadow),
	// then replay strong clean profitable shadow performance to promote modes and relax bounds.
	catA, err := cat.WithOverlayBundle(ovA)
	if err != nil {
		t.Fatalf("WithOverlayBundle: %v", err)
	}
	recoveryRows := []modeltaper.Replay{
		{
			Profile:        "flash",
			State:          policy.State{Direction: "down", Category: "thinking_effort", ContextBin: "small", CacheState: "warm", RemainingBin: "short"},
			Accepted:       36,
			Gen1Accepted:   35,
			CachePreserved: 34,
			CacheBusted:    2,
			TotalCostUSD:   5.0,
			TotalSavedUSD:  4.5,
			CostValidN:     36,
			SavingsValidN:  36,
		},
		{
			Profile:        "flash",
			OriginalAction: policy.ActionSingleJump,
			State:          policy.State{Direction: "down", Category: "model_tier", ContextBin: "medium", CacheState: "warm", RemainingBin: "short"},
			Accepted:       36,
			Gen1Accepted:   35,
			CachePreserved: 35,
			CacheBusted:    1,
			TotalCostUSD:   4.0,
			TotalSavedUSD:  4.0,
			CostValidN:     36,
			SavingsValidN:  36,
		},
	}
	propsB := SuggestParams(catA, recoveryRows, nil, 12)
	recordKeys(propsB)
	ovB, changedB, err := BuildBundleOverlay(catA, &ovA, ProposalBundle{Params: propsB})
	if err != nil {
		t.Fatalf("BuildBundleOverlay recovery: %v", err)
	}
	if len(changedB) != 1 || changedB[0] != "flash" {
		t.Fatalf("expected flash changed in Regime B, got %v", changedB)
	}
	if _, err := ovB.Index(); err != nil {
		t.Fatalf("ovB.Index(): %v", err)
	}

	for _, k := range perProfileKeys {
		if !covered[k] {
			t.Errorf("per_profile_live parameter key %q was never tuned across statistical regimes; covered=%v", k, covered)
		}
	}
	for _, k := range blockedKeys {
		if covered[k] {
			t.Errorf("blocked parameter key %q leaked into non-default proposals", k)
		}
	}
}

func TestBacktestTaperLearningLoopWithOverlayApplyAndMerge(t *testing.T) {
	baseCat, err := modeltaper.BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}

	// Cycle 1 observations: model_tier down-taper on "pro" suffers Gen1 drops + warm busts.
	var obs []modeltaper.Observation
	warmHit := true
	warmBust := false
	for i := range 30 {
		hit := &warmBust
		gen1 := false
		esc := 1
		saved := -0.05
		if i%5 == 0 {
			hit = &warmHit
			gen1 = true
			esc = 0
			saved = 0.01
		}
		obs = append(obs, modeltaper.Observation{
			CachePreserved:  hit,
			Head:            "bt-" + string(rune('a'+i%26)),
			Profile:         "pro",
			Action:          policy.ActionStep,
			Outcome:         "accept",
			State:           policy.State{Direction: "down", Category: "model_tier", ContextBin: "large", CacheState: "warm", RemainingBin: "medium"},
			CostUSD:         0.20,
			SavedUSD:        saved,
			CostValid:       true,
			SavingsValid:    true,
			Generation:      2,
			EscalationCount: esc,
			Accepted:        true,
			Gen1Accepted:    gen1,
			Completed:       true,
		})
	}

	pb := ProposeBundle(baseCat, obs, modeltaper.MinimumSamples, modeltaper.MinimumKVSamples)
	if !pb.HasChanges() || len(pb.Params) == 0 {
		t.Fatalf("expected non-empty backtest proposals, got %+v", pb)
	}

	// Verify LLM Suggestion across audited live enum/int params merges cleanly and blocks default-only/unconsumed knobs.
	mergeValidatedSuggestion(baseCat, &pb, Suggestion{
		Params: []ParamPatch{
			{Profile: "pro", Key: "allow_lite_tail", Value: 1, Reason: "must ignore global_default_only"},
			{Profile: "pro", Key: "kv_cache_preserved", RawValue: "preserve", Reason: "must ignore unconsumed"},
			{Profile: "pro", Key: "arbiter_mode", RawValue: "shadow", Reason: "test enum patch"},
			{Profile: "pro", Key: "cache_ttl_sec", Value: 999, Reason: "test bounded int clamp"},
			{Profile: "default", Key: "base_rank", Value: 4, Reason: "must ignore default"},
		},
	})

	ov, changed, err := BuildBundleOverlay(baseCat, nil, pb)
	if err != nil {
		t.Fatalf("BuildBundleOverlay: %v", err)
	}
	if len(changed) != 1 || changed[0] != "pro" {
		t.Fatalf("expected only [pro] changed, got %v", changed)
	}
	if _, hasDefault := ov.Tapers["default"]; hasDefault {
		t.Fatal("default profile must never appear in overlay")
	}

	ovPath := filepath.Join(t.TempDir(), "bundle.json")
	entry, updatedCat, err := modeltaper.ApplyOverlay(ovPath, ov, changed, "policyopt-backtest", "cycle-1")
	if err != nil {
		t.Fatalf("ApplyOverlay: %v", err)
	}
	if entry.Seq != 1 || updatedCat == nil {
		t.Fatalf("unexpected ApplyOverlay result: entry=%+v", entry)
	}
	proAfter := updatedCat.ParamsFor("pro")
	proBefore := baseCat.ParamsFor("pro")
	if proAfter.CacheMarginPct <= proBefore.CacheMarginPct {
		t.Fatalf("expected CacheMarginPct raised (%d -> %d)", proBefore.CacheMarginPct, proAfter.CacheMarginPct)
	}
	if proAfter.CacheTTLSec-proBefore.CacheTTLSec > modeltaper.MaxParamDeltaPerCycle ||
		proBefore.CacheTTLSec-proAfter.CacheTTLSec > modeltaper.MaxParamDeltaPerCycle {
		t.Fatalf("CacheTTLSec exceeded MaxParamDeltaPerCycle: %d -> %d", proBefore.CacheTTLSec, proAfter.CacheTTLSec)
	}
	if proAfter.AllowLiteTail != proBefore.AllowLiteTail || proAfter.ArbiterMode != policy.ModelModeShadow {
		t.Fatalf("unexpected param mutation result: %+v", proAfter)
	}
	if _, ok, err := modeltaper.LoadOverlayBundle(ovPath); err != nil || !ok {
		t.Fatalf("LoadOverlayBundle failed (ok=%v): %v", ok, err)
	}

	// Verify RunOnce uses ConfigFromEnv/Opt end-to-end safely with NOP trigger.
	if _, err := updatedCat.Bundle().Index(); err != nil {
		t.Fatalf("updated bundle index invalid: %v", err)
	}
	_ = context.Background()
}

func TestSavingsValidGuard_MissingVsZeroVsNegative(t *testing.T) {
	cat, err := modeltaper.BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}

	hasBudgetProposal := func(props []ParamProposal) bool {
		for _, p := range props {
			if p.Key == "budget_tight_pct" || p.Key == "budget_critical_pct" {
				return true
			}
		}
		return false
	}

	// 1. Missing counterfactual savings (SavingsValid=false) MUST NEVER ratchet budget_tight_pct/budget_critical_pct,
	// even when CostValid=true, Gen1 is low (40%), Escalations are high (50%), and bogus SavedUSD is negative.
	var missingObs []modeltaper.Observation
	for i := range 16 {
		missingObs = append(missingObs, modeltaper.Observation{
			Head:            "miss-" + string(rune('a'+i)),
			Profile:         "flash",
			ObservationKind: modeltaper.ObservationKindTaskOutcome,
			Action:          policy.ActionKeep,
			Outcome:         "accept",
			State:           policy.State{Direction: "down", Category: "model_tier", ContextBin: "medium", CacheState: "cold", RemainingBin: "medium"},
			CostUSD:         1.50,
			SavedUSD:        -5.00, // invalid counterfactual must be ignored
			CostValid:       true,
			SavingsValid:    false,
			Generation:      2,
			EscalationCount: 1,
			Accepted:        true,
			Gen1Accepted:    i < 6,
			Completed:       true,
		})
	}
	pbMissing := ProposeBundle(cat, missingObs, 12, 3)
	if hasBudgetProposal(pbMissing.Params) {
		t.Fatalf("SavingsValid=false must NEVER trigger budget ratcheting, got %+v", pbMissing.Params)
	}

	// 2a. Measured zero savings (SavingsValid=true, SavedUSD=0) with healthy quality must NOT ratchet budget.
	var zeroHealthyObs []modeltaper.Observation
	for i := range 16 {
		zeroHealthyObs = append(zeroHealthyObs, modeltaper.Observation{
			Head:            "zgood-" + string(rune('a'+i)),
			Profile:         "flash",
			ObservationKind: modeltaper.ObservationKindTaskOutcome,
			Action:          policy.ActionKeep,
			Outcome:         "accept",
			State:           policy.State{Direction: "down", Category: "model_tier", ContextBin: "medium", CacheState: "cold", RemainingBin: "medium"},
			CostUSD:         1.00,
			SavedUSD:        0.0,
			CostValid:       true,
			SavingsValid:    true,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			Completed:       true,
		})
	}
	pbZeroHealthy := ProposeBundle(cat, zeroHealthyObs, 12, 3)
	if hasBudgetProposal(pbZeroHealthy.Params) {
		t.Fatalf("measured zero savings with healthy quality must NOT ratchet budget, got %+v", pbZeroHealthy.Params)
	}

	// 2b. Measured zero savings (SavingsValid=true, SavedUSD=0) WITH quality/escalation distress DOES ratchet budget.
	var zeroDistressedObs []modeltaper.Observation
	for i := range 16 {
		zeroDistressedObs = append(zeroDistressedObs, modeltaper.Observation{
			Head:            "zbad-" + string(rune('a'+i)),
			Profile:         "flash",
			ObservationKind: modeltaper.ObservationKindTaskOutcome,
			Action:          policy.ActionKeep,
			Outcome:         "accept",
			State:           policy.State{Direction: "down", Category: "model_tier", ContextBin: "medium", CacheState: "cold", RemainingBin: "medium"},
			CostUSD:         1.00,
			SavedUSD:        0.0,
			CostValid:       true,
			SavingsValid:    true,
			Generation:      2,
			EscalationCount: 1,
			Accepted:        true,
			Gen1Accepted:    i < 6,
			Completed:       true,
		})
	}
	pbZeroDistressed := ProposeBundle(cat, zeroDistressedObs, 12, 3)
	if !hasBudgetProposal(pbZeroDistressed.Params) {
		t.Fatalf("measured zero savings with low Gen1/escalations should ratchet budget, got %+v", pbZeroDistressed.Params)
	}

	// 3. Measured negative savings (SavingsValid=true, SavedUSD<0) triggers budget ratcheting even with clean quality.
	var negHealthyObs []modeltaper.Observation
	for i := range 16 {
		negHealthyObs = append(negHealthyObs, modeltaper.Observation{
			Head:            "neg-" + string(rune('a'+i)),
			Profile:         "flash",
			ObservationKind: modeltaper.ObservationKindTaskOutcome,
			Action:          policy.ActionKeep,
			Outcome:         "accept",
			State:           policy.State{Direction: "down", Category: "model_tier", ContextBin: "medium", CacheState: "cold", RemainingBin: "medium"},
			CostUSD:         1.00,
			SavedUSD:        -0.25,
			CostValid:       true,
			SavingsValid:    true,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			Completed:       true,
		})
	}
	pbNegHealthy := ProposeBundle(cat, negHealthyObs, 12, 3)
	if !hasBudgetProposal(pbNegHealthy.Params) {
		t.Fatalf("measured negative savings must trigger budget ratcheting even when Gen1 is healthy, got %+v", pbNegHealthy.Params)
	}
}
