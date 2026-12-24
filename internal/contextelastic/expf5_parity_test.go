package contextelastic

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"strings"
	"testing"
)

func TestExpF5_NonASCIIUTF8BoundariesAndNaNInf(t *testing.T) {
	const utf8Sample = "catēna — résumé 日本語 🚀"

	// 1. FNV-1a 64-bit byte-for-byte parity with stdlib hash/fnv on non-ASCII UTF-8.
	h := fnv.New64a()
	_, _ = h.Write([]byte(utf8Sample))
	if got, want := fnv64a(utf8Sample), h.Sum64(); got != want {
		t.Fatalf("fnv64a(%q) = %#x, want %#x", utf8Sample, got, want)
	}

	// 2. Replay turn plan preserves non-ASCII UTF-8 model string verbatim.
	rt, err := TryF5ExpPlanReplayTurn(ReplayTurnIn{
		BlockId: "blk_01", BaseModel: utf8Sample, Turn: 2,
		RawTokens: 4000, OutputTokens: 200, ThinkingTokens: 100,
		CacheWarm: true, PrevPromptTokens: 6000, ActiveBlocksCount: 3,
	})
	if err != nil {
		t.Fatalf("TryPlanReplayTurn(utf8): %v", err)
	}
	wantPayload := `{"turn":2,"model":"` + utf8Sample + `","blocks":3}`
	if rt.PayloadJson != wantPayload || rt.PromptTokens != 10000 || rt.CacheReadTokens != 4500 {
		t.Fatalf("TryPlanReplayTurn mismatch: %+v", rt)
	}

	// 3. EstimatePower cap (16384 -> ok), cap+1 (16385 -> ErrInvalidRecord), NaN/Inf fail closed.
	baseCfg := DefaultPowerAnalysisConfig()
	baseCfg.Simulations = 16384
	if _, err := EstimatePower(baseCfg); err != nil {
		t.Fatalf("EstimatePower(cap=16384): %v", err)
	}
	overCfg := DefaultPowerAnalysisConfig()
	overCfg.Simulations = 16385
	if _, err := EstimatePower(overCfg); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("EstimatePower(cap+1=16385) err = %v, want ErrInvalidRecord", err)
	}
	for _, tc := range []struct {
		name   string
		mutate func(*PowerAnalysisConfig)
	}{
		{"nan_baseline", func(c *PowerAnalysisConfig) { c.BaselineAcceptance = math.NaN() }},
		{"inf_baseline", func(c *PowerAnalysisConfig) { c.BaselineAcceptance = math.Inf(1) }},
		{"nan_discordance", func(c *PowerAnalysisConfig) { c.PairedDiscordanceRate = math.NaN() }},
		{"inf_missingness", func(c *PowerAnalysisConfig) { c.MissingnessRate = math.Inf(1) }},
		{"missingness_0.9", func(c *PowerAnalysisConfig) { c.MissingnessRate = 0.9 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := DefaultPowerAnalysisConfig()
			tc.mutate(&c)
			if _, err := EstimatePower(c); !errors.Is(err, ErrInvalidRecord) {
				t.Fatalf("%s: err=%v want ErrInvalidRecord", tc.name, err)
			}
		})
	}

	// 4. EvaluateLearnedBeatsDet fails closed on NaN inputs.
	if ok, err := TryF5ExpEvaluateLearnedBeatsDet(true, math.NaN(), 0, 0, 0.2, 0.0); err != nil || ok {
		t.Fatalf("EvaluateLearnedBeatsDet(NaN latency) = (%v, %v), want (false, nil)", ok, err)
	}

	// 5. Direct cap+1 checks on ComputePairedContrast and ComputeFactorialEffects resamples > 8192.
	pb := []PairedBlockIn{{ClusterIdx: 0, TTokens: 5000, RTokens: 10000, TEv: true, REv: true}}
	if out, err := TryF5ExpComputePairedContrast(pb, nil, PairedContrastCfgIn{Resamples: 8193, AdjAlpha: 0.05, Metering: "token", Seed: 1}); err != nil || out.Ok {
		t.Fatalf("ComputePairedContrast(resamples=8193) = (ok=%v, err=%v), want ok=false", out.Ok, err)
	}
	if out, err := TryF5ExpComputeFactorialEffects([]FactorialArmBlockIn{{Acc0: true}}, 8193, 1); err != nil || out.Ok {
		t.Fatalf("ComputeFactorialEffects(resamples=8193) = (ok=%v, err=%v), want ok=false", out.Ok, err)
	}

	// 6. Cap+1 on fnv64a (>4096 bytes) fails closed cleanly at Fari boundary.
	if _, err := TryF5ExpFnv64aBytes([]byte(strings.Repeat("a", 4097))); err == nil {
		t.Fatalf("TryFnv64aBytes(4097) expected F5-BOUND error")
	}
}

func TestExpF5_FuzzParityAgainstIndependentReference(t *testing.T) {
	// 1. Exhaustive armMaskBits parity over all 8 boolean combinations.
	for mask := 0; mask < 8; mask++ {
		m := ArmMask{ModelTaper: mask&1 != 0, ContextManage: mask&2 != 0, Admission: mask&4 != 0}
		if got := armMaskBits(m); got != mask {
			t.Fatalf("armMaskBits(%+v) = %d, want %d", m, got, mask)
		}
	}

	// 2. RandomizedArmOrder produces a valid bijection across 64 seeds & blocks.
	allArms := AllArmIDs()
	for seed := uint64(1); seed <= 16; seed++ {
		for blk := 0; blk < 4; blk++ {
			ord := RandomizedArmOrder(seed*97, blk, allArms)
			if len(ord) != len(allArms) {
				t.Fatalf("len=%d want %d", len(ord), len(allArms))
			}
			seen := make(map[ArmID]bool, len(allArms))
			for _, a := range ord {
				seen[a] = true
			}
			if len(seen) != len(allArms) {
				t.Fatalf("RandomizedArmOrder not a bijection: %v", ord)
			}
		}
	}

	// 3. FNV-1a parity across varied lengths and UTF-8 payloads.
	inputs := []string{"", "a", "cohort_token_direct", "cohort_call_cli", "日本語-🚀-catēna", strings.Repeat("x", 256)}
	for _, s := range inputs {
		h := fnv.New64a()
		_, _ = h.Write([]byte(s))
		if got, want := fnv64a(s), h.Sum64(); got != want {
			t.Fatalf("fnv64a(%q) = %#x, want %#x", s, got, want)
		}
	}
}

func TestExpF5_W4V2Regressions(t *testing.T) {
	// 1. RandomizedArmOrder boundary n=64, 65, 100 without panic or empty output.
	for _, n := range []int{64, 65, 100} {
		arms := make([]ArmID, n)
		for i := range arms {
			arms[i] = ArmID(fmt.Sprintf("arm_%03d", i))
		}
		ord := RandomizedArmOrder(42, 3, arms)
		if len(ord) != n {
			t.Fatalf("RandomizedArmOrder(n=%d) len=%d", n, len(ord))
		}
		seen := make(map[ArmID]bool, n)
		for _, a := range ord {
			seen[a] = true
		}
		if len(seen) != n {
			t.Fatalf("RandomizedArmOrder(n=%d) not a bijection (unique=%d)", n, len(seen))
		}
	}

	// 2. fnv64a past 4096 bytes matches stdlib.
	big := strings.Repeat("catēna-", 1400)
	h := fnv.New64a()
	_, _ = h.Write([]byte(big))
	if got, want := fnv64a(big), h.Sum64(); got != want {
		t.Fatalf("fnv64a(len=%d) = %#x want %#x", len(big), got, want)
	}

	// 3. BuildReplayEventsForFixture with JSON-special chars, >64B IDs/models, invalid UTF-8.
	fx := SyntheticRootFixture{
		BlockID:             strings.Repeat("blk", 30) + "\xff",
		BaseModel:           "model-\"quoted\"\\\n" + strings.Repeat("x", 60) + "\xfe",
		Metering:            MeteringToken,
		HardWindowTokens:    128000,
		ElasticTargetTokens: 64000,
		Turns:               []SyntheticTurnSpec{{Turn: 1, RawTokens: 1000, OutputTokens: 100, ThinkingTokens: 50}},
	}
	evs := BuildReplayEventsForFixture(fx)
	if len(evs) != 1 {
		t.Fatalf("BuildReplayEventsForFixture len=%d want 1", len(evs))
	}
	var parsed map[string]any
	if err := json.Unmarshal(evs[0].RequestPayload, &parsed); err != nil {
		t.Fatalf("RequestPayload invalid JSON %q: %v", string(evs[0].RequestPayload), err)
	}
	// Short model with quotes also produces valid escaped JSON inside Fari path.
	fxShort := SyntheticRootFixture{
		BlockID: "b1", BaseModel: "m\"q\\\n\t", Metering: MeteringToken,
		Turns: []SyntheticTurnSpec{{Turn: 1, RawTokens: 500}},
	}
	evsShort := BuildReplayEventsForFixture(fxShort)
	if err := json.Unmarshal(evsShort[0].RequestPayload, &parsed); err != nil {
		t.Fatalf("short quoted RequestPayload invalid JSON %q: %v", string(evsShort[0].RequestPayload), err)
	}

	// 4. ComputeFactorialEffects & ComputePairedContrast past 1024 blocks, >8192 resamples, bad metering.
	mkBlock := func(i int, met MeteringClass) MatchedBlockOutcomes {
		byArm := make(map[ArmID]RootRunOutcome, 8)
		for _, a := range AllArmIDs() {
			tok := int64(1000)
			if a == ArmH {
				tok = 500
			}
			byArm[a] = RootRunOutcome{ProcessedTokens: tok, CostKnown: true, EstimatedCostUSD: 0.01, EventualAccepted: true, EndToEndLatencyMs: 100}
		}
		return MatchedBlockOutcomes{BlockID: fmt.Sprintf("blk_%04d", i), Metering: met, ByArm: byArm}
	}
	blocks1025 := make([]MatchedBlockOutcomes, 1025)
	for i := range blocks1025 {
		blocks1025[i] = mkBlock(i, MeteringClass(strings.Repeat("m\xff", 25)))
	}
	eff := ComputeFactorialEffects(blocks1025, 10, 7)
	if len(eff.TokenPerAccEffects) != 7 {
		t.Fatalf("ComputeFactorialEffects(1025) effects=%d", len(eff.TokenPerAccEffects))
	}
	pcBigBlocks := ComputePairedContrast(blocks1025, ArmH, ArmA, ContrastConfig{Resamples: 10, Seed: 1})
	if !pcBigBlocks.TokenRatioDefined || pcBigBlocks.MatchedBlocks != 1025 {
		t.Fatalf("ComputePairedContrast(1025) invalid: %+v", pcBigBlocks)
	}
	pcManyResamp := ComputePairedContrast(blocks1025[:4], ArmH, ArmA, ContrastConfig{Resamples: 8200, Seed: 1})
	if !pcManyResamp.TokenRatioDefined || pcManyResamp.BootstrapResamples != 8200 {
		t.Fatalf("ComputePairedContrast(8200) invalid: %+v", pcManyResamp)
	}
}
