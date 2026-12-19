package cogitamus

import (
	"strings"
	"testing"
)

func TestTaperV2SignedAndCacheLaws(t *testing.T) {
	before := Stats().Operations["taper_v2"]

	// 1. Warm thinking_effort KV-bust net-loss MUST hold (keep) even with high progress.
	warmBust := TaperV2Input{
		Category:          0,
		ProgressBin:       3,
		ErrorBin:          0,
		ContextBin:        2, // large (150k)
		CacheState:        0, // warm bust risk
		KVEconBin:         KVEconNetLoss,
		RemainingCallsBin: 1, // medium
		CostRank:          4,
		CanTaperThinking:  true,
		CanEscalate:       true,
	}
	r1, err := TaperV2(warmBust)
	if err != nil || r1.Receipt == "" || r1.Action != TaperActionKeep {
		t.Fatalf("warm thinking bust should keep: %+v, err=%v", r1, err)
	}

	// 2. Cold thinking_effort (past TTL) with progress MUST step down thinking.
	coldThink := warmBust
	coldThink.CacheState = 1 // cold
	coldThink.KVEconBin = KVEconClearWin
	r2, err := TaperV2(coldThink)
	if err != nil || r2.Receipt == "" || r2.Receipt == r1.Receipt || r2.Action != TaperActionThinking || r2.Confidence < 0.75 {
		t.Fatalf("cold thinking should taper_thinking: %+v, err=%v", r2, err)
	}

	// 3. Cross-tier model_tier (pro-next -> flash-next) wins even when warm (KVEconHugeWin).
	crossTier := TaperV2Input{
		Category:          1,
		ProgressBin:       3,
		ErrorBin:          0,
		ContextBin:        2,
		CacheState:        0, // warm bust, yet $0.50/M < $1.00/M -> huge win
		KVEconBin:         KVEconHugeWin,
		RemainingCallsBin: 1,
		CostRank:          4,
		CanTaperModel:     true,
		CanEscalate:       true,
	}
	r3, err := TaperV2(crossTier)
	if err != nil || r3.Action != TaperActionModel || r3.Confidence < 0.75 {
		t.Fatalf("cross-tier pro->flash should taper_model: %+v, err=%v", r3, err)
	}

	// 4. Unconditional escalation under repeated errors EVEN when budget is exhausted and ctx is xlarge.
	distressed := TaperV2Input{
		Category:          1,
		ProgressBin:       2,
		ErrorBin:          2,
		GenRework:         true,
		ContextBin:        3,
		CacheState:        0,
		KVEconBin:         KVEconNetLoss,
		RemainingCallsBin: 2,
		BudgetBin:         BudgetExhausted,
		QuotaBin:          QuotaCritical,
		CostRank:          2,
		Prior:             1,
		CanTaperModel:     true,
		CanEscalate:       true,
	}
	r4, err := TaperV2(distressed)
	if err != nil || r4.Action != TaperActionEscalate || !r4.StillHard || r4.RemainingDifficulty < 2 {
		t.Fatalf("distressed worker must escalate + still_hard: %+v, err=%v", r4, err)
	}

	// 5. Hard transition mask: unavailable actions are never emitted.
	noEsc := distressed
	noEsc.CanEscalate = false
	r5, err := TaperV2(noEsc)
	if err != nil || r5.Action == TaperActionEscalate {
		t.Fatalf("masked escalate leaked: %+v, err=%v", r5, err)
	}

	// 6. Reject malformed inputs and graph reader misrouting.
	if _, err := TaperV2(TaperV2Input{Category: 2, CostRank: 2}); err == nil {
		t.Fatal("accepted out-of-range category")
	}
	if _, err := TaperV2(TaperV2Input{CostRank: 0}); err == nil {
		t.Fatal("accepted invalid cost rank 0")
	}
	if _, err := infer(1, []uint16{taperV2Op, 0, 2, 0, 0, 1, 1, 3, 1, 0, 1, 0, 0, 2, 2, 1}); err == nil {
		t.Fatal("graph reader accepted taper_v2 query")
	}

	s := Stats()
	after := s.Operations["taper_v2"]
	if s.TaperV2WeightBytes != 14312 || after.SignedRoundTrip.Count-before.SignedRoundTrip.Count != 5 || after.Errors != before.Errors {
		t.Fatalf("unexpected taper_v2 telemetry: bytes=%d stats=%+v", s.TaperV2WeightBytes, after)
	}
}

func TestStartV2SafetyFloorsAndBudgetConservation(t *testing.T) {
	// Exhaustive safety floor verification across critical/rework/budget/quota corners.
	for _, rank := range []int{0, 1, 2, 3, 4} {
		for _, prior := range []int{-2, 0, 2} {
			for _, rework := range []bool{false, true} {
				for _, budget := range []int{BudgetUnlimited, BudgetNormal, BudgetTight, BudgetCritical, BudgetExhausted} {
					for _, quota := range []int{QuotaHealthy, QuotaTight, QuotaCritical} {
						res, err := StartV2(StartV2Input{
							CostRank:       rank,
							Prior:          prior,
							Owned:          2,
							Upstream:       1,
							Downstream:     2,
							DAGDepthBin:    1,
							BudgetBin:      budget,
							QuotaBin:       quota,
							Rework:         rework,
							OnCriticalPath: false,
						})
						if err != nil || res.Receipt == "" {
							t.Fatalf("StartV2 error: %v", err)
						}
						if rework && res.Profile < 2 {
							t.Fatalf("rework dropped below reasoning_high: rank=%d budget=%d quota=%d -> %+v", rank, budget, quota, res)
						}
						if rank == 4 && res.Profile < 3 {
							t.Fatalf("critical rank dropped below frontier_heavy: budget=%d quota=%d -> %+v", budget, quota, res)
						}
					}
				}
			}
		}
	}

	// Front-loaded writable standard/complex task should emit expect_mid_task_taper=true.
	frontLoaded, err := StartV2(StartV2Input{
		CostRank:   3,
		Prior:      0,
		Owned:      2,
		Downstream: 2,
		BudgetBin:  BudgetNormal,
	})
	if err != nil || !frontLoaded.ExpectMidTaskTaper || frontLoaded.Profile < 2 {
		t.Fatalf("expected front-loaded task to anticipate mid-task taper: %+v, err=%v", frontLoaded, err)
	}

	// Critical budget on non-rework, non-critical, off-critical-path work steps down relative to abundant budget.
	abundant, err := StartV2(StartV2Input{CostRank: 2, Prior: 0, Owned: 3, Downstream: 2, BudgetBin: BudgetAbundant})
	if err != nil {
		t.Fatal(err)
	}
	critical, err := StartV2(StartV2Input{CostRank: 2, Prior: 0, Owned: 3, Downstream: 2, BudgetBin: BudgetCritical})
	if err != nil {
		t.Fatal(err)
	}
	if critical.Profile >= abundant.Profile {
		t.Fatalf("expected critical budget (%d) < abundant budget (%d)", critical.Profile, abundant.Profile)
	}
}

func TestCostV2LexicalAndStructuralFusion(t *testing.T) {
	// Held-out diagnostic panel (zero overlap with cost_v2.tsv).
	panel := [4][]string{
		{"Show current build version", "List paths matching a pattern", "Locate a variable definition", "Correct a comment typo"},
		{"Add a parser unit test", "Write a helper for empty inputs", "Implement a command flag", "Extend the config validation"},
		{"Debug worker shutdown race", "Resolve an intermittent deadlock", "Investigate state corruption across services", "Migrate queue storage during partial outages"},
		{"Review signature and key custody", "Prove authentication boundary enforcement", "Audit access checks for tenant isolation", "Preserve consensus under network partitions"},
	}
	answered, correct := 0, 0
	for want, group := range panel {
		for _, text := range group {
			if strings.Contains(costV2Examples, "\t"+strings.ToLower(text)+"\n") {
				t.Fatalf("training overlap on %q", text)
			}
			res, err := CostV2(CostV2Input{Text: text})
			if err != nil {
				t.Fatalf("CostV2(%q): %v", text, err)
			}
			if res.Confidence >= CostMinConfidence {
				answered++
				if res.Tier == want {
					correct++
				} else {
					t.Errorf("misclassified %q: got %d (%s, %.3f) want %d", text, res.Tier, res.TierName(), res.Confidence, want)
				}
			}
		}
	}
	if answered < 14 || correct < 14 {
		t.Fatalf("CostV2 held-out panel: answered=%d correct=%d (want >=14/16)", answered, correct)
	}

	// Unknown jargon with no structural scope must cleanly fail open (unsupported).
	if _, err := CostV2(CostV2Input{Text: "unknown jargon"}); err == nil {
		t.Fatal("expected unknown jargon to return ErrUnsupportedCostV2Task")
	}

	// Weak ambiguous lexical text without structural elevation must stay below CostMinConfidence.
	if res, err := CostV2(CostV2Input{Text: "Coordinate multiple package changes"}); err == nil && res.Confidence >= CostMinConfidence {
		t.Fatalf("expected weak ambiguous text to abstain (< %.2f), got %+v", CostMinConfidence, res)
	}

	// Structural fusion: multi-file writable + concurrency elevates to complex even on sparse wording.
	structRes, err := CostV2(CostV2Input{
		Text:           "Update scheduler queue coordination",
		OwnedPathCount: 4,
		DependsOnCount: 2,
		HasConcurrency: true,
	})
	if err != nil || structRes.Tier < 2 || structRes.Confidence < CostMinConfidence {
		t.Fatalf("expected structural concurrency fusion to yield complex: %+v, err=%v", structRes, err)
	}

	// Structural security signal elevates to critical + needs_escalation.
	secRes, err := CostV2(CostV2Input{
		Text:        "Harden vault key handling",
		HasSecurity: true,
	})
	if err != nil || secRes.Tier != 3 || !secRes.NeedsEscalation {
		t.Fatalf("expected security signal to yield critical + needs_escalation: %+v, err=%v", secRes, err)
	}
}

func TestArbiterMediationAndSafetyInvariants(t *testing.T) {
	// 1. Healthy swarm endorses valid proposals with unrestricted cap=4.
	a1, err := Arbitrate(ArbiterInput{
		Stage:         ArbiterStageCost,
		Proposal:      2,
		ConfidenceBin: 6,
		BudgetBin:     BudgetUnlimited,
		QuotaBin:      QuotaHealthy,
		StakesBin:     2,
	})
	if err != nil || a1.Directive != ArbiterAccept || a1.TierCap != 4 || a1.Receipt == "" {
		t.Fatalf("healthy cost stage should accept/cap4: %+v, err=%v", a1, err)
	}

	// 2. Exhausted budget conserves non-critical complex cost tier.
	a2, err := Arbitrate(ArbiterInput{
		Stage:         ArbiterStageCost,
		Proposal:      2,
		ConfidenceBin: 6,
		BudgetBin:     BudgetExhausted,
		QuotaBin:      QuotaHealthy,
		StakesBin:     1,
	})
	if err != nil || a2.Directive != ArbiterConserve || a2.TierCap > 2 {
		t.Fatalf("exhausted non-critical cost stage should conserve with cap<=2: %+v, err=%v", a2, err)
	}

	// 3. Exhausted budget NEVER caps critical security stakes.
	a3, err := Arbitrate(ArbiterInput{
		Stage:         ArbiterStageCost,
		Proposal:      3,
		ConfidenceBin: 6,
		BudgetBin:     BudgetExhausted,
		QuotaBin:      QuotaCritical,
		StakesBin:     3,
	})
	if err != nil || a3.Directive != ArbiterAccept || a3.TierCap != 4 {
		t.Fatalf("critical stakes must never be capped: %+v, err=%v", a3, err)
	}

	// 4. Mid-task downward thinking switch with net-loss KV economics is held (hold_kv).
	a4, err := Arbitrate(ArbiterInput{
		Stage:          ArbiterStageTaper,
		Proposal:       TaperActionThinking,
		ConfidenceBin:  6,
		BudgetBin:      BudgetNormal,
		QuotaBin:       QuotaHealthy,
		KVEconBin:      KVEconNetLoss,
		DistressBin:    0,
		StakesBin:      2,
		FariPolicyHint: FariHintKeep,
	})
	if err != nil || a4.Directive != ArbiterHoldKV {
		t.Fatalf("warm KV-bust loss should trigger hold_kv: %+v, err=%v", a4, err)
	}

	// 5. Mid-task passive keep under tight budget with huge KV win triggers conserve.
	a5, err := Arbitrate(ArbiterInput{
		Stage:          ArbiterStageTaper,
		Proposal:       TaperActionKeep,
		ConfidenceBin:  5,
		BudgetBin:      BudgetTight,
		QuotaBin:       QuotaHealthy,
		KVEconBin:      KVEconHugeWin,
		DistressBin:    0,
		StakesBin:      1,
		FariPolicyHint: FariHintStep,
	})
	if err != nil || a5.Directive != ArbiterConserve {
		t.Fatalf("tight budget + huge KV win should conserve: %+v, err=%v", a5, err)
	}

	// 6. Distressed mid-task worker where specialist failed to escalate triggers rescue_escalate (cap=4).
	a6, err := Arbitrate(ArbiterInput{
		Stage:          ArbiterStageTaper,
		Proposal:       TaperActionKeep,
		ConfidenceBin:  4,
		BudgetBin:      BudgetExhausted,
		QuotaBin:       QuotaCritical,
		KVEconBin:      KVEconNetLoss,
		DistressBin:    3,
		StakesBin:      1,
		FariPolicyHint: FariHintEscalate,
	})
	if err != nil || a6.Directive != ArbiterRescueEscalate || a6.TierCap != 4 {
		t.Fatalf("distressed worker must trigger rescue_escalate with cap=4: %+v, err=%v", a6, err)
	}

	// 7. Reject graph reader misrouting and invalid bounds.
	if _, err := infer(1, []uint16{arbiterOp, 0, 1, 5, 0, 0, 0, 0, 1, 0}); err == nil {
		t.Fatal("graph reader accepted arbiter query")
	}
	if _, err := Arbitrate(ArbiterInput{Stage: 3}); err == nil {
		t.Fatal("accepted invalid arbiter stage")
	}
}

func BenchmarkFariCostTaperSuite(b *testing.B) {
	b.Run("taper_v2", func(b *testing.B) {
		in := TaperV2Input{Category: 1, ProgressBin: 3, ContextBin: 2, CacheState: 0, KVEconBin: KVEconHugeWin, RemainingCallsBin: 1, CostRank: 4, CanTaperModel: true, CanEscalate: true}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := TaperV2(in); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("start_v2", func(b *testing.B) {
		in := StartV2Input{CostRank: 2, Owned: 2, Downstream: 2, BudgetBin: BudgetTight}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := StartV2(in); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("cost_v2", func(b *testing.B) {
		feats, err := CostV2Features(CostV2Input{Text: "Debug intermittent worker race during shutdown", OwnedPathCount: 3})
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := CostV2FromTokens(feats); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("arbiter", func(b *testing.B) {
		in := ArbiterInput{Stage: ArbiterStageTaper, Proposal: TaperActionModel, ConfidenceBin: 6, BudgetBin: BudgetTight, QuotaBin: QuotaHealthy, KVEconBin: KVEconHugeWin, StakesBin: 2, FariPolicyHint: FariHintStep}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := Arbitrate(in); err != nil {
				b.Fatal(err)
			}
		}
	})
}
