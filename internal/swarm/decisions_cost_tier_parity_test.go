package swarm

import (
	"math/rand/v2"
	"testing"
)

type canonicalCostTierOracleCase struct {
	Tier string `json:"tier"`
	Want bool   `json:"want"`
}

func origIsCanonicalCostTier(tier string) bool {
	switch tier {
	case CostTierTrivial, CostTierStandard, CostTierComplex, CostTierCritical:
		return true
	default:
		return false
	}
}

func canonicalCostTierOracleCases() []canonicalCostTierOracleCase {
	inputs := []string{
		"",
		CostTierTrivial,
		CostTierStandard,
		CostTierComplex,
		CostTierCritical,
		"TRIVIAL",
		" trivial",
		"trivial ",
		"standard\n",
		"auto",
		"high",
		"galaxy_brain",
		"trivial\x00",
		"trivial\xff",
		"café",
		"\xff\xfe",
		"trivial" + string(makeASCIIRepeat('x', 2100)),
		string(makeASCIIRepeat('a', 2049)),
	}
	out := make([]canonicalCostTierOracleCase, 0, len(inputs))
	for _, in := range inputs {
		out = append(out, canonicalCostTierOracleCase{
			Tier: in,
			Want: origIsCanonicalCostTier(in),
		})
	}
	return out
}

func TestIsCanonicalCostTierParityAndOracle(t *testing.T) {
	// Shared Go constant agreement check.
	if CostTierTrivial != "trivial" || CostTierStandard != "standard" || CostTierComplex != "complex" || CostTierCritical != "critical" {
		t.Fatalf("unexpected CostTier constants: %q %q %q %q", CostTierTrivial, CostTierStandard, CostTierComplex, CostTierCritical)
	}

	golden := loadOrUpdateWaveBOracle(t, "is_canonical_cost_tier_oracle.json", canonicalCostTierOracleCases)
	for i, tc := range golden {
		if got := isCanonicalCostTier(tc.Tier); got != tc.Want {
			t.Fatalf("golden[%d] isCanonicalCostTier(%q) = %v, want %v", i, tc.Tier, got, tc.Want)
		}
		if got, want := isCanonicalCostTier(tc.Tier), origIsCanonicalCostTier(tc.Tier); got != want {
			t.Fatalf("golden[%d] orig parity isCanonicalCostTier(%q) = %v, want %v", i, tc.Tier, got, want)
		}
	}

	rng := rand.New(rand.NewPCG(0x1101, 0x20261216))
	seeds := []string{"", "trivial", "standard", "complex", "critical", "auto", "lite", "low", "high", "max", "unknown"}
	corpus := waveBEdgeAndFuzzStrings(rng, seeds, 2200)
	for i, in := range corpus {
		if got, want := isCanonicalCostTier(in), origIsCanonicalCostTier(in); got != want {
			t.Fatalf("corpus[%d] isCanonicalCostTier(%q) = %v, want %v", i, in, got, want)
		}
	}
}

func BenchmarkIsCanonicalCostTierOld(b *testing.B) {
	inputs := []string{"trivial", "standard", "complex", "critical", "TRIVIAL", "", "auto", "  complex  "}
	b.ResetTimer()
	for i := range b.N {
		_ = origIsCanonicalCostTier(inputs[i%len(inputs)])
	}
}

func BenchmarkIsCanonicalCostTierNew(b *testing.B) {
	inputs := []string{"trivial", "standard", "complex", "critical", "TRIVIAL", "", "auto", "  complex  "}
	b.ResetTimer()
	for i := range b.N {
		_ = isCanonicalCostTier(inputs[i%len(inputs)])
	}
}
