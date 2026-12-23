package placement

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

var (
	origCostTierOrder = []string{CostTierTrivial, CostTierStandard, CostTierComplex, CostTierCritical}
	origCostTierMeta  = map[string]struct {
		rank   int
		weight uint64
	}{
		CostTierTrivial:  {1, 1},
		CostTierStandard: {2, 2},
		CostTierComplex:  {3, 4},
		CostTierCritical: {4, 8},
	}
	origQuotaClassDefaultTierMap = map[string]string{
		model.QuotaClassTrivial:  CostTierTrivial,
		model.QuotaClassStandard: CostTierStandard,
		model.QuotaClassComplex:  CostTierComplex,
		model.QuotaClassCritical: CostTierCritical,
	}
)

// Verbatim copies of the pre-port Go implementations retained as second oracles.

func origCostTierRank(tier string) int { return origCostTierMeta[NormalizeCostTier(tier)].rank }

func origCostTierWeight(tier string) uint64 {
	if m, ok := origCostTierMeta[NormalizeCostTier(tier)]; ok {
		return m.weight
	}
	return 1
}

func origClampCostTierRank(rank int) int {
	return max(1, min(4, rank))
}

func origCostTierFromRank(rank int) string {
	return origCostTierOrder[origClampCostTierRank(rank)-1]
}

func origQuotaClassDefaultTier(quotaClass string) string {
	return origQuotaClassDefaultTierMap[strings.ToLower(strings.TrimSpace(quotaClass))]
}

func origNormalizeAnnealingMode(s string) string {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "off", "disabled", "none", "false", "0":
		return AnnealingModeOff
	case "balanced", "default", "normal", "standard":
		return AnnealingModeBalanced
	case "aggressive", "fast":
		return AnnealingModeAggressive
	default:
		return ""
	}
}

func origIsLiteCascadeQuery(q string) bool {
	return slices.Contains([]string{"flash-lite", "flash-lite-highest", "flash-lite-high", "lite"}, strings.ToLower(strings.TrimSpace(q)))
}

func origShouldUseStrictPin(requested string, isAuto, strictPin, allowSpillover bool) bool {
	return !isAuto && (!origIsLiteCascadeQuery(requested) || strictPin) && !allowSpillover
}

func origNormalizeCrossFamily(s string) string {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "google", "gemini":
		return "google"
	case "anthropic", "claude":
		return "anthropic"
	case "xai", "grok":
		return "xai"
	case "openai", "gpt", "codex":
		return "openai"
	default:
		return ""
	}
}

func origCrossFamilyOpposite(family string) string {
	return crossFamilyPairs[origNormalizeCrossFamily(family)]
}

func origLocalUnderPressure(f PressureFacts) bool {
	return (f.LocalLimit > 0 && f.LocalActive >= f.LocalLimit) || (f.TreeLimit > 0 && f.TreeActive >= f.TreeLimit) || f.FamilyFrozen || f.FamilyWaiters || f.BucketFamilyExhausted || f.BucketFamilyFrozen || f.BucketFrozen || f.BucketDegraded || f.BucketWaiters
}

func origNormalizePolicy(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "local", model.PlacementPolicyLocalOnly:
		return model.PlacementPolicyLocalOnly
	case model.PlacementPolicyPreferMesh:
		return model.PlacementPolicyPreferMesh
	case "mesh", model.PlacementPolicyMeshOnly:
		return model.PlacementPolicyMeshOnly
	default:
		return model.PlacementPolicyAutoResource
	}
}

func origResolvePolicy(requested, swarm, fallback string) string {
	for _, raw := range []string{requested, swarm, fallback} {
		if strings.TrimSpace(raw) != "" {
			return origNormalizePolicy(raw)
		}
	}
	return model.PlacementPolicyAutoResource
}

func origCandidateHealthy(c ModelCandidate, allowDegraded bool) bool {
	if c.Disabled || c.BucketFrozen || c.Recent429s >= 2 {
		return false
	}
	return allowDegraded || !c.Degraded
}

func genFuzzString(rng *rand.Rand, dict []string) string {
	wrap := func(core string) string {
		switch rng.IntN(6) {
		case 0:
			return core
		case 1:
			return "  " + strings.ToUpper(core) + " \t\n"
		case 2:
			return "\u00a0" + core + "\u2003"
		case 3:
			// Overlong > 2,048 bytes (both padded spaces and non-space overflow).
			if rng.IntN(2) == 0 {
				return strings.Repeat(" ", 2055) + core + " "
			}
			return core + strings.Repeat("x", 2050+rng.IntN(200))
		case 4:
			// Invalid UTF-8, Unicode case-fold, or non-ASCII bytes.
			bad := [][]byte{
				{0xff},
				{0xff, 0xfe},
				{0x80, 'a', 0x81},
				{0xc3, 0x28},
				[]byte(core + "\xff"),
				[]byte("\u017f" + core),
				[]byte("\u212a" + core),
				[]byte("é" + core),
				{byte('a'), 0x00, byte('b')},
			}
			return string(bad[rng.IntN(len(bad))])
		default:
			n := rng.IntN(32)
			b := make([]byte, n)
			for i := range b {
				b[i] = byte(rng.IntN(256))
			}
			return string(b)
		}
	}
	if len(dict) > 0 && rng.IntN(3) != 0 {
		return wrap(dict[rng.IntN(len(dict))])
	}
	if rng.IntN(5) == 0 {
		return ""
	}
	return wrap(fmt.Sprintf("tok-%d", rng.IntN(500)))
}

func genFuzzInt(rng *rand.Rand) int {
	switch rng.IntN(7) {
	case 0:
		return rng.IntN(9) - 2
	case 1:
		return rng.IntN(100) - 20
	case 2:
		return 0
	case 3:
		return math.MinInt + rng.IntN(4)
	case 4:
		return math.MaxInt - rng.IntN(4)
	case 5:
		return -rng.IntN(1_000_000) - 1
	default:
		return rng.IntN(1_000_000) - 500_000
	}
}

func TestPlacementWaveSharedTablesAgreeWithFari(t *testing.T) {
	costTierAliasMap := map[string]string{}
	for tier, words := range map[string]string{
		CostTierTrivial:  "trivial cheap low lite mechanical t0 tier1 explore exploratory scout summary summarize extract triage fast simple boilerplate lint",
		CostTierStandard: "standard medium normal med t1 tier2",
		CostTierComplex:  "complex high hard t2 tier3",
		CostTierCritical: "critical big pro max top frontier t3 tier4",
	} {
		for _, w := range strings.Fields(words) {
			costTierAliasMap[w] = tier
		}
	}
	for alias, canonical := range costTierAliasMap {
		gotRank := CostTierRank(alias)
		wantMeta, ok := origCostTierMeta[canonical]
		if !ok || gotRank != wantMeta.rank {
			t.Fatalf("costTierAliasMap[%q]=%q -> CostTierRank=%d, want %d", alias, canonical, gotRank, wantMeta.rank)
		}
		if gotWeight := CostTierWeight(alias); gotWeight != wantMeta.weight {
			t.Fatalf("costTierAliasMap[%q]=%q -> CostTierWeight=%d, want %d", alias, canonical, gotWeight, wantMeta.weight)
		}
		if gotTier := CostTierFromRank(gotRank); gotTier != canonical {
			t.Fatalf("CostTierFromRank(%d)=%q, want %q", gotRank, gotTier, canonical)
		}
	}
	for fam, opp := range crossFamilyPairs {
		if got := NormalizeCrossFamily(fam); got != fam {
			t.Fatalf("NormalizeCrossFamily(%q)=%q, want %q", fam, got, fam)
		}
		if got := CrossFamilyOpposite(fam); got != opp {
			t.Fatalf("CrossFamilyOpposite(%q)=%q, want %q", fam, got, opp)
		}
	}
}

func TestPlacementWaveParityAll14Sites(t *testing.T) {
	raw, err := os.ReadFile(placementWaveOraclePath)
	if err != nil {
		t.Fatalf("oracle missing (%s): %v", placementWaveOraclePath, err)
	}
	if len(raw) == 0 {
		t.Fatalf("oracle empty: %s", placementWaveOraclePath)
	}

	var fix placementWaveOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal oracle %s: %v", placementWaveOraclePath, err)
	}
	for i, tc := range fix.TierStrings {
		s := tc.decode(t)
		if got, want := origCostTierRank(s), tc.WantRank; got != want || CostTierRank(s) != want {
			t.Fatalf("oracle TierStrings[%d] CostTierRank(%q): orig=%d new=%d want=%d", i, s, got, CostTierRank(s), want)
		}
		if got, want := origCostTierWeight(s), tc.WantWeight; got != want || CostTierWeight(s) != want {
			t.Fatalf("oracle TierStrings[%d] CostTierWeight(%q): orig=%d new=%d want=%d", i, s, got, CostTierWeight(s), want)
		}
	}
	for i, tc := range fix.TierRanks {
		if !waveInt64FitsInt(tc.Rank) {
			continue
		}
		r := int(tc.Rank)
		if got, want := origClampCostTierRank(r), tc.WantClampRank; got != want || ClampCostTierRank(r) != want {
			t.Fatalf("oracle TierRanks[%d] ClampCostTierRank(%d): orig=%d new=%d want=%d", i, r, got, ClampCostTierRank(r), want)
		}
		if got, want := origCostTierFromRank(r), tc.WantTier; got != want || CostTierFromRank(r) != want {
			t.Fatalf("oracle TierRanks[%d] CostTierFromRank(%d): orig=%q new=%q want=%q", i, r, got, CostTierFromRank(r), want)
		}
	}
	for i, tc := range fix.QuotaClasses {
		s := tc.decode(t)
		if got, want := origQuotaClassDefaultTier(s), tc.Want; got != want || QuotaClassDefaultTier(s) != want {
			t.Fatalf("oracle QuotaClasses[%d] (%q): orig=%q new=%q want=%q", i, s, got, QuotaClassDefaultTier(s), want)
		}
	}
	for i, tc := range fix.AnnealingModes {
		s := tc.decode(t)
		if got, want := origNormalizeAnnealingMode(s), tc.Want; got != want || NormalizeAnnealingMode(s) != want {
			t.Fatalf("oracle AnnealingModes[%d] (%q): orig=%q new=%q want=%q", i, s, got, NormalizeAnnealingMode(s), want)
		}
	}
	for i, tc := range fix.LiteCascade {
		s := tc.decode(t)
		if got, want := origIsLiteCascadeQuery(s), tc.Want; got != want || IsLiteCascadeQuery(s) != want {
			t.Fatalf("oracle LiteCascade[%d] (%q): orig=%v new=%v want=%v", i, s, got, IsLiteCascadeQuery(s), want)
		}
	}
	for i, tc := range fix.StrictPin {
		s := tc.decode(t)
		if got, want := origShouldUseStrictPin(s, tc.IsAuto, tc.StrictPin, tc.AllowSpillover), tc.Want; got != want || ShouldUseStrictPin(s, tc.IsAuto, tc.StrictPin, tc.AllowSpillover) != want {
			t.Fatalf("oracle StrictPin[%d] (%q): orig=%v new=%v want=%v", i, s, got, ShouldUseStrictPin(s, tc.IsAuto, tc.StrictPin, tc.AllowSpillover), want)
		}
	}
	for i, tc := range fix.CrossFamily {
		s := tc.decode(t)
		if got, want := origNormalizeCrossFamily(s), tc.WantNormalized; got != want || NormalizeCrossFamily(s) != want {
			t.Fatalf("oracle CrossFamily[%d] NormalizeCrossFamily(%q): orig=%q new=%q want=%q", i, s, got, NormalizeCrossFamily(s), want)
		}
		if got, want := origCrossFamilyOpposite(s), tc.WantOpposite; got != want || CrossFamilyOpposite(s) != want {
			t.Fatalf("oracle CrossFamily[%d] CrossFamilyOpposite(%q): orig=%q new=%q want=%q", i, s, got, CrossFamilyOpposite(s), want)
		}
	}
	for i, tc := range fix.LocalPressure {
		if !waveInt64FitsInt(tc.LocalActive) || !waveInt64FitsInt(tc.LocalLimit) ||
			!waveInt64FitsInt(tc.TreeActive) || !waveInt64FitsInt(tc.TreeLimit) {
			continue
		}
		f := PressureFacts{
			LocalActive: int(tc.LocalActive), LocalLimit: int(tc.LocalLimit),
			TreeActive: int(tc.TreeActive), TreeLimit: int(tc.TreeLimit),
			FamilyFrozen:          tc.FamilyFrozen,
			FamilyWaiters:         tc.FamilyWaiters,
			BucketFamilyExhausted: tc.BucketFamilyExhausted,
			BucketFamilyFrozen:    tc.BucketFamilyFrozen,
			BucketFrozen:          tc.BucketFrozen,
			BucketDegraded:        tc.BucketDegraded,
			BucketWaiters:         tc.BucketWaiters,
		}
		if got, want := origLocalUnderPressure(f), tc.Want; got != want || LocalUnderPressure(f) != want {
			t.Fatalf("oracle LocalPressure[%d]: orig=%v new=%v want=%v", i, got, LocalUnderPressure(f), want)
		}
	}
	for i, tc := range fix.NormalizePolicy {
		s := tc.decode(t)
		if got, want := origNormalizePolicy(s), tc.Want; got != want || NormalizePolicy(s) != want {
			t.Fatalf("oracle NormalizePolicy[%d] (%q): orig=%q new=%q want=%q", i, s, got, NormalizePolicy(s), want)
		}
	}
	for i, tc := range fix.ResolvePolicy {
		req, sw, fb := tc.Requested.decode(t), tc.Swarm.decode(t), tc.Fallback.decode(t)
		if got, want := origResolvePolicy(req, sw, fb), tc.Want; got != want || ResolvePolicy(req, sw, fb) != want {
			t.Fatalf("oracle ResolvePolicy[%d]: orig=%q new=%q want=%q", i, got, ResolvePolicy(req, sw, fb), want)
		}
	}
	for i, tc := range fix.CandidateHealthy {
		if !waveInt64FitsInt(tc.Recent429s) {
			continue
		}
		c := ModelCandidate{Disabled: tc.Disabled, BucketFrozen: tc.BucketFrozen, Recent429s: int(tc.Recent429s), Degraded: tc.Degraded}
		if got, want := origCandidateHealthy(c, tc.AllowDegraded), tc.Want; got != want || CandidateHealthy(c, tc.AllowDegraded) != want {
			t.Fatalf("oracle CandidateHealthy[%d]: orig=%v new=%v want=%v", i, got, CandidateHealthy(c, tc.AllowDegraded), want)
		}
	}

	rng := rand.New(rand.NewPCG(0x701a_ce11, 0x2026_1216))

	tierDict := []string{
		"", "auto", "trivial", "cheap", "low", "lite", "mechanical", "t0", "tier1",
		"explore", "exploratory", "scout", "summary", "summarize", "extract", "triage",
		"fast", "simple", "boilerplate", "lint", "standard", "medium", "normal", "med",
		"t1", "tier2", "complex", "high", "hard", "t2", "tier3", "critical", "big",
		"pro", "max", "top", "frontier", "t3", "tier4", "__non_fari_text__", "!",
	}
	t.Run("CostTierRank_and_CostTierWeight", func(t *testing.T) {
		cases := 0
		check := func(s string) {
			cases++
			if got, want := CostTierRank(s), origCostTierRank(s); got != want {
				t.Fatalf("CostTierRank(%q)=%d, want %d", s, got, want)
			}
			if got, want := CostTierWeight(s), origCostTierWeight(s); got != want {
				t.Fatalf("CostTierWeight(%q)=%d, want %d", s, got, want)
			}
		}
		for _, tok := range tierDict {
			check(tok)
		}
		for range 2500 {
			check(genFuzzString(rng, tierDict))
		}
		t.Logf("cases=%d", cases)
	})

	t.Run("ClampCostTierRank_and_CostTierFromRank", func(t *testing.T) {
		cases := 0
		check := func(r int) {
			cases++
			if got, want := ClampCostTierRank(r), origClampCostTierRank(r); got != want {
				t.Fatalf("ClampCostTierRank(%d)=%d, want %d", r, got, want)
			}
			if got, want := CostTierFromRank(r), origCostTierFromRank(r); got != want {
				t.Fatalf("CostTierFromRank(%d)=%q, want %q", r, got, want)
			}
		}
		for r := -50; r <= 50; r++ {
			check(r)
		}
		check(math.MinInt)
		check(math.MaxInt)
		for range 2500 {
			check(genFuzzInt(rng))
		}
		if res, err := PolicyTierClampRank(PolicyTierClampRankInput{Rank: math.MaxUint64}); err != nil || res.Ruling != "grant" || res.Value != "4" {
			t.Fatalf("MaxUint64 clamp_rank=(%+v,%v)", res, err)
		}
		t.Logf("cases=%d", cases)
	})

	t.Run("QuotaClassDefaultTier", func(t *testing.T) {
		dict := []string{"zero_token", "trivial", "standard", "complex", "critical", "verifier", "worker", "cheap", "pro", ""}
		cases := 0
		check := func(s string) {
			cases++
			if got, want := QuotaClassDefaultTier(s), origQuotaClassDefaultTier(s); got != want {
				t.Fatalf("QuotaClassDefaultTier(%q)=%q, want %q", s, got, want)
			}
		}
		for _, d := range dict {
			check(d)
		}
		for range 2500 {
			check(genFuzzString(rng, dict))
		}
		t.Logf("cases=%d", cases)
	})

	t.Run("NormalizeAnnealingMode", func(t *testing.T) {
		dict := []string{"off", "disabled", "none", "false", "0", "balanced", "default", "normal", "standard", "aggressive", "fast", "slow", ""}
		cases := 0
		check := func(s string) {
			cases++
			if got, want := NormalizeAnnealingMode(s), origNormalizeAnnealingMode(s); got != want {
				t.Fatalf("NormalizeAnnealingMode(%q)=%q, want %q", s, got, want)
			}
		}
		for _, d := range dict {
			check(d)
		}
		for range 2500 {
			check(genFuzzString(rng, dict))
		}
		t.Logf("cases=%d", cases)
	})

	t.Run("IsLiteCascadeQuery_and_ShouldUseStrictPin", func(t *testing.T) {
		dict := []string{"flash-lite", "flash-lite-highest", "flash-lite-high", "lite", "gemini-3.5-flash-lite", "flash-next", "pro-next", "auto", ""}
		cases := 0
		for _, d := range dict {
			for _, a := range []bool{false, true} {
				for _, sp := range []bool{false, true} {
					for _, as := range []bool{false, true} {
						cases++
						if got, want := IsLiteCascadeQuery(d), origIsLiteCascadeQuery(d); got != want {
							t.Fatalf("IsLiteCascadeQuery(%q)=%v, want %v", d, got, want)
						}
						if got, want := ShouldUseStrictPin(d, a, sp, as), origShouldUseStrictPin(d, a, sp, as); got != want {
							t.Fatalf("ShouldUseStrictPin(%q,%v,%v,%v)=%v, want %v", d, a, sp, as, got, want)
						}
					}
				}
			}
		}
		for range 2500 {
			s := genFuzzString(rng, dict)
			a, sp, as := rng.IntN(2) == 1, rng.IntN(2) == 1, rng.IntN(2) == 1
			cases++
			if got, want := IsLiteCascadeQuery(s), origIsLiteCascadeQuery(s); got != want {
				t.Fatalf("IsLiteCascadeQuery(%q)=%v, want %v", s, got, want)
			}
			if got, want := ShouldUseStrictPin(s, a, sp, as), origShouldUseStrictPin(s, a, sp, as); got != want {
				t.Fatalf("ShouldUseStrictPin(%q,%v,%v,%v)=%v, want %v", s, a, sp, as, got, want)
			}
		}
		t.Logf("cases=%d", cases)
	})

	t.Run("NormalizeCrossFamily_and_CrossFamilyOpposite", func(t *testing.T) {
		dict := []string{"google", "gemini", "anthropic", "claude", "xai", "grok", "openai", "gpt", "codex", "bedrock", ""}
		cases := 0
		check := func(s string) {
			cases++
			if got, want := NormalizeCrossFamily(s), origNormalizeCrossFamily(s); got != want {
				t.Fatalf("NormalizeCrossFamily(%q)=%q, want %q", s, got, want)
			}
			if got, want := CrossFamilyOpposite(s), origCrossFamilyOpposite(s); got != want {
				t.Fatalf("CrossFamilyOpposite(%q)=%q, want %q", s, got, want)
			}
		}
		for _, d := range dict {
			check(d)
		}
		for range 2500 {
			check(genFuzzString(rng, dict))
		}
		t.Logf("cases=%d", cases)
	})

	t.Run("LocalUnderPressure", func(t *testing.T) {
		cases := 0
		check := func(f PressureFacts) {
			cases++
			if got, want := LocalUnderPressure(f), origLocalUnderPressure(f); got != want {
				t.Fatalf("LocalUnderPressure(%+v)=%v, want %v", f, got, want)
			}
		}
		// Exhaustive 128 flag states x boundary count regimes.
		counts := [][4]int{
			{0, 0, 0, 0},
			{1, 2, 1, 2},
			{2, 2, 1, 2},
			{1, 2, 2, 2},
			{-1, 1, -1, 1},
			{math.MinInt, 1, 0, -1},
			{math.MaxInt - 1, math.MaxInt, 0, math.MaxInt},
		}
		for _, c := range counts {
			for mask := 0; mask < (1 << 7); mask++ {
				check(PressureFacts{
					LocalActive: c[0], LocalLimit: c[1], TreeActive: c[2], TreeLimit: c[3],
					FamilyFrozen:          mask&(1<<0) != 0,
					FamilyWaiters:         mask&(1<<1) != 0,
					BucketFamilyExhausted: mask&(1<<2) != 0,
					BucketFamilyFrozen:    mask&(1<<3) != 0,
					BucketFrozen:          mask&(1<<4) != 0,
					BucketDegraded:        mask&(1<<5) != 0,
					BucketWaiters:         mask&(1<<6) != 0,
				})
			}
		}
		for range 2500 {
			check(PressureFacts{
				LocalActive: genFuzzInt(rng), LocalLimit: genFuzzInt(rng),
				TreeActive: genFuzzInt(rng), TreeLimit: genFuzzInt(rng),
				FamilyFrozen:          rng.IntN(16) == 0,
				FamilyWaiters:         rng.IntN(16) == 0,
				BucketFamilyExhausted: rng.IntN(16) == 0,
				BucketFamilyFrozen:    rng.IntN(16) == 0,
				BucketFrozen:          rng.IntN(16) == 0,
				BucketDegraded:        rng.IntN(16) == 0,
				BucketWaiters:         rng.IntN(16) == 0,
			})
		}
		t.Logf("cases=%d", cases)
	})

	t.Run("NormalizePolicy_and_ResolvePolicy", func(t *testing.T) {
		dict := []string{"", "   ", "local", "local_only", "prefer_mesh", "mesh", "mesh_only", "auto_resource", "custom", "\xff\xfe", strings.Repeat("p", 2100)}
		cases := 0
		for _, d := range dict {
			cases++
			if got, want := NormalizePolicy(d), origNormalizePolicy(d); got != want {
				t.Fatalf("NormalizePolicy(%q)=%q, want %q", d, got, want)
			}
		}
		for range 2500 {
			s := genFuzzString(rng, dict)
			req, sw, fb := genFuzzString(rng, dict), genFuzzString(rng, dict), genFuzzString(rng, dict)
			cases++
			if got, want := NormalizePolicy(s), origNormalizePolicy(s); got != want {
				t.Fatalf("NormalizePolicy(%q)=%q, want %q", s, got, want)
			}
			if got, want := ResolvePolicy(req, sw, fb), origResolvePolicy(req, sw, fb); got != want {
				t.Fatalf("ResolvePolicy(%q,%q,%q)=%q, want %q", req, sw, fb, got, want)
			}
		}
		t.Logf("cases=%d", cases)
	})

	t.Run("CandidateHealthy", func(t *testing.T) {
		cases := 0
		check := func(c ModelCandidate, allow bool) {
			cases++
			if got, want := CandidateHealthy(c, allow), origCandidateHealthy(c, allow); got != want {
				t.Fatalf("CandidateHealthy(%+v, %v)=%v, want %v", c, allow, got, want)
			}
		}
		for _, dis := range []bool{false, true} {
			for _, bf := range []bool{false, true} {
				for _, deg := range []bool{false, true} {
					for _, allow := range []bool{false, true} {
						for r := -5; r <= 5; r++ {
							check(ModelCandidate{Disabled: dis, BucketFrozen: bf, Recent429s: r, Degraded: deg}, allow)
						}
						check(ModelCandidate{Disabled: dis, BucketFrozen: bf, Recent429s: math.MinInt, Degraded: deg}, allow)
						check(ModelCandidate{Disabled: dis, BucketFrozen: bf, Recent429s: math.MaxInt, Degraded: deg}, allow)
					}
				}
			}
		}
		for range 2500 {
			c := ModelCandidate{
				Disabled:     rng.IntN(4) == 0,
				BucketFrozen: rng.IntN(4) == 0,
				Recent429s:   genFuzzInt(rng),
				Degraded:     rng.IntN(2) == 0,
			}
			check(c, rng.IntN(2) == 0)
		}
		if res, err := DecideCandidateHealthy(DecideCandidateHealthyInput{
			Disabled: false, BucketFrozen: false,
			Recent429s: math.MaxUint64, Degraded: false, AllowDegraded: true,
		}); err != nil || res {
			t.Fatalf("MaxUint64 Recent429s=(%t,%v)", res, err)
		}
		t.Logf("cases=%d", cases)
	})
}

var (
	benchSinkInt    int
	benchSinkUint64 uint64
	benchSinkStr    string
	benchSinkBool   bool
)

func BenchmarkCostTierRank(b *testing.B) {
	inputs := []string{"trivial", "standard", "complex", "critical", "scout", "unknown", ""}
	b.Run("old", func(b *testing.B) {
		var s int
		for i := 0; i < b.N; i++ {
			s += origCostTierRank(inputs[i%len(inputs)])
		}
		benchSinkInt = s
	})
	b.Run("new", func(b *testing.B) {
		var s int
		for i := 0; i < b.N; i++ {
			s += CostTierRank(inputs[i%len(inputs)])
		}
		benchSinkInt = s
	})
}

func BenchmarkCostTierWeight(b *testing.B) {
	inputs := []string{"trivial", "standard", "complex", "critical", "scout", "unknown", ""}
	b.Run("old", func(b *testing.B) {
		var s uint64
		for i := 0; i < b.N; i++ {
			s += origCostTierWeight(inputs[i%len(inputs)])
		}
		benchSinkUint64 = s
	})
	b.Run("new", func(b *testing.B) {
		var s uint64
		for i := 0; i < b.N; i++ {
			s += CostTierWeight(inputs[i%len(inputs)])
		}
		benchSinkUint64 = s
	})
}

func BenchmarkClampCostTierRank(b *testing.B) {
	inputs := []int{-1, 0, 1, 2, 3, 4, 5, 99}
	b.Run("old", func(b *testing.B) {
		var s int
		for i := 0; i < b.N; i++ {
			s += origClampCostTierRank(inputs[i%len(inputs)])
		}
		benchSinkInt = s
	})
	b.Run("new", func(b *testing.B) {
		var s int
		for i := 0; i < b.N; i++ {
			s += ClampCostTierRank(inputs[i%len(inputs)])
		}
		benchSinkInt = s
	})
}

func BenchmarkCostTierFromRank(b *testing.B) {
	inputs := []int{-1, 0, 1, 2, 3, 4, 5}
	b.Run("old", func(b *testing.B) {
		var s string
		for i := 0; i < b.N; i++ {
			s = origCostTierFromRank(inputs[i%len(inputs)])
		}
		benchSinkStr = s
	})
	b.Run("new", func(b *testing.B) {
		var s string
		for i := 0; i < b.N; i++ {
			s = CostTierFromRank(inputs[i%len(inputs)])
		}
		benchSinkStr = s
	})
}

func BenchmarkQuotaClassDefaultTier(b *testing.B) {
	inputs := []string{"trivial", "standard", "complex", "critical", "worker", ""}
	b.Run("old", func(b *testing.B) {
		var s string
		for i := 0; i < b.N; i++ {
			s = origQuotaClassDefaultTier(inputs[i%len(inputs)])
		}
		benchSinkStr = s
	})
	b.Run("new", func(b *testing.B) {
		var s string
		for i := 0; i < b.N; i++ {
			s = QuotaClassDefaultTier(inputs[i%len(inputs)])
		}
		benchSinkStr = s
	})
}

func BenchmarkNormalizeAnnealingMode(b *testing.B) {
	inputs := []string{"off", "balanced", "aggressive", "fast", "mystery", ""}
	b.Run("old", func(b *testing.B) {
		var s string
		for i := 0; i < b.N; i++ {
			s = origNormalizeAnnealingMode(inputs[i%len(inputs)])
		}
		benchSinkStr = s
	})
	b.Run("new", func(b *testing.B) {
		var s string
		for i := 0; i < b.N; i++ {
			s = NormalizeAnnealingMode(inputs[i%len(inputs)])
		}
		benchSinkStr = s
	})
}

func BenchmarkIsLiteCascadeQuery(b *testing.B) {
	inputs := []string{"flash-lite", "flash-lite-highest", "pro-next", "lite", ""}
	b.Run("old", func(b *testing.B) {
		var v bool
		for i := 0; i < b.N; i++ {
			v = v != origIsLiteCascadeQuery(inputs[i%len(inputs)])
		}
		benchSinkBool = v
	})
	b.Run("new", func(b *testing.B) {
		var v bool
		for i := 0; i < b.N; i++ {
			v = v != IsLiteCascadeQuery(inputs[i%len(inputs)])
		}
		benchSinkBool = v
	})
}

func BenchmarkShouldUseStrictPin(b *testing.B) {
	reqs := []string{"pro-next", "flash-lite", "auto", "lite"}
	b.Run("old", func(b *testing.B) {
		var v bool
		for i := 0; i < b.N; i++ {
			v = v != origShouldUseStrictPin(reqs[i%len(reqs)], i%5 == 0, i%3 == 0, i%7 == 0)
		}
		benchSinkBool = v
	})
	b.Run("new", func(b *testing.B) {
		var v bool
		for i := 0; i < b.N; i++ {
			v = v != ShouldUseStrictPin(reqs[i%len(reqs)], i%5 == 0, i%3 == 0, i%7 == 0)
		}
		benchSinkBool = v
	})
}

func BenchmarkNormalizeCrossFamily(b *testing.B) {
	inputs := []string{"google", "claude", "grok", "codex", "unknown", ""}
	b.Run("old", func(b *testing.B) {
		var s string
		for i := 0; i < b.N; i++ {
			s = origNormalizeCrossFamily(inputs[i%len(inputs)])
		}
		benchSinkStr = s
	})
	b.Run("new", func(b *testing.B) {
		var s string
		for i := 0; i < b.N; i++ {
			s = NormalizeCrossFamily(inputs[i%len(inputs)])
		}
		benchSinkStr = s
	})
}

func BenchmarkCrossFamilyOpposite(b *testing.B) {
	inputs := []string{"google", "claude", "grok", "codex", "unknown", ""}
	b.Run("old", func(b *testing.B) {
		var s string
		for i := 0; i < b.N; i++ {
			s = origCrossFamilyOpposite(inputs[i%len(inputs)])
		}
		benchSinkStr = s
	})
	b.Run("new", func(b *testing.B) {
		var s string
		for i := 0; i < b.N; i++ {
			s = CrossFamilyOpposite(inputs[i%len(inputs)])
		}
		benchSinkStr = s
	})
}

func BenchmarkLocalUnderPressure(b *testing.B) {
	facts := []PressureFacts{
		{LocalActive: 1, LocalLimit: 4, TreeActive: 2, TreeLimit: 8},
		{LocalActive: 4, LocalLimit: 4, TreeActive: 2, TreeLimit: 8},
		{LocalActive: 1, LocalLimit: 4, BucketFrozen: true},
		{LocalActive: 1, LocalLimit: 4, TreeActive: 8, TreeLimit: 8},
	}
	b.Run("old", func(b *testing.B) {
		var v bool
		for i := 0; i < b.N; i++ {
			v = v != origLocalUnderPressure(facts[i%len(facts)])
		}
		benchSinkBool = v
	})
	b.Run("new", func(b *testing.B) {
		var v bool
		for i := 0; i < b.N; i++ {
			v = v != LocalUnderPressure(facts[i%len(facts)])
		}
		benchSinkBool = v
	})
}

func BenchmarkNormalizePolicy(b *testing.B) {
	inputs := []string{"local", "local_only", "prefer_mesh", "mesh_only", "unknown", ""}
	b.Run("old", func(b *testing.B) {
		var s string
		for i := 0; i < b.N; i++ {
			s = origNormalizePolicy(inputs[i%len(inputs)])
		}
		benchSinkStr = s
	})
	b.Run("new", func(b *testing.B) {
		var s string
		for i := 0; i < b.N; i++ {
			s = NormalizePolicy(inputs[i%len(inputs)])
		}
		benchSinkStr = s
	})
}

func BenchmarkResolvePolicy(b *testing.B) {
	b.Run("old", func(b *testing.B) {
		var s string
		for i := 0; i < b.N; i++ {
			s = origResolvePolicy("", "local_only", "prefer_mesh")
		}
		benchSinkStr = s
	})
	b.Run("new", func(b *testing.B) {
		var s string
		for i := 0; i < b.N; i++ {
			s = ResolvePolicy("", "local_only", "prefer_mesh")
		}
		benchSinkStr = s
	})
}

func BenchmarkCandidateHealthy(b *testing.B) {
	cands := []ModelCandidate{
		{Recent429s: 0, Degraded: false},
		{Recent429s: 1, Degraded: true},
		{Recent429s: 2, Degraded: false},
		{Disabled: true, Recent429s: 0},
	}
	b.Run("old", func(b *testing.B) {
		var v bool
		for i := 0; i < b.N; i++ {
			v = v != origCandidateHealthy(cands[i%len(cands)], i%2 == 0)
		}
		benchSinkBool = v
	})
	b.Run("new", func(b *testing.B) {
		var v bool
		for i := 0; i < b.N; i++ {
			v = v != CandidateHealthy(cands[i%len(cands)], i%2 == 0)
		}
		benchSinkBool = v
	})
}
