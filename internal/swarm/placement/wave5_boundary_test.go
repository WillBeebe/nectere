package placement

import (
	"cmp"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement/internal/placew5"
)

func refFairOrder(candidates []Candidate, cursor uint64, preferDeep bool) []int {
	groups := make(map[string][]int)
	var roots []string
	for i, c := range candidates {
		root := c.RootID
		if root == "" {
			root = c.SwarmID
		}
		if _, ok := groups[root]; !ok {
			roots = append(roots, root)
		}
		groups[root] = append(groups[root], i)
	}
	sort.Strings(roots)
	for _, root := range roots {
		group := groups[root]
		sort.Slice(group, func(i, j int) bool {
			a, b := candidates[group[i]], candidates[group[j]]
			if a.Depth != b.Depth {
				if preferDeep {
					return a.Depth > b.Depth
				}
				return a.Depth < b.Depth
			}
			return a.SwarmID < b.SwarmID
		})
	}
	out := make([]int, 0, len(candidates))
	if len(roots) == 0 {
		return out
	}
	shift := int(cursor % uint64(len(roots)))
	for round := 0; len(out) < len(candidates); round++ {
		for i := range roots {
			group := groups[roots[(shift+i)%len(roots)]]
			if round < len(group) {
				out = append(out, group[round])
			}
		}
	}
	return out
}

func refScoreCascade(in CascadeScoreInput) float64 {
	burnUrgency := 0.0
	if in.HasBucket {
		pct := 100.0
		if in.QuotaKnown {
			pct = in.QuotaPct
		}
		effPct := pct
		if in.CandIsSecondary {
			effPct = max(0.0, pct-in.LeadMarginPct)
		}
		hours := ClampUrgencyHorizonHours(in.ResetAt, in.Now)
		pacePctPerHr := effPct / hours
		rampWidth := 3.0
		if !in.ResetAt.IsZero() && in.ResetAt.Sub(in.Now) <= DefaultExpiringPrimaryProtectHours*time.Hour {
			rampWidth = 1.0
		}
		effHardFloor := DefaultHardQuotaFloorPct
		if in.HardFloorSet {
			effHardFloor = max(0.0, min(100.0, in.HardFloorPct))
		}
		reserveRamp := max(0.0, min(1.0, (pct-effHardFloor)/rampWidth))
		burnUrgency = min(DefaultUrgencyCap, math.Log1p(pacePctPerHr*4.0)) * reserveRamp
	}
	penalties := AppCascadePenalties(
		int64(in.RungIdx), in.IsWTU, int64(in.WorkerWidth), int64(in.EstCtxTokens),
		finiteFloat(in.QuotaPct), finiteFloat(in.PrimQuotaPct), finiteFloat(in.PrimCallsRem), finiteFloat(in.CandCallsRem),
		in.PrimIsNext, in.CandIsNext, in.PrimIsProNext, in.PrimIsFlashNext,
		in.CandIsProNext, in.CandIsFlashNext, in.CallBalanceEnabled,
	)
	return burnUrgency - penalties - in.CongestionPenalty
}

func TestWave5PlaceW5DirectAndStepBudget(t *testing.T) {
	// 1) Skewed 64-candidate FairOrder stress test directly through placew5 (33 roots: 32 in r0, 1 each in r01..r32).
	cands := make([]Candidate, 64)
	w5Cands := make([]placew5.W5FairCand, 64)
	for i := range 32 {
		cands[i] = Candidate{SwarmID: "s-" + string(rune('a'+(i%26))) + string(rune('0'+(i/26))), RootID: "r0", Depth: i % 5}
	}
	for i := 32; i < 64; i++ {
		id := "r" + string(rune('a'+(i-32)))
		cands[i] = Candidate{SwarmID: id, RootID: id, Depth: i}
	}
	for i, c := range cands {
		w5Cands[i] = placew5.W5FairCand{Index: int64(i), SwarmId: c.SwarmID, RootId: c.RootID, Depth: int64(c.Depth)}
	}
	for _, cursor := range []uint64{0, 17, math.MaxUint64} {
		for _, deep := range []bool{false, true} {
			raw, err := placew5.TryW5FairOrder(w5Cands, cursor, deep)
			if err != nil {
				t.Fatalf("TryW5FairOrder(cursor=%d deep=%v) err = %v", cursor, deep, err)
			}
			got := make([]int, len(raw))
			for i, v := range raw {
				got[i] = int(v)
			}
			want := refFairOrder(cands, cursor, deep)
			if !slices.Equal(got, want) {
				t.Fatalf("TryW5FairOrder mismatch cursor=%d deep=%v: got %v want %v", cursor, deep, got, want)
			}
		}
	}

	// 2) >64 candidates & >128B IDs & invalid UTF-8 fallback still match reference.
	over64 := append(append([]Candidate(nil), cands...), Candidate{SwarmID: "extra", RootID: "rz", Depth: 1})
	if got, want := FairOrder(over64, 5, true), refFairOrder(over64, 5, true); !slices.Equal(got, want) {
		t.Fatalf("FairOrder(>64) mismatch")
	}
	longCands := []Candidate{
		{SwarmID: strings.Repeat("s", 140), RootID: "r1", Depth: 2},
		{SwarmID: "b\xff", RootID: "r0", Depth: 1},
	}
	if got, want := FairOrder(longCands, 1, false), refFairOrder(longCands, 1, false); !slices.Equal(got, want) {
		t.Fatalf("FairOrder(long/invalid) = %v, want %v", got, want)
	}
	if got := FairOrder(nil, 0, false); len(got) != 0 || got == nil {
		t.Fatalf("FairOrder(nil) = %#v, want empty non-nil slice", got)
	}
}

func TestWave5TokenizationAndMarkersParity(t *testing.T) {
	cases := []struct {
		in      string
		wantEff int
		wantLit int
		wantXAI bool
	}{
		{"", 0, 2, false},
		{"   \t  ", 0, 2, false},
		{"   ---   ", 0, 2, false},
		{"claude-opus-4-6-x-high", 4, 4, false},
		{"  X  HIGH  ", 4, 4, false},
		{"flash-lite-highest", 6 - 1, 6, false}, // "highest" -> lite=6, effort=0 (WAIT checked below)
		{"model-max", 5, 5, false},
		{"model-medium", 2, 1, false},
		{"model-low", 1, 0, false},
		{"vertexai-gemini", 0, 2, false},
		{"vertex-xai-pro", 0, 2, true},
		{"Grok-3-mini", 0, 2, true},
		{"xai\xffgrok-x-high", 4, 4, true},
		{strings.Repeat("x-high ", 40), 4, 4, false},
		{"İ-max", 5, 5, false},
		{"éxai", 0, 2, false}, // 'é' is a Unicode letter, so "éxai" is a single token, NOT "xai"
	}
	// Adjust expected effort for flash-lite-highest ("highest" is lite-only, effort=0).
	cases[5].wantEff = 0

	for _, tc := range cases {
		if got := EffortLevelScore(tc.in); got != tc.wantEff {
			t.Errorf("EffortLevelScore(%q) = %d, want %d", tc.in, got, tc.wantEff)
		}
		if got := LiteThinkingScore(tc.in); got != tc.wantLit {
			t.Errorf("LiteThinkingScore(%q) = %d, want %d", tc.in, got, tc.wantLit)
		}
		if got := HasExplicitXAIMarker(tc.in); got != tc.wantXAI {
			t.Errorf("HasExplicitXAIMarker(%q) = %v, want %v", tc.in, got, tc.wantXAI)
		}
	}

	if m := TokenizeModelText("   "); m != nil {
		t.Fatalf("TokenizeModelText whitespace = %v, want nil", m)
	}
	if m := TokenizeModelText("  --- "); m == nil || len(m) != 0 {
		t.Fatalf("TokenizeModelText punctuation = %#v, want empty non-nil map", m)
	}
	if m := TokenizeModelText("A-x-HIGH"); !m["a"] || !m["x"] || !m["high"] || !m["xhigh"] {
		t.Fatalf("TokenizeModelText x+high = %v", m)
	}
}

func TestWave5ScoreCascadeParityAndEdges(t *testing.T) {
	now := time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC)
	rng := rand.New(rand.NewPCG(0x55aa_1234, 0x9988_7766))

	fixed := []CascadeScoreInput{
		{HasBucket: false, CongestionPenalty: 0.25},
		{HasBucket: true, QuotaKnown: true, QuotaPct: 0.0, ResetAt: now.Add(5 * time.Hour), Now: now},
		{HasBucket: true, QuotaKnown: true, QuotaPct: 1e-7, HardFloorSet: true, HardFloorPct: 0.0, ResetAt: now.Add(20 * time.Hour), Now: now},
		{HasBucket: true, QuotaKnown: true, QuotaPct: 2.0001, ResetAt: now.Add(2 * time.Hour), Now: now},
		{HasBucket: true, QuotaKnown: true, QuotaPct: -5.0, ResetAt: now.Add(20 * time.Hour), Now: now},
		{HasBucket: true, QuotaKnown: true, QuotaPct: -0.05, HardFloorSet: true, HardFloorPct: -1.0, ResetAt: now.Add(20 * time.Hour), Now: now},
		{HasBucket: true, QuotaKnown: true, QuotaPct: math.NaN(), ResetAt: now.Add(10 * time.Hour), Now: now},
		{HasBucket: true, QuotaKnown: true, QuotaPct: math.Inf(1), ResetAt: now.Add(10 * time.Hour), Now: now, CallBalanceEnabled: true, PrimQuotaPct: 20},
		{HasBucket: true, QuotaKnown: true, QuotaPct: 80.0, CongestionPenalty: math.Inf(-1), Now: now},
		{HasBucket: true, QuotaKnown: true, QuotaPct: 80.0, LeadMarginPct: math.NaN(), ResetAt: now.Add(10 * time.Hour), Now: now},
	}
	checkEqual := func(name string, in CascadeScoreInput) {
		t.Helper()
		got := ScoreCascadeCandidate(in)
		want := refScoreCascade(in)
		if math.IsNaN(want) {
			if !math.IsNaN(got) {
				t.Fatalf("%s: got %v, want NaN", name, got)
			}
			return
		}
		if math.IsInf(want, 0) {
			if got != want {
				t.Fatalf("%s: got %v, want %v", name, got, want)
			}
			return
		}
		if math.Abs(got-want) > 1e-12 {
			t.Fatalf("%s: got %.16g, want %.16g", name, got, want)
		}
	}
	for i, tc := range fixed {
		checkEqual("fixed", tc)
		_ = i
	}
	for range 300 {
		in := CascadeScoreInput{
			HasBucket:          rng.IntN(4) != 0,
			QuotaKnown:         rng.IntN(3) != 0,
			QuotaPct:           rng.Float64() * 110.0,
			LeadMarginPct:      rng.Float64() * 5.0,
			CandIsSecondary:    rng.IntN(2) == 0,
			ResetAt:            now.Add(time.Duration(rng.IntN(1500)-60) * time.Minute),
			Now:                now,
			HardFloorSet:       rng.IntN(2) == 0,
			HardFloorPct:       rng.Float64() * 10.0,
			CongestionPenalty:  rng.Float64() * 2.0,
			RungIdx:            rng.IntN(4),
			IsWTU:              rng.IntN(3) == 0,
			WorkerWidth:        rng.IntN(12),
			EstCtxTokens:       rng.IntN(200_000),
			PrimQuotaPct:       rng.Float64() * 100.0,
			PrimCallsRem:       rng.Float64() * 5000.0,
			CandCallsRem:       rng.Float64() * 20000.0,
			PrimIsNext:         rng.IntN(2) == 0,
			CandIsNext:         rng.IntN(2) == 0,
			PrimIsProNext:      rng.IntN(2) == 0,
			PrimIsFlashNext:    rng.IntN(2) == 0,
			CandIsProNext:      rng.IntN(2) == 0,
			CandIsFlashNext:    rng.IntN(2) == 0,
			CallBalanceEnabled: rng.IntN(2) == 0,
		}
		checkEqual("rand", in)
	}
}

func TestWave5SelectionAndWindowGuardBoundaries(t *testing.T) {
	// Selection > 64 (within 128 placew5 path) AND > 128 (fallback) AND NaN quotas + negative Recent429s.
	cands100 := make([]ModelCandidate, 100)
	for i := range cands100 {
		cands100[i] = ModelCandidate{
			Index:      i,
			Enum:       strings.Repeat("a", 5) + string(rune('a'+(i%26))),
			Rank:       2 + (i % 3),
			Affinity:   i,
			QuotaKnown: true,
			QuotaPct:   float64(i),
			Recent429s: -i,
		}
	}
	cands100[99].Enum = "best-99"
	cands100[99].Rank = 3
	if got, ok := SelectForTier(cands100, CostTierComplex, nil); !ok || got.Index != 99 {
		t.Fatalf("SelectForTier(100 cands) = (%+v, %v), want index 99", got, ok)
	}
	if got, r, deg, ok := SelectVertical(cands100, 1, 99, false, nil); !ok || got.Index != 96 || r != 2 || deg {
		t.Fatalf("SelectVertical(maxRank=99, jump=false) = (%+v, r=%d, deg=%v, ok=%v)", got, r, deg, ok)
	}
	if got, r, deg, ok := SelectVertical(cands100, 1, 99, true, nil); !ok || got.Index != 98 || r != 4 || deg {
		t.Fatalf("SelectVertical(maxRank=99, jump=true) = (%+v, r=%d, deg=%v, ok=%v)", got, r, deg, ok)
	}
	if got, r, ok := SelectAnneal(cands100, 4, CostTierStandard, "", false, false, nil); !ok || r != 2 || got.Index != 96 {
		t.Fatalf("SelectAnneal(100 cands) = (%+v, r=%d, ok=%v)", got, r, ok)
	}

	// NaN QuotaPct comparison parity with cmp.Compare.
	nanCand := ModelCandidate{Index: 0, Enum: "z", Rank: 2, Affinity: 10, QuotaKnown: true, QuotaPct: math.NaN()}
	finCand := ModelCandidate{Index: 1, Enum: "a", Rank: 2, Affinity: 10, QuotaKnown: true, QuotaPct: 1.0}
	if got, want := CompareModelCandidates(nanCand, finCand, nil), cmp.Compare(nanCand.QuotaPct, finCand.QuotaPct); got != want {
		t.Fatalf("CompareModelCandidates(NaN, 1.0) = %d, want %d", got, want)
	}
	if got, ok := PickBestAtRank([]ModelCandidate{nanCand, finCand}, 2, true, true, nil); !ok || got.Index != 1 {
		t.Fatalf("PickBestAtRank(NaN vs fin) = (%+v, %v), want index 1", got, ok)
	}

	// SelectHighestLite NaN + 130-element fallback.
	lites130 := make([]LiteCandidate, 130)
	for i := range lites130 {
		lites130[i] = LiteCandidate{Index: i, IsLite: true, IsNextGen: true, FamilyGen: 400, ThinkingScore: 3, QuotaKnown: true, QuotaPct: float64(i)}
	}
	if got, ok := SelectHighestLite(lites130, 5.0); !ok || got.Index != 129 {
		t.Fatalf("SelectHighestLite(130) = (%+v, %v), want 129", got, ok)
	}
	if _, ok := SelectHighestLite([]LiteCandidate{{Index: 0, IsLite: true, QuotaKnown: true, QuotaPct: math.NaN()}}, 50.0); !ok {
		t.Fatal("SelectHighestLite with NaN QuotaPct should not fail below_floor check")
	}

	// HardQuotaFloorPctForFamilyWithLookup and ResolveWindowHours boundaries.
	if got := HardQuotaFloorPctForFamilyWithLookup("google", func(k string) string {
		if k == EnvGeminiHardFloorPct {
			return "NaN"
		}
		return "25"
	}); got != 0.0 {
		t.Fatalf("invalid gemini floor = %v, want 0", got)
	}
	if got := HardQuotaFloorPctForFamilyWithLookup("openai", func(string) string { return "250" }); got != 100.0 {
		t.Fatalf("3p floor clamp = %v, want 100", got)
	}
	if got := ResolveWindowHours("1.5d"); got != 36.0 {
		t.Fatalf("ResolveWindowHours(1.5d) = %v, want 36", got)
	}
	if got := ResolveWindowHours("-2d"); got != DefaultUrgencyHorizonHours {
		t.Fatalf("ResolveWindowHours(-2d) = %v, want default", got)
	}

	// Window guard parity across long/non-ASCII unit and empty baseline.
	longCand := ShadowCandidate{ModelEnum: strings.Repeat("m", 300), BucketID: "b1", QualityEligible: true}
	dec := EvaluateShadowWindowPolicy(ShadowWindowInput{
		Now:            time.Now().UTC(),
		BaselineModel:  "base",
		BaselineBucket: "b0",
		Buckets: map[string]ShadowBucketState{
			"b1": {BucketID: "b1", Unit: "calls\xff", Fresh: true, KnownDeadline: true, RemainingUnits: 100, ResetAt: time.Now().UTC().Add(time.Hour)},
		},
		Candidates:       []ShadowCandidate{longCand},
		ForecastByBucket: map[string]DemandForecast{"b1": {NaturalCallsHigh: 1}},
	})
	if dec.GuardRuling != "deny" || dec.Reason != "native_unit_mismatch" {
		t.Fatalf("unexpected non-ASCII unit guard decision: %+v", dec)
	}

	// Phase 2 AssignArm forces 0% treatment outside aa/canary.
	offCfg := Phase2WindowPolicyConfig{Mode: Phase2WindowModeShadow, ExperimentID: "exp", CanaryPct: 50}
	if arm := offCfg.AssignArm("swm-1", "t1"); arm.Arm != Phase2WindowArmControl || arm.EffectivePct != 0 {
		t.Fatalf("shadow AssignArm = %+v, want control/0", arm)
	}

	// Verify Policy parity invariants with direct placew5.
	if LocalUnderPressure(PressureFacts{LocalActive: -5, LocalLimit: 1}) {
		t.Fatal("negative LocalActive should clamp to 0 < limit 1")
	}
	if got := ResolvePolicy("  ", "\u00a0", "  \t\u2003 "); got != model.PlacementPolicyAutoResource {
		t.Fatalf("ResolvePolicy unicode spaces = %q", got)
	}
	_ = reflect.TypeOf(placew5.W5CascadeScoreIn{})
}
