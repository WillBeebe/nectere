package placement

import (
	"reflect"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestFairOrderRotatesRootsAndPreservesDepth(t *testing.T) {
	facts := []Candidate{{"a0", "a", 0}, {"b0", "b", 0}, {"a1", "a", 1}, {"a2", "a", 2}, {"b1", "b", 1}}
	before := append([]Candidate(nil), facts...)
	for _, tc := range []struct {
		cursor uint64
		deep   bool
		want   []int
	}{{0, false, []int{0, 1, 2, 4, 3}}, {1, false, []int{1, 0, 4, 2, 3}}, {0, true, []int{3, 4, 2, 1, 0}}} {
		if got := FairOrder(facts, tc.cursor, tc.deep); !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("order=%v want=%v", got, tc.want)
		}
	}
	if !reflect.DeepEqual(facts, before) {
		t.Fatal("mutated observations")
	}
}

func TestPlacementPolicyPrecedenceAndPressure(t *testing.T) {
	if ResolvePolicy(" mesh_only ", "local_only", "prefer_mesh") != "mesh_only" || ResolvePolicy("", "local_only", "prefer_mesh") != "local_only" || ResolvePolicy("", "", "prefer_mesh") != "prefer_mesh" {
		t.Fatal("precedence changed")
	}
	if LocalUnderPressure(PressureFacts{LocalActive: 1, LocalLimit: 2, TreeActive: 2, TreeLimit: 3}) {
		t.Fatal("spurious pressure")
	}
	if !LocalUnderPressure(PressureFacts{BucketFamilyFrozen: true}) || !LocalUnderPressure(PressureFacts{TreeActive: 3, TreeLimit: 3}) {
		t.Fatal("capacity pressure omitted")
	}
}

func TestCostTierNormalizationRankWeightAndClamp(t *testing.T) {
	for _, tc := range []struct {
		in         string
		wantTier   string
		wantRank   int
		wantWeight uint64
	}{
		{"", "", 0, 1},
		{"   \t  ", "", 0, 1},
		{"auto", "", 0, 1},
		{"  AUTO  ", "", 0, 1},
		{"trivial", CostTierTrivial, 1, 1},
		{"  CheAp ", CostTierTrivial, 1, 1},
		{"T0", CostTierTrivial, 1, 1},
		{"Tier1", CostTierTrivial, 1, 1},
		{"SCOUT", CostTierTrivial, 1, 1},
		{"boilerplate", CostTierTrivial, 1, 1},
		{"standard", CostTierStandard, 2, 2},
		{"  Med ", CostTierStandard, 2, 2},
		{"Normal", CostTierStandard, 2, 2},
		{"t1", CostTierStandard, 2, 2},
		{"tier2", CostTierStandard, 2, 2},
		{"complex", CostTierComplex, 3, 4},
		{"  HARD ", CostTierComplex, 3, 4},
		{"t2", CostTierComplex, 3, 4},
		{"Tier3", CostTierComplex, 3, 4},
		{"critical", CostTierCritical, 4, 8},
		{"  FRONTIER ", CostTierCritical, 4, 8},
		{"Pro", CostTierCritical, 4, 8},
		{"t3", CostTierCritical, 4, 8},
		{"TIER4", CostTierCritical, 4, 8},
		{"  CustomTier  ", "customtier", 0, 1},
	} {
		if got := NormalizeCostTier(tc.in); got != tc.wantTier {
			t.Errorf("NormalizeCostTier(%q) = %q, want %q", tc.in, got, tc.wantTier)
		}
		if got := CostTierRank(tc.in); got != tc.wantRank {
			t.Errorf("CostTierRank(%q) = %d, want %d", tc.in, got, tc.wantRank)
		}
		if got := CostTierWeight(tc.in); got != tc.wantWeight {
			t.Errorf("CostTierWeight(%q) = %d, want %d", tc.in, got, tc.wantWeight)
		}
	}

	for _, tc := range []struct {
		rank      int
		wantClamp int
		wantTier  string
	}{
		{-100, 1, CostTierTrivial},
		{0, 1, CostTierTrivial},
		{1, 1, CostTierTrivial},
		{2, 2, CostTierStandard},
		{3, 3, CostTierComplex},
		{4, 4, CostTierCritical},
		{5, 4, CostTierCritical},
		{99, 4, CostTierCritical},
	} {
		if got := ClampCostTierRank(tc.rank); got != tc.wantClamp {
			t.Errorf("ClampCostTierRank(%d) = %d, want %d", tc.rank, got, tc.wantClamp)
		}
		if got := CostTierFromRank(tc.rank); got != tc.wantTier {
			t.Errorf("CostTierFromRank(%d) = %q, want %q", tc.rank, got, tc.wantTier)
		}
	}

	for _, tc := range []struct {
		tier string
		want []int
	}{
		{"trivial", []int{1, 2, 3, 4}},
		{"  SCOUT ", []int{1, 2, 3, 4}},
		{"standard", []int{2, 3, 1, 4}},
		{"", []int{2, 3, 1, 4}},
		{"complex", []int{3, 4, 2, 1}},
		{"critical", []int{4, 3, 2, 1}},
		{"unknown", []int{2, 3, 1, 4}},
	} {
		if got := TierRankOrder(tc.tier); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("TierRankOrder(%q) = %v, want %v", tc.tier, got, tc.want)
		}
	}
}

func TestAliasesAutoStrictPinAndTaskTierSuggestion(t *testing.T) {
	for _, tc := range []struct {
		in, want string
	}{
		{" OFF ", AnnealingModeOff},
		{"0", AnnealingModeOff},
		{"Default", AnnealingModeBalanced},
		{"FAST", AnnealingModeAggressive},
		{"mystery", ""},
	} {
		if got := NormalizeAnnealingMode(tc.in); got != tc.want {
			t.Errorf("NormalizeAnnealingMode(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	if !IsLiteCascadeQuery(" Flash-Lite-Highest ") || !IsLiteCascadeQuery("LITE") || IsLiteCascadeQuery("gemini-3.5-flash-lite") {
		t.Fatal("IsLiteCascadeQuery boundary changed")
	}

	if auto, tier := ParseAutoRequest("  auto:HARD ", "", false); !auto || tier != CostTierComplex {
		t.Fatalf("ParseAutoRequest(auto:HARD) = (%v, %q), want (true, complex)", auto, tier)
	}
	if auto, tier := ParseAutoRequest("auto:trivial", "critical", false); !auto || tier != CostTierCritical {
		t.Fatalf("explicit CostTier should win over auto:<tier>: got (%v, %q)", auto, tier)
	}
	if auto, tier := ParseAutoRequest("pro-next", "", false); auto || tier != "" {
		t.Fatalf("concrete request should not be auto: got (%v, %q)", auto, tier)
	}

	if !ShouldUseStrictPin("pro-next", false, false, false) {
		t.Fatal("concrete request without spillover must strict-pin")
	}
	if ShouldUseStrictPin("flash-lite", false, false, false) {
		t.Fatal("logical lite alias without StrictPin must cascade")
	}
	if !ShouldUseStrictPin("flash-lite", false, true, false) {
		t.Fatal("logical lite alias with StrictPin=true and AllowSpillover=false must pin")
	}
	if ShouldUseStrictPin("flash-lite", false, true, true) || ShouldUseStrictPin("pro-next", true, true, false) {
		t.Fatal("AllowSpillover or isAuto must disable strict pin")
	}

	if CrossFamilyOpposite("Gemini") != "anthropic" || CrossFamilyOpposite("Claude") != "google" || CrossFamilyOpposite("Grok") != "google" || CrossFamilyOpposite("Codex") != "google" || CrossFamilyOpposite("unknown") != "" {
		t.Fatal("CrossFamilyOpposite mapping mismatch")
	}
	if HasExplicitXAIMarker("vertexai-pro") || !HasExplicitXAIMarker("xai/grok-4") || !HasExplicitXAIMarker("grok-mini") {
		t.Fatal("HasExplicitXAIMarker boundary mismatch")
	}

	if !HasMultiFileOwnedScope([]string{"a.go", "b.go", "c.go"}) || HasMultiFileOwnedScope([]string{"a.go", "./a.go", "b.go"}) || !HasMultiFileOwnedScope([]string{"internal/swarm/**"}) {
		t.Fatal("HasMultiFileOwnedScope mismatch")
	}
	if !IsMultiFileConcurrencyTask("fix_race", "Resolve mutex deadlock", "", []string{"internal/swarm/**"}, nil) {
		t.Fatal("expected multi-file concurrency detection")
	}
	if SuggestAutoTaskCostTier("scout_files", "List symbols", false) != CostTierTrivial {
		t.Fatal("expected scout task to suggest trivial tier")
	}
	if SuggestAutoTaskCostTier("fix_race", "Fix mutex deadlock", false) != "" {
		t.Fatal("concurrency signal must suppress automatic standard tier")
	}
	if SuggestAutoTaskCostTier("unit_tests", "Add unit tests", false) != CostTierStandard {
		t.Fatal("expected unit test task to suggest standard tier")
	}
	if QuotaClassDefaultTier(model.QuotaClassComplex) != CostTierComplex || QuotaClassDefaultTier(model.QuotaClassVerifier) != "" {
		t.Fatal("QuotaClassDefaultTier mismatch")
	}
}
