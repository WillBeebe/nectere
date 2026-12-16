package swarm

import (
	"math/rand/v2"
	"strings"
	"testing"
)

type trafficSourceStringOracleCase struct {
	Raw  string `json:"raw"`
	Want string `json:"want"`
}

type trafficSourceBoolOracleCase struct {
	Src  string `json:"src"`
	Want bool   `json:"want"`
}

func orig_NormalizeDecisionTrafficSource(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case DecisionTrafficSourceLive, "prod", "production":
		return DecisionTrafficSourceLive
	case DecisionTrafficSourceReplay:
		return DecisionTrafficSourceReplay
	case DecisionTrafficSourceStress, "soak", "benchmark", "bench", "saturation", "synthetic":
		return DecisionTrafficSourceStress
	default:
		return ""
	}
}

func orig_normalizeDecisionTrafficSource(raw string) string {
	if norm := orig_NormalizeDecisionTrafficSource(raw); norm != "" {
		return norm
	}
	return DecisionTrafficSourceLive
}

func orig_isNonLiveDecisionSource(src string) bool {
	s := orig_normalizeDecisionTrafficSource(src)
	return s == DecisionTrafficSourceReplay || s == DecisionTrafficSourceStress
}

func trafficSourceOracleInputs() []string {
	return []string{
		"",
		"   ",
		"\t\n",
		"\u00a0live\u2003",
		"live",
		"LIVE",
		"  prod ",
		"Production",
		"replay",
		"  RePlAy\n",
		"stress",
		"SOAK",
		"benchmark",
		"bench",
		"saturation",
		"synthetic",
		"unknown",
		"live\x00",
		"replay\xff",
		"café",
		"\xff\xfe",
		"live" + string(makeASCIIRepeat('x', 2100)),
		"stress" + string(makeASCIIRepeat('x', 2100)),
		string(makeASCIIRepeat('s', 2500)),
	}
}

func buildNormalizeExportedOracleCases() []trafficSourceStringOracleCase {
	inputs := trafficSourceOracleInputs()
	out := make([]trafficSourceStringOracleCase, 0, len(inputs))
	for _, in := range inputs {
		out = append(out, trafficSourceStringOracleCase{Raw: in, Want: NormalizeDecisionTrafficSource(in)})
	}
	return out
}

func buildNormalizeInternalOracleCases() []trafficSourceStringOracleCase {
	inputs := trafficSourceOracleInputs()
	out := make([]trafficSourceStringOracleCase, 0, len(inputs))
	for _, in := range inputs {
		out = append(out, trafficSourceStringOracleCase{Raw: in, Want: normalizeDecisionTrafficSource(in)})
	}
	return out
}

func buildNonLiveOracleCases() []trafficSourceBoolOracleCase {
	inputs := trafficSourceOracleInputs()
	out := make([]trafficSourceBoolOracleCase, 0, len(inputs))
	for _, in := range inputs {
		out = append(out, trafficSourceBoolOracleCase{Src: in, Want: isNonLiveDecisionSource(in)})
	}
	return out
}

func TestDecisionTrafficSourceParityAndOracle(t *testing.T) {
	if DecisionTrafficSourceLive != "live" || DecisionTrafficSourceReplay != "replay" || DecisionTrafficSourceStress != "stress" {
		t.Fatalf("unexpected DecisionTrafficSource constants: %q %q %q", DecisionTrafficSourceLive, DecisionTrafficSourceReplay, DecisionTrafficSourceStress)
	}

	gExp := loadOrUpdateWaveBOracle(t, "normalize_decision_traffic_source_exported_oracle.json", buildNormalizeExportedOracleCases)
	for i, tc := range gExp {
		if got := NormalizeDecisionTrafficSource(tc.Raw); got != tc.Want {
			t.Fatalf("goldenExported[%d] NormalizeDecisionTrafficSource(%q) = %q, want %q", i, tc.Raw, got, tc.Want)
		}
		if got, want := NormalizeDecisionTrafficSource(tc.Raw), orig_NormalizeDecisionTrafficSource(tc.Raw); got != want {
			t.Fatalf("goldenExported[%d] orig parity = %q, want %q", i, got, want)
		}
	}

	gInt := loadOrUpdateWaveBOracle(t, "normalize_decision_traffic_source_oracle.json", buildNormalizeInternalOracleCases)
	for i, tc := range gInt {
		if got := normalizeDecisionTrafficSource(tc.Raw); got != tc.Want {
			t.Fatalf("goldenInternal[%d] normalizeDecisionTrafficSource(%q) = %q, want %q", i, tc.Raw, got, tc.Want)
		}
		if got, want := normalizeDecisionTrafficSource(tc.Raw), orig_normalizeDecisionTrafficSource(tc.Raw); got != want {
			t.Fatalf("goldenInternal[%d] orig parity = %q, want %q", i, got, want)
		}
	}

	gNonLive := loadOrUpdateWaveBOracle(t, "is_non_live_decision_source_oracle.json", buildNonLiveOracleCases)
	for i, tc := range gNonLive {
		if got := isNonLiveDecisionSource(tc.Src); got != tc.Want {
			t.Fatalf("goldenNonLive[%d] isNonLiveDecisionSource(%q) = %v, want %v", i, tc.Src, got, tc.Want)
		}
		if got, want := isNonLiveDecisionSource(tc.Src), orig_isNonLiveDecisionSource(tc.Src); got != want {
			t.Fatalf("goldenNonLive[%d] orig parity = %v, want %v", i, got, want)
		}
	}

	rng := rand.New(rand.NewPCG(0x1102, 0x20261216))
	seeds := []string{"", "live", "prod", "production", "replay", "stress", "soak", "benchmark", "bench", "saturation", "synthetic", "shadow", "test"}
	corpus := waveBEdgeAndFuzzStrings(rng, seeds, 2200)
	for i, in := range corpus {
		if got, want := NormalizeDecisionTrafficSource(in), orig_NormalizeDecisionTrafficSource(in); got != want {
			t.Fatalf("corpus[%d] NormalizeDecisionTrafficSource(%q) = %q, want %q", i, in, got, want)
		}
		if got, want := normalizeDecisionTrafficSource(in), orig_normalizeDecisionTrafficSource(in); got != want {
			t.Fatalf("corpus[%d] normalizeDecisionTrafficSource(%q) = %q, want %q", i, in, got, want)
		}
		if got, want := isNonLiveDecisionSource(in), orig_isNonLiveDecisionSource(in); got != want {
			t.Fatalf("corpus[%d] isNonLiveDecisionSource(%q) = %v, want %v", i, in, got, want)
		}
	}
}

func BenchmarkNormalizeDecisionTrafficSourceExportedOld(b *testing.B) {
	inputs := []string{"live", " prod ", "replay", "STRESS", "benchmark", "synthetic", "", "unknown"}
	b.ResetTimer()
	for i := range b.N {
		_ = orig_NormalizeDecisionTrafficSource(inputs[i%len(inputs)])
	}
}

func BenchmarkNormalizeDecisionTrafficSourceExportedNew(b *testing.B) {
	inputs := []string{"live", " prod ", "replay", "STRESS", "benchmark", "synthetic", "", "unknown"}
	b.ResetTimer()
	for i := range b.N {
		_ = NormalizeDecisionTrafficSource(inputs[i%len(inputs)])
	}
}

func BenchmarkNormalizeDecisionTrafficSourceInternalOld(b *testing.B) {
	inputs := []string{"live", " prod ", "replay", "STRESS", "benchmark", "synthetic", "", "unknown"}
	b.ResetTimer()
	for i := range b.N {
		_ = orig_normalizeDecisionTrafficSource(inputs[i%len(inputs)])
	}
}

func BenchmarkNormalizeDecisionTrafficSourceInternalNew(b *testing.B) {
	inputs := []string{"live", " prod ", "replay", "STRESS", "benchmark", "synthetic", "", "unknown"}
	b.ResetTimer()
	for i := range b.N {
		_ = normalizeDecisionTrafficSource(inputs[i%len(inputs)])
	}
}

func BenchmarkIsNonLiveDecisionSourceOld(b *testing.B) {
	inputs := []string{"live", " prod ", "replay", "STRESS", "benchmark", "synthetic", "", "unknown"}
	b.ResetTimer()
	for i := range b.N {
		_ = orig_isNonLiveDecisionSource(inputs[i%len(inputs)])
	}
}

func BenchmarkIsNonLiveDecisionSourceNew(b *testing.B) {
	inputs := []string{"live", " prod ", "replay", "STRESS", "benchmark", "synthetic", "", "unknown"}
	b.ResetTimer()
	for i := range b.N {
		_ = isNonLiveDecisionSource(inputs[i%len(inputs)])
	}
}
