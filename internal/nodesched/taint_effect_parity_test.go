package nodesched

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const taintEffectOraclePath = "testdata/taint_effect_oracle.json"

type taintEffectOracleCase struct {
	Effect string `json:"effect"`
	Want   string `json:"want"`
}

func origNormalizeTaintEffect(e string) string {
	switch strings.ToLower(strings.TrimSpace(e)) {
	case "noschedule":
		return TaintEffectNoSchedule
	case "prefernoschedule":
		return TaintEffectPreferNoSchedule
	default:
		return ""
	}
}

func TestTaintEffectOracleAndParity(t *testing.T) {
	boundary := []string{
		"", "NoSchedule", "noschedule", "  NoSchedule \n", "PreferNoSchedule",
		"prefernoschedule", "NoExecute", "other", "\xff\xfe", strings.Repeat("a", 2050),
	}
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		cases := make([]taintEffectOracleCase, 0, len(boundary))
		for _, e := range boundary {
			cases = append(cases, taintEffectOracleCase{Effect: e, Want: origNormalizeTaintEffect(e)})
		}
		raw, err := json.MarshalIndent(cases, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(taintEffectOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(taintEffectOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(taintEffectOraclePath)
	if err != nil {
		t.Fatalf("missing oracle %s: %v", taintEffectOraclePath, err)
	}
	var cases []taintEffectOracleCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for i, tc := range cases {
		if got := NormalizeTaintEffect(tc.Effect); got != tc.Want {
			t.Fatalf("oracle[%d] (%q)=%q, want %q", i, tc.Effect, got, tc.Want)
		}
	}

	rng := rand.New(rand.NewPCG(0x9a9a, 0xbcbc))
	for i := range 2500 {
		e := boundary[rng.IntN(len(boundary))]
		if got, want := NormalizeTaintEffect(e), origNormalizeTaintEffect(e); got != want {
			t.Fatalf("parity[%d] (%q)=%q, want %q", i, e, got, want)
		}
	}
}

func BenchmarkNormalizeTaintEffect_Old(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = origNormalizeTaintEffect("NoSchedule")
	}
}

func BenchmarkNormalizeTaintEffect_New(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = NormalizeTaintEffect("NoSchedule")
	}
}
