package decisions

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const modelTierGroupOraclePath = "testdata/model_tier_group_oracle.json"

type modelTierGroupOracleCase struct {
	Group string `json:"group"`
	Want  bool   `json:"want"`
}

func origIsModelTierGroup(normGroup string) bool {
	switch normGroup {
	case "next-tier", "next_tier", "next tier", "next", "pro-next", "pro next", "flash-next", "flash next", "flash-lite", "flash lite", "lite":
		return true
	default:
		return strings.Contains(normGroup, "next-tier") ||
			strings.Contains(normGroup, "next_tier") ||
			strings.Contains(normGroup, "next tier") ||
			strings.Contains(normGroup, "pro-next") ||
			strings.Contains(normGroup, "pro next") ||
			strings.Contains(normGroup, "flash-next") ||
			strings.Contains(normGroup, "flash next") ||
			strings.Contains(normGroup, "flash-lite") ||
			strings.Contains(normGroup, "flash lite")
	}
}

func TestModelTierGroupOracleAndParity(t *testing.T) {
	boundary := []string{
		"", "next-tier", "next_tier", "next tier", "next", "pro-next", "pro next",
		"flash-next", "flash next", "flash-lite", "flash lite", "lite",
		"other", "my-next-tier-group", "foo next bar", "foo lite bar",
		strings.Repeat("x", 2045) + "next-tier" + strings.Repeat("y", 20),
		strings.Repeat("x", 2046) + "lite",
		"bad\xff\xfe\x00next-tier",
		"bad\xff\xfenext",
	}
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		cases := make([]modelTierGroupOracleCase, 0, len(boundary))
		for _, g := range boundary {
			cases = append(cases, modelTierGroupOracleCase{Group: g, Want: origIsModelTierGroup(g)})
		}
		raw, err := json.MarshalIndent(cases, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(modelTierGroupOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(modelTierGroupOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(modelTierGroupOraclePath)
	if err != nil {
		t.Fatalf("missing oracle %s: %v", modelTierGroupOraclePath, err)
	}
	var cases []modelTierGroupOracleCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for i, tc := range cases {
		if got := isModelTierGroup(tc.Group); got != tc.Want {
			t.Fatalf("oracle[%d] (%q)=%v, want %v", i, tc.Group, got, tc.Want)
		}
	}

	rng := rand.New(rand.NewPCG(0x3333, 0x4444))
	frags := []string{"next", "lite", "tier", "pro", "flash", "-", "_", " ", "x", "\xff", "\n"}
	for i := range 2500 {
		var s string
		if i < len(boundary) {
			s = boundary[i]
		} else {
			n := rng.IntN(8) + 1
			var b strings.Builder
			if i%25 == 0 {
				b.WriteString(strings.Repeat("a", 2040+rng.IntN(30)))
			}
			for range n {
				b.WriteString(frags[rng.IntN(len(frags))])
			}
			s = b.String()
		}
		if got, want := isModelTierGroup(s), origIsModelTierGroup(s); got != want {
			t.Fatalf("parity[%d] len=%d: got %v, want %v", i, len(s), got, want)
		}
	}
}

func BenchmarkIsModelTierGroup_Old(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = origIsModelTierGroup("pro-next-exp")
	}
}

func BenchmarkIsModelTierGroup_New(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = isModelTierGroup("pro-next-exp")
	}
}
