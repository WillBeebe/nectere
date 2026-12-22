package hygiene

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const hygieneModeRankOraclePath = "testdata/hygiene_mode_rank_oracle.json"

type hygieneModeRankOracleCase struct {
	Mode Mode `json:"mode"`
	Want int  `json:"want"`
}

func origModeRank(m Mode) int {
	switch m {
	case activeconv.AdvisoryShadow:
		return 1
	case activeconv.AdvisoryWarn:
		return 2
	case activeconv.AdvisoryAuto:
		return 3
	default:
		return 0
	}
}

func TestHygieneModeRankOracleAndParity(t *testing.T) {
	boundary := []Mode{
		"", activeconv.AdvisoryOff, activeconv.AdvisoryShadow, activeconv.AdvisoryWarn,
		activeconv.AdvisoryAuto, "unknown", "AUTO", "\xff", Mode(strings.Repeat("a", 2050)),
	}
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		cases := make([]hygieneModeRankOracleCase, 0, len(boundary))
		for _, m := range boundary {
			cases = append(cases, hygieneModeRankOracleCase{Mode: m, Want: origModeRank(m)})
		}
		raw, err := json.MarshalIndent(cases, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(hygieneModeRankOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(hygieneModeRankOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(hygieneModeRankOraclePath)
	if err != nil {
		t.Fatalf("missing oracle %s: %v", hygieneModeRankOraclePath, err)
	}
	var cases []hygieneModeRankOracleCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for i, tc := range cases {
		if got := modeRank(tc.Mode); got != tc.Want {
			t.Fatalf("oracle[%d] (%q)=%d, want %d", i, tc.Mode, got, tc.Want)
		}
	}

	rng := rand.New(rand.NewPCG(0xbbbb, 0xcccc))
	for i := range 2500 {
		m := boundary[rng.IntN(len(boundary))]
		if got, want := modeRank(m), origModeRank(m); got != want {
			t.Fatalf("parity[%d] (%q)=%d, want %d", i, m, got, want)
		}
	}
}

func BenchmarkModeRank_Old(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = origModeRank(activeconv.AdvisoryAuto)
	}
}

func BenchmarkModeRank_New(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = modeRank(activeconv.AdvisoryAuto)
	}
}
