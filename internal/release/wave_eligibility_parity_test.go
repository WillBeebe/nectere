package release

import (
	"encoding/json"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

const waveEligibilityOraclePath = "testdata/wave_eligibility_oracle.json"

type waveEligibilityOracleCase struct {
	Bucket   int  `json:"bucket"`
	IsCanary bool `json:"is_canary"`
	WavePct  int  `json:"wave_pct"`
	Want     bool `json:"want"`
}

func origEligibleForWave(bucket int, isCanary bool, wavePct int) bool {
	if isCanary {
		return true
	}
	if wavePct >= 100 {
		return true
	}
	if wavePct <= 0 {
		return false
	}
	return bucket < wavePct
}

func TestWaveEligibilityOracleAndParity(t *testing.T) {
	buckets := []int{math.MinInt, -1, 0, 1, 50, 99, 100, math.MaxInt}
	pcts := []int{math.MinInt, -1, 0, 1, 50, 99, 100, 101, math.MaxInt}
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		var cases []waveEligibilityOracleCase
		for _, b := range buckets {
			for _, p := range pcts {
				for _, c := range []bool{false, true} {
					cases = append(cases, waveEligibilityOracleCase{
						Bucket: b, IsCanary: c, WavePct: p,
						Want: origEligibleForWave(b, c, p),
					})
				}
			}
		}
		raw, err := json.MarshalIndent(cases, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(waveEligibilityOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(waveEligibilityOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(waveEligibilityOraclePath)
	if err != nil {
		t.Fatalf("missing oracle %s: %v", waveEligibilityOraclePath, err)
	}
	var cases []waveEligibilityOracleCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for i, tc := range cases {
		if got := eligibleForWave(tc.Bucket, tc.IsCanary, tc.WavePct); got != tc.Want {
			t.Fatalf("oracle[%d] (%d,%v,%d)=%v, want %v", i, tc.Bucket, tc.IsCanary, tc.WavePct, got, tc.Want)
		}
	}

	rng := rand.New(rand.NewPCG(0xdede, 0xfefe))
	for i := range 2500 {
		b := rng.IntN(120) - 10
		p := rng.IntN(120) - 10
		c := rng.IntN(2) == 1
		if got, want := eligibleForWave(b, c, p), origEligibleForWave(b, c, p); got != want {
			t.Fatalf("parity[%d] (%d,%v,%d)=%v, want %v", i, b, c, p, got, want)
		}
	}
}

func BenchmarkEligibleForWave_Old(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = origEligibleForWave(25, false, 50)
	}
}

func BenchmarkEligibleForWave_New(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = eligibleForWave(25, false, 50)
	}
}
