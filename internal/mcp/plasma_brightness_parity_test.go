package mcp

import (
	"encoding/json"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

const plasmaBrightnessOraclePath = "testdata/plasma_brightness_oracle.json"

type plasmaBrightnessOracleCase struct {
	V         int  `json:"v"`
	WantValid bool `json:"want_valid"`
	WantNorm  int  `json:"want_norm"`
}

func origIsValidPlasmaBrightness(v int) bool {
	return v >= MinPlasmaBrightness && v <= MaxPlasmaBrightness
}

func origNormalizePlasmaBrightness(v int) int {
	if v <= 0 {
		return DefaultPlasmaBrightness
	}
	if v < MinPlasmaBrightness {
		return MinPlasmaBrightness
	}
	if v > MaxPlasmaBrightness {
		return MaxPlasmaBrightness
	}
	return v
}

func TestPlasmaBrightnessNamedDecisions(t *testing.T) {
	valid, err := PlasmaBrightnessValid(PlasmaBrightnessValidInput{Brightness: math.MaxUint64})
	if err != nil || valid.Valid {
		t.Fatalf("validation at unsigned maximum: %+v %v", valid, err)
	}
	normalized, err := PlasmaBrightnessNormalize(PlasmaBrightnessNormalizeInput{Brightness: math.MaxUint64})
	if err != nil || normalized.Action != "max" {
		t.Fatalf("normalization at unsigned maximum: %+v %v", normalized, err)
	}
	if valid.SourceSHA256() != normalized.SourceSHA256() {
		t.Fatal("brightness decisions came from different sources")
	}
}

func TestPlasmaBrightnessOracleAndParity(t *testing.T) {
	boundary := []int{math.MinInt, -100, -1, 0, 1, 19, 20, 21, 100, 199, 200, 201, 1000, math.MaxInt}
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		cases := make([]plasmaBrightnessOracleCase, 0, len(boundary))
		for _, v := range boundary {
			cases = append(cases, plasmaBrightnessOracleCase{
				V:         v,
				WantValid: origIsValidPlasmaBrightness(v),
				WantNorm:  origNormalizePlasmaBrightness(v),
			})
		}
		raw, err := json.MarshalIndent(cases, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(plasmaBrightnessOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(plasmaBrightnessOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(plasmaBrightnessOraclePath)
	if err != nil {
		t.Fatalf("missing oracle %s: %v", plasmaBrightnessOraclePath, err)
	}
	var cases []plasmaBrightnessOracleCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for i, tc := range cases {
		if got := IsValidPlasmaBrightness(tc.V); got != tc.WantValid {
			t.Fatalf("oracle[%d] IsValid(%d)=%v, want %v", i, tc.V, got, tc.WantValid)
		}
		if got := NormalizePlasmaBrightness(tc.V); got != tc.WantNorm {
			t.Fatalf("oracle[%d] Normalize(%d)=%d, want %d", i, tc.V, got, tc.WantNorm)
		}
	}

	rng := rand.New(rand.NewPCG(0x5656, 0x7878))
	for i := range 2500 {
		v := rng.IntN(400) - 100
		if i%20 == 0 {
			v = boundary[rng.IntN(len(boundary))]
		}
		if got, want := IsValidPlasmaBrightness(v), origIsValidPlasmaBrightness(v); got != want {
			t.Fatalf("parity[%d] IsValid(%d)=%v, want %v", i, v, got, want)
		}
		if got, want := NormalizePlasmaBrightness(v), origNormalizePlasmaBrightness(v); got != want {
			t.Fatalf("parity[%d] Normalize(%d)=%d, want %d", i, v, got, want)
		}
	}
}

func BenchmarkIsValidPlasmaBrightness_Old(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = origIsValidPlasmaBrightness(100)
	}
}

func BenchmarkIsValidPlasmaBrightness_New(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = IsValidPlasmaBrightness(100)
	}
}

func BenchmarkNormalizePlasmaBrightness_Old(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = origNormalizePlasmaBrightness(100)
	}
}

func BenchmarkNormalizePlasmaBrightness_New(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = NormalizePlasmaBrightness(100)
	}
}
