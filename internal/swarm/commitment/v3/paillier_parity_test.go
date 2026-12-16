package v3

import (
	"encoding/json"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

const paillierOraclePath = "testdata/paillier_oracle.json"

type paillierOracleFixture struct {
	Version int                  `json:"version"`
	Cases   []paillierOracleCase `json:"cases"`
}

type paillierOracleCase struct {
	N    int `json:"n"`
	Want int `json:"want"`
}

func origClampPaillierPoolSize(n int) int {
	if n < minPaillierKeyPoolSize {
		return minPaillierKeyPoolSize
	}
	if n > maxPaillierKeyPoolSize {
		return maxPaillierKeyPoolSize
	}
	return n
}

func paillierBoundaryInputs() []int {
	return []int{math.MinInt, -100, -1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 100, math.MaxInt}
}

func TestPaillierPoolSizeOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := paillierOracleFixture{Version: 1}
		for _, n := range paillierBoundaryInputs() {
			fix.Cases = append(fix.Cases, paillierOracleCase{N: n, Want: clampPaillierPoolSize(n)})
		}
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(paillierOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(paillierOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := os.ReadFile(paillierOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", paillierOraclePath, err)
	}
	var fix paillierOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", paillierOraclePath, err)
	}
	if len(fix.Cases) == 0 {
		t.Fatalf("empty oracle fixture %s", paillierOraclePath)
	}
	for i, tc := range fix.Cases {
		if got := clampPaillierPoolSize(tc.N); got != tc.Want {
			t.Errorf("case[%d] n=%d: got %d, want %d", i, tc.N, got, tc.Want)
		}
	}
}

func TestPaillierPoolSizeParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x70616931, 0x70616932))
	for _, n := range paillierBoundaryInputs() {
		if got, want := clampPaillierPoolSize(n), origClampPaillierPoolSize(n); got != want {
			t.Fatalf("clampPaillierPoolSize(%d): got %d, orig %d", n, got, want)
		}
	}
	for i := 0; i < 2200; i++ {
		n := int(rng.Int64())
		if i%5 == 0 {
			n = i%25 - 8
		}
		if got, want := clampPaillierPoolSize(n), origClampPaillierPoolSize(n); got != want {
			t.Fatalf("clampPaillierPoolSize(%d): got %d, orig %d", n, got, want)
		}
	}
}

func BenchmarkClampPaillierPoolSize(b *testing.B) {
	inputs := []int{-1, 0, 1, 4, 8, 20}
	for i := 0; i < b.N; i++ {
		_ = clampPaillierPoolSize(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigClampPaillierPoolSize(b *testing.B) {
	inputs := []int{-1, 0, 1, 4, 8, 20}
	for i := 0; i < b.N; i++ {
		_ = origClampPaillierPoolSize(inputs[i%len(inputs)])
	}
}
