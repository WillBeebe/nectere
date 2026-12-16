package comlinkbridge

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
)

const hostMetricsClampOraclePath = "testdata/host_metrics_clamp_oracle.json"

type hostMetricsClampOracleFixture struct {
	Version int                        `json:"version"`
	Cases   []hostMetricsClampOracleTC `json:"cases"`
}

type hostMetricsClampOracleTC struct {
	V    int64 `json:"v"`
	Lo   int64 `json:"lo"`
	Hi   int64 `json:"hi"`
	Want int64 `json:"want"`
}

// origClampIntRange retains host_metrics.go:885-893 verbatim.
func origClampIntRange(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func hostMetricsClampAxes() []int64 {
	return []int64{math.MinInt64, -100, -1, 0, 1, 50, 99, 100, 101, math.MaxInt64}
}

func TestHostMetricsClampOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		ax := hostMetricsClampAxes()
		cases := make([]hostMetricsClampOracleTC, 0, len(ax)*len(ax)*len(ax))
		for _, v := range ax {
			for _, lo := range ax {
				for _, hi := range ax {
					cases = append(cases, hostMetricsClampOracleTC{
						V:    v,
						Lo:   lo,
						Hi:   hi,
						Want: int64(clampIntRange(int(v), int(lo), int(hi))),
					})
				}
			}
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetIndent("", "  ")
		if err := enc.Encode(hostMetricsClampOracleFixture{Version: 1, Cases: cases}); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(hostMetricsClampOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(hostMetricsClampOraclePath, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("generated %s: %d cases", hostMetricsClampOraclePath, len(cases))
	}

	raw, err := os.ReadFile(hostMetricsClampOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", hostMetricsClampOraclePath, err)
	}
	var fix hostMetricsClampOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", hostMetricsClampOraclePath, err)
	}
	n := len(hostMetricsClampAxes())
	if len(fix.Cases) != n*n*n {
		t.Fatalf("expected %d oracle cases, got %d", n*n*n, len(fix.Cases))
	}
	for i, tc := range fix.Cases {
		v, lo, hi, want := int(tc.V), int(tc.Lo), int(tc.Hi), int(tc.Want)
		if got := clampIntRange(v, lo, hi); got != want {
			t.Fatalf("case %d (%d,%d,%d): got %d want %d", i, v, lo, hi, got, want)
		}
		if got := origClampIntRange(v, lo, hi); got != want {
			t.Fatalf("orig case %d (%d,%d,%d): got %d want %d", i, v, lo, hi, got, want)
		}
	}
}

func TestHostMetricsClampParity(t *testing.T) {
	ax := hostMetricsClampAxes()
	for _, v := range ax {
		for _, lo := range ax {
			for _, hi := range ax {
				if got, want := clampIntRange(int(v), int(lo), int(hi)), origClampIntRange(int(v), int(lo), int(hi)); got != want {
					t.Fatalf("grid (%d,%d,%d): got %d want %d", v, lo, hi, got, want)
				}
			}
		}
	}
	rng := newParityPCG(0x106)
	for i := range 2500 {
		v := int(int64(rng.nextU64()))
		lo := int(int64(rng.nextU64()))
		hi := int(int64(rng.nextU64()))
		if i%3 == 0 {
			v = rng.nextIntN(200) - 100
			lo = rng.nextIntN(200) - 100
			hi = lo + rng.nextIntN(100)
		}
		if got, want := clampIntRange(v, lo, hi), origClampIntRange(v, lo, hi); got != want {
			t.Fatalf("generated[%d] (%d,%d,%d): got %d want %d", i, v, lo, hi, got, want)
		}
	}
}

func BenchmarkClampIntRangeOld(b *testing.B) {
	cases := [][3]int{{50, 0, 100}, {-10, 0, 100}, {150, 0, 100}}
	for i := 0; b.Loop(); i++ {
		tc := cases[i%len(cases)]
		parityBenchIntSink = origClampIntRange(tc[0], tc[1], tc[2])
	}
}

func BenchmarkClampIntRangeNew(b *testing.B) {
	cases := [][3]int{{50, 0, 100}, {-10, 0, 100}, {150, 0, 100}}
	for i := 0; b.Loop(); i++ {
		tc := cases[i%len(cases)]
		parityBenchIntSink = clampIntRange(tc[0], tc[1], tc[2])
	}
}
