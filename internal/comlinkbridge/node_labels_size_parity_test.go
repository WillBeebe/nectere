package comlinkbridge

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
)

const nodeLabelsSizeOraclePath = "testdata/node_labels_size_oracle.json"

type nodeLabelsSizeOracleFixture struct {
	Version int                      `json:"version"`
	Cases   []nodeLabelsSizeOracleTC `json:"cases"`
}

type nodeLabelsSizeOracleTC struct {
	Cores int64  `json:"cores"`
	Want  string `json:"want"`
}

// origNodeSizeClass retains node_labels.go:271-282 verbatim.
func origNodeSizeClass(cores int) string {
	switch {
	case cores <= 0:
		return "unknown"
	case cores < 16:
		return "small"
	case cores < 48:
		return "medium"
	default:
		return "large"
	}
}

func nodeLabelsSizeBoundaryInputs() []int64 {
	return []int64{math.MinInt64, -100, -1, 0, 1, 15, 16, 17, 47, 48, 49, 64, 1024, math.MaxInt64}
}

func TestNodeLabelsSizeOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		inputs := nodeLabelsSizeBoundaryInputs()
		cases := make([]nodeLabelsSizeOracleTC, 0, len(inputs))
		for _, c := range inputs {
			cases = append(cases, nodeLabelsSizeOracleTC{
				Cores: c,
				Want:  nodeSizeClass(int(c)),
			})
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetIndent("", "  ")
		if err := enc.Encode(nodeLabelsSizeOracleFixture{Version: 1, Cases: cases}); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(nodeLabelsSizeOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(nodeLabelsSizeOraclePath, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("generated %s: %d cases", nodeLabelsSizeOraclePath, len(cases))
	}

	raw, err := os.ReadFile(nodeLabelsSizeOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", nodeLabelsSizeOraclePath, err)
	}
	var fix nodeLabelsSizeOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", nodeLabelsSizeOraclePath, err)
	}
	if len(fix.Cases) != len(nodeLabelsSizeBoundaryInputs()) {
		t.Fatalf("expected %d oracle cases, got %d", len(nodeLabelsSizeBoundaryInputs()), len(fix.Cases))
	}
	for i, tc := range fix.Cases {
		c := int(tc.Cores)
		if got := nodeSizeClass(c); got != tc.Want {
			t.Fatalf("case %d (%d): got %q want %q", i, c, got, tc.Want)
		}
		if got := origNodeSizeClass(c); got != tc.Want {
			t.Fatalf("orig case %d (%d): got %q want %q", i, c, got, tc.Want)
		}
	}
}

func TestNodeLabelsSizeParity(t *testing.T) {
	for c := -64; c <= 256; c++ {
		if got, want := nodeSizeClass(c), origNodeSizeClass(c); got != want {
			t.Fatalf("dense(%d): got %q want %q", c, got, want)
		}
	}
	for _, c := range nodeLabelsSizeBoundaryInputs() {
		if got, want := nodeSizeClass(int(c)), origNodeSizeClass(int(c)); got != want {
			t.Fatalf("boundary(%d): got %q want %q", c, got, want)
		}
	}
	rng := newParityPCG(0x105)
	for i := range 2500 {
		c := int(int64(rng.nextU64()))
		if i%2 == 0 {
			c = rng.nextIntN(200) - 50
		}
		if got, want := nodeSizeClass(c), origNodeSizeClass(c); got != want {
			t.Fatalf("generated[%d](%d): got %q want %q", i, c, got, want)
		}
	}
}

func BenchmarkNodeSizeClassOld(b *testing.B) {
	inputs := []int{0, 8, 32, 64, -1}
	for i := 0; b.Loop(); i++ {
		parityBenchStringSink = origNodeSizeClass(inputs[i%len(inputs)])
	}
}

func BenchmarkNodeSizeClassNew(b *testing.B) {
	inputs := []int{0, 8, 32, 64, -1}
	for i := 0; b.Loop(); i++ {
		parityBenchStringSink = nodeSizeClass(inputs[i%len(inputs)])
	}
}
