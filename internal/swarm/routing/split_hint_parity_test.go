package routing

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

const splitHintOraclePath = "testdata/split_hint_oracle.json"

type splitHintOracleFixture struct {
	Version int                   `json:"version"`
	Cases   []splitHintOracleCase `json:"cases"`
}

type splitHintOracleCase struct {
	ChurnCount     int64 `json:"churn_count"`
	PriorSwitches  int64 `json:"prior_switches"`
	OwnedPathCount int64 `json:"owned_path_count"`
	RecentErrors   int64 `json:"recent_errors"`
	WantEmit       bool  `json:"want_emit"`
}

// origShouldEmitGraphSplitHint retains the pre-port Go implementation verbatim
// from policy.go:468-471 as a test-only second oracle.
func origShouldEmitGraphSplitHint(churnCount, priorSwitches, ownedPathCount, recentErrors int) bool {
	sustained := churnCount >= DefaultGraphSplitMinStillHardRuns || (priorSwitches >= 1 && churnCount >= 1)
	return sustained && ownedPathCount >= DefaultGraphSplitMinOwnedPaths && recentErrors >= DefaultGraphSplitMinRecentErrors
}

func splitHintBoundaryAxes() (churn, prior, owned, errs []int64) {
	return []int64{math.MinInt64, -1, 0, 1, 2, 3, 100, math.MaxInt64},
		[]int64{math.MinInt64, -1, 0, 1, 2, math.MaxInt64},
		[]int64{math.MinInt64, -1, 0, 3, 4, 5, math.MaxInt64},
		[]int64{math.MinInt64, -1, 0, 1, 2, 3, math.MaxInt64}
}

func fitsInt(v int64) bool {
	return v >= math.MinInt && v <= math.MaxInt
}

func encodeSplitHintOracleJSON(f splitHintOracleFixture) ([]byte, error) {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "{\n  \"version\": %d,\n  \"cases\": [\n", f.Version)
	for i, c := range f.Cases {
		b, err := json.Marshal(c)
		if err != nil {
			return nil, err
		}
		buf.WriteString("    ")
		buf.Write(b)
		if i+1 < len(f.Cases) {
			buf.WriteByte(',')
		}
		buf.WriteByte('\n')
	}
	buf.WriteString("  ]\n}\n")
	return buf.Bytes(), nil
}

func TestSplitHintOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		churnAx, priorAx, ownedAx, errAx := splitHintBoundaryAxes()
		cases := make([]splitHintOracleCase, 0, len(churnAx)*len(priorAx)*len(ownedAx)*len(errAx))
		for _, ch := range churnAx {
			for _, pr := range priorAx {
				for _, ow := range ownedAx {
					for _, er := range errAx {
						cases = append(cases, splitHintOracleCase{
							ChurnCount:     ch,
							PriorSwitches:  pr,
							OwnedPathCount: ow,
							RecentErrors:   er,
							WantEmit:       ShouldEmitGraphSplitHint(int(ch), int(pr), int(ow), int(er)),
						})
					}
				}
			}
		}
		raw, err := encodeSplitHintOracleJSON(splitHintOracleFixture{Version: 1, Cases: cases})
		if err != nil {
			t.Fatalf("encodeSplitHintOracleJSON: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(splitHintOraclePath), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(splitHintOraclePath, raw, 0o644); err != nil {
			t.Fatalf("write oracle: %v", err)
		}
		t.Logf("generated %s: %d cases (%d bytes)", splitHintOraclePath, len(cases), len(raw))
	}

	raw, err := os.ReadFile(splitHintOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", splitHintOraclePath, err)
	}
	var fix splitHintOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", splitHintOraclePath, err)
	}
	churnAx, priorAx, ownedAx, errAx := splitHintBoundaryAxes()
	wantCount := len(churnAx) * len(priorAx) * len(ownedAx) * len(errAx)
	if len(fix.Cases) != wantCount {
		t.Fatalf("expected %d oracle cases, got %d", wantCount, len(fix.Cases))
	}

	var trueCount, falseCount int
	for i, tc := range fix.Cases {
		if tc.WantEmit {
			trueCount++
		} else {
			falseCount++
		}
		if !fitsInt(tc.ChurnCount) || !fitsInt(tc.PriorSwitches) || !fitsInt(tc.OwnedPathCount) || !fitsInt(tc.RecentErrors) {
			continue
		}
		ch, pr, ow, er := int(tc.ChurnCount), int(tc.PriorSwitches), int(tc.OwnedPathCount), int(tc.RecentErrors)
		if got := ShouldEmitGraphSplitHint(ch, pr, ow, er); got != tc.WantEmit {
			t.Fatalf("case %d (%d,%d,%d,%d): got %v, want %v", i, ch, pr, ow, er, got, tc.WantEmit)
		}
		if got := origShouldEmitGraphSplitHint(ch, pr, ow, er); got != tc.WantEmit {
			t.Fatalf("case %d (%d,%d,%d,%d): orig got %v, want %v", i, ch, pr, ow, er, got, tc.WantEmit)
		}
	}
	if trueCount == 0 || falseCount == 0 {
		t.Fatalf("expected both true and false oracle cases, got true=%d false=%d", trueCount, falseCount)
	}
}

func TestSplitHintParityBoundariesAndGenerated(t *testing.T) {
	if DefaultGraphSplitMinStillHardRuns != 2 || DefaultGraphSplitMinOwnedPaths != 4 || DefaultGraphSplitMinRecentErrors != 2 {
		t.Fatalf("DefaultGraphSplitMin* constants changed (%d, %d, %d); update split_hint.fari and regenerate",
			DefaultGraphSplitMinStillHardRuns, DefaultGraphSplitMinOwnedPaths, DefaultGraphSplitMinRecentErrors)
	}

	check := func(label string, ch, pr, ow, er int) {
		t.Helper()
		emit, err := DecideGraphSplitHint(DecideGraphSplitHintInput{
			ChurnCount:     uint64(max(0, ch)),
			PriorSwitches:  uint64(max(0, pr)),
			OwnedPathCount: uint64(max(0, ow)),
			RecentErrors:   uint64(max(0, er)),
		})
		if err != nil {
			t.Fatalf("%s (%d,%d,%d,%d): DecideGraphSplitHint err: %v", label, ch, pr, ow, er, err)
		}
		if emit != "yes" && emit != "no" {
			t.Fatalf("%s (%d,%d,%d,%d): unexpected route value %q", label, ch, pr, ow, er, emit)
		}
		got := ShouldEmitGraphSplitHint(ch, pr, ow, er)
		want := origShouldEmitGraphSplitHint(ch, pr, ow, er)
		if got != want {
			t.Fatalf("%s (%d,%d,%d,%d): got %v, want %v", label, ch, pr, ow, er, got, want)
		}
	}

	// Exhaustive Cartesian product of boundary values (below, at, above each threshold, plus extremes).
	churnAx, priorAx, ownedAx, errAx := splitHintBoundaryAxes()
	for _, ch := range churnAx {
		for _, pr := range priorAx {
			for _, ow := range ownedAx {
				for _, er := range errAx {
					if fitsInt(ch) && fitsInt(pr) && fitsInt(ow) && fitsInt(er) {
						check("boundary", int(ch), int(pr), int(ow), int(er))
					}
				}
			}
		}
	}

	// 4,000 deterministic generated inputs biased toward boundaries, negatives, and extremes.
	rng := rand.New(rand.NewPCG(0x5b11_7417, 0x2026_1216))
	randVal := func() int {
		switch rng.IntN(6) {
		case 0:
			return rng.IntN(10) - 4 // [-4, 5] dense around every threshold
		case 1:
			return rng.IntN(20) // [0, 19]
		case 2:
			return -rng.IntN(1000) - 1
		case 3:
			return math.MinInt + rng.IntN(4)
		case 4:
			return math.MaxInt - rng.IntN(4)
		default:
			return rng.IntN(1_000_000) - 500_000
		}
	}
	for i := range 4000 {
		check(fmt.Sprintf("gen/%04d", i), randVal(), randVal(), randVal(), randVal())
	}

	// Direct Fari uint64 max boundary (above math.MaxInt).
	if emit, err := DecideGraphSplitHint(DecideGraphSplitHintInput{
		ChurnCount: math.MaxUint64, PriorSwitches: math.MaxUint64,
		OwnedPathCount: math.MaxUint64, RecentErrors: math.MaxUint64,
	}); err != nil || emit != "yes" {
		t.Fatalf("MaxUint64: got (%q, %v), want (\"yes\", nil)", emit, err)
	}
	if emit, err := DecideGraphSplitHint(DefaultDecideGraphSplitHintInput()); err != nil || emit != "no" {
		t.Fatalf("default input: got (%q, %v), want (\"no\", nil)", emit, err)
	}
}
