package routing

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	outcomesOraclePath     = "testdata/outcomes_oracle.json"
	oracleMaxFariTextBytes = 2048
)

type outcomesOracleFixture struct {
	Version int                  `json:"version"`
	Cases   []outcomesOracleCase `json:"cases"`
}

type outcomesOracleCase struct {
	Outcome string `json:"outcome"`
	Want    bool   `json:"want"`
}

// origIsNonWorkTerminalOutcome retains the pre-port Go implementation verbatim
// from outcomes.go:199-201 as a test-only second oracle.
func origIsNonWorkTerminalOutcome(outcome string) bool {
	return outcome != "accept" && outcome != "reject" && outcome != "incomplete"
}

func nonWorkTerminalBoundaryInputs() []string {
	return []string{
		"",
		" ",
		"\t",
		"\u00a0",
		"accept",
		"reject",
		"incomplete",
		" accept",
		"accept ",
		"ACCEPT",
		"Reject",
		"INCOMPLETE",
		"skip",
		"supersede",
		"cancel",
		"unknown",
		"accept\x00",
		"accept\n",
		"reject\xff",
		"\x80\xff\xfe",
		strings.Repeat("a", oracleMaxFariTextBytes),
		strings.Repeat("a", oracleMaxFariTextBytes+1),
		"accept" + strings.Repeat(" ", oracleMaxFariTextBytes),
		strings.Repeat(" ", oracleMaxFariTextBytes) + "accept",
	}
}

func encodeOutcomesOracleJSON(f outcomesOracleFixture) ([]byte, error) {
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

func randomAdversarialString(rng *rand.Rand, candidates []string) string {
	switch rng.IntN(7) {
	case 0:
		return ""
	case 1:
		return candidates[rng.IntN(len(candidates))]
	case 2:
		base := candidates[rng.IntN(len(candidates))]
		ws := []string{"", " ", "  ", "\t", "\n", "\u00a0", "\u2003"}
		return ws[rng.IntN(len(ws))] + base + ws[rng.IntN(len(ws))]
	case 3:
		base := candidates[rng.IntN(len(candidates))]
		switch rng.IntN(3) {
		case 0:
			return strings.ToUpper(base)
		case 1:
			return strings.ToLower(base)
		default:
			if len(base) > 0 {
				return strings.ToUpper(base[:1]) + base[1:]
			}
			return base
		}
	case 4:
		// Invalid UTF-8 or non-printable ASCII appended or standalone.
		bad := [][]byte{
			{0x00},
			{0x1f},
			{0x7f},
			{0x80},
			{0xff},
			{0xfe, 0xff},
			append([]byte(candidates[rng.IntN(len(candidates))]), 0xff),
			append([]byte(candidates[rng.IntN(len(candidates))]), 0x00),
		}
		return string(bad[rng.IntN(len(bad))])
	case 5:
		// Boundary and over-long strings around oracleMaxFariTextBytes (2,048).
		n := oracleMaxFariTextBytes - 2 + rng.IntN(16)
		if rng.IntN(4) == 0 {
			n += 1024
		}
		pad := candidates[rng.IntN(len(candidates))]
		if pad == "" {
			pad = "x"
		}
		if rng.IntN(2) == 0 {
			return strings.Repeat(" ", n) + pad
		}
		return pad + strings.Repeat("a", n)
	default:
		n := rng.IntN(24) + 1
		b := make([]byte, n)
		for i := range b {
			if rng.IntN(8) == 0 {
				b[i] = byte(rng.IntN(256))
			} else {
				b[i] = byte(0x20 + rng.IntN(0x7e-0x20+1))
			}
		}
		return string(b)
	}
}

func TestOutcomesOracle(t *testing.T) {
	inputs := nonWorkTerminalBoundaryInputs()
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		cases := make([]outcomesOracleCase, 0, len(inputs))
		for _, out := range inputs {
			cases = append(cases, outcomesOracleCase{
				Outcome: out,
				Want:    IsNonWorkTerminalOutcome(out),
			})
		}
		raw, err := encodeOutcomesOracleJSON(outcomesOracleFixture{Version: 1, Cases: cases})
		if err != nil {
			t.Fatalf("encodeOutcomesOracleJSON: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(outcomesOraclePath), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(outcomesOraclePath, raw, 0o644); err != nil {
			t.Fatalf("write oracle: %v", err)
		}
		t.Logf("generated %s: %d cases (%d bytes)", outcomesOraclePath, len(cases), len(raw))
	}

	raw, err := os.ReadFile(outcomesOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", outcomesOraclePath, err)
	}
	var fix outcomesOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", outcomesOraclePath, err)
	}
	if len(fix.Cases) != len(inputs) {
		t.Fatalf("expected %d oracle cases, got %d", len(inputs), len(fix.Cases))
	}

	var trueCount, falseCount int
	for i, tc := range fix.Cases {
		if tc.Want {
			trueCount++
		} else {
			falseCount++
		}
		if got := IsNonWorkTerminalOutcome(tc.Outcome); got != tc.Want {
			t.Fatalf("case %d (%q): got %t, want %t", i, tc.Outcome, got, tc.Want)
		}
		if got := origIsNonWorkTerminalOutcome(tc.Outcome); got != tc.Want {
			t.Fatalf("case %d (%q): orig got %t, want %t", i, tc.Outcome, got, tc.Want)
		}
	}
	if trueCount == 0 || falseCount == 0 {
		t.Fatalf("expected both true and false oracle cases, got true=%d false=%d", trueCount, falseCount)
	}
}

func TestIsNonWorkTerminalOutcomeParityAndConstants(t *testing.T) {
	if maxFariTextBytes != oracleMaxFariTextBytes {
		t.Fatalf("maxFariTextBytes=%d != oracleMaxFariTextBytes=%d", maxFariTextBytes, oracleMaxFariTextBytes)
	}
	if _, err := DecideNonWorkTerminal(DecideNonWorkTerminalInput{Outcome: strings.Repeat("a", maxFariTextBytes+1)}); err == nil {
		t.Fatal("expected DecideNonWorkTerminal to reject > maxFariTextBytes input")
	}
	// Shared Go trial constants referenced by callers remain aligned with Fari decision table.
	for _, work := range []string{"accept", "reject", "incomplete"} {
		if IsNonWorkTerminalOutcome(work) {
			t.Fatalf("IsNonWorkTerminalOutcome(%q) = true, want false", work)
		}
	}
	for _, nonWork := range []string{"skip", "supersede", "cancel", StatusSkipped, StatusSuperseded, StatusCancelled} {
		if !IsNonWorkTerminalOutcome(nonWork) {
			t.Fatalf("IsNonWorkTerminalOutcome(%q) = false, want true", nonWork)
		}
	}

	for _, out := range nonWorkTerminalBoundaryInputs() {
		if got, want := IsNonWorkTerminalOutcome(out), origIsNonWorkTerminalOutcome(out); got != want {
			t.Fatalf("boundary(%q): got %t, want %t", out, got, want)
		}
	}

	rng := rand.New(rand.NewPCG(0x0a7c_03e5, 0x2026_1216))
	cands := []string{"", "accept", "reject", "incomplete", "skip", "supersede", "cancel", "other"}
	for i := range 2500 {
		s := randomAdversarialString(rng, cands)
		if got, want := IsNonWorkTerminalOutcome(s), origIsNonWorkTerminalOutcome(s); got != want {
			t.Fatalf("gen/%04d (%q): got %t, want %t", i, s, got, want)
		}
	}
}

var benchBoolSink bool

func BenchmarkIsNonWorkTerminalOutcome(b *testing.B) {
	inputs := []string{"accept", "reject", "incomplete", "skip", "cancel", "unknown"}
	b.Run("old", func(b *testing.B) {
		var acc bool
		for i := range b.N {
			acc = origIsNonWorkTerminalOutcome(inputs[i%len(inputs)])
		}
		benchBoolSink = acc
	})
	b.Run("new", func(b *testing.B) {
		var acc bool
		for i := range b.N {
			acc = IsNonWorkTerminalOutcome(inputs[i%len(inputs)])
		}
		benchBoolSink = acc
	})
}
