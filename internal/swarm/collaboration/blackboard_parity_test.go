package collaboration

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const blackboardOraclePath = "testdata/blackboard_oracle.json"

type blackboardOracleFixture struct {
	Version int                    `json:"version"`
	Kind    []blackboardOracleCase `json:"kind"`
	Status  []blackboardOracleCase `json:"status"`
}

type blackboardOracleCase struct {
	Input string `json:"input"`
	Want  bool   `json:"want"`
}

func origIsValidBlackboardKind(kind string) bool {
	return slices.Contains(validBlackboardKinds, kind)
}

func origIsValidBlackboardStatus(status string) bool {
	return slices.Contains(validBlackboardStatuses, status)
}

func blackboardOracleInputs() []string {
	return []string{
		"",
		"finding", "contract", "hazard", "interface_reservation",
		"open", "confirmed", "superseded", "resolved",
		"FINDING", "Finding", " finding", "finding ", "open ", " OPEN",
		"unknown", "finding\x00", "finding\n",
		"\xff", "bad\xfeutf8", "\x80\x81",
		strings.Repeat("a", 2048),
		strings.Repeat("a", 2049),
		"finding" + strings.Repeat("x", 2050),
	}
}

func TestBlackboardDecisionOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		inputs := blackboardOracleInputs()
		fix := blackboardOracleFixture{Version: 1}
		for _, in := range inputs {
			fix.Kind = append(fix.Kind, blackboardOracleCase{Input: in, Want: IsValidBlackboardKind(in)})
			fix.Status = append(fix.Status, blackboardOracleCase{Input: in, Want: IsValidBlackboardStatus(in)})
		}
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(blackboardOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(blackboardOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := os.ReadFile(blackboardOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", blackboardOraclePath, err)
	}
	var fix blackboardOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", blackboardOraclePath, err)
	}
	if len(fix.Kind) == 0 || len(fix.Status) == 0 {
		t.Fatalf("empty oracle fixture %s", blackboardOraclePath)
	}
	for i, tc := range fix.Kind {
		if got := IsValidBlackboardKind(tc.Input); got != tc.Want {
			t.Errorf("kind[%d] %q: got %v, want %v", i, tc.Input, got, tc.Want)
		}
	}
	for i, tc := range fix.Status {
		if got := IsValidBlackboardStatus(tc.Input); got != tc.Want {
			t.Errorf("status[%d] %q: got %v, want %v", i, tc.Input, got, tc.Want)
		}
	}
}

func TestBlackboardDecisionParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x626c6b31, 0x626c6b32))
	inputs := append([]string(nil), blackboardOracleInputs()...)
	bases := []string{"finding", "contract", "hazard", "interface_reservation", "open", "confirmed", "superseded", "resolved", "other", ""}
	for i := 0; i < 2200; i++ {
		switch i % 5 {
		case 0:
			inputs = append(inputs, bases[rng.IntN(len(bases))])
		case 1:
			b := bases[rng.IntN(len(bases))]
			inputs = append(inputs, " "+b, b+" ", strings.ToUpper(b))
		case 2:
			buf := make([]byte, rng.IntN(32)+1)
			for j := range buf {
				buf[j] = byte(rng.IntN(256))
			}
			inputs = append(inputs, string(buf))
		case 3:
			inputs = append(inputs, strings.Repeat("k", 2040+rng.IntN(64)))
		default:
			inputs = append(inputs, bases[rng.IntN(len(bases))]+"\xff")
		}
	}
	for _, in := range inputs {
		if got, want := IsValidBlackboardKind(in), origIsValidBlackboardKind(in); got != want {
			t.Fatalf("IsValidBlackboardKind(%q): got %v, orig %v", in, got, want)
		}
		if got, want := IsValidBlackboardStatus(in), origIsValidBlackboardStatus(in); got != want {
			t.Fatalf("IsValidBlackboardStatus(%q): got %v, orig %v", in, got, want)
		}
	}
	// Shared slice agreement check.
	for _, k := range validBlackboardKinds {
		if !IsValidBlackboardKind(k) {
			t.Fatalf("validBlackboardKinds member %q rejected", k)
		}
	}
	for _, s := range validBlackboardStatuses {
		if !IsValidBlackboardStatus(s) {
			t.Fatalf("validBlackboardStatuses member %q rejected", s)
		}
	}
}

func BenchmarkIsValidBlackboardKind(b *testing.B) {
	inputs := []string{"finding", "interface_reservation", "unknown", ""}
	for i := 0; i < b.N; i++ {
		_ = IsValidBlackboardKind(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigIsValidBlackboardKind(b *testing.B) {
	inputs := []string{"finding", "interface_reservation", "unknown", ""}
	for i := 0; i < b.N; i++ {
		_ = origIsValidBlackboardKind(inputs[i%len(inputs)])
	}
}

func BenchmarkIsValidBlackboardStatus(b *testing.B) {
	inputs := []string{"open", "resolved", "unknown", ""}
	for i := 0; i < b.N; i++ {
		_ = IsValidBlackboardStatus(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigIsValidBlackboardStatus(b *testing.B) {
	inputs := []string{"open", "resolved", "unknown", ""}
	for i := 0; i < b.N; i++ {
		_ = origIsValidBlackboardStatus(inputs[i%len(inputs)])
	}
}
