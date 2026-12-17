package comlinkbridge

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const inboundRunnerPromptsOraclePath = "testdata/inbound_runner_prompts_oracle.json"

type inboundRunnerPromptsOracleFixture struct {
	Version int                            `json:"version"`
	Cases   []inboundRunnerPromptsOracleTC `json:"cases"`
}

type inboundRunnerPromptsOracleTC struct {
	Bytes []byte `json:"bytes"`
	Want  bool   `json:"want"`
}

// origIsStructuralNoiseLine retains inbound_runner_prompts.go:308-320 verbatim.
func origIsStructuralNoiseLine(line string) bool {
	if line == "" {
		return true
	}
	if strings.HasPrefix(line, "```") || strings.HasPrefix(line, "~~~") {
		return true
	}
	switch line {
	case "{", "}", "[", "]", "},", "],", "---", "===", "***":
		return true
	}
	return false
}

func inboundRunnerPromptsBoundaryInputs() []string {
	return []string{
		"",
		" ",
		"\t",
		"```",
		"```json",
		"``",
		"~~~",
		"~~~yaml",
		"~~",
		"{", "}", "[", "]", "},", "],", "---", "===", "***",
		"{ ",
		" {",
		"----",
		"====",
		"****",
		"```" + strings.Repeat("a", 3000),
		"~~~" + strings.Repeat("\xff", 2500),
		"normal line",
		"\x00",
		"\xff",
		strings.Repeat("x", 3000),
	}
}

func TestInboundRunnerPromptsOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		inputs := inboundRunnerPromptsBoundaryInputs()
		cases := make([]inboundRunnerPromptsOracleTC, 0, len(inputs))
		for _, l := range inputs {
			cases = append(cases, inboundRunnerPromptsOracleTC{
				Bytes: []byte(l),
				Want:  isStructuralNoiseLine(l),
			})
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetIndent("", "  ")
		if err := enc.Encode(inboundRunnerPromptsOracleFixture{Version: 1, Cases: cases}); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(inboundRunnerPromptsOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(inboundRunnerPromptsOraclePath, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("generated %s: %d cases", inboundRunnerPromptsOraclePath, len(cases))
	}

	raw, err := os.ReadFile(inboundRunnerPromptsOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", inboundRunnerPromptsOraclePath, err)
	}
	var fix inboundRunnerPromptsOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", inboundRunnerPromptsOraclePath, err)
	}
	if len(fix.Cases) != len(inboundRunnerPromptsBoundaryInputs()) {
		t.Fatalf("expected %d oracle cases, got %d", len(inboundRunnerPromptsBoundaryInputs()), len(fix.Cases))
	}
	for i, tc := range fix.Cases {
		line := string(tc.Bytes)
		if got := isStructuralNoiseLine(line); got != tc.Want {
			t.Fatalf("case %d (%q): got %v want %v", i, line, got, tc.Want)
		}
		if got := origIsStructuralNoiseLine(line); got != tc.Want {
			t.Fatalf("orig case %d (%q): got %v want %v", i, line, got, tc.Want)
		}
	}
}

func TestInboundRunnerPromptsParity(t *testing.T) {
	corpus := []string{"```", "```json", "~~~", "~~~yaml", "{", "}", "[", "]", "},", "],", "---", "===", "***"}
	for _, line := range inboundRunnerPromptsBoundaryInputs() {
		if got, want := isStructuralNoiseLine(line), origIsStructuralNoiseLine(line); got != want {
			t.Fatalf("boundary mismatch %q: got %v want %v", line, got, want)
		}
	}
	rng := newParityPCG(0x204)
	for i := range 2500 {
		line := string(rng.genBytes(64, corpus))
		if got, want := isStructuralNoiseLine(line), origIsStructuralNoiseLine(line); got != want {
			t.Fatalf("generated[%d] mismatch %q: got %v want %v", i, line, got, want)
		}
	}
}

func BenchmarkIsStructuralNoiseLineOld(b *testing.B) {
	inputs := []string{"```json", "{", "normal status output", "", "---"}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = origIsStructuralNoiseLine(inputs[i%len(inputs)])
	}
}

func BenchmarkIsStructuralNoiseLineNew(b *testing.B) {
	inputs := []string{"```json", "{", "normal status output", "", "---"}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = isStructuralNoiseLine(inputs[i%len(inputs)])
	}
}
