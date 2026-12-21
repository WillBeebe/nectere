package model

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const namesOraclePath = "testdata/names_oracle.json"

type namesOracleFixture struct {
	Version int               `json:"version"`
	Cases   []namesOracleCase `json:"cases"`
}

type namesOracleCase struct {
	Label     string `json:"label"`
	Enum      string `json:"enum"`
	Requested string `json:"requested"`
	Want      string `json:"want"`
}

func origInferModelFamily(label, enum, requested string) string {
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	switch {
	case strings.Contains(joined, "anthropic") ||
		strings.Contains(joined, "claude") ||
		strings.Contains(joined, "opus") ||
		strings.Contains(joined, "sonnet") ||
		strings.Contains(joined, "haiku"):
		return "anthropic"
	case strings.Contains(joined, "gemini") ||
		strings.Contains(joined, "google") ||
		strings.Contains(joined, "flash") ||
		strings.Contains(joined, "pro-next") ||
		strings.Contains(joined, "pro next") ||
		strings.Contains(joined, "pro-max") ||
		strings.Contains(joined, "pro max") ||
		strings.Contains(joined, "pro-high") ||
		strings.Contains(joined, "pro high") ||
		strings.Contains(joined, "pro-orchestrator") ||
		strings.Contains(joined, "pro orchestrator"):
		return "google"
	case strings.Contains(joined, "openai") ||
		strings.Contains(joined, "gpt") ||
		strings.Contains(joined, "o1-") ||
		strings.Contains(joined, "o3-") ||
		strings.Contains(joined, "o4-") ||
		strings.Contains(joined, "codex"):
		return "openai"
	case strings.Contains(joined, "composer"):
		return "composer"
	default:
		return "other"
	}
}

func namesOracleInputs() [][3]string {
	return [][3]string{
		{"", "", ""},
		{"Claude Opus 4", "", ""},
		{"MODEL_ANTHROPIC", "CLAUDE", ""},
		{"sonnet-latest", "", ""},
		{"haiku", "", ""},
		{"Gemini Flash Next", "", ""},
		{"google", "pro-next", ""},
		{"Pro Next", "pro max", "pro-max"},
		{"pro high", "pro-high", ""},
		{"pro orchestrator", "pro-orchestrator", ""},
		{"OpenAI o3-mini", "", ""},
		{"gpt-5", "o1-preview", "o4-mini"},
		{"codex", "", ""},
		{"composer-1", "", ""},
		{"unknown-model", "", ""},
		// Precedence: anthropic > google > openai > composer.
		{"composer", "gpt-5", "claude"},
		{"composer", "gpt-5", "gemini"},
		// Cross-boundary space join ("pro" + " " + "next" -> "pro next").
		{"pro", "next", ""},
		// Control chars & invalid UTF-8 breaking or surrounding keywords.
		{"gp\nt", "\xffclaude\xfe", "other"},
		{"gpt", "\xff", "bad\xfe"},
		{"\xff\x80", "\x00", ""},
		// Over-long (>2048 bytes) with keyword at tail and across chunk boundary 2048.
		{strings.Repeat("a", 2100), "pro", "next"},
		{strings.Repeat("a", 2044) + "claude", "", ""},
		{strings.Repeat("a", 2045) + "opus", "", ""},
		{strings.Repeat("a", 2048) + "composer", "", "gemini"},
	}
}

func TestNamesModelFamily_AstraSolOpenAI(t *testing.T) {
	for _, tc := range []struct {
		label, enum, req, want string
	}{
		{"astra", "", "", "openai"},
		{"sol", "", "", "openai"},
		{"", "", "astra-medium", "openai"},
		{"", "", "sol-high", "openai"},
		{"GPT-6.3 Astra (Medium)", "", "", "openai"},
		{"GPT-6.2 Sol (High)", "", "", "openai"},
		{"resolve", "", "", "other"},
		{"console-worker", "", "", "other"},
		{"astral-body", "", "", "other"},
	} {
		if got := InferModelFamily(tc.label, tc.enum, tc.req); got != tc.want {
			t.Errorf("InferModelFamily(%q,%q,%q) = %q, want %q", tc.label, tc.enum, tc.req, got, tc.want)
		}
	}
}

func TestNamesModelFamilyOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := namesOracleFixture{Version: 1}
		for _, in := range namesOracleInputs() {
			fix.Cases = append(fix.Cases, namesOracleCase{
				Label: in[0], Enum: in[1], Requested: in[2],
				Want: InferModelFamily(in[0], in[1], in[2]),
			})
		}
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(namesOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(namesOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := os.ReadFile(namesOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", namesOraclePath, err)
	}
	var fix namesOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", namesOraclePath, err)
	}
	if len(fix.Cases) == 0 {
		t.Fatalf("empty oracle fixture %s", namesOraclePath)
	}
	for i, tc := range fix.Cases {
		if got := InferModelFamily(tc.Label, tc.Enum, tc.Requested); got != tc.Want {
			t.Errorf("case[%d] (%q,%q,%q): got %q, want %q", i, tc.Label, tc.Enum, tc.Requested, got, tc.Want)
		}
	}
}

func TestNamesModelFamilyParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x6e616d31, 0x6e616d32))
	tokens := []string{
		"", "claude", "anthropic", "opus", "sonnet", "haiku",
		"gemini", "google", "flash", "pro-next", "pro next", "pro-max", "pro max",
		"pro-high", "pro high", "pro-orchestrator", "pro orchestrator", "pro", "next",
		"openai", "gpt", "o1-", "o3-", "o4-", "codex", "composer", "unknown",
		"Claude", "GEMINI", "\xff", "x\xfe", "\n", "\t", strings.Repeat("z", 2050),
	}
	for _, in := range namesOracleInputs() {
		if got, want := InferModelFamily(in[0], in[1], in[2]), origInferModelFamily(in[0], in[1], in[2]); got != want {
			t.Fatalf("InferModelFamily(%q,%q,%q): got %q, orig %q", in[0], in[1], in[2], got, want)
		}
	}
	for i := 0; i < 2200; i++ {
		l := tokens[rng.IntN(len(tokens))]
		e := tokens[rng.IntN(len(tokens))]
		r := tokens[rng.IntN(len(tokens))]
		if i%7 == 0 {
			buf := make([]byte, rng.IntN(24)+1)
			for j := range buf {
				buf[j] = byte(rng.IntN(256))
			}
			l = string(buf)
		}
		if i%13 == 0 {
			l = strings.Repeat("x", 2040+rng.IntN(24)) + tokens[rng.IntN(len(tokens))]
		}
		if got, want := InferModelFamily(l, e, r), origInferModelFamily(l, e, r); got != want {
			t.Fatalf("InferModelFamily(%q,%q,%q): got %q, orig %q", l, e, r, got, want)
		}
	}
}

func BenchmarkInferModelFamily(b *testing.B) {
	cases := [][3]string{
		{"Gemini 2.5 Flash", "FLASH", "flash"},
		{"Claude Opus", "ANTHROPIC", ""},
		{"Codex", "openai", ""},
		{"custom", "", ""},
	}
	for i := 0; i < b.N; i++ {
		c := cases[i%len(cases)]
		_ = InferModelFamily(c[0], c[1], c[2])
	}
}

func BenchmarkOrigInferModelFamily(b *testing.B) {
	cases := [][3]string{
		{"Gemini 2.5 Flash", "FLASH", "flash"},
		{"Claude Opus", "ANTHROPIC", ""},
		{"Codex", "openai", ""},
		{"custom", "", ""},
	}
	for i := 0; i < b.N; i++ {
		c := cases[i%len(cases)]
		_ = origInferModelFamily(c[0], c[1], c[2])
	}
}

func TestModelFamilyInputWindows(t *testing.T) {
	const width = 64 << 10
	for _, tc := range []struct{ name, label, want string }{
		{"split-longest-marker", strings.Repeat("x", width-1) + "pro-orchestrator", "google"},
		{"earlier-higher-priority", "claude" + strings.Repeat("x", 2*width) + "composer", "anthropic"},
		{"later-higher-priority", "composer" + strings.Repeat("x", 2*width) + "gemini", "google"},
		{"invalid-separator", strings.Repeat("x", width-3) + "cla\x00ude", "other"},
	} {
		if got := InferModelFamily(tc.label, "", ""); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}
