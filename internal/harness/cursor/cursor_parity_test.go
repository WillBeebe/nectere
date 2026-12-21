package cursor

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faricore/limits"
)

const cursorOraclePath = "testdata/cursor_oracle.json"

type cursorOracleFixture struct {
	Version int                `json:"version"`
	Cases   []cursorOracleCase `json:"cases"`
}

type cursorOracleCase struct {
	Kind        string `json:"kind"`
	Arg1        string `json:"arg1"`
	Arg2        string `json:"arg2,omitempty"`
	WantAllowed bool   `json:"want_allowed"`
}

// origIsStrictPolicy retains the pre-port Go implementation verbatim.
func origIsStrictPolicy(policy string) bool {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "strict", "plan", "read-only", "readonly":
		return true
	default:
		return false
	}
}

// origSupportsCursorReasoningEffort retains the pre-port Go implementation verbatim.
func origSupportsCursorReasoningEffort(modelID, effort string) bool {
	if !strings.EqualFold(strings.TrimSpace(modelID), "grok-4.7") {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(effort)) {
	case "medium", "max":
		return true
	default:
		return false
	}
}

// origIsRateLimitText retains the pre-port Go implementation verbatim.
func origIsRateLimitText(msg string) bool {
	low := strings.ToLower(strings.TrimSpace(msg))
	if low == "" {
		return false
	}
	return strings.Contains(low, "rate limit") ||
		strings.Contains(low, "rate_limit") ||
		strings.Contains(low, "too many requests") ||
		strings.Contains(low, "resource_exhausted") ||
		strings.Contains(low, "quota exceeded") ||
		strings.Contains(low, "http 429") ||
		strings.Contains(low, "status 429") ||
		strings.Contains(low, "status: 429") ||
		low == "429"
}

func TestCursorOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		var cases []cursorOracleCase
		for _, p := range []string{"", "strict", "STRICT", "plan", "read-only", "readonly", "ask", strings.Repeat("a", 2100), "bad\xffutf8"} {
			cases = append(cases, cursorOracleCase{Kind: "strict_policy", Arg1: p, WantAllowed: isStrictPolicy(p)})
		}
		for _, m := range []string{"", "grok-4.7", " GROK-4.7 ", "gpt-5", strings.Repeat("g", 2100)} {
			for _, e := range []string{"", "low", "medium", "MAX", "high", strings.Repeat("m", 2100)} {
				cases = append(cases, cursorOracleCase{Kind: "reasoning_effort", Arg1: m, Arg2: e, WantAllowed: supportsCursorReasoningEffort(m, e)})
			}
		}
		for _, msg := range []string{
			"", "   ", "429", " 429 ", "error 429", "HTTP 429", "Status: 429", "status 429",
			"rate limit exceeded", "rate_limit", "too many requests", "RESOURCE_EXHAUSTED",
			"quota exceeded", "ok", strings.Repeat("x", 2100) + "rate limit", "bad\xffutf8\x00too many requests",
		} {
			cases = append(cases, cursorOracleCase{Kind: "rate_limit", Arg1: msg, WantAllowed: isRateLimitText(msg)})
		}
		raw, err := json.MarshalIndent(cursorOracleFixture{Version: 1, Cases: cases}, "", "  ")
		if err != nil {
			t.Fatalf("marshal oracle: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(cursorOraclePath), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(cursorOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatalf("write oracle: %v", err)
		}
	}

	raw, err := os.ReadFile(cursorOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", cursorOraclePath, err)
	}
	var fix cursorOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal oracle: %v", err)
	}
	if len(fix.Cases) == 0 {
		t.Fatal("empty oracle fixture")
	}
	for i, tc := range fix.Cases {
		switch tc.Kind {
		case "strict_policy":
			if got := isStrictPolicy(tc.Arg1); got != tc.WantAllowed {
				t.Fatalf("case %d strict_policy(%q): got %v, want %v", i, tc.Arg1, got, tc.WantAllowed)
			}
			if got := origIsStrictPolicy(tc.Arg1); got != tc.WantAllowed {
				t.Fatalf("case %d orig strict_policy(%q): got %v, want %v", i, tc.Arg1, got, tc.WantAllowed)
			}
		case "reasoning_effort":
			if got := supportsCursorReasoningEffort(tc.Arg1, tc.Arg2); got != tc.WantAllowed {
				t.Fatalf("case %d reasoning_effort(%q,%q): got %v, want %v", i, tc.Arg1, tc.Arg2, got, tc.WantAllowed)
			}
			if got := origSupportsCursorReasoningEffort(tc.Arg1, tc.Arg2); got != tc.WantAllowed {
				t.Fatalf("case %d orig reasoning_effort(%q,%q): got %v, want %v", i, tc.Arg1, tc.Arg2, got, tc.WantAllowed)
			}
		case "rate_limit":
			if got := isRateLimitText(tc.Arg1); got != tc.WantAllowed {
				t.Fatalf("case %d rate_limit(%q): got %v, want %v", i, tc.Arg1, got, tc.WantAllowed)
			}
			if got := origIsRateLimitText(tc.Arg1); got != tc.WantAllowed {
				t.Fatalf("case %d orig rate_limit(%q): got %v, want %v", i, tc.Arg1, got, tc.WantAllowed)
			}
		default:
			t.Fatalf("unknown oracle kind %q", tc.Kind)
		}
	}
}

func TestRateLimitWindowParity(t *testing.T) {
	n := limits.V1.InputTextBytes
	for i, message := range []string{
		strings.Repeat("x", n-5) + "TOO MANY REQUESTS",
		strings.Repeat("x", n-5) + "rate\x00limit",
		strings.Repeat("x", n) + "429",
		strings.Repeat(" ", n) + "429",
	} {
		if got, want := isRateLimitText(message), origIsRateLimitText(message); got != want {
			t.Errorf("window case %d: got %v, want %v", i, got, want)
		}
	}
}

func TestCursorParityGenerated(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x60d3_0007, 0x2026_1216))
	policies := []string{"strict", "plan", "read-only", "readonly", "ask", "open", ""}
	models := []string{"grok-4.7", "GROK-4.7", "gpt-5", "claude", ""}
	efforts := []string{"low", "medium", "max", "MAX", "high", ""}
	msgs := []string{"429", "rate limit", "rate_limit", "too many requests", "resource_exhausted", "quota exceeded", "http 429", "status 429", "status: 429", "ok", ""}
	for i := range 2500 {
		p := policies[rng.IntN(len(policies))]
		if rng.IntN(5) == 0 {
			p = strings.Repeat("p", 2060)
		}
		if got, want := isStrictPolicy(p), origIsStrictPolicy(p); got != want {
			t.Fatalf("gen/%d strict(%q): got %v, want %v", i, p, got, want)
		}
		m := models[rng.IntN(len(models))]
		e := efforts[rng.IntN(len(efforts))]
		if got, want := supportsCursorReasoningEffort(m, e), origSupportsCursorReasoningEffort(m, e); got != want {
			t.Fatalf("gen/%d effort(%q,%q): got %v, want %v", i, m, e, got, want)
		}
		msg := msgs[rng.IntN(len(msgs))]
		if rng.IntN(4) == 0 {
			msg = strings.Repeat("x", 2060) + msg
		} else if rng.IntN(4) == 1 {
			b := make([]byte, rng.IntN(32))
			for j := range b {
				b[j] = byte(rng.IntN(256))
			}
			msg = string(b)
		}
		if got, want := isRateLimitText(msg), origIsRateLimitText(msg); got != want {
			t.Fatalf("gen/%d rate_limit(%q): got %v, want %v", i, msg, got, want)
		}
	}
}

func BenchmarkCursorIsStrictPolicyOld(b *testing.B) {
	for b.Loop() {
		_ = origIsStrictPolicy("read-only")
	}
}

func BenchmarkCursorIsStrictPolicyNew(b *testing.B) {
	for b.Loop() {
		_ = isStrictPolicy("read-only")
	}
}

func BenchmarkSupportsCursorReasoningEffortOld(b *testing.B) {
	for b.Loop() {
		_ = origSupportsCursorReasoningEffort("grok-4.7", "max")
	}
}

func BenchmarkSupportsCursorReasoningEffortNew(b *testing.B) {
	for b.Loop() {
		_ = supportsCursorReasoningEffort("grok-4.7", "max")
	}
}

func BenchmarkCursorIsRateLimitTextOld(b *testing.B) {
	for b.Loop() {
		_ = origIsRateLimitText("rpc error: status: 429 too many requests")
	}
}

func BenchmarkCursorIsRateLimitTextNew(b *testing.B) {
	for b.Loop() {
		_ = isRateLimitText("rpc error: status: 429 too many requests")
	}
}
