package opencode

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faricore/limits"
)

const openCodeOraclePath = "testdata/opencode_oracle.json"

type openCodeOracleFixture struct {
	Version int                  `json:"version"`
	Cases   []openCodeOracleCase `json:"cases"`
}

type openCodeOracleCase struct {
	Kind string `json:"kind"`
	Arg  string `json:"arg"`
	Want bool   `json:"want"`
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

// origIsAskPolicy retains the pre-port Go implementation verbatim.
func origIsAskPolicy(policy string) bool {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "ask", "on-request", "untrusted", "manual":
		return true
	default:
		return false
	}
}

// origIsDeferredCLISessionID retains the pre-port Go implementation verbatim.
func origIsDeferredCLISessionID(id string) bool {
	return strings.HasPrefix(id, "oc-local-") || strings.HasPrefix(id, "oc-fork-")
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
		strings.Contains(low, "statuscode 429") ||
		strings.Contains(low, "statuscode: 429") ||
		strings.Contains(low, "code 429") ||
		strings.Contains(low, "code: 429") ||
		strings.Contains(low, "(429)") ||
		low == "429"
}

func TestOpenCodeOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		var cases []openCodeOracleCase
		for _, p := range []string{"", "strict", "STRICT", "plan", "read-only", "readonly", "ask", strings.Repeat("a", 2100), "bad\xffutf8"} {
			cases = append(cases, openCodeOracleCase{Kind: "strict_policy", Arg: p, Want: isStrictPolicy(p)})
		}
		for _, p := range []string{"", "ask", "ASK", "on-request", "untrusted", "manual", "strict", strings.Repeat("a", 2100), "bad\xffutf8"} {
			cases = append(cases, openCodeOracleCase{Kind: "ask_policy", Arg: p, Want: isAskPolicy(p)})
		}
		for _, id := range []string{"", "oc-local-1", "oc-fork-abc", " oc-local-1", "OC-LOCAL-1", "oc-1", "oc-local-" + strings.Repeat("x", 2100), "bad\xffutf8"} {
			cases = append(cases, openCodeOracleCase{Kind: "deferred_session", Arg: id, Want: isDeferredCLISessionID(id)})
		}
		for _, msg := range []string{
			"", "   ", "429", " 429 ", "error (429)", "HTTP 429", "Status: 429", "statusCode: 429",
			"code: 429", "rate limit", "rate_limit", "too many requests", "RESOURCE_EXHAUSTED",
			"quota exceeded", "ok", strings.Repeat("x", 2100) + "code: 429", "bad\xffutf8\x00(429)",
		} {
			cases = append(cases, openCodeOracleCase{Kind: "rate_limit", Arg: msg, Want: isRateLimitText(msg)})
		}
		raw, err := json.MarshalIndent(openCodeOracleFixture{Version: 1, Cases: cases}, "", "  ")
		if err != nil {
			t.Fatalf("marshal oracle: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(openCodeOraclePath), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(openCodeOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatalf("write oracle: %v", err)
		}
	}

	raw, err := os.ReadFile(openCodeOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", openCodeOraclePath, err)
	}
	var fix openCodeOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal oracle: %v", err)
	}
	if len(fix.Cases) == 0 {
		t.Fatal("empty oracle fixture")
	}
	for i, tc := range fix.Cases {
		switch tc.Kind {
		case "strict_policy":
			if got := isStrictPolicy(tc.Arg); got != tc.Want {
				t.Fatalf("case %d strict_policy(%q): got %v, want %v", i, tc.Arg, got, tc.Want)
			}
			if got := origIsStrictPolicy(tc.Arg); got != tc.Want {
				t.Fatalf("case %d orig strict_policy(%q): got %v, want %v", i, tc.Arg, got, tc.Want)
			}
		case "ask_policy":
			if got := isAskPolicy(tc.Arg); got != tc.Want {
				t.Fatalf("case %d ask_policy(%q): got %v, want %v", i, tc.Arg, got, tc.Want)
			}
			if got := origIsAskPolicy(tc.Arg); got != tc.Want {
				t.Fatalf("case %d orig ask_policy(%q): got %v, want %v", i, tc.Arg, got, tc.Want)
			}
		case "deferred_session":
			if got := isDeferredCLISessionID(tc.Arg); got != tc.Want {
				t.Fatalf("case %d deferred_session(%q): got %v, want %v", i, tc.Arg, got, tc.Want)
			}
			if got := origIsDeferredCLISessionID(tc.Arg); got != tc.Want {
				t.Fatalf("case %d orig deferred_session(%q): got %v, want %v", i, tc.Arg, got, tc.Want)
			}
		case "rate_limit":
			if got := isRateLimitText(tc.Arg); got != tc.Want {
				t.Fatalf("case %d rate_limit(%q): got %v, want %v", i, tc.Arg, got, tc.Want)
			}
			if got := origIsRateLimitText(tc.Arg); got != tc.Want {
				t.Fatalf("case %d orig rate_limit(%q): got %v, want %v", i, tc.Arg, got, tc.Want)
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

func TestOpenCodeParityGenerated(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x60d3_0008, 0x2026_1216))
	policies := []string{"strict", "plan", "read-only", "readonly", "ask", "on-request", "untrusted", "manual", "open", ""}
	ids := []string{"oc-local-1", "oc-fork-2", "oc-main", " oc-local-1", ""}
	msgs := []string{"429", "(429)", "rate limit", "rate_limit", "too many requests", "resource_exhausted", "quota exceeded", "http 429", "status 429", "status: 429", "statuscode 429", "statuscode: 429", "code 429", "code: 429", "ok", ""}
	for i := range 2500 {
		p := policies[rng.IntN(len(policies))]
		if rng.IntN(5) == 0 {
			p = strings.Repeat("p", 2060)
		}
		if got, want := isStrictPolicy(p), origIsStrictPolicy(p); got != want {
			t.Fatalf("gen/%d strict(%q): got %v, want %v", i, p, got, want)
		}
		if got, want := isAskPolicy(p), origIsAskPolicy(p); got != want {
			t.Fatalf("gen/%d ask(%q): got %v, want %v", i, p, got, want)
		}
		id := ids[rng.IntN(len(ids))]
		if rng.IntN(5) == 0 {
			id = id + strings.Repeat("x", 2060)
		}
		if got, want := isDeferredCLISessionID(id), origIsDeferredCLISessionID(id); got != want {
			t.Fatalf("gen/%d deferred(%q): got %v, want %v", i, id, got, want)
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

func BenchmarkOpenCodeIsStrictPolicyOld(b *testing.B) {
	for b.Loop() {
		_ = origIsStrictPolicy("read-only")
	}
}

func BenchmarkOpenCodeIsStrictPolicyNew(b *testing.B) {
	for b.Loop() {
		_ = isStrictPolicy("read-only")
	}
}

func BenchmarkOpenCodeIsAskPolicyOld(b *testing.B) {
	for b.Loop() {
		_ = origIsAskPolicy("on-request")
	}
}

func BenchmarkOpenCodeIsAskPolicyNew(b *testing.B) {
	for b.Loop() {
		_ = isAskPolicy("on-request")
	}
}

func BenchmarkOpenCodeIsDeferredCLISessionIDOld(b *testing.B) {
	for b.Loop() {
		_ = origIsDeferredCLISessionID("oc-local-12345")
	}
}

func BenchmarkOpenCodeIsDeferredCLISessionIDNew(b *testing.B) {
	for b.Loop() {
		_ = isDeferredCLISessionID("oc-local-12345")
	}
}

func BenchmarkOpenCodeIsRateLimitTextOld(b *testing.B) {
	for b.Loop() {
		_ = origIsRateLimitText("rpc error: statusCode: 429 too many requests")
	}
}

func BenchmarkOpenCodeIsRateLimitTextNew(b *testing.B) {
	for b.Loop() {
		_ = isRateLimitText("rpc error: statusCode: 429 too many requests")
	}
}
