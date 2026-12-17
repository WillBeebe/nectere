package claude

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const claudeOraclePath = "testdata/claude_oracle.json"

type claudeOracleFixture struct {
	Version int                `json:"version"`
	Cases   []claudeOracleCase `json:"cases"`
}

type claudeOracleCase struct {
	Policy     string `json:"policy"`
	WantStrict bool   `json:"want_strict"`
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

func claudeBoundaryPolicies() []string {
	return []string{
		"", "   ", "strict", "STRICT", "  Plan ", "read-only", "readonly",
		"READONLY", "permissive", "ask", "default",
		strings.Repeat("a", 2048),
		strings.Repeat("a", 2100),
		"strict\x00",
		"bad\xffutf8",
	}
}

func TestClaudeOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		policies := claudeBoundaryPolicies()
		cases := make([]claudeOracleCase, 0, len(policies))
		for _, p := range policies {
			cases = append(cases, claudeOracleCase{
				Policy:     p,
				WantStrict: isStrictPolicy(p),
			})
		}
		raw, err := json.MarshalIndent(claudeOracleFixture{Version: 1, Cases: cases}, "", "  ")
		if err != nil {
			t.Fatalf("marshal oracle: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(claudeOraclePath), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(claudeOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatalf("write oracle: %v", err)
		}
	}

	raw, err := os.ReadFile(claudeOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", claudeOraclePath, err)
	}
	var fix claudeOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal oracle: %v", err)
	}
	if len(fix.Cases) == 0 {
		t.Fatal("empty oracle fixture")
	}
	for i, tc := range fix.Cases {
		if got := isStrictPolicy(tc.Policy); got != tc.WantStrict {
			t.Fatalf("case %d (%q): got %v, want %v", i, tc.Policy, got, tc.WantStrict)
		}
		if got := origIsStrictPolicy(tc.Policy); got != tc.WantStrict {
			t.Fatalf("case %d orig (%q): got %v, want %v", i, tc.Policy, got, tc.WantStrict)
		}
	}
}

func TestClaudeParityGenerated(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x60d3_0005, 0x2026_1216))
	words := []string{"strict", "plan", "read-only", "readonly", "STRICT", "Plan", "ask", "auto", "open", ""}
	for i := range 2500 {
		var p string
		switch rng.IntN(4) {
		case 0:
			p = " " + words[rng.IntN(len(words))] + "\t"
		case 1:
			p = strings.Repeat("x", 2050+rng.IntN(100))
		case 2:
			p = fmt.Sprintf("%s-%d", words[rng.IntN(len(words))], i)
		default:
			b := make([]byte, rng.IntN(32))
			for j := range b {
				b[j] = byte(rng.IntN(256))
			}
			p = string(b)
		}
		if got, want := isStrictPolicy(p), origIsStrictPolicy(p); got != want {
			t.Fatalf("gen/%d (%q): got %v, want %v", i, p, got, want)
		}
	}
}

func BenchmarkClaudeIsStrictPolicyOld(b *testing.B) {
	for b.Loop() {
		_ = origIsStrictPolicy("read-only")
	}
}

func BenchmarkClaudeIsStrictPolicyNew(b *testing.B) {
	for b.Loop() {
		_ = isStrictPolicy("read-only")
	}
}
