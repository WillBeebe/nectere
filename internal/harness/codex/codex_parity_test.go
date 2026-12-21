package codex

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faricore/limits"
)

const codexOraclePath = "testdata/codex_oracle.json"

type codexOracleFixture struct {
	Version int               `json:"version"`
	Cases   []codexOracleCase `json:"cases"`
}

type codexOracleCase struct {
	Method string `json:"method"`
	Allow  bool   `json:"allow"`
	Scope  string `json:"scope"`
	Want   string `json:"want"`
}

// origApprovalDecisionForMethod retains the pre-port Go implementation verbatim.
func origApprovalDecisionForMethod(method string, allow bool, scope string) string {
	isLegacy := method == "execCommandApproval" || method == "applyPatchApproval"
	session := strings.Contains(strings.ToUpper(scope), "SESSION") || strings.Contains(strings.ToUpper(scope), "ALWAYS")
	if isLegacy {
		if !allow {
			return "denied"
		}
		if session {
			return "approved_for_session"
		}
		return "approved"
	}
	if !allow {
		return "decline"
	}
	if session {
		return "acceptForSession"
	}
	return "accept"
}

func TestCodexOracle(t *testing.T) {
	methods := []string{"", "execCommandApproval", "applyPatchApproval", "item/commandExecution/requestApproval", strings.Repeat("a", 2100), "exec\x00"}
	scopes := []string{"", "once", "session", "SESSION", "always_allow", "turn", strings.Repeat("x", 2100) + "SESSION", "bad\xffutf8\x00always"}

	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		cases := make([]codexOracleCase, 0, len(methods)*2*len(scopes))
		for _, m := range methods {
			for _, allow := range []bool{false, true} {
				for _, sc := range scopes {
					cases = append(cases, codexOracleCase{
						Method: m,
						Allow:  allow,
						Scope:  sc,
						Want:   approvalDecisionForMethod(m, allow, sc),
					})
				}
			}
		}
		raw, err := json.MarshalIndent(codexOracleFixture{Version: 1, Cases: cases}, "", "  ")
		if err != nil {
			t.Fatalf("marshal oracle: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(codexOraclePath), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(codexOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatalf("write oracle: %v", err)
		}
	}

	raw, err := os.ReadFile(codexOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", codexOraclePath, err)
	}
	var fix codexOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal oracle: %v", err)
	}
	if len(fix.Cases) == 0 {
		t.Fatal("empty oracle fixture")
	}
	for i, tc := range fix.Cases {
		if got := approvalDecisionForMethod(tc.Method, tc.Allow, tc.Scope); got != tc.Want {
			t.Fatalf("case %d (%q,%v,%q): got %q, want %q", i, tc.Method, tc.Allow, tc.Scope, got, tc.Want)
		}
		if got := origApprovalDecisionForMethod(tc.Method, tc.Allow, tc.Scope); got != tc.Want {
			t.Fatalf("case %d orig (%q,%v,%q): got %q, want %q", i, tc.Method, tc.Allow, tc.Scope, got, tc.Want)
		}
	}
}

func TestCodexApprovalWindowParity(t *testing.T) {
	n := limits.V1.InputTextBytes
	for i, scope := range []string{
		strings.Repeat("x", n-len("always")) + "always",
		strings.Repeat("x", n-3) + "session",
		"ALWAYS" + strings.Repeat("x", 2*n),
		strings.Repeat("x", n-3) + "ses\x00sion",
	} {
		for _, method := range []string{
			"execCommandApproval", "requestApproval",
			strings.Repeat("x", limits.V1.LiteralBytes) + "applyPatchApproval",
		} {
			for _, allow := range []bool{false, true} {
				got := approvalDecisionForMethod(method, allow, scope)
				want := origApprovalDecisionForMethod(method, allow, scope)
				if got != want {
					t.Errorf("scope case %d, method %.20q, allow %v: got %q, want %q", i, method, allow, got, want)
				}
			}
		}
	}
}

func TestCodexParityGenerated(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x60d3_0006, 0x2026_1216))
	methods := []string{"execCommandApproval", "applyPatchApproval", "requestApproval", "", "other"}
	scopes := []string{"", "session", "ALWAYS", "once", "for_session_only", "x\x00\xff", strings.Repeat("a", 2100) + "always"}
	for i := range 2500 {
		m := methods[rng.IntN(len(methods))]
		if rng.IntN(5) == 0 {
			m = strings.Repeat("m", 2050+rng.IntN(100))
		}
		allow := rng.IntN(2) == 1
		sc := scopes[rng.IntN(len(scopes))]
		if rng.IntN(4) == 0 {
			b := make([]byte, rng.IntN(32))
			for j := range b {
				b[j] = byte(rng.IntN(256))
			}
			sc = string(b)
		}
		if got, want := approvalDecisionForMethod(m, allow, sc), origApprovalDecisionForMethod(m, allow, sc); got != want {
			t.Fatalf("gen/%d (%q,%v,%q): got %q, want %q", i, m, allow, sc, got, want)
		}
	}
}

func BenchmarkApprovalDecisionForMethodOld(b *testing.B) {
	for b.Loop() {
		_ = origApprovalDecisionForMethod("execCommandApproval", true, "session")
	}
}

func BenchmarkApprovalDecisionForMethodNew(b *testing.B) {
	for b.Loop() {
		_ = approvalDecisionForMethod("execCommandApproval", true, "session")
	}
}
