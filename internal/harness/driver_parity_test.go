package harness

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faricore/limits"
)

const driverOraclePath = "testdata/driver_oracle.json"

type driverOracleFixture struct {
	Version int                `json:"version"`
	Cases   []driverOracleCase `json:"cases"`
}

type driverOracleCase struct {
	Kind     string `json:"kind"`
	WantRole string `json:"want_role"`
}

// origInferRoleFromKind retains the pre-port Go implementation verbatim.
func origInferRoleFromKind(kind string) string {
	low := strings.ToLower(strings.TrimSpace(kind))
	switch {
	case low == "":
		return ""
	case strings.Contains(low, "user_input") || strings.Contains(low, "user_message") || low == "usermessage" || low == "user":
		return "user"
	case strings.Contains(low, "planner_response") || strings.Contains(low, "agent_message") || low == "agentmessage" || low == "assistant":
		return "assistant"
	case strings.Contains(low, "tool") || strings.Contains(low, "command") || strings.Contains(low, "function_call"):
		return "tool"
	case strings.Contains(low, "system") || strings.Contains(low, "error"):
		return "system"
	default:
		return ""
	}
}

func driverBoundaryKinds() []string {
	return []string{
		"", "   \t\n ", "user", "USER", "usermessage", "user_input", "user_message",
		"my_user_input_event", "myuser", "assistant", "agentmessage", "planner_response",
		"agent_message", "my_agent_message", "tool", "tool_call", "command", "function_call",
		"system", "error", "error_tool", "unknown",
		strings.Repeat("a", 2048),
		strings.Repeat("a", 2100) + "_system_" + strings.Repeat("b", 2100) + "_user_input",
		"bad\xffutf8\x00user_input",
	}
}

func TestDriverOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		kinds := driverBoundaryKinds()
		cases := make([]driverOracleCase, 0, len(kinds))
		for _, k := range kinds {
			cases = append(cases, driverOracleCase{
				Kind:     k,
				WantRole: inferRoleFromKind(k),
			})
		}
		raw, err := json.MarshalIndent(driverOracleFixture{Version: 1, Cases: cases}, "", "  ")
		if err != nil {
			t.Fatalf("marshal oracle: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(driverOraclePath), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(driverOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatalf("write oracle: %v", err)
		}
	}

	raw, err := os.ReadFile(driverOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", driverOraclePath, err)
	}
	var fix driverOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal oracle: %v", err)
	}
	if len(fix.Cases) == 0 {
		t.Fatal("empty oracle fixture")
	}
	for i, tc := range fix.Cases {
		if got := inferRoleFromKind(tc.Kind); got != tc.WantRole {
			t.Fatalf("case %d (%q): got %q, want %q", i, tc.Kind, got, tc.WantRole)
		}
		if got := origInferRoleFromKind(tc.Kind); got != tc.WantRole {
			t.Fatalf("case %d orig (%q): got %q, want %q", i, tc.Kind, got, tc.WantRole)
		}
	}
}

func TestDriverRoleWindowParity(t *testing.T) {
	n := limits.V1.InputTextBytes
	for i, kind := range []string{
		strings.Repeat("x", n-len("error")) + "error",
		"  " + strings.Repeat("x", n-5) + "PLANNER_RESPONSE  ",
		"user_message" + strings.Repeat("x", n) + "function_call",
		"system" + strings.Repeat("x", 2*n) + "USER_INPUT",
		strings.Repeat("x", n) + "assistant",
		strings.Repeat("x", n-4) + "user\x00_input",
	} {
		if got, want := inferRoleFromKind(kind), origInferRoleFromKind(kind); got != want {
			t.Errorf("window case %d: got %q, want %q", i, got, want)
		}
	}
}

func TestDriverParityGenerated(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x60d3_0004, 0x2026_1216))
	frags := []string{
		"user", "USER", "usermessage", "user_input", "user_message",
		"assistant", "agentmessage", "planner_response", "agent_message",
		"tool", "command", "function_call", "system", "error", "other",
		" ", "_", "-", "\x00", "\xff",
	}
	for i := range 2500 {
		var kind string
		switch rng.IntN(4) {
		case 0:
			kind = frags[rng.IntN(len(frags))]
		case 1:
			kind = " " + frags[rng.IntN(len(frags))] + "_" + frags[rng.IntN(len(frags))] + " "
		case 2:
			kind = strings.Repeat("x", 2050+rng.IntN(200)) + frags[rng.IntN(len(frags))]
		default:
			b := make([]byte, rng.IntN(48))
			for j := range b {
				b[j] = byte(rng.IntN(256))
			}
			kind = string(b) + fmt.Sprintf("_%d", i)
		}
		if got, want := inferRoleFromKind(kind), origInferRoleFromKind(kind); got != want {
			t.Fatalf("gen/%d (%q): got %q, want %q", i, kind, got, want)
		}
	}
}

func BenchmarkInferRoleFromKindOld(b *testing.B) {
	for b.Loop() {
		_ = origInferRoleFromKind("planner_response")
	}
}

func BenchmarkInferRoleFromKindNew(b *testing.B) {
	for b.Loop() {
		_ = inferRoleFromKind("planner_response")
	}
}
