package main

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

const cursorGenOraclePath = "testdata/cursor_gen_oracle.json"

type cursorGenOracleFixture struct {
	Version int                   `json:"version"`
	Cases   []cursorGenOracleCase `json:"cases"`
}

type cursorGenOracleCase struct {
	Name     string `json:"name"`
	WantRole string `json:"want_role"`
}

// origInferDefaultRole retains the pre-port Go implementation verbatim.
func origInferDefaultRole(a agentSpec) string {
	switch {
	case a.Name == "dag-coordinator":
		return "coordinator"
	case strings.Contains(a.Name, "verifier") || strings.Contains(a.Name, "witness") ||
		a.Name == "red-team-auditor" || a.Name == "sealed-veto-councilor" ||
		a.Name == "split-verdict-mediator" || a.Name == "constitutional-invariant-guardian":
		return "verifier"
	case strings.Contains(a.Name, "healer"):
		return "healer"
	case a.Name == "brokered-verify-worker" || strings.Contains(a.Name, "verify-worker"):
		return "worker"
	case strings.Contains(a.Name, "broker") || a.Name == "capability-auction-dispatcher":
		return "broker"
	case strings.Contains(a.Name, "actuator") || a.Name == "binding-actuation-executor":
		return "actuator"
	case strings.Contains(a.Name, "pacer") || strings.Contains(a.Name, "treasurer") ||
		strings.Contains(a.Name, "sentinel") || strings.Contains(a.Name, "steering") ||
		strings.Contains(a.Name, "authority") || strings.Contains(a.Name, "custodian") ||
		strings.Contains(a.Name, "operator"):
		return "operator"
	case strings.Contains(a.Name, "planner") || a.Name == "accord-stage-architect" ||
		a.Name == "workspace-conflict-arbiter" || a.Name == "topology-dag-refactorer" ||
		a.Name == "spec-defect-renegotiator" || a.Name == "cross-repo-conductor":
		return "planner"
	default:
		return "worker"
	}
}

func cursorGenBoundaryNames() []string {
	return []string{
		"", " ", "dag-coordinator", "red-team-auditor", "sealed-veto-councilor",
		"split-verdict-mediator", "constitutional-invariant-guardian", "my-verifier",
		"witness-1", "healer-x", "brokered-verify-worker", "verify-worker-1",
		"broker-1", "capability-auction-dispatcher", "actuator-1",
		"binding-actuation-executor", "pacer", "treasurer", "sentinel", "steering",
		"authority", "custodian", "operator", "planner", "accord-stage-architect",
		"workspace-conflict-arbiter", "topology-dag-refactorer",
		"spec-defect-renegotiator", "cross-repo-conductor", "worker",
		strings.Repeat("x", 2048),
		strings.Repeat("x", 2100) + "-planner-" + strings.Repeat("y", 2100) + "-verifier",
		"bad\xffutf8\x00verifier",
	}
}

func TestCursorGenOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		names := cursorGenBoundaryNames()
		cases := make([]cursorGenOracleCase, 0, len(names))
		for _, name := range names {
			cases = append(cases, cursorGenOracleCase{
				Name:     name,
				WantRole: inferDefaultRole(agentSpec{Name: name}),
			})
		}
		raw, err := json.MarshalIndent(cursorGenOracleFixture{Version: 1, Cases: cases}, "", "  ")
		if err != nil {
			t.Fatalf("marshal oracle: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(cursorGenOraclePath), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(cursorGenOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatalf("write oracle: %v", err)
		}
	}

	raw, err := os.ReadFile(cursorGenOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", cursorGenOraclePath, err)
	}
	var fix cursorGenOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal oracle: %v", err)
	}
	if len(fix.Cases) == 0 {
		t.Fatal("empty oracle fixture")
	}
	for i, tc := range fix.Cases {
		a := agentSpec{Name: tc.Name}
		if got := inferDefaultRole(a); got != tc.WantRole {
			t.Fatalf("case %d (%q): got %q, want %q", i, tc.Name, got, tc.WantRole)
		}
		if got := origInferDefaultRole(a); got != tc.WantRole {
			t.Fatalf("case %d orig (%q): got %q, want %q", i, tc.Name, got, tc.WantRole)
		}
	}
}

func TestCursorRoleWindowParity(t *testing.T) {
	n := limits.V1.InputTextBytes
	for i, name := range []string{
		strings.Repeat("x", n-len("planner")) + "planner",
		strings.Repeat("x", n-4) + "verify-worker-broker",
		"witness" + strings.Repeat("x", n) + "healer",
		"planner" + strings.Repeat("x", 2*n) + "verifier",
		strings.Repeat("x", n) + "dag-coordinator",
		strings.Repeat("x", n-4) + "veri\x00fier",
	} {
		agent := agentSpec{Name: name}
		if got, want := inferDefaultRole(agent), origInferDefaultRole(agent); got != want {
			t.Errorf("window case %d: got %q, want %q", i, got, want)
		}
	}
}

func TestCursorGenParityGenerated(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x60d3_0002, 0x2026_1216))
	frags := []string{
		"dag-coordinator", "verifier", "witness", "red-team-auditor", "healer",
		"verify-worker", "broker", "actuator", "pacer", "treasurer", "sentinel",
		"steering", "authority", "custodian", "operator", "planner", "worker",
		"VERIFIER", "-", "_", " ", "\x00", "\xff", "x",
	}
	for i := range 2500 {
		var name string
		switch rng.IntN(4) {
		case 0:
			name = frags[rng.IntN(len(frags))]
		case 1:
			name = frags[rng.IntN(len(frags))] + "-" + frags[rng.IntN(len(frags))]
		case 2:
			name = strings.Repeat("a", 2050+rng.IntN(200)) + frags[rng.IntN(len(frags))]
		default:
			name = fmt.Sprintf("agent-%d-%s", i, frags[rng.IntN(len(frags))])
		}
		a := agentSpec{Name: name}
		if got, want := inferDefaultRole(a), origInferDefaultRole(a); got != want {
			t.Fatalf("gen/%d (%q): got %q, want %q", i, name, got, want)
		}
	}
}

func BenchmarkCursorInferDefaultRoleOld(b *testing.B) {
	a := agentSpec{Name: "accord-stage-architect"}
	for b.Loop() {
		_ = origInferDefaultRole(a)
	}
}

func BenchmarkCursorInferDefaultRoleNew(b *testing.B) {
	a := agentSpec{Name: "accord-stage-architect"}
	for b.Loop() {
		_ = inferDefaultRole(a)
	}
}
