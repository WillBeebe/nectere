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

const codexGenOraclePath = "testdata/codex_gen_oracle.json"

type codexGenOracleFixture struct {
	Version int                  `json:"version"`
	Cases   []codexGenOracleCase `json:"cases"`
}

type codexGenOracleCase struct {
	Name            string `json:"name"`
	HasMutatingTool bool   `json:"has_mutating_tool"`
	WantRole        string `json:"want_role"`
	WantSandbox     string `json:"want_sandbox"`
}

// origInferDefaultRole retains the pre-port Go implementation verbatim.
func origInferDefaultRole(spec agentSpec) string {
	switch {
	case spec.Name == "dag-coordinator":
		return "coordinator"
	case strings.Contains(spec.Name, "verifier") || strings.Contains(spec.Name, "witness") ||
		spec.Name == "red-team-auditor" || spec.Name == "sealed-veto-councilor" ||
		spec.Name == "split-verdict-mediator" || spec.Name == "constitutional-invariant-guardian":
		return "verifier"
	case strings.Contains(spec.Name, "healer"):
		return "healer"
	case spec.Name == "brokered-verify-worker" || strings.Contains(spec.Name, "verify-worker"):
		return "worker"
	case strings.Contains(spec.Name, "broker") || spec.Name == "capability-auction-dispatcher":
		return "broker"
	case strings.Contains(spec.Name, "actuator") || spec.Name == "binding-actuation-executor":
		return "actuator"
	case strings.Contains(spec.Name, "pacer") || strings.Contains(spec.Name, "treasurer") ||
		strings.Contains(spec.Name, "sentinel") || strings.Contains(spec.Name, "steering") ||
		strings.Contains(spec.Name, "authority") || strings.Contains(spec.Name, "custodian") ||
		strings.Contains(spec.Name, "operator"):
		return "operator"
	case strings.Contains(spec.Name, "planner") || spec.Name == "accord-stage-architect" ||
		spec.Name == "workspace-conflict-arbiter" || spec.Name == "topology-dag-refactorer" ||
		spec.Name == "spec-defect-renegotiator" || spec.Name == "cross-repo-conductor":
		return "planner"
	default:
		return "worker"
	}
}

// origCodexSandboxMode retains the pre-port Go implementation verbatim.
func origCodexSandboxMode(spec agentSpec) string {
	if spec.HasMutatingTool {
		return "workspace-write"
	}
	return "read-only"
}

func codexGenBoundaryNames() []string {
	return []string{
		"",
		" ",
		"dag-coordinator",
		"dag-coordinator-extra",
		"red-team-auditor",
		"sealed-veto-councilor",
		"split-verdict-mediator",
		"constitutional-invariant-guardian",
		"my-verifier-agent",
		"silent-witness",
		"self-healer",
		"brokered-verify-worker",
		"fast-verify-worker-2",
		"task-broker",
		"capability-auction-dispatcher",
		"net-actuator",
		"binding-actuation-executor",
		"rate-pacer",
		"budget-treasurer",
		"node-sentinel",
		"dag-steering",
		"root-authority",
		"box-custodian",
		"ops-operator",
		"dag-planner",
		"accord-stage-architect",
		"workspace-conflict-arbiter",
		"topology-dag-refactorer",
		"spec-defect-renegotiator",
		"cross-repo-conductor",
		"nexum-worker",
		"VERIFIER",
		strings.Repeat("x", 2048),
		strings.Repeat("x", 2100) + "-verifier",
		strings.Repeat("x", 2100) + "-planner-" + strings.Repeat("y", 2100) + "-verifier",
		"bad\xffutf8\x00verifier",
		"bad\xffutf8\x00dag-coordinator",
	}
}

func TestCodexGenOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		names := codexGenBoundaryNames()
		cases := make([]codexGenOracleCase, 0, len(names)*2)
		for _, name := range names {
			for _, mut := range []bool{false, true} {
				spec := agentSpec{Name: name, HasMutatingTool: mut}
				cases = append(cases, codexGenOracleCase{
					Name:            name,
					HasMutatingTool: mut,
					WantRole:        inferDefaultRole(spec),
					WantSandbox:     codexSandboxMode(spec),
				})
			}
		}
		raw, err := json.MarshalIndent(codexGenOracleFixture{Version: 1, Cases: cases}, "", "  ")
		if err != nil {
			t.Fatalf("marshal oracle: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(codexGenOraclePath), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(codexGenOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatalf("write oracle: %v", err)
		}
	}

	raw, err := os.ReadFile(codexGenOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", codexGenOraclePath, err)
	}
	var fix codexGenOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal oracle: %v", err)
	}
	if len(fix.Cases) == 0 {
		t.Fatal("empty oracle fixture")
	}
	for i, tc := range fix.Cases {
		spec := agentSpec{Name: tc.Name, HasMutatingTool: tc.HasMutatingTool}
		if got := inferDefaultRole(spec); got != tc.WantRole {
			t.Fatalf("case %d role (%q): got %q, want %q", i, tc.Name, got, tc.WantRole)
		}
		if got := origInferDefaultRole(spec); got != tc.WantRole {
			t.Fatalf("case %d orig role (%q): got %q, want %q", i, tc.Name, got, tc.WantRole)
		}
		if got := codexSandboxMode(spec); got != tc.WantSandbox {
			t.Fatalf("case %d sandbox (%v): got %q, want %q", i, tc.HasMutatingTool, got, tc.WantSandbox)
		}
		if got := origCodexSandboxMode(spec); got != tc.WantSandbox {
			t.Fatalf("case %d orig sandbox (%v): got %q, want %q", i, tc.HasMutatingTool, got, tc.WantSandbox)
		}
	}
}

func TestRoleWindowParity(t *testing.T) {
	n := limits.V1.InputTextBytes
	for i, name := range []string{
		strings.Repeat("x", n-4) + "verify-worker-broker",
		"verifier" + strings.Repeat("x", n) + "healer",
		"planner" + strings.Repeat("x", n) + "witness",
		strings.Repeat("x", n) + "dag-coordinator",
	} {
		agent := agentSpec{Name: name}
		if got, want := inferDefaultRole(agent), origInferDefaultRole(agent); got != want {
			t.Errorf("window case %d: got %q, want %q", i, got, want)
		}
	}
}

func TestCodexGenParityGenerated(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x60d3_0001, 0x2026_1216))
	frags := []string{
		"dag-coordinator", "verifier", "witness", "red-team-auditor", "healer",
		"verify-worker", "broker", "actuator", "pacer", "treasurer", "sentinel",
		"steering", "authority", "custodian", "operator", "planner", "worker",
		"VERIFIER", "-", "_", " ", "\x00", "\xff", "x",
	}
	for i := range 2500 {
		var name string
		switch rng.IntN(5) {
		case 0:
			name = frags[rng.IntN(len(frags))]
		case 1:
			name = frags[rng.IntN(len(frags))] + "-" + frags[rng.IntN(len(frags))]
		case 2:
			name = strings.Repeat("a", 2050+rng.IntN(200)) + frags[rng.IntN(len(frags))]
		case 3:
			name = fmt.Sprintf("agent-%d-%s", i, frags[rng.IntN(len(frags))])
		default:
			b := make([]byte, rng.IntN(64))
			for j := range b {
				b[j] = byte(rng.IntN(256))
			}
			name = string(b)
		}
		spec := agentSpec{Name: name, HasMutatingTool: rng.IntN(2) == 1}
		if got, want := inferDefaultRole(spec), origInferDefaultRole(spec); got != want {
			t.Fatalf("gen/%d inferDefaultRole(%q): got %q, want %q", i, name, got, want)
		}
		if got, want := codexSandboxMode(spec), origCodexSandboxMode(spec); got != want {
			t.Fatalf("gen/%d codexSandboxMode(%v): got %q, want %q", i, spec.HasMutatingTool, got, want)
		}
	}
}

func BenchmarkInferDefaultRoleOld(b *testing.B) {
	spec := agentSpec{Name: "accord-stage-architect"}
	for b.Loop() {
		_ = origInferDefaultRole(spec)
	}
}

func BenchmarkInferDefaultRoleNew(b *testing.B) {
	spec := agentSpec{Name: "accord-stage-architect"}
	for b.Loop() {
		_ = inferDefaultRole(spec)
	}
}

func BenchmarkCodexSandboxModeOld(b *testing.B) {
	spec := agentSpec{HasMutatingTool: true}
	for b.Loop() {
		_ = origCodexSandboxMode(spec)
	}
}

func BenchmarkCodexSandboxModeNew(b *testing.B) {
	spec := agentSpec{HasMutatingTool: true}
	for b.Loop() {
		_ = codexSandboxMode(spec)
	}
}
