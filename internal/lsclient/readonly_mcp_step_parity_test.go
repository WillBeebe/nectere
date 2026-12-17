package lsclient

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const readOnlyMCPStepOraclePath = "testdata/readonly_mcp_step_oracle.json"

type readOnlyMCPStepOracleCase struct {
	StepType string `json:"step_type"`
	Want     bool   `json:"want"`
}

func origIsReadOnlyMCPStepType(shortType string) bool {
	return shortType == "READ_MCP_RESOURCE" || shortType == "LIST_MCP_RESOURCES"
}

func TestReadOnlyMCPStepOracleAndParity(t *testing.T) {
	boundary := []string{
		"", "READ_MCP_RESOURCE", "LIST_MCP_RESOURCES", "CALL_MCP_TOOL",
		"read_mcp_resource", "READ_MCP_RESOURCE ", "\xff", strings.Repeat("A", 2050),
	}
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		cases := make([]readOnlyMCPStepOracleCase, 0, len(boundary))
		for _, s := range boundary {
			cases = append(cases, readOnlyMCPStepOracleCase{StepType: s, Want: origIsReadOnlyMCPStepType(s)})
		}
		raw, err := json.MarshalIndent(cases, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(readOnlyMCPStepOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(readOnlyMCPStepOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(readOnlyMCPStepOraclePath)
	if err != nil {
		t.Fatalf("missing oracle %s: %v", readOnlyMCPStepOraclePath, err)
	}
	var cases []readOnlyMCPStepOracleCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for i, tc := range cases {
		if got := isReadOnlyMCPStepType(tc.StepType); got != tc.Want {
			t.Fatalf("oracle[%d] (%q)=%v, want %v", i, tc.StepType, got, tc.Want)
		}
	}

	rng := rand.New(rand.NewPCG(0x1212, 0x3434))
	for i := range 2500 {
		s := boundary[rng.IntN(len(boundary))]
		if got, want := isReadOnlyMCPStepType(s), origIsReadOnlyMCPStepType(s); got != want {
			t.Fatalf("parity[%d] (%q)=%v, want %v", i, s, got, want)
		}
	}
}

func BenchmarkIsReadOnlyMCPStepType_Old(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = origIsReadOnlyMCPStepType("READ_MCP_RESOURCE")
	}
}

func BenchmarkIsReadOnlyMCPStepType_New(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = isReadOnlyMCPStepType("READ_MCP_RESOURCE")
	}
}
