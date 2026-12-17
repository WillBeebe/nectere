package engine

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const terminalRunStatusOraclePath = "testdata/terminal_run_status_oracle.json"

type terminalRunStatusOracleCase struct {
	Status string `json:"status"`
	Want   bool   `json:"want"`
}

func origIsTerminalRunStatus(status string) bool {
	return status == RunStatusCompleted || status == RunStatusFailed || status == RunStatusCancelled
}

func TestTerminalRunStatusOracleAndParity(t *testing.T) {
	boundary := []string{
		"", RunStatusPending, RunStatusRunning, RunStatusCompleted,
		RunStatusFailed, RunStatusCancelled, RunStatusCancelling,
		"COMPLETED", "completed ", "\xff\xfe", strings.Repeat("a", 2050),
	}
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		cases := make([]terminalRunStatusOracleCase, 0, len(boundary))
		for _, s := range boundary {
			cases = append(cases, terminalRunStatusOracleCase{Status: s, Want: origIsTerminalRunStatus(s)})
		}
		raw, err := json.MarshalIndent(cases, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(terminalRunStatusOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(terminalRunStatusOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(terminalRunStatusOraclePath)
	if err != nil {
		t.Fatalf("missing oracle %s: %v", terminalRunStatusOraclePath, err)
	}
	var cases []terminalRunStatusOracleCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for i, tc := range cases {
		if got := isTerminalRunStatus(tc.Status); got != tc.Want {
			t.Fatalf("oracle[%d] (%q)=%v, want %v", i, tc.Status, got, tc.Want)
		}
	}

	rng := rand.New(rand.NewPCG(0x5555, 0x6666))
	pool := []string{"", "pending", "running", "completed", "failed", "cancelled", "cancelling", "other", "\xff"}
	for i := range 2500 {
		s := pool[rng.IntN(len(pool))]
		if i%50 == 0 {
			s = strings.Repeat("x", 2049+rng.IntN(50))
		}
		if got, want := isTerminalRunStatus(s), origIsTerminalRunStatus(s); got != want {
			t.Fatalf("parity[%d] (%q)=%v, want %v", i, s, got, want)
		}
	}
}

func BenchmarkIsTerminalRunStatus_Old(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = origIsTerminalRunStatus(RunStatusCompleted)
	}
}

func BenchmarkIsTerminalRunStatus_New(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = isTerminalRunStatus(RunStatusCompleted)
	}
}
