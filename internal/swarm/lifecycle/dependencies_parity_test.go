package lifecycle

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

const dependenciesOraclePath = "testdata/dependencies_oracle.json"

type dependenciesOracleFixture struct {
	Version  int                      `json:"version"`
	Terminal []dependenciesOracleCase `json:"terminal"`
	Omitted  []dependenciesOracleCase `json:"omitted"`
}

type dependenciesOracleCase struct {
	Status string `json:"status"`
	Want   bool   `json:"want"`
}

func origIsTaskTerminalStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case model.TaskStatusAccepted,
		model.TaskStatusIncomplete,
		model.TaskStatusBlocked,
		model.TaskStatusSkipped,
		model.TaskStatusCancelled,
		model.TaskStatusSuperseded,
		model.TaskStatusBypassed:
		return true
	default:
		return false
	}
}

func origIsTaskOmittedFromActiveTotal(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case model.TaskStatusSkipped,
		model.TaskStatusCancelled,
		model.TaskStatusSuperseded,
		model.TaskStatusBypassed:
		return true
	default:
		return false
	}
}

func dependenciesOracleInputs() []string {
	return []string{
		"", "accepted", "incomplete", "blocked", "skipped", "cancelled", "superseded", "bypassed",
		"ACCEPTED", "  Skipped\t", "\nBlocked  ", "unclaimed", "active", "reported", "reviewed", "rejected",
		"waiting_deps", "waiting_gate", "canceled", "\xff", "skipped\xfe",
		strings.Repeat("a", 2048), strings.Repeat("a", 2049),
	}
}

func TestDependenciesDecisionOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := dependenciesOracleFixture{Version: 1}
		for _, in := range dependenciesOracleInputs() {
			fix.Terminal = append(fix.Terminal, dependenciesOracleCase{Status: in, Want: IsTaskTerminalStatus(in)})
			fix.Omitted = append(fix.Omitted, dependenciesOracleCase{Status: in, Want: IsTaskOmittedFromActiveTotal(in)})
		}
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(dependenciesOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dependenciesOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := os.ReadFile(dependenciesOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", dependenciesOraclePath, err)
	}
	var fix dependenciesOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", dependenciesOraclePath, err)
	}
	if len(fix.Terminal) == 0 || len(fix.Omitted) == 0 {
		t.Fatalf("empty oracle fixture %s", dependenciesOraclePath)
	}
	for i, tc := range fix.Terminal {
		if got := IsTaskTerminalStatus(tc.Status); got != tc.Want {
			t.Errorf("terminal[%d] %q: got %v, want %v", i, tc.Status, got, tc.Want)
		}
	}
	for i, tc := range fix.Omitted {
		if got := IsTaskOmittedFromActiveTotal(tc.Status); got != tc.Want {
			t.Errorf("omitted[%d] %q: got %v, want %v", i, tc.Status, got, tc.Want)
		}
	}
}

func TestDependenciesDecisionParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x64657031, 0x64657032))
	inputs := append([]string(nil), dependenciesOracleInputs()...)
	bases := []string{"accepted", "incomplete", "blocked", "skipped", "cancelled", "superseded", "bypassed", "active", "unclaimed", ""}
	for i := 0; i < 2200; i++ {
		switch i % 4 {
		case 0:
			b := bases[rng.IntN(len(bases))]
			inputs = append(inputs, " "+b+"\t", strings.ToUpper(b))
		case 1:
			inputs = append(inputs, bases[rng.IntN(len(bases))])
		case 2:
			buf := make([]byte, rng.IntN(24)+1)
			for j := range buf {
				buf[j] = byte(rng.IntN(256))
			}
			inputs = append(inputs, string(buf))
		default:
			inputs = append(inputs, strings.Repeat("s", 2045+rng.IntN(32)))
		}
	}
	for _, in := range inputs {
		if got, want := IsTaskTerminalStatus(in), origIsTaskTerminalStatus(in); got != want {
			t.Fatalf("IsTaskTerminalStatus(%q): got %v, orig %v", in, got, want)
		}
		if got, want := IsTaskOmittedFromActiveTotal(in), origIsTaskOmittedFromActiveTotal(in); got != want {
			t.Fatalf("IsTaskOmittedFromActiveTotal(%q): got %v, orig %v", in, got, want)
		}
	}
}

func BenchmarkIsTaskTerminalStatus(b *testing.B) {
	inputs := []string{"accepted", "skipped", "active", ""}
	for i := 0; i < b.N; i++ {
		_ = IsTaskTerminalStatus(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigIsTaskTerminalStatus(b *testing.B) {
	inputs := []string{"accepted", "skipped", "active", ""}
	for i := 0; i < b.N; i++ {
		_ = origIsTaskTerminalStatus(inputs[i%len(inputs)])
	}
}

func BenchmarkIsTaskOmittedFromActiveTotal(b *testing.B) {
	inputs := []string{"skipped", "accepted", "active", ""}
	for i := 0; i < b.N; i++ {
		_ = IsTaskOmittedFromActiveTotal(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigIsTaskOmittedFromActiveTotal(b *testing.B) {
	inputs := []string{"skipped", "accepted", "active", ""}
	for i := 0; i < b.N; i++ {
		_ = origIsTaskOmittedFromActiveTotal(inputs[i%len(inputs)])
	}
}
