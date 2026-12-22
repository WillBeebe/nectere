package workspace

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

const eventsOraclePath = "testdata/events_oracle.json"

type eventsOracleFixture struct {
	Version int                `json:"version"`
	Status  []eventsOracleCase `json:"status"`
	Kind    []eventsOracleCase `json:"kind"`
}

type eventsOracleCase struct {
	Input string `json:"input"`
	Want  bool   `json:"want"`
}

func origIsTerminalNoteResolveStatus(finalStatus string) bool {
	switch strings.ToLower(strings.TrimSpace(finalStatus)) {
	case model.SwarmStatusCompleted, model.SwarmStatusCancelled, "canceled":
		return true
	default:
		return false
	}
}

func origIsArchivableWorkspaceNoteKind(intent string) bool {
	switch strings.ToLower(strings.TrimSpace(intent)) {
	case "", "contract", "handoff":
		return true
	default:
		return false
	}
}

func eventsOracleInputs() []string {
	return []string{
		"", "   ", "\t\n",
		"completed", "cancelled", "canceled", " COMPLETED ", "\tCanceled\n", "active", "pruned",
		"contract", "handoff", " HAZARD ", "finding", " CONTRACT ",
		"\xff", "completed\xfe", strings.Repeat("c", 2048), strings.Repeat("c", 2049),
	}
}

func TestWorkspaceEventsDecisionOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := eventsOracleFixture{Version: 1}
		for _, in := range eventsOracleInputs() {
			fix.Status = append(fix.Status, eventsOracleCase{Input: in, Want: isTerminalNoteResolveStatus(in)})
			fix.Kind = append(fix.Kind, eventsOracleCase{Input: in, Want: isArchivableWorkspaceNoteKind(in)})
		}
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(eventsOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(eventsOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := os.ReadFile(eventsOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", eventsOraclePath, err)
	}
	var fix eventsOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", eventsOraclePath, err)
	}
	if len(fix.Status) == 0 || len(fix.Kind) == 0 {
		t.Fatalf("empty oracle fixture %s", eventsOraclePath)
	}
	for i, tc := range fix.Status {
		if got := isTerminalNoteResolveStatus(tc.Input); got != tc.Want {
			t.Errorf("status[%d] %q: got %v, want %v", i, tc.Input, got, tc.Want)
		}
	}
	for i, tc := range fix.Kind {
		if got := isArchivableWorkspaceNoteKind(tc.Input); got != tc.Want {
			t.Errorf("kind[%d] %q: got %v, want %v", i, tc.Input, got, tc.Want)
		}
	}
}

func TestWorkspaceEventsDecisionParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x65767431, 0x65767432))
	inputs := append([]string(nil), eventsOracleInputs()...)
	bases := []string{"completed", "cancelled", "canceled", "active", "contract", "handoff", "hazard", ""}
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
			inputs = append(inputs, strings.Repeat("e", 2045+rng.IntN(32)))
		}
	}
	for _, in := range inputs {
		if got, want := isTerminalNoteResolveStatus(in), origIsTerminalNoteResolveStatus(in); got != want {
			t.Fatalf("isTerminalNoteResolveStatus(%q): got %v, orig %v", in, got, want)
		}
		if got, want := isArchivableWorkspaceNoteKind(in), origIsArchivableWorkspaceNoteKind(in); got != want {
			t.Fatalf("isArchivableWorkspaceNoteKind(%q): got %v, orig %v", in, got, want)
		}
	}
}

func BenchmarkIsTerminalNoteResolveStatus(b *testing.B) {
	inputs := []string{"completed", "cancelled", "active", ""}
	for i := 0; i < b.N; i++ {
		_ = isTerminalNoteResolveStatus(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigIsTerminalNoteResolveStatus(b *testing.B) {
	inputs := []string{"completed", "cancelled", "active", ""}
	for i := 0; i < b.N; i++ {
		_ = origIsTerminalNoteResolveStatus(inputs[i%len(inputs)])
	}
}

func BenchmarkIsArchivableWorkspaceNoteKind(b *testing.B) {
	inputs := []string{"", "contract", "handoff", "hazard"}
	for i := 0; i < b.N; i++ {
		_ = isArchivableWorkspaceNoteKind(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigIsArchivableWorkspaceNoteKind(b *testing.B) {
	inputs := []string{"", "contract", "handoff", "hazard"}
	for i := 0; i < b.N; i++ {
		_ = origIsArchivableWorkspaceNoteKind(inputs[i%len(inputs)])
	}
}
