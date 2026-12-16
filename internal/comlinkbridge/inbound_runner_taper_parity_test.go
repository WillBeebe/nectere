package comlinkbridge

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const inboundRunnerTaperOraclePath = "testdata/inbound_runner_taper_oracle.json"

type inboundRunnerTaperOracleFixture struct {
	Version int                            `json:"version"`
	Cases   []inboundRunnerTaperOracleCase `json:"cases"`
}

type inboundRunnerTaperOracleCase struct {
	Bytes []byte `json:"bytes"`
	Want  bool   `json:"want"`
}

// origIsTerminalCascadeStatus retains inbound_runner_taper.go:184-192 verbatim.
func origIsTerminalCascadeStatus(status string) bool {
	up := strings.ToUpper(strings.TrimSpace(status))
	return strings.Contains(up, "IDLE") ||
		strings.Contains(up, "DONE") ||
		strings.Contains(up, "COMPLETE") ||
		strings.Contains(up, "FAIL") ||
		strings.Contains(up, "CANCEL") ||
		strings.Contains(up, "ERROR")
}

func inboundRunnerTaperBoundaryInputs() [][]byte {
	return [][]byte{
		[]byte(""),
		[]byte("  \t\n "),
		[]byte("CASCADE_RUN_STATUS_IDLE"),
		[]byte("CASCADE_RUN_STATUS_RUNNING"),
		[]byte("  done "),
		[]byte("completed"),
		[]byte("failed"),
		[]byte("cancelled"),
		[]byte("internal_error"),
		[]byte("WAITING_FOR_USER"),
		[]byte("fa\x00il"),
		[]byte("id\xffle"),
		[]byte(strings.Repeat("a", 2046) + "COMPLETE"),
		[]byte(strings.Repeat("b", 2500) + "error"),
		[]byte(strings.Repeat("c", 3000)),
	}
}

func TestInboundRunnerTaperOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		inputs := inboundRunnerTaperBoundaryInputs()
		cases := make([]inboundRunnerTaperOracleCase, 0, len(inputs))
		for _, b := range inputs {
			cases = append(cases, inboundRunnerTaperOracleCase{
				Bytes: b,
				Want:  isTerminalCascadeStatus(string(b)),
			})
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetIndent("", "  ")
		if err := enc.Encode(inboundRunnerTaperOracleFixture{Version: 1, Cases: cases}); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(inboundRunnerTaperOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(inboundRunnerTaperOraclePath, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("generated %s: %d cases", inboundRunnerTaperOraclePath, len(cases))
	}

	raw, err := os.ReadFile(inboundRunnerTaperOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", inboundRunnerTaperOraclePath, err)
	}
	var fix inboundRunnerTaperOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", inboundRunnerTaperOraclePath, err)
	}
	if len(fix.Cases) != len(inboundRunnerTaperBoundaryInputs()) {
		t.Fatalf("expected %d oracle cases, got %d", len(inboundRunnerTaperBoundaryInputs()), len(fix.Cases))
	}
	for i, tc := range fix.Cases {
		s := string(tc.Bytes)
		if got := isTerminalCascadeStatus(s); got != tc.Want {
			t.Fatalf("case %d: got %v want %v", i, got, tc.Want)
		}
		if got := origIsTerminalCascadeStatus(s); got != tc.Want {
			t.Fatalf("orig case %d: got %v want %v", i, got, tc.Want)
		}
	}
}

func TestInboundRunnerTaperParity(t *testing.T) {
	corpus := []string{"IDLE", "DONE", "COMPLETE", "FAIL", "CANCEL", "ERROR", "RUNNING", "PENDING"}
	for _, b := range append(inboundRunnerTaperBoundaryInputs(), []byte("\u017fidle\u212a"), []byte("done_\u017f"), []byte("\u212acancel")) {
		s := string(b)
		if got, want := isTerminalCascadeStatus(s), origIsTerminalCascadeStatus(s); got != want {
			t.Fatalf("boundary mismatch %q: got %v want %v", s, got, want)
		}
	}
	rng := newParityPCG(0x205)
	for i := range 2500 {
		s := string(rng.genBytes(2500, corpus))
		if got, want := isTerminalCascadeStatus(s), origIsTerminalCascadeStatus(s); got != want {
			t.Fatalf("generated[%d] mismatch %q: got %v want %v", i, s, got, want)
		}
	}
}

func BenchmarkIsTerminalCascadeStatusOld(b *testing.B) {
	inputs := []string{"CASCADE_RUN_STATUS_IDLE", "CASCADE_RUN_STATUS_RUNNING", "failed", ""}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = origIsTerminalCascadeStatus(inputs[i%len(inputs)])
	}
}

func BenchmarkIsTerminalCascadeStatusNew(b *testing.B) {
	inputs := []string{"CASCADE_RUN_STATUS_IDLE", "CASCADE_RUN_STATUS_RUNNING", "failed", ""}
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = isTerminalCascadeStatus(inputs[i%len(inputs)])
	}
}
