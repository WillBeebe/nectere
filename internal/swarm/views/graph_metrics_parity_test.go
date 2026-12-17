package views

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const graphMetricsOraclePath = "testdata/graph_metrics_oracle.json"

type graphMetricsOracleFixture struct {
	Version int                      `json:"version"`
	Cases   []graphMetricsOracleCase `json:"cases"`
}

type graphMetricsOracleCase struct {
	Action string `json:"action"`
	Want   bool   `json:"want"`
}

func origIsSurgeryBoardAction(action string) bool {
	switch action {
	case "task_skipped", "task_superseded", "task_cancelled", "task_split",
		"task_rewired", "task_updated", "task_held", "task_resumed",
		"swarm_paused", "swarm_resumed":
		return true
	default:
		return false
	}
}

func graphMetricsOracleInputs() []string {
	return []string{
		"", "task_skipped", "task_superseded", "task_cancelled", "task_split",
		"task_rewired", "task_updated", "task_held", "task_resumed",
		"swarm_paused", "swarm_resumed",
		"task_created", "task_claimed", "TASK_SKIPPED", " task_split",
		"\xff", "task_split\xfe", strings.Repeat("t", 2048), strings.Repeat("t", 2049),
	}
}

func TestGraphMetricsDecisionOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := graphMetricsOracleFixture{Version: 1}
		for _, in := range graphMetricsOracleInputs() {
			fix.Cases = append(fix.Cases, graphMetricsOracleCase{Action: in, Want: isSurgeryBoardAction(in)})
		}
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(graphMetricsOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(graphMetricsOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := os.ReadFile(graphMetricsOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", graphMetricsOraclePath, err)
	}
	var fix graphMetricsOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", graphMetricsOraclePath, err)
	}
	if len(fix.Cases) == 0 {
		t.Fatalf("empty oracle fixture %s", graphMetricsOraclePath)
	}
	for i, tc := range fix.Cases {
		if got := isSurgeryBoardAction(tc.Action); got != tc.Want {
			t.Errorf("case[%d] %q: got %v, want %v", i, tc.Action, got, tc.Want)
		}
	}
}

func TestGraphMetricsDecisionParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x676d6531, 0x676d6532))
	inputs := append([]string(nil), graphMetricsOracleInputs()...)
	bases := []string{
		"task_skipped", "task_superseded", "task_cancelled", "task_split",
		"task_rewired", "task_updated", "task_held", "task_resumed",
		"swarm_paused", "swarm_resumed", "other", "",
	}
	for i := 0; i < 2200; i++ {
		switch i % 4 {
		case 0:
			inputs = append(inputs, bases[rng.IntN(len(bases))])
		case 1:
			b := bases[rng.IntN(len(bases))]
			inputs = append(inputs, " "+b, strings.ToUpper(b))
		case 2:
			buf := make([]byte, rng.IntN(24)+1)
			for j := range buf {
				buf[j] = byte(rng.IntN(256))
			}
			inputs = append(inputs, string(buf))
		default:
			inputs = append(inputs, strings.Repeat("a", 2045+rng.IntN(32)))
		}
	}
	for _, in := range inputs {
		if got, want := isSurgeryBoardAction(in), origIsSurgeryBoardAction(in); got != want {
			t.Fatalf("isSurgeryBoardAction(%q): got %v, orig %v", in, got, want)
		}
	}
}

func BenchmarkIsSurgeryBoardAction(b *testing.B) {
	inputs := []string{"task_skipped", "swarm_resumed", "task_created", ""}
	for i := 0; i < b.N; i++ {
		_ = isSurgeryBoardAction(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigIsSurgeryBoardAction(b *testing.B) {
	inputs := []string{"task_skipped", "swarm_resumed", "task_created", ""}
	for i := 0; i < b.N; i++ {
		_ = origIsSurgeryBoardAction(inputs[i%len(inputs)])
	}
}
