package boardpolicy

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

const channelsOraclePath = "testdata/channels_oracle.json"

type channelsOracleFixture struct {
	Version int                  `json:"version"`
	Cases   []channelsOracleCase `json:"cases"`
}

type channelsOracleCase struct {
	Status string `json:"status"`
	Want   bool   `json:"want"`
}

func origIsTerminalTaskStatus(status string) bool {
	return status == model.TaskStatusAccepted || status == model.TaskStatusIncomplete || status == model.TaskStatusBlocked
}

func channelsOracleInputs() []string {
	return []string{
		"", "accepted", "incomplete", "blocked",
		"unclaimed", "active", "reported", "reviewed", "rejected", "skipped", "cancelled",
		"ACCEPTED", " accepted", "accepted ", "accepted\n", "\xff", "bad\xfe",
		strings.Repeat("a", 2048), strings.Repeat("a", 2049),
	}
}

func TestChannelsDecisionOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := channelsOracleFixture{Version: 1}
		for _, in := range channelsOracleInputs() {
			fix.Cases = append(fix.Cases, channelsOracleCase{Status: in, Want: IsTerminalTaskStatus(in)})
		}
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(channelsOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(channelsOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := os.ReadFile(channelsOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", channelsOraclePath, err)
	}
	var fix channelsOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", channelsOraclePath, err)
	}
	if len(fix.Cases) == 0 {
		t.Fatalf("empty oracle fixture %s", channelsOraclePath)
	}
	for i, tc := range fix.Cases {
		if got := IsTerminalTaskStatus(tc.Status); got != tc.Want {
			t.Errorf("case[%d] %q: got %v, want %v", i, tc.Status, got, tc.Want)
		}
	}
}

func TestChannelsDecisionParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x63686131, 0x63686132))
	inputs := append([]string(nil), channelsOracleInputs()...)
	bases := []string{"accepted", "incomplete", "blocked", "active", "unclaimed", "skipped", "cancelled", ""}
	for i := 0; i < 2200; i++ {
		switch i % 4 {
		case 0:
			inputs = append(inputs, bases[rng.IntN(len(bases))])
		case 1:
			b := bases[rng.IntN(len(bases))]
			inputs = append(inputs, " "+b, b+" ", strings.ToUpper(b))
		case 2:
			buf := make([]byte, rng.IntN(24)+1)
			for j := range buf {
				buf[j] = byte(rng.IntN(256))
			}
			inputs = append(inputs, string(buf))
		default:
			inputs = append(inputs, strings.Repeat("z", 2045+rng.IntN(32)))
		}
	}
	for _, in := range inputs {
		if got, want := IsTerminalTaskStatus(in), origIsTerminalTaskStatus(in); got != want {
			t.Fatalf("IsTerminalTaskStatus(%q): got %v, orig %v", in, got, want)
		}
	}
}

func BenchmarkIsTerminalTaskStatus(b *testing.B) {
	inputs := []string{"accepted", "incomplete", "blocked", "active", ""}
	for i := 0; i < b.N; i++ {
		_ = IsTerminalTaskStatus(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigIsTerminalTaskStatus(b *testing.B) {
	inputs := []string{"accepted", "incomplete", "blocked", "active", ""}
	for i := 0; i < b.N; i++ {
		_ = origIsTerminalTaskStatus(inputs[i%len(inputs)])
	}
}
