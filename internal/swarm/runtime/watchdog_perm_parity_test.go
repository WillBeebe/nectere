package runtime

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/schema"
)

const watchdogPermOraclePath = "testdata/watchdog_perm_oracle.json"

type watchdogPermOracleFixture struct {
	Version int                      `json:"version"`
	Cases   []watchdogPermOracleCase `json:"cases"`
}

type watchdogPermOracleCase struct {
	Policy string `json:"policy"`
	Want   string `json:"want"`
}

func origClosedPermissionPolicy(policy string) string {
	switch policy {
	case schema.PermissionPolicyYOLO:
		return schema.PermissionPolicyYOLO
	case schema.PermissionPolicyBoundedResearch:
		return schema.PermissionPolicyBoundedResearch
	case schema.PermissionPolicyStrict:
		return schema.PermissionPolicyStrict
	default:
		return "other"
	}
}

func watchdogPermOracleInputs() []string {
	return []string{
		"", "yolo", "bounded_research", "strict",
		"YOLO", " yolo", "strict ", "unknown", "other",
		"\xff", "strict\xfe", strings.Repeat("y", 2048), strings.Repeat("y", 2049),
	}
}

func TestWatchdogClosedPermissionPolicyOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := watchdogPermOracleFixture{Version: 1}
		for _, in := range watchdogPermOracleInputs() {
			fix.Cases = append(fix.Cases, watchdogPermOracleCase{Policy: in, Want: closedPermissionPolicy(in)})
		}
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(watchdogPermOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(watchdogPermOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := os.ReadFile(watchdogPermOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", watchdogPermOraclePath, err)
	}
	var fix watchdogPermOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", watchdogPermOraclePath, err)
	}
	if len(fix.Cases) == 0 {
		t.Fatalf("empty oracle fixture %s", watchdogPermOraclePath)
	}
	for i, tc := range fix.Cases {
		if got := closedPermissionPolicy(tc.Policy); got != tc.Want {
			t.Errorf("case[%d] %q: got %q, want %q", i, tc.Policy, got, tc.Want)
		}
	}
}

func TestWatchdogClosedPermissionPolicyParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x77647031, 0x77647032))
	inputs := append([]string(nil), watchdogPermOracleInputs()...)
	bases := []string{"yolo", "bounded_research", "strict", "other", ""}
	for i := 0; i < 2200; i++ {
		switch i % 4 {
		case 0:
			inputs = append(inputs, bases[rng.IntN(len(bases))])
		case 1:
			b := bases[rng.IntN(len(bases))]
			inputs = append(inputs, " "+b, strings.ToUpper(b))
		case 2:
			buf := make([]byte, rng.IntN(20)+1)
			for j := range buf {
				buf[j] = byte(rng.IntN(256))
			}
			inputs = append(inputs, string(buf))
		default:
			inputs = append(inputs, strings.Repeat("s", 2045+rng.IntN(32)))
		}
	}
	for _, in := range inputs {
		if got, want := closedPermissionPolicy(in), origClosedPermissionPolicy(in); got != want {
			t.Fatalf("closedPermissionPolicy(%q): got %q, orig %q", in, got, want)
		}
	}
}

func BenchmarkClosedPermissionPolicy(b *testing.B) {
	inputs := []string{"yolo", "bounded_research", "strict", "weird"}
	for i := 0; i < b.N; i++ {
		_ = closedPermissionPolicy(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigClosedPermissionPolicy(b *testing.B) {
	inputs := []string{"yolo", "bounded_research", "strict", "weird"}
	for i := 0; i < b.N; i++ {
		_ = origClosedPermissionPolicy(inputs[i%len(inputs)])
	}
}
