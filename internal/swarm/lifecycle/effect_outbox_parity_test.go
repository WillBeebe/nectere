package lifecycle

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const effectOutboxOraclePath = "testdata/effect_outbox_oracle.json"

type effectOutboxOracleFixture struct {
	Version int                      `json:"version"`
	Cases   []effectOutboxOracleCase `json:"cases"`
}

type effectOutboxOracleCase struct {
	NS   string `json:"ns"`
	Want bool   `json:"want"`
}

func origIsValidEffectNamespace(ns string) bool {
	switch NormalizeEffectNamespace(ns) {
	case EffectNamespaceBlackboard,
		EffectNamespaceAccordActuation,
		EffectNamespaceComlinkDispatch,
		EffectNamespaceWebhook,
		EffectNamespaceCI,
		EffectNamespaceRelease,
		EffectNamespaceGitPush:
		return true
	default:
		return false
	}
}

func effectOutboxOracleInputs() []string {
	return []string{
		"", "blackboard", "accord_actuation", "comlink_dispatch", "webhook", "ci", "release", "git_push",
		" BLACKBOARD ", "\tWebhook\n", "CI", "unknown", "git-push",
		"\xff", "webhook\xfe", strings.Repeat("a", 2048), strings.Repeat("a", 2049),
	}
}

func TestEffectOutboxDecisionOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := effectOutboxOracleFixture{Version: 1}
		for _, in := range effectOutboxOracleInputs() {
			fix.Cases = append(fix.Cases, effectOutboxOracleCase{NS: in, Want: IsValidEffectNamespace(in)})
		}
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(effectOutboxOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(effectOutboxOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := os.ReadFile(effectOutboxOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", effectOutboxOraclePath, err)
	}
	var fix effectOutboxOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", effectOutboxOraclePath, err)
	}
	if len(fix.Cases) == 0 {
		t.Fatalf("empty oracle fixture %s", effectOutboxOraclePath)
	}
	for i, tc := range fix.Cases {
		if got := IsValidEffectNamespace(tc.NS); got != tc.Want {
			t.Errorf("case[%d] %q: got %v, want %v", i, tc.NS, got, tc.Want)
		}
	}
}

func TestEffectOutboxDecisionParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x65666631, 0x65666632))
	inputs := append([]string(nil), effectOutboxOracleInputs()...)
	bases := []string{"blackboard", "accord_actuation", "comlink_dispatch", "webhook", "ci", "release", "git_push", "other", ""}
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
		if got, want := IsValidEffectNamespace(in), origIsValidEffectNamespace(in); got != want {
			t.Fatalf("IsValidEffectNamespace(%q): got %v, orig %v", in, got, want)
		}
	}
}

func BenchmarkIsValidEffectNamespace(b *testing.B) {
	inputs := []string{"webhook", "git_push", "unknown", " CI "}
	for i := 0; i < b.N; i++ {
		_ = IsValidEffectNamespace(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigIsValidEffectNamespace(b *testing.B) {
	inputs := []string{"webhook", "git_push", "unknown", " CI "}
	for i := 0; i < b.N; i++ {
		_ = origIsValidEffectNamespace(inputs[i%len(inputs)])
	}
}
