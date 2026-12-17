package progress

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const summaryOraclePath = "testdata/summary_oracle.json"

type summaryOracleFixture struct {
	Version int                 `json:"version"`
	Cases   []summaryOracleCase `json:"cases"`
}

type summaryOracleCase struct {
	Kind string `json:"kind"`
	Want bool   `json:"want"`
}

func origIsUserActionableAttentionKind(kind string) bool {
	k := strings.ToLower(strings.TrimSpace(kind))
	if k == "question_answered" {
		return false
	}
	return k == "pending_permission" || strings.Contains(k, "question")
}

func summaryOracleInputs() []string {
	return []string{
		"", "question_answered", "  QUESTION_ANSWERED\n",
		"pending_permission", "\tPENDING_PERMISSION ",
		"question", "ask_question", "custom_QUESTION_wait", "question_answered_extra",
		"pending_permission_extra", "deadlock", "quest\nion",
		"\xffquestion\xfe", "\xff",
		strings.Repeat("a", 2048),
		strings.Repeat("a", 2045) + "question",
		strings.Repeat("a", 2050) + "QUESTION",
	}
}

func TestSummaryDecisionOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := summaryOracleFixture{Version: 1}
		for _, in := range summaryOracleInputs() {
			fix.Cases = append(fix.Cases, summaryOracleCase{Kind: in, Want: IsUserActionableAttentionKind(in)})
		}
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(summaryOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(summaryOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := os.ReadFile(summaryOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", summaryOraclePath, err)
	}
	var fix summaryOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", summaryOraclePath, err)
	}
	if len(fix.Cases) == 0 {
		t.Fatalf("empty oracle fixture %s", summaryOraclePath)
	}
	for i, tc := range fix.Cases {
		if got := IsUserActionableAttentionKind(tc.Kind); got != tc.Want {
			t.Errorf("case[%d] %q: got %v, want %v", i, tc.Kind, got, tc.Want)
		}
	}
}

func TestSummaryDecisionParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x73756d31, 0x73756d32))
	inputs := append([]string(nil), summaryOracleInputs()...)
	bases := []string{"question_answered", "pending_permission", "question", "worker_question", "question_answered_v2", "deadlock", ""}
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
			if i%8 == 3 {
				inputs = append(inputs, strings.Repeat("q", 2044+rng.IntN(24))+"question")
			} else {
				inputs = append(inputs, strings.Repeat("x", 2048+rng.IntN(24)))
			}
		}
	}
	for _, in := range inputs {
		if got, want := IsUserActionableAttentionKind(in), origIsUserActionableAttentionKind(in); got != want {
			t.Fatalf("IsUserActionableAttentionKind(%q): got %v, orig %v", in, got, want)
		}
	}
}

func BenchmarkIsUserActionableAttentionKind(b *testing.B) {
	inputs := []string{"question_answered", "pending_permission", "worker_question", "other"}
	for i := 0; i < b.N; i++ {
		_ = IsUserActionableAttentionKind(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigIsUserActionableAttentionKind(b *testing.B) {
	inputs := []string{"question_answered", "pending_permission", "worker_question", "other"}
	for i := 0; i < b.N; i++ {
		_ = origIsUserActionableAttentionKind(inputs[i%len(inputs)])
	}
}

func TestAttentionKindInputWindows(t *testing.T) {
	const width = 64 << 10
	// A final window can equal a reserved kind without the whole input
	// matching that kind. Only the complete kind controls exact matching.
	prefix := strings.Repeat("x", width-len("question"))
	for _, tc := range []struct {
		name string
		kind string
		want bool
	}{
		{"split", strings.Repeat("x", width-1) + "Question", true},
		{"early", "question" + strings.Repeat("x", 2*width), true},
		{"late", strings.Repeat("x", 2*width) + "question", true},
		{"partial-permission", prefix + "pending_permission", false},
		{"partial-answered", prefix + "question_answered", true},
		{"invalid-separator", strings.Repeat("x", width-3) + "que\nstion", false},
	} {
		if got := IsUserActionableAttentionKind(tc.kind); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}
