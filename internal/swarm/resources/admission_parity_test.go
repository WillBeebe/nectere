package resources

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const admissionOraclePath = "testdata/admission_oracle.json"

type admissionOracleFixture struct {
	Version int                      `json:"version"`
	Family  []admissionStrOracleCase `json:"family"`
	Unit    []admissionStrOracleCase `json:"unit"`
}

type admissionStrOracleCase struct {
	Input string `json:"input"`
	Want  string `json:"want"`
}

func origNormalizeFamily(family string) string {
	switch f := strings.ToLower(strings.TrimSpace(family)); f {
	case "google", "anthropic", "openai":
		return f
	default:
		return ""
	}
}

func origIs3PFamily(family string) bool {
	switch strings.ToLower(strings.TrimSpace(family)) {
	case "anthropic", "claude", "openai", "gpt", "codex", "astra", "sol":
		return true
	default:
		return false
	}
}

func origInferUnitFromBucketID(bid string) string {
	if strings.Contains(strings.ToLower(strings.TrimSpace(bid)), "wtu") {
		return "WTU"
	}
	return "calls"
}

func admissionOracleInputs() []string {
	return []string{
		"", "google", "anthropic", " GOOGLE ", "\tAnthropic\n", "openai", "composer",
		"wtu", "WTU", "bucket-wtu-1", "wt\nu", "calls", "\xff", "google\xfe",
		strings.Repeat("a", 2048),
		strings.Repeat("a", 2046) + "wtu",
		strings.Repeat("a", 2050) + "WTU",
		strings.Repeat("g", 2049),
	}
}

func TestAdmissionDecisionOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := admissionOracleFixture{Version: 1}
		for _, in := range admissionOracleInputs() {
			fix.Family = append(fix.Family, admissionStrOracleCase{Input: in, Want: NormalizeFamily(in)})
			fix.Unit = append(fix.Unit, admissionStrOracleCase{Input: in, Want: inferUnitFromBucketID(in)})
		}
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(admissionOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(admissionOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := os.ReadFile(admissionOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", admissionOraclePath, err)
	}
	var fix admissionOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", admissionOraclePath, err)
	}
	if len(fix.Family) == 0 || len(fix.Unit) == 0 {
		t.Fatalf("empty oracle fixture %s", admissionOraclePath)
	}
	for i, tc := range fix.Family {
		if got := NormalizeFamily(tc.Input); got != tc.Want {
			t.Errorf("family[%d] %q: got %q, want %q", i, tc.Input, got, tc.Want)
		}
	}
	for i, tc := range fix.Unit {
		if got := inferUnitFromBucketID(tc.Input); got != tc.Want {
			t.Errorf("unit[%d] %q: got %q, want %q", i, tc.Input, got, tc.Want)
		}
	}
}

func TestAdmissionDecisionParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x61646d31, 0x61646d32))
	inputs := append([]string(nil), admissionOracleInputs()...)
	bases := []string{"google", "anthropic", "openai", "wtu", "WTU-3p", "gemini-calls", ""}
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
				inputs = append(inputs, strings.Repeat("a", 2046+rng.IntN(24))+"wtu")
			} else {
				inputs = append(inputs, strings.Repeat("a", 2048+rng.IntN(24)))
			}
		}
	}
	for _, in := range inputs {
		if got, want := NormalizeFamily(in), origNormalizeFamily(in); got != want {
			t.Fatalf("NormalizeFamily(%q): got %q, orig %q", in, got, want)
		}
		if got, want := Is3PFamily(in), origIs3PFamily(in); got != want {
			t.Fatalf("Is3PFamily(%q): got %v, orig %v", in, got, want)
		}
		if got, want := inferUnitFromBucketID(in), origInferUnitFromBucketID(in); got != want {
			t.Fatalf("inferUnitFromBucketID(%q): got %q, orig %q", in, got, want)
		}
	}
}

func BenchmarkNormalizeFamily(b *testing.B) {
	inputs := []string{"google", " ANTHROPIC ", "openai", ""}
	for i := 0; i < b.N; i++ {
		_ = NormalizeFamily(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigNormalizeFamily(b *testing.B) {
	inputs := []string{"google", " ANTHROPIC ", "openai", ""}
	for i := 0; i < b.N; i++ {
		_ = origNormalizeFamily(inputs[i%len(inputs)])
	}
}

func BenchmarkInferUnitFromBucketID(b *testing.B) {
	inputs := []string{"anthropic-wtu", "google-gemini-pro", "WTU", ""}
	for i := 0; i < b.N; i++ {
		_ = inferUnitFromBucketID(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigInferUnitFromBucketID(b *testing.B) {
	inputs := []string{"anthropic-wtu", "google-gemini-pro", "WTU", ""}
	for i := 0; i < b.N; i++ {
		_ = origInferUnitFromBucketID(inputs[i%len(inputs)])
	}
}

func TestBucketUnitInputWindows(t *testing.T) {
	const width = 64 << 10
	for _, tc := range []struct{ name, bucket, want string }{
		{"split", strings.Repeat("a", width-1) + "Wtu", "WTU"},
		{"early", "WTU" + strings.Repeat("a", 2*width), "WTU"},
		{"late", strings.Repeat("a", 2*width) + "wtu", "WTU"},
		{"invalid-separator", strings.Repeat("a", width-1) + "w\ntu", "calls"},
	} {
		if got := inferUnitFromBucketID(tc.bucket); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}
