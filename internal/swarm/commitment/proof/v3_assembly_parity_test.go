package proof

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

const v3AssemblyOraclePath = "testdata/v3_assembly_oracle.json"

type v3AssemblyOracleFixture struct {
	Version  int                   `json:"version"`
	Privacy  []v3PrivacyOracleCase `json:"privacy"`
	Severity []v3SevOracleCase     `json:"severity"`
}

type v3PrivacyOracleCase struct {
	Privacy string `json:"privacy"`
	Want    bool   `json:"want"`
}

type v3SevOracleCase struct {
	Severity string `json:"severity"`
	Dissent  bool   `json:"dissent"`
	Want     string `json:"want"`
}

func origIsV3AccordPrivacy(p nex.BallotPrivacy) bool {
	return p == BallotPrivacyTwoPhaseSealed || p == BallotPrivacyThresholdPaillier
}

func origNormalizeReviewSeverity(severity nex.ReviewSeverity, dissent bool) nex.ReviewSeverity {
	if severity != "" {
		return severity
	}
	if dissent {
		return nex.SeverityBlocking
	}
	return nex.SeverityAdvisory
}

func TestV3AssemblyOracle(t *testing.T) {
	privInputs := []string{
		"", "two_phase_sealed", "threshold_paillier", "public", "sealed",
		"TWO_PHASE_SEALED", " two_phase_sealed", "\xff", "bad\xfe",
		strings.Repeat("p", 2048), strings.Repeat("p", 2049),
	}
	sevInputs := []struct {
		s string
		d bool
	}{
		{"", false},
		{"", true},
		{"blocking", false},
		{"blocking", true},
		{"advisory", false},
		{"advisory", true},
		{"custom", false},
		{"custom", true},
		{" ", false},
		{"\xff", true},
		{strings.Repeat("s", 2049), false},
	}
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		fix := v3AssemblyOracleFixture{Version: 1}
		for _, p := range privInputs {
			fix.Privacy = append(fix.Privacy, v3PrivacyOracleCase{Privacy: p, Want: IsV3AccordPrivacy(nex.BallotPrivacy(p))})
		}
		for _, tc := range sevInputs {
			fix.Severity = append(fix.Severity, v3SevOracleCase{
				Severity: tc.s,
				Dissent:  tc.d,
				Want:     string(NormalizeReviewSeverity(nex.ReviewSeverity(tc.s), tc.d)),
			})
		}
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(v3AssemblyOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(v3AssemblyOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	raw, err := os.ReadFile(v3AssemblyOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", v3AssemblyOraclePath, err)
	}
	var fix v3AssemblyOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", v3AssemblyOraclePath, err)
	}
	if len(fix.Privacy) == 0 || len(fix.Severity) == 0 {
		t.Fatalf("empty oracle fixture %s", v3AssemblyOraclePath)
	}
	for i, tc := range fix.Privacy {
		if got := IsV3AccordPrivacy(nex.BallotPrivacy(tc.Privacy)); got != tc.Want {
			t.Errorf("privacy[%d] %q: got %v, want %v", i, tc.Privacy, got, tc.Want)
		}
	}
	for i, tc := range fix.Severity {
		if got := string(NormalizeReviewSeverity(nex.ReviewSeverity(tc.Severity), tc.Dissent)); got != tc.Want {
			t.Errorf("severity[%d] (%q,%v): got %q, want %q", i, tc.Severity, tc.Dissent, got, tc.Want)
		}
	}
}

func TestV3AssemblyParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x76336131, 0x76336132))
	privBases := []string{"two_phase_sealed", "threshold_paillier", "public", "sealed_paillier", ""}
	sevBases := []string{"", "blocking", "advisory", "custom", " "}
	for i := 0; i < 2200; i++ {
		var p, s string
		switch i % 4 {
		case 0:
			p = privBases[rng.IntN(len(privBases))]
			s = sevBases[rng.IntN(len(sevBases))]
		case 1:
			p = " " + privBases[rng.IntN(len(privBases))]
			s = strings.ToUpper(sevBases[rng.IntN(len(sevBases))])
		case 2:
			buf := make([]byte, rng.IntN(24)+1)
			for j := range buf {
				buf[j] = byte(rng.IntN(256))
			}
			p = string(buf)
			s = string(buf)
		default:
			p = strings.Repeat("x", 2045+rng.IntN(32))
			s = strings.Repeat("y", 2045+rng.IntN(32))
		}
		d := i%2 == 0
		if got, want := IsV3AccordPrivacy(nex.BallotPrivacy(p)), origIsV3AccordPrivacy(nex.BallotPrivacy(p)); got != want {
			t.Fatalf("IsV3AccordPrivacy(%q): got %v, orig %v", p, got, want)
		}
		if got, want := NormalizeReviewSeverity(nex.ReviewSeverity(s), d), origNormalizeReviewSeverity(nex.ReviewSeverity(s), d); got != want {
			t.Fatalf("NormalizeReviewSeverity(%q,%v): got %q, orig %q", s, d, got, want)
		}
	}
}

func BenchmarkIsV3AccordPrivacy(b *testing.B) {
	inputs := []nex.BallotPrivacy{BallotPrivacyTwoPhaseSealed, BallotPrivacyThresholdPaillier, "public", ""}
	for i := 0; i < b.N; i++ {
		_ = IsV3AccordPrivacy(inputs[i%len(inputs)])
	}
}

func BenchmarkOrigIsV3AccordPrivacy(b *testing.B) {
	inputs := []nex.BallotPrivacy{BallotPrivacyTwoPhaseSealed, BallotPrivacyThresholdPaillier, "public", ""}
	for i := 0; i < b.N; i++ {
		_ = origIsV3AccordPrivacy(inputs[i%len(inputs)])
	}
}

func BenchmarkNormalizeReviewSeverity(b *testing.B) {
	sevs := []nex.ReviewSeverity{"", nex.SeverityBlocking, "custom"}
	for i := 0; i < b.N; i++ {
		_ = NormalizeReviewSeverity(sevs[i%len(sevs)], i%2 == 0)
	}
}

func BenchmarkOrigNormalizeReviewSeverity(b *testing.B) {
	sevs := []nex.ReviewSeverity{"", nex.SeverityBlocking, "custom"}
	for i := 0; i < b.N; i++ {
		_ = origNormalizeReviewSeverity(sevs[i%len(sevs)], i%2 == 0)
	}
}
