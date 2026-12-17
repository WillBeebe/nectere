package activeconv

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

const advisoryModeOraclePath = "testdata/advisory_mode_oracle.json"

type advisoryModeOracleCase struct {
	Mode       AdvisoryMode `json:"mode"`
	WantEmits  bool         `json:"want_emits"`
	WantAllows bool         `json:"want_allows"`
}

func origEmitsAdvisory(m AdvisoryMode) bool {
	return m == AdvisoryWarn || m == AdvisoryAuto
}

func origAllowsAuto(m AdvisoryMode) bool {
	return m == AdvisoryAuto
}

func TestAdvisoryModeNamedDecisions(t *testing.T) {
	visible, err := AdvisoryModeEmits(AdvisoryModeEmitsInput{Rollout: "advisory"})
	if err != nil || !visible.Visible {
		t.Fatalf("advisory visibility: %+v %v", visible, err)
	}
	auto, err := AdvisoryModeAllowsAuto(AdvisoryModeAllowsAutoInput{Rollout: "advisory"})
	if err != nil || auto.Allowed {
		t.Fatalf("advisory automatic remediation: %+v %v", auto, err)
	}
	if visible.SourceSHA256() != auto.SourceSHA256() {
		t.Fatal("advisory decisions came from different sources")
	}
}

func TestAdvisoryModeOracleAndParity(t *testing.T) {
	boundary := []AdvisoryMode{
		"", AdvisoryOff, AdvisoryShadow, AdvisoryWarn, AdvisoryAuto,
		"ADVISE", "AUTO", " advisory ", "active", "off\n", "\xff\xfe",
		AdvisoryMode(make([]byte, 2050)),
	}
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		cases := make([]advisoryModeOracleCase, 0, len(boundary))
		for _, m := range boundary {
			cases = append(cases, advisoryModeOracleCase{
				Mode:       m,
				WantEmits:  origEmitsAdvisory(m),
				WantAllows: origAllowsAuto(m),
			})
		}
		raw, err := json.MarshalIndent(cases, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(advisoryModeOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(advisoryModeOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(advisoryModeOraclePath)
	if err != nil {
		t.Fatalf("missing oracle %s: %v", advisoryModeOraclePath, err)
	}
	var cases []advisoryModeOracleCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for i, tc := range cases {
		if got := tc.Mode.EmitsAdvisory(); got != tc.WantEmits {
			t.Fatalf("oracle[%d] EmitsAdvisory(%q)=%v, want %v", i, tc.Mode, got, tc.WantEmits)
		}
		if got := tc.Mode.AllowsAuto(); got != tc.WantAllows {
			t.Fatalf("oracle[%d] AllowsAuto(%q)=%v, want %v", i, tc.Mode, got, tc.WantAllows)
		}
	}

	rng := rand.New(rand.NewPCG(0x1111, 0x2222))
	pool := []string{"", "off", "shadow", "advisory", "auto", "unknown", "\xff", "\x00", "auto\n"}
	for i := range 2500 {
		var m AdvisoryMode
		if i < len(boundary) {
			m = boundary[i]
		} else if i%20 == 0 {
			b := make([]byte, 2049+rng.IntN(100))
			for j := range b {
				b[j] = byte('a' + rng.IntN(26))
			}
			m = AdvisoryMode(b)
		} else {
			m = AdvisoryMode(pool[rng.IntN(len(pool))])
		}
		if got, want := m.EmitsAdvisory(), origEmitsAdvisory(m); got != want {
			t.Fatalf("parity[%d] EmitsAdvisory(%q)=%v, want %v", i, m, got, want)
		}
		if got, want := m.AllowsAuto(), origAllowsAuto(m); got != want {
			t.Fatalf("parity[%d] AllowsAuto(%q)=%v, want %v", i, m, got, want)
		}
	}
}

func BenchmarkEmitsAdvisory_Old(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = origEmitsAdvisory(AdvisoryAuto)
	}
}

func BenchmarkEmitsAdvisory_New(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = AdvisoryAuto.EmitsAdvisory()
	}
}

func BenchmarkAllowsAuto_Old(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = origAllowsAuto(AdvisoryAuto)
	}
}

func BenchmarkAllowsAuto_New(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = AdvisoryAuto.AllowsAuto()
	}
}
