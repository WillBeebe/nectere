package telemetry

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const usageKeyOraclePath = "testdata/usage_key_oracle.json"

type usageKeyOracleCase struct {
	Event string `json:"event"`
	Want  bool   `json:"want"`
}

func origUsageKey(event string) bool {
	switch event {
	case "portus_compute_ok", "portus_compute_error", "portus_report_ok", "portus_report_error",
		"portus_publish_ok", "portus_publish_error", "portus_resumed_bytes", "portus_resumed_ok",
		"testis_ok", "testis_error", "forum_ok", "forum_error", "concordia_ok", "concordia_error",
		"speculum_outputs", "speculum_receipts", "compute_inline_ok", "compute_detached_ok", "speculum_verified":
		return true
	}
	return false
}

func TestUsageKeyOracleAndParity(t *testing.T) {
	boundary := []string{
		"", "portus_compute_ok", "portus_compute_error", "portus_report_ok", "portus_report_error",
		"portus_publish_ok", "portus_publish_error", "portus_resumed_bytes", "portus_resumed_ok",
		"testis_ok", "testis_error", "forum_ok", "forum_error", "concordia_ok", "concordia_error",
		"speculum_outputs", "speculum_receipts", "compute_inline_ok", "compute_detached_ok", "speculum_verified",
		"unknown_key", "\xff", strings.Repeat("a", 2050),
	}
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		cases := make([]usageKeyOracleCase, 0, len(boundary))
		for _, e := range boundary {
			cases = append(cases, usageKeyOracleCase{Event: e, Want: origUsageKey(e)})
		}
		raw, err := json.MarshalIndent(cases, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(usageKeyOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(usageKeyOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(usageKeyOraclePath)
	if err != nil {
		t.Fatalf("missing oracle %s: %v", usageKeyOraclePath, err)
	}
	var cases []usageKeyOracleCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for i, tc := range cases {
		if got := usageKey(tc.Event); got != tc.Want {
			t.Fatalf("oracle[%d] (%q)=%v, want %v", i, tc.Event, got, tc.Want)
		}
	}

	rng := rand.New(rand.NewPCG(0x4321, 0x8765))
	for i := range 2500 {
		e := boundary[rng.IntN(len(boundary))]
		if got, want := usageKey(e), origUsageKey(e); got != want {
			t.Fatalf("parity[%d] (%q)=%v, want %v", i, e, got, want)
		}
	}
}

func BenchmarkUsageKey_Old(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = origUsageKey("speculum_verified")
	}
}

func BenchmarkUsageKey_New(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = usageKey("speculum_verified")
	}
}
