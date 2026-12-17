package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

const relayOraclePath = "testdata/relay_oracle.json"

type relayOracleFixture struct {
	Version int               `json:"version"`
	Cases   []relayOracleCase `json:"cases"`
}

type relayOracleCase struct {
	IsDirectHTTP bool   `json:"is_direct_http"`
	WantLabel    string `json:"want_label"`
}

// origUpstreamModeLabel retains the pre-port Go implementation verbatim.
func origUpstreamModeLabel(isDirectHTTP bool) string {
	if isDirectHTTP {
		return "direct_http"
	}
	return "comlink_v3"
}

func TestRelayOracleAndParity(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		cases := []relayOracleCase{
			{IsDirectHTTP: false, WantLabel: upstreamModeLabel(false)},
			{IsDirectHTTP: true, WantLabel: upstreamModeLabel(true)},
		}
		raw, err := json.MarshalIndent(relayOracleFixture{Version: 1, Cases: cases}, "", "  ")
		if err != nil {
			t.Fatalf("marshal oracle: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(relayOraclePath), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(relayOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatalf("write oracle: %v", err)
		}
	}

	raw, err := os.ReadFile(relayOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", relayOraclePath, err)
	}
	var fix relayOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal oracle: %v", err)
	}
	if len(fix.Cases) != 2 {
		t.Fatalf("expected 2 exhaustive oracle cases, got %d", len(fix.Cases))
	}
	for _, tc := range fix.Cases {
		if got := upstreamModeLabel(tc.IsDirectHTTP); got != tc.WantLabel {
			t.Fatalf("upstreamModeLabel(%v): got %q, want %q", tc.IsDirectHTTP, got, tc.WantLabel)
		}
		if got := origUpstreamModeLabel(tc.IsDirectHTTP); got != tc.WantLabel {
			t.Fatalf("origUpstreamModeLabel(%v): got %q, want %q", tc.IsDirectHTTP, got, tc.WantLabel)
		}
	}
}

func BenchmarkUpstreamModeLabelOld(b *testing.B) {
	for b.Loop() {
		_ = origUpstreamModeLabel(true)
	}
}

func BenchmarkUpstreamModeLabelNew(b *testing.B) {
	for b.Loop() {
		_ = upstreamModeLabel(true)
	}
}
