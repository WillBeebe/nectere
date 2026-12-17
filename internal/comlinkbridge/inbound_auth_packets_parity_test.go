package comlinkbridge

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const inboundAuthPacketsOraclePath = "testdata/inbound_auth_packets_oracle.json"

type inboundAuthPacketsOracleFixture struct {
	Version int                            `json:"version"`
	Cases   []inboundAuthPacketsOracleCase `json:"cases"`
}

type inboundAuthPacketsOracleCase struct {
	Bytes []byte `json:"bytes"`
	Want  bool   `json:"want"`
}

// origIsRemoteArtifactPacketKind retains inbound_auth_packets.go:383-390 verbatim.
func origIsRemoteArtifactPacketKind(kind PacketKind) bool {
	switch kind {
	case PacketKindWork, PacketKindReview, PacketKindBundle, PacketKindReplLog:
		return true
	default:
		return false
	}
}

func inboundAuthPacketsBoundaryInputs() []PacketKind {
	out := append([]PacketKind(nil), AllPacketKinds()...)
	return append(out,
		"",
		"WORK",
		" work ",
		"repl_log\n",
		"work\x00",
		"review\xff",
		"unknown",
		PacketKind(strings.Repeat("x", 3000)),
	)
}

func TestInboundAuthPacketsOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		inputs := inboundAuthPacketsBoundaryInputs()
		cases := make([]inboundAuthPacketsOracleCase, 0, len(inputs))
		for _, k := range inputs {
			cases = append(cases, inboundAuthPacketsOracleCase{
				Bytes: []byte(k),
				Want:  IsRemoteArtifactPacketKind(k),
			})
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetIndent("", "  ")
		if err := enc.Encode(inboundAuthPacketsOracleFixture{Version: 1, Cases: cases}); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(inboundAuthPacketsOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(inboundAuthPacketsOraclePath, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("generated %s: %d cases", inboundAuthPacketsOraclePath, len(cases))
	}

	raw, err := os.ReadFile(inboundAuthPacketsOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", inboundAuthPacketsOraclePath, err)
	}
	var fix inboundAuthPacketsOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", inboundAuthPacketsOraclePath, err)
	}
	if len(fix.Cases) != len(inboundAuthPacketsBoundaryInputs()) {
		t.Fatalf("expected %d oracle cases, got %d", len(inboundAuthPacketsBoundaryInputs()), len(fix.Cases))
	}
	for i, tc := range fix.Cases {
		k := PacketKind(tc.Bytes)
		if got := IsRemoteArtifactPacketKind(k); got != tc.Want {
			t.Fatalf("case %d (%q): got %v want %v", i, string(tc.Bytes), got, tc.Want)
		}
		if got := origIsRemoteArtifactPacketKind(k); got != tc.Want {
			t.Fatalf("orig case %d (%q): got %v want %v", i, string(tc.Bytes), got, tc.Want)
		}
	}
}

func TestInboundAuthPacketsParity(t *testing.T) {
	kinds := AllPacketKinds()
	corpus := make([]string, len(kinds))
	for i, k := range kinds {
		corpus[i] = string(k)
		if IsRemoteArtifactPacketKind(k) != origIsRemoteArtifactPacketKind(k) {
			t.Fatalf("constant mismatch %q", k)
		}
	}
	for _, k := range inboundAuthPacketsBoundaryInputs() {
		if IsRemoteArtifactPacketKind(k) != origIsRemoteArtifactPacketKind(k) {
			t.Fatalf("boundary mismatch %q", k)
		}
	}
	rng := newParityPCG(0x104)
	for i := range 2500 {
		k := PacketKind(rng.genBytes(64, corpus))
		if IsRemoteArtifactPacketKind(k) != origIsRemoteArtifactPacketKind(k) {
			t.Fatalf("generated[%d] mismatch %q", i, string(k))
		}
	}
}

func BenchmarkIsRemoteArtifactPacketKindOld(b *testing.B) {
	inputs := append(AllPacketKinds(), PacketKind("unknown"), PacketKind(""))
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = origIsRemoteArtifactPacketKind(inputs[i%len(inputs)])
	}
}

func BenchmarkIsRemoteArtifactPacketKindNew(b *testing.B) {
	inputs := append(AllPacketKinds(), PacketKind("unknown"), PacketKind(""))
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = IsRemoteArtifactPacketKind(inputs[i%len(inputs)])
	}
}
