package comlinkbridge

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const packetTypesOraclePath = "testdata/packet_types_oracle.json"

type packetTypesOracleFixture struct {
	Version int                   `json:"version"`
	Cases   []packetTypesOracleTC `json:"cases"`
}

type packetTypesOracleTC struct {
	Bytes     []byte `json:"bytes"`
	WantValid bool   `json:"want_valid"`
	WantDark  bool   `json:"want_dark"`
}

// origPacketKindValid retains packet_types.go:87-101 verbatim.
func origPacketKindValid(k PacketKind) bool {
	switch k {
	case PacketKindWork,
		PacketKindReview,
		PacketKindAudit,
		PacketKindArtifact,
		PacketKindBundle,
		PacketKindReplLog,
		PacketKindTranscript,
		PacketKindRelease:
		return true
	default:
		return false
	}
}

// origIsDarkPacketKind retains packet_types.go:105-107 verbatim.
func origIsDarkPacketKind(k PacketKind) bool {
	return k == PacketKindTranscript || k == PacketKindReplLog
}

func packetTypesBoundaryInputs() [][]byte {
	var out [][]byte
	for _, k := range AllPacketKinds() {
		out = append(out, []byte(k))
	}
	return append(out,
		[]byte(""),
		[]byte(" "),
		[]byte("WORK"),
		[]byte("TRANSCRIPT"),
		[]byte(" transcript "),
		[]byte("repl_log\n"),
		[]byte("work\x00"),
		[]byte("transcript\xff"),
		[]byte("bogus"),
		[]byte(strings.Repeat("k", 3000)),
	)
}

func TestPacketTypesOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		inputs := packetTypesBoundaryInputs()
		cases := make([]packetTypesOracleTC, 0, len(inputs))
		for _, b := range inputs {
			k := PacketKind(b)
			cases = append(cases, packetTypesOracleTC{
				Bytes:     b,
				WantValid: k.Valid(),
				WantDark:  IsDarkPacketKind(k),
			})
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetIndent("", "  ")
		if err := enc.Encode(packetTypesOracleFixture{Version: 1, Cases: cases}); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(packetTypesOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(packetTypesOraclePath, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("generated %s: %d cases", packetTypesOraclePath, len(cases))
	}

	raw, err := os.ReadFile(packetTypesOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", packetTypesOraclePath, err)
	}
	var fix packetTypesOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", packetTypesOraclePath, err)
	}
	if len(fix.Cases) != len(packetTypesBoundaryInputs()) {
		t.Fatalf("expected %d oracle cases, got %d", len(packetTypesBoundaryInputs()), len(fix.Cases))
	}
	for i, tc := range fix.Cases {
		k := PacketKind(tc.Bytes)
		if k.Valid() != tc.WantValid || origPacketKindValid(k) != tc.WantValid {
			t.Fatalf("case %d valid mismatch", i)
		}
		if IsDarkPacketKind(k) != tc.WantDark || origIsDarkPacketKind(k) != tc.WantDark {
			t.Fatalf("case %d dark mismatch", i)
		}
	}
}

func TestPacketTypesParity(t *testing.T) {
	kinds := AllPacketKinds()
	if len(kinds) == 0 {
		t.Fatal("AllPacketKinds returned empty slice")
	}
	corpus := make([]string, len(kinds))
	for i, k := range kinds {
		corpus[i] = string(k)
		if !k.Valid() || !origPacketKindValid(k) {
			t.Fatalf("constant kind %q must be valid", k)
		}
		if IsDarkPacketKind(k) != origIsDarkPacketKind(k) {
			t.Fatalf("constant dark mismatch for %q", k)
		}
	}
	for _, b := range packetTypesBoundaryInputs() {
		k := PacketKind(b)
		if k.Valid() != origPacketKindValid(k) {
			t.Fatalf("boundary valid mismatch %q", string(b))
		}
		if IsDarkPacketKind(k) != origIsDarkPacketKind(k) {
			t.Fatalf("boundary dark mismatch %q", string(b))
		}
	}
	rng := newParityPCG(0x102)
	for i := range 2500 {
		k := PacketKind(rng.genBytes(64, corpus))
		if k.Valid() != origPacketKindValid(k) {
			t.Fatalf("generated[%d] valid mismatch %q", i, string(k))
		}
		if IsDarkPacketKind(k) != origIsDarkPacketKind(k) {
			t.Fatalf("generated[%d] dark mismatch %q", i, string(k))
		}
	}
}

func BenchmarkPacketKindValidOld(b *testing.B) {
	inputs := append(AllPacketKinds(), PacketKind("bogus"), PacketKind(""))
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = origPacketKindValid(inputs[i%len(inputs)])
	}
}

func BenchmarkPacketKindValidNew(b *testing.B) {
	inputs := append(AllPacketKinds(), PacketKind("bogus"), PacketKind(""))
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = inputs[i%len(inputs)].Valid()
	}
}

func BenchmarkIsDarkPacketKindOld(b *testing.B) {
	inputs := append(AllPacketKinds(), PacketKind("bogus"), PacketKind(""))
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = origIsDarkPacketKind(inputs[i%len(inputs)])
	}
}

func BenchmarkIsDarkPacketKindNew(b *testing.B) {
	inputs := append(AllPacketKinds(), PacketKind("bogus"), PacketKind(""))
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = IsDarkPacketKind(inputs[i%len(inputs)])
	}
}
