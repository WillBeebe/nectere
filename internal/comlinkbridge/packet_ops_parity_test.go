package comlinkbridge

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const packetOpsOraclePath = "testdata/packet_ops_oracle.json"

type packetOpsOracleFixture struct {
	Version int                 `json:"version"`
	Cases   []packetOpsOracleTC `json:"cases"`
}

type packetOpsOracleTC struct {
	Bytes []byte `json:"bytes"`
	Want  bool   `json:"want"`
}

// origIsPacketOp retains packet_ops.go:52-64 verbatim.
func origIsPacketOp(op string) bool {
	switch op {
	case OpPacketManifest,
		OpPacketData,
		OpPacketHave,
		OpPacketWant,
		OpPacketAck,
		OpPacketSeal:
		return true
	default:
		return false
	}
}

func packetOpsBoundaryInputs() [][]byte {
	var out [][]byte
	for _, op := range AllPacketOps() {
		out = append(out, []byte(op))
	}
	return append(out,
		[]byte(""),
		[]byte(" "),
		[]byte("PACKET_DATA"),
		[]byte(" packet_data "),
		[]byte("packet_data\n"),
		[]byte("packet_data\x00"),
		[]byte("packet_data\xff"),
		[]byte("packet_unknown"),
		[]byte(strings.Repeat("p", 3000)),
	)
}

func TestPacketOpsOracle(t *testing.T) {
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		inputs := packetOpsBoundaryInputs()
		cases := make([]packetOpsOracleTC, 0, len(inputs))
		for _, b := range inputs {
			cases = append(cases, packetOpsOracleTC{Bytes: b, Want: IsPacketOp(string(b))})
		}
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetIndent("", "  ")
		if err := enc.Encode(packetOpsOracleFixture{Version: 1, Cases: cases}); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(packetOpsOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(packetOpsOraclePath, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("generated %s: %d cases", packetOpsOraclePath, len(cases))
	}

	raw, err := os.ReadFile(packetOpsOraclePath)
	if err != nil {
		t.Fatalf("read oracle %s: %v", packetOpsOraclePath, err)
	}
	var fix packetOpsOracleFixture
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatalf("unmarshal %s: %v", packetOpsOraclePath, err)
	}
	if len(fix.Cases) != len(packetOpsBoundaryInputs()) {
		t.Fatalf("expected %d oracle cases, got %d", len(packetOpsBoundaryInputs()), len(fix.Cases))
	}
	for i, tc := range fix.Cases {
		op := string(tc.Bytes)
		if got := IsPacketOp(op); got != tc.Want {
			t.Fatalf("case %d: got %v want %v", i, got, tc.Want)
		}
		if got := origIsPacketOp(op); got != tc.Want {
			t.Fatalf("orig case %d: got %v want %v", i, got, tc.Want)
		}
	}
}

type parityPCG32 uint64

func newParityPCG(seed uint64) parityPCG32 {
	if seed == 0 {
		seed = 0x853c49e6748fea9b
	}
	return parityPCG32(seed)
}

func (p *parityPCG32) nextU32() uint32 {
	*p = *p*6364136223846793005 + 1442695040888963407
	x := uint32(((*p >> 18) ^ *p) >> 27)
	rot := uint32(*p >> 59)
	return (x >> rot) | (x << ((-rot) & 31))
}

func (p *parityPCG32) nextU64() uint64 {
	return (uint64(p.nextU32()) << 32) | uint64(p.nextU32())
}

func (p *parityPCG32) nextIntN(n int) int {
	if n <= 0 {
		return 0
	}
	return int(p.nextU32() % uint32(n))
}

func (p *parityPCG32) genBytes(maxLen int, corpus []string) []byte {
	switch p.nextIntN(10) {
	case 0:
		return nil
	case 1:
		return []byte{}
	case 2:
		if len(corpus) > 0 {
			s := corpus[p.nextIntN(len(corpus))]
			if p.nextIntN(2) == 0 {
				return []byte(strings.ToUpper(s))
			}
			return []byte(" \t" + s + "\n ")
		}
	case 3:
		n := 2049 + p.nextIntN(1024)
		buf := make([]byte, n)
		for i := range buf {
			buf[i] = byte('a' + p.nextIntN(26))
		}
		if len(corpus) > 0 && p.nextIntN(2) == 0 {
			tok := corpus[p.nextIntN(len(corpus))]
			switch p.nextIntN(3) {
			case 0:
				copy(buf, tok)
			case 1:
				if len(tok)+2030 < n {
					copy(buf[2030:], tok)
				}
			case 2:
				if len(tok) < n {
					copy(buf[n-len(tok):], tok)
				}
			}
		}
		return buf
	case 4:
		bad := []byte{0xff, 0xfe, 0x00, 0x01, 0x7f, 0x80, '\n', '\r', '\t'}
		if len(corpus) > 0 && p.nextIntN(2) == 0 {
			tok := corpus[p.nextIntN(len(corpus))]
			if len(tok) > 1 && p.nextIntN(2) == 0 {
				mid := len(tok) / 2
				out := make([]byte, 0, len(tok)+1)
				out = append(out, tok[:mid]...)
				out = append(out, bad[p.nextIntN(len(bad))])
				out = append(out, tok[mid:]...)
				return out
			}
			out := make([]byte, 0, len(tok)+4)
			out = append(out, tok...)
			out = append(out, bad[p.nextIntN(len(bad))])
			return out
		}
		out := make([]byte, 1+p.nextIntN(8))
		for i := range out {
			out[i] = bad[p.nextIntN(len(bad))]
		}
		return out
	case 5:
		if len(corpus) > 0 {
			s := corpus[p.nextIntN(len(corpus))]
			out := make([]byte, 0, len(s)+6)
			if p.nextIntN(2) == 0 {
				out = append(out, "\u00a0 "...)
			}
			for _, ch := range s {
				if p.nextIntN(2) == 0 && ch >= 'a' && ch <= 'z' {
					ch -= 32
				}
				out = append(out, byte(ch))
			}
			if p.nextIntN(2) == 0 {
				out = append(out, "\u2003"...)
			}
			return out
		}
	}
	n := p.nextIntN(maxLen)
	buf := make([]byte, n)
	for i := range buf {
		if p.nextIntN(5) == 0 {
			buf[i] = byte(p.nextIntN(256))
		} else {
			buf[i] = byte(0x20 + p.nextIntN(0x7e-0x20+1))
		}
	}
	return buf
}

var (
	parityBenchBoolSink   bool
	parityBenchIntSink    int
	parityBenchStringSink string
)

func TestPacketOpsParity(t *testing.T) {
	allOps := AllPacketOps()
	if len(allOps) == 0 {
		t.Fatal("AllPacketOps returned empty slice")
	}
	for _, op := range allOps {
		if !IsPacketOp(op) || !origIsPacketOp(op) {
			t.Fatalf("constant %q must be accepted", op)
		}
	}
	for _, b := range packetOpsBoundaryInputs() {
		op := string(b)
		if got, want := IsPacketOp(op), origIsPacketOp(op); got != want {
			t.Fatalf("boundary mismatch %q: got %v want %v", op, got, want)
		}
	}
	rng := newParityPCG(0x101)
	for i := range 2500 {
		op := string(rng.genBytes(64, allOps))
		if got, want := IsPacketOp(op), origIsPacketOp(op); got != want {
			t.Fatalf("generated[%d] mismatch %q: got %v want %v", i, op, got, want)
		}
	}
}

func BenchmarkIsPacketOpOld(b *testing.B) {
	inputs := AllPacketOps()
	inputs = append(inputs, "unknown_op", "")
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = origIsPacketOp(inputs[i%len(inputs)])
	}
}

func BenchmarkIsPacketOpNew(b *testing.B) {
	inputs := AllPacketOps()
	inputs = append(inputs, "unknown_op", "")
	for i := 0; b.Loop(); i++ {
		parityBenchBoolSink = IsPacketOp(inputs[i%len(inputs)])
	}
}
