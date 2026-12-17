package swarm

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

func loadOrUpdateWaveBOracle[T any](t *testing.T, filename string, build func() []T) []T {
	t.Helper()
	path := filepath.Join("testdata", filename)
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		cases := build()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		raw, err := json.MarshalIndent(cases, "", "  ")
		if err != nil {
			t.Fatalf("marshal oracle %s: %v", path, err)
		}
		raw = append(raw, '\n')
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatalf("write oracle %s: %v", path, err)
		}
		return cases
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("missing or unreadable oracle %s: %v", path, err)
	}
	var cases []T
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatalf("unmarshal oracle %s: %v", path, err)
	}
	if len(cases) == 0 {
		t.Fatalf("oracle %s is empty", path)
	}
	return cases
}

func waveBEdgeAndFuzzStrings(rng *rand.Rand, seeds []string, count int) []string {
	seps := []string{"", " ", "  ", "\t", "\n", "\r\n", "\u00a0", "\u2003", "\ufeff"}
	suffixes := []string{"", " ", "x", "-v2", "_alt", "|", "\"", "\\", "\x00", "\xff", "\xfe\xff", "\xc3\x28", "café", "\u017f", "\u212a", "\u0130"}
	out := make([]string, 0, len(seeds)*2+count+16)
	out = append(out,
		"",
		" ",
		"\t\n\r",
		"\u00a0",
		"\u2003",
		"\xff",
		"\xfe\xff",
		"\x80\x81",
		"\xc3\x28",
		"\x00",
		"|",
		"\"",
		"\\",
		string(makeASCIIRepeat('a', 2047)),
		string(makeASCIIRepeat('a', 2048)),
		string(makeASCIIRepeat('a', 2049)),
		string(makeASCIIRepeat('x', 4500)),
	)
	for _, s := range seeds {
		out = append(out, s)
		if len(s) > 0 {
			out = append(out, s+string(makeASCIIRepeat('z', 2100)))
		}
	}
	for len(out) < count {
		kind := rng.IntN(6)
		switch kind {
		case 0:
			base := seeds[rng.IntN(len(seeds))]
			out = append(out, seps[rng.IntN(len(seps))]+mutateCase(rng, base)+seps[rng.IntN(len(seps))]+suffixes[rng.IntN(len(suffixes))])
		case 1:
			base := seeds[rng.IntN(len(seeds))]
			out = append(out, mutateCase(rng, base))
		case 2:
			n := 1 + rng.IntN(48)
			buf := make([]byte, n)
			for i := range buf {
				if rng.IntN(8) == 0 {
					buf[i] = byte(128 + rng.IntN(128))
				} else {
					buf[i] = byte(32 + rng.IntN(95))
				}
			}
			out = append(out, string(buf))
		case 3:
			base := seeds[rng.IntN(len(seeds))]
			preLen := rng.IntN(2600)
			postLen := rng.IntN(400)
			out = append(out, string(makeASCIIRepeat('p', preLen))+mutateCase(rng, base)+string(makeASCIIRepeat('q', postLen)))
		case 4:
			base := seeds[rng.IntN(len(seeds))]
			if len(base) > 1 {
				cut := 1 + rng.IntN(len(base)-1)
				out = append(out, base[:cut]+"|"+base[cut:])
			} else {
				out = append(out, base+"\xff")
			}
		default:
			base := seeds[rng.IntN(len(seeds))]
			out = append(out, base[:min(len(base), 2048)]+"\x00"+suffixes[rng.IntN(len(suffixes))])
		}
	}
	return out
}

func makeASCIIRepeat(ch byte, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = ch
	}
	return b
}

func mutateCase(rng *rand.Rand, s string) string {
	b := []byte(s)
	for i := range b {
		if b[i] >= 'a' && b[i] <= 'z' && rng.IntN(3) == 0 {
			b[i] -= 'a' - 'A'
		} else if b[i] >= 'A' && b[i] <= 'Z' && rng.IntN(3) == 0 {
			b[i] += 'a' - 'A'
		}
	}
	return string(b)
}
