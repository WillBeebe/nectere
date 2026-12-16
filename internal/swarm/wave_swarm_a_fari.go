package swarm

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	// waveAMaxFariTextBytes matches limits.V1.LiteralBytes (2,048 printable ASCII
	// bytes) enforced by generated Fari 2 Go string-input encoders.
	waveAMaxFariTextBytes = 2048
	// waveAChunkOverlap exceeds the longest substring keyword across wave_swarm_a
	// Fari programs (15 bytes for "accord-compiler" / "accord_compiler") so
	// overlapping 2,048-byte windows never split a match across a chunk boundary.
	waveAChunkOverlap = 32
	// waveAInvalidSentinel is a printable ASCII string distinct from "" that never
	// equals any exact-match literal in wave_swarm_a Fari tables, allowing the Fari
	// wildcard row to select the default for over-long or non-printable inputs.
	waveAInvalidSentinel = "!"
)

func waveAExactASCII(s string) string {
	if len(s) > waveAMaxFariTextBytes {
		return waveAInvalidSentinel
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			return waveAInvalidSentinel
		}
	}
	return s
}

// waveAFoldASCIIExact maps s into an ASCII-lowercase printable string such that
// result == target iff strings.EqualFold(s, target) for every printable ASCII
// lowercase target literal (including Unicode SimpleFold partners U+017F 'ſ' <-> 's'
// and U+212A 'K' <-> 'k', without conflating U+0130 'İ' with 'i').
func waveAFoldASCIIExact(s string) string {
	if len(s) > waveAMaxFariTextBytes*3 {
		return waveAInvalidSentinel
	}
	ascii, hasUpper := true, false
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b >= 0x80 || b < 0x20 || b == 0x7f {
			ascii = false
			break
		}
		if b >= 'A' && b <= 'Z' {
			hasUpper = true
		}
	}
	if ascii {
		if len(s) > waveAMaxFariTextBytes {
			return waveAInvalidSentinel
		}
		if !hasUpper {
			return s
		}
		return strings.ToLower(s)
	}
	buf := make([]byte, 0, len(s))
	for i := 0; i < len(s); {
		if b := s[i]; b < 0x80 {
			if b < 0x20 || b == 0x7f {
				return waveAInvalidSentinel
			}
			if b >= 'A' && b <= 'Z' {
				b += 'a' - 'A'
			}
			buf = append(buf, b)
			i++
		} else {
			r, sz := utf8.DecodeRuneInString(s[i:])
			if r == utf8.RuneError && sz == 1 {
				return waveAInvalidSentinel
			}
			var mapped byte
			for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
				if f >= 'a' && f <= 'z' {
					mapped = byte(f)
					break
				}
			}
			if mapped == 0 {
				return waveAInvalidSentinel
			}
			buf = append(buf, mapped)
			i += sz
		}
		if len(buf) > waveAMaxFariTextBytes {
			return waveAInvalidSentinel
		}
	}
	return string(buf)
}

func waveASanitizeSub(s string) string {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			b := make([]byte, len(s))
			copy(b, s[:i])
			for j := i; j < len(s); j++ {
				if s[j] < 0x20 || s[j] > 0x7e {
					b[j] = '|'
				} else {
					b[j] = s[j]
				}
			}
			return string(b)
		}
	}
	return s
}

func waveAForEachChunk(s string, fn func(chunk string) bool) {
	step := waveAMaxFariTextBytes - waveAChunkOverlap
	for start := 0; start < len(s); start += step {
		end := start + waveAMaxFariTextBytes
		if end >= len(s) {
			fn(s[start:])
			return
		}
		if !fn(s[start:end]) {
			return
		}
	}
}
