// Package faritext adapts host strings to Fari 2 printable ASCII inputs.
package faritext

import (
	"strings"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/faricore/limits"
)

// Exact prepares an exact-match keyword. Anything longer than a source literal
// or outside printable ASCII cannot match. Reserve "!" for the wildcard case,
// since some policies give the empty string its own meaning.
func Exact(s string) string {
	if len(s) > limits.V1.LiteralBytes {
		return "!"
	}
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			return "!"
		}
	}
	return s
}

// Keyword applies Go's Unicode trim and lowercase rules before exact matching.
func Keyword(s string) string {
	return Exact(strings.ToLower(strings.TrimSpace(s)))
}

// FoldASCII maps each rune to an ASCII lowercase equivalent if it has one in
// its SimpleFold orbit. This preserves strings.EqualFold against ASCII names,
// including long s and the Kelvin sign, without mapping dotted I to i.
func FoldASCII(s string) string {
	return strings.Map(func(r rune) rune {
		if r < 0x80 {
			return unicode.ToLower(r)
		}
		for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
			if f < 0x80 {
				return unicode.ToLower(f)
			}
		}
		return r
	}, s)
}

// Substring preserves byte positions without joining tokens across invalid
// bytes. Only use with phrases that do not contain the separator '|'.
func Substring(s string) string {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if b[j] < 0x20 || b[j] > 0x7e {
					b[j] = '|'
				}
			}
			return string(b)
		}
	}
	return s
}

// Windows splits printable text for substring searches. Caller-supplied
// overlap must cover the longest phrase. Empty inputs get one evaluation.
func Windows(s string, overlap int) []string {
	maxBytes := limits.V1.InputTextBytes
	if overlap < 0 || overlap >= maxBytes {
		panic("faritext: overlap outside input window")
	}
	if len(s) <= maxBytes {
		return []string{s}
	}
	var out []string
	for len(s) > maxBytes {
		out = append(out, s[:maxBytes])
		s = s[maxBytes-overlap:]
	}
	return append(out, s)
}
