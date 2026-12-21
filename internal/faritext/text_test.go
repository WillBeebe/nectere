package faritext

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faricore/limits"
)

func TestExactAndSubstring(t *testing.T) {
	if got := Keyword(" \u2002VERİFIER\t"); got != "verifier" {
		t.Fatalf("Unicode lowercase before conversion = %q", got)
	}
	if got := Exact("UPPER"); got != "UPPER" || Exact("") != "" {
		t.Fatal("exact keywords must preserve case and emptiness")
	}
	for _, s := range []string{"\xff", "\n", "a\x00b", strings.Repeat("a", limits.V1.LiteralBytes+1)} {
		if got := Exact(s); got != "!" {
			t.Errorf("invalid or oversized exact keyword normalized to %q", got)
		}
	}
	if got := Substring("lock\tfree\xffé"); got != "lock|free|||" {
		t.Errorf("substring boundary = %q", got)
	}
}

func TestInputWindows(t *testing.T) {
	maxBytes := limits.V1.InputTextBytes
	const overlap = 64
	for _, n := range []int{0, limits.V1.LiteralBytes + 1, maxBytes, maxBytes + 1, 3 * maxBytes} {
		s := strings.Repeat("x", n)
		windows := Windows(s, overlap)
		if n <= maxBytes && (len(windows) != 1 || windows[0] != s) {
			t.Fatalf("%d bytes should fit in one input", n)
		}
		offset := 0
		for i, w := range windows {
			if i > 0 {
				offset -= overlap
			}
			if len(w) > maxBytes || s[offset:offset+len(w)] != w {
				t.Fatalf("invalid window %d of %d bytes", i, n)
			}
			offset += len(w)
		}
		if offset != n {
			t.Fatalf("visited %d of %d bytes", offset, n)
		}
	}
}
