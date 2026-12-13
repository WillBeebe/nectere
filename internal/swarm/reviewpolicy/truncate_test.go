package reviewpolicy

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestTruncateTrimsTrailingWhitespaceAtBoundary(t *testing.T) {
	purpose := strings.Repeat("a", 239) + " " + strings.Repeat("b", 40)
	trimmed := Truncate(purpose, 240)
	if trimmed != strings.TrimSpace(trimmed) {
		t.Fatalf("Truncate returned trailing whitespace: %q", trimmed)
	}
	if len(trimmed) != 239 {
		t.Fatalf("len(trimmed) = %d, want 239", len(trimmed))
	}
}

func FuzzTruncate(f *testing.F) {
	f.Add(strings.Repeat("a", 239)+" trailing words past 240", 240)
	f.Add("  leading and trailing spaces   ", 16)
	f.Add(strings.Repeat("word ", 60), 240)
	f.Add("   \t\n  ", 240)
	f.Add("", 240)

	f.Fuzz(func(t *testing.T, s string, maxLen int) {
		if maxLen <= 0 {
			maxLen = 1
		}
		if maxLen > 512 {
			maxLen = 512
		}
		got := Truncate(s, maxLen)
		if utf8.ValidString(s) && !utf8.ValidString(got) {
			t.Fatalf("Truncate produced invalid UTF-8 from %q (limit=%d): %q", s, maxLen, got)
		}
		if strings.TrimSpace(got) != got {
			t.Fatalf("Truncate(%q, %d) returned leading/trailing whitespace: %q", s, maxLen, got)
		}
	})
}
