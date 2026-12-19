package main

import (
	"strings"
	"testing"
)

func TestNormalized(t *testing.T) {
	if got := strings.Join(normalized("  I'M   here,  OK?  "), " "); got != "im here ok" {
		t.Fatalf("normalized words %q", got)
	}
}

func TestWordEdits(t *testing.T) {
	for _, tc := range []struct {
		src, heard string
		want       int
	}{
		{"one two", "one two", 0},
		{"one two", "", 2},
		{"", "one two", 2},
		{"one two three", "one three", 1},
		{"one two three", "two five three", 2},
		{"one two", "one two two", 1},
		{"it's fine", "it is fine", 2},
	} {
		if got := wordEdits(strings.Fields(tc.src), strings.Fields(tc.heard)); got != tc.want {
			t.Errorf("edits(%q, %q) = %d, want %d", tc.src, tc.heard, got, tc.want)
		}
	}
}
