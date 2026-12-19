package main

import (
	"strings"
	"testing"
)

func TestSnippetScoring(t *testing.T) {
	c := Case{Broken: "func top(n int) int { return n+1 }"}
	good := "func top(n int) int { return n }"
	s, e := code(c, good)
	if e != nil || !strings.Contains(s, good) {
		t.Fatal(s, e)
	}
	for _, bad := range []string{"", "func top(", "func wrong() {}", "package other\n" + good, good + "\nfunc more(){}"} {
		if _, e := code(c, bad); e == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}
