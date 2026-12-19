package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// Use the sealed snapshots for regression checks. A live source file may evolve
// after the panel has been scored, in which case the generator detects drift.
func TestPanel(t *testing.T) {
	read := func(path string, dst any) []byte {
		t.Helper()
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(b, dst); err != nil {
			t.Fatal(err)
		}
		return b
	}
	var panel []fixture
	var entries []spec
	b := read("../cases.json", &panel)
	read("manifest.json", &entries)
	if fmt.Sprintf("%x", sha256.Sum256(b)) != "0c30f78a377979df1d7b7c387bef5d7f81c42f4bd84e2f17f675f234b81385c5" ||
		len(entries) != 50 || len(panel) != 50 {
		t.Fatal("case set changed")
	}
	seen := map[string]bool{}
	funcName := regexp.MustCompile("(?m)^func ([A-Za-z0-9_]+)\\(")
	for _, path := range []string{"../../coding/cases.json", "../../rework/cases.json"} {
		var old []fixture
		read(path, &old)
		for _, c := range old {
			for _, match := range funcName.FindAllStringSubmatch(c.Correct, -1) {
				seen[match[1]] = true
			}
		}
	}
	for i, c := range panel {
		r := entries[i]
		if seen[r.Name] || !strings.HasPrefix(c.Correct, "func "+r.Name+"(") {
			t.Fatalf("overlap or wrong function in %s", c.ID)
		}
		seen[r.Name] = true
		if c.ID != fmt.Sprintf("c%02d", i+1) || c.Brief != r.Brief || c.Origin != r.Origin || !slices.Equal(c.Imports, r.Imports) {
			t.Fatalf("metadata drift in %s", c.ID)
		}
		a := canonical(strings.Replace(c.Correct, r.First, r.Repl1, 1))
		b := canonical(strings.Replace(c.Correct, r.Second, r.Repl2, 1))
		if a == c.Correct || b == c.Correct || a == b || a == c.Broken || b == c.Broken || canonical(strings.Replace(a, r.Second, r.Repl2, 1)) != c.Broken {
			t.Fatalf("two distinct edits required in %s", c.ID)
		}
		if canonical("func TestRepair(t *testing.T){"+r.Test+"}") != c.Tests {
			t.Fatalf("test drift in %s", c.ID)
		}
		for _, code := range []string{a, b, c.Correct, c.Broken} {
			if _, err := parser.ParseFile(token.NewFileSet(), c.ID+".go", "package repair\n"+code+"\n"+c.Tests, 0); err != nil {
				t.Fatal(err)
			}
		}
	}
}
