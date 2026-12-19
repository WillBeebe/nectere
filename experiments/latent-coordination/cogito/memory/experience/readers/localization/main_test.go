package main

import (
	"maps"
	"os"
	"path/filepath"
	"testing"
)

func TestWrappedAndSharedLines(t *testing.T) {
	var cases []fixture
	var edits []mutations
	load("../../adaptive/cases.json", &cases)
	load("../../adaptive/fixtures/manifest.json", &edits)
	for pair, want := range map[int]lines{11: {7: true, 17: true}, 40: {9: true}} {
		got := anchors(cases[pair-1], edits[pair-1])
		if !maps.Equal(got, want) {
			t.Fatalf("pair %d got %v, want %v", pair, got, want)
		}
	}
	if hits := matches(lines{9: true}, []string{"Line 9, first", "Line 9, second", "Line 10, later"}); hits != 1 {
		t.Fatalf("counted a repeated line %d times", hits)
	}
}

func TestUniformBaseline(t *testing.T) {
	var x expected
	x.add(lines{1: true, 2: true}, []string{"Line 1, a", "Line 1, b", "Line 2, c"}, 2)
	if x.Cases != 1 || x.Lines != 5.0/3 {
		t.Fatalf("uniform selection with duplicate lines: %+v", x)
	}
}

func TestEvidence(t *testing.T) {
	var want summary
	load("report.json", &want)
	got, digests := evaluate("../../adaptive")
	if got != want || len(digests) != 100 {
		t.Fatalf("diagnostic drift: %+v", got)
	}
	for i := 1; i <= 50; i += 2 {
		if digests[key{i, "new"}] != digests[key{i, "old"}] {
			t.Fatalf("narrow advice changed at pair %d", i)
		}
	}
}

func TestVerifyAdvice(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rows.json")
	if err := os.WriteFile(path, []byte(`[{"Pair":1,"Arm":"new","Advice":"abc","Exposed":true}]`), 0600); err != nil {
		t.Fatal(err)
	}
	verify(path, map[key]string{{1, "new"}: "abc"})
	defer func() {
		if recover() == nil {
			t.Fatal("accepted a changed digest")
		}
	}()
	verify(path, map[key]string{{1, "new"}: "def"})
}
