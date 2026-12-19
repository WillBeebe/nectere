package main

import (
	"testing"
)

// Fit the scheduling and language models independently. Archive only
// deterministic outputs here. Runtime samples depend on machine and load.
func TestParallelReplay(t *testing.T) {
	dir := t.TempDir()
	laneStudy(dir)
	parallelStudy(dir)
	for _, k := range []string{"widths.json", "experts.json", "votes.json", "results.json"} {
		if digest(dir+"/"+k) != digest(parallelDir+k) {
			t.Fatal(k, "changed")
		}
	}
	var out struct {
		Graph  map[string]queryMatrix
		Widths widthTable
	}
	read(dir+"/results.json", &out)
	if len(out.Graph) != 4 || len(out.Widths) != 4 {
		t.Fatal("missing panels")
	}
	for name, m := range out.Graph {
		for _, cap := range limits {
			options := m[cap]
			if options[out.Widths[cap].Width] == nil {
				t.Fatal("choice", cap)
			}
			for width, arms := range options {
				if len(arms) != 6 {
					t.Fatal(name, width)
				}
				for key, s := range arms {
					if s.Correct > arms["oracle"].Correct || s.Wrong+s.Correct > s.Positive || s.False > s.Negative || s.MaxReads > cap || s.Reads > s.Rounds*width {
						t.Fatal(name, cap, width, key, s)
					}
				}
			}
		}
	}
}
