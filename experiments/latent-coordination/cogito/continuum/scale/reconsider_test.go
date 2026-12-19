package main

import (
	"testing"
)

// Rebuild the ordered GPU inputs, replay every prediction, retrain the gates
// and verify the independently regenerated proof outcomes at each cap.
func TestReconsiderationReplay(t *testing.T) {
	dir := t.TempDir()
	reviewStudy(dir)
	for _, name := range []string{"results.json", "gate.json", "text.json", "cases.json"} {
		if digest(dir+"/"+name) != digest(reviewPanel+name) {
			t.Fatal("changed replay", name)
		}
	}
	var data struct {
		Graph   reviewGraph
		Matches int `json:"prior_matches"`
	}
	read(dir+"/results.json", &data)
	if data.Matches != 504 || len(data.Graph) != 8 {
		t.Fatal("incomplete replay")
	}
	for panel, m := range data.Graph {
		for _, cap := range []int{32, 64, 128} {
			arms := m[cap]
			if len(arms) != 6 {
				t.Fatal(panel, cap)
			}
			for key, s := range arms {
				if s.Maximum > cap || s.Verified > arms["oracle"].Verified || s.Verified != arms["raw"].Verified+s.Saved-s.Lost || s.False > s.Negative || s.Solvable <= 0 {
					t.Fatal(panel, cap, key, s)
				}
			}
		}
	}
}
