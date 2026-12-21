package main

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"

	cg "github.com/WillBeebe/nectere/v2/internal/cogitamus"
)

func TestFrozenReplay(t *testing.T) {
	raw, err := os.ReadFile("results.json")
	if err != nil {
		t.Fatal(err)
	}
	var recorded report
	if err := json.Unmarshal(raw, &recorded); err != nil {
		t.Fatal(err)
	}
	r := replay()
	if !reflect.DeepEqual(r, recorded) {
		t.Fatal("replay changed, inspect the differences before updating results and the standalone lab")
	}
	if r.Train != 10 || r.HeldOut != 26 || len(r.Blind) != 24 || len(r.Challenge) != 20 {
		t.Fatal("unexpected corpus size")
	}
	var inputs []review
	if err := json.Unmarshal(reviews, &inputs); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for i, r := range inputs {
		if i%6 < 2 {
			seen[r.Goal] = true
		}
	}
	distinct := func(goal string) {
		t.Helper()
		if seen[goal] {
			t.Fatal("repeated goal", goal)
		}
		seen[goal] = true
	}
	for _, c := range r.Cases {
		distinct(c.Goal)
		if c.Kind == "transfer" {
			if c.Decision != cg.Applied || !c.AfterExact || c.BeforeExact {
				t.Errorf("missed correction %q", c.Goal)
			}
		} else if !reflect.DeepEqual(c.Before, c.After) || c.Decision == cg.Applied {
			t.Errorf("control changed %q", c.Goal)
		}
		if c.Kind == "conflict" && c.Decision != cg.Abstain {
			t.Error("conflict lost")
		}
	}
	for _, group := range [][]probe{r.Challenge, r.Blind} {
		for _, c := range group {
			distinct(c.Goal)
		}
	}
}
