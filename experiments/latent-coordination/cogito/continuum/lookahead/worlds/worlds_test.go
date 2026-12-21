package worlds

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/recall"
)

// Use the public current-fact view, independently of the chronological
// event IDs chosen by the generator. near and plan cannot prove a location.
func follow(t *testing.T, root string, places []string, current map[string]recall.Fact) []uint64 {
	t.Helper()
	var ids []uint64
	for at := root; ; {
		f, ok := current[at]
		if !ok || f.Verb == "near" {
			return nil
		}
		if !slices.Contains([]string{"at", "in", "on", "inside", "with"}, f.Verb) || len(ids) >= 8 {
			t.Fatalf("bad step or cycle at %q", at)
		}
		ids = append(ids, f.ID)
		if slices.Contains(places, f.Object) {
			if f.Verb != "at" {
				t.Fatalf("bad terminal %+v", f)
			}
			return ids
		}
		at = f.Object
	}
}

func TestEvidence(t *testing.T) {
	for _, split := range []string{"train", "test", "neutral", "shift", "deep"} {
		t.Run(split, func(t *testing.T) {
			var counts [3]int
			depths := map[int]bool{}
			var near, plan, retracted, moved, shared bool
			for i := range 500 {
				e := Generate(31, i, split)
				if len(e.Roots) != 6 || len(e.Answers) > 2 || len(e.Places) != 6 {
					t.Fatal("bad shape")
				}
				counts[len(e.Answers)]++
				var last recall.Fact
				old := map[string]bool{}
				if e.Bank.Next > uint64(len(e.Bank.Log)) {
					retracted = true
				}
				for _, f := range e.Bank.Log {
					if f.ID <= last.ID || f.At <= last.At || f.ID > e.Bank.Next || f.Subject == f.Object || (f.From == "") != (f.Proof == "") {
						t.Fatal(f)
					}
					last = f
					if f.Verb != "plan" {
						moved = moved || old[f.Subject]
						old[f.Subject] = true
					}
				}
				current := map[string]recall.Fact{}
				for _, f := range e.Bank.Current() {
					if f.Verb == "plan" {
						plan = true
						continue
					}
					if f.Verb == "near" {
						near = true
					}
					if _, ok := current[f.Subject]; ok {
						t.Fatal(f.Subject)
					}
					current[f.Subject] = f
				}
				roots := map[string]bool{}
				terminals := map[uint64]bool{}
				proofs := 0
				for _, root := range e.Roots {
					if roots[root] || !strings.HasSuffix(root, " "+e.Kind) || current[root].ID == 0 {
						t.Fatal(root)
					}
					roots[root] = true
					ids := follow(t, root, e.Places, current)
					if !slices.Equal(ids, e.Answers[root]) {
						t.Fatalf("episode %d %s got %v, want %v", i, root, ids, e.Answers[root])
					}
					if len(ids) > 0 {
						proofs++
						depths[len(ids)] = true
						terminal := ids[len(ids)-1]
						shared = shared || terminals[terminal]
						terminals[terminal] = true
					}
				}
				if proofs != len(e.Answers) {
					t.Fatal("unexpected proof")
				}
			}
			low, high := 2, 5
			if split == "deep" {
				low, high = 4, 8
			}
			if !near || !plan || !retracted || !moved || !shared || len(depths) != high-low+1 || counts[0] < 60 || counts[0] > 140 || counts[1] == 0 || counts[2] == 0 {
				t.Fatal("scenario coverage", depths, counts)
			}
			for d := low; d <= high; d++ {
				if !depths[d] {
					t.Fatal(d)
				}
			}
		})
	}
}

func TestIndependent(t *testing.T) {
	a := Generate(121, 0, "train")
	b := Generate(121, 0, "train")
	if !reflect.DeepEqual(a, b) || reflect.DeepEqual(a, Generate(121, 1, "train")) || reflect.DeepEqual(a, Generate(122, 0, "train")) {
		t.Fatal("bad seed or index")
	}
	a.Places[0] = "changed"
	a.Bank.Log[0].Subject = "changed"
	if !reflect.DeepEqual(b, Generate(121, 0, "train")) {
		t.Fatal("shared backing storage")
	}
	for _, list := range [][2][]string{{training.kinds, held.kinds}, {training.colors, held.colors}, {training.carriers, held.carriers}, {training.places, held.places}, {training.layers, held.layers}, {training.peers, held.peers}} {
		for _, s := range list[0] {
			if slices.Contains(list[1], s) {
				t.Fatal("overlapping names", s)
			}
		}
	}
}
