package graph

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/graph/internal/policy"
)

func TestFrozenFields(t *testing.T) {
	var data struct {
		Boards []struct {
			Facts   [][]json.RawMessage
			Queries [][]json.RawMessage
		}
	}
	b, err := os.ReadFile("../../experiments/latent-coordination/cogito/generics/real/snapshot.json")
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(b, &data); err != nil {
		t.Fatal(err)
	}
	decode := func(b json.RawMessage, v any) {
		if err := json.Unmarshal(b, v); err != nil {
			t.Fatal(err)
		}
	}
	var found, missing int
	for _, board := range data.Boards {
		edges := map[Address[string, string]]string{}
		for _, row := range board.Facts {
			var a Address[string, string]
			var v string
			decode(row[0], &a.Source)
			decode(row[1], &a.Relation)
			decode(row[2], &v)
			if _, ok := edges[a]; ok {
				t.Fatal("duplicate relation")
			}
			edges[a] = v
		}
		g, err := NewSnapshot(edges, 8)
		if err != nil {
			t.Fatal(err)
		}
		for _, q := range board.Queries {
			var start string
			var roles []string
			decode(q[0], &start)
			decode(q[1], &roles)
			want, ok := start, true
			for _, role := range roles {
				want, ok = edges[Address[string, string]{want, role}]
				if !ok {
					break
				}
			}
			for range 2 {
				got, hit, err := g.Lookup(start, roles)
				if err != nil || got != want || hit != ok {
					t.Fatal("wrong field", start, roles)
				}
			}
			if ok {
				found++
			} else {
				missing++
			}
		}
	}
	if found != 1000 || missing != 1000 {
		t.Fatal(found, missing)
	}
}

func TestPins(t *testing.T) {
	type edge = Address[int, int]
	a := map[edge]int{{1, 1}: 2, {2, 0}: 0, {2, 1}: 1}
	old, _ := NewSnapshot(a, 1)
	delete(a, edge{2, 0})
	p := []int{1, 0}
	get := func(g *Snapshot[int, int], want int, ok bool) {
		if v, hit, err := g.Lookup(1, p); err != nil || v != want || hit != ok {
			t.Error(v, hit, err)
		}
	}
	get(old, 0, true)
	get(old, 0, true)
	if s := old.Stats(); s.Hits != 1 || s.Traversals != 2 || s.Fills != 1 {
		t.Error(s)
	}
	next := old.Revise(map[edge]*int{{2, 0}: nil})
	n := 7
	latest := next.Revise(map[edge]*int{{2, 0}: &n})
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() { get(old, 0, true); get(next, 0, false); get(latest, 7, true) })
	}
	wg.Wait()
	if s := latest.Stats(); s.Requests != 100 || s.Fills != 1 || s.Evictions != 0 || s.Hits+s.Traversals/2 != 100 {
		t.Error("concurrent fill accounting", s)
	}
	old.Lookup(1, []int{1, 1})
	if old.Stats().Evictions != 1 {
		t.Error("shortcut budget")
	}
}
func TestVocabulary(t *testing.T) {
	b, err := os.ReadFile("policy.fari")
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(b)) != policy.SourceSHA256 {
		t.Fatal("regenerate policy")
	}
	if Resolve(true, 349524) != Ask || Resolve(true, 1) != Follow || Resolve(false, 1) != Abstain || Resolve(true, 0) != Abstain {
		t.Fatal("incorrect transfer")
	}
	if Program(-1) != nil || Program(Size(10)) != nil {
		t.Fatal("invalid program")
	}
}

func TestOversizedWordPair(t *testing.T) {
	if _, err := Decode([]uint16{65535, 65535}, MaxDepth); err == nil {
		t.Fatal("path ID exceeds vocabulary")
	}
}
