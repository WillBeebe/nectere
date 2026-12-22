package memread

import (
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/graph"
)

const scope = "team/one"

func fixture() Grant {
	return Grant{
		Scope: scope, Version: 2,
		Rooms: []Room{{Name: "novels", IDs: []string{"B", "a"}}, {Name: "history", IDs: []string{"1"}}},
	}
}

func TestGraphRouting(t *testing.T) {
	g := fixture()
	r, err := New(scope, g)
	if err != nil {
		t.Fatal(err)
	}
	g.Rooms[0].IDs[0] = "other"
	r.Rooms()[0] = "other"
	if !slices.Equal(r.Rooms(), []string{"history", "novels"}) {
		t.Fatal("changed pinned names")
	}
	q := Query{Question: "What happened?", Rooms: []string{"novels"}, Limit: 2}
	result, err := r.Recall(q, func(req Request) ([]Hit, error) {
		if !slices.Equal(req.IDs, []string{"B", "a"}) || req.Question != q.Question || req.Limit != 2 {
			t.Fatal(req)
		}
		return []Hit{{ID: "a", Text: "top"}, {ID: "B", Text: "next"}}, nil
	})
	if err != nil || result.Candidates != 2 || len(result.Hits) != 2 || result.Hits[0].ID != "a" {
		t.Fatal(result, err)
	}
	if r.index.Stats().Traversals != 4 {
		t.Fatal("expected a two-hop traversal for every note")
	}
	// A missing endpoint blocks the entire query.
	r.index = r.index.Revise(map[graph.Address[string, string]]*string{{Source: "room:novels", Relation: "1"}: nil})
	if _, err := r.Recall(q, func(Request) ([]Hit, error) { t.Fatal("sent a partial selection"); return nil, nil }); err == nil {
		t.Fatal("accepted broken graph")
	}
}

func TestFailClosed(t *testing.T) {
	for _, s := range []string{"", "team//one", "/team", "team/", "team/..", "Team", strings.Repeat("a", 64)} {
		if ValidScope(s) {
			t.Errorf("accepted invalid scope %q", s)
		}
	}
	for _, corrupt := range []func(*Grant){
		func(g *Grant) { g.Scope = "team" },
		func(g *Grant) { g.Version = 0 },
		func(g *Grant) { g.Rooms = nil },
		func(g *Grant) { g.Rooms[1].Name = "novels" },
		func(g *Grant) { g.Rooms[1].Name = "unsafe/room" },
		func(g *Grant) { g.Rooms[1].IDs = nil },
		func(g *Grant) { g.Rooms[1].IDs = []string{"a"} },
		func(g *Grant) { g.Rooms[1].IDs = []string{"1", "1"} },
		func(g *Grant) { g.Rooms[1].IDs = []string{""} },
	} {
		g := fixture()
		corrupt(&g)
		if _, err := New(scope, g); err == nil {
			t.Fatal("accepted invalid grant", g)
		}
	}
	r, err := New(scope, fixture())
	if err != nil {
		t.Fatal(err)
	}
	q := Query{Question: "Question", Rooms: []string{"novels"}, Limit: 2}
	for _, corrupt := range []func(*Query){
		func(q *Query) { q.Rooms = nil },
		func(q *Query) { q.Rooms = []string{"foreign"} },
		func(q *Query) { q.Rooms = []string{"novels", "novels"} },
		func(q *Query) { q.Flat = true },
		func(q *Query) { q.Flat = true; q.Rooms = []string{} },
		func(q *Query) { q.Question = " " },
		func(q *Query) { q.Question = strings.Repeat("x", 1+(16<<10)) },
		func(q *Query) { q.Limit = 0 },
		func(q *Query) { q.Limit = 17 },
	} {
		bad := q
		corrupt(&bad)
		if _, err := r.Recall(bad, func(Request) ([]Hit, error) { t.Fatal("sent invalid query"); return nil, nil }); err == nil {
			t.Fatal("invalid query")
		}
	}
	for _, hits := range [][]Hit{nil, {{"B", " "}}, {{"B", "ok"}, {"1", "other room"}}, {{"a", "ok"}, {"a", "duplicate"}}, {{"X", "foreign"}}, {{"a", "ok"}, {"B", "ok"}, {"1", "too many"}}} {
		result, err := r.Recall(q, func(req Request) ([]Hit, error) { req.IDs[0] = "1"; return hits, nil })
		if err == nil || len(result.Hits) > 0 {
			t.Fatal("invalid evidence was released")
		}
	}
}
