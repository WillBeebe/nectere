package freeform

import (
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	cg "github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/freeform/policy"
)

func exemplar(goal, role string) Lesson {
	return Lesson{Goal: goal, Tasks: []Task{
		{"a", role, "old subject", "old acceptance", nil},
		{"b", "explain", "old conclusion", "old requirements", []string{"a"}},
	}}
}
func TestEquivalentSiblingEdits(t *testing.T) {
	// Two identical parallel tasks. Replacing either yields the same DAG.
	const scope, survey, measure, explain = 0, 1, 5, 8
	draft := graph{N: 4, Role: [maxNodes]uint8{scope, survey, survey, explain}, In: [maxNodes]uint16{0, 1, 1, 6}}
	a, b := draft, draft
	a.Role[1], b.Role[2] = measure, measure
	if !reflect.DeepEqual(a.tokens(), b.tokens()) {
		t.Fatal("equivalent graphs must accumulate evidence in the same order")
	}
	p := forecast{size: 4, links: 4, mass: 1}
	for _, id := range a.tokens().Arcs {
		p.arcs[id] = 1
	}
	p.nodes[scope*maxNodes], p.nodes[explain*maxNodes] = 1, 1
	for _, want := range []graph{a, b} {
		p.nodes[int(want.Role[1])*maxNodes] = .4
		p.nodes[int(want.Role[2])*maxNodes] = .7
		if got := p.revise(draft); got != want {
			t.Fatalf("got %v, want less certain sibling first %v", got, want)
		}
	}
}

func TestNewSubjectLearnsTheCorrectedStructure(t *testing.T) {
	var answers []string
	for _, role := range []string{"survey", "measure"} {
		m, e := Train([]Lesson{exemplar("A garden question about lilacs", role), exemplar("A garden question about poppies", role)})
		if e != nil {
			t.Fatal(e)
		}
		goal := "A garden question about dahlias. What would happen if we changed this?"
		plan, e := m.Plan(goal, "Save the seeds.")
		if e != nil || len(plan) != 2 || len(plan[1].DependsOn) != 1 || plan[1].DependsOn[0] != plan[0].Name {
			t.Fatal(plan, e)
		}
		for _, node := range plan {
			if !strings.Contains(node.Purpose, "dahlias") || strings.Contains(node.Purpose, "old subject") || !strings.Contains(node.Acceptance, "Save the seeds.") {
				t.Fatal(node)
			}
		}
		answers = append(answers, Convert(plan)[0].Role)
	}
	if !reflect.DeepEqual(answers, []string{"survey", "measure"}) {
		t.Fatal(answers)
	}
}
func TestBoundsAndReservedDrafts(t *testing.T) {
	m, e := Train([]Lesson{exemplar("A question", "scope"), exemplar("Another question", "survey")})
	if e != nil {
		t.Fatal(e)
	}
	for _, s := range []string{"Use ten workers for research on pumps", "Use ten workers for research"} {
		p, e := m.Plan(s, "")
		orig, _ := cg.Plan(s)
		if e != nil || !reflect.DeepEqual(p, orig) {
			t.Fatal(s, e)
		}
	}
	for _, goal := range []string{"", "\xff", strings.Repeat("x", 4097)} {
		if _, e := m.Plan(goal, ""); e == nil {
			t.Fatal("accepted invalid goal")
		}
	}
	if _, e := m.Plan("Inspect", "\xff"); e == nil {
		t.Fatal("invalid constraints")
	}
	p, e := m.Plan(strings.Repeat("é界", 300), strings.Repeat("圧", 90))
	if e != nil {
		t.Fatal(e)
	}
	for _, n := range p {
		if !utf8.ValidString(n.Purpose+n.Acceptance) || len(n.Purpose) > 229 || len(n.Acceptance) > 229 {
			t.Fatal(n)
		}
	}
}
func TestMalformedLessons(t *testing.T) {
	for _, change := range []func(*Lesson){
		func(r *Lesson) { r.Tasks[0].Depends = []string{"b"} },
		func(r *Lesson) { r.Tasks[1].Depends = []string{"a", "a"} },
		func(r *Lesson) { r.Tasks[0].Role = "arbitrary" },
		func(r *Lesson) { r.Tasks[0].ID = "b" },
		func(r *Lesson) { r.Goal = "first?" },
	} {
		l := exemplar("Second", "scope")
		change(&l)
		if _, e := Train([]Lesson{exemplar("First", "measure"), l}); e == nil {
			t.Fatal("accepted malformed example", l)
		}
	}
}
func TestFariReplay(t *testing.T) {
	for bits := 0; bits < 16; bits++ {
		a, b, c, d := bits&1 > 0, bits&2 > 0, bits&4 > 0, bits&8 > 0
		route, err := policy.Choose(a, b, c, d)
		if err != nil || (route == policy.RouteStudent) != (!a && b && c && d) {
			t.Fatal(bits, route, err)
		}
		edge, err := policy.Resolve(a, b)
		want := policy.InputIgnore
		if a && !b {
			want = policy.InputInvalid
		} else if a {
			want = policy.InputPrerequisite
		}
		if err != nil || edge != want {
			t.Fatal(bits, edge, err)
		}
		tier, err := policy.SupportFor(a, b, c, d)
		support := policy.SupportWeak
		switch {
		case a:
			support = policy.SupportConflict
		case b:
			support = policy.SupportStrong
		case c:
			support = policy.SupportSequence
		case d:
			support = policy.SupportModerate
		}
		if err != nil || tier != support {
			t.Fatal(bits, tier, err)
		}
	}
}
