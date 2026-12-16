package crossover

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func labels(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s%d", prefix, i)
	}
	return out
}

func TestCoverageAndBalance(t *testing.T) {
	for _, n := range []int{1, 2, 5, 23, 37} {
		for m := 1; m <= 13; m++ {
			p := Plan{"tour", labels("s", n), labels("m", m), m*3 + 1}
			got, err := Allocate(p)
			if err != nil {
				t.Fatal(err)
			}
			if len(got.Rounds) != p.Rounds {
				t.Fatal("wrong round count")
			}
			for r, assignments := range got.Rounds {
				if len(assignments) != n {
					t.Fatalf("%d subjects, %d models: wrong row size", n, m)
				}
				counts := map[string]int{}
				for _, subject := range p.Subjects {
					model := assignments[subject]
					if !slices.Contains(p.Models, model) {
						t.Fatal("unexpected model")
					}
					counts[model]++
					for _, prev := range got.Rounds[r-r%m : r] {
						if prev[subject] == model {
							t.Fatalf("model repeated before exhausting cycle, n=%d m=%d r=%d", n, m, r)
						}
					}
					if r > 0 && m > 1 && got.Rounds[r-1][subject] == model {
						t.Fatal("immediate repeat")
					}
				}
				for _, model := range p.Models {
					if counts[model] < n/m || counts[model] > (n+m-1)/m {
						t.Fatalf("imbalance %v", counts)
					}
				}
			}
		}
	}
}

func TestPlanStablePrefixAndOrder(t *testing.T) {
	p := Plan{"a", labels("s", 23), labels("m", 5), 13}
	first, err := Allocate(p)
	if err != nil {
		t.Fatal(err)
	}
	p.Rounds = 50
	slices.Reverse(p.Subjects)
	slices.Reverse(p.Models)
	second, err := Allocate(p)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(first.Rounds, second.Rounds[:13]) {
		t.Fatal("changing order or horizon changed assignments")
	}
	p.Seed = "b"
	third, err := Allocate(p)
	if err != nil {
		t.Fatal(err)
	}
	if reflect.DeepEqual(second, third) {
		t.Fatal("ignored seed")
	}
}

func TestInvalidPlan(t *testing.T) {
	base := Plan{"x", []string{"s"}, []string{"m"}, 1}
	for _, modify := range []func(*Plan){
		func(p *Plan) { p.Seed = " " }, func(p *Plan) { p.Rounds = -1 },
		func(p *Plan) { p.Models = nil }, func(p *Plan) { p.Subjects = nil },
		func(p *Plan) { p.Subjects = []string{"s", "s"} }, func(p *Plan) { p.Models = []string{"m", "m"} },
		func(p *Plan) { p.Subjects = []string{" Bob"} }, func(p *Plan) { p.Models = []string{"a\nb"} },
		func(p *Plan) { p.Subjects = labels("s", 101); p.Rounds = 10000 },
	} {
		p := base
		modify(&p)
		if _, err := Allocate(p); err == nil {
			t.Fatal("malformed plan accepted")
		}
	}
	for _, raw := range []string{"", "{}", "{} {}", "[]", `{"seed":"x","models":["m"],"subjects":["s"],"rounds":1,"send":true}`} {
		if _, err := ReadPlan(strings.NewReader(raw)); err == nil {
			t.Fatal("invalid document accepted")
		}
	}
}
