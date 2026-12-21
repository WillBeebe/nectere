package reconsider

import (
	"math"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
)

func TestReconsider(t *testing.T) {
	names := []string{"notebook", "charger", "phone"}
	g := Gate{Weights: map[string]float64{"intercept": 1}}
	frame := meaning.Frame{Op: "where", Subject: "notebook"}
	h := Hearing{Words: strings.Fields("could i borrow a notebok"), First: frame}
	if d := g.Decide(h, names, true, false); d.Retry || d.Resolve(frame, nil) != frame {
		t.Fatal(d)
	}
	if d := g.Decide(h, names, false, false); d.Item != "" || d.Retry {
		t.Fatal("denied", d)
	}
	if g.Decide(h, names, true, true).Item != "" {
		t.Fatal("below strict threshold")
	}
	if (Gate{}).Decide(h, names, true, false).Item != "" {
		t.Fatal("untrained")
	}
	h.First = meaning.Frame{Op: "forget", Subject: "notebook"}
	d := g.Decide(h, names, true, false)
	if !d.Retry || d.Item != "notebook" {
		t.Fatal(d)
	}
	if got := d.Resolve(h.First, func(k string) meaning.Frame {
		if k != "notebook" {
			t.Fatal(k)
		}
		return frame
	}); got != frame {
		t.Fatal(got)
	}
	bad := []meaning.Frame{h.First, {Op: "where", Subject: "charger"}, {Op: "where", Subject: "notebook", Uncertain: true}, {Op: "where", Subject: "notebook", Time: "tomorrow"}}
	for _, other := range bad {
		if !d.Resolve(h.First, func(string) meaning.Frame { return other }).Uncertain {
			t.Fatal(other)
		}
	}
	if !d.Resolve(h.First, nil).Uncertain {
		t.Fatal("absent retry")
	}
	g.Weights["intercept"] = math.NaN()
	if g.Decide(h, names, true, false).Item != "" {
		t.Fatal("invalid weights")
	}
}

func TestAmbiguity(t *testing.T) {
	names := []string{"plate", "place", "pen", "case"}
	if Unique([]string{"pen", "case"}, names) != "" || Unique([]string{"pen", "pen"}, names) != "pen" {
		t.Fatal("unique")
	}
	if oneEdit("men", "pen") || !oneEdit("flask", "flash") || oneEdit("flask", "flashy") {
		t.Fatal("edit distance")
	}
	g := Gate{Weights: map[string]float64{"intercept": 4}}
	for _, words := range []string{"plape", "plate or pen", "anything", "men"} {
		if g.Decide(Hearing{Words: strings.Fields(words)}, names, true, false).Item != "" {
			t.Fatal(words)
		}
	}
	if got := g.Decide(Hearing{Words: []string{"plate"}}, names, true, false); got.Item != "plate" {
		t.Fatal(got)
	}
	g.Neural = true
	if g.Decide(Hearing{Words: []string{"plate"}}, names, true, false).Item != "" {
		t.Fatal("missing model scores")
	}
}
