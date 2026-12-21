package main

import (
	"bytes"
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

func fixture(id string, start, end int64, n, outcome int) root {
	x := root{id: id, start: time.Unix(start, 0), end: time.Unix(end, 0)}
	for range n {
		x.events = append(x.events, memoria.Event{Outcome: outcome})
	}
	return x
}

func TestStrictCompletionAndIsolation(t *testing.T) {
	// B finishes ahead of A. C starts exactly at B's end. Only D may
	// see B, and only E may see both A and B.
	a := fixture("private-a", 1, 8, 12, 0)
	b := fixture("private-b", 2, 3, 12, 1)
	c := fixture("private-c", 3, 10, 12, 2)
	d := fixture("private-d", 4, 10, 12, 1)
	e := fixture("private-e", 9, 10, 12, 2)
	var r results
	if err := r.replay([]root{d, a, e, c, b, b, fixture("empty", 1, 2, 0, 0)}); err != nil {
		t.Fatal(err)
	}
	if err := r.replay([]root{a}); err != nil {
		t.Fatal(err)
	}
	want := []int{0, 0, 0, 12, 24, 0}
	if len(r.all) != len(want) {
		t.Fatalf("roots = %d", len(r.all))
	}
	for i, n := range want {
		got := r.all[i]
		if got.samples != n*got.tasks || got.evidence != got.samples {
			t.Errorf("root %d saw %d total samples across %d tasks, want %d each", i, got.samples, got.tasks, n)
		}
	}
	if r.all[3].sums[warm].Accuracy != 12 {
		t.Fatal("expected the earlier completion to predict class 1")
	}
	// Independently reconstruct exactly the completed training set at D.
	store := experience.NewStore(t.TempDir())
	if err := store.Learn("completed", b.events); err != nil {
		t.Fatal(err)
	}
	model, err := store.Pin("next")
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct {
		index int
		root  root
		model *experience.Model
	}{{2, c, &experience.Model{}}, {3, d, model}} {
		predict := fitNeural(check.model)
		var expected score
		for _, e := range check.root.events {
			expected.add(evaluate(predict(e.A, e.B), e.Outcome))
		}
		if got := r.all[check.index].sums[neuralArm]; got != expected {
			t.Fatalf("root %d neural score = %+v, want %+v", check.index, got, expected)
		}
	}
	out, err := json.Marshal(r.report(2))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(out, []byte("private-")) {
		t.Fatal("identifier leaked into report")
	}
}

func TestCutoffPrecedesSplitAndTraining(t *testing.T) {
	r := results{before: time.Unix(10, 0)}
	if err := r.replay([]root{
		fixture("overlap", 1, 10, 12, 2),
		fixture("first", 2, 3, 12, 0),
		fixture("second", 4, 5, 12, 1),
		fixture("later", 6, 11, 12, 1),
	}); err != nil {
		t.Fatal(err)
	}
	if len(r.all) != 2 || len(r.early) != 0 || r.all[1].samples != 12*12 {
		t.Fatal("cutoff included a late root or changed the historical split")
	}
}

func TestBatchVisibilityAndFrozenModel(t *testing.T) {
	var r results
	if err := r.replay([]root{
		fixture("a", 1, 2, 11, 1), fixture("b", 3, 4, 1, 1),
		fixture("c", 5, 6, 24, 2), fixture("d", 7, 8, 12, 2),
		fixture("e", 9, 10, 12, 2), fixture("f", 11, 12, 12, 2),
	}); err != nil {
		t.Fatal(err)
	}
	if r.all[1].samples != 0 || r.all[2].samples != 12*24 {
		t.Fatal("unexpected batch visibility")
	}
	if len(r.early) != 2 || len(r.middle) != 2 || len(r.late) != 2 || len(r.postFreeze) != 4 {
		t.Fatal("wrong split")
	}
	if r.middle[0].sums[warm] != r.middle[0].sums[frozen] {
		t.Fatal("wrong freeze point")
	}
	post := summarize(r.postFreeze, true)
	if post.Tasks != 60 || post.Bins != [3]int{0, 0, 60} || post.Forecasts["warm"].Accuracy != 0.6 || post.Forecasts["frozen"].Accuracy != 0 {
		t.Fatalf("post-freeze scores = %+v", post)
	}
	if _, ok := summarize(r.early, false).Forecasts["frozen"]; ok {
		t.Fatal("scored early data against a future model")
	}
	for _, group := range []summary{summarize(r.all, false), summarize(r.early, false), summarize(r.middle, true), summarize(r.late, true), post} {
		n, ok := group.Forecasts["neural"]
		w := group.Forecasts["warm"]
		pair := group.Paired["neural"]
		if !ok || pair.SE == nil || pair.Delta != (score{w.Accuracy - n.Accuracy, w.Brier - n.Brier}) {
			t.Fatalf("missing or incorrect paired neural scores in %+v", group)
		}
	}
}

func TestScoresAndPairedSE(t *testing.T) {
	s := evaluate([3]float64{0.1, 0.45, 0.45}, 1)
	if s.Accuracy != 1 || math.Abs(s.Brier-0.515) > 1e-12 {
		t.Fatalf("wrong score: %+v", s)
	}
	a, b := cluster{tasks: 1}, cluster{tasks: 2}
	a.sums[warm] = score{1, 0}
	a.sums[global] = score{0, 2}
	b.sums[warm] = score{0, 4}
	b.sums[global] = score{2, 0}
	x := summarize([]cluster{a, b}, false).Paired["global"]
	if x.Delta.Accuracy != -1.0/3 || x.Delta.Brier != 2.0/3 || x.SE == nil ||
		math.Abs(x.SE.Accuracy-8.0/9) > 1e-12 || math.Abs(x.SE.Brier-16.0/9) > 1e-12 {
		t.Fatalf("paired result = %+v", x)
	}
	if summarize([]cluster{a}, false).Paired["global"].SE != nil {
		t.Fatal("one cluster cannot estimate uncertainty")
	}
}
