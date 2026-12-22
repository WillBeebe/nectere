package main

import (
	"math"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

func TestFittingFromPinnedCounts(t *testing.T) {
	s := experience.NewStore(t.TempDir())
	cold, err := s.Pin("cold")
	if err != nil {
		t.Fatal(err)
	}
	var events []memoria.Event
	for a := range 3 {
		for b := range 3 {
			for range 12 {
				events = append(events, memoria.Event{A: a, B: b, Outcome: a})
			}
		}
	}
	if err = s.Learn("examples", events); err != nil {
		t.Fatal(err)
	}
	warm, err := s.Pin("warm")
	if err != nil {
		t.Fatal(err)
	}
	frozen, fitted, repeat := fitNeural(cold), fitNeural(warm), fitNeural(warm)
	for a := range 3 {
		for b := range 3 {
			p := fitted(a, b)
			if p != repeat(a, b) || p[a] < .8 || math.Abs(p[0]+p[1]+p[2]-1) > 1e-12 {
				t.Fatalf("context %d %d: %v", a, b, p)
			}
			if frozen(a, b) != [3]float64{1. / 3, 1. / 3, 1. / 3} {
				t.Fatal("cold model saw later data")
			}
		}
	}
}
