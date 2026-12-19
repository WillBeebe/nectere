package main

import (
	"bytes"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
)

func TestFrozenForecastsAndRoomPins(t *testing.T) {
	for _, dev := range []bool{true, false} {
		r := evaluate(panel(dev))
		dir := t.TempDir()
		publish(dir, dev, &r)
		path := "evidence/results.json"
		if dev {
			path = "evidence/development.json"
		}
		saved := read[result](path)
		if !reflect.DeepEqual(saved, r) {
			t.Fatalf("forecasts, scores or room pin drifted in %s", path)
		}
		for _, name := range []string{"current", r.Version + ".json", r.Version + ".ids"} {
			rel := filepath.Join("rooms", r.Room, name)
			if !bytes.Equal(load(filepath.Join(dir, rel)), load(filepath.Join("evidence", rel))) {
				t.Fatal("memory artifact changed", name)
			}
		}
	}
}
func TestReviewAndSensitivity(t *testing.T) {
	r := read[result]("evidence/results.json")
	got := unblind(r.Cases, read[[]judgment]("evidence/judgments.json"))
	if !reflect.DeepEqual(got, read[review]("evidence/review.json")) {
		t.Fatal("review key mismatch")
	}
	if !reflect.DeepEqual(paraphrase("evidence", r.Cases), read[sensitivity]("evidence/sensitivity.json")) {
		t.Fatal("rewrite results changed")
	}
}
func TestTimingSamples(t *testing.T) {
	check := func(d distribution, n int) {
		if d.N != 32*n || len(d.Samples) != d.N || len(d.Order) != d.N {
			t.Fatal("wrong sample count")
		}
		for start := 0; start < d.N; start += 32 {
			order := slices.Clone(d.Order[start : start+32])
			slices.Sort(order)
			for i, c := range order {
				if i != c {
					t.Fatal("incomplete shuffle")
				}
			}
		}
		samples := slices.Clone(d.Samples)
		slices.Sort(samples)
		if d.P95 != samples[(95*d.N-1)/100] || d.P50 != samples[(50*d.N-1)/100] {
			t.Fatal("wrong percentile")
		}
	}
	check(read[benchmark]("evidence/local.json").Local, 20)
	check(read[distribution]("evidence/signed.json"), 3)
}
