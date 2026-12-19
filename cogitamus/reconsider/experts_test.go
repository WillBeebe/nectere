package reconsider

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestSplitMention(t *testing.T) {
	names := strings.Fields("charger notebook wallet")
	for input, want := range map[string]string{
		"where is a note book":     "where is a notebook",
		"a charg her":              "a charger",
		"any note book or wall et": "any notebook or wallet",
		"no note and a book":       "no note and a book",
		"wallet or phone":          "wallet or phone",
	} {
		words := strings.Fields(input)
		if got := strings.Join(joinWords(words, names), " "); got != want || strings.Join(words, " ") != input {
			t.Fatal(input, got, words)
		}
	}
	// Exact token mentions and ambiguous merges never change.
	for _, dict := range [][]string{{"notebook", "note"}, {"notebook", "notebokk"}} {
		if got := joinWords([]string{"note", "book"}, dict); len(got) != 2 {
			t.Fatal(got)
		}
	}
}

func TestExpertAbstention(t *testing.T) {
	words := strings.Fields("a notebook or a charger")
	names := strings.Fields("notebook charger")
	e := Experts{Context: Gate{Weights: map[string]float64{"intercept": 9}}, Contrast: map[string]float64{"bias": 1000}}
	for _, index := range []int{-1, 0, 1, 2} {
		for _, turn := range [][]string{words, {}, make([]string, 33), {"unknown"}} {
			if e.Decide(index, turn, names).Item != "" {
				t.Fatal(index, turn)
			}
		}
		if (Experts{}).Decide(index, words[:2], names).Item != "" {
			t.Fatal(index)
		}
	}
	e.Contrast["bias"] = math.NaN()
	if e.Decide(1, words, names).Item != "" {
		t.Fatal("NaN")
	}
}

func TestExpertsTransfer(t *testing.T) {
	var rows []Example
	for range 20 {
		for _, sample := range []struct{ words, target string }{
			{"find a charger", "charger"},
			{"find a charger not a wallet", "charger"},
			{"find a charger sorry a wallet", "wallet"},
			{"find my wallet", ""},
			{"find a charger or a wallet", ""},
			{"find a charger cancel that", ""},
		} {
			rows = append(rows, Example{Hearing: Hearing{Words: strings.Fields(sample.words)}, Target: sample.target})
		}
	}
	train := strings.Fields("charger wallet")
	e := FitExperts(rows, train)
	if !reflect.DeepEqual(e, FitExperts(rows, train)) {
		t.Fatal("non-reproducible weights")
	}
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	var frozen Experts
	if err := json.Unmarshal(b, &frozen); err != nil {
		t.Fatal(err)
	}
	names := strings.Fields("notebook cup")
	for i := range 2 {
		for input, want := range map[string]string{
			"find a notebook not a cup":    "notebook",
			"find a notebook sorry a cup":  "cup",
			"find my cup":                  "",
			"find a notebook or a cup":     "",
			"find a note book cancel that": "",
		} {
			words := strings.Fields(input)
			got := frozen.Decide(i, words, names)
			if got.Item != want || got.Retry || got != e.Decide(i, words, names) {
				t.Fatal(i, input, want, got)
			}
		}
	}
}
