package main

import (
	"bufio"
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"
)

func TestTrainingSeparation(t *testing.T) {
	word := regexp.MustCompile("[a-z0-9]+")
	normalize := func(s string) string { return strings.Join(word.FindAllString(strings.ToLower(s), -1), " ") }
	seen := map[string]bool{}
	training := trainingSet()
	for _, e := range training {
		seen[normalize(e.Text)] = true
	}
	t.Logf("%d draws, %d distinct", len(training), len(seen))
	for _, set := range []string{"blind", "replication", "transfer"} {
		f, err := os.Open("../testdata/" + set + ".jsonl")
		if err != nil {
			t.Fatal(err)
		}
		counts := map[string]int{}
		s := bufio.NewScanner(f)
		for s.Scan() {
			var e struct{ Text, Op string }
			if err = json.Unmarshal(s.Bytes(), &e); err != nil {
				t.Fatal(err)
			}
			counts[e.Op]++
			if seen[normalize(e.Text)] {
				t.Errorf("training match in %s", set)
			}
		}
		if s.Err() != nil || counts["where"] != 20 || counts["locate"] != 20 || counts["unknown"] != 20 {
			t.Fatal(set, s.Err(), counts)
		}
		f.Close()
	}
}
