package cogitamus

import (
	"reflect"
	"slices"
	"strings"
	"testing"
)

// Separate authored diagnostic examples. These exercise lexical transfer,
// confusable terms and unknown vocabulary. They are not production outcomes.
func TestCostHeldOut(t *testing.T) {
	panel := [4][]string{
		{"Show current build version", "List paths matching a pattern", "Locate a variable definition", "Correct a comment typo", "Read the security review title", "Count unit tests in the package"},
		{"Add a parser unit test", "Write a helper for empty inputs", "Implement a command flag", "Extend the config validation", "Update the concurrency examples in documentation", "Reorganize output column labels"},
		{"Debug worker shutdown race", "Resolve an intermittent deadlock", "Investigate state corruption across services", "Migrate queue storage during partial outages", "Find a leak in a concurrent parser", "Coordinate multiple package changes"},
		{"Review signature and key custody", "Prove authentication boundary enforcement", "Audit access checks for tenant isolation", "Preserve consensus under network partitions", "Fix authorization in a local helper", "Guarantee integrity of the payment ledger"},
	}
	total, answered, correct := 0, 0, 0
	for want, group := range panel {
		for _, text := range group {
			total++
			if strings.Contains(costExamples, "\t"+strings.ToLower(text)+"\n") {
				t.Fatal("training overlap", text)
			}
			ids, err := CostFeatures(text)
			if err != nil {
				t.Log("no lexical support", text)
				continue
			}
			got, score, receipt, err := Cost(ids)
			if err != nil || receipt == "" || got < 0 || got > 3 || score < .2499 || score > 1 {
				t.Fatal(text, got, score, receipt, err)
			}
			if score < CostMinConfidence {
				t.Log("weak support", text)
				continue
			}
			answered++
			if got == want {
				correct++
			} else {
				t.Logf("misclassified %q: expected %d got %d (%.3f)", text, want, got, score)
			}
		}
	}
	t.Logf("%s: %d/%d answered, %d correct", CostModelID(), answered, total, correct)
	if answered < 16 || correct < 15 {
		t.Fatal("lost cost coverage or class discrimination")
	}
}

func TestCostFari(t *testing.T) {
	m, err := fitCost(costExamples)
	resident, e := costRouter()
	if err != nil || e != nil || !reflect.DeepEqual(m, resident) {
		t.Fatal("cost refit differs", err, e)
	}
	if _, err := fitCost("trivial\tfoo\nunknown\tbar"); err == nil {
		t.Fatal("bad label")
	}
	if _, err := fitCost("standard\tunit tests"); err == nil {
		t.Fatal("missing classes")
	}
	for _, x := range []string{"", "zqx nobody", "race race RACE", "to and with"} {
		if _, err := CostFeatures(x); err == nil {
			t.Fatal("insufficient evidence", x)
		}
	}
	ids, err := CostFeatures("Race_Condition debug race")
	if err != nil {
		t.Fatal(err)
	}
	single, _ := CostFeatures("debug race")
	if !slices.Equal(ids, single) {
		t.Fatal("repetition altered features")
	}
	for _, bad := range [][]uint16{{costOp}, {costOp, 1}, {costOp, 1, 1}, {costOp, 2, 1}, {costOp, 0, 1}, {costOp, 1, 65535}} {
		if _, err := infer(0, bad); err == nil {
			t.Fatal("invalid query accepted", bad)
		}
	}
	if _, err := infer(1, append([]uint16{costOp}, ids...)); err == nil {
		t.Fatal("graph reader accepted cost query")
	}
	a, p, r, err := Cost(ids)
	b, q, s, e := Cost(ids)
	if err != nil || e != nil || a != 2 || b != a || p != q || r == s || r == "" {
		t.Fatal("signed local replay", a, b, p, q, r, s, err, e)
	}
}
