package main

import (
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/memory/experience/readers/frontier"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
)

func frozenCases(t *testing.T) []problem {
	t.Helper()
	var all []problem
	b, err := os.ReadFile("../../adaptive/cases.json")
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(b, &all); err != nil || len(all) != 50 {
		t.Fatalf("fixture count %d: %v", len(all), err)
	}
	return all
}

func TestSealedAssignments(t *testing.T) {
	all := frozenCases(t)
	arms := plan(all, "pinned")
	if len(arms) != 100 || !slices.Equal(arms, plan(all, "pinned")) {
		t.Fatal("plan not reproducible")
	}
	for block := range 5 {
		newFirst := 0
		for i := block * 10; i < block*10+10; i++ {
			left, right := arms[2*i], arms[2*i+1]
			if left.Arm == "new" {
				newFirst++
			}
			if left.Arm == right.Arm || left.Pair != i+1 || left.Width != 6+6*(i%2) || left.Input != digest(all[i]) || left.Case != all[i].ID {
				t.Fatalf("bad allocation at pair %d", i+1)
			}
			left.Arm = right.Arm
			if left != right {
				t.Fatalf("unmatched pair %d", i+1)
			}
		}
		if newFirst != 5 {
			t.Fatalf("unbalanced block %d", block+1)
		}
	}
}

func TestReceiptReplay(t *testing.T) {
	all := frozenCases(t)
	var rows []row
	required("../rows.json", &rows)
	if len(rows) != 100 {
		t.Fatal("missing assignments")
	}
	for i, a := range plan(all, "pinned") {
		r := rows[i]
		if a.Pair != r.Pair || a.Arm != r.Arm || r.Width != a.Width || !r.Verified {
			t.Fatalf("mismatched row %d", i)
		}
		if !r.Exposed || r.Errors != 0 {
			continue
		}
		input := all[a.Pair-1]
		graph, hints, err := frontier.Build(input.Broken, input.Brief, a.Width)
		if err != nil {
			t.Fatal(err)
		}
		v, err := cogitamus.ReviewWithReceipt(t.Context(), graph, a.Arm == "new")
		if err != nil {
			t.Fatal(err)
		}
		var advice []string
		for _, k := range v.Focus {
			advice = append(advice, hints[k])
		}
		if r.Calls != v.Calls || r.Third != v.Third || r.Advice != digest(strings.Join(advice, "\n")) {
			t.Fatalf("reader decision changed at pair %d in %s", r.Pair, r.Arm)
		}
		if r.Width <= 8 && rows[i^1].Exposed && r.Advice != rows[i^1].Advice {
			t.Fatalf("different narrow advice on pair %d", r.Pair)
		}
	}
}
