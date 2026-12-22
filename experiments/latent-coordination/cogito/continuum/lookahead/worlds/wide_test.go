package worlds

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
	"github.com/WillBeebe/nectere/v2/cogitamus/recall"
)

func TestWideWorld(t *testing.T) {
	for i := range 200 {
		deep := Generate(51, i, "deep")
		e := Wide(51, i)
		if e.Kind != deep.Kind || len(e.Roots) != 24 || len(e.Places) != 24 || len(e.Answers) != len(deep.Answers) {
			t.Fatal("wrong candidate or proof count", i)
		}
		if i < 10 && !reflect.DeepEqual(e, Wide(51, i)) {
			t.Fatal("unstable generation", i)
		}
		seen := map[string]bool{}
		for _, name := range slices.Concat(e.Roots, e.Places) {
			if seen[name] || name == "" {
				t.Fatal("namespace collision", name)
			}
			seen[name] = true
		}
		var prev recall.Fact
		for j, f := range e.Bank.Log {
			if f.ID != uint64(j+1) || f.At <= prev.At || f.At > 1100 {
				t.Fatal("bad clock or id", f)
			}
			prefix, _, ok := strings.Cut(f.Subject, " ")
			if !ok || f.Subject == f.Object || f.Object == "" {
				t.Fatal("bad subject or object", f)
			}
			for _, name := range []string{f.Object, f.Detail, f.From} {
				if name != "" && !strings.HasPrefix(name, prefix+" ") {
					t.Fatal("cross-journal edge", f)
				}
			}
			prev = f
		}
		if prev.ID != e.Bank.Next {
			t.Fatal("bad final id")
		}
		index := e.Bank.Locations()
		current := map[string]recall.Fact{}
		for _, f := range e.Bank.Current() {
			if f.Verb == "plan" {
				continue
			}
			pos, ok := index.Lookup(f.Subject)
			if !ok || pos.Fact != f {
				t.Fatal("invalid current fact", f)
			}
			current[f.Subject] = f
		}
		proved := 0
		for _, root := range e.Roots {
			if !strings.HasSuffix(root, " "+e.Kind) {
				t.Fatal(root)
			}
			ids := follow(t, root, e.Places, current)
			if !slices.Equal(ids, e.Answers[root]) {
				t.Fatal(i, root, ids, e.Answers[root])
			}
			if len(ids) == 0 {
				continue
			}
			proved++
			_, old, _ := strings.Cut(root, " ")
			if len(ids) < 4 || len(ids) != len(deep.Answers[old]) {
				t.Fatal("missing original proof", root)
			}
		}
		if proved != len(e.Answers) {
			t.Fatal("lost proof", i)
		}
	}
}

func TestWideReadBudgets(t *testing.T) {
	budgets := []int{32, 64, 128, 192}
	successes := make([]int, len(budgets))
	const n = 256
	missing := 0
	for i := range n {
		e := Wide(94, i)
		if len(e.Answers) == 0 {
			missing++
		}
		p := lookahead.Problem{Roots: e.Roots, Places: e.Places, Index: e.Bank.Locations(), Clock: 1100, Window: 1100}
		for j, budget := range budgets {
			got := p.FindAny(budget, lookahead.DepthFirst)
			if got.Reads > budget {
				t.Fatal("budget overflow")
			}
			if got.Place == "" {
				continue
			}
			proof := e.Answers[got.Root]
			if len(proof) == 0 || len(proof) != len(got.Proof) || !slices.Contains(e.Places, got.Place) {
				t.Fatal("unsupported answer", i)
			}
			for k, f := range got.Proof {
				if proof[k] != f.ID {
					t.Fatal("wrong evidence", i)
				}
			}
			successes[j]++
		}
	}
	if missing < 30 || missing > 75 || successes[len(successes)-1] != n-missing {
		t.Fatal("wrong abstention count", missing, successes)
	}
	for j := 1; j < len(successes); j++ {
		if successes[j] <= successes[j-1] {
			t.Fatal("no added proof at higher budget", successes)
		}
	}
	t.Logf("seed 94, %d journals, %d unanswerable, DFS proofs %v at budgets %v", n, missing, successes, budgets)
}
