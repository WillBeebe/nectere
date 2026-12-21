// A named-file test uses local checkouts without introducing unreleased Go
// module requirements. Run via cogitamus/verify.sh. The conflict and graph
// are constructed. The two readers' disagreement records are historical.
package transfer_test

import (
	"encoding/json"
	"io/fs"
	"os"
	"strings"
	"testing"

	lab "github.com/WillBeebe/cogitamus/lab/forgetting"
	"github.com/WillBeebe/cogitamus/review"
	"github.com/WillBeebe/memoria/lessons"
	"github.com/WillBeebe/memoria/routing"
	"github.com/WillBeebe/nectere/v2/cogitamus/forgetting"
	"github.com/WillBeebe/nectere/v2/cogitamus/graph"
)

// Fit and inference ship in different modules. Check the entire finite
// input space, including cold starts, comparison policies and close ties.
func TestFrozenForgetting(t *testing.T) {
	var tape [forgetting.Window]bool
	for n := 0; n <= len(tape); n++ {
		for mask := range 1 << n {
			for i := range n {
				tape[i] = (mask>>i)&1 != 0
			}
			if got, want := forgetting.Predict(tape[:n]), lab.Predict(tape[:n]); got != forgetting.Forecast(want) {
				t.Fatalf("mismatched forecasts for %v: %v vs %v", tape[:n], got, want)
			}
		}
	}
}

func TestConsultAndRetract(t *testing.T) {
	root := os.DirFS(os.Getenv("MEMORIA"))
	roots := map[string]fs.FS{"memoria": root}
	if u, err := lessons.Check("trust", "routing", roots); err != nil || u != lessons.Study {
		t.Fatal(u, err)
	}
	if u, err := lessons.Check("trust", "chess", roots); err != nil || u != lessons.Withhold {
		t.Fatal(u, err)
	}
	var ledger struct{ Rows [][]any }
	data, err := fs.ReadFile(root, "trust/results/ledger.json")
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &ledger); err != nil {
		t.Fatal(err)
	}
	type edge = graph.Address[string, string]
	seen := map[string]bool{}
	for _, r := range ledger.Rows {
		reader, ok := strings.CutPrefix(r[0].(string), "term.")
		if !ok {
			continue
		}
		peer := r[1].(string)
		counts := routing.Counts{Hits: int(r[2].(float64)), Misses: int(r[3].(float64))}
		address := edge{Source: peer, Relation: "proposal"}
		g, err := graph.NewSnapshot(map[edge]string{address: "second"}, 1)
		if err != nil {
			t.Fatal(err)
		}
		pick := func(s *graph.Snapshot[string, string], conflict bool) string {
			if !review.ShouldConsult(conflict, false) {
				return "first"
			}
			candidate, found, err := s.Lookup(peer, []string{"proposal"})
			if err != nil {
				t.Fatal(err)
			}
			if !found {
				return "first"
			}
			return routing.Promote(reader, peer, []string{"first", "second"}, candidate, counts)
		}
		want := map[string]string{"qwen": "second", "deepseek": "first"}[reader]
		if pick(g, true) != want || pick(g, false) != "first" {
			t.Fatal(reader, "unexpected consultation")
		}
		newer := g.Revise(map[edge]*string{address: nil})
		if pick(newer, true) != "first" || pick(g, true) != want {
			t.Fatal(reader, "snapshot crossed versions")
		}
		seen[reader] = true
	}
	if len(seen) != 2 {
		t.Fatal("missing readers")
	}
}
