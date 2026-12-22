package corpus

import (
	"slices"
	"strings"
	"testing"

	rc "github.com/WillBeebe/nectere/v2/cogitamus/reconsider"
)

func TestParallelStream(t *testing.T) {
	const n = 12288
	rows := Parallel(97591, n)
	if len(rows) != n || !slices.Equal(rows[:257], Parallel(97591, 257)) || Parallel(1, 0) != nil {
		t.Fatal("size or determinism")
	}
	seen := map[string]bool{}
	names := map[string]bool{}
	pos, early, late := 0, 0, 0
	for _, row := range rows {
		words := strings.Fields(row.Text)
		if len(words) > 30 || len(words) == 0 || seen[row.Text] || strings.ContainsAny(row.Text, "XY") {
			t.Fatal(row)
		}
		seen[row.Text] = true
		var items []string
		for _, w := range words {
			if slices.Contains(reconsiderKinds, w) {
				items = append(items, w)
			}
		}
		switch row.Op {
		case "unknown":
			if row.Subject != "" {
				t.Fatal(row)
			}
		case "where":
			if !slices.Contains(items, row.Subject) {
				t.Fatal(row)
			}
			names[row.Subject] = true
			pos++
			if len(items) == 2 {
				if items[0] == row.Subject {
					early++
				} else {
					late++
				}
			}
		default:
			t.Fatal(row)
		}
	}
	if pos != n/2 || len(names) != len(reconsiderKinds) || early < 500 || late < 500 {
		t.Fatal(pos, names, early, late)
	}
	t.Logf("%d training kinds, %d early targets and %d late targets", len(names), early, late)
}

// Fit the complete training stream on the original training catalog alone.
// These checks cover the interface and obvious regression cases only.
func TestParallelModels(t *testing.T) {
	if testing.Short() {
		t.Skip("full training smoke test")
	}
	samples := Parallel(97591, 12288)
	training := make([]rc.Example, len(samples))
	for i, e := range samples {
		training[i] = rc.Example{Hearing: rc.Hearing{Words: strings.Fields(e.Text)}, Target: e.Subject}
	}
	pair := rc.FitExperts(training, reconsiderKinds)
	t.Logf("context=%d, contrast=%d weights", len(pair.Context.Weights), len(pair.Contrast))
	for i := range 2 {
		for prompt, target := range map[string]string{
			"where can i find a wallet":              "wallet",
			"find a charger rather than a wallet":    "charger",
			"find a charger sorry i meant a wallet":  "wallet",
			"where can i find my wallet":             "",
			"find a charger and a wallet":            "",
			"where can i find a charger cancel that": "",
		} {
			if got := pair.Decide(i, strings.Fields(prompt), reconsiderKinds); got.Item != target {
				t.Errorf("expert %d %q got %+v, expected %q", i, prompt, got, target)
			}
		}
	}
}
