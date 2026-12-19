package corpus

import (
	"slices"
	"strings"
	"testing"
)

func TestReconsider(t *testing.T) {
	const seed = 731
	rows := Reconsider(seed, 2*8192)
	if len(rows) != 2*8192 || len(Reconsider(seed, 0)) != 0 || len(Reconsider(seed, -3)) != 0 {
		t.Fatal("unexpected stream length")
	}
	if !slices.Equal(rows[:8193], Reconsider(seed, 8193)) || slices.Equal(rows[:129], Reconsider(seed+1, 129)) {
		t.Fatal("seeded stream changed prefix or ignored seed")
	}
	held := strings.Fields("adapter camera radio badge pen compass")
	seen := make(map[string]bool)
	targets := make(map[string]bool)
	var recovered, discarded, declined int
	for i, row := range rows {
		if i%8192 == 0 {
			clear(seen)
		}
		if seen[row.Text] || i%2 == 1 && rows[i-1].Op == row.Op {
			t.Fatalf("duplicate or unbalanced row %d: %+v", i, row)
		}
		seen[row.Text] = true
		words := strings.Fields(row.Text)
		if len(words) == 0 || len(words) > 32 || strings.Join(words, " ") != row.Text || row.Text != strings.ToLower(row.Text) {
			t.Fatalf("bad transcript %+v", row)
		}
		var items []string
		for _, w := range words {
			if slices.Contains(held, w) {
				t.Fatalf("held-out kind in training %+v", row)
			}
			if slices.Contains(reconsiderKinds, w) {
				items = append(items, w)
			}
		}
		switch row.Op {
		case "where":
			if !slices.Contains(items, row.Subject) || len(items) > 2 || row.Object != "" || row.Extra != "" || row.Time != "" {
				t.Fatalf("invalid target %+v", row)
			}
			targets[row.Subject] = true
			if len(items) == 2 {
				if items[0] == items[1] {
					t.Fatalf("ambiguous copy %+v", row)
				}
				if strings.Contains(row.Text, " not ") {
					discarded++
					if row.Subject != items[0] {
						t.Fatalf("copied rejected item %+v", row)
					}
				} else {
					recovered++
					if row.Subject != items[1] {
						t.Fatalf("copied abandoned item %+v", row)
					}
				}
			}
		case "unknown":
			if row != (Example{Text: row.Text, Op: "unknown"}) {
				t.Fatalf("decline carries a target %+v", row)
			}
			if len(items) == 2 {
				declined++
			}
		default:
			t.Fatalf("unexpected operation %+v", row)
		}
	}
	if len(targets) != len(reconsiderKinds) || min(recovered, discarded, declined) < 100 {
		t.Fatalf("limited coverage: %d kinds, %d corrections, %d rejected alternatives, %d two-item declines", len(targets), recovered, discarded, declined)
	}
	t.Logf("%d examples, %d kinds, %d corrections, %d rejected alternatives, %d two-item declines", len(rows), len(targets), recovered, discarded, declined)
}
