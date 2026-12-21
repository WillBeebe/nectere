package frontier

import (
	"encoding/json"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
)

func TestReviewSites(t *testing.T) {
	data, err := os.ReadFile("../../adaptive/cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct{ ID, Brief, Broken string }
	if err = json.Unmarshal(data, &cases); err != nil || len(cases) != 50 {
		t.Fatalf("corpus of %d cases: %v", len(cases), err)
	}
	changed, gained := 0, 0
	for _, c := range cases {
		for _, width := range []int{6, 12} {
			bs, hs, err := Build(c.Broken, c.Brief, width)
			if err != nil {
				t.Errorf("%s: %v", c.ID, err)
				continue
			}
			again, hints, err := Build(c.Broken, c.Brief, width)
			if err != nil || len(bs) != width || len(hs) != width || !reflect.DeepEqual(bs, again) || !reflect.DeepEqual(hs, hints) {
				t.Fatal("unstable or incomplete sites", c.ID)
			}
			seen := map[string]bool{}
			questions := map[string]bool{}
			overlap := false
			minDegree, maxDegree := 7, 0
			for _, b := range bs {
				msg := hs[b.Name]
				if msg == "" || !utf8.ValidString(msg) || len(msg) >= 140 || questions[msg] || b.Reworked {
					t.Errorf("%s %s: invalid or repeated %q", c.ID, b.Name, msg)
				}
				questions[msg] = true
				minDegree = min(minDegree, len(b.Neighbors))
				maxDegree = max(maxDegree, len(b.Neighbors))
				for i, n := range b.Neighbors {
					if n == "" || slices.Contains(b.Neighbors[:i], n) {
						t.Fatal(c.ID, "invalid neighbor", b)
					}
					overlap = overlap || seen[n]
					seen[n] = true
				}
			}
			if !overlap || minDegree < 1 || maxDegree > 6 || minDegree == maxDegree {
				t.Errorf("%s %d: overlap %t, degree %d..%d", c.ID, width, overlap, minDegree, maxDegree)
			}
			if width == 12 {
				old, _, err := cogitamus.Explore(bs[:8], cogitamus.Memory{})
				if err != nil {
					t.Fatal(err)
				}
				live, _, err := cogitamus.ExploreSwarm(t.Context(), bs, cogitamus.Memory{})
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(old.Seen, live.Seen) {
					changed++
				}
				if len(live.Seen) > len(old.Seen) {
					gained++
				}
			}
		}
	}
	t.Logf("width 12 vs 8 across all 50 snippets: changed evidence order/set on %d, increased distinct signals on %d", changed, gained)
	if changed == 0 || gained == 0 {
		t.Fatal("wider frontier never affected traversal or increased signal coverage")
	}
}

func TestMissingEvidence(t *testing.T) {
	for _, s := range []string{"func f(", "func f() int { return 1 }"} {
		if _, _, err := Build(s, "Preserve behavior.", 6); err == nil {
			t.Fatal("accepted invalid or too short declaration")
		}
	}
}

func TestSignalIdentityAndLocation(t *testing.T) {
	body := "func f(field int) int {\n//line unrelated.go:999\n" + strings.Repeat("field += 1\n", 6) + "return field\n}"
	branches, hints, err := Build(body, "Add six.", 6)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range branches {
		if !slices.Contains(b.Neighbors, "field") {
			t.Fatal("missing shared identifier", b)
		}
	}
	if !strings.HasPrefix(hints[branches[0].Name], "Line 3, field += 1.") {
		t.Fatal("lost declaration-relative location", hints)
	}
}
