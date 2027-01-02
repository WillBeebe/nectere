package main

import (
	"context"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/memory/experience/readers/frontier"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"testing"
)

func TestShadowRepair(t *testing.T) {
	_, want := evaluate("../../adaptive")
	verify("../rows.json", want)
	var cs []fixture
	load("../../adaptive/cases.json", &cs)
	var edits []mutations
	load("../../adaptive/fixtures/manifest.json", &edits)
	for _, width := range []int{6, 12} {
		counts := map[string]int{}
		for i, c := range cs {
			if (i%2 == 0) != (width == 6) {
				continue
			}
			g, h, err := frontier.Build(c.Broken, c.Brief, width)
			check(err)
			f, err := cogitamus.ReviewFocus(context.Background(), g)
			check(err)
			_, r, ok := cogitamus.ReviewShadow(g, f)
			var before, after []string
			for _, name := range f {
				before = append(before, h[name])
			}
			after = before
			if ok && r.After > r.Before {
				counts["changed"]++
				t.Log("changed case", c.ID, r.Before, r.After)
				counts["extra_signals"] += r.After - r.Before
				after = nil
				for _, j := range r.Picks {
					after = append(after, h[g[j].Name])
				}
			} else if !ok {
				counts["skipped"]++
			}
			targets := anchors(c, edits[i])
			a, b := matches(targets, before), matches(targets, after)
			counts["lines"] += len(targets)
			counts["before"] += a
			counts["after"] += b
			if a > 0 {
				counts["case_before"]++
			}
			if b > 0 {
				counts["case_after"]++
			}
			if a > b {
				counts["lost"]++
			}
			if b > a {
				counts["gained"]++
			}
			if a == 0 && b > 0 {
				counts["new_case"]++
			}
			if b == 0 && a > 0 {
				counts["missed_case"]++
			}
		}
		t.Log(width, counts)
	}
}
