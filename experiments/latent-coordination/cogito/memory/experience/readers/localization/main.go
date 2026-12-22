// Command localization compares frozen advice with seeded edits offline.
// Never make the manifest or the reference declarations available to workers.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"go/format"
	"math/bits"
	"os"
	"strings"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/memory/experience/readers/frontier"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
)

type fixture struct{ ID, Correct, Broken, Brief string }
type mutations struct{ First, Repl1, Second, Repl2 string }
type lines map[int]bool

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func canonical(s string) string {
	b, err := format.Source([]byte(s))
	check(err)
	return strings.TrimSpace(string(b))
}

// Isolate each edit by retaining the other one. Use the first differing
// line in the broken snippet, so a wrapped statement counts once and
// inserted lines do not shift the second target.
func anchors(c fixture, m mutations) lines {
	a := strings.Replace(c.Correct, m.First, m.Repl1, 1)
	b := strings.Replace(c.Correct, m.Second, m.Repl2, 1)
	if canonical(strings.Replace(a, m.Second, m.Repl2, 1)) != c.Broken {
		panic("mutation drift in " + c.ID)
	}
	starts := lines{}
	broken := strings.Split(c.Broken, "\n")
	for _, single := range []string{a, b} {
		ref := strings.Split(canonical(single), "\n")
		i := 0
		for i < len(broken) && i < len(ref) && strings.TrimSpace(broken[i]) == strings.TrimSpace(ref[i]) {
			i++
		}
		if i == len(broken) {
			panic("missing changed line in " + c.ID)
		}
		starts[i+1] = true
	}
	return starts
}

type counts struct{ Cases, Lines int }
type expected struct{ Cases, Lines float64 }

// Compare with uniformly chosen sites from the same candidate pool, at
// exactly the number of checks actually delivered. At most twelve sites.
func (e *expected) add(targets lines, candidates []string, budget int) {
	var sets, cases, hits int
	for mask := 0; mask < 1<<len(candidates); mask++ {
		if bits.OnesCount(uint(mask)) != budget {
			continue
		}
		var chosen []string
		for i, hint := range candidates {
			if mask&(1<<i) != 0 {
				chosen = append(chosen, hint)
			}
		}
		sets++
		n := matches(targets, chosen)
		if n > 0 {
			cases++
		}
		hits += n
	}
	e.Cases += float64(cases) / float64(sets)
	e.Lines += float64(hits) / float64(sets)
}

type panel struct {
	UniformOld, UniformNew                                 expected
	Pairs, DistinctSeedLines                               int
	OldCandidates, AllCandidates, OldSelected, NewSelected counts
	Both, OldOnly, NewOnly, Neither                        int
}
type summary struct{ Overall, SixSites, TwelveSites panel }

func (c *counts) add(hits int) {
	if hits > 0 {
		c.Cases++
	}
	c.Lines += hits
}
func (p *panel) add(targets, oldCap, allCap, old, new int) {
	p.Pairs++
	p.DistinctSeedLines += targets
	p.OldCandidates.add(oldCap)
	p.AllCandidates.add(allCap)
	p.OldSelected.add(old)
	p.NewSelected.add(new)
	switch {
	case old > 0 && new > 0:
		p.Both++
	case old > 0:
		p.OldOnly++
	case new > 0:
		p.NewOnly++
	default:
		p.Neither++
	}
}

func matches(targets lines, checks []string) int {
	seen := lines{}
	for _, hint := range checks {
		var n int
		_, err := fmt.Sscanf(hint, "Line %d,", &n)
		check(err)
		if targets[n] {
			seen[n] = true
		}
	}
	return len(seen)
}

func load(path string, dst any) {
	data, err := os.ReadFile(path)
	check(err)
	check(json.Unmarshal(data, dst))
}

type key struct {
	Pair int
	Arm  string
}

func evaluate(corpus string) (summary, map[key]string) {
	var cases []fixture
	var edits []mutations
	load(corpus+"/cases.json", &cases)
	load(corpus+"/fixtures/manifest.json", &edits)
	if len(cases) != 50 || len(edits) != 50 {
		panic("expected 50 frozen repairs")
	}
	var report summary
	digests := map[key]string{}
	for i, c := range cases {
		pair := i + 1
		if c.ID != fmt.Sprintf("c%02d", pair) {
			panic("unexpected case order")
		}
		width, group := 6, &report.SixSites
		if pair%2 == 0 {
			width, group = 12, &report.TwelveSites
		}
		graph, hints, err := frontier.Build(c.Broken, c.Brief, width)
		check(err)
		var candidates []string
		for _, site := range graph {
			candidates = append(candidates, hints[site.Name])
		}
		selectHints := func(arm string) []string {
			r, err := cogitamus.ReviewWithReceipt(context.Background(), graph, arm == "new")
			check(err)
			var chosen []string
			for _, id := range r.Focus {
				chosen = append(chosen, hints[id])
			}
			b, err := json.Marshal(strings.Join(chosen, "\n"))
			check(err)
			digests[key{pair, arm}] = fmt.Sprintf("%x", sha256.Sum256(b))
			return chosen
		}
		old, new := selectHints("old"), selectHints("new")
		targets := anchors(c, edits[i])
		oldCap := matches(targets, candidates[:min(width, cogitamus.MaxBranches)])
		allCap := matches(targets, candidates)
		for _, p := range []*panel{&report.Overall, group} {
			p.add(len(targets), oldCap, allCap, matches(targets, old), matches(targets, new))
			p.UniformOld.add(targets, candidates[:min(width, cogitamus.MaxBranches)], len(old))
			p.UniformNew.add(targets, candidates, len(new))
		}
	}
	return report, digests
}

func verify(path string, want map[key]string) {
	var rows []struct {
		key
		Advice  string
		Exposed bool
	}
	load(path, &rows)
	for _, r := range rows {
		if !r.Exposed || r.Advice == "" || want[r.key] != r.Advice {
			panic(fmt.Sprintf("advice mismatch at %+v", r.key))
		}
		delete(want, r.key)
	}
	if len(want) > 0 {
		panic("incomplete comparison")
	}
}

func main() {
	report, want := evaluate("../adaptive")
	if len(os.Args) == 2 {
		verify(os.Args[1], want)
	} else if len(os.Args) > 2 {
		panic("usage: go run ./localization [rows.json]")
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	check(enc.Encode(report))
}
