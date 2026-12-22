// Command inline-inquiry replays bounded sibling searches. It uses only
// in-process Go code and archived scores. Standard output is deterministic CSV.
package main

import (
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"os"

	"github.com/WillBeebe/nectere/v2/experiments/inline-inquiry/inquiry"
	"github.com/WillBeebe/nectere/v2/experiments/inline-inquiry/internal/panel"
)

const siblings = 8

type group [siblings]int

// The environment draws observations and sibling order independently of
// the policies. Draw zero preserves the historical receipts and ordering.
func environment(p *panel.Panel, draw int, checks string) ([]panel.Query, []group) {
	qs := p.Queries()
	rng := rand.New(rand.NewPCG(20261222, uint64(draw)))
	roots := make([]int, len(qs)/2)
	for i := range roots {
		roots[i] = i
	}
	if draw != 0 {
		rng.Shuffle(len(roots), func(i, j int) { roots[i], roots[j] = roots[j], roots[i] })
		for i := range qs {
			for j, id := range p.Truth(i) {
				lane := p.Lane(id)
				if rng.IntN(8) == 0 {
					lane = (lane + 1 + rng.IntN(7)) % 8
				}
				qs[i].Hints[j] = lane
			}
		}
	}
	switch checks {
	case "absent":
		for i := range qs {
			qs[i].Hints = [3]int{-1, -1, -1}
		}
	case "shifted":
		pair := [2][3]int{qs[0].Hints, qs[1].Hints}
		for i := range len(qs) - 2 {
			qs[i].Hints = qs[i+2].Hints
		}
		qs[len(qs)-2].Hints, qs[len(qs)-1].Hints = pair[0], pair[1]
	}
	batches := make([]group, len(qs)/siblings)
	for j, root := range roots {
		for d := range 2 {
			pos := j*2 + d
			batches[pos/siblings][pos%siblings] = 2*root + d
		}
	}
	return qs, batches
}

type attempt struct {
	usage    inquiry.Usage
	children [siblings]result
}

// In this retrospective control, each child receives its neighbor's exact
// grant schedule, in the same direction. The child still ranks with its own
// observations. No received path or answer is transferred.
const rotated inquiry.Mode = "rotated"

type paced struct {
	*search
	grants [9]int
}

func (c paced) Offer(width int, _ bool) int {
	n := c.grants[c.out.Rounds]
	if n == 0 {
		return 0
	}
	if n > width || c.search.Offer(n, true) != n {
		return -1
	}
	return n
}

// The controller sees only local questions and a graph without the answer key.
func run(g graph, questions [siblings]panel.Query, wording int, budget inquiry.Budget, mode inquiry.Mode, donor *attempt) (attempt, error) {
	var readers [siblings]*search
	var jobs [siblings]inquiry.Child
	for i, q := range questions {
		readers[i] = start(g, q, wording)
		jobs[i] = readers[i]
		if donor != nil {
			jobs[i] = paced{readers[i], donor.children[(i+2)%siblings].Grants}
		}
	}
	u, err := inquiry.Run(jobs[:], budget, mode)
	if err != nil {
		return attempt{}, err
	}
	a := attempt{usage: u}
	var reads, rounds, critical int
	for i, reader := range readers {
		r := reader.finish()
		if donor != nil && r.Grants != donor.children[(i+2)%siblings].Grants {
			return attempt{}, fmt.Errorf("grant mismatch for child %d", i)
		}
		if len(r.Completed) == 0 || r.Reads != u.PerChild[i] || r.Reads > 15 || r.Rounds > 9 {
			return attempt{}, fmt.Errorf("invalid child %d accounting", i)
		}
		a.children[i] = r
		reads += r.Reads
		rounds += r.Rounds
		critical = max(critical, r.Rounds)
	}
	if reads != u.Reads || reads > budget.Reads || rounds != u.ChildRounds || critical != u.Rounds || critical > budget.Rounds {
		return attempt{}, fmt.Errorf("invalid parent accounting: %+v", u)
	}
	return a, nil
}

type totals struct {
	groups, all, exact                                                     int
	gains, losses, vsSharedGain, vsSharedLoss                              int
	reads, rounds, childRounds, escalated, unresolved, maxReads, maxRounds int
}

func (t *totals) score(p *panel.Panel, ids group, a, equal, shared *attempt) {
	t.groups++
	t.reads += a.usage.Reads
	t.rounds += a.usage.Rounds
	t.childRounds += a.usage.ChildRounds
	t.maxReads = max(t.maxReads, a.usage.Reads)
	t.maxRounds = max(t.maxRounds, a.usage.Rounds)
	all := true
	for i, r := range a.children {
		truth := p.Truth(ids[i])
		right := r.Path == truth
		baseline := equal.children[i].Path == truth
		if right {
			t.exact++
		} else {
			all = false
		}
		if right && !baseline {
			t.gains++
		}
		if !right && baseline {
			t.losses++
		}
		if right && shared.children[i].Path != truth {
			t.vsSharedGain++
		}
		if !right && shared.children[i].Path == truth {
			t.vsSharedLoss++
		}
		if r.Rounds > 6 {
			t.escalated++
		}
		if r.Unresolved {
			t.unresolved++
		}
	}
	if all {
		t.all++
	}
}

type strategy struct {
	mode  inquiry.Mode
	limit int
}

func strategies(readCap int) []strategy {
	choices := []strategy{
		{inquiry.Single, 9}, {inquiry.Local, 9}, {inquiry.Equal, 9},
		{inquiry.Shared, 9}, {inquiry.Blind, 9}, {rotated, 9},
	}
	if readCap == 64 {
		choices = append(choices, strategy{inquiry.Shared, 6})
	}
	return choices
}

func compare(p *panel.Panel, first, draws, wording int, checks string, cap int, policies []strategy) ([]totals, error) {
	rows := make([]totals, len(policies))
	for draw := first; draw < first+draws; draw++ {
		queries, batches := environment(p, draw, checks)
		for _, ids := range batches {
			var qs [siblings]panel.Query
			for j, id := range ids {
				qs[j] = queries[id]
			}
			var equal, shared *attempt
			attempts := make([]attempt, len(policies))
			for j, st := range policies {
				b := inquiry.Budget{Reads: cap, Rounds: st.limit}
				mode := st.mode
				var donor *attempt
				if mode == rotated {
					if shared == nil {
						return nil, fmt.Errorf("missing parent allocation")
					}
					mode, donor = inquiry.Shared, shared
				}
				a, err := run(p, qs, wording, b, mode, donor)
				if err != nil {
					return nil, err
				}
				attempts[j] = a
				if st.mode == inquiry.Equal {
					equal = &attempts[j]
				}
				if st.mode == inquiry.Shared && st.limit == 9 {
					shared = &attempts[j]
				}
			}
			if equal == nil || shared == nil {
				return nil, fmt.Errorf("missing comparison policy")
			}
			// No grades are fed back to the search or subsequent parents.
			for j := range attempts {
				rows[j].score(p, ids, &attempts[j], equal, shared)
			}
		}
	}
	return rows, nil
}

func report(out io.Writer, holdout bool) error {
	p := panel.New()
	if _, err := fmt.Fprintln(out, "panel,wording,checks,read_cap,round_cap,policy,queries,exact,gained_vs_equal,lost_vs_equal,parents,all_eight,reads,parent_rounds,child_rounds,escalated,unresolved,max_reads,max_rounds,gained_vs_shared,lost_vs_shared"); err != nil {
		return err
	}
	type series struct {
		name         string
		first, draws int
		checks       []string
	}
	sets := []series{
		{"archive", 0, 1, []string{"matched", "absent", "shifted"}},
		{"fresh", 1, 16, []string{"matched", "shifted"}},
	}
	if holdout {
		p = panel.Holdout()
		sets = []series{{"holdout", 17, 1, []string{"matched", "shifted"}}}
	}
	for _, set := range sets {
		for wording, label := range []string{"original", "reworded"} {
			for _, checks := range set.checks {
				for _, cap := range []int{32, 48, 64, 120} {
					policies := strategies(cap)
					rows, err := compare(p, set.first, set.draws, wording, checks, cap, policies)
					if err != nil {
						return err
					}
					for j, r := range rows {
						st := policies[j]
						_, err := fmt.Fprintf(out, "%s,%s,%s,%d,%d,%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d\n",
							set.name, label, checks, cap, st.limit, st.mode, r.groups*siblings, r.exact, r.gains, r.losses, r.groups, r.all, r.reads, r.rounds, r.childRounds, r.escalated, r.unresolved, r.maxReads, r.maxRounds, r.vsSharedGain, r.vsSharedLoss)
						if err != nil {
							return err
						}
					}
				}
			}
		}
	}
	return nil
}

func main() {
	holdout := flag.Bool("holdout", false, "replay only the additional 128 disjoint root pairs")
	flag.Parse()
	if err := report(os.Stdout, *holdout); err != nil {
		log.Fatal(err)
	}
}
