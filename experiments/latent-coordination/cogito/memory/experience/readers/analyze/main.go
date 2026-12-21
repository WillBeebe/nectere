// Command analyze compares all assigned pairs, including unexposed and failed
// starts. The upstream scorer verifies the signed handoffs.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/memory/experience/readers/evidence"
)

const (
	pairs   = 50
	batch   = 10
	horizon = 300
)

// Require explicit zeroes. Missing calls or status cannot count as no exposure.
type row struct {
	Pair, Width                             int
	Arm                                     string
	Completed, FirstPass, Exposed, Verified *bool
	Seconds                                 *float64
	Reworks, Calls, Third, Errors           *int
	Tokens                                  *int64
	Advice                                  *string
}

type pair struct{ old, new *row }

func (x row) valid() bool {
	if x.Pair < 1 || x.Pair > pairs || x.Width < 1 || x.Completed == nil || x.FirstPass == nil ||
		x.Verified == nil || x.Exposed == nil || x.Advice == nil ||
		x.Seconds == nil || *x.Seconds < 0 || (*x.Completed && *x.Seconds == 0) ||
		x.Reworks == nil || *x.Reworks < 0 || x.Calls == nil || *x.Calls < 0 ||
		x.Third == nil || *x.Third < 0 || *x.Third > *x.Calls/3 ||
		x.Errors == nil || *x.Errors < 0 || x.Tokens == nil || *x.Tokens < 0 {
		return false
	}
	if *x.FirstPass && (!*x.Completed || *x.Reworks > 0) {
		return false
	}
	return !*x.Exposed || (*x.Calls > 0 && strings.TrimSpace(*x.Advice) != "")
}

func (x row) charged() float64 {
	if !*x.Completed {
		return horizon
	}
	return min(horizon, *x.Seconds)
}

type arm struct {
	Assigned, Completed, FirstPass, Reworked, Reworks int
	Exposed, NoCalls, Calls, Third, Errors, Verified  int
	ReportedTokens                                    int64
	TokenReports                                      int
}

func (a *arm) add(x *row) {
	a.Assigned++
	if *x.Completed {
		a.Completed++
	}
	if *x.FirstPass {
		a.FirstPass++
	}
	if *x.Exposed {
		a.Exposed++
	}
	if *x.Calls == 0 {
		a.NoCalls++
	}
	if *x.Verified {
		a.Verified++
	}
	if *x.Reworks > 0 {
		a.Reworked++
	}
	a.Reworks += *x.Reworks
	a.Calls += *x.Calls
	a.Third += *x.Third
	a.Errors += *x.Errors
	if *x.Tokens > 0 {
		a.TokenReports++
		a.ReportedTokens += *x.Tokens
	}
}

type effect struct {
	Pairs                         int
	OldMean, NewMean, OldMinusNew float64
	ReductionPct                  *float64
	OldMinusNew95                 *[2]float64
}

type value struct{ old, new float64 }

// Follow the earlier paired coding studies' deterministic percentile bootstrap.
// Resample paired differences in pair number order, never isolated arms.
func estimate(v []value) *effect {
	n := len(v)
	if n == 0 {
		return nil
	}
	e := effect{Pairs: n}
	for _, p := range v {
		e.OldMean += p.old
		e.NewMean += p.new
		e.OldMinusNew += p.old - p.new
	}
	e.OldMean /= float64(n)
	e.NewMean /= float64(n)
	e.OldMinusNew /= float64(n)
	if e.OldMean > 0 {
		pct := 100 * e.OldMinusNew / e.OldMean
		e.ReductionPct = &pct
	}
	if n < 2 {
		return &e
	}
	r := rand.New(rand.NewPCG(71, 911))
	draws := make([]float64, 10000)
	for i := range draws {
		for range v {
			p := v[r.IntN(n)]
			draws[i] += p.old - p.new
		}
		draws[i] /= float64(n)
	}
	slices.Sort(draws)
	e.OldMinusNew95 = &[2]float64{draws[250], draws[9749]}
	return &e
}

// Two-sided exact McNemar test for paired binary outcomes. Only discordant pairs vote.
func mcnemar(a, b int) float64 {
	n := a + b
	term := math.Ldexp(1, -n)
	tail := term
	for i := 1; i <= min(a, b); i++ {
		term *= float64(n+1-i) / float64(i)
		tail += term
	}
	return min(1, 2*tail)
}

type comparison struct {
	Old, New                                                                 arm
	BothExposed, ChangedAdvice                                               int
	BothCompleted, NewFasterMatched                                          int
	OldOnlyCompleted, NewOnlyCompleted                                       int
	CompletionMcNemarP                                                       float64
	OldOnlyReworked, NewOnlyReworked                                         int
	AnyReworkMcNemarP                                                        float64
	ChargedSeconds, MatchedSeconds, ReworksPerAssignment, CallsPerAssignment *effect
}

func compare(ps []pair) *comparison {
	if len(ps) == 0 {
		return nil
	}
	var c comparison
	var charged, matched, reworks, calls []value
	for _, p := range ps {
		o, n := p.old, p.new
		c.Old.add(o)
		c.New.add(n)
		if *o.Exposed && *n.Exposed {
			c.BothExposed++
			if *o.Advice != *n.Advice {
				c.ChangedAdvice++
			}
		}
		if *o.Completed && *n.Completed {
			c.BothCompleted++
			if *n.Seconds < *o.Seconds {
				c.NewFasterMatched++
			}
			matched = append(matched, value{*o.Seconds, *n.Seconds})
		}
		if *o.Completed != *n.Completed {
			if *o.Completed {
				c.OldOnlyCompleted++
			} else {
				c.NewOnlyCompleted++
			}
		}
		if *o.Reworks > 0 && *n.Reworks == 0 {
			c.OldOnlyReworked++
		}
		if *n.Reworks > 0 && *o.Reworks == 0 {
			c.NewOnlyReworked++
		}
		charged = append(charged, value{o.charged(), n.charged()})
		reworks = append(reworks, value{float64(*o.Reworks), float64(*n.Reworks)})
		calls = append(calls, value{float64(*o.Calls), float64(*n.Calls)})
	}
	c.CompletionMcNemarP = mcnemar(c.OldOnlyCompleted, c.NewOnlyCompleted)
	c.AnyReworkMcNemarP = mcnemar(c.OldOnlyReworked, c.NewOnlyReworked)
	c.ChargedSeconds = estimate(charged)
	c.MatchedSeconds = estimate(matched)
	c.ReworksPerAssignment = estimate(reworks)
	c.CallsPerAssignment = estimate(calls)
	return &c
}

type report struct {
	Stages                            *stages `json:",omitempty"`
	AllVerified                       bool
	HorizonSeconds                    int
	Overall, WidthAtMost8, WidthOver8 *comparison
	Batches                           [pairs / batch]*comparison
}

func analyze(input io.Reader) (report, error) {
	return evaluate(input, nil, nil)
}

func evaluate(input io.Reader, details []evidence.Detail, probes []evidence.Probes) (report, error) {
	var rows []row
	d := json.NewDecoder(input)
	d.DisallowUnknownFields()
	if err := d.Decode(&rows); err != nil {
		return report{}, err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return report{}, fmt.Errorf("unexpected trailing data")
	}
	if len(rows) != 2*pairs {
		return report{}, fmt.Errorf("expected %d assignments, got %d", 2*pairs, len(rows))
	}
	var slots [pairs]pair
	out := report{AllVerified: true, HorizonSeconds: horizon}
	for i := range rows {
		x := &rows[i]
		if !x.valid() {
			return report{}, fmt.Errorf("invalid or incomplete observation %d", i+1)
		}
		p := &slots[x.Pair-1]
		switch {
		case x.Arm == "old" && p.old == nil:
			p.old = x
		case x.Arm == "new" && p.new == nil:
			p.new = x
		default:
			return report{}, fmt.Errorf("unknown or duplicate arm at pair %d", x.Pair)
		}
		out.AllVerified = out.AllVerified && *x.Verified
	}
	var narrow, wide []pair
	for i, p := range slots {
		if p.old == nil || p.new == nil || p.old.Width != p.new.Width {
			return report{}, fmt.Errorf("unmatched pair %d", i+1)
		}
		if p.old.Width <= 8 {
			narrow = append(narrow, p)
		} else {
			wide = append(wide, p)
		}
	}
	out.Overall = compare(slots[:])
	out.WidthAtMost8 = compare(narrow)
	out.WidthOver8 = compare(wide)
	for i := range out.Batches {
		out.Batches[i] = compare(slots[i*batch : (i+1)*batch])
	}
	if details != nil || probes != nil {
		extra, err := stageReport(rows, details, probes)
		if err != nil {
			return report{}, err
		}
		out.Stages = extra
	}
	return out, nil
}

func main() {
	auxiliary := flag.Bool("stages", false, "include details.json and secondary.json from this directory")
	flag.Parse()
	var details []evidence.Detail
	var probes []evidence.Probes
	if *auxiliary {
		if err := readJSON("details.json", &details); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err := readJSON("secondary.json", &probes); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if len(details) != pairs*2 || len(probes) != pairs*2 {
			fmt.Fprintln(os.Stderr, "missing stage rows")
			os.Exit(1)
		}
	}
	r, err := evaluate(os.Stdin, details, probes)
	if err == nil {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		err = enc.Encode(r)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
