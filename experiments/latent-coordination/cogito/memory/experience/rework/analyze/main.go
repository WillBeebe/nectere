// Analyze matched rework outcomes from coding/score with frozen case predictions.
// Only ordinary routing provides labels for assessing the prediction itself.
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
)

const (
	pairs      = 50
	blockSize  = 10
	frozenRisk = 0.08
)

type prediction struct {
	ID   string
	Risk *float64
	Flag *bool
}

// Pointers distinguish a genuine zero or false outcome from missing data.
type observation struct {
	Pair                                      int
	Case, Arm                                 string
	Completed, FirstPass                      *bool
	Reworks                                   *int
	FailedTests, EffortRequests, InfraRetries int
	Wall                                      *float64
}

type pair struct{ forecast, assist *observation }
type totals struct {
	Assigned, Completed, FirstPass, Reworks, Reworked                    int
	FailedTests, EffortRequests, InfraRetries                            int
	CompletionRate, FirstPassRate, ReworksPerAssigned, MeanCappedSeconds *float64
}
type effect struct {
	Pairs                                                         int
	Forecast, Assist                                              totals
	ReworkDifference, ReworkReductionPct, CappedSecondsDifference *float64
	ReworkDifference95                                            *[2]float64
	ForecastOnlyReworked, AssistOnlyReworked                      int
	McNemarP                                                      *float64
	CountSwapP                                                    *float64
	TargetReached                                                 *bool
}
type accuracy struct {
	N, TruePositive, FalsePositive, TrueNegative, FalseNegative int
	Precision, Recall, FalsePositiveRate                        *float64
	MeanRisk, ObservedRate, Brier, FrozenBrier, AUC             *float64
	AUC95                                                       *[2]float64
}
type batch struct {
	Number           int
	Overall, Flagged effect
}
type report struct {
	Observed, Unpaired, PredictedFlags int
	Complete                           bool
	Overall, Flagged                   effect
	Batches                            [pairs / blockSize]batch
	Controls                           accuracy
}

func ratio(n float64, d int) *float64 {
	if d == 0 {
		return nil
	}
	r := n / float64(d)
	return &r
}

func (t *totals) add(x *observation) {
	t.Assigned++
	if *x.Completed {
		t.Completed++
		if *x.FirstPass {
			t.FirstPass++
		}
	}
	t.Reworks += *x.Reworks
	if *x.Reworks > 0 {
		t.Reworked++
	}
	t.FailedTests += x.FailedTests
	t.EffortRequests += x.EffortRequests
	t.InfraRetries += x.InfraRetries
}

func (t *totals) finish(seconds float64) {
	t.CompletionRate = ratio(float64(t.Completed), t.Assigned)
	t.FirstPassRate = ratio(float64(t.FirstPass), t.Assigned)
	t.ReworksPerAssigned = ratio(float64(t.Reworks), t.Assigned)
	t.MeanCappedSeconds = ratio(seconds, t.Assigned)
}

func capped(o *observation) float64 {
	if !*o.Completed {
		return 3600
	}
	return min(3600, *o.Wall)
}

func interval(draw func(*rand.Rand) float64) *[2]float64 {
	r := rand.New(rand.NewPCG(71, 911))
	v := make([]float64, 10000)
	for i := range v {
		v[i] = draw(r)
	}
	slices.Sort(v)
	return &[2]float64{v[250], v[9749]}
}

// Exact two-sided binomial tail for discordant pairs with any formal rework.
func mcnemar(a, b int) float64 {
	n := a + b
	p := math.Ldexp(1, -n)
	tail := p
	for i := 1; i <= min(a, b); i++ {
		p *= float64(n+1-i) / float64(i)
		tail += p
	}
	return min(1, 2*tail)
}

// Exploratory paired randomization test on the primary count. Under
// exchangeability, reversing a pair flips its difference with probability
// one half. At most two retries per arm keep the support small.
func countSwap(deltas []int) float64 {
	dist := map[int]float64{0: 1}
	total := 0
	for _, d := range deltas {
		if d == 0 {
			continue
		}
		total += d
		next := make(map[int]float64)
		for x, p := range dist {
			next[x+d] += p / 2
			next[x-d] += p / 2
		}
		dist = next
	}
	var tail float64
	for sum, p := range dist {
		if math.Abs(float64(sum)) >= math.Abs(float64(total)) {
			tail += p
		}
	}
	return tail
}

func compare(ps []pair, complete bool) effect {
	e := effect{Pairs: len(ps)}
	if len(ps) == 0 {
		return e
	}
	var fsec, asec float64
	var deltas []int
	for _, p := range ps {
		e.Forecast.add(p.forecast)
		e.Assist.add(p.assist)
		fsec += capped(p.forecast)
		asec += capped(p.assist)
		f, a := *p.forecast.Reworks, *p.assist.Reworks
		deltas = append(deltas, a-f)
		if f > 0 && a == 0 {
			e.ForecastOnlyReworked++
		}
		if a > 0 && f == 0 {
			e.AssistOnlyReworked++
		}
	}
	e.Forecast.finish(fsec)
	e.Assist.finish(asec)
	e.CappedSecondsDifference = ratio(asec-fsec, len(ps))
	f, a := e.Forecast.Reworks, e.Assist.Reworks
	e.ReworkDifference = ratio(float64(a-f), len(ps))
	e.ReworkReductionPct = ratio(100*float64(f-a), f)
	if len(ps) > 1 {
		e.ReworkDifference95 = interval(func(r *rand.Rand) float64 {
			sum := 0
			for range deltas {
				sum += deltas[r.IntN(len(deltas))]
			}
			return float64(sum) / float64(len(deltas))
		})
	}
	pv := mcnemar(e.ForecastOnlyReworked, e.AssistOnlyReworked)
	e.McNemarP = &pv
	countP := countSwap(deltas)
	e.CountSwapP = &countP
	if complete {
		ok := f > 0 && 2*a <= f && e.Assist.Completed >= e.Forecast.Completed
		e.TargetReached = &ok
	}
	return e
}

// Mann-Whitney interpretation of AUC. Equal scores receive half credit.
func auc(pos, neg []float64) float64 {
	points := 0
	for _, p := range pos {
		for _, n := range neg {
			if p > n {
				points += 2
			} else if p == n {
				points++
			}
		}
	}
	return float64(points) / float64(2*len(pos)*len(neg))
}

func evaluate(controls []*observation, risks map[string]prediction) accuracy {
	s := accuracy{N: len(controls)}
	var pos, neg []float64
	var total, err, frozen float64
	for _, o := range controls {
		p := risks[o.Case]
		v := *p.Risk
		y := 0.0
		if *o.Reworks > 0 {
			y = 1
			pos = append(pos, v)
			if *p.Flag {
				s.TruePositive++
			} else {
				s.FalseNegative++
			}
		} else {
			neg = append(neg, v)
			if *p.Flag {
				s.FalsePositive++
			} else {
				s.TrueNegative++
			}
		}
		total += v
		err += (v - y) * (v - y)
		frozen += (frozenRisk - y) * (frozenRisk - y)
	}
	s.Precision = ratio(float64(s.TruePositive), s.TruePositive+s.FalsePositive)
	s.Recall = ratio(float64(s.TruePositive), len(pos))
	s.FalsePositiveRate = ratio(float64(s.FalsePositive), len(neg))
	s.MeanRisk = ratio(total, s.N)
	s.ObservedRate = ratio(float64(len(pos)), s.N)
	s.Brier = ratio(err, s.N)
	s.FrozenBrier = ratio(frozen, s.N)
	if len(pos) > 0 && len(neg) > 0 {
		v := auc(pos, neg)
		s.AUC = &v
	}
	// Resample within the two observed classes, preserving prevalence.
	if len(pos) > 1 && len(neg) > 1 {
		pp, nn := slices.Clone(pos), slices.Clone(neg)
		s.AUC95 = interval(func(r *rand.Rand) float64 {
			for i := range pp {
				pp[i] = pos[r.IntN(len(pos))]
			}
			for i := range nn {
				nn[i] = neg[r.IntN(len(neg))]
			}
			return auc(pp, nn)
		})
	}
	return s
}

func analyze(obs []observation, pred []prediction) (report, error) {
	var out report
	risks := map[string]prediction{}
	if len(pred) != pairs {
		return out, fmt.Errorf("need %d frozen predictions", pairs)
	}
	for _, p := range pred {
		if p.ID == "" || risks[p.ID].ID != "" || p.Risk == nil || *p.Risk < 0 || *p.Risk > 1 || p.Flag == nil {
			return out, fmt.Errorf("invalid or duplicate prediction %q", p.ID)
		}
		risks[p.ID] = p
		if *p.Flag {
			out.PredictedFlags++
		}
	}
	var slots [pairs]pair
	seen := map[string]int{}
	for i := range obs {
		o := &obs[i]
		if o.Pair < 1 || o.Pair > pairs || risks[o.Case].ID == "" ||
			o.Completed == nil || o.FirstPass == nil || o.Reworks == nil ||
			*o.Reworks < 0 || *o.Reworks > 2 || o.FailedTests < 0 || o.EffortRequests < 0 || o.InfraRetries < 0 ||
			o.Wall == nil || *o.Wall < 0 || (*o.FirstPass && *o.Reworks != 0) {
			return out, fmt.Errorf("invalid observation %d", i+1)
		}
		if prior := seen[o.Case]; prior != 0 && prior != o.Pair {
			return out, fmt.Errorf("reused case %s", o.Case)
		}
		seen[o.Case] = o.Pair
		p := &slots[o.Pair-1]
		switch {
		case o.Arm == "forecast" && p.forecast == nil:
			p.forecast = o
		case o.Arm == "assist" && p.assist == nil:
			p.assist = o
		default:
			return out, fmt.Errorf("invalid or duplicate arm in pair %d", o.Pair)
		}
	}
	out.Observed = len(obs)
	var all, flags []pair
	var controls []*observation
	for i := range out.Batches {
		var block, flagged []pair
		for _, p := range slots[i*blockSize : (i+1)*blockSize] {
			if p.forecast != nil {
				controls = append(controls, p.forecast)
			}
			if p.forecast == nil || p.assist == nil {
				continue
			}
			if p.forecast.Case != p.assist.Case {
				return out, fmt.Errorf("unmatched cases in pair %d", p.forecast.Pair)
			}
			block = append(block, p)
			if *risks[p.forecast.Case].Flag {
				flagged = append(flagged, p)
			}
		}
		done := len(block) == blockSize
		out.Batches[i] = batch{i + 1, compare(block, done), compare(flagged, done)}
		all = append(all, block...)
		flags = append(flags, flagged...)
	}
	out.Complete = len(all) == pairs
	out.Unpaired = out.Observed - 2*len(all)
	out.Overall = compare(all, out.Complete)
	out.Flagged = compare(flags, out.Complete)
	out.Controls = evaluate(controls, risks)
	return out, nil
}

func read(path string, v any) error {
	var b []byte
	var e error
	if path == "-" {
		b, e = io.ReadAll(os.Stdin)
	} else {
		b, e = os.ReadFile(path)
	}
	if e != nil {
		return e
	}
	return json.Unmarshal(b, v)
}

func run() error {
	in := flag.String("results", "-", "coding/score results JSON or - for stdin")
	file := flag.String("predictions", "predictions.json", "frozen case predictions JSON")
	flag.Parse()
	if flag.NArg() != 0 || (*file == "-" && *in == "-") {
		return fmt.Errorf("use -predictions FILE -results FILE, with at most one input from stdin")
	}
	var data struct{ Observations json.RawMessage }
	var obs []observation
	var pred []prediction
	if err := read(*file, &pred); err != nil {
		return err
	}
	if err := read(*in, &data); err != nil {
		return err
	}
	if err := json.Unmarshal(data.Observations, &obs); err != nil {
		return err
	}
	out, err := analyze(obs, pred)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(out)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
