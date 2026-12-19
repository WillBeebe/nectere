package paired

import (
	"math/rand/v2"
	"slices"
)

type Report struct {
	Assignments, HorizonSeconds int
	PlanChecked, Adaptive       bool
	Overall                     Comparison
	Batches                     [pairs / block]Comparison
}

type Arm struct {
	Assigned, Completed, FirstPass, AcceptedZeroRework int
	Reworks, Reworked, FailedTests, InfraRetries       int
	EffortRequests, Lowered, Switches                  int
	ReworkReceipts, Flagged, ChecksRequested, Raised   int
}

// Seconds reports both the time reduction and the inverse time ratio.
// Positive assist-minus-forecast differences mean additional time.
type Seconds struct {
	Pairs, Faster, Slower, Tied                            int
	ForecastMean, AssistMean, ForecastMedian, AssistMedian float64
	MeanDifference, MedianDifference                       float64
	ReductionPct, SpeedupFactor                            float64
	MeanDifference95                                       *[2]float64
}

type Comparison struct {
	FirstPair, LastPair                                                         int
	Forecast, Assist                                                            Arm
	BothCompleted, ForecastOnlyCompleted, AssistOnlyCompleted, NeitherCompleted int
	ForecastOnlyReworked, AssistOnlyReworked                                    int
	ReworkDifferencePerAssignment                                               float64
	ReworkDifference95                                                          *[2]float64
	ReworkReductionPct                                                          *float64
	ReworkCountSwapP                                                            float64
	CappedWall                                                                  *Seconds
	MatchedWall, MatchedWorker                                                  *Seconds
	CappedWallWaveDifference95, ReworkWaveDifference95                          *[2]float64
	ByMode                                                                      map[string]*Exposure `json:",omitempty"`
}

type Exposure struct {
	Forecast, Assist Arm
}

func (a *Arm) add(x *row) {
	a.Assigned++
	if *x.Completed {
		a.Completed++
		if *x.Reworks == 0 {
			a.AcceptedZeroRework++
		}
		if *x.FirstPass {
			a.FirstPass++
		}
	}
	a.Reworks += *x.Reworks
	if *x.Reworks > 0 {
		a.Reworked++
	}
	a.FailedTests += x.FailedTests
	a.InfraRetries += *x.InfraRetries
	a.EffortRequests += x.EffortRequests
	a.Lowered += x.Lowered
	a.Switches += x.Switches
	if d := x.ReworkDecision; d != nil {
		a.ReworkReceipts++
		if d.Flag {
			a.Flagged++
		}
		if d.Check {
			a.ChecksRequested++
		}
		if d.Effort {
			a.Raised++
		}
	}
}

func capped(x *row) float64 {
	if !*x.Completed {
		return horizon
	}
	return min(horizon, x.Wall)
}

func compare(ps []pair) Comparison {
	c := Comparison{FirstPair: ps[0].f.Pair, LastPair: ps[len(ps)-1].f.Pair}
	var all, wall, worker times
	var reworks []float64
	for _, p := range ps {
		f, a := p.f, p.a
		c.Forecast.add(f)
		c.Assist.add(a)
		if d := f.AdaptiveDecision; d != nil {
			if c.ByMode == nil {
				c.ByMode = map[string]*Exposure{}
			}
			g := c.ByMode[d.Mode]
			if g == nil {
				g = &Exposure{}
				c.ByMode[d.Mode] = g
			}
			g.Forecast.add(f)
			g.Assist.add(a)
		}
		switch {
		case *a.Completed && *f.Completed:
			c.BothCompleted++
			wall.add(f.Wall, a.Wall)
			worker.add(f.Worker, a.Worker)
		case *a.Completed:
			c.AssistOnlyCompleted++
		case *f.Completed:
			c.ForecastOnlyCompleted++
		default:
			c.NeitherCompleted++
		}
		if *f.Reworks > 0 && *a.Reworks == 0 {
			c.ForecastOnlyReworked++
		}
		if *a.Reworks > 0 && *f.Reworks == 0 {
			c.AssistOnlyReworked++
		}
		all.add(capped(f), capped(a))
		reworks = append(reworks, float64(*a.Reworks-*f.Reworks))
	}
	f, a := c.Forecast.Reworks, c.Assist.Reworks
	if f > 0 {
		v := 100 * float64(f-a) / float64(f)
		c.ReworkReductionPct = &v
	}
	c.ReworkDifferencePerAssignment = float64(a-f) / float64(len(ps))
	c.ReworkDifference95 = interval(reworks)
	c.ReworkCountSwapP = countSwap(ps)
	if len(ps) == pairs {
		c.CappedWallWaveDifference95 = interval(waves(all.delta))
		c.ReworkWaveDifference95 = interval(waves(reworks))
	}
	c.CappedWall = all.summarize()
	c.MatchedWall = wall.summarize()
	c.MatchedWorker = worker.summarize()
	return c
}

// Exact two-sided tail for total rework under independent within-pair
// label swaps. At most 50 pairs and 2 extra generations per arm keep the
// support within [-100, 100] and the number of assignments below 2^51.
func countSwap(ps []pair) float64 {
	const offset = 2 * pairs
	type dist [2*offset + 1]uint64
	hist := dist{offset: 1}
	total := 0
	for _, p := range ps {
		delta := *p.a.Reworks - *p.f.Reworks
		total += delta
		var next dist
		for i, n := range hist {
			if n > 0 {
				next[i-delta] += n
				next[i+delta] += n
			}
		}
		hist = next
	}
	var tail uint64
	for i, n := range hist {
		if max(i-offset, offset-i) >= max(total, -total) {
			tail += n
		}
	}
	return float64(tail) / float64(uint64(1)<<len(ps))
}

type times struct{ f, a, delta []float64 }

func (s *times) add(f, a float64) {
	s.f = append(s.f, f)
	s.a = append(s.a, a)
	s.delta = append(s.delta, a-f)
}

func (s times) summarize() *Seconds {
	n := len(s.delta)
	if n == 0 {
		return nil
	}
	v := &Seconds{Pairs: n, MeanDifference95: interval(s.delta)}
	for i, d := range s.delta {
		v.ForecastMean += s.f[i]
		v.AssistMean += s.a[i]
		v.MeanDifference += d
		switch {
		case d < 0:
			v.Faster++
		case d > 0:
			v.Slower++
		default:
			v.Tied++
		}
	}
	v.ReductionPct = -100 * v.MeanDifference / v.ForecastMean
	v.SpeedupFactor = v.ForecastMean / v.AssistMean
	v.ForecastMean /= float64(n)
	v.AssistMean /= float64(n)
	v.MeanDifference /= float64(n)
	v.ForecastMedian = median(s.f)
	v.AssistMedian = median(s.a)
	v.MedianDifference = median(s.delta)
	return v
}

func median(v []float64) float64 {
	slices.Sort(v)
	return (v[(len(v)-1)/2] + v[len(v)/2]) / 2
}

// Group five consecutive pairs to preserve within-wave load dependence.
// Only meaningful when the runner launched each such group together.
func waves(d []float64) []float64 {
	waves := make([]float64, len(d)/5)
	for i, v := range d {
		waves[i/5] += v / 5
	}
	return waves
}

// Resample whole paired differences using the same seed and order-statistic
// convention as coding/score. This remains descriptive under shared learning.
func interval(d []float64) *[2]float64 {
	if len(d) < 2 {
		return nil
	}
	draws := make([]float64, 10000)
	r := rand.New(rand.NewPCG(71, 911))
	for i := range draws {
		for range d {
			draws[i] += d[r.IntN(len(d))] / float64(len(d))
		}
	}
	slices.Sort(draws)
	return &[2]float64{draws[250], draws[9749]}
}
