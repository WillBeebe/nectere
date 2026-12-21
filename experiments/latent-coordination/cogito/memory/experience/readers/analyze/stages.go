package main

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/memory/experience/readers/evidence"
)

// Primary comparisons always preserve every assignment. The treatment cannot
// affect upstream retries. Only compare stage durations on matched completions.
type stageArm struct {
	WitnessOnly, TestsOnly, BothRejected                          int
	UpstreamRetries, RepairRetries, FailedGrades                  int
	FirstGradePassed, FirstExtendedPassed, AcceptedExtendedPassed int
	VerifiedChecks, PartialUsage                                  int
	ModelCalls, Input, Cached, Output                             int64
}

type stageEffects struct {
	BeforeClaimSeconds, RepairSeconds, RepairRetries *effect
	OldRetries, NewRetries                           int
}

type stages struct {
	Old, New                                           stageArm
	RepairRetries                                      *effect
	MatchedCompletions, ChangedAdvice, UnchangedAdvice stageEffects
}

type observation struct {
	r *row
	d evidence.Detail
	q evidence.Probes
}

func (x observation) validate() error {
	r, d, q := x.r, x.d, x.q
	n := len(q.Primary)
	if r.Pair != d.Pair || r.Pair != q.Pair || d.Arm != r.Arm || q.Arm != r.Arm ||
		d.RepairRetries < 0 || d.UpstreamRetries < 0 || d.RepairRetries+d.UpstreamRetries != *r.Reworks ||
		d.RepairSeconds < 0 || d.RepairSeconds > *r.Seconds || d.Input+d.Output != *r.Tokens ||
		n > len(d.Dissent) || n != len(q.Extended) || n > d.RepairRetries+1 || (*r.Completed && (n != d.RepairRetries+1 || !q.Primary[n-1] || d.RepairSeconds == 0)) ||
		d.FirstGradePassed != (n > 0 && q.Primary[0]) {
		return fmt.Errorf("inconsistent stage data for pair %d arm %s", r.Pair, r.Arm)
	}
	failed := 0
	for i, pass := range q.Primary {
		if !pass {
			failed++
			if q.Extended[i] {
				return fmt.Errorf("extended tests lost primary failure")
			}
		}
	}
	if failed != d.FailedGrades {
		return fmt.Errorf("inconsistent grade count")
	}
	return nil
}

func (a *stageArm) add(x observation) {
	d, q := x.d, x.q
	a.RepairRetries += d.RepairRetries
	a.UpstreamRetries += d.UpstreamRetries
	a.FailedGrades += d.FailedGrades
	for i, ok := range q.Primary {
		switch {
		case d.Dissent[i] && !ok:
			a.BothRejected++
		case d.Dissent[i]:
			a.WitnessOnly++
		case !ok:
			a.TestsOnly++
		}
	}
	if d.FirstGradePassed {
		a.FirstGradePassed++
	}
	if len(q.Extended) > 0 && q.Extended[0] {
		a.FirstExtendedPassed++
	}
	if *x.r.Completed && q.Extended[len(q.Extended)-1] {
		a.AcceptedExtendedPassed++
	}
	a.VerifiedChecks += d.Checks
	if d.UsagePartial {
		a.PartialUsage++
	}
	a.ModelCalls += d.ModelCalls
	a.Input += d.Input
	a.Cached += d.Cached
	a.Output += d.Output
}

type stageSample struct {
	before, repair, retries []value
	old, new                int
}

func (s *stageSample) add(o, n observation) {
	s.before = append(s.before, value{*o.r.Seconds - o.d.RepairSeconds, *n.r.Seconds - n.d.RepairSeconds})
	s.repair = append(s.repair, value{o.d.RepairSeconds, n.d.RepairSeconds})
	s.retries = append(s.retries, value{float64(o.d.RepairRetries), float64(n.d.RepairRetries)})
	s.old += o.d.RepairRetries
	s.new += n.d.RepairRetries
}

func (s stageSample) effects() stageEffects {
	return stageEffects{estimate(s.before), estimate(s.repair), estimate(s.retries), s.old, s.new}
}

// The primary analyzer validates pairing, order-independent arm membership
// and exposure first. The auxiliary files must follow rows.json in lockstep.
func stageReport(rows []row, details []evidence.Detail, probes []evidence.Probes) (*stages, error) {
	if len(details) != len(rows) || len(probes) != len(rows) {
		return nil, fmt.Errorf("incomplete supplemental cohort")
	}
	byPair := make(map[int]map[string]observation)
	for i := range rows {
		r := &rows[i]
		x := observation{r, details[i], probes[i]}
		if err := x.validate(); err != nil {
			return nil, err
		}
		if byPair[r.Pair] == nil {
			byPair[r.Pair] = make(map[string]observation)
		}
		byPair[r.Pair][r.Arm] = x
	}
	var out stages
	var matched, changed, same stageSample
	var retries []value
	for i := 1; i <= len(rows)/2; i++ {
		o, n := byPair[i]["old"], byPair[i]["new"]
		if o.r == nil || n.r == nil {
			return nil, fmt.Errorf("incomplete stage pair %d", i)
		}
		out.Old.add(o)
		out.New.add(n)
		retries = append(retries, value{float64(o.d.RepairRetries), float64(n.d.RepairRetries)})
		if *o.r.Completed && *n.r.Completed {
			matched.add(o, n)
			if *o.r.Exposed && *n.r.Exposed {
				if *o.r.Advice != *n.r.Advice {
					changed.add(o, n)
				} else {
					same.add(o, n)
				}
			}
		}
	}
	out.RepairRetries = estimate(retries)
	out.MatchedCompletions = matched.effects()
	out.ChangedAdvice = changed.effects()
	out.UnchangedAdvice = same.effects()
	return &out, nil
}

func readJSON(path string, dest any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, dest)
}
