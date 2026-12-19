package replay

import (
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"reflect"
)

type policy struct {
	Wins       float64 `json:"wins"`
	Losses     float64 `json:"losses"`
	Draws      float64 `json:"draws_or_stops"`
	Visits     float64 `json:"visits"`
	Capped     float64 `json:"capped"`
	Points     float64 `json:"points"`
	Score      float64 `json:"score_pct"`
	MeanVisits float64 `json:"mean_visits"`
}

type effect struct {
	PP       float64    `json:"pp"`
	Margin   float64    `json:"margin_pp"`
	Interval [2]float64 `json:"interval_pp"`
	Better   int        `json:"better"`
	Worse    int        `json:"worse"`
	Tied     int        `json:"tied"`
}

type domain struct {
	Attempted int                       `json:"attempted"`
	Reached   int                       `json:"reached"`
	Unreached int                       `json:"unreached"`
	Contexts  [9]int                    `json:"contexts"`
	ByStage   map[string]map[string]int `json:"by_stage"`
	ByAction  map[string]int            `json:"by_action"`
	Policies  map[string]policy         `json:"policies"`
	Effects   map[string]effect         `json:"memory_minus"`
	Passed    bool                      `json:"passed"`
}

type paired struct {
	effect
	sum, squares int64
}

func (d *paired) add(q int) {
	d.sum += int64(q)
	d.squares += int64(q * q)
	switch {
	case q > 0:
		d.Better++
	case q < 0:
		d.Worse++
	default:
		d.Tied++
	}
}

func (d paired) finish(n int64) effect {
	// Quarter-points keep the within-seed 50/50 control exact. Take the
	// square root before rounding to float64, as in the original analysis.
	v := big.NewRat(n*d.squares-d.sum*d.sum, 16*n*(n-1))
	variance := new(big.Float).SetPrec(128).SetRat(v)
	sd, _ := variance.Sqrt(variance).Float64()
	d.PP = float64(d.sum) / float64(4*n) * 100
	d.Margin = critical * 100 * sd / math.Sqrt(float64(n))
	d.Interval = [2]float64{d.PP - d.Margin, d.PP + d.Margin}
	return d.effect
}

func score(rows []row, choices [9]int) domain {
	n := len(rows)
	out := domain{
		Attempted: attempts, Reached: n, Unreached: attempts - n,
		ByStage: map[string]map[string]int{}, ByAction: map[string]int{},
		Policies: map[string]policy{}, Effects: map[string]effect{},
	}
	for _, s := range stages {
		out.ByStage[s] = map[string]int{}
		for _, a := range actions {
			out.ByStage[s][a] = 0
			out.ByAction[a] = 0
		}
	}
	diffs := map[string]paired{}
	for _, r := range rows {
		ctx := 3*r.key[2] + r.key[3]
		k := choices[ctx]
		out.Contexts[ctx]++
		out.ByStage[stages[r.key[2]]][actions[k]]++
		out.ByAction[actions[k]]++
		// Store the coin policy's average outcome before comparing it to memory.
		add := func(name string, result, extra, capped int, weight float64) {
			v := out.Policies[name]
			switch result {
			case 1:
				v.Wins += weight
			case -1:
				v.Losses += weight
			case 0:
				v.Draws += weight
			}
			v.Visits += weight * (float64(r.probe) + float64(extra))
			v.Capped += weight * float64(capped)
			v.Points += weight * float64(result+1) / 2
			out.Policies[name] = v
			if name != "memory" && name != "coin" {
				d := diffs[name]
				d.add(2 * (r.result[k] - result))
				diffs[name] = d
			}
		}
		for i, a := range actions {
			add(a, r.result[i], r.extra[i], r.capped[i], 1)
		}
		add("memory", r.result[k], r.extra[k], r.capped[k], 1)
		add("full", r.full, r.reference-r.probe, 0, 1)
		add("unconditional_runner", r.other, 0, 0, 1)
		if k == 2 {
			add("replace_runner", r.other, 0, 0, 1)
			add("blind_runner", r.other, 0, 0, 1)
		} else {
			add("replace_runner", r.result[k], r.extra[k], r.capped[k], 1)
			add("blind_runner", r.result[0], 0, 0, 1)
		}
		for i := 1; i <= 2; i++ {
			add("coin", r.result[i], r.extra[i], r.capped[i], 0.5)
		}
		d := diffs["coin"]
		d.add(2*r.result[k] - r.result[1] - r.result[2])
		diffs["coin"] = d
	}
	for name, v := range out.Policies {
		v.Score = v.Points / float64(n) * 100
		v.MeanVisits = v.Visits / float64(n)
		out.Policies[name] = v
	}
	for name, d := range diffs {
		out.Effects[name] = d.finish(int64(n))
	}
	out.Passed = true
	for _, name := range actions {
		out.Passed = out.Passed && out.Effects[name].Interval[0] > 0
	}
	return out
}

type Report struct {
	Chess    domain  `json:"chess"`
	Checkers domain  `json:"checkers"`
	Promote  bool    `json:"promote"`
	Critical float64 `json:"critical_se"`
}

// Verify recomputes the entire report and requires identical fields and values.
// Integer and floating-point spellings of an equal JSON number are equivalent.
func Verify(dir string, logs Logs) (Report, error) {
	var report Report
	choices, err := frozen(dir, logs)
	if err != nil {
		return report, err
	}
	dest := [2]*domain{&report.Chess, &report.Checkers}
	for i, game := range games {
		rows, err := logs.read(dir, i, false)
		if err != nil {
			return report, err
		}
		*dest[i] = score(rows, choices[game])
	}
	report.Critical = critical
	report.Promote = report.Chess.Passed && report.Checkers.Passed
	var want, got any
	if err := readJSON(dir, "results.json", &want); err != nil {
		return report, err
	}
	raw, err := json.Marshal(report)
	if err != nil {
		return report, err
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		return report, err
	}
	if !reflect.DeepEqual(got, want) {
		return report, fmt.Errorf("paired score differs from frozen results")
	}
	return report, nil
}
