// Package forgetting estimates the next independent binary grade for one
// recurring source. An optional check is the only action it can suggest.
package forgetting

import (
	"math"

	"github.com/WillBeebe/nectere/v2/cogitamus/forgetting/internal/rules"
)

//go:generate sh -c "faric go -package rules policy.fari > internal/rules/policy_gen.go"

// Window is the number of independent checks in a source's training tape.
const Window = 16

// Forecast reports disagreement probabilities. RiskPPM preserves the
// decision precision of the study. The coarser BPS fields are for reporting.
// FourBPS and AdaptiveBPS are the last-four and fixed-hazard controls.
// A disagreement forecast need not be a calibrated coding risk.
type Forecast struct {
	Checks      int  `json:"checks"`
	RiskPPM     int  `json:"risk_ppm"`
	RiskBPS     int  `json:"risk_bps"`
	FourBPS     int  `json:"four_bps"`
	AdaptiveBPS int  `json:"adaptive_bps"`
	Check       bool `json:"check"`
}

// Predict reads a chronological prefix, oldest observation first. True
// means a verified disagreement (e.g. a rejected first submission). Give
// each source its own grades. Exclude unresolved work, forecasts, later
// revisions and feedback from the pair being judged. No grade is retained
// by this function. Beyond the study horizon, restart on the latest window.
func Predict(grades []bool) Forecast {
	grades = grades[max(0, len(grades)-Window):]
	risk := millionths(learned(grades))
	check, err := rules.Check(len(grades) > 0, uint64(risk))
	recent := grades[max(0, len(grades)-4):]
	misses := 0
	for _, miss := range recent {
		if miss {
			misses++
		}
	}
	return Forecast{
		Checks: len(grades), RiskPPM: risk, RiskBPS: bps(risk),
		FourBPS:     bps(millionths(mean(misses, len(recent)))),
		AdaptiveBPS: bps(millionths(adaptive(grades))),
		Check:       err == nil && check,
	}
}

func millionths(p float64) int { return int(math.Floor(float64(p*1e6) + .5)) }
func bps(ppm int) int          { return (ppm + 50) / 100 }

// Frozen eight-decimal parameters from Cogitamus 27a62ed, lab/talk/
// forgetting-dynamics.json, models.learned. The training population
// comprised sequences of answers from synthetic measuring instruments.
func learned(grades []bool) float64 {
	state := [3]float64{.48257663, .28355206, .23387131}
	emit := [3]float64{.07672878, .49877097, .92725755}
	transition := [3][3]float64{
		{.97616387, .00051813, .023318},
		{.00459072, .99095057, .00445871},
		{.04537281, .00164486, .95298233},
	}
	for _, miss := range grades {
		for j, p := range emit {
			if !miss {
				p = 1 - p
			}
			state[j] *= p
		}
		z := state[0] + state[1] + state[2]
		// Explicitly round products before summation on FMA-capable hosts.
		var next [3]float64
		for i, w := range state {
			for j, t := range transition[i] {
				next[j] += float64((w / z) * t)
			}
		}
		state = next
	}
	var p float64
	for i, w := range state {
		p += float64(w * emit[i])
	}
	return p
}

func mean(misses, n int) float64 { return float64(misses+1) / float64(n+3) }

// The original adaptive control mixes Beta(1,2) predictors over all
// suffixes. At each observation 10% of the prior mass starts a fresh run.
func adaptive(grades []bool) float64 {
	const restart = .1
	if len(grades) == 0 {
		return mean(0, 0)
	}
	var mass [Window + 1]float64
	var misses [Window + 1]int
	for n, miss := range grades {
		// Update longest suffix first so that old mass is still available.
		var z float64
		for k := n; k >= 0; k-- {
			prior := (1 - restart) * mass[k]
			if k == 0 {
				prior = restart
			}
			p := mean(misses[k], k)
			misses[k+1] = misses[k]
			if miss {
				misses[k+1]++
			} else {
				p = 1 - p
			}
			mass[k+1] = prior * p
			z += mass[k+1]
		}
		for k := 1; k <= n+1; k++ {
			mass[k] /= z
		}
	}
	p := restart * mean(0, 0)
	for k := 1; k <= len(grades); k++ {
		p += float64((1 - restart) * mass[k] * mean(misses[k], k))
	}
	return p
}
