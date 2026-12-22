package policyopt

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

const (
	// DefaultWilsonZ is the 95% two-sided normal quantile used for Wilson intervals.
	DefaultWilsonZ = 1.959963984540054
	// DefaultBetaMass is the 95% central credible mass used for Beta intervals.
	DefaultBetaMass = 0.95
	// DefaultBetaPrior is the Jeffreys conjugate prior pseudo-count (0.5, 0.5).
	DefaultBetaPrior = 0.5
)

// Interval holds a bounded binomial proportion estimate along with Wilson score
// bounds, Beta posterior credible bounds, and optional USD-weighted effective
// sample metrics.
type Interval struct {
	Mean         float64 `json:"mean"`
	Lower        float64 `json:"lower"`
	Upper        float64 `json:"upper"`
	BetaMean     float64 `json:"beta_mean"`
	BetaLower    float64 `json:"beta_lower"`
	BetaUpper    float64 `json:"beta_upper"`
	WeightedMean float64 `json:"weighted_mean"`
	EffectiveN   float64 `json:"effective_n"`
	Successes    int     `json:"successes"`
	Total        int     `json:"total"`
}

// ParamProposal represents one bounded, confidence-gated tuning change for any
// of the 21 Fari 2 policy.ParamKeys.
type ParamProposal struct {
	Profile       string  `json:"profile"`
	Key           string  `json:"key"`
	OldValue      string  `json:"old_value"`
	NewValue      string  `json:"new_value"`
	Reason        string  `json:"reason"`
	Samples       int     `json:"samples"`
	EffectiveN    float64 `json:"effective_n,omitempty"`
	LowerCI       float64 `json:"lower_ci,omitempty"`
	UpperCI       float64 `json:"upper_ci,omitempty"`
	TotalCostUSD  float64 `json:"total_cost_usd,omitempty"`
	TotalSavedUSD float64 `json:"total_saved_usd,omitempty"`
}

// ProposalBundle aggregates rule, pair, and 21-key parameter proposals produced
// by the policyopt learner and optional validated LLM patches.
type ProposalBundle struct {
	Rules  []modeltaper.Replay     `json:"rules,omitempty"`
	Pairs  []modeltaper.PairReplay `json:"pairs,omitempty"`
	Params []ParamProposal         `json:"params,omitempty"`
}

// HasChanges reports whether any rule, pair, or parameter proposal exists.
func (pb ProposalBundle) HasChanges() bool {
	return len(pb.Rules) > 0 || len(pb.Pairs) > 0 || len(pb.Params) > 0
}

// WilsonInterval computes the Wilson score confidence interval (mean, lower,
// upper) for successes/total at two-sided z-score z (defaults to 95% if z <= 0).
func WilsonInterval(successes, total int, z float64) (mean, lower, upper float64) {
	if z <= 0 {
		z = DefaultWilsonZ
	}
	if total <= 0 {
		return 0, 0, 1
	}
	if successes < 0 {
		successes = 0
	} else if successes > total {
		successes = total
	}
	n := float64(total)
	p := float64(successes) / n
	return wilsonFromFrac(p, n, z)
}

func wilsonFromFrac(p, effN, z float64) (mean, lower, upper float64) {
	if z <= 0 {
		z = DefaultWilsonZ
	}
	if effN <= 0 {
		return 0, 0, 1
	}
	p = clamp01(p)
	z2 := z * z
	denom := 1.0 + z2/effN
	center := (p + z2/(2.0*effN)) / denom
	rad := (z / denom) * math.Sqrt((p*(1.0-p)+z2/(4.0*effN))/effN)
	lower = clamp01(center - rad)
	upper = clamp01(center + rad)
	return p, lower, upper
}

// BetaCredibleInterval computes the posterior mean and equal-tailed credible
// interval [lower, upper] covering mass (default 0.95) for Beta(alpha, beta).
func BetaCredibleInterval(alpha, beta, mass float64) (mean, lower, upper float64) {
	if alpha <= 0 || beta <= 0 {
		return 0.5, 0, 1
	}
	if mass <= 0 || mass >= 1 {
		mass = DefaultBetaMass
	}
	mean = alpha / (alpha + beta)
	tail := (1.0 - mass) / 2.0
	lower = betaQuantile(tail, alpha, beta)
	upper = betaQuantile(1.0-tail, alpha, beta)
	if lower > mean {
		lower = mean
	}
	if upper < mean {
		upper = mean
	}
	return clamp01(mean), clamp01(lower), clamp01(upper)
}

func clamp01(v float64) float64 {
	if v < 0 || math.IsNaN(v) {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

func betaQuantile(q, a, b float64) float64 {
	if q <= 0 {
		return 0
	}
	if q >= 1 {
		return 1
	}
	lo, hi := 0.0, 1.0
	for range 64 {
		mid := 0.5 * (lo + hi)
		if regularizedIncompleteBeta(mid, a, b) < q {
			lo = mid
		} else {
			hi = mid
		}
	}
	return 0.5 * (lo + hi)
}

func regularizedIncompleteBeta(x, a, b float64) float64 {
	if x <= 0 {
		return 0
	}
	if x >= 1 {
		return 1
	}
	la, _ := math.Lgamma(a)
	lb, _ := math.Lgamma(b)
	lab, _ := math.Lgamma(a + b)
	bt := math.Exp(lab - la - lb + a*math.Log(x) + b*math.Log(1.0-x))
	if x < (a+1.0)/(a+b+2.0) {
		return clamp01(bt * betaCF(a, b, x) / a)
	}
	return clamp01(1.0 - bt*betaCF(b, a, 1.0-x)/b)
}

func betaCF(a, b, x float64) float64 {
	const (
		maxIter = 200
		eps     = 1e-12
		tiny    = 1e-30
	)
	qab := a + b
	qap := a + 1.0
	qam := a - 1.0
	c := 1.0
	d := 1.0 - qab*x/qap
	if math.Abs(d) < tiny {
		d = tiny
	}
	d = 1.0 / d
	h := d
	for m := 1; m <= maxIter; m++ {
		mf := float64(m)
		m2 := 2.0 * mf
		aa := mf * (b - mf) * x / ((qam + m2) * (a + m2))
		d = 1.0 + aa*d
		if math.Abs(d) < tiny {
			d = tiny
		}
		c = 1.0 + aa/c
		if math.Abs(c) < tiny {
			c = tiny
		}
		d = 1.0 / d
		h *= d * c

		aa = -(a + mf) * (qab + mf) * x / ((a + m2) * (qap + m2))
		d = 1.0 + aa*d
		if math.Abs(d) < tiny {
			d = tiny
		}
		c = 1.0 + aa/c
		if math.Abs(c) < tiny {
			c = tiny
		}
		d = 1.0 / d
		del := d * c
		h *= del
		if math.Abs(del-1.0) <= eps {
			break
		}
	}
	return h
}

type metricAccumulator struct {
	count           int
	successes       int
	sumW            float64
	sumW2           float64
	weightedSuccess float64
}

func (m *metricAccumulator) add(success, n int, weightPerSample float64) {
	if n <= 0 {
		return
	}
	if success < 0 {
		success = 0
	} else if success > n {
		success = n
	}
	if weightPerSample <= 0 || math.IsNaN(weightPerSample) || math.IsInf(weightPerSample, 0) {
		weightPerSample = 1.0
	}
	m.count += n
	m.successes += success
	m.sumW += float64(n) * weightPerSample
	m.sumW2 += float64(n) * weightPerSample * weightPerSample
	m.weightedSuccess += float64(success) * weightPerSample
}

func (m metricAccumulator) interval() Interval {
	if m.count <= 0 {
		return Interval{Lower: 0, Upper: 1, BetaMean: 0.5, BetaLower: 0, BetaUpper: 1}
	}
	effN := float64(m.count)
	wMean := float64(m.successes) / effN
	if m.sumW > 0 && m.sumW2 > 0 {
		effN = (m.sumW * m.sumW) / m.sumW2
		wMean = clamp01(m.weightedSuccess / m.sumW)
	}
	// Blend raw count with USD-weighted empirical proportion so high-dollar
	// cohorts steer confidence bounds without artificially inflating sample count.
	boundedEffN := math.Min(float64(m.count), effN)
	if boundedEffN <= 0 {
		boundedEffN = float64(m.count)
	}
	_, wLo, wHi := wilsonFromFrac(wMean, boundedEffN, DefaultWilsonZ)
	rawMean := float64(m.successes) / float64(m.count)

	wSuccessPseudo := wMean * boundedEffN
	wFailPseudo := (1.0 - wMean) * boundedEffN
	bMean, bLo, bHi := BetaCredibleInterval(DefaultBetaPrior+wSuccessPseudo, DefaultBetaPrior+wFailPseudo, DefaultBetaMass)
	return Interval{
		Mean:         rawMean,
		Lower:        wLo,
		Upper:        wHi,
		BetaMean:     bMean,
		BetaLower:    bLo,
		BetaUpper:    bHi,
		WeightedMean: wMean,
		EffectiveN:   boundedEffN,
		Successes:    m.successes,
		Total:        m.count,
	}
}

type cohortStats struct {
	all           cohortCounters
	thinking      cohortCounters
	model         cohortCounters
	down          cohortCounters
	up            cohortCounters
	warm          cohortCounters
	short         cohortCounters
	singleJump    cohortCounters
	totalCostUSD  float64
	totalSavedUSD float64
	costValidN    int
	savingsValidN int
	warmPreserved int
	warmBusted    int
	warmPresW     float64
	warmPresW2    float64
	warmPresSuccW float64
	baselineMag   float64
}

type cohortCounters struct {
	trials      metricAccumulator
	gen1        metricAccumulator
	accepted    metricAccumulator
	rejected    metricAccumulator
	escalations metricAccumulator
	dissents    metricAccumulator
	busted      metricAccumulator
}

func (c *cohortCounters) addRow(r modeltaper.Replay, w float64) {
	n := r.Accepted + r.Rejected
	if n <= 0 {
		return
	}
	c.trials.add(n, n, w)
	c.gen1.add(r.Gen1Accepted, n, w)
	c.accepted.add(r.Accepted, n, w)
	c.rejected.add(r.Rejected, n, w)
	c.escalations.add(r.Escalations, n, w)
	c.dissents.add(r.Dissents, n, w)
	if kvN := r.CachePreserved + r.CacheBusted; kvN > 0 {
		c.busted.add(r.CacheBusted, kvN, w)
	}
}

func rowUSDMagnitude(r modeltaper.Replay) (float64, bool) {
	if r.CostValidN <= 0 {
		return 0, false
	}
	saved := 0.0
	if r.SavingsValidN > 0 {
		saved = math.Abs(r.TotalSavedUSD)
	}
	mag := (math.Abs(r.TotalCostUSD) + saved) / float64(r.CostValidN)
	if mag <= 0 || math.IsNaN(mag) || math.IsInf(mag, 0) {
		return 0, false
	}
	return mag, true
}

func rowUSDWeight(r modeltaper.Replay, baselineMag float64) float64 {
	mag, ok := rowUSDMagnitude(r)
	if !ok || baselineMag <= 0 {
		return 1.0
	}
	ratio := mag / baselineMag
	if ratio < 0.25 {
		ratio = 0.25
	} else if ratio > 4.0 {
		ratio = 4.0
	}
	// Extra weight when rows show net dollar losses alongside failures, or
	// substantial realized USD savings alongside clean passes.
	if r.TotalCostUSD > 0 && r.SavingsValidN > 0 {
		if r.TotalSavedUSD < 0 && (r.Rejected+r.Escalations+r.Dissents) > 0 {
			ratio = math.Min(4.0, ratio*1.25)
		} else if r.TotalSavedUSD > r.TotalCostUSD*0.10 && r.Gen1Accepted == r.Accepted+r.Rejected {
			ratio = math.Min(4.0, ratio*1.15)
		}
	}
	return ratio
}

func aggregateCohorts(rows []modeltaper.Replay, obs []modeltaper.Observation) map[string]*cohortStats {
	// First pass computes per-profile baseline USD magnitude per cost-valid trial.
	type usdBase struct {
		sumMag float64
		count  int
	}
	byProfBase := make(map[string]*usdBase)
	for _, r := range rows {
		if r.Profile == "default" {
			continue
		}
		if mag, ok := rowUSDMagnitude(r); ok {
			b := byProfBase[r.Profile]
			if b == nil {
				b = &usdBase{}
				byProfBase[r.Profile] = b
			}
			b.sumMag += mag * float64(r.CostValidN)
			b.count += r.CostValidN
		}
	}

	out := make(map[string]*cohortStats)
	get := func(id string) *cohortStats {
		cs := out[id]
		if cs == nil {
			base := 1.0
			if b := byProfBase[id]; b != nil && b.count > 0 {
				base = b.sumMag / float64(b.count)
			}
			cs = &cohortStats{baselineMag: base}
			out[id] = cs
		}
		return cs
	}

	for _, r := range rows {
		if r.Profile == "default" {
			continue
		}
		n := r.Accepted + r.Rejected
		kvN := r.CachePreserved + r.CacheBusted
		if n == 0 && kvN == 0 {
			continue
		}
		cs := get(r.Profile)
		cs.totalCostUSD += r.TotalCostUSD
		cs.costValidN += r.CostValidN
		if r.SavingsValidN > 0 {
			cs.totalSavedUSD += r.TotalSavedUSD
			cs.savingsValidN += r.SavingsValidN
		}
		w := rowUSDWeight(r, cs.baselineMag)

		if kvN > 0 && (r.State.CacheState == "warm" || r.State.CacheState == "") {
			cs.warmPreserved += r.CachePreserved
			cs.warmBusted += r.CacheBusted
			cs.warmPresW += float64(kvN) * w
			cs.warmPresW2 += float64(kvN) * w * w
			cs.warmPresSuccW += float64(r.CachePreserved) * w
		}
		if n == 0 {
			continue
		}
		cs.all.addRow(r, w)
		switch r.State.Direction {
		case "down":
			cs.down.addRow(r, w)
		case "up":
			cs.up.addRow(r, w)
		}
		switch r.State.Category {
		case "thinking_effort":
			cs.thinking.addRow(r, w)
		case "model_tier":
			cs.model.addRow(r, w)
		}
		if r.State.CacheState == "warm" {
			cs.warm.addRow(r, w)
		}
		if r.State.RemainingBin == "short" {
			cs.short.addRow(r, w)
		}
		if r.OriginalAction == policy.ActionSingleJump {
			cs.singleJump.addRow(r, w)
		}
	}

	for _, o := range obs {
		if !o.Completed || o.Profile == "" || o.Profile == "default" {
			continue
		}
		if o.CachePreserved == nil {
			continue
		}
		isPureKV := o.Outcome == modeltaper.ObservationKindKV || o.ObservationKind == modeltaper.ObservationKindKV
		isSwitch := o.ObservationKind == modeltaper.ObservationKindSwitch
		if !isPureKV && !isSwitch {
			continue
		}
		if isPureKV && !o.State.Valid() {
			continue
		}
		if o.State.CacheState != "warm" {
			continue
		}
		cs := get(o.Profile)
		w := 1.0
		if o.CostValid && cs.baselineMag > 0 {
			saved := 0.0
			if o.SavingsValid {
				saved = math.Abs(o.SavedUSD)
			}
			mag := math.Abs(o.CostUSD) + saved
			if mag > 0 {
				w = math.Max(0.25, math.Min(4.0, mag/cs.baselineMag))
			}
		}
		if *o.CachePreserved {
			cs.warmPreserved++
			cs.warmPresSuccW += w
		} else {
			cs.warmBusted++
		}
		cs.warmPresW += w
		cs.warmPresW2 += w * w
	}

	return out
}

func (cs *cohortStats) warmPreserveInterval() Interval {
	tot := cs.warmPreserved + cs.warmBusted
	if tot <= 0 {
		return Interval{Lower: 0, Upper: 1, BetaMean: 0.5, BetaLower: 0, BetaUpper: 1}
	}
	acc := metricAccumulator{
		count:           tot,
		successes:       cs.warmPreserved,
		sumW:            cs.warmPresW,
		sumW2:           cs.warmPresW2,
		weightedSuccess: cs.warmPresSuccW,
	}
	return acc.interval()
}

func (cs *cohortStats) netSavingsRatio() float64 {
	if cs.savingsValidN == 0 {
		return 0
	}
	if cs.totalCostUSD <= 0 {
		if cs.totalSavedUSD > 0 {
			return 0.25
		}
		if cs.totalSavedUSD < 0 {
			return -0.25
		}
		return 0
	}
	return cs.totalSavedUSD / cs.totalCostUSD
}

func (cs *cohortStats) costExposureNegative() bool {
	if cs.costValidN == 0 || cs.savingsValidN == 0 {
		return false
	}
	return cs.totalSavedUSD < 0 || (cs.totalCostUSD > 0 && cs.totalSavedUSD == 0 && cs.all.escalations.count > 0 && cs.all.gen1.interval().Upper < 0.85)
}

func (cs *cohortStats) savingsHealthy(minCostSamples int) bool {
	if cs.savingsValidN == 0 {
		return false
	}
	if cs.costValidN < minCostSamples || cs.savingsValidN < minCostSamples {
		return cs.totalSavedUSD > 0
	}
	return cs.totalSavedUSD > 0 && cs.netSavingsRatio() >= 0.02
}

// SuggestParams derives statistically gated, TotalCostUSD/TotalSavedUSD-weighted
// bounded parameter updates across all 21 policy.ParamKeys using Wilson score
// and Beta credible intervals.
func SuggestParams(cat *modeltaper.Catalog, rows []modeltaper.Replay, obs []modeltaper.Observation, minSamples int) []ParamProposal {
	if cat == nil {
		return nil
	}
	if minSamples <= 0 {
		minSamples = modeltaper.MinimumSamples
	}
	cohorts := aggregateCohorts(rows, obs)
	ids := make([]string, 0, len(cohorts))
	for id := range cohorts {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	var out []ParamProposal
	for _, id := range ids {
		cs := cohorts[id]
		t, ok := cat.Get(id)
		if !ok {
			continue
		}
		p := t.Params
		allN := cs.all.trials.count
		warmKV := cs.warmPreserved + cs.warmBusted

		// Require either full sample threshold or meaningful warm KV sample count.
		if allN < minSamples && warmKV < modeltaper.MinimumKVMixedSamples {
			continue
		}

		gen1CI := cs.all.gen1.interval()
		escCI := cs.all.escalations.interval()
		dissentCI := cs.all.dissents.interval()
		rejCI := cs.all.rejected.interval()
		warmCI := cs.warmPreserveInterval()
		netROI := cs.netSavingsRatio()

		addInt := func(key string, cur, delta, lo, hi int, ci Interval, samples int, reason string) int {
			if !AllowsLiveProfileMutation(id, key) {
				return cur
			}
			next := clampBoundedInt(cur, cur+delta, lo, hi)
			if next == cur {
				return cur
			}
			out = append(out, ParamProposal{
				Profile:       id,
				Key:           key,
				OldValue:      strconv.Itoa(cur),
				NewValue:      strconv.Itoa(next),
				Reason:        reason,
				Samples:       samples,
				EffectiveN:    ci.EffectiveN,
				LowerCI:       ci.Lower,
				UpperCI:       ci.Upper,
				TotalCostUSD:  cs.totalCostUSD,
				TotalSavedUSD: cs.totalSavedUSD,
			})
			return next
		}
		addString := func(key, cur, next string, ci Interval, samples int, reason string) {
			if !AllowsLiveProfileMutation(id, key) {
				return
			}
			if next == cur || next == "" {
				return
			}
			out = append(out, ParamProposal{
				Profile:       id,
				Key:           key,
				OldValue:      cur,
				NewValue:      next,
				Reason:        reason,
				Samples:       samples,
				EffectiveN:    ci.EffectiveN,
				LowerCI:       ci.Lower,
				UpperCI:       ci.Upper,
				TotalCostUSD:  cs.totalCostUSD,
				TotalSavedUSD: cs.totalSavedUSD,
			})
		}

		usdTag := fmt.Sprintf("cost=$%.2f saved=$%.2f", cs.totalCostUSD, cs.totalSavedUSD)

		// 1. min_conf_thinking [50, 99]
		if allN >= minSamples {
			thGen1 := gen1CI
			thEsc := escCI
			thN := allN
			if cs.thinking.trials.count >= max(6, minSamples/2) {
				thGen1 = cs.thinking.gen1.interval()
				thEsc = cs.thinking.escalations.interval()
				thN = cs.thinking.trials.count
			}
			if thGen1.Upper < 0.88 || thGen1.BetaUpper < 0.88 || thEsc.Lower >= 0.15 {
				step := 3
				if thGen1.Upper < 0.78 || cs.costExposureNegative() {
					step = 5
				}
				addInt("min_conf_thinking", p.MinConfThinking, step, 50, 99, thGen1, thN,
					fmt.Sprintf("Tighten thinking gate (gen1=[%.0f%%,%.0f%%] esc_lo=%.0f%% %s n=%d).",
						thGen1.Lower*100, thGen1.Upper*100, thEsc.Lower*100, usdTag, thN))
			} else if thN >= minSamples*2 && thGen1.Lower >= 0.88 && thGen1.BetaLower >= 0.88 && thEsc.Upper <= 0.10 && cs.totalSavedUSD >= 0 && p.MinConfThinking > 55 {
				addInt("min_conf_thinking", p.MinConfThinking, -2, 55, 99, thGen1, thN,
					fmt.Sprintf("Relax thinking gate on strong Wilson/Beta CI (gen1_lo=%.0f%% esc_hi=%.0f%% %s n=%d).",
						thGen1.Lower*100, thEsc.Upper*100, usdTag, thN))
			}

			// 2. min_conf_model [50, 99]
			mGen1 := gen1CI
			mEsc := escCI
			mN := allN
			if cs.model.trials.count >= max(6, minSamples/2) {
				mGen1 = cs.model.gen1.interval()
				mEsc = cs.model.escalations.interval()
				mN = cs.model.trials.count
			}
			if mGen1.Upper < 0.88 || mGen1.BetaUpper < 0.88 || mEsc.Lower >= 0.15 {
				step := 3
				if mGen1.Upper < 0.78 || cs.costExposureNegative() {
					step = 5
				}
				addInt("min_conf_model", p.MinConfModel, step, 50, 99, mGen1, mN,
					fmt.Sprintf("Tighten model-tier gate (gen1=[%.0f%%,%.0f%%] esc_lo=%.0f%% %s n=%d).",
						mGen1.Lower*100, mGen1.Upper*100, mEsc.Lower*100, usdTag, mN))
			} else if mN >= minSamples*2 && mGen1.Lower >= 0.90 && mGen1.BetaLower >= 0.90 && mEsc.Upper <= 0.08 && cs.totalSavedUSD > 0 && p.MinConfModel > 60 {
				addInt("min_conf_model", p.MinConfModel, -2, 60, 99, mGen1, mN,
					fmt.Sprintf("Relax model-tier gate safely (gen1_lo=%.0f%% esc_hi=%.0f%% %s n=%d).",
						mGen1.Lower*100, mEsc.Upper*100, usdTag, mN))
			}

			// 3. min_conf_escalate [50, 99]
			if dissentCI.Lower >= 0.15 || (rejCI.Lower >= 0.20 && cs.costExposureNegative()) {
				addInt("min_conf_escalate", p.MinConfEscalate, -3, 50, 99, dissentCI, allN,
					fmt.Sprintf("Lower escalation threshold on verified dissents/rework (dissent_lo=%.0f%% %s n=%d).",
						dissentCI.Lower*100, usdTag, allN))
			} else if escCI.Lower >= 0.18 && dissentCI.Upper <= 0.12 && cs.totalCostUSD > cs.totalSavedUSD {
				addInt("min_conf_escalate", p.MinConfEscalate, 3, 50, 99, escCI, allN,
					fmt.Sprintf("Raise escalation gate to curb low-dissent ping-pong (esc_lo=%.0f%% %s n=%d).",
						escCI.Lower*100, usdTag, allN))
			}
		}

		// 4. cache_margin_pct [100, 300] & 5. cache_ttl_sec [30, 7200] & 13. kv_cache_preserved
		if warmKV >= modeltaper.MinimumKVMixedSamples {
			bustLower := 1.0 - warmCI.Upper
			if bustLower >= 0.20 || (warmCI.WeightedMean <= 0.65 && warmKV >= minSamples/2) || (cs.warmBusted*2 >= warmKV && cs.costExposureNegative()) {
				addInt("cache_margin_pct", p.CacheMarginPct, 5, 100, 300, warmCI, warmKV,
					fmt.Sprintf("Raise KV break-even margin (preserve_hi=%.0f%% %s warm_n=%d).",
						warmCI.Upper*100, usdTag, warmKV))
				addInt("cache_ttl_sec", p.CacheTTLSec, -5, 30, 7200, warmCI, warmKV,
					fmt.Sprintf("Shorten KV freshness TTL after warm busts (preserve_hi=%.0f%% warm_n=%d).",
						warmCI.Upper*100, warmKV))
			} else if warmKV >= minSamples && warmCI.Lower >= 0.85 && warmCI.BetaLower >= 0.82 && cs.totalSavedUSD >= 0 {
				addInt("cache_margin_pct", p.CacheMarginPct, -5, 105, 300, warmCI, warmKV,
					fmt.Sprintf("Lower KV margin on high warm preservation (preserve_lo=%.0f%% %s warm_n=%d).",
						warmCI.Lower*100, usdTag, warmKV))
				addInt("cache_ttl_sec", p.CacheTTLSec, 5, 30, 7200, warmCI, warmKV,
					fmt.Sprintf("Extend KV freshness TTL on reliable warm survival (preserve_lo=%.0f%% warm_n=%d).",
						warmCI.Lower*100, warmKV))
			}

			if warmCI.Lower >= 0.78 && warmCI.BetaLower >= 0.75 && cs.totalSavedUSD >= 0 && p.KVDefault != policy.KVPreserve {
				addString("kv_cache_preserved", string(p.KVDefault), string(policy.KVPreserve), warmCI, warmKV,
					fmt.Sprintf("Promote default KV policy to preserve (preserve_lo=%.0f%% warm_n=%d).",
						warmCI.Lower*100, warmKV))
			} else if bustLower >= 0.45 && p.KVDefault != policy.KVBust {
				addString("kv_cache_preserved", string(p.KVDefault), string(policy.KVBust), warmCI, warmKV,
					fmt.Sprintf("Set default KV policy to bust on verified cold-miss risk (bust_lo=%.0f%% warm_n=%d).",
						bustLower*100, warmKV))
			}
		}

		if allN < minSamples {
			continue
		}

		// 6. max_switches_per_gen [1, 8]
		if escCI.Lower >= 0.18 || (escCI.WeightedMean >= 0.25 && warmKV > 0 && 1.0-warmCI.Upper >= 0.20) {
			addInt("max_switches_per_gen", p.MaxSwitchesPerGen, -1, 1, 8, escCI, allN,
				fmt.Sprintf("Cap switches per gen on thrash/escalation CI (esc_lo=%.0f%% n=%d).", escCI.Lower*100, allN))
		} else if allN >= minSamples*2 && gen1CI.Lower >= 0.90 && escCI.Upper <= 0.06 && cs.savingsHealthy(minSamples) && p.MaxSwitchesPerGen < 4 {
			addInt("max_switches_per_gen", p.MaxSwitchesPerGen, 1, 1, 4, gen1CI, allN,
				fmt.Sprintf("Allow extra switch on clean high-savings cohort (gen1_lo=%.0f%% %s n=%d).", gen1CI.Lower*100, usdTag, allN))
		}

		// 7. min_model_calls [1, 32] & 12. allow_lite_tail
		shortN := cs.short.trials.count
		shortGen1 := gen1CI
		shortEsc := escCI
		shortRej := rejCI
		shortDissent := dissentCI
		if shortN >= max(4, minSamples/2) {
			shortGen1 = cs.short.gen1.interval()
			shortEsc = cs.short.escalations.interval()
			shortRej = cs.short.rejected.interval()
			shortDissent = cs.short.dissents.interval()
		} else {
			shortN = allN
		}
		if shortEsc.Lower >= 0.18 || shortRej.Lower >= 0.20 || (shortDissent.Lower >= 0.15 && cs.costExposureNegative()) {
			addInt("min_model_calls", p.MinModelCalls, 1, 1, 8, shortRej, shortN,
				fmt.Sprintf("Require more model calls before tapering (short_rej_lo=%.0f%% short_esc_lo=%.0f%% n=%d).",
					shortRej.Lower*100, shortEsc.Lower*100, shortN))
			if p.AllowLiteTail {
				addString("allow_lite_tail", strconv.FormatBool(p.AllowLiteTail), "false", shortRej, shortN,
					fmt.Sprintf("Disable lite tail after short-horizon rework/dissent (n=%d).", shortN))
			}
		} else if shortN >= max(6, minSamples) && shortGen1.Lower >= 0.88 && shortEsc.Upper <= 0.08 && shortDissent.Upper <= 0.08 && cs.totalSavedUSD >= 0 {
			if p.MinModelCalls > 1 && allN >= minSamples*2 && cs.totalSavedUSD > 0 {
				addInt("min_model_calls", p.MinModelCalls, -1, 1, 32, shortGen1, shortN,
					fmt.Sprintf("Lower min_model_calls on verified short-tail quality (gen1_lo=%.0f%% n=%d).",
						shortGen1.Lower*100, shortN))
			}
			if !p.AllowLiteTail {
				addString("allow_lite_tail", strconv.FormatBool(p.AllowLiteTail), "true", shortGen1, shortN,
					fmt.Sprintf("Enable lite tail on strong short-horizon Wilson CI (gen1_lo=%.0f%% %s n=%d).",
						shortGen1.Lower*100, usdTag, shortN))
			}
		}

		// 8. min_steps [1, 128]
		if cs.thinking.trials.count >= max(6, minSamples/2) {
			tEsc := cs.thinking.escalations.interval()
			tRej := cs.thinking.rejected.interval()
			tGen1 := cs.thinking.gen1.interval()
			tN := cs.thinking.trials.count
			if tEsc.Lower >= 0.18 || tRej.Lower >= 0.20 {
				addInt("min_steps", p.MinSteps, 2, 1, 32, tRej, tN,
					fmt.Sprintf("Increase min_steps guard on thinking-effort instability (esc_lo=%.0f%% n=%d).",
						tEsc.Lower*100, tN))
			} else if tN >= minSamples*2 && tGen1.Lower >= 0.90 && cs.totalSavedUSD > 0 && p.MinSteps > 2 {
				addInt("min_steps", p.MinSteps, -1, 2, 128, tGen1, tN,
					fmt.Sprintf("Relax min_steps slightly on clean thinking savings (gen1_lo=%.0f%% %s n=%d).",
						tGen1.Lower*100, usdTag, tN))
			}
		}

		// 9. switch_cooldown_sec [5, 600]
		if escCI.Lower >= 0.16 || (warmKV >= modeltaper.MinimumKVMixedSamples && 1.0-warmCI.Upper >= 0.25) {
			addInt("switch_cooldown_sec", p.SwitchCooldownSec, 5, 5, 600, escCI, allN,
				fmt.Sprintf("Lengthen switch cooldown on frequent escalations/busts (esc_lo=%.0f%% n=%d).",
					escCI.Lower*100, allN))
		} else if allN >= minSamples*2 && gen1CI.Lower >= 0.92 && escCI.Upper <= 0.05 && cs.totalSavedUSD > 0 && p.SwitchCooldownSec > 10 {
			addInt("switch_cooldown_sec", p.SwitchCooldownSec, -5, 10, 600, gen1CI, allN,
				fmt.Sprintf("Tighten switch cooldown to harvest verified savings faster (gen1_lo=%.0f%% n=%d).",
					gen1CI.Lower*100, allN))
		}

		// 10. base_rank [1, 4]
		if gen1CI.BetaUpper < 0.78 || (dissentCI.Lower >= 0.20 && cs.costExposureNegative()) {
			addInt("base_rank", p.BaseRank, 1, 1, 4, gen1CI, allN,
				fmt.Sprintf("Raise base_rank on persistent Gen1/dissent deficit (gen1_beta_hi=%.0f%% %s n=%d).",
					gen1CI.BetaUpper*100, usdTag, allN))
		} else if allN >= minSamples*2 && gen1CI.Lower >= 0.92 && dissentCI.Upper <= 0.05 && cs.savingsHealthy(minSamples) && p.BaseRank > 1 {
			addInt("base_rank", p.BaseRank, -1, 1, 4, gen1CI, allN,
				fmt.Sprintf("Lower base_rank to reduce baseline cost on clean Wilson CI (gen1_lo=%.0f%% %s n=%d).",
					gen1CI.Lower*100, usdTag, allN))
		}

		// 11. single_jump_on_bust (bool)
		if cs.singleJump.trials.count >= max(4, minSamples/2) {
			sjRej := cs.singleJump.rejected.interval()
			sjGen1 := cs.singleJump.gen1.interval()
			if (sjRej.Lower >= 0.25 || sjGen1.Upper < 0.75) && cs.costExposureNegative() && p.SingleJumpOnBust {
				addString("single_jump_on_bust", "true", "false", sjRej, cs.singleJump.trials.count,
					fmt.Sprintf("Disable single_jump_on_bust after costly single-jump rework (rej_lo=%.0f%% %s).",
						sjRej.Lower*100, usdTag))
			} else if sjGen1.Lower >= 0.85 && cs.totalSavedUSD > 0 && !p.SingleJumpOnBust {
				addString("single_jump_on_bust", "false", "true", sjGen1, cs.singleJump.trials.count,
					fmt.Sprintf("Enable single_jump_on_bust on profitable single-jump CI (gen1_lo=%.0f%% %s).",
						sjGen1.Lower*100, usdTag))
			}
		} else if warmKV >= modeltaper.MinimumKVMixedSamples && 1.0-warmCI.Upper >= 0.30 && !p.SingleJumpOnBust {
			addString("single_jump_on_bust", "false", "true", warmCI, warmKV,
				fmt.Sprintf("Enable single_jump_on_bust to avoid staircase KV busts (warm_n=%d).", warmKV))
		}

		// 14. taper_model_mode (active|shadow|off)
		downGen1 := gen1CI
		downN := allN
		if cs.down.trials.count >= minSamples {
			downGen1 = cs.down.gen1.interval()
			downN = cs.down.trials.count
		}
		if downN >= minSamples*2 && downGen1.Upper < 0.70 && cs.totalSavedUSD < 0 && p.TaperModelMode == policy.ModelModeActive {
			addString("taper_model_mode", string(p.TaperModelMode), string(policy.ModelModeShadow), downGen1, downN,
				fmt.Sprintf("Demote taper specialist to shadow on low Gen1 & negative savings (gen1_hi=%.0f%% %s n=%d).",
					downGen1.Upper*100, usdTag, downN))
		} else if downN >= minSamples && downGen1.Lower >= 0.88 && cs.totalSavedUSD > 0 && p.TaperModelMode == policy.ModelModeShadow {
			addString("taper_model_mode", string(p.TaperModelMode), string(policy.ModelModeActive), downGen1, downN,
				fmt.Sprintf("Promote taper specialist to active on verified shadow wins (gen1_lo=%.0f%% %s n=%d).",
					downGen1.Lower*100, usdTag, downN))
		}

		// 15. cost_model_mode (active|shadow|off)
		if cs.costValidN >= minSamples*2 && cs.totalSavedUSD < 0 && escCI.Lower >= 0.18 && p.CostModelMode == policy.ModelModeActive {
			addString("cost_model_mode", string(p.CostModelMode), string(policy.ModelModeShadow), escCI, cs.costValidN,
				fmt.Sprintf("Demote cost specialist to shadow on negative net USD & escalations (%s n=%d).",
					usdTag, cs.costValidN))
		} else if cs.costValidN >= minSamples && cs.savingsHealthy(minSamples) && gen1CI.Lower >= 0.82 && p.CostModelMode == policy.ModelModeShadow {
			addString("cost_model_mode", string(p.CostModelMode), string(policy.ModelModeActive), gen1CI, cs.costValidN,
				fmt.Sprintf("Promote cost specialist to active on positive ROI (%s n=%d).",
					usdTag, cs.costValidN))
		}

		// 16. start_model_mode (active|shadow|off)
		if allN >= minSamples*2 && gen1CI.Upper < 0.72 && escCI.Lower >= 0.20 && p.StartModelMode == policy.ModelModeActive {
			addString("start_model_mode", string(p.StartModelMode), string(policy.ModelModeShadow), escCI, allN,
				fmt.Sprintf("Demote start specialist to shadow on frequent initial escalations (esc_lo=%.0f%% n=%d).",
					escCI.Lower*100, allN))
		} else if allN >= minSamples && gen1CI.Lower >= 0.88 && escCI.Upper <= 0.08 && p.StartModelMode == policy.ModelModeShadow {
			addString("start_model_mode", string(p.StartModelMode), string(policy.ModelModeActive), gen1CI, allN,
				fmt.Sprintf("Promote start specialist to active (gen1_lo=%.0f%% n=%d).", gen1CI.Lower*100, allN))
		}

		// 17. arbiter_mode (active|shadow|off)
		if allN >= minSamples*2 && dissentCI.Lower >= 0.22 && cs.costExposureNegative() && p.ArbiterMode == policy.ModelModeActive {
			addString("arbiter_mode", string(p.ArbiterMode), string(policy.ModelModeShadow), dissentCI, allN,
				fmt.Sprintf("Demote arbiter to shadow on elevated witness dissent CI (dissent_lo=%.0f%% %s n=%d).",
					dissentCI.Lower*100, usdTag, allN))
		} else if allN >= minSamples && dissentCI.Upper <= 0.08 && gen1CI.Lower >= 0.88 && p.ArbiterMode == policy.ModelModeShadow {
			addString("arbiter_mode", string(p.ArbiterMode), string(policy.ModelModeActive), dissentCI, allN,
				fmt.Sprintf("Promote arbiter to active on low dissent CI (gen1_lo=%.0f%% n=%d).",
					gen1CI.Lower*100, allN))
		}

		// 18 & 19. budget_tight_pct [5, 80] and budget_critical_pct [1, min(50, tight-1)]
		newBudgetTight := p.BudgetTightPct
		if cs.costValidN >= max(4, minSamples/2) && cs.savingsValidN >= max(4, minSamples/2) &&
			cs.totalSavedUSD <= 0 && (gen1CI.Upper < 0.85 || escCI.Lower >= 0.14 || netROI < 0) {
			newBudgetTight = addInt("budget_tight_pct", p.BudgetTightPct, 4, 5, 80, gen1CI, cs.costValidN,
				fmt.Sprintf("Raise budget_tight_pct guard on net negative USD exposure (%s n=%d).", usdTag, cs.costValidN))
			addInt("budget_critical_pct", p.BudgetCriticalPct, 2, 1, min(50, newBudgetTight-1), gen1CI, cs.costValidN,
				fmt.Sprintf("Raise budget_critical_pct proportionally (%s n=%d).", usdTag, cs.costValidN))
		} else if cs.savingsHealthy(minSamples) && gen1CI.Lower >= 0.90 && p.BudgetTightPct > 15 {
			newBudgetCrit := addInt("budget_critical_pct", p.BudgetCriticalPct, -2, 4, min(50, p.BudgetTightPct-1), gen1CI, cs.costValidN,
				fmt.Sprintf("Relax budget_critical_pct slightly on strong net USD savings (%s n=%d).", usdTag, cs.costValidN))
			addInt("budget_tight_pct", p.BudgetTightPct, -2, max(12, newBudgetCrit+1), 80, gen1CI, cs.costValidN,
				fmt.Sprintf("Relax budget_tight_pct slightly on verified savings (%s n=%d).", usdTag, cs.costValidN))
		}

		// 20 & 21. quota_tight_pct [5, 80] and quota_critical_pct [1, min(50, tight-1)]
		qEsc := escCI
		qRej := rejCI
		qGen1 := gen1CI
		qN := allN
		if cs.model.trials.count >= max(6, minSamples/2) {
			qEsc = cs.model.escalations.interval()
			qRej = cs.model.rejected.interval()
			qGen1 = cs.model.gen1.interval()
			qN = cs.model.trials.count
		}
		if qEsc.Lower >= 0.15 || (qRej.Lower >= 0.18 && cs.costExposureNegative()) {
			newQuotaTight := addInt("quota_tight_pct", p.QuotaTightPct, 4, 5, 80, qEsc, qN,
				fmt.Sprintf("Raise quota_tight_pct on model escalation/rework CI (esc_lo=%.0f%% %s n=%d).",
					qEsc.Lower*100, usdTag, qN))
			addInt("quota_critical_pct", p.QuotaCriticalPct, 2, 1, min(50, newQuotaTight-1), qEsc, qN,
				fmt.Sprintf("Raise quota_critical_pct proportionally (esc_lo=%.0f%% n=%d).",
					qEsc.Lower*100, qN))
		} else if qN >= minSamples*2 && qGen1.Lower >= 0.92 && qEsc.Upper <= 0.06 && cs.totalSavedUSD > 0 && p.QuotaTightPct > 12 {
			newQuotaCrit := addInt("quota_critical_pct", p.QuotaCriticalPct, -2, 4, min(50, p.QuotaTightPct-1), qGen1, qN,
				fmt.Sprintf("Relax quota_critical_pct slightly on clean quota CI (gen1_lo=%.0f%% %s n=%d).",
					qGen1.Lower*100, usdTag, qN))
			addInt("quota_tight_pct", p.QuotaTightPct, -2, max(10, newQuotaCrit+1), 80, qGen1, qN,
				fmt.Sprintf("Relax quota_tight_pct slightly on verified savings (gen1_lo=%.0f%% %s n=%d).",
					qGen1.Lower*100, usdTag, qN))
		}
	}
	return out
}

// ProposeBundle runs deterministic rule/pair proposals through cat.Propose and
// computes policyopt's 21-parameter Wilson/Beta/USD proposals across cohorts.
func ProposeBundle(cat *modeltaper.Catalog, obs []modeltaper.Observation, minSamples, minKVSamples int) ProposalBundle {
	if cat == nil {
		return ProposalBundle{}
	}
	if minSamples <= 0 {
		minSamples = modeltaper.MinimumSamples
	}
	if minKVSamples <= 0 {
		minKVSamples = modeltaper.MinimumKVSamples
	}
	base := cat.Propose(obs, minSamples, minKVSamples)
	rows := cat.ReplayObservationsWithMin(obs, 1)
	return ProposalBundle{
		Rules:  base.Rules,
		Pairs:  base.Pairs,
		Params: SuggestParams(cat, rows, obs, minSamples),
	}
}

// BuildBundleOverlay compiles a ProposalBundle (rules, pairs, and all 21
// policy.ParamKeys) into a validated, deterministic Fari 2 policy.Bundle overlay.
func BuildBundleOverlay(cat *modeltaper.Catalog, existing *policy.Bundle, pb ProposalBundle) (policy.Bundle, []string, error) {
	overlay := policy.Bundle{Schema: policy.Schema, Tapers: map[string]policy.Taper{}}
	if existing != nil {
		overlay = modeltaper.CloneBundle(*existing)
		if overlay.Schema == "" {
			overlay.Schema = policy.Schema
		}
		if overlay.Tapers == nil {
			overlay.Tapers = map[string]policy.Taper{}
		}
	}
	if !pb.HasChanges() {
		return overlay, nil, nil
	}

	type draft struct {
		base    policy.Taper
		exact   map[string]policy.Rule
		pairs   map[string]policy.PairRule
		params  policy.Params
		comment string
		changed bool
	}
	drafts := make(map[string]*draft)
	getDraft := func(id string) (*draft, error) {
		if id == "default" || !policy.ValidID(id) {
			return nil, fmt.Errorf("policyopt: cannot modify protected or invalid taper profile %q", id)
		}
		if d, ok := drafts[id]; ok {
			return d, nil
		}
		base, ok := cat.Get(id)
		if !ok {
			return nil, fmt.Errorf("policyopt: unknown taper profile %q", id)
		}
		pairs := maps.Clone(base.Pairs)
		if pairs == nil {
			pairs = map[string]policy.PairRule{}
		}
		d := &draft{
			base:    base,
			exact:   base.ExpandRules(),
			pairs:   pairs,
			params:  base.Params,
			comment: extractFariHeaderComment(base.Source),
		}
		drafts[id] = d
		return d, nil
	}

	for _, r := range pb.Rules {
		if r.SuggestedAction == nil {
			continue
		}
		if r.State.Direction == "up" {
			return policy.Bundle{}, nil, fmt.Errorf("policyopt: refusing to mutate upward escalation rule on %s", r.Profile)
		}
		d, err := getDraft(r.Profile)
		if err != nil {
			return policy.Bundle{}, nil, err
		}
		nr := policy.Rule{Action: *r.SuggestedAction, Reason: sanitizeFariSingleLine(r.SuggestedReason)}
		if !nr.Valid() {
			return policy.Bundle{}, nil, fmt.Errorf("policyopt: invalid suggested rule for %s %s", r.Profile, r.State.Key())
		}
		if d.exact[r.State.Key()] != nr {
			d.exact[r.State.Key()] = nr
			d.changed = true
		}
	}

	for _, p := range pb.Pairs {
		if p.SuggestedStatus == nil {
			continue
		}
		d, err := getDraft(p.Profile)
		if err != nil {
			return policy.Bundle{}, nil, err
		}
		pr := policy.PairRule{Status: *p.SuggestedStatus, Reason: sanitizeFariSingleLine(p.SuggestedReason)}
		if !policy.ValidPair(p.Pair) || !pr.Valid() {
			return policy.Bundle{}, nil, fmt.Errorf("policyopt: invalid suggested pair rule %s on %s", p.Pair, p.Profile)
		}
		if d.pairs[p.Pair] != pr {
			d.pairs[p.Pair] = pr
			d.changed = true
		}
	}

	for _, pm := range pb.Params {
		if err := ValidateLiveParamMutation(pm.Profile, pm.Key); err != nil {
			return policy.Bundle{}, nil, err
		}
		d, err := getDraft(pm.Profile)
		if err != nil {
			return policy.Bundle{}, nil, err
		}
		updated, changed, err := applyBoundedParamChange(d.params, pm.Key, pm.NewValue)
		if err != nil {
			return policy.Bundle{}, nil, fmt.Errorf("policyopt: apply param %s on %s: %w", pm.Key, pm.Profile, err)
		}
		if changed {
			d.params = updated
			d.changed = true
		}
	}

	var changedIDs []string
	for id, d := range drafts {
		if !d.changed {
			continue
		}
		if err := d.params.Validate(); err != nil {
			return policy.Bundle{}, nil, fmt.Errorf("policyopt: invalid params for %s: %w", id, err)
		}
		compact := policy.CompactRules(d.exact)
		src, err := policy.RenderFari(d.comment, d.params, compact, d.pairs)
		if err != nil {
			return policy.Bundle{}, nil, fmt.Errorf("policyopt: render %s.fari: %w", id, err)
		}
		aliases := slices.Clone(d.base.Aliases)
		sort.Strings(aliases)
		var outPairs map[string]policy.PairRule
		if len(d.pairs) > 0 {
			outPairs = d.pairs
		}
		overlay.Tapers[id] = policy.Taper{
			Aliases: aliases,
			Digest:  policy.Digest(src),
			Source:  src,
			Rules:   compact,
			Pairs:   outPairs,
			Params:  d.params,
		}
		changedIDs = append(changedIDs, id)
	}
	sort.Strings(changedIDs)
	if len(changedIDs) == 0 {
		return overlay, nil, nil
	}
	if _, err := overlay.Index(); err != nil {
		return policy.Bundle{}, nil, fmt.Errorf("policyopt: validate overlay bundle: %w", err)
	}
	return overlay, changedIDs, nil
}

func applyBoundedParamChange(cur policy.Params, key, targetRaw string) (policy.Params, bool, error) {
	key = strings.TrimSpace(key)
	targetRaw = strings.TrimSpace(targetRaw)
	curRaw, ok := cur.Get(key)
	if !ok {
		return cur, false, fmt.Errorf("unsupported param key %q", key)
	}
	next := cur
	// Integer parameters are bounded per cycle to +/- MaxParamDeltaPerCycle and
	// clamped to Params.Validate() domain bounds.
	if bounds, isInt := intParamBounds(cur, key); isInt {
		curInt, err := strconv.Atoi(curRaw)
		if err != nil {
			return cur, false, err
		}
		wantInt, err := strconv.Atoi(targetRaw)
		if err != nil {
			return cur, false, err
		}
		clamped := clampBoundedInt(curInt, wantInt, bounds[0], bounds[1])
		if clamped == curInt {
			return cur, false, nil
		}
		if err := next.Set(key, strconv.Itoa(clamped)); err != nil {
			return cur, false, err
		}
		if err := next.Validate(); err != nil {
			return cur, false, err
		}
		return next, true, nil
	}
	if targetRaw == curRaw {
		return cur, false, nil
	}
	if err := next.Set(key, targetRaw); err != nil {
		return cur, false, err
	}
	if err := next.Validate(); err != nil {
		return cur, false, err
	}
	return next, true, nil
}

func intParamBounds(cur policy.Params, key string) ([2]int, bool) {
	switch key {
	case "min_conf_thinking", "min_conf_model", "min_conf_escalate":
		return [2]int{50, 99}, true
	case "cache_margin_pct":
		return [2]int{100, 300}, true
	case "cache_ttl_sec":
		return [2]int{30, 7200}, true
	case "max_switches_per_gen":
		return [2]int{1, 8}, true
	case "min_model_calls":
		return [2]int{1, 32}, true
	case "min_steps":
		return [2]int{1, 128}, true
	case "switch_cooldown_sec":
		return [2]int{5, 600}, true
	case "base_rank":
		return [2]int{1, 4}, true
	case "budget_tight_pct":
		return [2]int{max(5, cur.BudgetCriticalPct+1), 80}, true
	case "budget_critical_pct":
		return [2]int{1, min(50, cur.BudgetTightPct-1)}, true
	case "quota_tight_pct":
		return [2]int{max(5, cur.QuotaCriticalPct+1), 80}, true
	case "quota_critical_pct":
		return [2]int{1, min(50, cur.QuotaTightPct-1)}, true
	default:
		return [2]int{}, false
	}
}

func clampBoundedInt(cur, target, minV, maxV int) int {
	if target < minV {
		target = minV
	}
	if target > maxV {
		target = maxV
	}
	delta := target - cur
	if delta > modeltaper.MaxParamDeltaPerCycle {
		return min(maxV, cur+modeltaper.MaxParamDeltaPerCycle)
	}
	if delta < -modeltaper.MaxParamDeltaPerCycle {
		return max(minV, cur-modeltaper.MaxParamDeltaPerCycle)
	}
	return target
}

func extractFariHeaderComment(src string) string {
	var lines []string
	for i, raw := range strings.Split(src, "\n") {
		if i == 0 && strings.TrimSpace(raw) == "fari 2" {
			continue
		}
		trimmed := strings.TrimSpace(raw)
		if strings.HasPrefix(trimmed, "#") {
			lines = append(lines, strings.TrimSpace(strings.TrimPrefix(trimmed, "#")))
			continue
		}
		break
	}
	return strings.Join(lines, "\n")
}

func sanitizeFariSingleLine(s string) string {
	s = strings.NewReplacer("\r", " ", "\n", " ", "\x00", "").Replace(strings.TrimSpace(s))
	if s == "" {
		return "Updated from verified observations."
	}
	if len(s) > 500 {
		s = strings.TrimSpace(s[:500])
	}
	return s
}

func matchTrialProfile(cat *modeltaper.Catalog, names ...string) string {
	if cat == nil {
		return "default"
	}
	if prof := cat.Match(names...); prof != "default" {
		return prof
	}
	mp := modelprofile.Active()
	for _, raw := range names {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		if spec, ok := mp.FindModel(s); ok {
			if prof := cat.Match(spec.Alias, spec.Code, spec.Label); prof != "default" {
				return prof
			}
		}
		norm := strings.ToLower(s)
		if cut, ok := strings.CutPrefix(norm, "model_synth_"); ok && cut != "" {
			if prof := cat.Match(strings.ReplaceAll(cut, "_", "-")); prof != "default" {
				return prof
			}
		}
	}
	return "default"
}

func isTrialCostValid(tr decisions.TaperTrial) bool {
	if tr.CostValid != nil && !*tr.CostValid {
		return false
	}
	if math.IsNaN(tr.CostEstimateUSD) || math.IsInf(tr.CostEstimateUSD, 0) || tr.CostEstimateUSD < 0 {
		return false
	}
	if tr.Notes != "" {
		for _, tok := range strings.Split(tr.Notes, ";") {
			switch strings.TrimSpace(tok) {
			case "remote_aggregate_only", "remote_total_tokens_only", "remote_tokens_unavailable":
				return false
			}
		}
	}
	return true
}

type modelPosition struct {
	checkpoint string
	ladderIdx  int
	rank       int
	effort     int
}

func resolveModelPosition(cat *modeltaper.Catalog, rawModel, catName, cpGroup string) modelPosition {
	pos := modelPosition{ladderIdx: -1}
	s := strings.TrimSpace(rawModel)
	if s == "" {
		return pos
	}
	mp := modelprofile.Active()
	ladder := mp.EscalationLadder()
	findLadderIdx := func(cand string) int {
		for i, item := range ladder {
			if strings.EqualFold(strings.TrimSpace(item), strings.TrimSpace(cand)) {
				return i
			}
		}
		return -1
	}

	pos.ladderIdx = findLadderIdx(s)
	if spec, ok := mp.FindModel(s); ok {
		if pos.ladderIdx < 0 {
			pos.ladderIdx = findLadderIdx(spec.Alias)
		}
		if pos.ladderIdx < 0 {
			pos.ladderIdx = findLadderIdx(spec.Code)
		}
		if spec.Rank > 0 {
			pos.rank = spec.Rank
		}
		pos.checkpoint = strings.ToLower(strings.TrimSpace(spec.Checkpoint))
	}

	if cat != nil {
		if id := cat.Match(s); id != "default" {
			if pos.ladderIdx < 0 {
				pos.ladderIdx = findLadderIdx(id)
			}
			if t, ok := cat.Get(id); ok && pos.rank == 0 && t.Params.BaseRank > 0 {
				pos.rank = t.Params.BaseRank
			}
			if pos.checkpoint == "" && catName == "thinking_effort" {
				pos.checkpoint = id
			}
		}
	}

	tokRank, tokEffort, tokCP := inferRankAndEffortFromName(s)
	if pos.rank == 0 && tokRank > 0 {
		pos.rank = tokRank
	}
	if pos.effort == 0 && tokEffort > 0 {
		pos.effort = tokEffort
	}
	if pos.checkpoint == "" {
		if tokCP != "" {
			pos.checkpoint = tokCP
		} else if catName == "thinking_effort" && cpGroup != "" {
			pos.checkpoint = strings.ToLower(strings.TrimSpace(cpGroup))
		}
	}
	if pos.ladderIdx < 0 && len(ladder) > 0 && pos.rank > 0 {
		norm := strings.TrimPrefix(policy.Normalize(s), "model-synth-")
		switch norm {
		case "flash-lite", "lite":
			pos.ladderIdx = findLadderIdx("flash-lite")
		case "flash", "flash-next":
			pos.ladderIdx = findLadderIdx("flash")
		case "pro", "pro-high":
			pos.ladderIdx = findLadderIdx("pro")
		case "pro-max", "pro-next":
			pos.ladderIdx = findLadderIdx("pro-max")
		}
	}
	return pos
}

func inferRankAndEffortFromName(raw string) (rank int, effort int, checkpoint string) {
	norm := strings.TrimPrefix(policy.Normalize(raw), "model-synth-")
	if norm == "" {
		return 0, 0, ""
	}
	if idx := strings.LastIndexByte(norm, '/'); idx >= 0 {
		norm = norm[idx+1:]
	}

	// Tier-level checks take precedence so pro-max is treated as rank 4 rather than effort "max".
	switch {
	case strings.Contains(norm, "flash-lite") || norm == "lite":
		rank = 1
	case strings.Contains(norm, "pro-max") || strings.Contains(norm, "pro-next") || strings.Contains(norm, "frontier"):
		rank = 4
	case strings.Contains(norm, "flash"):
		rank = 2
	case norm == "pro" || strings.HasPrefix(norm, "pro-") || strings.Contains(norm, "gemini-pro"):
		rank = 3
	case strings.Contains(norm, "haiku"):
		rank = 2
		checkpoint = "haiku"
	case strings.Contains(norm, "sonnet"):
		rank = 3
		checkpoint = "sonnet"
	case strings.Contains(norm, "codex"):
		rank = 3
		checkpoint = "codex"
	case strings.Contains(norm, "opus"):
		rank = 4
		checkpoint = "opus"
	}

	if checkpoint == "" {
		for _, cp := range []string{"alpha", "beta", "peer2", "opus", "sonnet", "haiku"} {
			if strings.Contains(norm, cp) {
				checkpoint = cp
				break
			}
		}
	}

	if rank != 4 || !strings.Contains(norm, "pro-max") {
		parts := strings.Split(norm, "-")
		if len(parts) > 0 {
			switch parts[len(parts)-1] {
			case "minimal":
				effort = 1
			case "low":
				effort = 2
			case "med", "medium":
				effort = 3
			case "high":
				effort = 4
			case "xhigh", "highest":
				effort = 5
			case "max":
				effort = 6
			}
		}
	}
	if strings.Contains(norm, "opus") && effort > 0 {
		switch effort {
		case 2:
			rank = 2
		case 3:
			rank = 3
		case 4, 5, 6:
			rank = 4
		}
	}
	return rank, effort, checkpoint
}

func deriveSwitchDirectionAndKind(cat *modeltaper.Catalog, sw decisions.TaperSwitchEvent, catName, cpGroup string) (dir, switchKind, action string) {
	fromPos := resolveModelPosition(cat, sw.FromModel, catName, cpGroup)
	toPos := resolveModelPosition(cat, sw.ToModel, catName, cpGroup)

	switch {
	case fromPos.ladderIdx >= 0 && toPos.ladderIdx >= 0 && fromPos.ladderIdx != toPos.ladderIdx:
		if toPos.ladderIdx > fromPos.ladderIdx {
			dir = "up"
		} else {
			dir = "down"
		}
	case fromPos.rank > 0 && toPos.rank > 0 && fromPos.rank != toPos.rank:
		if toPos.rank > fromPos.rank {
			dir = "up"
		} else {
			dir = "down"
		}
	case fromPos.effort > 0 && toPos.effort > 0 && fromPos.effort != toPos.effort &&
		(fromPos.checkpoint == "" || toPos.checkpoint == "" || fromPos.checkpoint == toPos.checkpoint):
		if toPos.effort > fromPos.effort {
			dir = "up"
		} else {
			dir = "down"
		}
	case sw.FromRank > 0 && sw.ToRank > 0 && sw.FromRank != sw.ToRank:
		if sw.ToRank > sw.FromRank {
			dir = "up"
		} else {
			dir = "down"
		}
	case strings.EqualFold(strings.TrimSpace(sw.Action), "escalate"):
		dir = "up"
	default:
		dir = "unknown"
	}

	isStart := strings.EqualFold(strings.TrimSpace(sw.Action), "taper_start")
	switch dir {
	case "up":
		action = policy.ActionEscalate
		if isStart {
			switchKind = modeltaper.SwitchKindColdStartUpgrade
		} else {
			switchKind = modeltaper.SwitchKindMidTaskEscalate
		}
	case "down":
		if sw.IsSingleJump {
			action = policy.ActionSingleJump
		} else {
			action = policy.ActionStep
		}
		if isStart {
			switchKind = modeltaper.SwitchKindColdStartDowngrade
		} else if sw.IsSingleJump {
			switchKind = modeltaper.SwitchKindMidTaskSingleJump
		} else {
			switchKind = modeltaper.SwitchKindMidTaskStep
		}
	default:
		dir = "unknown"
		action = policy.ActionKeep
		if isStart {
			switchKind = modeltaper.SwitchKindColdStartUnknown
		} else {
			switchKind = modeltaper.SwitchKindMidTaskUnknown
		}
	}
	return dir, switchKind, action
}
