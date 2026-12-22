package swarm

import (
	"slices"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

const (
	compactHistorySize = 32
	compactMinSamples  = 12
)

// The local predictor learns task lengths, never prompt text or Jev's own
// predictions. Its only action is to keep a warm context for a likely short tail.
// Each key has a finite domain. The controller lock protects the map and rings.
type compactWorkload struct {
	rank, tier            int
	wtu, readOnly, remote bool
}

type compactHistory struct {
	experiment string
	lengths    map[compactWorkload]*compactLengths
}

type compactLengths struct {
	calls [compactHistorySize]int
	next  int
}

func (h *compactHistory) observe(experiment string, k compactWorkload, calls int) {
	if calls <= 0 {
		return
	}
	if h.lengths == nil || h.experiment != experiment {
		h.experiment = experiment
		h.lengths = make(map[compactWorkload]*compactLengths)
	}
	w := h.lengths[k]
	if w == nil {
		w = &compactLengths{}
		h.lengths[k] = w
	}
	w.calls[w.next] = calls
	w.next = (w.next + 1) % len(w.calls)
}

// Estimate the upper tail conditional on the worker having already made used
// calls. A task that has outlived the cohort must fall back to normal routing.
func (h *compactHistory) remaining(experiment string, k compactWorkload, used int) (p90, n int) {
	w := h.lengths[k]
	if w == nil || h.experiment != experiment || used <= 0 {
		return 0, 0
	}
	var buf [compactHistorySize]int
	for _, length := range w.calls {
		if length > used {
			buf[n] = length - used
			n++
		}
	}
	if n < compactMinSamples {
		return 0, n
	}
	slices.Sort(buf[:n])
	return buf[(9*n-1)/10], n
}

func (st *compactTrialState) workload() compactWorkload {
	return compactWorkload{
		rank: st.ModelRank, tier: st.TaskTier, wtu: st.MeteringClass == decisions.MeteringClassWTU,
		readOnly: st.ReadOnly, remote: st.IsRemote,
	}
}

func (st *compactTrialState) canLearn() bool {
	in := DecideCompactCanLearnInput{
		Generation:    st.Generation,
		Role:          waveAExactASCII(st.Role),
		ModelRank:     uint64(max(0, st.ModelRank)),
		MeteringClass: waveAExactASCII(st.MeteringClass),
	}
	if st.Claimed {
		in.Claimed = 1
	}
	if st.ReworkCount < 0 {
		in.ReworkNeg = 1
	} else {
		in.ReworkCount = uint64(st.ReworkCount)
	}
	if st.CompactionsInGen < 0 {
		in.CompactionsNeg = 1
	} else {
		in.CompactionsInGen = uint64(st.CompactionsInGen)
	}
	out, err := DecideCompactCanLearn(in)
	return err == nil && out == "yes"
}

// A skipped Jev evaluation cannot authorize a switch or a compaction. During
// an A/B test learn only from controls, and leave their observations intact.
func (c *contextCompactController) learnCompactLength(st *compactTrialState, source string, clean bool) {
	if !clean || !st.Reported || !st.canLearn() || source != DecisionTrafficSourceLive ||
		(st.Mode == TaperModeAB && st.Arm != TaperArmControl) {
		return
	}
	for _, ev := range st.Events {
		// The last mid-task sample is sometimes the only usage available.
		// Never mistake an incomplete high-water mark for a finished task.
		if ev.TriggerPoint == "mid_task" && st.LatestUsage.ModelCalls <= ev.CallsAtEval {
			return
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	pol := c.policy()
	if pol.Adaptive && pol.Mode != TaperModeOff && st.ExperimentID == pol.ExperimentID {
		c.history.observe(st.ExperimentID, st.workload(), st.LatestUsage.ModelCalls-st.BaselineUsage.ModelCalls)
	}
}

// predictCompactTail only advises keeping a demonstrably warm, moderate
// context. Leave cold caches, large contexts and recovery to the full decision.
func (c *contextCompactController) predictCompactTail(st *compactTrialState, convID string, pol ContextCompactPolicy, in decisions.ContextCompactInput, ev *decisions.CompactEvalEvent) {
	if in.TriggerPoint != "mid_task" || in.CacheCold || in.CacheHitRatioPct < 50 ||
		in.RecentErrorsCount > 0 || in.LastCallCtxTokens/2 >= pol.minCtxForMetering(in.MeteringClass) {
		return
	}
	c.mu.Lock()
	if st.canLearn() && !st.Reported && !st.Finalized && st.ExperimentID == pol.ExperimentID &&
		st.ModelRank == in.ModelRank && st.MeteringClass == in.MeteringClass &&
		st.ConvID == convID && st.Generation == in.Generation {
		ev.RemainingCallsP90, ev.HistorySamples = c.history.remaining(pol.ExperimentID, st.workload(), in.ModelCalls-st.BaselineUsage.ModelCalls)
	}
	c.mu.Unlock()
	if ev.RemainingCallsP90 > 0 {
		tok, usd := EstimateCompactionCounterfactual(in.LastCallCtxTokens, ev.RemainingCallsP90, in.ModelRank, false, in.MeteringClass)
		ev.PredictedTokensSaved, ev.PredictedUSDSaved = tok, usd
		ev.WouldKeep = tok <= 0 || (in.MeteringClass == decisions.MeteringClassWTU && usd <= 0)
	}
}
