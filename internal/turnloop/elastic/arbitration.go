package elastic

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// RankEligibleRequests implements contract.WorkforceArbitrator.
//
// Given a trusted pool snapshot, competing AdmissionCandidates, a validated
// ContentionPolicy (forbidding future withholding, reviewer carve-outs, and
// forced preemption), and the current boot-scoped monotonic clock, it returns
// ONLY ready, non-input-blocked, currently-fitting candidates in deterministic
// progress-based admission order (Revision 5 §5:279-284).
//
// Input slices are never mutated. On invalid pool/policy, cordoned pool, or
// pressure-paused starts, it fails closed and returns nil.
func (a *Arbitrator) RankEligibleRequests(
	pool contract.PoolCapacitySnapshot,
	candidates []contract.AdmissionCandidate,
	policy contract.ContentionPolicy,
	nowBoot time.Duration,
) []contract.AdmissionCandidate {
	ranked, _, err := a.RankCandidatesDetailed(pool, candidates, policy, nowBoot, nil)
	if err != nil || len(ranked) == 0 {
		return nil
	}
	out := make([]contract.AdmissionCandidate, len(ranked))
	for i, rc := range ranked {
		out[i] = rc.Candidate
	}
	return out
}

// RankCandidatesDetailed evaluates every candidate against pool.Free,
// policy.EffectiveBand, Fari arbitration_tier, and root-grouped anti-monopoly
// accounting. It returns:
//   - ranked: fitting, runnable candidates in deterministic admission order
//   - unfit: excluded candidates with typed reason codes, limiting dimensions,
//     and explicit indivisible-job starvation risk diagnostics
func (a *Arbitrator) RankCandidatesDetailed(
	pool contract.PoolCapacitySnapshot,
	candidates []contract.AdmissionCandidate,
	policy contract.ContentionPolicy,
	nowBoot time.Duration,
	opts *ArbitrationOptions,
) ([]RankedCandidate, []UnfitCandidate, error) {
	if err := pool.Validate(); err != nil {
		return nil, nil, err
	}
	if err := policy.Validate(); err != nil {
		return nil, nil, err
	}
	if nowBoot < 0 {
		return nil, nil, fmt.Errorf("%w: negative boot clock %v", contract.ErrClockJumpDetected, nowBoot)
	}
	if len(candidates) == 0 {
		return nil, nil, nil
	}
	if opts == nil {
		opts = &ArbitrationOptions{}
	}

	if pool.Cordoned {
		reason := pool.CordonReason
		if reason == "" || !reason.Valid() {
			reason = contract.ReasonPoolCordoned
		}
		unfit := make([]UnfitCandidate, 0, len(candidates))
		for _, c := range candidates {
			unfit = append(unfit, UnfitCandidate{
				Candidate:      c,
				Reason:         reason,
				FitsEnvelope:   true,
				Recommendation: "reconcile cordoned pool before admitting new starts",
			})
		}
		return nil, unfit, nil
	}
	if pool.Pressure.PauseStarts {
		pw := AppClassifyPressureWait(pool.Pressure.MemoryPressureHigh, pool.Pressure.CPUPressureHigh)
		reason, lim := contract.ReasonCode(pw.Reason), pw.Limiting
		unfit := make([]UnfitCandidate, 0, len(candidates))
		for _, c := range candidates {
			unfit = append(unfit, UnfitCandidate{
				Candidate:         c,
				Reason:            reason,
				LimitingDimension: lim,
				FitsEnvelope:      true,
				Recommendation:    "wait for host pressure to subside before admitting new starts",
			})
		}
		return nil, unfit, nil
	}

	starvThresh := opts.StarvationThreshold
	if starvThresh <= 0 {
		starvThresh = a.starvationThreshold
	}
	if starvThresh <= 0 {
		starvThresh = time.Duration(DefaultStarvationMultiplier) * policy.WaitAgingInterval
	}

	// Pre-pass: aggregate reported usage fractions by RootSwarmID so spawning
	// child swarms can NEVER dilute a root tree's resource usage accounting
	// (Revision 5 §5:282).
	type rootAgg struct {
		cpuFrac float64
		memFrac float64
	}
	roots := make(map[string]rootAgg, len(candidates))
	for _, c := range candidates {
		rootID := c.Request.Key.Authority.RootSwarmID
		if rootID == "" {
			continue
		}
		agg := roots[rootID]
		if c.RootCPUUsedFrac > agg.cpuFrac && !math.IsNaN(c.RootCPUUsedFrac) && !math.IsInf(c.RootCPUUsedFrac, 0) {
			agg.cpuFrac = c.RootCPUUsedFrac
		}
		if c.RootMemUsedFrac > agg.memFrac && !math.IsNaN(c.RootMemUsedFrac) && !math.IsInf(c.RootMemUsedFrac, 0) {
			agg.memFrac = c.RootMemUsedFrac
		}
		roots[rootID] = agg
	}

	poolBusy := !pool.Used.IsZero() || !pool.HeldUnsettled.IsZero()
	ranked := make([]RankedCandidate, 0, len(candidates))
	unfit := make([]UnfitCandidate, 0)

	for _, c := range candidates {
		if err := c.Request.Validate(); err != nil {
			unfit = append(unfit, UnfitCandidate{
				Candidate:      c,
				Reason:         contract.ReasonImpossibleProfile,
				FitsEnvelope:   false,
				Recommendation: "fix invalid execution request before resubmitting",
			})
			continue
		}

		rootID := c.Request.Key.Authority.RootSwarmID
		rootState := opts.RootStates[rootID]
		runnableWait := computeSafeRunnableWait(c.WaitingSinceBoot, nowBoot, c.InputBlocked, rootState.WaitHistoryFloorBoot)

		// Input-blocked requests are not waiting for compute, never age, and
		// never consume a compute slot (Revision 5 §5:283).
		if c.InputBlocked {
			_, _ = ElasticPolicyArbitrationTier(ElasticPolicyArbitrationTierInput{
				InputBlocked: true,
				WorkClass:    exactASCII(string(c.Request.WorkClass)),
			})
			unfit = append(unfit, UnfitCandidate{
				Candidate:      c,
				Reason:         contract.ReasonWaitingInput,
				FitsEnvelope:   true,
				RunnableWait:   0,
				StarvationRisk: false,
				Recommendation: "provide required external/user input before requesting compute",
			})
			continue
		}

		// Check impossible profile against the configured pool envelope first.
		fitsEnv, limEnv := c.Request.Vector.FitsIn(pool.Envelope)
		if !fitsEnv {
			unfit = append(unfit, UnfitCandidate{
				Candidate:         c,
				Reason:            contract.ReasonImpossibleProfile,
				LimitingDimension: limEnv,
				FitsEnvelope:      false,
				RunnableWait:      runnableWait,
				StarvationRisk:    false,
				Recommendation:    "select a smaller approved resource profile that fits pool envelope",
			})
			continue
		}

		// Check fit against currently free pool resources (no future holds).
		fitsNow, limNow := c.Request.Vector.FitsIn(pool.Free)
		stalledRefill := rootState.StalledNoProgress && !c.SwarmBlockedCompute && !c.Request.DependencyUnlocking
		tierRes, fariErr := ElasticPolicyArbitrationTier(ElasticPolicyArbitrationTierInput{
			InputBlocked:           false,
			FitsNow:                fitsNow,
			SwarmBlockedCompute:    c.SwarmBlockedCompute,
			DependencyUnlocking:    c.Request.DependencyUnlocking,
			WorkClass:              exactASCII(string(c.Request.WorkClass)),
			StalledIncumbentRefill: stalledRefill,
		})
		if !fitsNow || fariErr != nil || tierRes.Ruling != "grant" {
			starv := !fitsNow && poolBusy && runnableWait >= starvThresh
			rec := "wait for capacity release, request voluntary yield, consolidate, or select a smaller approved profile"
			if starv {
				rec = "indivisible request faces starvation without future holds; request voluntary yield or select a smaller approved profile"
			}
			unfit = append(unfit, UnfitCandidate{
				Candidate:         c,
				Reason:            reasonForLimitingDimension(limNow),
				LimitingDimension: limNow,
				FitsEnvelope:      true,
				RunnableWait:      runnableWait,
				StarvationRisk:    starv,
				Recommendation:    rec,
			})
			continue
		}

		tier, convErr := strconv.Atoi(tierRes.Value)
		if convErr != nil || tier <= 0 {
			return nil, nil, fmt.Errorf("%w: invalid Fari arbitration tier %q", contract.ErrInvalidDecision, tierRes.Value)
		}

		// Enforce root-level authorized priority ceiling so spawning children
		// cannot inflate priority above the root tree's authorization.
		baseBand := c.Request.PriorityBand
		clamped := false
		if rootState.AuthorizedMaxPriority != "" && rootState.AuthorizedMaxPriority.Valid() &&
			baseBand.Rank() > rootState.AuthorizedMaxPriority.Rank() {
			baseBand = rootState.AuthorizedMaxPriority
			clamped = true
		}

		effBand, err := policy.EffectiveBand(baseBand, runnableWait, false)
		if err != nil {
			return nil, nil, err
		}

		agg := roots[rootID]
		score, err := policy.ExpansionScore(agg.cpuFrac, agg.memFrac, effBand)
		if err != nil {
			return nil, nil, err
		}
		ckey, err := c.Request.Key.CanonicalKey()
		if err != nil {
			return nil, nil, err
		}

		ranked = append(ranked, RankedCandidate{
			Candidate:        c,
			Tier:             tier,
			EffectiveBand:    effBand,
			RunnableWait:     runnableWait,
			EffectiveCPUFrac: agg.cpuFrac,
			EffectiveMemFrac: agg.memFrac,
			ExpansionScore:   score,
			CanonicalKey:     ckey,
			RootSwarmID:      rootID,
			PriorityClamped:  clamped,
			StalledIncumbent: stalledRefill,
		})
	}

	assignOrdinalsAndSort(ranked, nil)
	return ranked, unfit, nil
}

// SelectFittingBatch repeatedly picks the highest-ranked eligible candidate
// that fits jointly with previously picked candidates inside pool.Free using
// exact multi-dimensional ResourceVector.Add + FitsIn (CPU, RAM, exact &
// wildcard accelerators) and ZERO future withholding.
//
// After each admitted candidate, the owning RootSwarmID's live CPU/RAM usage
// fractions are incremented immediately (grouped across all descendant swarms)
// and remaining candidates are re-ranked so child-spawning cannot monopolize
// a multi-slot batch opening.
func (a *Arbitrator) SelectFittingBatch(
	pool contract.PoolCapacitySnapshot,
	candidates []contract.AdmissionCandidate,
	policy contract.ContentionPolicy,
	nowBoot time.Duration,
	opts *ArbitrationOptions,
) (AdmissionSelection, error) {
	if err := pool.Validate(); err != nil {
		return AdmissionSelection{}, err
	}
	if err := policy.Validate(); err != nil {
		return AdmissionSelection{}, err
	}
	if nowBoot < 0 {
		return AdmissionSelection{}, fmt.Errorf("%w: negative boot clock %v", contract.ErrClockJumpDetected, nowBoot)
	}

	sel := AdmissionSelection{
		RemainingFree: pool.Free.Clone(),
	}
	if len(candidates) == 0 {
		return sel, nil
	}

	// Initial pass diagnoses all candidates against the opening pool.Free.
	initialRanked, initialUnfit, err := a.RankCandidatesDetailed(pool, candidates, policy, nowBoot, opts)
	if err != nil {
		return AdmissionSelection{}, err
	}
	sel.Unfit = initialUnfit
	for _, u := range initialUnfit {
		if u.StarvationRisk {
			sel.StarvationRisk = true
			break
		}
	}
	if len(initialRanked) == 0 {
		return sel, nil
	}

	// Maintain live root-grouped usage increments and per-root blocked grants
	// across picks within this batch. Pre-resolve Fari band weights once per
	// candidate to avoid O(N^2) repeated Fari lookups in hot-path loops.
	rootDeltaCPU := make(map[string]float64)
	rootDeltaMem := make(map[string]float64)
	rootBlockedGranted := make(map[string]int)
	bandWeights := make(map[contract.PriorityBand]float64, 5)
	for _, rc := range initialRanked {
		if _, ok := bandWeights[rc.EffectiveBand]; !ok {
			w, wErr := rc.EffectiveBand.Weight()
			if wErr != nil {
				return AdmissionSelection{}, wErr
			}
			bandWeights[rc.EffectiveBand] = float64(w)
		}
	}

	remaining := slices.Clone(initialRanked)
	for len(remaining) > 0 {
		// Recompute dynamic scores for remaining candidates using updated root
		// fractions and root blocked-grant counts.
		for i := range remaining {
			rc := &remaining[i]
			rootID := rc.RootSwarmID
			cpuFrac := max(0.0, rc.EffectiveCPUFrac+rootDeltaCPU[rootID])
			memFrac := max(0.0, rc.EffectiveMemFrac+rootDeltaMem[rootID])
			rc.ExpansionScore = max(cpuFrac, memFrac) / bandWeights[rc.EffectiveBand]
			if rc.Tier == 1 {
				rc.BlockedOrdinal = rootBlockedGranted[rootID]
			}
		}
		assignOrdinalsAndSort(remaining, rootBlockedGranted)

		pickedIdx := -1
		var nextAllocated contract.ResourceVector
		for i, rc := range remaining {
			candAlloc, addErr := sel.Allocated.Add(rc.Candidate.Request.Vector)
			if addErr != nil {
				continue
			}
			if fits, _ := candAlloc.FitsIn(pool.Free); fits {
				pickedIdx = i
				nextAllocated = candAlloc
				break
			}
		}
		if pickedIdx < 0 {
			// Nothing remaining fits jointly with sel.Allocated in pool.Free.
			sel.DeferredFit = append(sel.DeferredFit, remaining...)
			break
		}

		chosen := remaining[pickedIdx]
		remaining = slices.Delete(remaining, pickedIdx, pickedIdx+1)
		sel.Selected = append(sel.Selected, chosen)
		sel.Allocated = nextAllocated

		// Update root-grouped accounting immediately for subsequent picks.
		vec := chosen.Candidate.Request.Vector
		if pool.Envelope.CPUMilli > 0 {
			rootDeltaCPU[chosen.RootSwarmID] += float64(vec.CPUMilli) / float64(pool.Envelope.CPUMilli)
		}
		if pool.Envelope.MemoryMiB > 0 {
			rootDeltaMem[chosen.RootSwarmID] += float64(vec.MemoryMiB) / float64(pool.Envelope.MemoryMiB)
		}
		if chosen.Tier == 1 {
			rootBlockedGranted[chosen.RootSwarmID]++
		}
	}

	sel.RemainingFree = subtractVectorClamped(pool.Free, sel.Allocated)
	return sel, nil
}

func elasticClamp(s string, maxBytes int) string {
	s = strings.ToValidUTF8(s, "!")
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func computeSafeRunnableWait(waitingSinceBoot, nowBoot time.Duration, inputBlocked bool, floor *time.Duration) time.Duration {
	var hasFloor bool
	var floorNs int64
	if floor != nil {
		hasFloor = true
		floorNs = int64(*floor)
	}
	return time.Duration(AppComputeSafeRunnableWait(int64(waitingSinceBoot), int64(nowBoot), inputBlocked, hasFloor, floorNs))
}

func assignOrdinalsAndSort(ranked []RankedCandidate, base map[string]int) {
	if len(ranked) == 0 {
		return
	}
	items := make([]F5RankItem, len(ranked))
	byRoot := make(map[string][]int)
	for i, rc := range ranked {
		sc := rc.ExpansionScore
		if math.IsNaN(sc) || math.IsInf(sc, 0) {
			sc = 0
		}
		items[i] = F5RankItem{
			Tier:           int64(rc.Tier),
			EffBandRank:    int64(rc.EffectiveBand.Rank()),
			DepUnlocking:   rc.Candidate.Request.DependencyUnlocking,
			RunnableWaitNs: int64(rc.RunnableWait),
			EnqueuedSeq:    rc.Candidate.EnqueuedSeq,
			CanonicalKey:   elasticClamp(rc.CanonicalKey, 128),
			ExpansionScore: sc,
			BlockedOrdinal: int64(rc.BlockedOrdinal),
		}
		if rc.Tier == 1 {
			byRoot[rc.RootSwarmID] = append(byRoot[rc.RootSwarmID], i)
		}
	}
	for rootID, idxs := range byRoot {
		slices.SortFunc(idxs, func(i, j int) int {
			if c := int(AppCompareTier1IntraRoot(items[i], items[j])); c != 0 {
				return c
			}
			if c := strings.Compare(ranked[i].CanonicalKey, ranked[j].CanonicalKey); c != 0 {
				return c
			}
			return i - j
		})
		b := base[rootID]
		for pos, idx := range idxs {
			items[idx].BlockedOrdinal = int64(b + pos)
		}
	}
	order := make([]int, len(ranked))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(i, j int) int {
		if c := int(AppCompareRankedItems(items[i], items[j])); c != 0 {
			return c
		}
		if c := strings.Compare(ranked[i].CanonicalKey, ranked[j].CanonicalKey); c != 0 {
			return c
		}
		return i - j
	})
	orig := slices.Clone(ranked)
	for i, idx := range order {
		rc := orig[idx]
		rc.BlockedOrdinal = int(items[idx].BlockedOrdinal)
		ranked[i] = rc
	}
}

func subtractVectorClamped(free, used contract.ResourceVector) contract.ResourceVector {
	if len(free.Accelerators) <= 128 && len(used.Accelerators) <= 128 {
		toAcc := func(xs []contract.AcceleratorReq) ([]F5ElastAccel, bool) {
			out := make([]F5ElastAccel, len(xs))
			for i, a := range xs {
				if len(a.Model) > 128 || !utf8.ValidString(a.Model) {
					return nil, false
				}
				out[i] = F5ElastAccel{Model: a.Model, Count: a.Count, MinVramMib: a.MinVRAMMiB}
			}
			return out, true
		}
		if fa, okF := toAcc(free.Accelerators); okF {
			if ua, okU := toAcc(used.Accelerators); okU {
				if res, err := TryAppSubtractVectorClamped(free.CPUMilli, free.MemoryMiB, fa, used.CPUMilli, used.MemoryMiB, ua); err == nil {
					var outAcc []contract.AcceleratorReq
					if len(res.Accels) > 0 {
						outAcc = make([]contract.AcceleratorReq, len(res.Accels))
						for i, a := range res.Accels {
							outAcc[i] = contract.AcceleratorReq{Model: a.Model, Count: a.Count, MinVRAMMiB: a.MinVramMib}
						}
					}
					return contract.ResourceVector{CPUMilli: res.CpuMilli, MemoryMiB: res.MemoryMib, Accelerators: outAcc}
				}
			}
		}
	}
	rem := slices.Clone(free.Accelerators)
	for _, u := range used.Accelerators {
		best := -1
		for i, r := range rem {
			if u.Model != "" {
				if r.Model == u.Model {
					best = i
					break
				}
			} else if r.Count >= u.Count && (u.MinVRAMMiB == 0 || r.MinVRAMMiB >= u.MinVRAMMiB) &&
				(best < 0 || r.MinVRAMMiB < rem[best].MinVRAMMiB || (r.MinVRAMMiB == rem[best].MinVRAMMiB && r.Model < rem[best].Model)) {
				best = i
			}
		}
		if best >= 0 {
			rem[best].Count = max(int64(0), rem[best].Count-u.Count)
		}
	}
	outAcc := slices.DeleteFunc(rem, func(a contract.AcceleratorReq) bool { return a.Count <= 0 })
	if len(outAcc) == 0 {
		outAcc = nil
	}
	return contract.ResourceVector{CPUMilli: max(int64(0), free.CPUMilli-used.CPUMilli), MemoryMiB: max(int64(0), free.MemoryMiB-used.MemoryMiB), Accelerators: outAcc}
}
