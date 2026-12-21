package elastic

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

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
		reason := contract.ReasonWaitingCapacity
		lim := ""
		if pool.Pressure.MemoryPressureHigh {
			reason = contract.ReasonWaitingMemory
			lim = "memory_mib"
		} else if pool.Pressure.CPUPressureHigh {
			reason = contract.ReasonWaitingCPU
			lim = "cpu_milli"
		}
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

	assignBlockedOrdinals(ranked)
	sortRankedCandidates(ranked)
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
		assignBlockedOrdinalsWithBase(remaining, rootBlockedGranted)
		sortRankedCandidates(remaining)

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

// computeSafeRunnableWait returns non-negative runnable wait time while
// defeating wait-time forgery (negative or future WaitingSinceBoot -> 0) and
// honoring input-blocked non-aging.
func computeSafeRunnableWait(waitingSinceBoot, nowBoot time.Duration, inputBlocked bool, floor *time.Duration) time.Duration {
	if inputBlocked {
		return 0
	}
	effectiveSince := waitingSinceBoot
	if effectiveSince < 0 || effectiveSince > nowBoot {
		return 0
	}
	if floor != nil && *floor >= 0 && *floor <= nowBoot && *floor < effectiveSince {
		effectiveSince = *floor
	}
	if nowBoot <= effectiveSince {
		return 0
	}
	return nowBoot - effectiveSince
}

func assignBlockedOrdinals(ranked []RankedCandidate) {
	assignBlockedOrdinalsWithBase(ranked, nil)
}

func assignBlockedOrdinalsWithBase(ranked []RankedCandidate, base map[string]int) {
	byRoot := make(map[string][]int)
	for i := range ranked {
		if ranked[i].Tier == 1 {
			byRoot[ranked[i].RootSwarmID] = append(byRoot[ranked[i].RootSwarmID], i)
		}
	}
	for rootID, idxs := range byRoot {
		slices.SortFunc(idxs, func(a, b int) int {
			return compareTier1IntraRoot(ranked[a], ranked[b])
		})
		start := 0
		if base != nil {
			start = base[rootID]
		}
		for pos, idx := range idxs {
			ranked[idx].BlockedOrdinal = start + pos
		}
	}
}

func compareTier1IntraRoot(a, b RankedCandidate) int {
	if ra, rb := a.EffectiveBand.Rank(), b.EffectiveBand.Rank(); ra != rb {
		if ra > rb {
			return -1
		}
		return 1
	}
	if a.Candidate.Request.DependencyUnlocking != b.Candidate.Request.DependencyUnlocking {
		if a.Candidate.Request.DependencyUnlocking {
			return -1
		}
		return 1
	}
	if a.RunnableWait != b.RunnableWait {
		if a.RunnableWait > b.RunnableWait {
			return -1
		}
		return 1
	}
	if a.Candidate.EnqueuedSeq != b.Candidate.EnqueuedSeq {
		if a.Candidate.EnqueuedSeq < b.Candidate.EnqueuedSeq {
			return -1
		}
		return 1
	}
	return strings.Compare(a.CanonicalKey, b.CanonicalKey)
}

func sortRankedCandidates(ranked []RankedCandidate) {
	slices.SortStableFunc(ranked, func(a, b RankedCandidate) int {
		if a.Tier != b.Tier {
			if a.Tier < b.Tier {
				return -1
			}
			return 1
		}
		switch a.Tier {
		case 1:
			if a.BlockedOrdinal != b.BlockedOrdinal {
				if a.BlockedOrdinal < b.BlockedOrdinal {
					return -1
				}
				return 1
			}
			return compareTier1IntraRoot(a, b)
		case 2:
			if ra, rb := a.EffectiveBand.Rank(), b.EffectiveBand.Rank(); ra != rb {
				if ra > rb {
					return -1
				}
				return 1
			}
			if a.RunnableWait != b.RunnableWait {
				if a.RunnableWait > b.RunnableWait {
					return -1
				}
				return 1
			}
			if a.Candidate.EnqueuedSeq != b.Candidate.EnqueuedSeq {
				if a.Candidate.EnqueuedSeq < b.Candidate.EnqueuedSeq {
					return -1
				}
				return 1
			}
			return strings.Compare(a.CanonicalKey, b.CanonicalKey)
		default:
			// Tier 3 (optional parallel work) and Tier 4 (stalled incumbent refill):
			// lowest ExpansionScore = max(rootCPUFrac, rootMemFrac) / effectiveWeight first,
			// breaking ties by effective priority band DESC, oldest eligible wait DESC,
			// enqueue sequence ASC, and canonical execution key ASC.
			if math.Abs(a.ExpansionScore-b.ExpansionScore) > 1e-12 {
				if a.ExpansionScore < b.ExpansionScore {
					return -1
				}
				return 1
			}
			if ra, rb := a.EffectiveBand.Rank(), b.EffectiveBand.Rank(); ra != rb {
				if ra > rb {
					return -1
				}
				return 1
			}
			if a.RunnableWait != b.RunnableWait {
				if a.RunnableWait > b.RunnableWait {
					return -1
				}
				return 1
			}
			if a.Candidate.EnqueuedSeq != b.Candidate.EnqueuedSeq {
				if a.Candidate.EnqueuedSeq < b.Candidate.EnqueuedSeq {
					return -1
				}
				return 1
			}
			return strings.Compare(a.CanonicalKey, b.CanonicalKey)
		}
	})
}

func subtractVectorClamped(free, used contract.ResourceVector) contract.ResourceVector {
	out := contract.ResourceVector{
		CPUMilli:  max(int64(0), free.CPUMilli-used.CPUMilli),
		MemoryMiB: max(int64(0), free.MemoryMiB-used.MemoryMiB),
	}
	if len(free.Accelerators) == 0 {
		return out
	}
	rem := slices.Clone(free.Accelerators)
	for _, u := range used.Accelerators {
		if u.Model != "" {
			for i := range rem {
				if rem[i].Model == u.Model {
					rem[i].Count = max(int64(0), rem[i].Count-u.Count)
					break
				}
			}
		} else {
			// Deduct wildcard from tightest-VRAM-first eligible pool.
			best := -1
			for i := range rem {
				if rem[i].Count >= u.Count && (u.MinVRAMMiB == 0 || rem[i].MinVRAMMiB >= u.MinVRAMMiB) {
					if best < 0 || rem[i].MinVRAMMiB < rem[best].MinVRAMMiB || (rem[i].MinVRAMMiB == rem[best].MinVRAMMiB && rem[i].Model < rem[best].Model) {
						best = i
					}
				}
			}
			if best >= 0 {
				rem[best].Count -= u.Count
			}
		}
	}
	for _, r := range rem {
		if r.Count > 0 {
			out.Accelerators = append(out.Accelerators, r)
		}
	}
	return out
}
