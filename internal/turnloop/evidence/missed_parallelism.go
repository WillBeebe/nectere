package evidence

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	// DefaultExactPackingLimit caps exact branch-and-bound heterogeneous
	// multi-dimensional packing so every-turn accounting stays sub-millisecond.
	// Above this bound, bounded greedy packing is used and explicitly flagged
	// with IsLowerBound=true (Revision 5 §8.1).
	DefaultExactPackingLimit = 16

	// DefaultMaxMissedIntervals bounds retained interval samples in memory.
	DefaultMaxMissedIntervals = 512

	// DefaultMaxTrackedSwarms caps distinct opaque swarm cohorts tracked in
	// missed-parallelism summaries before folding overflow into "other".
	DefaultMaxTrackedSwarms = 64

	// DefaultMaxSeenPoolEvents bounds idempotent event-ID deduplication state.
	DefaultMaxSeenPoolEvents = 4096
)

// RunnableCandidate describes one unassigned ready task or eligible review
// considered during event-indexed shared-pool missed-parallelism accounting.
type RunnableCandidate struct {
	CandidateID     string                  `json:"candidate_id"`
	IsReview        bool                    `json:"is_review,omitempty"`
	Vector          contract.ResourceVector `json:"vector"`
	PendingLaunch   bool                    `json:"pending_launch,omitempty"`
	BlockedReason   contract.ReasonCode     `json:"blocked_reason,omitempty"`
	CapabilityBlock bool                    `json:"capability_block,omitempty"`
	PermissionBlock bool                    `json:"permission_block,omitempty"`
	WorkspaceBlock  bool                    `json:"workspace_block,omitempty"`
	QuotaBlock      bool                    `json:"quota_block,omitempty"`
	BudgetBlock     bool                    `json:"budget_block,omitempty"`
	InputBlock      bool                    `json:"input_block,omitempty"`
	DependencyBlock bool                    `json:"dependency_block,omitempty"`
}

// EffectiveBlocker returns the canonical ReasonCode preventing dispatch via Fari 5 AppEffectiveBlocker.
func (c RunnableCandidate) EffectiveBlocker() contract.ReasonCode {
	r := AppEffectiveBlocker(
		evClampStr(string(c.BlockedReason), 64), c.BlockedReason.Valid(),
		c.DependencyBlock, c.InputBlock, c.WorkspaceBlock, c.PermissionBlock, c.QuotaBlock, c.BudgetBlock, c.CapabilityBlock,
	)
	return contract.ReasonCode(r)
}

// SwarmPoolState captures one swarm's instantaneous work frontier sharing the
// local compute pool at one PoolStateEvent.
type SwarmPoolState struct {
	SwarmID            string              `json:"swarm_id"`
	RunningCount       int                 `json:"running_count"`
	PendingLaunchCount int                 `json:"pending_launch_count"`
	AdditionalOpenings int                 `json:"additional_openings"`
	EnforceOpeningsCap bool                `json:"enforce_openings_cap,omitempty"`
	LatentSplitCount   int                 `json:"latent_split_count,omitempty"`
	Candidates         []RunnableCandidate `json:"candidates,omitempty"`
}

// PoolStateEvent is one event-indexed state transition of the shared local pool
// and all active swarms competing for it (Revision 5 §8.1).
type PoolStateEvent struct {
	EventID                 string                    `json:"event_id"`
	ObservedAt              time.Time                 `json:"observed_at"`
	PoolFree                contract.ResourceVector   `json:"pool_free"`
	Pressure                contract.ResourcePressure `json:"pressure"`
	PoolCordoned            bool                      `json:"pool_cordoned,omitempty"`
	CordonReason            contract.ReasonCode       `json:"cordon_reason,omitempty"`
	UnknownGap              bool                      `json:"unknown_gap,omitempty"`
	MarkPrecedingGapUnknown bool                      `json:"mark_preceding_gap_unknown,omitempty"`
	Swarms                  []SwarmPoolState          `json:"swarms,omitempty"`
}

// Validate verifies structural and vector bounds on ev.
func (ev PoolStateEvent) Validate() error {
	if strings.TrimSpace(ev.EventID) == "" {
		return fmt.Errorf("%w: pool state event missing event_id", contract.ErrInvalidEvent)
	}
	if ev.ObservedAt.IsZero() {
		return fmt.Errorf("%w: pool state event missing observed_at", contract.ErrInvalidEvent)
	}
	if err := ev.PoolFree.Validate(); err != nil {
		return fmt.Errorf("pool_free: %w", err)
	}
	if ev.PoolCordoned && ev.CordonReason != "" && !ev.CordonReason.Valid() {
		return fmt.Errorf("%w: invalid cordon_reason %q", contract.ErrInvalidEvent, ev.CordonReason)
	}
	for i, sw := range ev.Swarms {
		if sw.RunningCount < 0 || sw.PendingLaunchCount < 0 || sw.AdditionalOpenings < 0 || sw.LatentSplitCount < 0 {
			return fmt.Errorf("%w: swarm[%d] has negative counts", contract.ErrInvalidEvent, i)
		}
		for j, c := range sw.Candidates {
			if err := c.Vector.Validate(); err != nil {
				return fmt.Errorf("swarm[%d].candidates[%d].vector: %w", i, j, err)
			}
		}
	}
	return nil
}

// SwarmJointFit reports one opaque swarm cohort's allocation within a single
// shared-pool joint-fit evaluation.
type SwarmJointFit struct {
	SwarmCohort        string `json:"swarm_cohort"`
	RunningCount       int    `json:"running_count"`
	PendingLaunchCount int    `json:"pending_launch_count"`
	EligibleUnassigned int    `json:"eligible_unassigned"`
	JointlyPackedExtra int    `json:"jointly_packed_extra"`
	BlockedCount       int    `json:"blocked_count"`
	LatentSplitCount   int    `json:"latent_split_count,omitempty"`
}

// JointFitResult is the shared-pool capacity evaluation at one instant.
// Sum(PerSwarm[i].JointlyPackedExtra) == JointlyFeasibleExtra; free pool
// capacity is never counted twice across competing swarms.
type JointFitResult struct {
	ReadyTotal           int                         `json:"ready_total"`
	RunningCount         int                         `json:"running_count"`
	PendingLaunchCount   int                         `json:"pending_launch_count"`
	EligibleUnassigned   int                         `json:"eligible_unassigned"`
	JointlyFeasibleExtra int                         `json:"jointly_feasible_extra"`
	LatentSplitCount     int                         `json:"latent_split_count,omitempty"`
	IsLowerBound         bool                        `json:"is_lower_bound,omitempty"`
	UnknownState         bool                        `json:"unknown_state,omitempty"`
	BlockersByReason     map[contract.ReasonCode]int `json:"blockers_by_reason,omitempty"`
	PerSwarm             []SwarmJointFit             `json:"per_swarm,omitempty"`
}

type packCandidate struct {
	swarmIdx    int
	swarmCohort string
	candidateID string
	vector      contract.ResourceVector
	normWeight  float64
}

// EvaluateJointFit computes the largest jointly feasible set of unassigned
// dispatch-eligible work items across ALL swarms sharing ev.PoolFree without
// double-counting free CPU, RAM, or accelerators (Revision 5 §8.1).
//
// Pending launches are excluded from unassigned runnable work, unapproved
// latent splits are tracked separately, and bounded packing on large
// heterogeneous inputs is explicitly flagged with IsLowerBound=true.
func EvaluateJointFit(ev PoolStateEvent, exactPackingLimit int) (JointFitResult, error) {
	if err := ev.Validate(); err != nil {
		return JointFitResult{}, err
	}
	if exactPackingLimit <= 0 {
		exactPackingLimit = DefaultExactPackingLimit
	}

	res := JointFitResult{
		UnknownState:     ev.UnknownGap,
		BlockersByReason: make(map[contract.ReasonCode]int),
	}
	if len(ev.Swarms) == 0 {
		res.BlockersByReason = nil
		return res, nil
	}

	// Deterministic swarm ordering by opaque cohort + raw SwarmID tiebreak.
	order := make([]int, len(ev.Swarms))
	for i := range ev.Swarms {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		ca, cb := OpaqueSwarmKey(ev.Swarms[a].SwarmID), OpaqueSwarmKey(ev.Swarms[b].SwarmID)
		if ca != cb {
			return strings.Compare(ca, cb)
		}
		return strings.Compare(ev.Swarms[a].SwarmID, ev.Swarms[b].SwarmID)
	})

	poolBlockedReason := poolPauseReason(ev)
	perSwarm := make([]SwarmJointFit, len(order))
	swarmCap := make([]int, len(order))
	eligible := make([]packCandidate, 0)

	for outIdx, origIdx := range order {
		sw := ev.Swarms[origIdx]
		cohort := OpaqueSwarmKey(sw.SwarmID)
		sf := SwarmJointFit{
			SwarmCohort:        cohort,
			RunningCount:       sw.RunningCount,
			PendingLaunchCount: sw.PendingLaunchCount,
			LatentSplitCount:   sw.LatentSplitCount,
		}
		res.RunningCount += sw.RunningCount
		res.LatentSplitCount += sw.LatentSplitCount

		// Count ready/pending candidates cleanly.
		pendingMarked := 0
		unblocked := make([]RunnableCandidate, 0, len(sw.Candidates))
		for _, c := range sw.Candidates {
			if c.PendingLaunch {
				pendingMarked++
				continue
			}
			if reason := c.EffectiveBlocker(); reason != "" {
				res.BlockersByReason[reason]++
				sf.BlockedCount++
				continue
			}
			unblocked = append(unblocked, c)
		}

		effectivePending := sw.PendingLaunchCount
		if pendingMarked > effectivePending {
			effectivePending = pendingMarked
		}
		sf.PendingLaunchCount = effectivePending
		res.PendingLaunchCount += effectivePending

		// If caller reported extra pending launches via SwarmPoolState.PendingLaunchCount
		// without setting PendingLaunch=true on individual candidate records, exclude
		// those in-flight launches from unassigned eligible work so they are never
		// double-counted as missed parallelism.
		extraPending := effectivePending - pendingMarked
		if extraPending > 0 {
			if extraPending >= len(unblocked) {
				unblocked = unblocked[:0]
			} else {
				unblocked = unblocked[extraPending:]
			}
		}

		// ReadyTotal covers running + pending launches + unassigned eligible items
		// (matching contract.MissedParallelismSample: unassigned = ReadyTotal - Running - Pending).
		sf.EligibleUnassigned = len(unblocked)
		res.EligibleUnassigned += len(unblocked)
		res.ReadyTotal += sw.RunningCount + effectivePending + len(unblocked)

		if ev.UnknownGap {
			perSwarm[outIdx] = sf
			continue
		}

		if poolBlockedReason != "" {
			if len(unblocked) > 0 {
				res.BlockersByReason[poolBlockedReason] += len(unblocked)
				sf.BlockedCount += len(unblocked)
			}
			perSwarm[outIdx] = sf
			continue
		}

		// Filter candidates that cannot fit even alone so their binding
		// dimension is reported cleanly once before applying member openings.
		singleFit := make([]packCandidate, 0, len(unblocked))
		for idx, c := range unblocked {
			fits, limiting := c.Vector.FitsIn(ev.PoolFree)
			if !fits {
				res.BlockersByReason[limitingToReason(limiting)]++
				sf.BlockedCount++
				continue
			}
			cid := c.CandidateID
			if cid == "" {
				cid = fmt.Sprintf("c-%d", idx)
			}
			singleFit = append(singleFit, packCandidate{
				swarmIdx:    outIdx,
				swarmCohort: cohort,
				candidateID: cid,
				vector:      c.Vector.Clone(),
				normWeight:  normalizedResourceWeight(c.Vector, ev.PoolFree),
			})
		}

		// Apply per-swarm additional member openings cap to the single-fit set.
		capLimit := len(singleFit)
		if sw.EnforceOpeningsCap || sw.AdditionalOpenings > 0 {
			if sw.AdditionalOpenings < capLimit {
				capLimit = sw.AdditionalOpenings
			}
		}
		swarmCap[outIdx] = capLimit
		if overflow := len(singleFit) - capLimit; overflow > 0 {
			res.BlockersByReason[contract.ReasonWaitingCapacity] += overflow
			sf.BlockedCount += overflow
		}

		eligible = append(eligible, singleFit...)
		perSwarm[outIdx] = sf
	}

	if ev.UnknownGap || poolBlockedReason != "" || len(eligible) == 0 {
		if len(res.BlockersByReason) == 0 {
			res.BlockersByReason = nil
		}
		res.PerSwarm = perSwarm
		return res, nil
	}

	// Sort candidates deterministically: lightest normalized demand first so
	// greedy packing maximizes count and branch-and-bound prunes aggressively.
	slices.SortFunc(eligible, func(a, b packCandidate) int {
		if a.normWeight != b.normWeight {
			if a.normWeight < b.normWeight {
				return -1
			}
			return 1
		}
		if a.vector.CPUMilli != b.vector.CPUMilli {
			if a.vector.CPUMilli < b.vector.CPUMilli {
				return -1
			}
			return 1
		}
		if a.vector.MemoryMiB != b.vector.MemoryMiB {
			if a.vector.MemoryMiB < b.vector.MemoryMiB {
				return -1
			}
			return 1
		}
		if a.swarmCohort != b.swarmCohort {
			return strings.Compare(a.swarmCohort, b.swarmCohort)
		}
		return strings.Compare(a.candidateID, b.candidateID)
	})

	// Trim any swarm to at most its capLimit lightest candidates (preserving exact
	// optimality whenever all vectors are identical, and tight selection otherwise).
	totalCapped := 0
	for _, c := range swarmCap {
		totalCapped += c
	}

	chosenMask, isLowerBound := packJointly(eligible, swarmCap, ev.PoolFree, exactPackingLimit)
	res.IsLowerBound = isLowerBound

	var usedTotal contract.ResourceVector
	packedCount := 0
	swarmPacked := make([]int, len(perSwarm))
	for i, picked := range chosenMask {
		if !picked {
			continue
		}
		nextUsed, err := usedTotal.Add(eligible[i].vector)
		if err != nil {
			continue
		}
		usedTotal = nextUsed
		packedCount++
		swarmPacked[eligible[i].swarmIdx]++
	}
	res.JointlyFeasibleExtra = packedCount
	for i := range perSwarm {
		perSwarm[i].JointlyPackedExtra = swarmPacked[i]
	}

	// Attribute unpacked eligible candidates (within per-swarm caps) to the
	// binding shared-pool resource dimension.
	remainingCap := make([]int, len(swarmCap))
	for i := range swarmCap {
		remainingCap[i] = swarmCap[i] - swarmPacked[i]
	}
	for i, picked := range chosenMask {
		if picked {
			continue
		}
		swIdx := eligible[i].swarmIdx
		if remainingCap[swIdx] <= 0 {
			continue
		}
		remainingCap[swIdx]--
		combined, err := usedTotal.Add(eligible[i].vector)
		if err != nil {
			res.BlockersByReason[contract.ReasonWaitingCapacity]++
		} else {
			_, limiting := combined.FitsIn(ev.PoolFree)
			res.BlockersByReason[limitingToReason(limiting)]++
		}
		perSwarm[swIdx].BlockedCount++
	}

	// Sanity invariant: never exceed totalCapped.
	if res.JointlyFeasibleExtra > totalCapped {
		res.JointlyFeasibleExtra = totalCapped
	}
	if len(res.BlockersByReason) == 0 {
		res.BlockersByReason = nil
	}
	res.PerSwarm = perSwarm
	return res, nil
}

func jointVecToF5(v contract.ResourceVector) F5JointVec {
	var acc []F5JointAccelReq
	if len(v.Accelerators) > 0 {
		acc = make([]F5JointAccelReq, len(v.Accelerators))
		for i, a := range v.Accelerators {
			acc[i] = F5JointAccelReq{Model: evClampStr(a.Model, 128), Count: a.Count, MinVramMib: a.MinVRAMMiB}
		}
	}
	return F5JointVec{CpuMilli: v.CPUMilli, MemoryMib: v.MemoryMiB, Accelerators: acc}
}

func packJointly(candidates []packCandidate, swarmCap []int, poolFree contract.ResourceVector, exactLimit int) ([]bool, bool) {
	if len(candidates) == 0 {
		return nil, false
	}
	fitsFari := len(candidates) <= 256 && len(swarmCap) <= 64 && len(poolFree.Accelerators) <= 32
	for _, c := range candidates {
		if len(c.vector.Accelerators) > 32 {
			fitsFari = false
			break
		}
	}
	if fitsFari {
		fCands := make([]F5JointCandIn, len(candidates))
		for i, c := range candidates {
			fCands[i] = F5JointCandIn{SwarmIdx: int64(c.swarmIdx), Vector: jointVecToF5(c.vector)}
		}
		caps := make([]int64, len(swarmCap))
		for i, sc := range swarmCap {
			caps[i] = int64(sc)
		}
		if res, err := TryAppPackJointly(fCands, caps, jointVecToF5(poolFree), int64(exactLimit)); err == nil {
			return res.ChosenMask, res.IsLowerBound
		}
	}
	mask := make([]bool, len(candidates))
	usedPerSwarm := make([]int, len(swarmCap))
	var acc contract.ResourceVector
	for i, c := range candidates {
		if c.swarmIdx >= 0 && c.swarmIdx < len(swarmCap) && swarmCap[c.swarmIdx] >= 0 && usedPerSwarm[c.swarmIdx] >= swarmCap[c.swarmIdx] {
			continue
		}
		next, err := acc.Add(c.vector)
		if err != nil {
			continue
		}
		if ok, _ := next.FitsIn(poolFree); ok {
			acc = next
			mask[i] = true
			if c.swarmIdx >= 0 && c.swarmIdx < len(usedPerSwarm) {
				usedPerSwarm[c.swarmIdx]++
			}
		}
	}
	return mask, true
}

func normalizedResourceWeight(v, avail contract.ResourceVector) float64 {
	if len(v.Accelerators) <= 32 && len(avail.Accelerators) <= 32 {
		if w, err := TryAppNormalizedResourceWeight(jointVecToF5(v), jointVecToF5(avail)); err == nil {
			return w
		}
	}
	var w float64
	if avail.CPUMilli > 0 && v.CPUMilli > 0 {
		w += float64(v.CPUMilli) / float64(avail.CPUMilli)
	}
	if avail.MemoryMiB > 0 && v.MemoryMiB > 0 {
		w += float64(v.MemoryMiB) / float64(avail.MemoryMiB)
	}
	var va, aa int64
	for _, a := range v.Accelerators {
		va += a.Count
	}
	for _, a := range avail.Accelerators {
		aa += a.Count
	}
	if aa > 0 && va > 0 {
		w += float64(va) / float64(aa)
	}
	return w
}

func poolPauseReason(ev PoolStateEvent) contract.ReasonCode {
	return contract.ReasonCode(AppPoolPauseReason(
		ev.PoolCordoned, evClampStr(string(ev.CordonReason), 64), ev.CordonReason.Valid(),
		ev.Pressure.PauseStarts, ev.Pressure.MemoryPressureHigh, ev.Pressure.CPUPressureHigh,
	))
}

func limitingToReason(limiting string) contract.ReasonCode {
	return contract.ReasonCode(AppLimitingToReason(evClampStr(limiting, 128)))
}

// SwarmMissedOpportunity summarizes bounded per-swarm-cohort missed-parallelism
// accounting without exposing raw swarm IDs.
type SwarmMissedOpportunity struct {
	SwarmCohort           string  `json:"swarm_cohort"`
	MissedTaskSeconds     float64 `json:"missed_task_seconds"`
	LatestJointlyFeasible int     `json:"latest_jointly_feasible"`
	LatestPendingLaunches int     `json:"latest_pending_launches"`
	LatestLatentSplits    int     `json:"latest_latent_splits,omitempty"`
}

// MissedParallelismSummary is the read-only operator and metrics projection of
// event-indexed missed parallelism (Revision 5 §8.1). Exact measurements,
// lower-bound measurements, unknown gaps, and unapproved latent splits are
// kept strictly separate.
type MissedParallelismSummary struct {
	TotalMissedTaskSeconds      float64                            `json:"total_missed_task_seconds"`
	ExactMissedTaskSeconds      float64                            `json:"exact_missed_task_seconds"`
	LowerBoundMissedTaskSeconds float64                            `json:"lower_bound_missed_task_seconds"`
	ContainsLowerBound          bool                               `json:"contains_lower_bound,omitempty"`
	KnownIntervalCount          int                                `json:"known_interval_count"`
	KnownIntervalSeconds        float64                            `json:"known_interval_seconds"`
	UnknownIntervalCount        int                                `json:"unknown_interval_count"`
	UnknownIntervalSeconds      float64                            `json:"unknown_interval_seconds"`
	CurrentLatentSplitCount     int                                `json:"current_latent_split_count,omitempty"`
	MaxLatentSplitCount         int                                `json:"max_latent_split_count,omitempty"`
	LatestSample                *contract.MissedParallelismSample  `json:"latest_sample,omitempty"`
	BlockersByReason            map[contract.ReasonCode]int        `json:"blockers_by_reason,omitempty"`
	PerSwarm                    []SwarmMissedOpportunity           `json:"per_swarm,omitempty"`
	RecentSamples               []contract.MissedParallelismSample `json:"recent_samples,omitempty"`
	RetainedSampleCap           int                                `json:"retained_sample_cap"`
	EvictedSamples              uint64                             `json:"evicted_samples,omitempty"`
}

// MissedParallelismTracker maintains bounded event-indexed missed parallelism
// across shared-pool state transitions and directly recorded samples.
type MissedParallelismTracker struct {
	exactPackingLimit int
	maxIntervals      int
	maxTrackedSwarms  int
	maxSeenEvents     int
	maxKnownGap       time.Duration

	hasPrev      bool
	prevEvent    PoolStateEvent
	prevJointFit JointFitResult

	seenEvents     map[string]struct{}
	seenEventOrder []string

	exactMissedSec      float64
	lowerBoundMissedSec float64
	knownIntervals      int
	knownSeconds        float64
	unknownIntervals    int
	unknownSeconds      float64
	currentLatentSplits int
	maxLatentSplits     int
	blockers            map[contract.ReasonCode]int
	perSwarm            map[string]*SwarmMissedOpportunity

	samples        []contract.MissedParallelismSample
	evictedSamples uint64
}

// TrackerConfig tunes bounded retention and exact-packing limits.
type TrackerConfig struct {
	ExactPackingLimit int
	MaxIntervals      int
	MaxTrackedSwarms  int
	MaxSeenEvents     int
	MaxKnownGap       time.Duration
}

// NewMissedParallelismTracker constructs a bounded event-indexed tracker.
func NewMissedParallelismTracker(cfg TrackerConfig) *MissedParallelismTracker {
	if cfg.ExactPackingLimit <= 0 {
		cfg.ExactPackingLimit = DefaultExactPackingLimit
	}
	if cfg.MaxIntervals <= 0 {
		cfg.MaxIntervals = DefaultMaxMissedIntervals
	}
	if cfg.MaxTrackedSwarms <= 0 {
		cfg.MaxTrackedSwarms = DefaultMaxTrackedSwarms
	}
	if cfg.MaxSeenEvents <= 0 {
		cfg.MaxSeenEvents = DefaultMaxSeenPoolEvents
	}
	return &MissedParallelismTracker{
		exactPackingLimit: cfg.ExactPackingLimit,
		maxIntervals:      cfg.MaxIntervals,
		maxTrackedSwarms:  cfg.MaxTrackedSwarms,
		maxSeenEvents:     cfg.MaxSeenEvents,
		maxKnownGap:       cfg.MaxKnownGap,
		seenEvents:        make(map[string]struct{}),
		blockers:          make(map[contract.ReasonCode]int),
		perSwarm:          make(map[string]*SwarmMissedOpportunity),
	}
}

// ObserveState evaluates ev at its state transition timestamp, closes the
// preceding interval [prev.ObservedAt, ev.ObservedAt] (if any), and records
// the resulting MissedParallelismSample. Identical EventID deliveries are
// idempotent no-ops; out-of-order timestamps return ErrOutOfOrderTimestamp
// without mutating tracker state.
func (t *MissedParallelismTracker) ObserveState(ev PoolStateEvent) (*contract.MissedParallelismSample, JointFitResult, error) {
	if err := ev.Validate(); err != nil {
		return nil, JointFitResult{}, err
	}
	if _, dup := t.seenEvents[ev.EventID]; dup {
		return nil, t.prevJointFit, nil
	}
	if t.hasPrev && ev.ObservedAt.Before(t.prevEvent.ObservedAt) {
		return nil, JointFitResult{}, fmt.Errorf("%w: %s precedes %s",
			ErrOutOfOrderTimestamp, ev.ObservedAt.Format(time.RFC3339Nano), t.prevEvent.ObservedAt.Format(time.RFC3339Nano))
	}

	curFit, err := EvaluateJointFit(ev, t.exactPackingLimit)
	if err != nil {
		return nil, JointFitResult{}, err
	}

	var closedSample *contract.MissedParallelismSample
	if t.hasPrev {
		dt := ev.ObservedAt.Sub(t.prevEvent.ObservedAt)
		unknown := t.prevEvent.UnknownGap || ev.MarkPrecedingGapUnknown || (t.maxKnownGap > 0 && dt > t.maxKnownGap)

		sample := contract.MissedParallelismSample{
			IntervalStart:        t.prevEvent.ObservedAt,
			IntervalEnd:          ev.ObservedAt,
			ReadyTotal:           t.prevJointFit.ReadyTotal,
			RunningCount:         t.prevJointFit.RunningCount,
			PendingLaunchCount:   t.prevJointFit.PendingLaunchCount,
			JointlyFeasibleExtra: t.prevJointFit.JointlyFeasibleExtra,
			LatentSplitCount:     t.prevJointFit.LatentSplitCount,
			IsLowerBound:         t.prevJointFit.IsLowerBound,
			UnknownInterval:      unknown,
			BlockersByReason:     maps.Clone(t.prevJointFit.BlockersByReason),
		}
		if unknown {
			sample.JointlyFeasibleExtra = 0
			sample.MissedTaskSeconds = 0
		} else {
			missedSec, calcErr := sample.ComputeMissedTaskSeconds()
			if calcErr != nil {
				return nil, JointFitResult{}, calcErr
			}
			sample.MissedTaskSeconds = missedSec
		}

		t.commitSampleLocked(sample)
		if !unknown {
			dtSec := dt.Seconds()
			for _, sf := range t.prevJointFit.PerSwarm {
				t.addSwarmOpportunity(sf.SwarmCohort, float64(sf.JointlyPackedExtra)*dtSec, sf.JointlyPackedExtra, sf.PendingLaunchCount, sf.LatentSplitCount)
			}
		}
		copied := cloneMissedSample(sample)
		closedSample = &copied
	}

	// Update latest swarm cohort snapshot and latent split count.
	t.currentLatentSplits = curFit.LatentSplitCount
	if curFit.LatentSplitCount > t.maxLatentSplits {
		t.maxLatentSplits = curFit.LatentSplitCount
	}
	for _, sf := range curFit.PerSwarm {
		t.addSwarmOpportunity(sf.SwarmCohort, 0, sf.JointlyPackedExtra, sf.PendingLaunchCount, sf.LatentSplitCount)
	}

	t.rememberEventID(ev.EventID)
	t.prevEvent = ev
	t.prevJointFit = curFit
	t.hasPrev = true
	return closedSample, curFit, nil
}

// RecordSample validates and records a precomputed contract.MissedParallelismSample
// (for example via contract.EvidenceSink.RecordMissedParallelism).
func (t *MissedParallelismTracker) RecordSample(sample contract.MissedParallelismSample) error {
	computed, err := sample.ComputeMissedTaskSeconds()
	if err != nil {
		return err
	}
	if sample.LatentSplitCount < 0 {
		return fmt.Errorf("%w: negative latent_split_count", contract.ErrInvalidDecision)
	}
	for rc, cnt := range sample.BlockersByReason {
		if !rc.Valid() || cnt < 0 {
			return fmt.Errorf("%w: invalid blocker entry (%q=%d)", contract.ErrInvalidDecision, rc, cnt)
		}
	}
	if sample.UnknownInterval {
		sample.MissedTaskSeconds = 0
	} else if sample.MissedTaskSeconds > 0 && math.Abs(sample.MissedTaskSeconds-computed) > 1e-6 {
		return fmt.Errorf("%w: missed_task_seconds %.6f disagrees with computed %.6f",
			contract.ErrInvalidDecision, sample.MissedTaskSeconds, computed)
	} else {
		sample.MissedTaskSeconds = computed
	}
	t.commitSampleLocked(sample)
	return nil
}

func (t *MissedParallelismTracker) commitSampleLocked(sample contract.MissedParallelismSample) {
	dtSec := sample.IntervalEnd.Sub(sample.IntervalStart).Seconds()
	if sample.UnknownInterval {
		t.unknownIntervals++
		t.unknownSeconds += dtSec
	} else {
		t.knownIntervals++
		t.knownSeconds += dtSec
		if sample.IsLowerBound {
			t.lowerBoundMissedSec += sample.MissedTaskSeconds
		} else {
			t.exactMissedSec += sample.MissedTaskSeconds
		}
	}
	t.currentLatentSplits = sample.LatentSplitCount
	if sample.LatentSplitCount > t.maxLatentSplits {
		t.maxLatentSplits = sample.LatentSplitCount
	}
	for rc, cnt := range sample.BlockersByReason {
		if cnt > 0 {
			t.blockers[rc] += cnt
		}
	}

	if len(t.samples) >= t.maxIntervals {
		t.samples = t.samples[1:]
		t.evictedSamples++
	}
	t.samples = append(t.samples, cloneMissedSample(sample))
}

func (t *MissedParallelismTracker) addSwarmOpportunity(cohort string, addMissedSec float64, latestFeasible, latestPending, latestLatent int) {
	key := cohort
	if _, exists := t.perSwarm[key]; !exists && len(t.perSwarm) >= t.maxTrackedSwarms {
		key = OtherLabel
	}
	entry, ok := t.perSwarm[key]
	if !ok {
		entry = &SwarmMissedOpportunity{SwarmCohort: key}
		t.perSwarm[key] = entry
	}
	entry.MissedTaskSeconds += addMissedSec
	entry.LatestJointlyFeasible = latestFeasible
	entry.LatestPendingLaunches = latestPending
	entry.LatestLatentSplits = latestLatent
}

func (t *MissedParallelismTracker) rememberEventID(id string) {
	if _, ok := t.seenEvents[id]; ok {
		return
	}
	if len(t.seenEventOrder) >= t.maxSeenEvents {
		evict := t.seenEventOrder[0]
		t.seenEventOrder = t.seenEventOrder[1:]
		delete(t.seenEvents, evict)
	}
	t.seenEvents[id] = struct{}{}
	t.seenEventOrder = append(t.seenEventOrder, id)
}

// Snapshot returns a deep, privacy-safe copy of the accumulated missed-parallelism
// summary for UI and operational telemetry readers.
func (t *MissedParallelismTracker) Snapshot() MissedParallelismSummary {
	out := MissedParallelismSummary{
		TotalMissedTaskSeconds:      t.exactMissedSec + t.lowerBoundMissedSec,
		ExactMissedTaskSeconds:      t.exactMissedSec,
		LowerBoundMissedTaskSeconds: t.lowerBoundMissedSec,
		ContainsLowerBound:          t.lowerBoundMissedSec > 0 || (len(t.samples) > 0 && t.samples[len(t.samples)-1].IsLowerBound),
		KnownIntervalCount:          t.knownIntervals,
		KnownIntervalSeconds:        t.knownSeconds,
		UnknownIntervalCount:        t.unknownIntervals,
		UnknownIntervalSeconds:      t.unknownSeconds,
		CurrentLatentSplitCount:     t.currentLatentSplits,
		MaxLatentSplitCount:         t.maxLatentSplits,
		RetainedSampleCap:           t.maxIntervals,
		EvictedSamples:              t.evictedSamples,
	}
	if len(t.blockers) > 0 {
		out.BlockersByReason = maps.Clone(t.blockers)
	}
	if len(t.samples) > 0 {
		out.RecentSamples = make([]contract.MissedParallelismSample, len(t.samples))
		for i, s := range t.samples {
			out.RecentSamples[i] = cloneMissedSample(s)
		}
		latest := cloneMissedSample(t.samples[len(t.samples)-1])
		out.LatestSample = &latest
	}
	if len(t.perSwarm) > 0 {
		out.PerSwarm = make([]SwarmMissedOpportunity, 0, len(t.perSwarm))
		for _, v := range t.perSwarm {
			out.PerSwarm = append(out.PerSwarm, *v)
		}
		slices.SortFunc(out.PerSwarm, func(a, b SwarmMissedOpportunity) int {
			return strings.Compare(a.SwarmCohort, b.SwarmCohort)
		})
	}
	return out
}

func cloneMissedSample(s contract.MissedParallelismSample) contract.MissedParallelismSample {
	out := s
	if s.BlockersByReason != nil {
		out.BlockersByReason = maps.Clone(s.BlockersByReason)
	}
	return out
}
