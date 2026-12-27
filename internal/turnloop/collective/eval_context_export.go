package collective

import (
	"cmp"
	"maps"
	"slices"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// MaterialStateSnapshot is an immutable, exported copy of FrontierIndex's
// damping material-state fingerprint captured under RLock.
type MaterialStateSnapshot struct {
	PlanHead            string `json:"plan_head"`
	WorkforceRev        uint64 `json:"workforce_rev"`
	DemandRev           uint64 `json:"demand_rev"`
	PoolRev             uint64 `json:"pool_rev"`
	ReadyCount          int    `json:"ready_count"`
	EligibleReviewCount int    `json:"eligible_review_count"`
	BlockedCount        int    `json:"blocked_count"`
	ActiveLeaseCount    int    `json:"active_lease_count"`
	PendingLaunches     int    `json:"pending_launches"`
}

// EvalContextSnapshot is an immutable, read-only copy of the index context
// consulted by evaluators. It never shares mutable pointers with FrontierIndex.
type EvalContextSnapshot struct {
	LatestEvent          *contract.TurnEvent                   `json:"latest_event,omitempty"`
	LatestCogito         map[string]contract.CogitoObservation `json:"latest_cogito,omitempty"`
	LastDirection        string                                `json:"last_direction,omitempty"`
	LastMaterial         MaterialStateSnapshot                 `json:"last_material"`
	IndexEpoch           uint64                                `json:"index_epoch"`
	MissingEvents        uint64                                `json:"missing_events"`
	OwnerConflictCount   int                                   `json:"owner_conflict_count"`
	TurnsSinceProgress   int                                   `json:"turns_since_progress"`
	Present              bool                                  `json:"present"`
	PriorZeroClaimOnHead bool                                  `json:"prior_zero_claim_on_head"`
}

// CachedBatchSnapshot is a read-only copy of one coalesced batch cache entry.
type CachedBatchSnapshot struct {
	PolicyVersion  string                 `json:"policy_version"`
	ActorRole      contract.MemberRole    `json:"actor_role"`
	SnapshotDigest string                 `json:"snapshot_digest"`
	IndexEpoch     uint64                 `json:"index_epoch"`
	Batch          contract.DecisionBatch `json:"batch"`
}

// CachedDimensionSnapshot is a read-only copy of one dimension reuse entry.
type CachedDimensionSnapshot struct {
	PolicyVersion string                        `json:"policy_version"`
	Dimension     contract.Dimension            `json:"dimension"`
	InputDigest   string                        `json:"input_digest"`
	SnapshotID    string                        `json:"snapshot_id"`
	Disposition   contract.DimensionDisposition `json:"disposition"`
}

// IndexCacheSnapshot is a canonically ordered, deep-cloned read-only view of a
// swarm's bounded FrontierIndex caches.
type IndexCacheSnapshot struct {
	Batches    []CachedBatchSnapshot     `json:"batches,omitempty"`
	Dimensions []CachedDimensionSnapshot `json:"dimensions,omitempty"`
}

// ReadEvalContext returns an immutable, deep-cloned read-only snapshot of the
// evaluation context for swarmID without mutating FrontierIndex.
func (f *FrontierIndex) ReadEvalContext(swarmID string) EvalContextSnapshot {
	ctx := f.readEvalContext(swarmID)
	out := EvalContextSnapshot{
		LatestEvent:   ctx.latestEvent,
		LatestCogito:  cloneCogitoMap(ctx.latestCogito),
		LastDirection: ctx.lastDirection,
		LastMaterial: MaterialStateSnapshot{
			PlanHead:            ctx.lastMaterial.planHead,
			WorkforceRev:        ctx.lastMaterial.workforceRev,
			DemandRev:           ctx.lastMaterial.demandRev,
			PoolRev:             ctx.lastMaterial.poolRev,
			ReadyCount:          ctx.lastMaterial.readyCount,
			EligibleReviewCount: ctx.lastMaterial.eligibleReviewCount,
			BlockedCount:        ctx.lastMaterial.blockedCount,
			ActiveLeaseCount:    ctx.lastMaterial.activeLeaseCount,
			PendingLaunches:     ctx.lastMaterial.pendingLaunches,
		},
		IndexEpoch:           ctx.indexEpoch,
		MissingEvents:        ctx.missingEvents,
		OwnerConflictCount:   ctx.ownerConflictCount,
		TurnsSinceProgress:   ctx.turnsSinceProgress,
		Present:              ctx.present,
		PriorZeroClaimOnHead: ctx.priorZeroClaimOnHead,
	}
	return out
}

// SnapshotCache returns a deterministically sorted, deep-cloned read-only copy
// of swarmID's bounded batch and dimension caches without mutating FrontierIndex.
func (f *FrontierIndex) SnapshotCache(swarmID string) IndexCacheSnapshot {
	if f == nil {
		return IndexCacheSnapshot{}
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	s, ok := f.swarms[swarmID]
	if !ok {
		return IndexCacheSnapshot{}
	}
	var out IndexCacheSnapshot
	if len(s.batchCache) > 0 {
		out.Batches = make([]CachedBatchSnapshot, 0, len(s.batchCache))
		for k, b := range s.batchCache {
			out.Batches = append(out.Batches, CachedBatchSnapshot{
				PolicyVersion:  k.policyVersion,
				ActorRole:      k.actorRole,
				SnapshotDigest: k.snapshotDigest,
				IndexEpoch:     k.indexEpoch,
				Batch:          cloneBatch(b),
			})
		}
		slices.SortFunc(out.Batches, func(a, b CachedBatchSnapshot) int {
			if c := cmp.Compare(a.PolicyVersion, b.PolicyVersion); c != 0 {
				return c
			}
			if c := cmp.Compare(string(a.ActorRole), string(b.ActorRole)); c != 0 {
				return c
			}
			if c := cmp.Compare(a.SnapshotDigest, b.SnapshotDigest); c != 0 {
				return c
			}
			return cmp.Compare(a.IndexEpoch, b.IndexEpoch)
		})
	}
	if len(s.dimCache) > 0 {
		out.Dimensions = make([]CachedDimensionSnapshot, 0, len(s.dimCache))
		for k, entry := range s.dimCache {
			out.Dimensions = append(out.Dimensions, CachedDimensionSnapshot{
				PolicyVersion: k.policyVersion,
				Dimension:     k.dim,
				InputDigest:   entry.inputDigest,
				SnapshotID:    entry.snapshotID,
				Disposition:   cloneDisposition(entry.disposition),
			})
		}
		slices.SortFunc(out.Dimensions, func(a, b CachedDimensionSnapshot) int {
			if c := cmp.Compare(a.PolicyVersion, b.PolicyVersion); c != 0 {
				return c
			}
			return cmp.Compare(string(a.Dimension), string(b.Dimension))
		})
	}
	return out
}

// CloneDecisionBatch returns a deep copy of b with zero shared slice or pointer state.
func CloneDecisionBatch(b contract.DecisionBatch) contract.DecisionBatch {
	return cloneBatch(b)
}

func cloneCogitoMap(in map[string]contract.CogitoObservation) map[string]contract.CogitoObservation {
	if len(in) == 0 {
		return nil
	}
	out := maps.Clone(in)
	for k, v := range out {
		v.SplitCandidates = slices.Clone(v.SplitCandidates)
		v.EvidenceRefs = slices.Clone(v.EvidenceRefs)
		out[k] = v
	}
	return out
}

// TracedSplitCandidate captures one CandidateSplits entry and any
// GraphMutationValidator.ValidateSplit ruling recorded during a single legacy
// evaluation pass. Contains pure value data only (no error interface).
type TracedSplitCandidate struct {
	Spec                  contract.SplitSpec
	ValidatorCalled       bool
	ValidatorRejected     bool
	ValidatorRejectReason contract.ReasonCode
}

// TracedMergeCandidate captures one CandidateMerges entry and any
// GraphMutationValidator.ValidateMerge ruling recorded during a single legacy
// evaluation pass. Contains pure value data only (no error interface).
type TracedMergeCandidate struct {
	Spec                  contract.MergeSpec
	ValidatorCalled       bool
	ValidatorRejected     bool
	ValidatorRejectReason contract.ReasonCode
}

// EvaluationTrace captures the exact outputs of optional host callbacks
// invoked during one DeterministicEvaluator (or CogitamusEvaluator) pass so a
// read-only shadow runner can replay the exact legacy callback observations
// without re-invoking any callback. Zero tracing or cloning occurs when nil.
type EvaluationTrace struct {
	CoalescedHit        bool
	ArbitratorCalled    bool
	ArbitratorErrored   bool
	ArbitratorPlan      contract.WorkforcePlan
	ProbeSplitsCalled   bool
	ProbeSplitsNonEmpty bool
	ProbeMergesCalled   bool
	ProbeMergesNonEmpty bool
	GraphSplitsCalled   bool
	GraphSplits         []TracedSplitCandidate
	GraphMergesCalled   bool
	GraphMerges         []TracedMergeCandidate
}

func cloneSplitSpec(sp contract.SplitSpec) contract.SplitSpec {
	cp := sp
	cp.Children = slices.Clone(sp.Children)
	for i := range cp.Children {
		cp.Children[i].WritePaths = slices.Clone(sp.Children[i].WritePaths)
	}
	return cp
}

func cloneMergeSpec(mg contract.MergeSpec) contract.MergeSpec {
	cp := mg
	cp.SourceTaskNames = slices.Clone(mg.SourceTaskNames)
	return cp
}

func cloneWorkforcePlan(p contract.WorkforcePlan) contract.WorkforcePlan {
	cp := p
	cp.ReuseIdleMembers = slices.Clone(p.ReuseIdleMembers)
	cp.WakeParkedMembers = slices.Clone(p.WakeParkedMembers)
	if len(p.Actions) > 0 {
		cp.Actions = cloneBatch(contract.DecisionBatch{Actions: p.Actions}).Actions
	} else {
		cp.Actions = nil
	}
	return cp
}
