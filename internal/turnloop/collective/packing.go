package collective

import (
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// PackingResult captures the exact jointly-feasible set of independent reviews
// and ready tasks that fit within the pool's free ResourceVector and available
// member slots without double-counting capacity or withholding future slots.
type PackingResult struct {
	EffectiveOpenings     int                           `json:"effective_openings"`
	EligibleDemandCount   int                           `json:"eligible_demand_count"`
	FittingReviews        []contract.EligibleReviewView `json:"fitting_reviews,omitempty"`
	FittingTasks          []contract.ReadyTaskView      `json:"fitting_tasks,omitempty"`
	DeferredReviewCount   int                           `json:"deferred_review_count"`
	DeferredTaskCount     int                           `json:"deferred_task_count"`
	ImpossibleProfiles    []string                      `json:"impossible_profiles,omitempty"`
	LimitingDimension     string                        `json:"limiting_dimension,omitempty"`
	LimitingReason        contract.ReasonCode           `json:"limiting_reason,omitempty"`
	RemainingFree         contract.ResourceVector       `json:"remaining_free"`
	PrimaryTaskProfileID  string                        `json:"primary_task_profile_id,omitempty"`
	PrimaryReviewProfile  string                        `json:"primary_review_profile_id,omitempty"`
	PoolBlocked           bool                          `json:"pool_blocked"`
	HasImpossibleProfiles bool                          `json:"has_impossible_profiles"`
}

// TotalFitting returns the jointly feasible count of reviews + ready tasks.
func (p PackingResult) TotalFitting() int {
	return len(p.FittingReviews) + len(p.FittingTasks)
}

// TotalDeferred returns the count of runnable items that could not fit now.
func (p PackingResult) TotalDeferred() int {
	return p.DeferredReviewCount + p.DeferredTaskCount
}

// EffectiveAdditionalOpenings computes how many additional member slots can be
// newly activated right now after respecting MaxMemberSlots and deducting only
// the portion of PendingLaunches not already reflected in Workforce.Starting
// (matching Package E elastic/workforce.go and Revision 5 §§1.1, 5:260).
func EffectiveAdditionalOpenings(w contract.WorkforceCounts, pendingLaunches int) int {
	pending := max(w.Starting, pendingLaunches)
	occupied := w.Active + pending

	openings := w.AdditionalOpenings
	if pendingLaunches > w.Starting {
		unaccounted := pendingLaunches - w.Starting
		if unaccounted >= openings {
			openings = 0
		} else {
			openings -= unaccounted
		}
	}
	if w.MaxMemberSlots > 0 {
		headroom := max(0, w.MaxMemberSlots-occupied)
		if headroom < openings {
			openings = headroom
		}
	}
	if openings < 0 {
		return 0
	}
	return openings
}

// PackFrontier computes an exact jointly-feasible packing of eligible reviews
// and ready tasks against snap.Pool.Free and snap.Pool.Envelope without
// withholding capacity for larger non-fitting items (Revision 5 §§1.5, 5, 8.1).
func PackFrontier(snap contract.DecisionSnapshot) PackingResult {
	pending := max(snap.Workforce.Starting, snap.Frontier.PendingLaunches)
	openings := EffectiveAdditionalOpenings(snap.Workforce, snap.Frontier.PendingLaunches)

	// Separate active-lease tasks so we never dispatch an already-active lease.
	activeTasks := make(map[string]struct{}, len(snap.Frontier.ActiveLeases))
	for _, al := range snap.Frontier.ActiveLeases {
		activeTasks[al.TaskName] = struct{}{}
	}

	// Filter actionable reviews (still needing independent witness coverage, deduplicated).
	reviews := make([]contract.EligibleReviewView, 0, len(snap.Frontier.EligibleReviews))
	seenReviews := make(map[string]struct{}, len(snap.Frontier.EligibleReviews))
	for _, rv := range snap.Frontier.EligibleReviews {
		if rv.RequiredWitness > 0 && rv.ActiveWitness >= rv.RequiredWitness {
			continue
		}
		key := rv.ReviewID
		if key == "" {
			key = rv.TaskName
		}
		if _, dup := seenReviews[key]; dup {
			continue
		}
		seenReviews[key] = struct{}{}
		reviews = append(reviews, rv)
	}
	slices.SortFunc(reviews, func(a, b contract.EligibleReviewView) int {
		if c := strings.Compare(a.TaskName, b.TaskName); c != 0 {
			return c
		}
		return strings.Compare(a.ReviewID, b.ReviewID)
	})

	// Order ready tasks deterministically (excluding active leases and duplicates):
	// dependency-unlocking first, higher critical-path weight first, lower vector
	// cost first, stable TaskName tie-break.
	tasks := make([]contract.ReadyTaskView, 0, len(snap.Frontier.ReadyTasks))
	seenTasks := make(map[string]struct{}, len(snap.Frontier.ReadyTasks))
	for _, rt := range snap.Frontier.ReadyTasks {
		if _, active := activeTasks[rt.TaskName]; active {
			continue
		}
		if _, dup := seenTasks[rt.TaskName]; dup {
			continue
		}
		seenTasks[rt.TaskName] = struct{}{}
		tasks = append(tasks, rt)
	}
	slices.SortFunc(tasks, compareReadyTasksForDispatch)

	totalRunnable := len(reviews) + len(tasks)
	// Subtract already-issued pending starts from unassigned demand so concurrent
	// turns never double-launch for the same unclaimed frontier.
	unassignedDemand := totalRunnable - pending
	if unassignedDemand < 0 {
		unassignedDemand = 0
	}

	res := PackingResult{
		EffectiveOpenings:   openings,
		EligibleDemandCount: unassignedDemand,
		RemainingFree:       snap.Pool.Free.Clone(),
	}

	// Pool-level hard blocks prevent all physical starts.
	if snap.Pool.Cordoned {
		res.PoolBlocked = true
		res.LimitingDimension = "pool_cordoned"
		if snap.Pool.CordonReason != "" {
			res.LimitingReason = snap.Pool.CordonReason
		} else {
			res.LimitingReason = contract.ReasonPoolCordoned
		}
		res.DeferredReviewCount = len(reviews)
		res.DeferredTaskCount = len(tasks)
		return res
	}
	if snap.Pool.Pressure.PauseStarts {
		res.PoolBlocked = true
		res.LimitingDimension = "pressure_pause"
		res.LimitingReason = contract.ReasonWaitingCapacity
		res.DeferredReviewCount = len(reviews)
		res.DeferredTaskCount = len(tasks)
		return res
	}

	if unassignedDemand == 0 || openings == 0 {
		return res
	}

	slotBudget := openings
	if slotBudget > unassignedDemand {
		slotBudget = unassignedDemand
	}

	avail := snap.Pool.Free.Clone()
	recordLimit := func(dim string) {
		if res.LimitingDimension == "" && dim != "" {
			res.LimitingDimension = dim
			res.LimitingReason = limitingDimensionToReason(dim)
		}
	}

	// Pack required independent verification first (§1.3: safety & required acceptance work).
	for _, rv := range reviews {
		if res.TotalFitting() >= slotBudget {
			res.DeferredReviewCount++
			continue
		}
		if !rv.Vector.IsZero() {
			if envFit, envLim := rv.Vector.FitsIn(snap.Pool.Envelope); !envFit {
				res.ImpossibleProfiles = append(res.ImpossibleProfiles, rv.ReviewID)
				res.HasImpossibleProfiles = true
				res.DeferredReviewCount++
				recordLimit("impossible_profile")
				_ = envLim
				continue
			}
			ok, lim := deductResourceVector(&avail, rv.Vector)
			if !ok {
				res.DeferredReviewCount++
				recordLimit(lim)
				continue
			}
		}
		res.FittingReviews = append(res.FittingReviews, rv)
		if res.PrimaryReviewProfile == "" && rv.ProfileID != "" {
			res.PrimaryReviewProfile = rv.ProfileID
		}
	}

	// Pack ready tasks next without letting a large non-fitting task block a
	// smaller fitting task (no future withholding).
	for _, rt := range tasks {
		if res.TotalFitting() >= slotBudget {
			res.DeferredTaskCount++
			continue
		}
		if !rt.Vector.IsZero() {
			if envFit, _ := rt.Vector.FitsIn(snap.Pool.Envelope); !envFit {
				res.ImpossibleProfiles = append(res.ImpossibleProfiles, rt.TaskName)
				res.HasImpossibleProfiles = true
				res.DeferredTaskCount++
				recordLimit("impossible_profile")
				continue
			}
			ok, lim := deductResourceVector(&avail, rt.Vector)
			if !ok {
				res.DeferredTaskCount++
				recordLimit(lim)
				continue
			}
		}
		res.FittingTasks = append(res.FittingTasks, rt)
		if res.PrimaryTaskProfileID == "" && rt.ProfileID != "" {
			res.PrimaryTaskProfileID = rt.ProfileID
		}
	}

	res.RemainingFree = avail
	return res
}

func compareReadyTasksForDispatch(a, b contract.ReadyTaskView) int {
	if a.DependencyUnlocking != b.DependencyUnlocking {
		if a.DependencyUnlocking {
			return -1
		}
		return 1
	}
	if a.CriticalPathWeight != b.CriticalPathWeight {
		if a.CriticalPathWeight > b.CriticalPathWeight {
			return -1
		}
		return 1
	}
	costA := vectorSizeKey(a.Vector)
	costB := vectorSizeKey(b.Vector)
	if costA != costB {
		if costA < costB {
			return -1
		}
		return 1
	}
	return strings.Compare(a.TaskName, b.TaskName)
}

func vectorSizeKey(v contract.ResourceVector) int64 {
	return v.CPUMilli + v.MemoryMiB
}

func limitingDimensionToReason(dim string) contract.ReasonCode {
	switch {
	case dim == "cpu_milli":
		return contract.ReasonWaitingCPU
	case dim == "memory_mib":
		return contract.ReasonWaitingMemory
	case dim == "accelerator" || strings.HasPrefix(dim, "accelerator:"):
		return contract.ReasonWaitingAccelerator
	case dim == "pool_cordoned":
		return contract.ReasonPoolCordoned
	case dim == "impossible_profile":
		return contract.ReasonImpossibleProfile
	case dim == "budget":
		return contract.ReasonBudgetExhausted
	case dim == "quota":
		return contract.ReasonQuotaExhausted
	default:
		return contract.ReasonWaitingCapacity
	}
}

// deductResourceVector verifies req fits in *avail (mirroring exact + wildcard
// accelerator backtracking from contract.ResourceVector.FitsIn) and atomically
// subtracts it from *avail only on full fit.
func deductResourceVector(avail *contract.ResourceVector, req contract.ResourceVector) (bool, string) {
	if fits, lim := req.FitsIn(*avail); !fits {
		return false, lim
	}
	if len(req.Accelerators) == 0 {
		avail.CPUMilli -= req.CPUMilli
		avail.MemoryMiB -= req.MemoryMiB
		return true, ""
	}

	type availPool struct {
		model string
		free  int64
		vram  int64
	}
	pools := make([]availPool, len(avail.Accelerators))
	byModel := make(map[string]int, len(avail.Accelerators))
	for i, a := range avail.Accelerators {
		pools[i] = availPool{model: a.Model, free: a.Count, vram: a.MinVRAMMiB}
		if a.Model != "" {
			byModel[a.Model] = i
		}
	}

	var wildcards []contract.AcceleratorReq
	for _, r := range req.Accelerators {
		if r.Model == "" {
			wildcards = append(wildcards, r)
			continue
		}
		idx, ok := byModel[r.Model]
		if !ok || pools[idx].free < r.Count || (r.MinVRAMMiB > 0 && pools[idx].vram < r.MinVRAMMiB) {
			return false, "accelerator:" + r.Model
		}
		pools[idx].free -= r.Count
	}

	if len(wildcards) > 0 {
		slices.SortFunc(wildcards, func(a, b contract.AcceleratorReq) int {
			if a.MinVRAMMiB != b.MinVRAMMiB {
				if a.MinVRAMMiB > b.MinVRAMMiB {
					return -1
				}
				return 1
			}
			if a.Count != b.Count {
				if a.Count > b.Count {
					return -1
				}
				return 1
			}
			return 0
		})
		poolOrder := make([]int, len(pools))
		for i := range pools {
			poolOrder[i] = i
		}
		slices.SortFunc(poolOrder, func(a, b int) int {
			if pools[a].vram != pools[b].vram {
				if pools[a].vram < pools[b].vram {
					return -1
				}
				return 1
			}
			return strings.Compare(pools[a].model, pools[b].model)
		})
		var assign func(idx int) bool
		assign = func(idx int) bool {
			if idx == len(wildcards) {
				return true
			}
			w := wildcards[idx]
			for _, pIdx := range poolOrder {
				if pools[pIdx].free >= w.Count && (w.MinVRAMMiB == 0 || pools[pIdx].vram >= w.MinVRAMMiB) {
					pools[pIdx].free -= w.Count
					if assign(idx + 1) {
						return true
					}
					pools[pIdx].free += w.Count
				}
			}
			return false
		}
		if !assign(0) {
			return false, "accelerator"
		}
	}

	avail.CPUMilli -= req.CPUMilli
	avail.MemoryMiB -= req.MemoryMiB
	nextAcc := make([]contract.AcceleratorReq, 0, len(pools))
	for _, p := range pools {
		if p.free > 0 {
			nextAcc = append(nextAcc, contract.AcceleratorReq{
				Model:      p.model,
				Count:      p.free,
				MinVRAMMiB: p.vram,
			})
		}
	}
	avail.Accelerators = nextAcc
	return true, ""
}
