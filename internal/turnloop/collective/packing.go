package collective

import (
	"slices"
	"strings"
	"unicode/utf8"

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

func packClampUTF8(s string, maxBytes int) string {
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

func packVecToF5(v contract.ResourceVector) F5PackVector {
	var acc []F5PackAccelReq
	if len(v.Accelerators) > 0 {
		acc = make([]F5PackAccelReq, len(v.Accelerators))
		for i, a := range v.Accelerators {
			acc[i] = F5PackAccelReq{Model: packClampUTF8(a.Model, 128), Count: a.Count, MinVramMib: a.MinVRAMMiB}
		}
	}
	return F5PackVector{CpuMilli: v.CPUMilli, MemoryMib: v.MemoryMiB, Accelerators: acc}
}

func packVecFromF5(v F5PackVector) contract.ResourceVector {
	var acc []contract.AcceleratorReq
	if len(v.Accelerators) > 0 {
		acc = make([]contract.AcceleratorReq, len(v.Accelerators))
		for i, a := range v.Accelerators {
			acc[i] = contract.AcceleratorReq{Model: a.Model, Count: a.Count, MinVRAMMiB: a.MinVramMib}
		}
	}
	return contract.ResourceVector{CPUMilli: v.CpuMilli, MemoryMiB: v.MemoryMib, Accelerators: acc}
}

// EffectiveAdditionalOpenings computes available openings via Fari 5 AppEffectiveAdditionalOpenings.
func EffectiveAdditionalOpenings(w contract.WorkforceCounts, pendingLaunches int) int {
	return int(AppEffectiveAdditionalOpenings(
		int64(w.Active), int64(w.Starting), int64(w.AdditionalOpenings), int64(w.MaxMemberSlots), int64(pendingLaunches),
	))
}

// PackFrontier computes an exact jointly-feasible packing via Fari 5 AppPackFrontier.
func PackFrontier(snap contract.DecisionSnapshot) PackingResult {
	activeTasks := make(map[string]struct{}, len(snap.Frontier.ActiveLeases))
	for _, al := range snap.Frontier.ActiveLeases {
		activeTasks[al.TaskName] = struct{}{}
	}
	type revSort struct {
		origIdx int
		rv      contract.EligibleReviewView
	}
	var sortedRevs []revSort
	if len(snap.Frontier.EligibleReviews) > 0 {
		seenRev := make(map[string]struct{}, len(snap.Frontier.EligibleReviews))
		for i, rv := range snap.Frontier.EligibleReviews {
			if rv.RequiredWitness > 0 && rv.ActiveWitness >= rv.RequiredWitness {
				continue
			}
			key := rv.ReviewID
			if key == "" {
				key = rv.TaskName
			}
			if _, dup := seenRev[key]; dup {
				continue
			}
			seenRev[key] = struct{}{}
			sortedRevs = append(sortedRevs, revSort{i, rv})
		}
		slices.SortFunc(sortedRevs, func(a, b revSort) int {
			if c := strings.Compare(a.rv.TaskName, b.rv.TaskName); c != 0 {
				return c
			}
			return strings.Compare(a.rv.ReviewID, b.rv.ReviewID)
		})
	}
	type taskSort struct {
		origIdx int
		rt      contract.ReadyTaskView
	}
	var sortedTasks []taskSort
	if len(snap.Frontier.ReadyTasks) > 0 {
		seenTasks := make(map[string]struct{}, len(snap.Frontier.ReadyTasks))
		for i, rt := range snap.Frontier.ReadyTasks {
			if _, act := activeTasks[rt.TaskName]; act {
				continue
			}
			if _, dup := seenTasks[rt.TaskName]; dup {
				continue
			}
			seenTasks[rt.TaskName] = struct{}{}
			sortedTasks = append(sortedTasks, taskSort{i, rt})
		}
		slices.SortFunc(sortedTasks, func(a, b taskSort) int {
			if a.rt.DependencyUnlocking != b.rt.DependencyUnlocking {
				if a.rt.DependencyUnlocking {
					return -1
				}
				return 1
			}
			if a.rt.CriticalPathWeight != b.rt.CriticalPathWeight {
				if a.rt.CriticalPathWeight > b.rt.CriticalPathWeight {
					return -1
				}
				return 1
			}
			ca, cb := a.rt.Vector.CPUMilli+a.rt.Vector.MemoryMiB, b.rt.Vector.CPUMilli+b.rt.Vector.MemoryMiB
			if ca != cb {
				if ca < cb {
					return -1
				}
				return 1
			}
			return strings.Compare(a.rt.TaskName, b.rt.TaskName)
		})
	}
	fariFits := len(sortedRevs) <= 1024 && len(sortedTasks) <= 1024 && len(snap.Pool.Free.Accelerators) <= 16 && len(snap.Pool.Envelope.Accelerators) <= 16
	for _, it := range sortedRevs {
		if len(it.rv.Vector.Accelerators) > 16 {
			fariFits = false
			break
		}
	}
	if fariFits {
		for _, it := range sortedTasks {
			if len(it.rt.Vector.Accelerators) > 16 {
				fariFits = false
				break
			}
		}
	}
	if fariFits {
		revs := make([]F5PackReviewIn, len(sortedRevs))
		for i, it := range sortedRevs {
			revs[i] = F5PackReviewIn{OrigIdx: int64(it.origIdx), HasProfile: it.rv.ProfileID != "", Vector: packVecToF5(it.rv.Vector)}
		}
		tasks := make([]F5PackTaskIn, len(sortedTasks))
		for i, it := range sortedTasks {
			tasks[i] = F5PackTaskIn{OrigIdx: int64(it.origIdx), HasProfile: it.rt.ProfileID != "", Vector: packVecToF5(it.rt.Vector)}
		}
		if out, err := TryAppPackFrontier(F5PackInput{
			Active:              int64(snap.Workforce.Active),
			Starting:            int64(snap.Workforce.Starting),
			AdditionalOpenings:  int64(snap.Workforce.AdditionalOpenings),
			MaxMemberSlots:      int64(snap.Workforce.MaxMemberSlots),
			PendingLaunches:     int64(snap.Frontier.PendingLaunches),
			PoolCordoned:        snap.Pool.Cordoned,
			PoolCordonReason:    packClampUTF8(string(snap.Pool.CordonReason), 64),
			PressurePauseStarts: snap.Pool.Pressure.PauseStarts,
			PoolFree:            packVecToF5(snap.Pool.Free),
			PoolEnvelope:        packVecToF5(snap.Pool.Envelope),
			EligibleReviews:     revs,
			ReadyTasks:          tasks,
		}); err == nil {
			var fitRevs []contract.EligibleReviewView
			if len(out.FittingReviewIdxs) > 0 {
				fitRevs = make([]contract.EligibleReviewView, len(out.FittingReviewIdxs))
				for i, idx := range out.FittingReviewIdxs {
					fitRevs[i] = snap.Frontier.EligibleReviews[idx]
				}
			}
			var fitTasks []contract.ReadyTaskView
			if len(out.FittingTaskIdxs) > 0 {
				fitTasks = make([]contract.ReadyTaskView, len(out.FittingTaskIdxs))
				for i, idx := range out.FittingTaskIdxs {
					fitTasks[i] = snap.Frontier.ReadyTasks[idx]
				}
			}
			var imp []string
			if n := len(out.ImpossibleReviewIdxs) + len(out.ImpossibleTaskIdxs); n > 0 {
				imp = make([]string, 0, n)
				for _, idx := range out.ImpossibleReviewIdxs {
					imp = append(imp, snap.Frontier.EligibleReviews[idx].ReviewID)
				}
				for _, idx := range out.ImpossibleTaskIdxs {
					imp = append(imp, snap.Frontier.ReadyTasks[idx].TaskName)
				}
			}
			var primTask, primRev string
			if out.PrimaryTaskOrigIdx >= 0 {
				primTask = snap.Frontier.ReadyTasks[out.PrimaryTaskOrigIdx].ProfileID
			}
			if out.PrimaryReviewOrigIdx >= 0 {
				primRev = snap.Frontier.EligibleReviews[out.PrimaryReviewOrigIdx].ProfileID
			}
			return PackingResult{
				EffectiveOpenings:     int(out.EffectiveOpenings),
				EligibleDemandCount:   int(out.EligibleDemandCount),
				FittingReviews:        fitRevs,
				FittingTasks:          fitTasks,
				DeferredReviewCount:   int(out.DeferredReviewCount),
				DeferredTaskCount:     int(out.DeferredTaskCount),
				ImpossibleProfiles:    imp,
				LimitingDimension:     out.LimitingDimension,
				LimitingReason:        contract.ReasonCode(out.LimitingReason),
				RemainingFree:         packVecFromF5(out.RemainingFree),
				PrimaryTaskProfileID:  primTask,
				PrimaryReviewProfile:  primRev,
				PoolBlocked:           out.PoolBlocked,
				HasImpossibleProfiles: out.HasImpossibleProfiles,
			}
		}
	}

	openings := EffectiveAdditionalOpenings(snap.Workforce, snap.Frontier.PendingLaunches)
	pending := max(snap.Workforce.Starting, snap.Frontier.PendingLaunches)
	unassigned := max(0, len(sortedRevs)+len(sortedTasks)-pending)
	res := PackingResult{EffectiveOpenings: openings, EligibleDemandCount: unassigned, RemainingFree: snap.Pool.Free.Clone()}
	if snap.Pool.Cordoned {
		res.DeferredReviewCount, res.DeferredTaskCount, res.PoolBlocked, res.LimitingDimension = len(sortedRevs), len(sortedTasks), true, "pool_cordoned"
		res.LimitingReason = snap.Pool.CordonReason
		if res.LimitingReason == "" {
			res.LimitingReason = contract.ReasonPoolCordoned
		}
		return res
	}
	if snap.Pool.Pressure.PauseStarts {
		res.DeferredReviewCount, res.DeferredTaskCount, res.PoolBlocked, res.LimitingDimension, res.LimitingReason = len(sortedRevs), len(sortedTasks), true, "pressure_pause", contract.ReasonWaitingCapacity
		return res
	}
	if unassigned == 0 || openings == 0 {
		return res
	}
	slotBudget := min(openings, unassigned)
	deduct := func(avail, req contract.ResourceVector) (bool, string, contract.ResourceVector) {
		if req.IsZero() {
			return true, "", avail
		}
		if fits, lim := req.FitsIn(avail); !fits {
			return false, lim, avail
		}
		remAcc := slices.Clone(avail.Accelerators)
		for _, u := range req.Accelerators {
			best := -1
			for i, r := range remAcc {
				if u.Model != "" {
					if r.Model == u.Model {
						best = i
						break
					}
				} else if r.Count >= u.Count && (u.MinVRAMMiB == 0 || r.MinVRAMMiB >= u.MinVRAMMiB) &&
					(best < 0 || r.MinVRAMMiB < remAcc[best].MinVRAMMiB || (r.MinVRAMMiB == remAcc[best].MinVRAMMiB && r.Model < remAcc[best].Model)) {
					best = i
				}
			}
			if best < 0 {
				return false, "accelerator", avail
			}
			remAcc[best].Count -= u.Count
		}
		remAcc = slices.DeleteFunc(remAcc, func(a contract.AcceleratorReq) bool { return a.Count <= 0 })
		return true, "", contract.ResourceVector{CPUMilli: avail.CPUMilli - req.CPUMilli, MemoryMiB: avail.MemoryMiB - req.MemoryMiB, Accelerators: remAcc}
	}
	tryFit := func(vec contract.ResourceVector, impID string) bool {
		if vec.IsZero() {
			return true
		}
		if ok, _ := vec.FitsIn(snap.Pool.Envelope); !ok {
			res.ImpossibleProfiles = append(res.ImpossibleProfiles, impID)
			if res.LimitingDimension == "" {
				res.LimitingDimension = "impossible_profile"
			}
			return false
		}
		ok, dim, next := deduct(res.RemainingFree, vec)
		if !ok {
			if res.LimitingDimension == "" {
				res.LimitingDimension = dim
			}
			return false
		}
		res.RemainingFree = next
		return true
	}
	for i, it := range sortedRevs {
		if res.TotalFitting() >= slotBudget {
			res.DeferredReviewCount += len(sortedRevs) - i
			break
		}
		if !tryFit(it.rv.Vector, it.rv.ReviewID) {
			res.DeferredReviewCount++
			continue
		}
		res.FittingReviews = append(res.FittingReviews, it.rv)
		if res.PrimaryReviewProfile == "" && it.rv.ProfileID != "" {
			res.PrimaryReviewProfile = it.rv.ProfileID
		}
	}
	for i, it := range sortedTasks {
		if res.TotalFitting() >= slotBudget {
			res.DeferredTaskCount += len(sortedTasks) - i
			break
		}
		if !tryFit(it.rt.Vector, it.rt.TaskName) {
			res.DeferredTaskCount++
			continue
		}
		res.FittingTasks = append(res.FittingTasks, it.rt)
		if res.PrimaryTaskProfileID == "" && it.rt.ProfileID != "" {
			res.PrimaryTaskProfileID = it.rt.ProfileID
		}
	}
	res.HasImpossibleProfiles = len(res.ImpossibleProfiles) > 0
	if res.LimitingDimension != "" {
		switch {
		case res.LimitingDimension == "cpu_milli":
			res.LimitingReason = contract.ReasonWaitingCPU
		case res.LimitingDimension == "memory_mib":
			res.LimitingReason = contract.ReasonWaitingMemory
		case res.LimitingDimension == "accelerator" || strings.HasPrefix(res.LimitingDimension, "accelerator:"):
			res.LimitingReason = contract.ReasonWaitingAccelerator
		case res.LimitingDimension == "impossible_profile":
			res.LimitingReason = contract.ReasonImpossibleProfile
		default:
			res.LimitingReason = contract.ReasonWaitingCapacity
		}
	}
	return res
}
