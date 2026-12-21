package swarm

import (
	"slices"
	"sync/atomic"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

// Experiment windows use the same input + output token counters as quota
// attribution. Never query the model provider or SQLite under the swarm lock.
type experimentUsageWindow struct {
	convID  string
	start   uint64
	weight  float64
	exec    bool
	overlap atomic.Bool
}

// The owning swarm lock serializes a task's windows. Carry only totals across
// generations. Each wake pins its own model so rotating a witness later cannot
// reprice a completed review.
type experimentTaskUsage struct {
	worker          *experimentUsageWindow
	reviews         map[string]*experimentUsageWindow
	generation      uint64
	workerWTU       float64
	verifierWTU     float64
	missingWorker   bool
	missingVerifier bool
}

func (m *Manager) experimentTokens(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord) uint64 {
	if isComlinkMember(mem) {
		if m.dynamicModel != nil {
			if usage, ok := m.dynamicModel.latestRemoteUsage(ls.aggregate.SwarmID(), mem.Name, mem.ConversationID, rec.Name, rec.Generation); ok {
				return convTotalTokens(usage)
			}
		}
		// The aggregate remote counter mixes token classes. Do not subtract
		// it from a later split observation.
		return 0
	}
	return convTotalTokens(m.usageTracker.HighWater(mem.ConversationID))
}

func (m *Manager) startExperimentWindow(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord) *experimentUsageWindow {
	if mem == nil {
		return nil
	}
	return &experimentUsageWindow{
		convID: mem.ConversationID,
		start:  m.experimentTokens(ls, rec, mem),
		weight: ModelWTUWeight(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested),
		exec:   mem.Transport == TransportExec || activeconv.IsExecConvID(mem.ConversationID),
	}
}

func (m *Manager) endExperimentWindow(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord, w *experimentUsageWindow) (float64, bool) {
	if w == nil || mem == nil || mem.ConversationID != w.convID || w.overlap.Load() {
		return 0, false
	}
	if w.exec {
		return 0, true
	}
	end := m.experimentTokens(ls, rec, mem)
	if w.convID == "" || end <= w.start {
		return 0, false
	}
	return weightedTokenUnits(end-w.start, w.weight), true
}

func (m *Manager) experimentUsageLocked(ls *liveSwarm, rec *TaskRecord) (*expManagerRuntime, *experimentTaskUsage) {
	if m == nil || m.experiments.Load() == nil {
		return nil, nil
	}
	rt := m.expRuntime()
	raw, ok := rt.claimTelemetry.Load(expTaskMapKey(ls.aggregate.SwarmID(), rec.Name))
	if !ok {
		return nil, nil
	}
	u := raw.(claimTelemetrySnap).usage
	if u == nil || u.generation != rec.Generation {
		return nil, nil
	}
	return rt, u
}

// Record only witnesses actually dispatched, after any verifier tiering. A
// deferred precheck witness gets a baseline only when subsequently released.
func (m *Manager) startExperimentReviewsLocked(ls *liveSwarm, rec *TaskRecord, names []string) {
	rt, u := m.experimentUsageLocked(ls, rec)
	if u == nil {
		return
	}
	for _, name := range names {
		if !slices.Contains(rec.RequiredWitnesses, name) || u.reviews[name] != nil {
			continue
		}
		mem := ls.aggregate.Member(name)
		if mem == nil || mem.State == MemberStateKilled {
			continue
		}
		w := m.startExperimentWindow(ls, rec, mem)
		if u.reviews == nil {
			u.reviews = make(map[string]*experimentUsageWindow)
		}
		u.reviews[name] = w
		// Concurrent reviews on one conversation cannot be separated reliably
		// from high-water readings. Exclude both instead of billing twice.
		if !w.exec && w.convID != "" {
			if prior, loaded := rt.reviewWindows.Swap(w.convID, w); loaded {
				prior.(*experimentUsageWindow).overlap.Store(true)
				w.overlap.Store(true)
			}
		}
	}
}

func (m *Manager) endExperimentReviewLocked(ls *liveSwarm, rec *TaskRecord, name string) {
	rt, u := m.experimentUsageLocked(ls, rec)
	if u == nil {
		return
	}
	w := u.reviews[name]
	if w != nil {
		rt.reviewWindows.CompareAndDelete(w.convID, w)
		delete(u.reviews, name)
	}
	units, valid := m.endExperimentWindow(ls, rec, ls.aggregate.Member(name), w)
	u.verifierWTU += units
	u.missingVerifier = u.missingVerifier || !valid
}

func (m *Manager) endExperimentWorkerLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord) {
	_, u := m.experimentUsageLocked(ls, rec)
	if u == nil || u.worker == nil {
		return
	}
	units, valid := m.endExperimentWindow(ls, rec, mem, u.worker)
	u.worker = nil
	u.workerWTU += units
	u.missingWorker = u.missingWorker || !valid
}
