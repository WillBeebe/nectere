package swarm

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
)

// Each manager has one publisher per data directory. Child readers share
// their root's version. Only terminal root tasks supply training outcomes.
type swarmMemory struct {
	store    *experience.Store
	dir      string
	assist   bool
	trial    bool
	rework   bool
	adaptive bool
}

func newSwarmMemory(dir string) *swarmMemory {
	mode := os.Getenv("NECTERE_COGITAMUS_MEMORIA")
	adaptive := mode == "adaptive-trial"
	if dir == "" || isBenchmarkJevEnv() || (mode != "" && mode != "forecast" && mode != "assist" && mode != "trial" && mode != "rework-trial" && !adaptive) {
		return nil
	}
	path := filepath.Join(dir, "memoria", experience.Room)
	return &swarmMemory{store: experience.NewStore(path), dir: path, assist: mode == "assist", trial: mode == "trial" || mode == "rework-trial" || adaptive, rework: mode == "rework-trial" || adaptive, adaptive: adaptive}
}

// Backfill once, after existing active swarms have been pinned. A failed
// historical read never prevents startup. History remains in this data dir.
func (m *Manager) seedSwarmMemory() {
	if m.memory == nil || len(m.swarms) == 0 {
		return
	}
	if _, err := os.Stat(filepath.Join(m.memory.dir, "ledger.json")); !os.IsNotExist(err) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	completed, err := ReadMemoriaHistory(ctx, filepath.Join(m.dataDir, "swarms"))
	if err != nil {
		log.Print("cogitamus: historical timings unavailable, continuing with live observations")
		return
	}
	slices.SortStableFunc(completed, func(a, b *SwarmSnapshot) int { return a.UpdatedAt.Compare(b.UpdatedAt) })
	for _, s := range completed {
		m.rememberCompleted(s)
	}
}

// Called at registration before this swarm can be used by a worker.
func (m *Manager) pinSwarmMemory(ls *liveSwarm) {
	if m.memory == nil || !ls.aggregate.Hydrated() || isBenchmarkSoakTitle(ls.aggregate.Title()) ||
		m.classifySwarmDecisionTrafficLocked(ls) != DecisionTrafficSourceLive {
		return
	}
	root := memoryRoot(ls)
	model, err := m.memory.store.Pin(root)
	if err != nil {
		log.Print("cogitamus: cannot pin duration history, continuing without a forecast")
		return
	}
	ls.taskMemory = model
	if m.memory.trial {
		// A restart or a child may only rejoin a previously enrolled root.
		ls.memoryArm, err = m.memory.store.Assign(root, time.Time{}, 0, false)
		if err != nil {
			log.Print("cogitamus: trial lookup failed, continuing without assistance")
		}
	}
}

// The caller has already persisted the terminal snapshot and released ls.mu.
func (m *Manager) rememberCompleted(s *SwarmSnapshot) {
	if m.memory == nil || s == nil || s.Status != SwarmStatusCompleted || isBenchmarkJevEnv() || isBenchmarkSoakTitle(s.Title) {
		return
	}
	source := DecisionTrafficContext{SwarmID: s.SwarmID, Title: s.Title, GoalPurpose: s.GoalPurpose}
	if ClassifyDecisionTrafficSource(source) != DecisionTrafficSourceLive {
		return
	}
	explicit, detected := m.lookupSwarmSourceState(s.SwarmID)
	if (explicit != "" && explicit != DecisionTrafficSourceLive) || (detected != "" && detected != DecisionTrafficSourceLive) {
		return
	}
	events := MemoriaEvents(s)
	if len(events) > 0 {
		if err := m.memory.store.Learn(s.SwarmID, events); err != nil {
			log.Print("cogitamus: elapsed-time observations unavailable, keeping previous publication")
		}
	}
}

// Only first claims have the same target as the training observations.
func (m *Manager) taskForecastLocked(ls *liveSwarm, t *TaskRecord) experience.Forecast {
	if ls.taskMemory == nil || t == nil || isBenchmarkJevEnv() || isBenchmarkSoakTitle(ls.aggregate.Title()) ||
		m.classifySwarmDecisionTrafficLocked(ls) != DecisionTrafficSourceLive {
		return experience.Forecast{}
	}
	a, b := experience.Context(t.ReadOnly, len(t.OwnedPaths), len(t.PendingDeps))
	return ls.taskMemory.Forecast(a, b)
}

func (m *Manager) annotateDurationLocked(ls *liveSwarm, t *TaskRecord, meta map[string]string) {
	if t.Generation != 1 {
		return
	}
	m.annotateTrialLocked(ls, t, meta)
	f := m.taskForecastLocked(ls, t)
	if f.Samples == 0 {
		return
	}
	meta["duration_memoria_room"] = experience.Room
	meta["duration_memoria_pin"] = f.Version
	meta["duration_memoria_context_n"] = strconv.Itoa(f.Evidence)
	meta["duration_memoria_total_n"] = strconv.Itoa(f.Samples)
	for i, k := range []string{"under_60s", "60_to_299s", "300s_or_more"} {
		meta["duration_p_"+k] = strconv.FormatFloat(f.Probabilities[i], 'f', 6, 64)
	}
}

// The opt-in resident experiment can move the difficulty input by at
// most one. No forecasts change a policy limit, grant or actual task record.
func (m *Manager) durationPriorLocked(ls *liveSwarm, t *TaskRecord, prior int) int {
	if m.memory == nil || m.memory.rework || !(m.memory.assist || (m.memory.trial && ls.memoryArm == experience.AssistArm)) || t.Generation != 0 {
		return prior
	}
	f := m.taskForecastLocked(ls, t)
	return memoryPrior(f, t.ReadOnly, m.memory.trial, prior)
}

func memoryPrior(f experience.Forecast, readOnly, trial bool, prior int) int {
	if prior >= 2 || prior < -2 {
		return prior
	}
	if f.Evidence >= 24 && f.Probabilities[2] >= .65 {
		return prior + 1
	}
	// The two-sided trial can economize only on read-only first attempts
	// with no elevated graph prior. Preserve the original assist policy.
	if trial && readOnly && prior <= 0 && prior > -2 && f.Evidence >= 24 && f.Probabilities[0] >= .65 {
		return prior - 1
	}
	return prior
}
