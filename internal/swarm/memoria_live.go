package swarm

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
)

// EnvStarterMemoria explicitly enables ("1", default) or disables ("0") Pillar 2
// Per-Specialist Starter Memoria priors. Starter prior weight NEVER counts
// toward real local Evidence >= 24 routing actuation thresholds.
const EnvStarterMemoria = "NECTERE_STARTER_MEMORIA"

func starterMemoriaEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(EnvStarterMemoria))) {
	case "", "1", "true", "on", "yes":
		return true
	case "0", "false", "off", "no":
		return false
	default:
		return false
	}
}

// Each manager has one publisher per data directory. Child readers share
// their root's version. Only terminal root tasks supply training outcomes.
// Pointer-containing fields precede scalar fields.
type swarmMemory struct {
	store         *experience.Store
	starterBundle *startermemoria.StarterBundle
	starterOpts   experience.StarterOptions
	dir           string
	assist        bool
	trial         bool
	rework        bool
	adaptive      bool
	starterOn     bool
}

func newSwarmMemory(dir string) *swarmMemory {
	mode := os.Getenv("NECTERE_COGITAMUS_MEMORIA")
	adaptive := mode == "adaptive-trial"
	if dir == "" || isBenchmarkJevEnv() || (mode != "" && mode != "forecast" && mode != "assist" && mode != "trial" && mode != "rework-trial" && !adaptive) {
		return nil
	}
	path := filepath.Join(dir, "memoria", experience.Room)
	starterOn := starterMemoriaEnabled()
	starterOpts := experience.StarterOptions{
		DisableStarter: !starterOn,
	}
	var bundle *startermemoria.StarterBundle
	if starterOn {
		if b, err := startermemoria.LoadEmbeddedStarterBundle(); err == nil {
			bundle = b
			starterOpts.Bundle = b
		} else {
			log.Printf("cogitamus: starter memoria failed closed, continuing with local observations only: %v", err)
		}
	}
	return &swarmMemory{
		store:         experience.NewStore(path),
		starterBundle: bundle,
		starterOpts:   starterOpts,
		dir:           path,
		assist:        mode == "assist",
		trial:         mode == "trial" || mode == "rework-trial" || adaptive,
		rework:        mode == "rework-trial" || adaptive,
		adaptive:      adaptive,
		starterOn:     starterOn,
	}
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
	model, dualPin, err := m.memory.store.PinWithStarter(root, m.memory.starterOpts)
	if err != nil {
		log.Print("cogitamus: cannot pin duration history, continuing without a forecast")
		return
	}
	ls.taskMemory = model
	if evStore := m.TurnLoopEvidence(); evStore != nil {
		st := buildStarterMemoriaStatusForEvidence(m.memory.starterOn, m.memory.starterBundle, model, dualPin, time.Now().UTC())
		_, _ = evStore.RecordStarterMemoriaStatus(context.Background(), st)
	}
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

// taskStarterForecastLocked blends real local observations with the pinned
// Starter Memoria duration prior while preserving strictly real local Evidence
// and Samples counts (Starter weight NEVER counts toward Evidence >= 24).
func (m *Manager) taskStarterForecastLocked(ls *liveSwarm, t *TaskRecord) experience.StarterForecast {
	if ls.taskMemory == nil || t == nil || isBenchmarkJevEnv() || isBenchmarkSoakTitle(ls.aggregate.Title()) ||
		m.classifySwarmDecisionTrafficLocked(ls) != DecisionTrafficSourceLive {
		return experience.StarterForecast{}
	}
	a, b := experience.Context(t.ReadOnly, len(t.OwnedPaths), len(t.PendingDeps))
	return ls.taskMemory.ForecastWithStarter(a, b)
}

func (m *Manager) annotateDurationLocked(ls *liveSwarm, t *TaskRecord, meta map[string]string) {
	if t.Generation != 1 {
		return
	}
	m.annotateTrialLocked(ls, t, meta)
	m.annotateReworkV2AdvisoryLocked(ls, t, meta)
	if m.memory != nil && m.memory.starterOn && ls.taskMemory != nil {
		sf := m.taskStarterForecastLocked(ls, t)
		dp := ls.taskMemory.DualPin()
		meta["starter_memoria_mode"] = string(sf.AdvisoryMode)
		meta["starter_memoria_used"] = strconv.FormatBool(sf.UsedStarter)
		meta["starter_memoria_local_n"] = strconv.Itoa(sf.Evidence)
		if dp.StarterBundleSHA256 != "" {
			meta["starter_memoria_digest"] = dp.StarterBundleSHA256
		}
		if sf.Abstained && sf.AbstainReason != "" {
			meta["starter_memoria_abstain_reason"] = string(sf.AbstainReason)
		}
		if sf.UsedStarter {
			meta["starter_memoria_eff_weight"] = strconv.FormatFloat(sf.EffectivePriorWeight, 'f', 4, 64)
			meta["starter_memoria_takeover_decay"] = strconv.FormatFloat(sf.LocalTakeoverDecay, 'f', 4, 64)
			for i, k := range []string{"under_60s", "60_to_299s", "300s_or_more"} {
				meta["starter_duration_p_"+k] = strconv.FormatFloat(sf.Probabilities[i], 'f', 6, 64)
			}
		}
	}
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
// CRITICAL INVARIANT: Routing actuation gates strictly on real local
// Evidence >= 24 (Starter Memoria prior weight NEVER counts toward Evidence).
func (m *Manager) durationPriorLocked(ls *liveSwarm, t *TaskRecord, prior int) int {
	if m.memory == nil || m.memory.rework || !(m.memory.assist || (m.memory.trial && ls.memoryArm == experience.AssistArm)) || t.Generation != 0 {
		return prior
	}
	if m.memory.starterOn && ls.taskMemory != nil && ls.taskMemory.HasStarter() {
		sf := m.taskStarterForecastLocked(ls, t)
		if !sf.MeetsMinEvidence(24) {
			return prior
		}
		return memoryPrior(sf.Forecast, t.ReadOnly, m.memory.trial, prior)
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

// buildStarterMemoriaStatusForEvidence constructs a strictly redacted,
// fail-closed evidence.StarterMemoriaStatus describing current Starter Memoria
// pinning and per-specialist advisory posture without leaking raw IDs or paths.
func buildStarterMemoriaStatusForEvidence(
	enabled bool,
	bundle *startermemoria.StarterBundle,
	model *experience.Model,
	dp experience.DualPin,
	now time.Time,
) evidence.StarterMemoriaStatus {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	status := evidence.StarterMemoriaStatus{
		ObservedAt:        now.UTC(),
		LocalRoom:         experience.Room,
		LocalRoomSHA256:   dp.LocalRoomSHA256,
		AdvisoryMode:      string(startermemoria.ModeAbstain),
		ShiftDecayEnabled: true,
	}
	if model != nil {
		if dp == (experience.DualPin{}) {
			dp = model.DualPin()
		}
		status.LocalRoomSHA256 = dp.LocalRoomSHA256
		status.LocalEvidenceCount = model.Forecast(0, 0).Samples
	}
	if !enabled {
		status.Abstained = true
		status.Detail = "starter memoria disabled by NECTERE_STARTER_MEMORIA=0"
		return evidence.SanitizeStarterMemoriaStatus(status)
	}

	if dp.StarterBundleSHA256 != "" {
		status.StarterBundleSHA256 = dp.StarterBundleSHA256
		status.StarterPayloadSHA256 = dp.StarterPayloadSHA256
		status.SchemaVersion = dp.StarterSchemaVersion
		status.BundleVersion = dp.StarterBundleVersion
		status.Source = dp.StarterSource
		status.Pinned = true
	} else if bundle != nil {
		if canonDigest, err := bundle.CanonicalBundleSHA256(); err == nil {
			status.StarterBundleSHA256 = canonDigest
			status.Pinned = true
		}
		status.StarterPayloadSHA256 = bundle.BundleSHA256
		status.SchemaVersion = bundle.SchemaVersion
		status.BundleVersion = bundle.BundleVersion
		status.Source = bundle.Source
	}

	if bundle == nil && (model == nil || !model.HasStarter()) {
		status.Abstained = true
		if dp.StarterPinnedAbstainReason != "" && dp.StarterPinnedAbstainReason != "disabled" {
			status.AbstainReason = dp.StarterPinnedAbstainReason
		} else {
			status.AbstainReason = string(startermemoria.AbstainDigestMismatch)
		}
		status.Detail = "starter bundle unavailable; fail-closed abstention"
		return evidence.SanitizeStarterMemoriaStatus(status)
	}

	env := startermemoria.DefaultCompatEnv()
	cfg := startermemoria.DefaultBlendConfig()
	nowUnix := now.Unix()
	var localDur []float64
	if model != nil {
		base := model.Forecast(0, 0)
		localDur = []float64{float64(base.Counts[0]), float64(base.Counts[1]), float64(base.Counts[2])}
	}

	specs := []struct {
		id    startermemoria.SpecialistID
		local []float64
	}{
		{startermemoria.SpecialistDuration, localDur},
		{startermemoria.SpecialistReworkRisk, nil},
		{startermemoria.SpecialistEligibilityWake, nil},
		{startermemoria.SpecialistTaperCache, nil},
	}

	specViews := make([]evidence.StarterSpecialistStatus, 0, len(specs))
	anyActive := false
	firstAbstain := ""
	for _, sp := range specs {
		res := startermemoria.BlendPosterior(bundle, sp.id, 0, sp.local, env, nowUnix, cfg)
		sv := evidence.StarterSpecialistStatus{
			Specialist:           string(sp.id),
			AdvisoryMode:         string(res.AdvisoryMode),
			AbstainReason:        string(res.AbstainReason),
			LocalEvidenceCount:   res.LocalEvidenceCount,
			RequestedPriorWeight: res.RequestedPriorWeight,
			EffectivePriorWeight: res.EffectivePriorWeight,
			LocalTakeoverDecay:   res.LocalTakeoverDecay,
			ShiftGuardFactor:     res.ShiftGuardFactor,
			TotalVariation:       res.TotalVariation,
			KLDivergence:         res.KLDivergence,
			UsedStarter:          res.UsedStarter,
			Abstained:            res.Abstained,
			ShiftDecayEnabled:    true,
		}
		specViews = append(specViews, sv)
		if res.UsedStarter && !res.Abstained {
			anyActive = true
			if sp.id == startermemoria.SpecialistDuration {
				status.AdvisoryMode = string(res.AdvisoryMode)
				status.RequestedPriorWeight = res.RequestedPriorWeight
				status.EffectivePriorWeight = res.EffectivePriorWeight
				status.LocalTakeoverDecay = res.LocalTakeoverDecay
				status.ShiftGuardFactor = res.ShiftGuardFactor
				status.TotalVariation = res.TotalVariation
				status.KLDivergence = res.KLDivergence
			}
		} else if firstAbstain == "" && res.AbstainReason != "" {
			firstAbstain = string(res.AbstainReason)
		}
	}
	status.Specialists = specViews
	if anyActive {
		status.Usable = true
		status.UsedStarter = true
		status.Abstained = false
		if status.AdvisoryMode == string(startermemoria.ModeAbstain) {
			status.AdvisoryMode = string(startermemoria.ModeStarterActive)
		}
		status.Detail = "verified starter memoria advisory active; real local evidence tracked separately"
	} else {
		status.Abstained = true
		status.AbstainReason = firstAbstain
		status.Detail = "starter memoria abstained fail-closed"
	}
	return evidence.SanitizeStarterMemoriaStatus(status)
}
