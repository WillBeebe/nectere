package swarm

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/impact"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
)

// EnvStarterMemoria explicitly enables ("active"/"1", default), shadows
// ("shadow"), or disables ("off"/"0") Pillar 2 Per-Specialist Starter Memoria
// priors. Starter prior weight NEVER counts toward real local Evidence >= 24
// routing actuation thresholds.
const EnvStarterMemoria = decisions.EnvStarterMemoria

// MemoriaModeDurationUpTrial activates the isolated one-sided duration assist
// experiment (memoria-duration-up-v1). It never aliases legacy "trial".
const MemoriaModeDurationUpTrial = "duration-up-trial"

// EnvMemoriaTrialRevision selects an explicit, opt-in immutable protocol
// revision identifier (prefixed with "memoria-duration-up-", default
// "memoria-duration-up-v1") when starting a new duration-up-trial after an
// earlier revision stops. Revisions are never auto-created, and already-enrolled
// roots continue to rejoin and record under their original revision.
const EnvMemoriaTrialRevision = "NECTERE_COGITAMUS_MEMORIA_TRIAL_REVISION"

func builtinOverlayCatalog() *overlay.Catalog {
	cat, _ := overlay.BuiltinCatalog()
	return cat
}

func activeCogitoOverlay() (decisions.CogitoConfig, *overlay.Catalog, error) {
	cfg, err := decisions.LoadCogitoConfig()
	if err != nil {
		// Fail closed on broken taper overlays or malformed trust anchors: fall
		// back to bounded defaults/env overrides for mode knobs while forcing
		// embedded builtin weights.
		return decisions.CogitoConfigWithGetenv(os.Getenv), builtinOverlayCatalog(), err
	}
	if strings.EqualFold(strings.TrimSpace(cfg.OverlayPinSHA256), "builtin") || overlay.IsForcedBuiltin() {
		return cfg, builtinOverlayCatalog(), nil
	}
	cat := overlay.Active()
	if cat == nil {
		cat = builtinOverlayCatalog()
	}
	return cfg, cat, nil
}

func starterMemoriaMode() taperpolicy.ModelMode {
	cfg, _, _ := activeCogitoOverlay()
	if cfg.StarterMemoriaMode == "" {
		return taperpolicy.ModelModeActive
	}
	return cfg.StarterMemoriaMode
}

func starterMemoriaEnabled() bool {
	return starterMemoriaMode() != taperpolicy.ModelModeOff
}

func starterOptionsForOverlay(cfg decisions.CogitoConfig, cat *overlay.Catalog) (taperpolicy.ModelMode, *startermemoria.StarterBundle, experience.StarterOptions) {
	mode := cfg.StarterMemoriaMode
	if mode == "" {
		mode = taperpolicy.ModelModeActive
	}
	blendCfg := startermemoria.DefaultBlendConfig()
	if cfg.StarterPriorWeight > 0 {
		blendCfg.PriorWeight = float64(cfg.StarterPriorWeight)
	}
	if mode == taperpolicy.ModelModeOff {
		return mode, nil, experience.StarterOptions{
			DisableStarter: true,
			Blend:          blendCfg,
		}
	}
	var bundle *startermemoria.StarterBundle
	if cat != nil && cat.Status().UsingOverlay && cat.Status().HasStarterMemoria {
		if b := cat.StarterMemoria(); b != nil {
			bundle = b
			blendCfg.Trust = cat.StarterTrustAnchor()
		}
	}
	if bundle == nil {
		if b, err := startermemoria.LoadEmbeddedStarterBundle(); err == nil {
			bundle = b
		} else {
			log.Printf("cogitamus: starter memoria failed closed, continuing with local observations only: %v", err)
		}
	}
	opts := experience.StarterOptions{
		Bundle:         bundle,
		Blend:          blendCfg,
		DisableStarter: false,
	}
	return mode, bundle, opts
}

// Each manager has one publisher per data directory. Child readers share
// their root's version. Only terminal root tasks supply training outcomes.
// Pointer-containing fields precede scalar fields.
type swarmMemory struct {
	store            *experience.Store
	starterBundle    *startermemoria.StarterBundle
	starterOpts      experience.StarterOptions
	dir              string
	assist           bool
	trial            bool
	durationUpTrial  bool
	rework           bool
	adaptive         bool
	starterOn        bool
	durationUpMu     sync.Mutex
	durationUpSpec   *experience.ProtocolSpec
	durationUpNow    func() time.Time
	durationUpBinary func() string
	rootProtocols    map[string]string
	lastSkipReason   string
	skipCounts       map[string]int
	costMeter        TrialCostMeter
	rollout          *swarmMemoriaRollout
}

func newSwarmMemory(dir string) *swarmMemory {
	mode := os.Getenv("NECTERE_COGITAMUS_MEMORIA")
	adaptive := mode == "adaptive-trial"
	durationUp := mode == MemoriaModeDurationUpTrial
	if dir == "" || isBenchmarkJevEnv() || (mode != "" && mode != "forecast" && mode != "assist" && mode != "trial" && mode != "rework-trial" && !durationUp && !adaptive) {
		return nil
	}
	path := filepath.Join(dir, "memoria", experience.Room)
	cfg, cat, _ := activeCogitoOverlay()
	starterMode, bundle, starterOpts := starterOptionsForOverlay(cfg, cat)
	starterOn := starterMode != taperpolicy.ModelModeOff
	return &swarmMemory{
		store:           experience.NewStore(path),
		starterBundle:   bundle,
		starterOpts:     starterOpts,
		dir:             path,
		assist:          mode == "assist",
		trial:           mode == "trial" || mode == "rework-trial" || adaptive,
		durationUpTrial: durationUp,
		rework:          mode == "rework-trial" || adaptive,
		adaptive:        adaptive,
		starterOn:       starterOn,
		rollout:         newSwarmMemoriaRollout(mode, path),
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
	cfg, cat, _ := activeCogitoOverlay()
	starterMode, liveBundle, liveOpts := starterOptionsForOverlay(cfg, cat)
	root := memoryRoot(ls)
	model, dualPin, err := m.memory.store.PinWithStarter(root, liveOpts)
	if err != nil {
		log.Print("cogitamus: cannot pin duration history, continuing without a forecast")
		return
	}
	ls.taskMemory = model
	if evStore := m.TurnLoopEvidence(); evStore != nil {
		st := buildStarterMemoriaStatusWithConfig(starterMode, liveBundle, liveOpts.Blend, model, dualPin, time.Now().UTC())
		_, _ = evStore.RecordStarterMemoriaStatus(context.Background(), st)
	}
	if m.memory.durationUpTrial {
		// A restart or child may only rejoin a previously enrolled root under
		// its own immutable protocol revision (even after a stop or revision bump).
		pid, arm, lErr := m.memory.store.LookupRootProtocol(root)
		if lErr != nil {
			log.Print("cogitamus: duration-up trial lookup failed, continuing without assistance")
		} else if arm != "" && pid != "" {
			m.setRootDurationUpProtocol(root, pid)
			ls.memoryArm = arm
		}
	} else if m.memory.trial {
		// A restart or a child may only rejoin a previously enrolled root.
		ls.memoryArm, err = m.memory.store.Assign(root, time.Time{}, 0, false)
		if err != nil {
			log.Print("cogitamus: trial lookup failed, continuing without assistance")
		}
	} else if m.memory.rollout != nil {
		m.assignMemoriaRolloutRoot(ls, starterMode, liveBundle, liveOpts)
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
	cfg, _, _ := activeCogitoOverlay()
	starterMode := cfg.StarterMemoriaMode
	if starterMode == "" {
		starterMode = taperpolicy.ModelModeActive
	}
	meta["starter_memoria_config_mode"] = string(starterMode)
	if m.memory != nil && starterMode != taperpolicy.ModelModeOff && ls.taskMemory != nil {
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
	if m == nil || ls == nil || t == nil {
		return prior
	}
	live := !isBenchmarkJevEnv() &&
		(!ls.aggregate.Hydrated() || (!isBenchmarkSoakTitle(ls.aggregate.Title()) && m.classifySwarmDecisionTrafficLocked(ls) == DecisionTrafficSourceLive))
	record := func(d impact.Disposition, r impact.Reason) {
		if live {
			m.Impact().Record(impact.SurfaceDuration, d, r)
		}
	}
	rolloutActive, rolloutTreat := m.memoriaRolloutEligibilityLocked(ls)
	if m.memory == nil || m.memory.rework || !(m.memory.assist || m.memory.trial || m.memory.durationUpTrial || rolloutActive) {
		record(impact.DispositionSkipped, impact.ReasonOff)
		return prior
	}
	if !m.memory.assist && !rolloutTreat && !((m.memory.trial || m.memory.durationUpTrial) && ls.memoryArm == experience.AssistArm) {
		record(impact.DispositionSkipped, impact.ReasonIneligible)
		return prior
	}
	if t.Generation != 0 {
		record(impact.DispositionSkipped, impact.ReasonIneligible)
		return prior
	}
	var f experience.Forecast
	if m.memory.durationUpTrial {
		frozenState, frozenModel := m.loadDurationUpFrozenModelLocked(ls)
		if frozenModel == nil {
			record(impact.DispositionAbstained, impact.ReasonMissingPin)
			return prior
		}
		a, b := experience.Context(t.ReadOnly, len(t.OwnedPaths), len(t.PendingDeps))
		if frozenState.Protocol.StarterMode == string(taperpolicy.ModelModeActive) && frozenModel.HasStarter() {
			sf := frozenModel.ForecastWithStarterAt(a, b, m.durationUpTime())
			if !sf.MeetsMinEvidence(24) {
				record(impact.DispositionAbstained, impact.ReasonLowEvidence)
				return prior
			}
			f = sf.Forecast
		} else {
			f = frozenModel.Forecast(a, b)
			if f.Evidence < 24 {
				record(impact.DispositionAbstained, impact.ReasonLowEvidence)
				return prior
			}
		}
	} else {
		if ls.taskMemory == nil {
			record(impact.DispositionAbstained, impact.ReasonMissingPin)
			return prior
		}
		if starterMemoriaMode() == taperpolicy.ModelModeActive && ls.taskMemory.HasStarter() {
			sf := m.taskStarterForecastLocked(ls, t)
			if !sf.MeetsMinEvidence(24) {
				record(impact.DispositionAbstained, impact.ReasonLowEvidence)
				return prior
			}
			f = sf.Forecast
		} else {
			f = m.taskForecastLocked(ls, t)
			if f.Evidence < 24 {
				record(impact.DispositionAbstained, impact.ReasonLowEvidence)
				return prior
			}
		}
	}
	next := memoryPrior(f, t.ReadOnly, m.memory.trial, prior)
	if next != prior {
		record(impact.DispositionChanged, impact.ReasonDifferent)
		return next
	}
	wouldActuate := f.Probabilities[2] >= .65 || (m.memory.trial && t.ReadOnly && f.Probabilities[0] >= .65)
	if wouldActuate {
		record(impact.DispositionGuarded, impact.ReasonGuard)
		return prior
	}
	record(impact.DispositionSame, impact.ReasonNoEffect)
	return prior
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
	blendOpts ...startermemoria.BlendConfig,
) evidence.StarterMemoriaStatus {
	mode := taperpolicy.ModelModeActive
	if !enabled {
		mode = taperpolicy.ModelModeOff
	}
	blendCfg := startermemoria.DefaultBlendConfig()
	if len(blendOpts) > 0 {
		blendCfg = blendOpts[0]
	}
	return buildStarterMemoriaStatusWithConfig(mode, bundle, blendCfg, model, dp, now)
}

func buildStarterMemoriaStatusWithConfig(
	mode taperpolicy.ModelMode,
	bundle *startermemoria.StarterBundle,
	blendCfg startermemoria.BlendConfig,
	model *experience.Model,
	dp experience.DualPin,
	now time.Time,
) evidence.StarterMemoriaStatus {
	enabled := mode != taperpolicy.ModelModeOff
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
		if strings.TrimSpace(os.Getenv(EnvStarterMemoria)) != "" {
			status.Detail = "starter memoria disabled by NECTERE_STARTER_MEMORIA=0"
		} else {
			status.Detail = "starter memoria disabled by config"
		}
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
	cfg := blendCfg
	if cfg.PriorWeight <= 0 {
		// Preserve caller Trust anchor and shift thresholds when only PriorWeight defaulted.
		cfg.PriorWeight = startermemoria.DefaultBlendConfig().PriorWeight
	}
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
		if mode == taperpolicy.ModelModeShadow {
			status.Detail = "verified starter memoria shadow-only; actuation disabled"
		} else {
			status.Detail = "verified starter memoria advisory active; real local evidence tracked separately"
		}
	} else {
		status.Abstained = true
		status.AbstainReason = firstAbstain
		status.Detail = "starter memoria abstained fail-closed"
	}
	return evidence.SanitizeStarterMemoriaStatus(status)
}
