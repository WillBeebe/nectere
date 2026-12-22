package swarm

import (
	"math"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
)

const (
	// DefaultCompactExperimentID tags compaction shadow and active cohorts in jev_compact_trials.
	// Q8: promoted context-compact-v2-ab (call-metered active 100%, AllowCoordinatorActuate=false).
	DefaultCompactExperimentID = "context-compact-v2-ab"

	// Default ContextCompactPolicy thresholds.
	// Q8 promotes call-metered worker compaction to active 100% while keeping
	// AllowCoordinatorActuate=false and WTU compaction observational by default.
	DefaultCompactMode                    = TaperModeActive
	DefaultCompactMinWTUCtxTokens         = int64(64_000)
	DefaultCompactMinCallCtxTokens        = int64(160_000)
	DefaultCompactRotateBoundaryCtxTokens = int64(48_000)
	DefaultCompactMinStepsSinceCheckpoint = 12
	DefaultCompactCheckIntervalSteps      = 8
	DefaultCompactCooldownSec             = 120
	DefaultCompactMaxCompactionsPerGen    = 2
	DefaultCompactCacheColdIdleSec        = 300
	DefaultCompactTreatmentPct            = 100
	DefaultCompactSyncTimeoutMs           = 2500
	DefaultCompactMinConfCompact          = 0.72
	DefaultCompactMinConfRotate           = 0.78
	DefaultCompactAssumedRetainRatio      = 0.20
	DefaultCompactMinPostTokens           = int64(16_000)
	DefaultCompactSummaryOutputTokens     = int64(4_000)
	DefaultCompactSafeStepGate            = true
	DefaultCompactAllowCoordinatorShadow  = true
	DefaultCompactAllowCoordinatorActuate = false
	DefaultCompactAllowWTUActuate         = false
	DefaultCompactOnModelSwitch           = true
	DefaultCompactOffloadCheckpoint       = true
	DefaultCompactAdaptive                = true

	// Environment variable overrides for ContextCompactPolicyFromEnv.
	EnvCompactAdaptive                = "NECTERE_COMPACT_ADAPTIVE"
	EnvCompactMode                    = "NECTERE_COMPACT_MODE"
	EnvCompactExperimentID            = "NECTERE_COMPACT_EXPERIMENT_ID"
	EnvCompactMinWTUCtxTokens         = "NECTERE_COMPACT_MIN_WTU_CTX_TOKENS"
	EnvCompactMinCallCtxTokens        = "NECTERE_COMPACT_MIN_CALL_CTX_TOKENS"
	EnvCompactRotateBoundaryCtxTokens = "NECTERE_COMPACT_ROTATE_BOUNDARY_CTX_TOKENS"
	EnvCompactMinStepsSinceCheckpoint = "NECTERE_COMPACT_MIN_STEPS_SINCE_CHECKPOINT"
	EnvCompactCheckIntervalSteps      = "NECTERE_COMPACT_CHECK_INTERVAL_STEPS"
	EnvCompactCooldownSec             = "NECTERE_COMPACT_COOLDOWN_SEC"
	EnvCompactMaxCompactionsPerGen    = "NECTERE_COMPACT_MAX_COMPACTIONS_PER_GEN"
	EnvCompactCacheColdIdleSec        = "NECTERE_COMPACT_CACHE_COLD_IDLE_SEC"
	EnvCompactTreatmentPct            = "NECTERE_COMPACT_TREATMENT_PCT"
	EnvCompactSyncTimeoutMs           = "NECTERE_COMPACT_SYNC_TIMEOUT_MS"
	EnvCompactMinConfCompact          = "NECTERE_COMPACT_MIN_CONF_COMPACT"
	EnvCompactMinConfRotate           = "NECTERE_COMPACT_MIN_CONF_ROTATE"
	EnvCompactSafeStepGate            = "NECTERE_COMPACT_SAFE_STEP_GATE"
	EnvCompactAllowCoordinatorShadow  = "NECTERE_COMPACT_ALLOW_COORDINATOR_SHADOW"
	EnvCompactAllowCoordinatorActuate = "NECTERE_COMPACT_ALLOW_COORDINATOR_ACTUATE"
	EnvCompactAllowWTUActuate         = "NECTERE_COMPACT_ALLOW_WTU_ACTUATE"
	EnvCompactOnModelSwitch           = "NECTERE_COMPACT_ON_MODEL_SWITCH"
	EnvCompactOffloadCheckpoint       = "NECTERE_COMPACT_OFFLOAD_CHECKPOINT"
	EnvCompactCheckpointModel         = "NECTERE_COMPACT_CHECKPOINT_MODEL"
	EnvContextElasticPolicyMode       = decisions.EnvContextElasticMode
	EnvContextElasticPolicyArm        = "NECTERE_CONTEXT_ELASTIC_ARM"
)

// ContextCompactPolicy configures shadow/A/B/active context compaction decisions.
// Pointer-containing fields precede scalar fields.
type ContextCompactPolicy struct {
	Mode                    string  `json:"mode"`
	ElasticMode             string  `json:"elastic_mode,omitempty"`
	ElasticArm              string  `json:"elastic_arm,omitempty"`
	ExperimentID            string  `json:"experiment_id"`
	CheckpointModel         string  `json:"checkpoint_model,omitempty"`
	MinConfCompact          float64 `json:"min_conf_compact"`
	MinConfRotate           float64 `json:"min_conf_rotate"`
	MinWTUCtxTokens         int64   `json:"min_wtu_ctx_tokens"`
	MinCallCtxTokens        int64   `json:"min_call_ctx_tokens"`
	RotateBoundaryCtxTokens int64   `json:"rotate_boundary_ctx_tokens"`
	MinStepsSinceCheckpoint int     `json:"min_steps_since_checkpoint"`
	CheckIntervalSteps      int     `json:"check_interval_steps"`
	CooldownSec             int     `json:"cooldown_sec"`
	MaxCompactionsPerGen    int     `json:"max_compactions_per_gen"`
	CacheColdIdleSec        int64   `json:"cache_cold_idle_sec"`
	TreatmentPct            int     `json:"treatment_pct"`
	SyncTimeoutMs           int     `json:"sync_timeout_ms"`
	SafeStepGate            bool    `json:"safe_step_gate"`
	AllowCoordinatorShadow  bool    `json:"allow_coordinator_shadow"`
	AllowCoordinatorActuate bool    `json:"allow_coordinator_actuate"`
	AllowWTUActuate         bool    `json:"allow_wtu_actuate"`
	CompactOnModelSwitch    bool    `json:"compact_on_model_switch"`
	OffloadCheckpointModel  bool    `json:"offload_checkpoint_model"`
	Adaptive                bool    `json:"adaptive"`
}

// DefaultContextCompactPolicy returns the Q8/Q10 default compaction policy:
// context-compact-v2-ab active at 100% for call-metered workers with
// AllowCoordinatorActuate=false, AllowWTUActuate=false, and ElasticMode=shadow.
func DefaultContextCompactPolicy() ContextCompactPolicy {
	return ContextCompactPolicy{
		Mode:                    DefaultCompactMode,
		ElasticMode:             string(decisions.DefaultContextElasticMode),
		ExperimentID:            DefaultCompactExperimentID,
		MinConfCompact:          DefaultCompactMinConfCompact,
		MinConfRotate:           DefaultCompactMinConfRotate,
		MinWTUCtxTokens:         DefaultCompactMinWTUCtxTokens,
		MinCallCtxTokens:        DefaultCompactMinCallCtxTokens,
		RotateBoundaryCtxTokens: DefaultCompactRotateBoundaryCtxTokens,
		MinStepsSinceCheckpoint: DefaultCompactMinStepsSinceCheckpoint,
		CheckIntervalSteps:      DefaultCompactCheckIntervalSteps,
		CooldownSec:             DefaultCompactCooldownSec,
		MaxCompactionsPerGen:    DefaultCompactMaxCompactionsPerGen,
		CacheColdIdleSec:        DefaultCompactCacheColdIdleSec,
		TreatmentPct:            DefaultCompactTreatmentPct,
		SyncTimeoutMs:           DefaultCompactSyncTimeoutMs,
		SafeStepGate:            DefaultCompactSafeStepGate,
		AllowCoordinatorShadow:  DefaultCompactAllowCoordinatorShadow,
		AllowCoordinatorActuate: DefaultCompactAllowCoordinatorActuate,
		AllowWTUActuate:         DefaultCompactAllowWTUActuate,
		CompactOnModelSwitch:    DefaultCompactOnModelSwitch,
		OffloadCheckpointModel:  DefaultCompactOffloadCheckpoint,
		Adaptive:                DefaultCompactAdaptive,
	}
}

// NormalizeContextCompactPolicy canonicalizes mode, bounds, and positive defaults.
func NormalizeContextCompactPolicy(p ContextCompactPolicy) ContextCompactPolicy {
	out := p
	if m := NormalizeTaperMode(out.Mode); m != "" {
		out.Mode = m
	} else {
		out.Mode = DefaultCompactMode
	}
	out.ElasticMode = string(contextelastic.Mode(strings.ToLower(strings.TrimSpace(out.ElasticMode))).OrDefault())
	out.ElasticArm = strings.TrimSpace(out.ElasticArm)
	if out.ElasticArm != "" && !contextelastic.ArmID(out.ElasticArm).Valid() {
		out.ElasticArm = ""
	}
	if strings.TrimSpace(out.ExperimentID) == "" {
		out.ExperimentID = DefaultCompactExperimentID
	}
	out.CheckpointModel = strings.TrimSpace(out.CheckpointModel)
	out.MinConfCompact = normalizeConfThreshold(out.MinConfCompact, DefaultCompactMinConfCompact)
	out.MinConfRotate = normalizeConfThreshold(out.MinConfRotate, DefaultCompactMinConfRotate)
	if out.MinWTUCtxTokens <= 0 {
		out.MinWTUCtxTokens = DefaultCompactMinWTUCtxTokens
	}
	if out.MinCallCtxTokens <= 0 {
		out.MinCallCtxTokens = DefaultCompactMinCallCtxTokens
	}
	if out.RotateBoundaryCtxTokens <= 0 {
		out.RotateBoundaryCtxTokens = DefaultCompactRotateBoundaryCtxTokens
	}
	out.MinStepsSinceCheckpoint = normalizePositiveInt(out.MinStepsSinceCheckpoint, DefaultCompactMinStepsSinceCheckpoint)
	out.CheckIntervalSteps = normalizePositiveInt(out.CheckIntervalSteps, DefaultCompactCheckIntervalSteps)
	out.CooldownSec = normalizePositiveInt(out.CooldownSec, DefaultCompactCooldownSec)
	out.MaxCompactionsPerGen = normalizePositiveInt(out.MaxCompactionsPerGen, DefaultCompactMaxCompactionsPerGen)
	if out.CacheColdIdleSec <= 0 {
		out.CacheColdIdleSec = DefaultCompactCacheColdIdleSec
	}
	out.TreatmentPct = clampIntRange(out.TreatmentPct, 0, 100)
	out.SyncTimeoutMs = normalizePositiveInt(out.SyncTimeoutMs, DefaultCompactSyncTimeoutMs)
	return out
}

// ContextCompactPolicyFromEnv overlays NECTERE_COMPACT_* overrides onto defaults.
func ContextCompactPolicyFromEnv() ContextCompactPolicy {
	p := DefaultContextCompactPolicy()
	if m := NormalizeTaperMode(lookupFirstEnv(EnvCompactMode)); m != "" {
		p.Mode = m
	}
	if exp := lookupFirstEnv(EnvCompactExperimentID); exp != "" {
		p.ExperimentID = exp
	}
	p.TreatmentPct = DefaultTreatmentPctForMode(p.Mode)
	p.MinWTUCtxTokens = int64(parseTaperEnvPositiveInt(int(p.MinWTUCtxTokens), EnvCompactMinWTUCtxTokens))
	p.MinCallCtxTokens = int64(parseTaperEnvPositiveInt(int(p.MinCallCtxTokens), EnvCompactMinCallCtxTokens))
	p.RotateBoundaryCtxTokens = int64(parseTaperEnvPositiveInt(int(p.RotateBoundaryCtxTokens), EnvCompactRotateBoundaryCtxTokens))
	p.MinStepsSinceCheckpoint = parseTaperEnvPositiveInt(p.MinStepsSinceCheckpoint, EnvCompactMinStepsSinceCheckpoint)
	p.CheckIntervalSteps = parseTaperEnvPositiveInt(p.CheckIntervalSteps, EnvCompactCheckIntervalSteps)
	p.CooldownSec = parseTaperEnvPositiveInt(p.CooldownSec, EnvCompactCooldownSec)
	p.MaxCompactionsPerGen = parseTaperEnvPositiveInt(p.MaxCompactionsPerGen, EnvCompactMaxCompactionsPerGen)
	p.CacheColdIdleSec = int64(parseTaperEnvPositiveInt(int(p.CacheColdIdleSec), EnvCompactCacheColdIdleSec))
	p.TreatmentPct = parseTaperEnvClampedInt(p.TreatmentPct, 0, 100, EnvCompactTreatmentPct)
	p.SyncTimeoutMs = parseTaperEnvPositiveInt(p.SyncTimeoutMs, EnvCompactSyncTimeoutMs)
	p.MinConfCompact = parseTaperEnvConf(p.MinConfCompact, EnvCompactMinConfCompact)
	p.MinConfRotate = parseTaperEnvConf(p.MinConfRotate, EnvCompactMinConfRotate)
	p.SafeStepGate = parseTaperEnvBool(p.SafeStepGate, EnvCompactSafeStepGate)
	p.AllowCoordinatorShadow = parseTaperEnvBool(p.AllowCoordinatorShadow, EnvCompactAllowCoordinatorShadow)
	p.AllowCoordinatorActuate = parseTaperEnvBool(p.AllowCoordinatorActuate, EnvCompactAllowCoordinatorActuate)
	p.AllowWTUActuate = parseTaperEnvBool(p.AllowWTUActuate, EnvCompactAllowWTUActuate)
	p.CompactOnModelSwitch = parseTaperEnvBool(p.CompactOnModelSwitch, EnvCompactOnModelSwitch)
	p.Adaptive = parseTaperEnvBool(p.Adaptive, EnvCompactAdaptive)
	p.OffloadCheckpointModel = parseTaperEnvBool(p.OffloadCheckpointModel, EnvCompactOffloadCheckpoint)
	if ckpt := lookupFirstEnv(EnvCompactCheckpointModel); ckpt != "" {
		p.CheckpointModel = ckpt
	}
	if em := lookupFirstEnv(EnvContextElasticPolicyMode); em != "" {
		p.ElasticMode = em
	} else {
		p.ElasticMode = string(decisions.ContextElasticMode())
	}
	if ea := lookupFirstEnv(EnvContextElasticPolicyArm); ea != "" {
		p.ElasticArm = ea
	}
	return NormalizeContextCompactPolicy(p)
}

// EffectiveContextElasticMode returns the Context Elasticity rollout mode
// configured by p (strictly ModeOff by default).
func EffectiveContextElasticMode(p ContextCompactPolicy) contextelastic.Mode {
	raw := strings.ToLower(strings.TrimSpace(p.ElasticMode))
	if raw == "" {
		return decisions.ContextElasticMode()
	}
	return contextelastic.Mode(raw).OrDefault()
}

// EffectiveContextElasticArm resolves the Context Elasticity factorial ArmID
// for p and task identity. Defaults to ArmProductionRef in ModeOff or when
// assigned to legacy control, or ArmH when Context Elasticity is active without
// an explicit arm override.
func EffectiveContextElasticArm(p ContextCompactPolicy, swarmID, taskName string) contextelastic.ArmID {
	if trimmed := strings.TrimSpace(p.ElasticArm); trimmed != "" {
		if arm := contextelastic.ArmID(trimmed); arm.Valid() {
			return arm
		}
	}
	mode := EffectiveContextElasticMode(p)
	if mode == contextelastic.ModeOff {
		return contextelastic.ArmProductionRef
	}
	expArm, _ := AssignExperimentArmForExperiment(p.ExperimentID, swarmID+":"+taskName, p.TreatmentPct)
	if strings.EqualFold(expArm, "control") {
		return contextelastic.ArmA
	}
	return contextelastic.ArmH
}

func (p ContextCompactPolicy) minCtxForMetering(meteringClass string) int64 {
	out, err := DecideCompactMeteringMinCtx(DecideCompactMeteringMinCtxInput{
		MeteringClass: waveAExactASCII(strings.ToLower(strings.TrimSpace(meteringClass))),
	})
	if err == nil && out == "call" {
		return p.MinCallCtxTokens
	}
	return p.MinWTUCtxTokens
}

// ComputeBaselineCompactAction returns the deterministic heuristic baseline action
// logged alongside HookContextCompact predictions in jev_observations and jev_compact_trials.
func ComputeBaselineCompactAction(in decisions.ContextCompactInput, pol ContextCompactPolicy) string {
	pol = NormalizeContextCompactPolicy(pol)
	metering := decisions.NormalizeMeteringClass(in.MeteringClass)
	minCtx := pol.minCtxForMetering(metering)

	if in.TriggerPoint == "task_boundary" {
		if in.LastCallCtxTokens >= pol.RotateBoundaryCtxTokens && (in.Role == RoleVerifier || in.LastCallCtxTokens >= minCtx) {
			return decisions.CompactActionRotateSession
		}
		if in.LastCallCtxTokens >= minCtx && in.StepsSinceCheckpt >= pol.MinStepsSinceCheckpoint {
			return decisions.CompactActionCompactNow
		}
		return decisions.CompactActionKeep
	}
	if in.LastCallCtxTokens < minCtx || in.StepsSinceCheckpt < pol.MinStepsSinceCheckpoint {
		return decisions.CompactActionKeep
	}
	// When prompt cache is already cold (idle past TTL or right after model switch),
	// compaction avoids busting a warm cache and replaces a full-prefix rewrite with a small one.
	if in.TriggerPoint == "idle_boundary" || in.CacheCold || in.RecentlySwitched {
		return decisions.CompactActionCompactNow
	}
	if metering == decisions.MeteringClassCall {
		if in.LastCallCtxTokens >= minCtx*2 {
			return decisions.CompactActionDeferBoundary
		}
		return decisions.CompactActionKeep
	}
	if in.LastCallCtxTokens >= minCtx*2 {
		return decisions.CompactActionCompactNow
	}
	return decisions.CompactActionDeferBoundary
}

// EstimateCompactionCounterfactual computes net avoided tokens and USD if a
// compaction had fired at ctxBeforeTokens before remainingCalls subsequent calls.
// Positive values mean compaction is estimated to save tokens/USD; negative values
// mean summarization + cache rewrite exceeded the avoided per-turn cache reads.
func EstimateCompactionCounterfactual(ctxBeforeTokens int64, remainingCalls, rank int, cacheCold bool, meteringClass string) (savedTokens int64, savedUSD float64) {
	if ctxBeforeTokens <= DefaultCompactMinPostTokens || remainingCalls <= 0 {
		return 0, 0
	}
	assumedAfter := int64(math.Round(float64(ctxBeforeTokens) * DefaultCompactAssumedRetainRatio))
	if assumedAfter < DefaultCompactMinPostTokens {
		assumedAfter = DefaultCompactMinPostTokens
	}
	if assumedAfter >= ctxBeforeTokens {
		return 0, 0
	}
	// Compare N full-prefix turns to one summary and N reduced-prefix turns.
	// The first reduced prefix is a cache write, not a write plus a read.
	// Both cache postures still consume the original prefix once to summarize.
	summaryOut := DefaultCompactSummaryOutputTokens
	savedTokens = (ctxBeforeTokens-assumedAfter)*int64(remainingCalls) - ctxBeforeTokens - summaryOut
	if decisions.NormalizeMeteringClass(meteringClass) == decisions.MeteringClassCall {
		return savedTokens, -routing.EstimateSegmentCostUSD(rank, 0, 0, 0, 0, 0, 1)
	}
	prefixCost := func(tokens int64, cold bool) float64 {
		if cold {
			return routing.EstimateSegmentCostUSD(rank, 0, tokens*int64(remainingCalls-1), tokens, 0, 0, 0)
		}
		return routing.EstimateSegmentCostUSD(rank, 0, tokens*int64(remainingCalls), 0, 0, 0, 0)
	}
	summaryCost := routing.EstimateSegmentCostUSD(rank, 0, ctxBeforeTokens, 0, summaryOut, 0, 1)
	if cacheCold {
		summaryCost = routing.EstimateSegmentCostUSD(rank, ctxBeforeTokens, 0, 0, summaryOut, 0, 1)
	}
	return savedTokens, prefixCost(ctxBeforeTokens, cacheCold) - summaryCost - prefixCost(assumedAfter, true)
}

func shouldActuateCompact(pol ContextCompactPolicy, role, arm, action string, conf float64) bool {
	if !routing.ShouldActuate(pol.Mode, arm) {
		return false
	}
	if role == RoleCoordinator && !pol.AllowCoordinatorActuate {
		return false
	}
	if action != decisions.CompactActionCompactNow {
		return false
	}
	return conf >= pol.MinConfCompact
}

func shouldActuateCompactForMetering(pol ContextCompactPolicy, metering, role, arm, action string, conf float64) bool {
	if decisions.NormalizeMeteringClass(metering) == decisions.MeteringClassWTU && !pol.AllowWTUActuate {
		return false
	}
	return shouldActuateCompact(pol, role, arm, action, conf)
}

func isRecentlySwitched(lastSwitchAt, now time.Time, coldWindowSec int64) bool {
	if lastSwitchAt.IsZero() || now.Before(lastSwitchAt) {
		return false
	}
	if coldWindowSec <= 0 {
		coldWindowSec = DefaultCompactCacheColdIdleSec
	}
	return now.Sub(lastSwitchAt) <= time.Duration(coldWindowSec)*time.Second
}
