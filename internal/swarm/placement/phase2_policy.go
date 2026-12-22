package placement

import (
	"crypto/sha256"
	"encoding/binary"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	// Environment variables governing Phase 2 E0 uniform exposure and E1 Flash Next surplus relief.
	EnvPhase2WindowPolicyMode       = "NECTERE_PHASE2_WINDOW_POLICY_MODE"
	EnvPhase2WindowCanaryPct        = "NECTERE_PHASE2_WINDOW_CANARY_PCT"
	EnvPhase2WindowExperimentID     = "NECTERE_PHASE2_WINDOW_EXPERIMENT_ID"
	EnvPhase2MaxOwnedPathsForRelief = "NECTERE_PHASE2_MAX_OWNED_PATHS"
	EnvPhase2MaxPkgsForRelief       = "NECTERE_PHASE2_MAX_PKGS"

	// Valid Phase 2 window policy rollout modes.
	Phase2WindowModeOff    = "off"
	Phase2WindowModeShadow = "shadow"
	Phase2WindowModeAA     = "aa"
	Phase2WindowModeCanary = "canary"

	// Sticky assignment arms.
	Phase2WindowArmControl   = "control"
	Phase2WindowArmTreatment = "treatment"

	// Guardrail caps and default bounds.
	MaxPhase2WindowCanaryPct   = 50
	DefaultPhase2MaxOwnedPaths = 6
	DefaultPhase2MaxPkgs       = 4

	// Default experiment identifiers per mode.
	DefaultPhase2WindowExposureExperimentID = "exp-phase2-window-exposure-v1"
	DefaultPhase2FlashNextLiftExperimentID  = "exp-phase2-flash-next-lift-v1"

	// Rank-floor reason recorded when Phase 2 E1 retains fast_standard.
	Phase2E1RankFloorReason = "phase2_e1_flash_surplus_retained"
)

// Phase2WindowPolicyConfig configures Phase 2 E0/E1 window exposure and Flash Next relief.
// Pointer-containing fields precede scalar fields for GC scan efficiency.
type Phase2WindowPolicyConfig struct {
	Mode          string
	ExperimentID  string
	CanaryPct     int
	MaxOwnedPaths int
	MaxPkgs       int
}

// Phase2WindowArmAssignment holds the deterministic Phase 2 E0/E1 exposure assignment.
// Pointer-containing fields precede scalar fields for GC scan efficiency.
type Phase2WindowArmAssignment struct {
	ExperimentID string
	Arm          string
	StickyKey    string
	Bucket       uint64
	EffectivePct int
	Provisional  bool
}

// E1ReliefInput holds detached routing and window inputs for EvaluateE1FlashNextRelief.
// Pointer-containing fields precede scalar fields for GC scan efficiency.
type E1ReliefInput struct {
	Shadow                ShadowWindowInput
	Config                Phase2WindowPolicyConfig
	ProNextResetAt        time.Time
	Now                   time.Time
	Arm                   string
	DeclaredCostTier      string
	StartV2Profile        string
	ProNextModel          string
	FlashNextModel        string
	FlashNextBucket       string
	ProNextQuotaPct       float64
	ProNextHardFloorPct   float64
	FlashNextQuotaPct     float64
	FlashNextHardFloorPct float64
	Generation            int
	GraphDifficultyPrior  int
	TechSignalMatches     int
	OwnedPathCount        int
	DistinctPkgCount      int
	Rework                bool
	HardPinned            bool
	StrictFamilyBlocked   bool
	NoWidthDowngrade      bool
	OnCriticalCutVertex   bool
	ProNextDegraded       bool
	ProNextQuotaKnown     bool
	FlashNextDegraded     bool
	FlashNextQuotaKnown   bool
}

// E1ReliefDecision reports the Phase 2 E1 Flash Next surplus relief decision.
// Pointer-containing fields precede scalar fields for GC scan efficiency.
type E1ReliefDecision struct {
	Shadow                    ShadowWindowDecision
	RecommendedModel          string
	RecommendedBucket         string
	Reason                    string
	RankFloorReason           string
	Granted                   bool
	RetainFastStandard        bool
	Phase2E1FlashSurplusGrant bool
}

// LoadPhase2WindowPolicyConfig loads Phase 2 E0/E1 configuration from process env.
func LoadPhase2WindowPolicyConfig() Phase2WindowPolicyConfig {
	return LoadPhase2WindowPolicyConfigWithLookup(os.Getenv)
}

// LoadPhase2WindowPolicyConfigWithLookup loads Phase 2 E0/E1 configuration via lookupEnv.
// Defaults to mode="off" with canary capped at 50%; invalid values fail closed to off/0.
func LoadPhase2WindowPolicyConfigWithLookup(lookupEnv func(string) string) Phase2WindowPolicyConfig {
	cfg := Phase2WindowPolicyConfig{
		Mode:          Phase2WindowModeOff,
		MaxOwnedPaths: DefaultPhase2MaxOwnedPaths,
		MaxPkgs:       DefaultPhase2MaxPkgs,
	}
	if lookupEnv == nil {
		return cfg
	}

	rawMode := strings.ToLower(strings.TrimSpace(lookupEnv(EnvPhase2WindowPolicyMode)))
	switch rawMode {
	case "", Phase2WindowModeOff:
		cfg.Mode = Phase2WindowModeOff
	case Phase2WindowModeShadow, Phase2WindowModeAA, Phase2WindowModeCanary:
		cfg.Mode = rawMode
	default:
		return cfg
	}

	if rawPct := strings.TrimSpace(lookupEnv(EnvPhase2WindowCanaryPct)); rawPct != "" {
		pct, err := strconv.Atoi(rawPct)
		if err != nil || pct < 0 {
			cfg.Mode = Phase2WindowModeOff
			cfg.CanaryPct = 0
			return cfg
		}
		if pct > MaxPhase2WindowCanaryPct {
			pct = MaxPhase2WindowCanaryPct
		}
		cfg.CanaryPct = pct
	}
	if cfg.Mode == Phase2WindowModeOff {
		cfg.CanaryPct = 0
	}

	if rawMaxPaths := strings.TrimSpace(lookupEnv(EnvPhase2MaxOwnedPathsForRelief)); rawMaxPaths != "" {
		v, err := strconv.Atoi(rawMaxPaths)
		if err != nil || v <= 0 {
			cfg.Mode = Phase2WindowModeOff
			cfg.CanaryPct = 0
			return cfg
		}
		cfg.MaxOwnedPaths = v
	}

	if rawMaxPkgs := strings.TrimSpace(lookupEnv(EnvPhase2MaxPkgsForRelief)); rawMaxPkgs != "" {
		v, err := strconv.Atoi(rawMaxPkgs)
		if err != nil || v <= 0 {
			cfg.Mode = Phase2WindowModeOff
			cfg.CanaryPct = 0
			return cfg
		}
		cfg.MaxPkgs = v
	}

	if rawExp := strings.TrimSpace(lookupEnv(EnvPhase2WindowExperimentID)); rawExp != "" {
		cfg.ExperimentID = rawExp
	} else {
		switch cfg.Mode {
		case Phase2WindowModeShadow, Phase2WindowModeAA:
			cfg.ExperimentID = DefaultPhase2WindowExposureExperimentID
		case Phase2WindowModeCanary:
			cfg.ExperimentID = DefaultPhase2FlashNextLiftExperimentID
		}
	}

	return cfg
}

// AssignPhase2WindowArm deterministically assigns rootSwarmID:taskName to "control"
// or "treatment" using SHA-256. Empty taskName falls back to rootSwarmID (Provisional=true).
// CanaryPct <= 0 enforces 0% treatment; positive percentages are capped at 50%.
func AssignPhase2WindowArm(expID, rootSwarmID, taskName string, canaryPct int) Phase2WindowArmAssignment {
	exp := strings.TrimSpace(expID)
	swarm := strings.TrimSpace(rootSwarmID)
	task := strings.TrimSpace(taskName)

	stickyKey := swarm
	provisional := false
	if task != "" {
		stickyKey = swarm + ":" + task
	} else {
		provisional = true
	}

	effPct := canaryPct
	if effPct < 0 {
		effPct = 0
	}
	if effPct > MaxPhase2WindowCanaryPct {
		effPct = MaxPhase2WindowCanaryPct
	}

	sum := sha256.Sum256([]byte(exp + "|" + stickyKey))
	bucket := binary.BigEndian.Uint64(sum[:8]) % 100

	arm := Phase2WindowArmControl
	if effPct > 0 && stickyKey != "" && bucket < uint64(effPct) {
		arm = Phase2WindowArmTreatment
	}

	return Phase2WindowArmAssignment{
		ExperimentID: exp,
		Arm:          arm,
		StickyKey:    stickyKey,
		Bucket:       bucket,
		EffectivePct: effPct,
		Provisional:  provisional,
	}
}

// AssignArm computes the sticky arm for this config, forcing 0% treatment in off/shadow modes.
func (c Phase2WindowPolicyConfig) AssignArm(rootSwarmID, taskName string) Phase2WindowArmAssignment {
	pct := c.CanaryPct
	if c.Mode != Phase2WindowModeAA && c.Mode != Phase2WindowModeCanary {
		pct = 0
	}
	return AssignPhase2WindowArm(c.ExperimentID, rootSwarmID, taskName, pct)
}

// EvaluateE1FlashNextRelief evaluates the pure Phase 2 E1 Flash Next surplus relief gate.
func EvaluateE1FlashNextRelief(in E1ReliefInput) E1ReliefDecision {
	deny := func(reason string, shadow ShadowWindowDecision) E1ReliefDecision {
		return E1ReliefDecision{
			Shadow: reasonDecisionShadow(shadow),
			Reason: reason,
		}
	}

	mode := strings.ToLower(strings.TrimSpace(in.Config.Mode))
	if mode != Phase2WindowModeCanary {
		return deny("mode_not_canary", ShadowWindowDecision{})
	}
	if !strings.EqualFold(strings.TrimSpace(in.Arm), Phase2WindowArmTreatment) {
		return deny("arm_not_treatment", ShadowWindowDecision{})
	}
	if !strings.EqualFold(strings.TrimSpace(in.DeclaredCostTier), "standard") {
		return deny("cost_tier_not_standard", ShadowWindowDecision{})
	}
	if in.Generation < 0 || in.Generation > 1 {
		return deny("generation_gt_1", ShadowWindowDecision{})
	}
	if in.Rework {
		return deny("rework_blocked", ShadowWindowDecision{})
	}
	if in.HardPinned {
		return deny("hard_pinned", ShadowWindowDecision{})
	}
	if in.StrictFamilyBlocked {
		return deny("strict_family_blocked", ShadowWindowDecision{})
	}
	if in.NoWidthDowngrade {
		return deny("no_width_downgrade", ShadowWindowDecision{})
	}
	if in.GraphDifficultyPrior >= 1 {
		return deny("ddp_ge_1", ShadowWindowDecision{})
	}
	if in.TechSignalMatches != 0 {
		return deny("tech_signal_nonzero", ShadowWindowDecision{})
	}
	if in.OnCriticalCutVertex {
		return deny("critical_cut_vertex", ShadowWindowDecision{})
	}

	maxOwnedPaths := in.Config.MaxOwnedPaths
	if maxOwnedPaths <= 0 {
		maxOwnedPaths = DefaultPhase2MaxOwnedPaths
	}
	if in.OwnedPathCount < 0 || in.OwnedPathCount > maxOwnedPaths {
		return deny("owned_paths_exceeded", ShadowWindowDecision{})
	}

	maxPkgs := in.Config.MaxPkgs
	if maxPkgs <= 0 {
		maxPkgs = DefaultPhase2MaxPkgs
	}
	if in.DistinctPkgCount < 0 || in.DistinctPkgCount > maxPkgs {
		return deny("distinct_pkgs_exceeded", ShadowWindowDecision{})
	}

	if !strings.EqualFold(strings.TrimSpace(in.StartV2Profile), "fast_standard") {
		return deny("start_v2_profile_not_fast_standard", ShadowWindowDecision{})
	}

	now := in.Now
	if now.IsZero() {
		now = in.Shadow.Now
	}

	if !in.ProNextDegraded && !in.ProNextResetAt.IsZero() && !now.IsZero() {
		remaining := in.ProNextResetAt.Sub(now)
		if remaining > 0 && remaining <= DefaultExpiringPrimaryProtectHours*time.Hour {
			return deny("pro_near_reset_protected", ShadowWindowDecision{})
		}
	}

	if in.FlashNextDegraded {
		return deny("flash_next_degraded", ShadowWindowDecision{})
	}
	if in.FlashNextQuotaKnown && in.FlashNextQuotaPct <= in.FlashNextHardFloorPct {
		return deny("flash_next_below_hard_floor", ShadowWindowDecision{})
	}

	shadowIn := in.Shadow
	if !now.IsZero() {
		shadowIn.Now = now
	}
	shadowDec := EvaluateShadowWindowPolicy(shadowIn)
	if !shadowDec.Differs || shadowDec.GuardRuling != "grant" {
		reason := strings.TrimSpace(shadowDec.Reason)
		if reason == "" {
			reason = "shadow_window_denied"
		}
		return deny(reason, shadowDec)
	}
	if !matchesFlashNextTarget(shadowDec, in.FlashNextModel, in.FlashNextBucket) {
		return deny("shadow_target_not_flash_next", shadowDec)
	}
	if shadowDec.StrandedUnits <= 0 {
		return deny("no_stranded_surplus", shadowDec)
	}
	forecast, okForecast := shadowIn.ForecastByBucket[shadowDec.RecommendedBucket]
	if !okForecast || shadowDec.SpendableUnits <= sanitizeNonNeg(forecast.NaturalCallsHigh) {
		return deny("not_above_natural_calls_high", shadowDec)
	}

	return E1ReliefDecision{
		Shadow:                    shadowDec,
		RecommendedModel:          shadowDec.RecommendedModel,
		RecommendedBucket:         shadowDec.RecommendedBucket,
		Reason:                    Phase2E1RankFloorReason,
		RankFloorReason:           Phase2E1RankFloorReason,
		Granted:                   true,
		RetainFastStandard:        true,
		Phase2E1FlashSurplusGrant: true,
	}
}

func reasonDecisionShadow(s ShadowWindowDecision) ShadowWindowDecision {
	return s
}

func matchesFlashNextTarget(dec ShadowWindowDecision, flashModel, flashBucket string) bool {
	targetModel := strings.TrimSpace(flashModel)
	if targetModel == "" {
		targetModel = "flash-next"
	}
	targetBucket := strings.TrimSpace(flashBucket)
	recModel := strings.TrimSpace(dec.RecommendedModel)
	recBucket := strings.TrimSpace(dec.RecommendedBucket)

	if !strings.EqualFold(recModel, targetModel) {
		return false
	}
	if targetBucket != "" && !strings.EqualFold(recBucket, targetBucket) {
		return false
	}
	return true
}
