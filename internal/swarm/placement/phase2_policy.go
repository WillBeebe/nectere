package placement

import (
	"crypto/sha256"
	"encoding/binary"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/placement/internal/placew5"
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

// LoadPhase2WindowPolicyConfigWithLookup loads Phase 2 E0/E1 configuration via Fari 5.
func LoadPhase2WindowPolicyConfigWithLookup(lookupEnv func(string) string) Phase2WindowPolicyConfig {
	if lookupEnv == nil {
		return Phase2WindowPolicyConfig{Mode: Phase2WindowModeOff, MaxOwnedPaths: DefaultPhase2MaxOwnedPaths, MaxPkgs: DefaultPhase2MaxPkgs}
	}
	parseOptInt := func(k string) (has, ok bool, val int64) {
		raw := strings.TrimSpace(lookupEnv(k))
		if raw == "" {
			return false, true, 0
		}
		v, err := strconv.Atoi(raw)
		return true, err == nil, int64(v)
	}
	hPct, okPct, pct := parseOptInt(EnvPhase2WindowCanaryPct)
	hPaths, okPaths, maxPaths := parseOptInt(EnvPhase2MaxOwnedPathsForRelief)
	hPkgs, okPkgs, maxPkgs := parseOptInt(EnvPhase2MaxPkgsForRelief)
	res, err := TryAppNormalizePhase2Config(clampStr(strings.ToLower(strings.TrimSpace(lookupEnv(EnvPhase2WindowPolicyMode))), 32), hPct, okPct, pct, hPaths, okPaths, maxPaths, hPkgs, okPkgs, maxPkgs)
	if err != nil {
		return Phase2WindowPolicyConfig{Mode: Phase2WindowModeOff, MaxOwnedPaths: DefaultPhase2MaxOwnedPaths, MaxPkgs: DefaultPhase2MaxPkgs}
	}
	expID := strings.TrimSpace(lookupEnv(EnvPhase2WindowExperimentID))
	if expID == "" {
		expID = res.F4
	}
	return Phase2WindowPolicyConfig{Mode: res.F0, ExperimentID: expID, CanaryPct: int(res.F1), MaxOwnedPaths: int(res.F2), MaxPkgs: int(res.F3)}
}

// AssignPhase2WindowArm deterministically assigns rootSwarmID:taskName via Fari 5.
func AssignPhase2WindowArm(expID, rootSwarmID, taskName string, canaryPct int) Phase2WindowArmAssignment {
	exp, swarm, task := strings.TrimSpace(expID), strings.TrimSpace(rootSwarmID), strings.TrimSpace(taskName)
	stickyKey := swarm
	if task != "" {
		stickyKey = swarm + ":" + task
	}
	sum := sha256.Sum256([]byte(exp + "|" + stickyKey))
	bucket := binary.BigEndian.Uint64(sum[:8]) % 100
	dec, err := TryAppAssignPhase2ArmDecision(int64(canaryPct), bucket, stickyKey != "", task != "")
	if err != nil {
		return Phase2WindowArmAssignment{ExperimentID: exp, Arm: Phase2WindowArmControl, StickyKey: stickyKey, Bucket: bucket, EffectivePct: 0, Provisional: task == ""}
	}
	return Phase2WindowArmAssignment{ExperimentID: exp, Arm: dec.F0, StickyKey: stickyKey, Bucket: bucket, EffectivePct: int(dec.F1), Provisional: dec.F2}
}

// AssignArm computes the sticky arm for this config via placew5, forcing 0% treatment in off/shadow modes.
func (c Phase2WindowPolicyConfig) AssignArm(rootSwarmID, taskName string) Phase2WindowArmAssignment {
	pct := 0
	if modeLow := strings.ToLower(strings.TrimSpace(c.Mode)); len(modeLow) <= 32 && utf8.ValidString(modeLow) {
		if effPct, err := placew5.TryW5AssignArmEffectivePct(modeLow, int64(c.CanaryPct)); err == nil {
			pct = int(effPct)
		}
	}
	return AssignPhase2WindowArm(c.ExperimentID, rootSwarmID, taskName, pct)
}

// EvaluateE1FlashNextRelief evaluates the pure Phase 2 E1 Flash Next surplus relief gate via Fari 5 / placew5.
func EvaluateE1FlashNextRelief(in E1ReliefInput) E1ReliefDecision {
	deny := func(reason string, shadow ShadowWindowDecision) E1ReliefDecision {
		return E1ReliefDecision{
			Shadow: shadow,
			Reason: reason,
		}
	}

	now := in.Now
	if now.IsZero() {
		now = in.Shadow.Now
	}
	proNearReset, nrErr := placew5.TryW5E1IsProNearReset(!in.ProNextResetAt.IsZero(), !now.IsZero(), int64(in.ProNextResetAt.Sub(now)))
	if nrErr != nil {
		proNearReset = !in.ProNextResetAt.IsZero() && !now.IsZero() &&
			in.ProNextResetAt.Sub(now) > 0 && in.ProNextResetAt.Sub(now) <= DefaultExpiringPrimaryProtectHours*time.Hour
	}

	preReason, preErr := TryAppEvaluateE1PreGate(F5E1GateInput{
		ModeLow:               clampStr(strings.ToLower(strings.TrimSpace(in.Config.Mode)), 32),
		ArmLow:                clampStr(strings.ToLower(strings.TrimSpace(in.Arm)), 32),
		DeclaredCostTierLow:   clampStr(strings.ToLower(strings.TrimSpace(in.DeclaredCostTier)), 32),
		Generation:            int64(in.Generation),
		Rework:                in.Rework,
		HardPinned:            in.HardPinned,
		StrictFamilyBlocked:   in.StrictFamilyBlocked,
		NoWidthDowngrade:      in.NoWidthDowngrade,
		GraphDifficultyPrior:  int64(in.GraphDifficultyPrior),
		TechSignalMatches:     int64(in.TechSignalMatches),
		OnCriticalCutVertex:   in.OnCriticalCutVertex,
		OwnedPathCount:        int64(in.OwnedPathCount),
		MaxOwnedPaths:         int64(in.Config.MaxOwnedPaths),
		DistinctPkgCount:      int64(in.DistinctPkgCount),
		MaxPkgs:               int64(in.Config.MaxPkgs),
		StartV2ProfileLow:     clampStr(strings.ToLower(strings.TrimSpace(in.StartV2Profile)), 64),
		ProNextDegraded:       in.ProNextDegraded,
		ProNearReset:          proNearReset,
		FlashNextDegraded:     in.FlashNextDegraded,
		FlashNextQuotaKnown:   in.FlashNextQuotaKnown,
		FlashNextQuotaPct:     finiteFloat(in.FlashNextQuotaPct),
		FlashNextHardFloorPct: finiteFloat(in.FlashNextHardFloorPct),
	})
	if preErr != nil {
		return deny("fari_eval_error", ShadowWindowDecision{})
	}
	if preReason != "ok" {
		return deny(preReason, ShadowWindowDecision{})
	}

	shadowIn := in.Shadow
	if !now.IsZero() {
		shadowIn.Now = now
	}
	shadowDec := EvaluateShadowWindowPolicy(shadowIn)
	targetModel := strings.TrimSpace(in.FlashNextModel)
	if targetModel == "" {
		targetModel = "flash-next"
	}
	targetBucket := strings.TrimSpace(in.FlashNextBucket)
	forecast, okForecast := shadowIn.ForecastByBucket[shadowDec.RecommendedBucket]
	post, postErr := placew5.TryW5E1PostDecision(
		shadowDec.Differs, clampStr(shadowDec.GuardRuling, 32), clampStr(strings.TrimSpace(shadowDec.Reason), 128),
		strings.EqualFold(strings.TrimSpace(shadowDec.RecommendedModel), targetModel),
		targetBucket == "" || strings.EqualFold(strings.TrimSpace(shadowDec.RecommendedBucket), targetBucket),
		finiteFloat(shadowDec.StrandedUnits), okForecast, finiteFloat(shadowDec.SpendableUnits), finiteFloat(forecast.NaturalCallsHigh),
	)
	if postErr != nil {
		return deny("fari_eval_error", shadowDec)
	}
	if !post.Ok {
		return deny(post.Reason, shadowDec)
	}
	return E1ReliefDecision{
		Shadow: shadowDec, RecommendedModel: shadowDec.RecommendedModel, RecommendedBucket: shadowDec.RecommendedBucket,
		Reason: post.Reason, RankFloorReason: post.Reason, Granted: true, RetainFastStandard: true, Phase2E1FlashSurplusGrant: true,
	}
}
