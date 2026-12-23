package placement

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
)

const (
	// DefaultHardQuotaFloorPct is retained for backwards compatibility as the
	// 3P/Anthropic hard quota freeze floor.
	DefaultHardQuotaFloorPct           = 2.0
	Default3PHardQuotaFloorPct         = 2.0
	DefaultNon3PHardQuotaFloorPct      = 0.0
	Env3PHardFloorPct                  = "NECTERE_3P_HARD_FLOOR_PCT"
	EnvGeminiHardFloorPct              = "NECTERE_GEMINI_HARD_FLOOR_PCT"
	EnvNon3PHardFloorPct               = "NECTERE_NON3P_HARD_FLOOR_PCT"
	DefaultNextLeadMarginPct           = 2.0
	DefaultNextToSecondaryPenalty      = 0.40
	DefaultSecondaryToNextBonus        = 0.40
	DefaultProToFlashNextPenalty       = 0.55
	DefaultFlashNextToProPenalty       = 0.35
	DefaultSecondaryScoreFloorPct      = 0.0
	DefaultUrgencyCap                  = 6.5
	DefaultUrgencyHorizonHours         = 20.0
	DefaultExpiringUrgencyHours        = 6.0
	DefaultExpiringFloorReleaseHours   = 1.0
	DefaultExpiringPrimaryProtectHours = 3.0

	MinSwitchCooldown             = 90 * time.Second
	MaxHorizontalSwitchesPerLease = 2
	SameFamilyHysteresisDelta     = 0.20
	CrossFamilyHysteresisDelta    = 0.35
	MidLeaseCacheAffinityBonus    = 0.25
)

// Is3PQuotaFamily reports whether family uses 3P (Anthropic/OpenAI) quota floors,
// evaluated from policy_anneal_family.fari (RoutingIs3pFamily).
func Is3PQuotaFamily(family string) bool {
	res, err := RoutingIs3pFamily(RoutingIs3pFamilyInput{Family: faritext.Keyword(family)})
	return err == nil && res.Ruling == "grant" && res.Value
}

// FamilyQuotaPool maps family to its canonical routing pool ("google", "3p", "xai", or ""),
// evaluated from policy_anneal_family.fari (RoutingFamilyPool).
func FamilyQuotaPool(family string) string {
	res, err := RoutingFamilyPool(RoutingFamilyPoolInput{Family: faritext.Keyword(family)})
	if err != nil || res.Ruling != "grant" {
		return ""
	}
	return res.Value
}

func parseClampedPct(raw string, defaultPct float64) float64 {
	s := strings.TrimSpace(raw)
	if s == "" {
		return defaultPct
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return defaultPct
	}
	return max(0.0, min(100.0, v))
}

// HardQuotaFloorPctForFamily returns the default hard quota freeze floor for
// family: 2.0% for 3P/Anthropic and 0.0% for Gemini/non-3P. Callers with
// environment access should use HardQuotaFloorPctForFamilyWithLookup.
func HardQuotaFloorPctForFamily(family string) float64 {
	if Is3PQuotaFamily(family) {
		return Default3PHardQuotaFloorPct
	}
	return DefaultNon3PHardQuotaFloorPct
}

// HardQuotaFloorPctForFamilyWithLookup returns the hard quota freeze floor for
// family, honoring NECTERE_3P_HARD_FLOOR_PCT for 3P/Anthropic and
// NECTERE_GEMINI_HARD_FLOOR_PCT (or NECTERE_NON3P_HARD_FLOOR_PCT) for non-3P.
func HardQuotaFloorPctForFamilyWithLookup(family string, lookupEnv func(string) string) float64 {
	def := HardQuotaFloorPctForFamily(family)
	if lookupEnv == nil {
		return def
	}
	if Is3PQuotaFamily(family) {
		return parseClampedPct(lookupEnv(Env3PHardFloorPct), def)
	}
	if raw := strings.TrimSpace(lookupEnv(EnvGeminiHardFloorPct)); raw != "" {
		return parseClampedPct(raw, def)
	}
	if raw := strings.TrimSpace(lookupEnv(EnvNon3PHardFloorPct)); raw != "" {
		return parseClampedPct(raw, def)
	}
	return def
}

// ClampUrgencyHorizonHours clamps the time remaining until resetAt via Fari 5.
func ClampUrgencyHorizonHours(resetAt, now time.Time) float64 {
	return AppClampUrgencyHorizonHours(!resetAt.IsZero(), finiteFloat(resetAt.Sub(now).Hours()))
}

// ResolveWindowHours parses a quota window duration string (such as "20h" or
// "24h") into positive hours, falling back to DefaultUrgencyHorizonHours when
// empty, invalid, or non-positive.
func ResolveWindowHours(window string) float64 {
	s := strings.TrimSpace(strings.ToLower(window))
	if s == "" {
		return DefaultUrgencyHorizonHours
	}
	if strings.HasSuffix(s, "d") {
		if days, err := strconv.ParseFloat(strings.TrimSuffix(s, "d"), 64); err == nil && !math.IsNaN(days) && !math.IsInf(days, 0) && days > 0 {
			return days * 24.0
		}
		return DefaultUrgencyHorizonHours
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return DefaultUrgencyHorizonHours
	}
	h := d.Hours()
	if math.IsNaN(h) || math.IsInf(h, 0) || h <= 0 {
		return DefaultUrgencyHorizonHours
	}
	return h
}

// EffectiveExpiringFloorPct linearly tapers baseFloorPct down to hardFloorPct via Fari 5.
func EffectiveExpiringFloorPct(baseFloorPct, hardFloorPct float64, resetAt, now time.Time) float64 {
	return AppEffectiveExpiringFloorPct(finiteFloat(baseFloorPct), finiteFloat(hardFloorPct), !resetAt.IsZero(), finiteFloat(resetAt.Sub(now).Hours()))
}

// TargetPaceRemainingPct computes the soft pace-envelope remaining quota floor via Fari 5.
func TargetPaceRemainingPct(floorPct, hoursLeft, windowHours, slackPct float64) float64 {
	return AppTargetPaceRemainingPct(finiteFloat(floorPct), finiteFloat(hoursLeft), finiteFloat(windowHours), finiteFloat(slackPct))
}

// CascadeScoreInput holds detached bucket, role, context, and congestion facts
// for pure Headroom x TTR cascade scoring.
// Pointer-containing fields precede scalar fields for GC efficiency.
type CascadeScoreInput struct {
	ResetAt            time.Time
	Now                time.Time
	QuotaPct           float64
	LeadMarginPct      float64
	CongestionPenalty  float64
	PrimCallsRem       float64
	CandCallsRem       float64
	PrimQuotaPct       float64
	HardFloorPct       float64
	RungIdx            int
	WorkerWidth        int
	EstCtxTokens       int
	HasBucket          bool
	IsWTU              bool
	QuotaKnown         bool
	PrimIsNext         bool
	CandIsNext         bool
	CandIsSecondary    bool
	PrimIsProNext      bool
	PrimIsFlashNext    bool
	CandIsProNext      bool
	CandIsFlashNext    bool
	CallBalanceEnabled bool
	HardFloorSet       bool
}

// ScoreCascadeCandidate computes the Headroom x TTR score for a cascade candidate.
func ScoreCascadeCandidate(in CascadeScoreInput) float64 {
	burnUrgency := 0.0
	if in.HasBucket {
		pct := 100.0
		if in.QuotaKnown {
			pct = in.QuotaPct
		}
		effPct := pct
		if in.CandIsSecondary {
			effPct = max(0.0, pct-in.LeadMarginPct)
		}
		hours := ClampUrgencyHorizonHours(in.ResetAt, in.Now)
		pacePctPerHr := effPct / hours
		rampWidth := 3.0
		if !in.ResetAt.IsZero() && in.ResetAt.Sub(in.Now) <= DefaultExpiringPrimaryProtectHours*time.Hour {
			rampWidth = 1.0
		}
		effHardFloor := DefaultHardQuotaFloorPct
		if in.HardFloorSet {
			effHardFloor = max(0.0, min(100.0, in.HardFloorPct))
		}
		reserveRamp := max(0.0, min(1.0, (pct-effHardFloor)/rampWidth))
		burnUrgency = min(DefaultUrgencyCap, math.Log1p(pacePctPerHr*4.0)) * reserveRamp
	}
	penalties := AppCascadePenalties(
		int64(in.RungIdx), in.IsWTU, int64(in.WorkerWidth), int64(in.EstCtxTokens),
		finiteFloat(in.QuotaPct), finiteFloat(in.PrimQuotaPct), finiteFloat(in.PrimCallsRem), finiteFloat(in.CandCallsRem),
		in.PrimIsNext, in.CandIsNext, in.PrimIsProNext, in.PrimIsFlashNext,
		in.CandIsProNext, in.CandIsFlashNext, in.CallBalanceEnabled,
	)
	return burnUrgency - penalties - in.CongestionPenalty
}

// Step7GuardInput holds detached facts for the Step-7 Headroom x TTR promotion guards.
type Step7GuardInput struct {
	PrimResetAt               time.Time
	CandResetAt               time.Time
	Now                       time.Time
	PrimQuotaPct              float64
	CandQuotaPct              float64
	LeadMarginPct             float64
	SoftFloorPct              float64
	PrimRank                  int
	CandRank                  int
	PrimIsNext                bool
	PrimIsProNext             bool
	PrimDegraded              bool
	PrimQuotaKnown            bool
	CandIsSecondary           bool
	CandIsFlashNext           bool
	CandQuotaKnown            bool
	NoWidthDowngrade          bool
	Phase2E1FlashSurplusGrant bool
}

// AllowStep7Candidate evaluates the three Step-7 promotion guards via Fari 5.
func AllowStep7Candidate(in Step7GuardInput) bool {
	proNearReset := !in.PrimResetAt.IsZero() && !in.Now.IsZero() &&
		in.PrimResetAt.Sub(in.Now) > 0 &&
		in.PrimResetAt.Sub(in.Now) <= DefaultExpiringPrimaryProtectHours*time.Hour
	return AppAllowStep7Candidate(F5Step7Input{
		PrimHours:        ClampUrgencyHorizonHours(in.PrimResetAt, in.Now),
		CandHours:        ClampUrgencyHorizonHours(in.CandResetAt, in.Now),
		CandHasReset:     !in.CandResetAt.IsZero(),
		ProNearReset:     proNearReset,
		PrimQuotaPct:     finiteFloat(in.PrimQuotaPct),
		CandQuotaPct:     finiteFloat(in.CandQuotaPct),
		LeadMarginPct:    finiteFloat(in.LeadMarginPct),
		SoftFloorPct:     finiteFloat(in.SoftFloorPct),
		PrimRank:         int64(in.PrimRank),
		CandRank:         int64(in.CandRank),
		PrimIsNext:       in.PrimIsNext,
		PrimIsProNext:    in.PrimIsProNext,
		PrimDegraded:     in.PrimDegraded,
		PrimQuotaKnown:   in.PrimQuotaKnown,
		CandIsSecondary:  in.CandIsSecondary,
		CandIsFlashNext:  in.CandIsFlashNext,
		CandQuotaKnown:   in.CandQuotaKnown,
		NoWidthDowngrade: in.NoWidthDowngrade,
		Phase2E1Grant:    in.Phase2E1FlashSurplusGrant,
	})
}

// OperatorStickinessBonus returns the candidate score bonus via Fari 5.
func OperatorStickinessBonus(operator string) float64 {
	return AppOperatorStickinessBonus(clampStr(operator, 64))
}

// StickinessInput holds detached facts for mid-lease stickiness evaluation.
type StickinessInput struct {
	Operator             string
	UsesVerifierReserve  bool
	CurAlias             string
	CurFamily            string
	CurDisabled          bool
	CurHasBucket         bool
	CurBucketID          string
	CurBucketFamily      string
	CurBucketFrozen      bool
	CurBucketDisabledAll bool
	CurRecent429s        int
	CurQuotaKnown        bool
	CurQuotaPct          float64
	CurHardUnavailable   bool
	HorizontalSwitches   int
	LastSwitchAt         time.Time
	Now                  time.Time
	CandFound            bool
	CandFamily           string
	CurBaseScore         float64
	CandBaseScore        float64
	HardFloorPct         float64
	HardFloorSet         bool
}

// EvaluateStickiness decides whether a warm lease should remain on its current model via Fari 5.
func EvaluateStickiness(in StickinessInput) (keep bool, note string) {
	cooldownSec := int64(90)
	if !in.LastSwitchAt.IsZero() {
		cooldownSec = int64(in.Now.Sub(in.LastSwitchAt) / time.Second)
	}
	res := AppEvaluateStickiness(
		clampStr(in.Operator, 64), in.UsesVerifierReserve, in.CurDisabled, in.CurHasBucket,
		Is3PQuotaFamily(in.CurBucketFamily), in.CurBucketFrozen, in.CurBucketDisabledAll,
		int64(in.CurRecent429s), in.CurQuotaKnown, finiteFloat(in.CurQuotaPct), in.CurHardUnavailable,
		int64(in.HorizontalSwitches), !in.LastSwitchAt.IsZero(), cooldownSec, in.CandFound,
		strings.EqualFold(in.CurFamily, in.CandFamily), finiteFloat(in.CurBaseScore), finiteFloat(in.CandBaseScore),
		finiteFloat(in.HardFloorPct), in.HardFloorSet,
	)
	if !res.F0 {
		return false, ""
	}
	switch res.F1 {
	case "3p_hard_floor":
		return true, fmt.Sprintf("warm lease kept on %s to finish active lease above hard %s%% floor", in.CurBucketID, strconv.FormatFloat(res.F2, 'f', -1, 64))
	case "max_switches":
		return true, fmt.Sprintf("mid-lease stickiness kept %s (horizontal switches %d >= max %d)", in.CurAlias, in.HorizontalSwitches, MaxHorizontalSwitchesPerLease)
	case "cooldown":
		return true, fmt.Sprintf("mid-lease stickiness kept %s (cooldown %ds < %ds)", in.CurAlias, int(in.Now.Sub(in.LastSwitchAt).Seconds()), int(MinSwitchCooldown.Seconds()))
	default:
		return true, fmt.Sprintf("mid-lease stickiness kept %s (score delta %.2f < %.2f threshold)", in.CurAlias, res.F3, res.F4)
	}
}
