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

// ClampUrgencyHorizonHours clamps the time remaining until resetAt into
// [0.25, DefaultUrgencyHorizonHours] hours (defaulting to DefaultUrgencyHorizonHours when unset).
func ClampUrgencyHorizonHours(resetAt, now time.Time) float64 {
	if resetAt.IsZero() {
		return DefaultUrgencyHorizonHours
	}
	return max(0.25, min(DefaultUrgencyHorizonHours, resetAt.Sub(now).Hours()))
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

// EffectiveExpiringFloorPct linearly tapers baseFloorPct down to hardFloorPct
// across [DefaultExpiringFloorReleaseHours, DefaultExpiringUrgencyHours] before
// resetAt so expiring quota is not stranded unused. Returns baseFloorPct
// unchanged when resetAt is unknown or outside the expiring window.
func EffectiveExpiringFloorPct(baseFloorPct, hardFloorPct float64, resetAt, now time.Time) float64 {
	hard := max(0.0, hardFloorPct)
	base := max(hard, baseFloorPct)
	if base <= hard || resetAt.IsZero() {
		return base
	}
	remHours := resetAt.Sub(now).Hours()
	if remHours >= DefaultExpiringUrgencyHours {
		return base
	}
	if remHours <= DefaultExpiringFloorReleaseHours {
		return hard
	}
	frac := (remHours - DefaultExpiringFloorReleaseHours) / (DefaultExpiringUrgencyHours - DefaultExpiringFloorReleaseHours)
	return hard + (base-hard)*frac
}

// TargetPaceRemainingPct computes the soft pace-envelope remaining quota floor
// (in [floorPct, 100]) for a bucket with hoursLeft remaining in a window of
// windowHours (defaulting to DefaultUrgencyHorizonHours when <= 0), minus
// slackPct (>= 0).
func TargetPaceRemainingPct(floorPct, hoursLeft, windowHours, slackPct float64) float64 {
	if math.IsNaN(floorPct) || math.IsInf(floorPct, 0) {
		floorPct = 0
	}
	floor := max(0.0, min(100.0, floorPct))
	if math.IsNaN(windowHours) || math.IsInf(windowHours, 0) || windowHours <= 0 {
		windowHours = DefaultUrgencyHorizonHours
	}
	if math.IsNaN(hoursLeft) || math.IsInf(hoursLeft, 0) {
		hoursLeft = 0
	}
	clampedHours := max(0.0, min(windowHours, hoursLeft))
	if math.IsNaN(slackPct) || math.IsInf(slackPct, 0) || slackPct < 0 {
		slackPct = 0
	}
	target := floor + (100.0-floor)*(clampedHours/windowHours) - slackPct
	return max(floor, target)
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
	tierFitPenalty := 0.0
	if in.RungIdx > 0 {
		nextToSecPen := DefaultNextToSecondaryPenalty
		proToFlashPen := DefaultProToFlashNextPenalty
		if in.CallBalanceEnabled && !in.IsWTU {
			if in.QuotaPct > 60.0 && in.PrimQuotaPct > 0 && in.PrimQuotaPct < 40.0 {
				nextToSecPen = 0.0
				proToFlashPen = 0.0
			} else if !math.IsNaN(in.CandCallsRem) && !math.IsInf(in.CandCallsRem, 0) &&
				!math.IsNaN(in.PrimCallsRem) && !math.IsInf(in.PrimCallsRem, 0) &&
				in.CandCallsRem > in.PrimCallsRem && in.PrimCallsRem > 0 {
				scale := in.PrimCallsRem / in.CandCallsRem
				nextToSecPen *= scale
				proToFlashPen *= scale
			}
		}
		switch {
		case in.PrimIsNext && !in.CandIsNext:
			tierFitPenalty = nextToSecPen + float64(in.RungIdx-1)*0.25
		case !in.PrimIsNext && in.CandIsNext:
			tierFitPenalty = -DefaultSecondaryToNextBonus + float64(in.RungIdx-1)*0.10
		case in.PrimIsProNext && in.CandIsFlashNext:
			tierFitPenalty = proToFlashPen
		case in.PrimIsFlashNext && in.CandIsProNext:
			tierFitPenalty = DefaultFlashNextToProPenalty
		default:
			tierFitPenalty = 0.40 + float64(in.RungIdx-1)*0.30
		}
	}
	wtuPenalty := 0.0
	if in.IsWTU {
		if in.WorkerWidth >= 6 {
			wtuPenalty += 0.60
		}
		if in.EstCtxTokens >= 64000 {
			wtuPenalty += 0.40 * min(1.5, float64(in.EstCtxTokens)/128000.0)
		}
		if in.RungIdx > 0 {
			wtuPenalty += 0.20
		}
	}
	return burnUrgency - tierFitPenalty - wtuPenalty - in.CongestionPenalty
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

// AllowStep7Candidate evaluates the three Step-7 promotion guards:
//  1. Secondary cannot steal off a healthy Next bucket unless ahead by > LeadMarginPct
//     or expiring soon with >= 1.5x burn pace above SoftFloorPct.
//  2. Healthy Pro Next is not downgraded onto Flash Next while Pro Next >= Flash Next %,
//     unless Phase2E1FlashSurplusGrant authorizes Flash Next surplus relief outside
//     Pro Next's near-reset protection window.
//  3. NoWidthDowngrade prevents demoting a healthy R3/R4 primary below R3.
func AllowStep7Candidate(in Step7GuardInput) bool {
	if in.PrimIsNext && in.CandIsSecondary && !in.PrimDegraded && in.CandQuotaKnown && in.CandQuotaPct <= in.PrimQuotaPct+in.LeadMarginPct {
		primHours := ClampUrgencyHorizonHours(in.PrimResetAt, in.Now)
		primPace := in.PrimQuotaPct / primHours
		candHours := ClampUrgencyHorizonHours(in.CandResetAt, in.Now)
		candPace := max(0.0, in.CandQuotaPct-in.LeadMarginPct) / candHours
		expiringBypass := !in.CandResetAt.IsZero() && candHours <= DefaultExpiringUrgencyHours &&
			in.CandQuotaPct > in.SoftFloorPct && candPace >= primPace*1.5
		if !expiringBypass {
			return false
		}
	}
	proNearReset := !in.PrimResetAt.IsZero() && !in.Now.IsZero() &&
		in.PrimResetAt.Sub(in.Now) > 0 &&
		in.PrimResetAt.Sub(in.Now) <= DefaultExpiringPrimaryProtectHours*time.Hour
	if in.PrimIsProNext && in.CandIsFlashNext && !in.PrimDegraded && in.CandQuotaKnown && in.CandQuotaPct <= in.PrimQuotaPct {
		if !in.Phase2E1FlashSurplusGrant || proNearReset {
			return false
		}
	}
	if in.NoWidthDowngrade && !in.PrimDegraded && (!in.PrimQuotaKnown || in.PrimQuotaPct > in.SoftFloorPct) {
		if in.PrimRank >= 3 && in.CandRank < 3 {
			return false
		}
	}
	return true
}

// OperatorStickinessBonus returns the candidate score bonus for specific cascade
// operators during mid-lease stickiness evaluation.
func OperatorStickinessBonus(operator string) float64 {
	switch operator {
	case "op_b", "orchestrator_offload":
		return 0.80
	case "wtu_soft_offload":
		return 2.50
	default:
		return 0.0
	}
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

// EvaluateStickiness decides whether a warm lease should remain on its current
// model instead of switching to the proposed cascade decision.
func EvaluateStickiness(in StickinessInput) (keep bool, note string) {
	if in.Operator == "3p_google_fallback" {
		effHardFloor := DefaultHardQuotaFloorPct
		if in.HardFloorSet {
			effHardFloor = max(0.0, min(100.0, in.HardFloorPct))
		}
		rateLimited429 := in.CurRecent429s >= 2 || (in.CurRecent429s >= 1 && in.CurQuotaKnown && in.CurQuotaPct <= 1.0)
		if !in.UsesVerifierReserve && !in.CurDisabled && in.CurHasBucket &&
			Is3PQuotaFamily(in.CurBucketFamily) && !in.CurBucketFrozen && !in.CurBucketDisabledAll && !rateLimited429 &&
			(!in.CurQuotaKnown || in.CurQuotaPct > effHardFloor) {
			return true, fmt.Sprintf("warm lease kept on %s to finish active lease above hard %s%% floor", in.CurBucketID, strconv.FormatFloat(effHardFloor, 'f', -1, 64))
		}
		return false, ""
	}
	if in.CurDisabled || in.CurHardUnavailable {
		return false, ""
	}
	if in.HorizontalSwitches >= MaxHorizontalSwitchesPerLease {
		return true, fmt.Sprintf("mid-lease stickiness kept %s (horizontal switches %d >= max %d)", in.CurAlias, in.HorizontalSwitches, MaxHorizontalSwitchesPerLease)
	}
	if !in.LastSwitchAt.IsZero() && in.Now.Sub(in.LastSwitchAt) < MinSwitchCooldown {
		return true, fmt.Sprintf("mid-lease stickiness kept %s (cooldown %ds < %ds)", in.CurAlias, int(in.Now.Sub(in.LastSwitchAt).Seconds()), int(MinSwitchCooldown.Seconds()))
	}
	if !in.CandFound {
		return false, ""
	}
	curScore := in.CurBaseScore + MidLeaseCacheAffinityBonus
	candScore := in.CandBaseScore + OperatorStickinessBonus(in.Operator)
	reqDelta := SameFamilyHysteresisDelta
	if !strings.EqualFold(in.CurFamily, in.CandFamily) {
		reqDelta = CrossFamilyHysteresisDelta
	}
	if candScore-curScore < reqDelta {
		return true, fmt.Sprintf("mid-lease stickiness kept %s (score delta %.2f < %.2f threshold)", in.CurAlias, candScore-curScore, reqDelta)
	}
	return false, ""
}
