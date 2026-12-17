package placement

import (
	"fmt"
	"math"
	"strings"
	"time"
)

const (
	DefaultHardQuotaFloorPct           = 2.0
	DefaultNextLeadMarginPct           = 2.0
	DefaultNextToSecondaryPenalty      = 0.40
	DefaultSecondaryToNextBonus        = 0.40
	DefaultProToFlashNextPenalty       = 0.55
	DefaultFlashNextToProPenalty       = 0.35
	DefaultSecondaryScoreFloorPct      = 2.0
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

// ClampUrgencyHorizonHours clamps the time remaining until resetAt into
// [0.25, DefaultUrgencyHorizonHours] hours (defaulting to DefaultUrgencyHorizonHours when unset).
func ClampUrgencyHorizonHours(resetAt, now time.Time) float64 {
	if resetAt.IsZero() {
		return DefaultUrgencyHorizonHours
	}
	return max(0.25, min(DefaultUrgencyHorizonHours, resetAt.Sub(now).Hours()))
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

// CascadeScoreInput holds detached bucket, role, context, and congestion facts
// for pure Headroom x TTR cascade scoring.
type CascadeScoreInput struct {
	HasBucket         bool
	IsWTU             bool
	QuotaKnown        bool
	QuotaPct          float64
	ResetAt           time.Time
	Now               time.Time
	LeadMarginPct     float64
	RungIdx           int
	PrimIsNext        bool
	CandIsNext        bool
	CandIsSecondary   bool
	PrimIsProNext     bool
	PrimIsFlashNext   bool
	CandIsProNext     bool
	CandIsFlashNext   bool
	WorkerWidth       int
	EstCtxTokens      int
	CongestionPenalty float64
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
		reserveRamp := max(0.0, min(1.0, (pct-DefaultHardQuotaFloorPct)/rampWidth))
		burnUrgency = min(DefaultUrgencyCap, math.Log1p(pacePctPerHr*4.0)) * reserveRamp
	}
	tierFitPenalty := 0.0
	if in.RungIdx > 0 {
		switch {
		case in.PrimIsNext && !in.CandIsNext:
			tierFitPenalty = DefaultNextToSecondaryPenalty + float64(in.RungIdx-1)*0.25
		case !in.PrimIsNext && in.CandIsNext:
			tierFitPenalty = -DefaultSecondaryToNextBonus + float64(in.RungIdx-1)*0.10
		case in.PrimIsProNext && in.CandIsFlashNext:
			tierFitPenalty = DefaultProToFlashNextPenalty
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
	PrimIsNext       bool
	PrimIsProNext    bool
	PrimDegraded     bool
	PrimQuotaKnown   bool
	PrimQuotaPct     float64
	PrimResetAt      time.Time
	PrimRank         int
	CandIsSecondary  bool
	CandIsFlashNext  bool
	CandQuotaKnown   bool
	CandQuotaPct     float64
	CandResetAt      time.Time
	CandRank         int
	LeadMarginPct    float64
	SoftFloorPct     float64
	NoWidthDowngrade bool
	Now              time.Time
}

// AllowStep7Candidate evaluates the three Step-7 promotion guards:
//  1. Secondary cannot steal off a healthy Next bucket unless ahead by > LeadMarginPct
//     or expiring soon with >= 1.5x burn pace above SoftFloorPct.
//  2. Healthy Pro Next is not downgraded onto Flash Next while Pro Next >= Flash Next %.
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
	if in.PrimIsProNext && in.CandIsFlashNext && !in.PrimDegraded && in.CandQuotaKnown && in.CandQuotaPct <= in.PrimQuotaPct {
		return false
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
}

// EvaluateStickiness decides whether a warm lease should remain on its current
// model instead of switching to the proposed cascade decision.
func EvaluateStickiness(in StickinessInput) (keep bool, note string) {
	if in.Operator == "3p_google_fallback" {
		if !in.UsesVerifierReserve && !in.CurDisabled && in.CurHasBucket &&
			strings.EqualFold(in.CurBucketFamily, "anthropic") && !in.CurBucketFrozen && !in.CurBucketDisabledAll && in.CurRecent429s < 2 &&
			(!in.CurQuotaKnown || in.CurQuotaPct > DefaultHardQuotaFloorPct) {
			return true, fmt.Sprintf("warm lease kept on %s to finish active lease above hard 2%% floor", in.CurBucketID)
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
