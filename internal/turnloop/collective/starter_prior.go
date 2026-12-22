package collective

import (
	"crypto/ed25519"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// StarterAdvisorySnapshot captures the strictly read-only, fail-closed
// per-specialist Starter Memoria advisory posteriors evaluated for one turn.
// Starter priors never grant authority and never inflate LocalEvidenceCount.
type StarterAdvisorySnapshot struct {
	Duration        startermemoria.BlendResult
	EligibilityWake startermemoria.BlendResult
	TaperCache      startermemoria.BlendResult
	AbstainReason   startermemoria.AbstainReason
	AdvisoryMode    startermemoria.AdvisoryMode
	Configured      bool
	Active          bool
	Abstained       bool
}

// StarterLocalCountsFunc supplies strictly real local empirical observation
// counts for (snap, specialist, contextIdx). Forecasts and starter pseudo-counts
// MUST NEVER be fed back into this callback.
type StarterLocalCountsFunc func(snap contract.DecisionSnapshot, spec startermemoria.SpecialistID, contextIdx int) []float64

// TaperCacheContext16 maps snapshot quota/budget pressure and progress stall
// signals onto the 16-row startermemoria taper_cache context grid [0..15].
func TaperCacheContext16(snap contract.DecisionSnapshot, idxCtx indexContextSnapshot) int {
	quotaConfigured := snap.QuotaRev > 0 || snap.Quota.QuotaRev > 0 ||
		snap.Quota.BudgetRemainingPct > 0 || snap.Quota.QuotaRemainingPct > 0
	qBin := 0
	if quotaConfigured {
		minPct := min(snap.Quota.BudgetRemainingPct, snap.Quota.QuotaRemainingPct)
		switch {
		case minPct <= 10:
			qBin = 3
		case minPct <= 25:
			qBin = 2
		case minPct <= 50:
			qBin = 1
		default:
			qBin = 0
		}
	}
	pBin := 0
	switch {
	case idxCtx.turnsSinceProgress >= 2:
		pBin = 3
	case idxCtx.turnsSinceProgress == 1:
		pBin = 2
	case snap.Workforce.Active > 4:
		pBin = 1
	default:
		pBin = 0
	}
	return qBin*4 + pBin
}

// EligibilityWakeContext8 maps wake readiness, path/blocker friction, and prior
// zero-claim history onto the 8-row startermemoria eligibility_wake grid [0..7].
func EligibilityWakeContext8(snap contract.DecisionSnapshot, idxCtx indexContextSnapshot) int {
	ctx := 0
	if idxCtx.priorZeroClaimOnHead {
		ctx |= 4
	}
	if idxCtx.ownerConflictCount > 0 || len(snap.Frontier.BlockedTasks) > 0 {
		ctx |= 2
	}
	if snap.Workforce.Parked == 0 || len(snap.Frontier.ReadyTasks) > snap.Workforce.Parked {
		ctx |= 1
	}
	return ctx
}

// DurationContext9 maps write-scope breadth and dependency pressure onto the
// 9-row startermemoria duration grid [0..8] matching cogitamus/experience.
func DurationContext9(snap contract.DecisionSnapshot) int {
	scopeBin := 0
	switch {
	case len(snap.Frontier.ReadyTasks) <= 1 && len(snap.Frontier.ActiveLeases) <= 2:
		scopeBin = 0
	case len(snap.Frontier.ReadyTasks) <= 6:
		scopeBin = 1
	default:
		scopeBin = 2
	}
	depBin := 0
	switch {
	case len(snap.Frontier.BlockedTasks) == 0:
		depBin = 0
	case len(snap.Frontier.BlockedTasks) <= 2:
		depBin = 1
	default:
		depBin = 2
	}
	return scopeBin*3 + depBin
}

func cloneStarterBundle(b *startermemoria.StarterBundle) *startermemoria.StarterBundle {
	if b == nil {
		return nil
	}
	cp := *b
	return &cp
}

func cloneBlendConfig(cfg *startermemoria.BlendConfig) startermemoria.BlendConfig {
	if cfg == nil {
		return startermemoria.DefaultBlendConfig()
	}
	cp := *cfg
	cp.Trust.PinnedDigests = slices.Clone(cfg.Trust.PinnedDigests)
	if cfg.Trust.TrustedKeys != nil {
		cp.Trust.TrustedKeys = make(map[string]ed25519.PublicKey, len(cfg.Trust.TrustedKeys))
		for k, v := range cfg.Trust.TrustedKeys {
			cp.Trust.TrustedKeys[k] = slices.Clone(v)
		}
	}
	if cfg.Trust.TrustedPublicKeys != nil {
		cp.Trust.TrustedPublicKeys = make([]ed25519.PublicKey, len(cfg.Trust.TrustedPublicKeys))
		for i, pk := range cfg.Trust.TrustedPublicKeys {
			cp.Trust.TrustedPublicKeys[i] = slices.Clone(pk)
		}
	}
	return cp
}

func evaluateStarterTaperOnly(
	bundle *startermemoria.StarterBundle,
	env startermemoria.CompatEnv,
	cfg startermemoria.BlendConfig,
	localFn StarterLocalCountsFunc,
	snap contract.DecisionSnapshot,
	idxCtx indexContextSnapshot,
	nowUTC time.Time,
) StarterAdvisorySnapshot {
	taperCtx := TaperCacheContext16(snap, idxCtx)
	var taperLocal []float64
	if localFn != nil {
		taperLocal = localFn(snap, startermemoria.SpecialistTaperCache, taperCtx)
	}
	taperRes := startermemoria.BlendPosterior(bundle, startermemoria.SpecialistTaperCache, taperCtx, taperLocal, env, nowUTC.Unix(), cfg)
	out := StarterAdvisorySnapshot{
		TaperCache:   taperRes,
		AdvisoryMode: startermemoria.ModeAbstain,
		Configured:   true,
	}
	if !taperRes.Abstained && taperRes.UsedStarter && len(taperRes.Probabilities) >= startermemoria.TaperCacheClasses {
		out.Active = true
		out.AdvisoryMode = taperRes.AdvisoryMode
	} else {
		out.Abstained = true
		out.AbstainReason = firstAbstainReason(taperRes)
	}
	return out
}

func evaluateStarterWakeOnly(
	bundle *startermemoria.StarterBundle,
	env startermemoria.CompatEnv,
	cfg startermemoria.BlendConfig,
	localFn StarterLocalCountsFunc,
	snap contract.DecisionSnapshot,
	idxCtx indexContextSnapshot,
	nowUTC time.Time,
) startermemoria.BlendResult {
	wakeCtx := EligibilityWakeContext8(snap, idxCtx)
	var wakeLocal []float64
	if localFn != nil {
		wakeLocal = localFn(snap, startermemoria.SpecialistEligibilityWake, wakeCtx)
	}
	return startermemoria.BlendPosterior(bundle, startermemoria.SpecialistEligibilityWake, wakeCtx, wakeLocal, env, nowUTC.Unix(), cfg)
}

func evaluateStarterBundle(
	bundle *startermemoria.StarterBundle,
	env startermemoria.CompatEnv,
	cfg startermemoria.BlendConfig,
	localFn StarterLocalCountsFunc,
	snap contract.DecisionSnapshot,
	idxCtx indexContextSnapshot,
	nowUTC time.Time,
) StarterAdvisorySnapshot {
	nowUnix := nowUTC.Unix()

	taperCtx := TaperCacheContext16(snap, idxCtx)
	wakeCtx := EligibilityWakeContext8(snap, idxCtx)
	durCtx := DurationContext9(snap)

	var taperLocal, wakeLocal, durLocal []float64
	if localFn != nil {
		taperLocal = localFn(snap, startermemoria.SpecialistTaperCache, taperCtx)
		wakeLocal = localFn(snap, startermemoria.SpecialistEligibilityWake, wakeCtx)
		durLocal = localFn(snap, startermemoria.SpecialistDuration, durCtx)
	}

	taperRes := startermemoria.BlendPosterior(bundle, startermemoria.SpecialistTaperCache, taperCtx, taperLocal, env, nowUnix, cfg)
	wakeRes := startermemoria.BlendPosterior(bundle, startermemoria.SpecialistEligibilityWake, wakeCtx, wakeLocal, env, nowUnix, cfg)
	durRes := startermemoria.BlendPosterior(bundle, startermemoria.SpecialistDuration, durCtx, durLocal, env, nowUnix, cfg)

	out := StarterAdvisorySnapshot{
		Duration:        durRes,
		EligibilityWake: wakeRes,
		TaperCache:      taperRes,
		AdvisoryMode:    startermemoria.ModeAbstain,
		Configured:      true,
	}

	if !taperRes.Abstained && taperRes.UsedStarter && len(taperRes.Probabilities) >= startermemoria.TaperCacheClasses {
		out.Active = true
		out.AdvisoryMode = taperRes.AdvisoryMode
	} else {
		out.Abstained = true
		out.AbstainReason = firstAbstainReason(taperRes, wakeRes, durRes)
	}
	return out
}

func firstAbstainReason(results ...startermemoria.BlendResult) startermemoria.AbstainReason {
	for _, r := range results {
		if r.Abstained && r.AbstainReason != startermemoria.AbstainNone {
			return r.AbstainReason
		}
	}
	return startermemoria.AbstainDigestMismatch
}

func applyStarterFeatures(f *CollectiveFeatures, adv StarterAdvisorySnapshot) {
	if !adv.Configured {
		return
	}
	// LocalEvidenceCount is ALWAYS strictly separated from starter PriorWeight.
	f.StarterLocalEvidenceCount = adv.TaperCache.LocalEvidenceCount
	if adv.Active && !adv.TaperCache.Abstained && adv.TaperCache.UsedStarter && len(adv.TaperCache.Probabilities) >= startermemoria.TaperCacheClasses {
		f.StarterPriorActive = true
		f.StarterPriorMode = string(adv.TaperCache.AdvisoryMode)
		f.StarterTaperProb = adv.TaperCache.Probabilities[0]
		f.StarterPriorWeight = adv.TaperCache.EffectivePriorWeight
	}
	if !adv.EligibilityWake.Abstained && adv.EligibilityWake.UsedStarter && len(adv.EligibilityWake.Probabilities) >= startermemoria.EligibilityWakeClasses {
		f.StarterWakeSuccessProb = adv.EligibilityWake.Probabilities[1]
	}
	if !adv.Duration.Abstained && adv.Duration.UsedStarter && len(adv.Duration.Probabilities) >= startermemoria.DurationClasses {
		f.StarterLongDurationProb = adv.Duration.Probabilities[2]
	}
}
