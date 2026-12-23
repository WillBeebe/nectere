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

// TaperCacheContext16 maps snapshot quota/budget pressure and progress stall via Fari 5.
func TaperCacheContext16(snap contract.DecisionSnapshot, idxCtx indexContextSnapshot) int {
	quotaCfg := snap.QuotaRev > 0 || snap.Quota.QuotaRev > 0 || snap.Quota.BudgetRemainingPct > 0 || snap.Quota.QuotaRemainingPct > 0
	return int(AppTaperCacheContext16(quotaCfg, int64(snap.Quota.BudgetRemainingPct), int64(snap.Quota.QuotaRemainingPct), int64(idxCtx.turnsSinceProgress), int64(snap.Workforce.Active)))
}

// EligibilityWakeContext8 maps wake readiness and friction via Fari 5.
func EligibilityWakeContext8(snap contract.DecisionSnapshot, idxCtx indexContextSnapshot) int {
	return int(AppEligibilityWakeContext8(idxCtx.priorZeroClaimOnHead, int64(idxCtx.ownerConflictCount), int64(len(snap.Frontier.BlockedTasks)), int64(snap.Workforce.Parked), int64(len(snap.Frontier.ReadyTasks))))
}

// DurationContext9 maps write-scope breadth and dependency pressure via Fari 5.
func DurationContext9(snap contract.DecisionSnapshot) int {
	return int(AppDurationContext9(int64(len(snap.Frontier.ReadyTasks)), int64(len(snap.Frontier.ActiveLeases)), int64(len(snap.Frontier.BlockedTasks))))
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
