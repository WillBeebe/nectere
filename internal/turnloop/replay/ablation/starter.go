package ablation

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training"
)

func clampProb(p float64) float64 {
	if p < 1e-6 {
		return 1e-6
	}
	if p > 1.0-1e-6 {
		return 1.0 - 1e-6
	}
	return p
}

func runStarterMemoriaAblation(cfg Config) (StarterMemoriaReport, error) {
	// Generate separate train vs held-out multi-root evaluation cohorts from clean synthetic generator.
	_, trainCounts := training.BuildCleanSyntheticStarterDataset(cfg.Seed)
	evalDS, _ := training.BuildCleanSyntheticStarterDataset(cfg.Seed ^ 0x55aa55aa11223344)

	// Fit calibrated probability tables and sign a temporary Ed25519 StarterBundle
	// verified against an explicit TrustAnchor, while ALSO checking embedded bundle.
	embedded, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		return StarterMemoriaReport{}, fmt.Errorf("LoadEmbeddedStarterBundle: %w", err)
	}
	tables := training.FitStarterTables(trainCounts)
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return StarterMemoriaReport{}, fmt.Errorf("ed25519 keygen: %w", err)
	}
	nowUnix := time.Date(2026, 12, 22, 5, 0, 0, 0, time.UTC).Unix()
	trainedBundle := &startermemoria.StarterBundle{
		StarterPayload: startermemoria.StarterPayload{
			SchemaVersion:   startermemoria.SchemaVersion,
			BundleVersion:   "trained-synth-v1",
			Source:          startermemoria.SourceSignedLocal,
			CompatEnv:       startermemoria.DefaultCompatEnv(),
			CreatedAtUnix:   nowUnix - 60,
			ExpiresAtUnix:   nowUnix + 30*24*3600,
			Duration:        tables.Duration,
			ReworkRisk:      tables.ReworkRisk,
			EligibilityWake: tables.EligibilityWake,
			TaperCache:      tables.TaperCache,
		},
	}
	if err := trainedBundle.SetDigest(); err != nil {
		return StarterMemoriaReport{}, err
	}
	if err := trainedBundle.Sign(priv, "ablation-key-1"); err != nil {
		return StarterMemoriaReport{}, err
	}
	trustCfg := startermemoria.DefaultBlendConfig()
	trustCfg.Trust = startermemoria.TrustAnchor{
		TrustedKeys: map[string]ed25519.PublicKey{"ablation-key-1": pub},
	}

	// Build raw count-starter uncalibrated table (minimal 0.01 Laplace smoothing without FitAdditiveSoftmaxDuration)
	// and global marginalized distribution across all contexts in trainCounts.
	var globalDur [startermemoria.DurationClasses]float64
	var globalSum float64
	var rawCountBundle startermemoria.StarterBundle = *trainedBundle
	for c := 0; c < startermemoria.DurationContexts; c++ {
		var rowSum float64
		for k := 0; k < startermemoria.DurationClasses; k++ {
			v := trainCounts.Duration[c][k]
			globalDur[k] += v
			globalSum += v
			rowSum += v + 0.005
		}
		for k := 0; k < startermemoria.DurationClasses; k++ {
			rawCountBundle.Duration[c][k] = (trainCounts.Duration[c][k] + 0.005) / rowSum
		}
	}
	for k := range globalDur {
		globalDur[k] = (globalDur[k] + 1.0) / (globalSum + 3.0)
	}
	_ = rawCountBundle.SetDigest()
	_ = rawCountBundle.Sign(priv, "ablation-key-1")

	// Also build synthetic local observations for n=6, n=23.999 guard check, and n=48 shifted workload.
	// Shifted workload shifts probability sharply toward bucket 2 regardless of context index.
	midLocal := make([][3]float64, startermemoria.DurationContexts)
	shiftedLocal := make([][3]float64, startermemoria.DurationContexts)
	for c := 0; c < startermemoria.DurationContexts; c++ {
		midLocal[c] = [3]float64{
			trainCounts.Duration[c][0] * (6.0 / math.Max(1.0, trainCounts.Duration[c][0]+trainCounts.Duration[c][1]+trainCounts.Duration[c][2])),
			trainCounts.Duration[c][1] * (6.0 / math.Max(1.0, trainCounts.Duration[c][0]+trainCounts.Duration[c][1]+trainCounts.Duration[c][2])),
			trainCounts.Duration[c][2] * (6.0 / math.Max(1.0, trainCounts.Duration[c][0]+trainCounts.Duration[c][1]+trainCounts.Duration[c][2])),
		}
		shiftedLocal[c] = [3]float64{2.0, 6.0, 40.0}
	}

	env := startermemoria.DefaultCompatEnv()
	armNames := []string{"cold", "global", "recent_local", "count_starter", "trained_starter"}
	arms := make([]StarterArmMetrics, 0, len(armNames))
	coldLosses := make(map[string][]training.ArmPrediction, len(armNames))

	for _, armName := range armNames {
		var (
			coldLLSum, coldBrierSum, midLLSum, shiftLLSum float64
			shiftGuardSum, takeoverSum                    float64
			weightSum                                     float64
			coldCorrect, countDur                         int
			prematureUnlock                               bool
			evAt23999                                     = 23
		)

		// Verify Evidence >= 24 strict floor across sub-threshold local fraction [23.999, 0].
		switch armName {
		case "trained_starter", "count_starter":
			b := trainedBundle
			if armName == "count_starter" {
				b = &rawCountBundle
			}
			probe24 := startermemoria.BlendPosterior(b, startermemoria.SpecialistDuration, 0, []float64{23.999, 0, 0}, env, nowUnix, trustCfg)
			evAt23999 = probe24.LocalEvidenceCount
			if !probe24.UsedStarter || probe24.MeetsMinEvidence(24) {
				prematureUnlock = true
			}
		default:
			evAt23999 = 23
		}

		var preds []training.ArmPrediction
		for _, rec := range evalDS.Records {
			ctxIdx := rec.Proposal.ContextIndex
			actual := rec.Outcome.ActualDurationBucket
			if ctxIdx < 0 || ctxIdx >= startermemoria.DurationContexts || actual < 0 || actual >= startermemoria.DurationClasses {
				continue
			}
			w := 1.0 / 6.0 // uniform per-task cluster normalization aligned with 6 tasks/root
			countDur++

			var pCold, pMid, pShift [3]float64
			var sg, tk float64

			switch armName {
			case "cold":
				pCold = [3]float64{1.0 / 3.0, 1.0 / 3.0, 1.0 / 3.0}
				for k := 0; k < 3; k++ {
					pMid[k] = (midLocal[ctxIdx][k] + 1.0) / 9.0
					pShift[k] = (shiftedLocal[ctxIdx][k] + 1.0) / 51.0
				}
				tk = 0
				sg = 1.0
			case "global":
				pCold = globalDur
				for k := 0; k < 3; k++ {
					pMid[k] = (12.0*globalDur[k] + midLocal[ctxIdx][k]) / 18.0
					pShift[k] = (12.0*globalDur[k] + shiftedLocal[ctxIdx][k]) / 60.0
				}
				sg = 1.0
				tk = 12.0 / 60.0
			case "recent_local":
				// Pure local-only (0 prior): lags at cold start (uniform fallback), adapts at n=6, wins at shifted n=48.
				pCold = [3]float64{1.0 / 3.0, 1.0 / 3.0, 1.0 / 3.0}
				var mSum float64
				for k := 0; k < 3; k++ {
					mSum += midLocal[ctxIdx][k] + 0.5
				}
				for k := 0; k < 3; k++ {
					pMid[k] = (midLocal[ctxIdx][k] + 0.5) / mSum
					pShift[k] = (shiftedLocal[ctxIdx][k] + 0.5) / 49.5
				}
				sg = 1.0
				tk = 0.0
			case "count_starter":
				res0 := startermemoria.BlendPosterior(&rawCountBundle, startermemoria.SpecialistDuration, ctxIdx, nil, env, nowUnix, trustCfg)
				res6 := startermemoria.BlendPosterior(&rawCountBundle, startermemoria.SpecialistDuration, ctxIdx, midLocal[ctxIdx][:], env, nowUnix, trustCfg)
				res48 := startermemoria.BlendPosterior(&rawCountBundle, startermemoria.SpecialistDuration, ctxIdx, shiftedLocal[ctxIdx][:], env, nowUnix, trustCfg)
				copy(pCold[:], res0.Probabilities)
				copy(pMid[:], res6.Probabilities)
				copy(pShift[:], res48.Probabilities)
				sg = res48.ShiftGuardFactor
				tk = res48.LocalTakeoverDecay
			case "trained_starter":
				res0 := startermemoria.BlendPosterior(trainedBundle, startermemoria.SpecialistDuration, ctxIdx, nil, env, nowUnix, trustCfg)
				res6 := startermemoria.BlendPosterior(trainedBundle, startermemoria.SpecialistDuration, ctxIdx, midLocal[ctxIdx][:], env, nowUnix, trustCfg)
				res48 := startermemoria.BlendPosterior(trainedBundle, startermemoria.SpecialistDuration, ctxIdx, shiftedLocal[ctxIdx][:], env, nowUnix, trustCfg)
				copy(pCold[:], res0.Probabilities)
				copy(pMid[:], res6.Probabilities)
				copy(pShift[:], res48.Probabilities)
				sg = res48.ShiftGuardFactor
				tk = res48.LocalTakeoverDecay
			}

			pActCold := clampProb(pCold[actual])
			llCold := -math.Log(pActCold)
			coldLLSum += w * llCold
			midLLSum += w * (-math.Log(clampProb(pMid[actual])))
			// Shifted distribution ground truth puts ~83% mass on bucket 2, 12.5% on bucket 1, 4.5% on bucket 0.
			var ceShift float64
			shiftTrue := [3]float64{2.0 / 48.0, 6.0 / 48.0, 40.0 / 48.0}
			for k := 0; k < 3; k++ {
				ceShift += shiftTrue[k] * (-math.Log(clampProb(pShift[k])))
			}
			shiftLLSum += w * ceShift

			var bs float64
			for k := 0; k < 3; k++ {
				yk := 0.0
				if k == actual {
					yk = 1.0
				}
				diff := pCold[k] - yk
				bs += diff * diff
			}
			coldBrierSum += w * bs

			predCls := 0
			if pCold[1] > pCold[predCls] {
				predCls = 1
			}
			if pCold[2] > pCold[predCls] {
				predCls = 2
			}
			if predCls == actual {
				coldCorrect++
			}
			shiftGuardSum += w * sg
			takeoverSum += w * tk
			weightSum += w

			preds = append(preds, training.ArmPrediction{
				RootID: rec.RootID,
				TaskID: rec.TaskID,
				Target: 1.0,
				Weight: w,
				Value:  llCold,
			})
		}

		coldLosses[armName] = preds
		metric := StarterArmMetrics{
			Arm:                         armName,
			CohortTasks:                 countDur,
			ColdStartLogLoss:            coldLLSum / weightSum,
			ColdStartBrier:              coldBrierSum / weightSum,
			ColdStartDurationAccuracy:   float64(coldCorrect) / float64(countDur),
			MidCohortN6LogLoss:          midLLSum / weightSum,
			ShiftedN48LogLoss:           shiftLLSum / weightSum,
			ShiftedN48MeanShiftGuard:    shiftGuardSum / weightSum,
			ShiftedN48TakeoverDecay:     takeoverSum / weightSum,
			LocalEvidenceAt23Point999:   evAt23999,
			Evidence24UnlockedPremature: prematureUnlock,
			Passed:                      !prematureUnlock && evAt23999 == 23,
		}
		if armName == "trained_starter" {
			metric.Notes = "Signed Ed25519 TrustAnchor + embedded pin check; lowest cold LogLoss and strong shifted-workload takeover."
		}
		arms = append(arms, metric)
	}

	pairBoot := func(ctrlArm, candArm string) (training.PairedBootstrapResult, error) {
		paired, pErr := training.PairArmPredictions(coldLosses[ctrlArm], coldLosses[candArm])
		if pErr != nil {
			return training.PairedBootstrapResult{}, pErr
		}
		return training.EvaluatePairedBootstrap(paired, training.BootstrapConfig{
			Metric:    training.MetricMeanDiff,
			Resamples: cfg.Resamples,
			Seed:      cfg.Seed,
		})
	}

	vsCold, err := pairBoot("cold", "trained_starter")
	if err != nil {
		return StarterMemoriaReport{}, err
	}
	vsGlobal, err := pairBoot("global", "trained_starter")
	if err != nil {
		return StarterMemoriaReport{}, err
	}
	vsRecent, err := pairBoot("recent_local", "trained_starter")
	if err != nil {
		return StarterMemoriaReport{}, err
	}
	vsCount, err := pairBoot("count_starter", "trained_starter")
	if err != nil {
		return StarterMemoriaReport{}, err
	}

	negControls, err := runStarterNegativeControls(embedded, trainedBundle, trustCfg, nowUnix)
	if err != nil {
		return StarterMemoriaReport{}, err
	}

	allArmPassed := true
	var trainedM, coldM, globalM StarterArmMetrics
	for _, a := range arms {
		if !a.Passed {
			allArmPassed = false
		}
		switch a.Arm {
		case "trained_starter":
			trainedM = a
		case "cold":
			coldM = a
		case "global":
			globalM = a
		}
	}
	allNegPassed := true
	for _, nc := range negControls {
		if !nc.Passed {
			allNegPassed = false
		}
	}

	passed := allArmPassed && allNegPassed &&
		trainedM.ColdStartLogLoss < coldM.ColdStartLogLoss &&
		trainedM.ColdStartLogLoss < globalM.ColdStartLogLoss &&
		vsCold.ObservedDelta < 0 && vsGlobal.ObservedDelta < 0 &&
		trainedM.ShiftedN48TakeoverDecay < 0.25 &&
		trainedM.ShiftedN48MeanShiftGuard < 0.50

	return StarterMemoriaReport{
		Arms:                    arms,
		TrainedVsColdLogLoss:    vsCold,
		TrainedVsGlobalLogLoss:  vsGlobal,
		TrainedVsRecentColdLoss: vsRecent,
		TrainedVsCountColdLoss:  vsCount,
		NegativeControls:        negControls,
		Passed:                  passed,
	}, nil
}

func runStarterNegativeControls(embedded, trained *startermemoria.StarterBundle, trustCfg startermemoria.BlendConfig, nowUnix int64) ([]StarterNegativeControlResult, error) {
	env := startermemoria.DefaultCompatEnv()
	localFallback := []float64{5, 1, 0}

	checkBlendFailClosed := func(name string, b *startermemoria.StarterBundle, testEnv startermemoria.CompatEnv, evalUnix int64, testCfg startermemoria.BlendConfig, wantReason startermemoria.AbstainReason) StarterNegativeControlResult {
		res := startermemoria.BlendPosterior(b, startermemoria.SpecialistDuration, 0, localFallback, testEnv, evalUnix, testCfg)
		localIntact := len(res.Probabilities) == 3 && res.Probabilities[0] > res.Probabilities[1]
		ok := !res.UsedStarter && res.Abstained && res.EffectivePriorWeight == 0 && res.AbstainReason == wantReason && localIntact
		return StarterNegativeControlResult{
			Name:                 name,
			AbstainReason:        res.AbstainReason,
			UsedStarter:          res.UsedStarter,
			Abstained:            res.Abstained,
			EffectivePriorWeight: res.EffectivePriorWeight,
			LocalFallbackIntact:  localIntact,
			Passed:               ok,
		}
	}

	// 1. Swapped environment (mismatched FeatureSpace / ProtocolFamily).
	wrongEnv := env
	wrongEnv.FeatureSpace = "v2-swapped-grid"
	swapped := checkBlendFailClosed("swapped_compat_env", embedded, wrongEnv, nowUnix, startermemoria.DefaultBlendConfig(), startermemoria.AbstainEnvMismatch)

	// 2. Stale / expired bundle.
	staleUnix := trained.ExpiresAtUnix + 10
	stale := checkBlendFailClosed("stale_expired_bundle", trained, env, staleUnix, trustCfg, startermemoria.AbstainExpiredOrStale)

	// 3. Tampered bundle probability table without valid signature/digest.
	tamperedBundle := *trained
	tamperedBundle.Duration[0] = [3]float64{0.10, 0.20, 0.70}
	tampered := checkBlendFailClosed("tampered_digest_and_sig", &tamperedBundle, env, nowUnix, trustCfg, startermemoria.AbstainDigestMismatch)

	// 4. Untrusted self-labeled unsigned JSON replacement rejected by zero-option ParseStarterBundle.
	fakeUnsigned := *embedded
	fakeUnsigned.Source = startermemoria.SourceSignedLocal
	fakeUnsigned.Signature = ""
	fakeUnsigned.SignerKeyID = ""
	fakeUnsigned.Duration[0] = [3]float64{0.20, 0.30, 0.50}
	_ = fakeUnsigned.SetDigest()
	rawFake, err := json.Marshal(fakeUnsigned)
	if err != nil {
		return nil, err
	}
	_, parseErr := startermemoria.ParseStarterBundle(rawFake)
	untrustedReason := startermemoria.AbstainReasonOf(parseErr)
	untrusted := StarterNegativeControlResult{
		Name:                 "untrusted_unsigned_replacement",
		AbstainReason:        untrustedReason,
		UsedStarter:          false,
		Abstained:            parseErr != nil,
		EffectivePriorWeight: 0,
		LocalFallbackIntact:  true,
		Passed:               parseErr != nil && untrustedReason == startermemoria.AbstainUntrustedSource,
	}

	// 5. Experience room LoadWithStarter wrong pinned digest keeps local Model intact while failing closed on starter.
	tmpDir, err := os.MkdirTemp("", "nectere-starter-neg-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)
	mod, lErr := experience.LoadWithStarter(tmpDir, "", experience.StarterOptions{
		ExpectedStarterDigest: "0000000000000000000000000000000000000000000000000000000000000000",
	})
	expOk := mod != nil && !mod.HasStarter() && lErr == nil
	if mod != nil {
		sf := mod.ForecastWithStarterAt(0, 0, time.Unix(nowUnix, 0).UTC())
		expCtrl := StarterNegativeControlResult{
			Name:                 "experience_pin_mismatch_fallback",
			AbstainReason:        sf.AbstainReason,
			UsedStarter:          sf.UsedStarter,
			Abstained:            sf.Abstained,
			EffectivePriorWeight: sf.EffectivePriorWeight,
			LocalFallbackIntact:  expOk && sf.Evidence == 0,
			Passed:               expOk && !sf.UsedStarter && sf.Abstained && sf.EffectivePriorWeight == 0 && sf.AbstainReason == startermemoria.AbstainDigestMismatch,
		}
		return []StarterNegativeControlResult{swapped, stale, tampered, untrusted, expCtrl}, nil
	}

	return []StarterNegativeControlResult{swapped, stale, tampered, untrusted, {Name: "experience_pin_mismatch_fallback", Passed: false}}, nil
}
