package rework

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"math"
	"os"
	"slices"
	"testing"
)

func TestV2FrozenWeightsReproducibleAndPinned(t *testing.T) {
	diskBytes, err := os.ReadFile("weights_v2.json")
	if err != nil {
		t.Fatalf("read weights_v2.json: %v", err)
	}
	diskSHA := fmt.Sprintf("%x", sha256.Sum256(diskBytes))
	if diskSHA != EmbeddedWeightsV2SHA256 || VersionV2() != EmbeddedWeightsV2SHA256 {
		t.Fatalf("pinned SHA mismatch: disk=%s VersionV2=%s const=%s", diskSHA, VersionV2(), EmbeddedWeightsV2SHA256)
	}

	res1, err := TrainCanonicalModelV2()
	if err != nil {
		t.Fatalf("TrainCanonicalModelV2 run 1: %v", err)
	}
	res2, err := TrainCanonicalModelV2()
	if err != nil {
		t.Fatalf("TrainCanonicalModelV2 run 2: %v", err)
	}
	if !res1.Converged {
		t.Fatalf("canonical L2 fit did not converge in %d iterations", res1.Iterations)
	}
	if res1.ModelSHA256 != res2.ModelSHA256 || res1.Model != res2.Model || res1.CVMetrics != res2.CVMetrics || !slices.Equal(res1.CalibratedOOFProbs, res2.CalibratedOOFProbs) {
		t.Fatalf("non-deterministic training across runs:\nrun1=%+v\nrun2=%+v", res1, res2)
	}
	t.Logf("Refreshed nested CVMetrics: Brier=%.6f (Raw=%.6f Base=%.6f), ECE=%.6f (Raw=%.6f), LogLoss=%.6f (Raw=%.6f Base=%.6f)",
		res1.CVMetrics.BrierScore, res1.RawOOFMetrics.BrierScore, res1.CVMetrics.BaseRateBrier,
		res1.CVMetrics.ECE, res1.RawOOFMetrics.ECE,
		res1.CVMetrics.LogLoss, res1.RawOOFMetrics.LogLoss, res1.CVMetrics.BaseRateLogLoss)

	canonJSON, err := CanonicalModelV2JSON(res1.Model)
	if err != nil {
		t.Fatalf("CanonicalModelV2JSON: %v", err)
	}
	if !bytes.Equal(canonJSON, diskBytes) || res1.ModelSHA256 != EmbeddedWeightsV2SHA256 {
		t.Fatalf("embedded weights_v2.json differs from reproducible TrainCanonicalModelV2 output.\nwant_sha=%s\ngot_sha=%s\ncanon_json:\n%s\ncv_metrics=%+v\nraw_oof=%+v",
			res1.ModelSHA256, EmbeddedWeightsV2SHA256, string(canonJSON), res1.CVMetrics, res1.RawOOFMetrics)
	}

	if res1.UniqueRoots != 12 || len(res1.Folds) != DefaultTrainConfig().CVFolds {
		t.Fatalf("unexpected CV topology: roots=%d folds=%d", res1.UniqueRoots, len(res1.Folds))
	}
	if res1.CVMetrics.BrierScore >= res1.CVMetrics.BaseRateBrier*0.75 {
		t.Fatalf("CV Brier %.4f not substantially better than base-rate %.4f", res1.CVMetrics.BrierScore, res1.CVMetrics.BaseRateBrier)
	}
	if res1.CVMetrics.LogLoss >= res1.CVMetrics.BaseRateLogLoss*0.75 {
		t.Fatalf("CV LogLoss %.4f not substantially better than base-rate %.4f", res1.CVMetrics.LogLoss, res1.CVMetrics.BaseRateLogLoss)
	}
	if res1.CVMetrics.ECE >= 0.15 {
		t.Fatalf("CV ECE %.4f too high (want < 0.15)", res1.CVMetrics.ECE)
	}
}

func TestV2RootDisjointCVNoLeakage(t *testing.T) {
	corpus := CanonicalTrainingCorpusV2()
	folds, foldRoots, err := BuildRootDisjointFolds(corpus, 5)
	if err != nil {
		t.Fatalf("BuildRootDisjointFolds: %v", err)
	}
	if len(folds) != 5 || len(foldRoots) != 5 {
		t.Fatalf("expected 5 folds, got %d/%d", len(folds), len(foldRoots))
	}

	// Verify strict root-disjointness and complete sample coverage.
	rootToFold := make(map[string]int)
	sampleSeen := make(map[int]bool, len(corpus))
	for fIdx, idxs := range folds {
		foldRootSet := make(map[string]bool)
		for _, r := range foldRoots[fIdx] {
			if prev, exists := rootToFold[r]; exists {
				t.Fatalf("root %q leaked across fold %d and fold %d", r, prev, fIdx)
			}
			rootToFold[r] = fIdx
			foldRootSet[r] = true
		}
		for _, sampleIdx := range idxs {
			if sampleSeen[sampleIdx] {
				t.Fatalf("sample %d assigned to multiple folds", sampleIdx)
			}
			sampleSeen[sampleIdx] = true
			rid := corpus[sampleIdx].RootID
			if !foldRootSet[rid] {
				t.Fatalf("sample %d has RootID %q not in fold %d roots %v", sampleIdx, rid, fIdx, foldRoots[fIdx])
			}
		}
	}
	if len(sampleSeen) != len(corpus) {
		t.Fatalf("covered %d samples, want %d", len(sampleSeen), len(corpus))
	}

	// Verify TrainModelV2 folds match strict root disjointness and fail closed on bad inputs.
	res, err := TrainModelV2(corpus, DefaultTrainConfig())
	if err != nil {
		t.Fatalf("TrainModelV2: %v", err)
	}
	seenValRoots := make(map[string]int)
	totalValSamples := 0
	for _, fr := range res.Folds {
		if fr.TrainSamples+fr.ValSamples != len(corpus) {
			t.Fatalf("fold %d sample partition mismatch: %d+%d != %d", fr.FoldIndex, fr.TrainSamples, fr.ValSamples, len(corpus))
		}
		totalValSamples += fr.ValSamples
		for _, r := range fr.ValidationRoots {
			if prev, exists := seenValRoots[r]; exists {
				t.Fatalf("TrainModelV2 validation root %q repeated in fold %d and fold %d", r, prev, fr.FoldIndex)
			}
			seenValRoots[r] = fr.FoldIndex
		}
	}
	if totalValSamples != len(corpus) || len(seenValRoots) != res.UniqueRoots {
		t.Fatalf("unexpected validation coverage: samples=%d/%d roots=%d/%d", totalValSamples, len(corpus), len(seenValRoots), res.UniqueRoots)
	}

	// Fail-closed training validation cases.
	badMissingRoot := append([]TrainingExample(nil), corpus...)
	badMissingRoot[0].RootID = ""
	if _, err := TrainModelV2(badMissingRoot, DefaultTrainConfig()); err == nil {
		t.Fatal("expected error for missing RootID")
	}

	singleRoot := append([]TrainingExample(nil), corpus[:12]...)
	if _, err := TrainModelV2(singleRoot, DefaultTrainConfig()); err == nil {
		t.Fatal("expected error for <2 unique RootIDs")
	}

	allFalse := make([]TrainingExample, len(corpus))
	copy(allFalse, corpus)
	for i := range allFalse {
		allFalse[i].Rework = false
	}
	if _, err := TrainModelV2(allFalse, DefaultTrainConfig()); err == nil {
		t.Fatal("expected error for single-class dataset")
	}

	badWeight := append([]TrainingExample(nil), corpus...)
	badWeight[3].Weight = -1
	if _, err := TrainModelV2(badWeight, DefaultTrainConfig()); err == nil {
		t.Fatal("expected error for negative sample weight")
	}

	badFeature := append([]TrainingExample(nil), corpus...)
	badFeature[2].Features = TaskBriefFeatures{Purpose: "x", DAGDepth: -1}
	if _, err := TrainModelV2(badFeature, DefaultTrainConfig()); err == nil {
		t.Fatal("expected error for invalid pre-claim features")
	}
}

func TestV2L2RegularizationAndPlattVsTemperatureCalibration(t *testing.T) {
	corpus := CanonicalTrainingCorpusV2()
	xs := make([]FeaturesV2, len(corpus))
	ys := make([]bool, len(corpus))
	for i, ex := range corpus {
		xs[i] = ExtractV2(ex.Features)
		ys[i] = ex.Rework
	}

	l2NormNonBias := func(w FeaturesV2) float64 {
		var s float64
		for j := 1; j < FeatureCountV2; j++ {
			s += w[j] * w[j]
		}
		return math.Sqrt(s)
	}

	wLow, _, convLow, err := FitL2Logistic(xs, ys, nil, 0.05, 200, 1e-10)
	if err != nil || !convLow {
		t.Fatalf("FitL2Logistic(0.05) failed: conv=%v err=%v", convLow, err)
	}
	wMid, _, convMid, err := FitL2Logistic(xs, ys, nil, 0.5, 200, 1e-10)
	if err != nil || !convMid {
		t.Fatalf("FitL2Logistic(0.5) failed: conv=%v err=%v", convMid, err)
	}
	wHigh, _, convHigh, err := FitL2Logistic(xs, ys, nil, 5.0, 200, 1e-10)
	if err != nil || !convHigh {
		t.Fatalf("FitL2Logistic(5.0) failed: conv=%v err=%v", convHigh, err)
	}
	if !(l2NormNonBias(wLow) > l2NormNonBias(wMid) && l2NormNonBias(wMid) > l2NormNonBias(wHigh)) {
		t.Fatalf("expected strict L2 shrinkage: ||w(0.05)||=%.4f ||w(0.5)||=%.4f ||w(5.0)||=%.4f",
			l2NormNonBias(wLow), l2NormNonBias(wMid), l2NormNonBias(wHigh))
	}

	// Synthetic systematically overconfident & shifted logits to verify Platt and Temperature calibration.
	var rawLogits []float64
	var calLabels []bool
	var rawProbs []float64
	// Construct deterministic bins with known true probabilities pTrue,
	// but emit overconfident shifted logits z = 3.0*logit(pTrue) + 0.9.
	bins := []struct {
		pTrue float64
		nPos  int
		nTot  int
	}{
		{0.10, 2, 20},
		{0.30, 6, 20},
		{0.50, 10, 20},
		{0.70, 14, 20},
		{0.90, 18, 20},
	}
	for _, b := range bins {
		z := 3.0*logit(b.pTrue) + 0.9
		for i := 0; i < b.nTot; i++ {
			rawLogits = append(rawLogits, z)
			calLabels = append(calLabels, i < b.nPos)
			rawProbs = append(rawProbs, sigmoid(z))
		}
	}

	rawMetrics, err := EvaluateCalibration(rawProbs, calLabels, nil, 10)
	if err != nil {
		t.Fatalf("EvaluateCalibration raw: %v", err)
	}

	tempPlatt, biasPlatt, err := FitCalibration(rawLogits, calLabels, nil, CalibrationModePlatt)
	if err != nil {
		t.Fatalf("FitCalibration platt: %v", err)
	}
	if tempPlatt <= 1.5 || biasPlatt >= -0.2 {
		t.Fatalf("expected Platt to soften temperature (>1.5) and correct positive shift (bias<-0.2), got T=%.4f b=%.4f", tempPlatt, biasPlatt)
	}
	plattProbs := make([]float64, len(rawLogits))
	for i, z := range rawLogits {
		plattProbs[i] = sigmoid((z / tempPlatt) + biasPlatt)
	}
	plattMetrics, err := EvaluateCalibration(plattProbs, calLabels, nil, 10)
	if err != nil {
		t.Fatalf("EvaluateCalibration platt: %v", err)
	}
	if plattMetrics.LogLoss >= rawMetrics.LogLoss || plattMetrics.BrierScore >= rawMetrics.BrierScore || plattMetrics.ECE >= rawMetrics.ECE {
		t.Fatalf("Platt calibration did not improve metrics: raw=%+v platt=%+v", rawMetrics, plattMetrics)
	}

	tempOnly, biasOnly, err := FitCalibration(rawLogits, calLabels, nil, CalibrationModeTemperature)
	if err != nil {
		t.Fatalf("FitCalibration temperature: %v", err)
	}
	if biasOnly != 0 {
		t.Fatalf("temperature-only mode returned non-zero bias %.6f", biasOnly)
	}
	if tempOnly <= 1.5 {
		t.Fatalf("expected temperature-only scaling > 1.5 on overconfident logits, got %.4f", tempOnly)
	}

	// Verify TrainModelV2 supports CalibrationModeTemperature cleanly.
	tempCfg := DefaultTrainConfig()
	tempCfg.CalibrationMode = CalibrationModeTemperature
	resTemp, err := TrainModelV2(corpus, tempCfg)
	if err != nil {
		t.Fatalf("TrainModelV2 temperature mode: %v", err)
	}
	if resTemp.Model.CalibrationBias != 0 {
		t.Fatalf("expected zero CalibrationBias in temperature mode, got %v", resTemp.Model.CalibrationBias)
	}
}

func TestV2EvaluateCalibrationMetricsExact(t *testing.T) {
	// Two bins (bins=2): [0, 0.5) has {0.2->false, 0.2->false} => meanP=0.2, meanY=0.0, gap=0.2
	// [0.5, 1.0] has {0.8->true, 0.8->true} => meanP=0.8, meanY=1.0, gap=0.2
	// Brier = ((0.2-0)^2*2 + (0.8-1)^2*2)/4 = 0.04
	// ECE = 0.5*0.2 + 0.5*0.2 = 0.20
	// LogLoss = -ln(0.8)
	probs := []float64{0.2, 0.2, 0.8, 0.8}
	labels := []bool{false, false, true, true}
	m, err := EvaluateCalibration(probs, labels, nil, 2)
	if err != nil {
		t.Fatalf("EvaluateCalibration: %v", err)
	}
	if math.Abs(m.BrierScore-0.04) > 1e-12 {
		t.Fatalf("BrierScore = %.12f, want 0.04", m.BrierScore)
	}
	if math.Abs(m.ECE-0.20) > 1e-12 {
		t.Fatalf("ECE = %.12f, want 0.20", m.ECE)
	}
	wantLL := -math.Log(0.8)
	if math.Abs(m.LogLoss-wantLL) > 1e-12 {
		t.Fatalf("LogLoss = %.12f, want %.12f", m.LogLoss, wantLL)
	}
	if math.Abs(m.BaseRateBrier-0.25) > 1e-12 {
		t.Fatalf("BaseRateBrier = %.12f, want 0.25", m.BaseRateBrier)
	}

	// Invalid inputs fail closed.
	if _, err := EvaluateCalibration(nil, nil, nil, 10); err == nil {
		t.Fatal("expected error on empty probs")
	}
	if _, err := EvaluateCalibration([]float64{1.2}, []bool{true}, nil, 10); err == nil {
		t.Fatal("expected error on probability > 1")
	}
	if _, err := EvaluateCalibration([]float64{math.NaN()}, []bool{true}, nil, 10); err == nil {
		t.Fatal("expected error on NaN probability")
	}
	if _, err := EvaluateCalibration([]float64{0.5}, []bool{true}, []float64{-1}, 10); err == nil {
		t.Fatal("expected error on negative sample weight")
	}
}

func TestV2NestedCalibrationNoOuterLabelLeakage(t *testing.T) {
	corpus := CanonicalTrainingCorpusV2()

	for _, k := range []int{2, 3, 6} {
		t.Run(fmt.Sprintf("folds_%d", k), func(t *testing.T) {
			fixedFolds, _, err := BuildRootDisjointFolds(corpus, k)
			if err != nil {
				t.Fatalf("BuildRootDisjointFolds(%d): %v", k, err)
			}

			cfg := DefaultTrainConfig()
			cfg.CVFolds = k
			cfg.FixedFolds = fixedFolds

			resOrig, err := TrainModelV2(corpus, cfg)
			if err != nil {
				t.Fatalf("TrainModelV2 orig: %v", err)
			}

			// Mutate ONLY outer fold A (fixedFolds[0]) labels, keeping all features and fixed folds unchanged.
			flipped := append([]TrainingExample(nil), corpus...)
			for _, idx := range fixedFolds[0] {
				flipped[idx].Rework = !flipped[idx].Rework
			}

			resFlipped, err := TrainModelV2(flipped, cfg)
			if err != nil {
				t.Fatalf("TrainModelV2 flipped: %v", err)
			}

			if resOrig.Model.Revisions == resFlipped.Model.Revisions && k > 2 {
				// Even if positive count accidentally matched on some fold size, global OOF or weights differ; verify full dataset label flip took effect.
				changedAny := false
				for _, idx := range fixedFolds[0] {
					if corpus[idx].Rework != flipped[idx].Rework {
						changedAny = true
						break
					}
				}
				if !changedAny {
					t.Fatal("test setup error: fold A labels were not modified")
				}
			}

			// Invariant: Changing ONLY fold A's labels MUST leave fold A's outer model,
			// nested inner OOF calibration (Temperature, CalibrationBias), raw OOF probabilities,
			// and calibrated predictions BIT-FOR-BIT UNCHANGED.
			foldAOrig := resOrig.Folds[0]
			foldAFlip := resFlipped.Folds[0]
			if foldAFlip.Temperature != foldAOrig.Temperature || foldAFlip.CalibrationBias != foldAOrig.CalibrationBias {
				t.Fatalf("outer fold A calibration leaked A labels: orig=(T=%.12f, b=%.12f) flip=(T=%.12f, b=%.12f)",
					foldAOrig.Temperature, foldAOrig.CalibrationBias, foldAFlip.Temperature, foldAFlip.CalibrationBias)
			}
			for _, idx := range fixedFolds[0] {
				if resFlipped.RawOOFProbs[idx] != resOrig.RawOOFProbs[idx] {
					t.Fatalf("fold A sample %d raw OOF prob changed: orig=%.15f flip=%.15f",
						idx, resOrig.RawOOFProbs[idx], resFlipped.RawOOFProbs[idx])
				}
				if resFlipped.CalibratedOOFProbs[idx] != resOrig.CalibratedOOFProbs[idx] {
					t.Fatalf("fold A sample %d calibrated prediction leaked A labels: orig=%.15f flip=%.15f",
						idx, resOrig.CalibratedOOFProbs[idx], resFlipped.CalibratedOOFProbs[idx])
				}
			}
		})
	}

	// Verify FixedFolds fail-closed validation rejects non-root-disjoint or malformed fixed folds.
	cfgBadCount := DefaultTrainConfig()
	allIdx := make([]int, len(corpus))
	for i := range allIdx {
		allIdx[i] = i
	}
	cfgBadCount.FixedFolds = [][]int{allIdx}
	if _, err := TrainModelV2(corpus, cfgBadCount); err == nil {
		t.Fatal("expected error for FixedFolds with < 2 folds")
	}

	// Split root-01 across fold 0 and fold 1 -> must fail root-disjoint verification.
	badRootSplit := [][]int{{0, 1}, allIdx[2:]}
	cfgBadSplit := DefaultTrainConfig()
	cfgBadSplit.FixedFolds = badRootSplit
	if _, err := TrainModelV2(corpus, cfgBadSplit); err == nil {
		t.Fatal("expected error for FixedFolds splitting a RootID across folds")
	}
}
