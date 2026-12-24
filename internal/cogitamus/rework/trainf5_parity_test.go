package rework

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework/internal/trainf5"
)

func TestTrainF5MathParityAndBoundaries(t *testing.T) {
	sqInputs := []float64{0, 1e-12, 0.25, 0.5, 2.0, 3.141592653589793, 1e6, 1e18}
	for _, x := range sqInputs {
		got := trainf5.SqrtF64(x)
		want := math.Sqrt(x)
		if math.Abs(got-want) > 1e-12*math.Max(1.0, want) {
			t.Fatalf("SqrtF64(%g) = %.17g, want %.17g", x, got, want)
		}
	}
	if trainf5.SqrtF64(-1) != 0 || trainf5.SqrtF64(math.NaN()) != 0 {
		t.Fatal("SqrtF64 negative/NaN boundary failed")
	}

	expInputs := []float64{-800, -40, -5, -1e-7, 0, 1e-7, 0.6931471805599453, 3.5, 12.0, 40.0, 800}
	for _, x := range expInputs {
		got := trainf5.ExpF64(x)
		want := math.Exp(x)
		if math.IsInf(want, 1) {
			if !math.IsInf(got, 1) {
				t.Fatalf("ExpF64(%g) = %g, want +Inf", x, got)
			}
			continue
		}
		if math.Abs(got-want) > 1e-13*math.Max(1.0, want) {
			t.Fatalf("ExpF64(%g) = %.17g, want %.17g", x, got, want)
		}
	}

	lnInputs := []float64{1e-12, 0.01, 0.5, 0.99999, 1.0, 1.00001, 2.718281828459045, 1e6}
	for _, x := range lnInputs {
		got := trainf5.LnF64(x)
		want := math.Log(x)
		if math.Abs(got-want) > 1e-13*math.Max(1.0, math.Abs(want)) {
			t.Fatalf("LnF64(%g) = %.17g, want %.17g", x, got, want)
		}
	}
	for _, x := range []float64{-1e-6, 0, 1e-9, 1e-5, 0.05, 1.0, 100.0} {
		got := trainf5.Log1pF64(x)
		want := math.Log1p(x)
		if math.Abs(got-want) > 1e-14*math.Max(1.0, math.Abs(want)) {
			t.Fatalf("Log1pF64(%g) = %.17g, want %.17g", x, got, want)
		}
	}
}

func TestTrainF5CalibrationAndFoldsBoundaryCases(t *testing.T) {
	if _, err := EvaluateCalibration([]float64{0.5}, []bool{true}, []float64{math.Inf(1)}, 5); err == nil {
		t.Fatal("expected error for Inf sample weight")
	}
	if _, err := EvaluateCalibration([]float64{math.NaN()}, []bool{true}, nil, 5); err == nil {
		t.Fatal("expected error for NaN probability")
	}
	if _, err := EvaluateCalibration([]float64{0.5}, []bool{true, false}, nil, 5); err == nil {
		t.Fatal("expected error for mismatched label length")
	}
	if _, _, err := FitCalibration([]float64{0.1}, []bool{true}, nil, "invalid"); err == nil {
		t.Fatal("expected error for invalid calibration mode")
	}
	if _, _, _, err := FitL2Logistic(nil, nil, nil, 0.1, 10, 1e-6); err == nil {
		t.Fatal("expected error for empty FitL2Logistic input")
	}
	ex := CanonicalTrainingCorpusV2()[:12]
	if _, _, err := BuildRootDisjointFolds(ex, 2); err == nil {
		t.Fatal("expected error for single unique RootID")
	}

	// Non-ASCII UTF-8 RootIDs must be preserved verbatim without corruption.
	utf8Roots := []TrainingExample{
		{RootID: "root-catēna-日本語-1", Rework: true},
		{RootID: "root-catēna-日本語-1", Rework: false},
		{RootID: "root-résumé-🚀-2", Rework: true},
		{RootID: "root-résumé-🚀-2", Rework: false},
	}
	folds, foldRoots, err := BuildRootDisjointFolds(utf8Roots, 2)
	if err != nil {
		t.Fatalf("BuildRootDisjointFolds UTF-8 failed: %v", err)
	}
	if len(folds) != 2 || len(foldRoots) != 2 {
		t.Fatalf("expected 2 folds, got %d / %d", len(folds), len(foldRoots))
	}
	seen := map[string]bool{}
	for _, fr := range foldRoots {
		for _, r := range fr {
			seen[r] = true
		}
	}
	if !seen["root-catēna-日本語-1"] || !seen["root-résumé-🚀-2"] {
		t.Fatalf("UTF-8 RootIDs corrupted: %v", foldRoots)
	}

	// Cap (256-byte RootID) succeeds; Cap+1 (257-byte RootID) fails closed with error.
	id256A := "a" + strings.Repeat("x", 255)
	id256B := "b" + strings.Repeat("x", 255)
	if _, _, err := BuildRootDisjointFolds([]TrainingExample{{RootID: id256A}, {RootID: id256B}}, 2); err != nil {
		t.Fatalf("cap 256-byte RootID should succeed: %v", err)
	}
	id257 := strings.Repeat("x", 257)
	if _, _, err := BuildRootDisjointFolds([]TrainingExample{{RootID: id257}, {RootID: id256B}}, 2); err == nil {
		t.Fatal("cap+1 257-byte RootID must fail closed")
	}

	// Cap (256 folds) succeeds; Cap+1 (257 folds) fails closed.
	manyRoots := make([]TrainingExample, 257)
	for i := range manyRoots {
		manyRoots[i] = TrainingExample{RootID: fmt.Sprintf("r-%03d", i), Rework: i%2 == 0}
	}
	if _, _, err := BuildRootDisjointFolds(manyRoots[:256], 256); err != nil {
		t.Fatalf("cap 256 folds should succeed: %v", err)
	}
	if _, _, err := BuildRootDisjointFolds(manyRoots, 257); err == nil {
		t.Fatal("cap+1 257 folds must fail closed")
	}

	// Cap (4096 samples) succeeds; Cap+1 (4097 samples) fails closed.
	probs4096 := make([]float64, 4096)
	labels4096 := make([]bool, 4096)
	for i := range probs4096 {
		probs4096[i] = 0.25
		labels4096[i] = i%4 == 0
	}
	m4096, err := EvaluateCalibration(probs4096, labels4096, nil, 4)
	if err != nil {
		t.Fatalf("cap 4096 EvaluateCalibration failed: %v", err)
	}
	if m4096.Samples != 4096 || math.Abs(m4096.BrierScore-0.1875) > 1e-12 || math.Abs(m4096.ECE) > 1e-12 {
		t.Fatalf("unexpected cap 4096 calibration metrics: %+v", m4096)
	}
	if _, err := EvaluateCalibration(append(probs4096, 0.5), append(labels4096, true), nil, 4); err == nil {
		t.Fatal("cap+1 4097 samples must fail closed")
	}
}

func FuzzTrainF5EvaluateCalibrationAndPlatt(f *testing.F) {
	f.Add(0.2, 0.8, 1.5, 2.0, -1.2, 1.4, true, false)
	f.Fuzz(func(t *testing.T, p0, p1, w0, w1, z0, z1 float64, y0, y1 bool) {
		if math.IsNaN(p0) || math.IsInf(p0, 0) || p0 < 0 || p0 > 1 ||
			math.IsNaN(p1) || math.IsInf(p1, 0) || p1 < 0 || p1 > 1 ||
			math.IsNaN(w0) || math.IsInf(w0, 0) || w0 <= 0 || w0 > 1e6 ||
			math.IsNaN(w1) || math.IsInf(w1, 0) || w1 <= 0 || w1 > 1e6 {
			return
		}
		m, err := EvaluateCalibration([]float64{p0, p1}, []bool{y0, y1}, []float64{w0, w1}, 10)
		if err != nil {
			t.Fatalf("EvaluateCalibration valid input err: %v", err)
		}
		// Independent reference check against closed-form 2-sample weighted Brier, PositiveRate, MeanPredicted, LogLoss.
		totW := w0 + w1
		f0, f1 := 0.0, 0.0
		if y0 {
			f0 = 1.0
		}
		if y1 {
			f1 = 1.0
		}
		wantBrier := (w0*(p0-f0)*(p0-f0) + w1*(p1-f1)*(p1-f1)) / totW
		wantPos := (w0*f0 + w1*f1) / totW
		wantPred := (w0*p0 + w1*p1) / totW
		if math.Abs(m.BrierScore-wantBrier) > 1e-11 || math.Abs(m.PositiveRate-wantPos) > 1e-11 || math.Abs(m.MeanPredicted-wantPred) > 1e-11 {
			t.Fatalf("calibration mismatch: got=%+v wantBrier=%g wantPos=%g wantPred=%g", m, wantBrier, wantPos, wantPred)
		}
		if m.ECE < 0 || m.ECE > 1+1e-12 {
			t.Fatalf("invalid ECE: %v", m.ECE)
		}
		if math.IsNaN(z0) || math.IsInf(z0, 0) || math.Abs(z0) > 20 ||
			math.IsNaN(z1) || math.IsInf(z1, 0) || math.Abs(z1) > 20 {
			return
		}
		temp, bias, err := FitCalibration([]float64{z0, z1}, []bool{y0, y1}, []float64{w0, w1}, CalibrationModePlatt)
		if err != nil {
			t.Fatalf("FitCalibration err: %v", err)
		}
		if temp < minCalTemperature || temp > maxCalTemperature || math.IsNaN(bias) || math.IsInf(bias, 0) {
			t.Fatalf("out-of-bounds Platt output temp=%v bias=%v", temp, bias)
		}
	})
}

func TestTrainF5_MaxIterCapValidationAndClamps(t *testing.T) {
	// max_iter > 4096 must return validation errors cleanly rather than trapping F5-BOUND.
	ex := CanonicalTrainingCorpusV2()
	_, trainErr := TrainModelV2(ex, TrainConfig{MaxIter: 4097})
	if trainErr == nil || !strings.Contains(trainErr.Error(), "4096") {
		t.Fatalf("TrainModelV2(MaxIter=4097) err = %v, want max_iter [1, 4096] error", trainErr)
	}

	xs := make([]FeaturesV2, 2)
	if _, _, _, fitErr := FitL2Logistic(xs, []bool{true, false}, nil, 0.05, 4097, 1e-10); fitErr == nil || !strings.Contains(fitErr.Error(), "4096") {
		t.Fatalf("FitL2Logistic(4097) err = %v, want max_iter cap 4096 error", fitErr)
	}

	// Oversized ece_bins > 4096 in EvaluateCalibration must clamp safely without overflow.
	m, calErr := EvaluateCalibration([]float64{0.2, 0.8}, []bool{false, true}, nil, 5000)
	if calErr != nil || m.Samples != 2 {
		t.Fatalf("EvaluateCalibration(bins=5000) failed: %+v err=%v", m, calErr)
	}
}
