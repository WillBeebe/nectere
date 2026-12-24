package training

import (
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training/internal/trainingf5"
)

func TestTrainingF5Wave4EmbeddedParity(t *testing.T) {
	art, err := TrainCleanTargetedCogitos(DefaultBootstrapResamples, DefaultBootstrapSeed)
	if err != nil {
		t.Fatalf("TrainCleanTargetedCogitos: %v", err)
	}
	emb, err := LoadEmbeddedArtifact()
	if err != nil {
		t.Fatalf("LoadEmbeddedArtifact: %v", err)
	}
	if art.DatasetDigest != emb.DatasetDigest {
		t.Fatalf("DatasetDigest mismatch: got=%s want=%s\nreworkStats got=%+v want=%+v\ncriticStats got=%+v want=%+v\nstarterStats got=%+v want=%+v",
			art.DatasetDigest, emb.DatasetDigest, art.ReworkStats, emb.ReworkStats, art.CriticStats, emb.CriticStats, art.StarterStats, emb.StarterStats)
	}
	if art.ArtifactSHA256 != emb.ArtifactSHA256 {
		embCopy, artCopy := *emb, *art
		embCopy.ArtifactSHA256, artCopy.ArtifactSHA256 = "", ""
		a, _ := json.MarshalIndent(embCopy, "", "  ")
		b, _ := json.MarshalIndent(artCopy, "", "  ")
		as, bs := string(a), string(b)
		for i := 0; i < len(as) && i < len(bs); i++ {
			if as[i] != bs[i] {
				lo := max(0, i-120)
				t.Fatalf("first diff at %d:\nWANT:\n%s\nGOT:\n%s", i, as[lo:min(len(as), i+160)], bs[lo:min(len(bs), i+160)])
			}
		}
		t.Fatalf("ArtifactSHA256 mismatch: got=%s want=%s", art.ArtifactSHA256, emb.ArtifactSHA256)
	}
}

func TestTrainingF5Wave4MathParity(t *testing.T) {
	for i := -2000; i <= 2000; i++ {
		x := float64(i) * 0.0037
		got := trainingf5.ExpF64(x)
		want := math.Exp(x)
		if math.Float64bits(got) != math.Float64bits(want) {
			t.Fatalf("ExpF64(%g) ULP diff: got=%.17g (%x) want=%.17g (%x)", x, got, math.Float64bits(got), want, math.Float64bits(want))
		}
	}
	for _, x := range []float64{-40, -5, -0.7, -1e-9, 0, 1e-9, 0.7, 3.5, 20.0} {
		got := trainingf5.ExpF64(x)
		want := math.Exp(x)
		if math.Float64bits(got) != math.Float64bits(want) {
			t.Logf("ExpF64(%g) ULP diff: got=%.17g (%x) want=%.17g (%x)", x, got, math.Float64bits(got), want, math.Float64bits(want))
		}
		if math.Abs(got-want) > 1e-15*math.Max(1.0, want) {
			t.Fatalf("ExpF64(%g) = %.17g, want %.17g", x, got, want)
		}
	}
	for _, x := range []float64{1e-6, 0.05, 0.5, 0.7071, 1.0, 2.0, 100.0} {
		got := trainingf5.LnF64(x)
		want := math.Log(x)
		if math.Float64bits(got) != math.Float64bits(want) {
			t.Logf("LnF64(%g) ULP diff: got=%.17g (%x) want=%.17g (%x)", x, got, math.Float64bits(got), want, math.Float64bits(want))
		}
		if math.Abs(got-want) > 1e-15*math.Max(1.0, math.Abs(want)) {
			t.Fatalf("LnF64(%g) = %.17g, want %.17g", x, got, want)
		}
	}
	for _, x := range []float64{0, 1e-12, 0.25, 2.0, 1e6} {
		got := trainingf5.SqrtF64(x)
		want := math.Sqrt(x)
		if math.Abs(got-want) > 1e-12*math.Max(1.0, want) {
			t.Fatalf("SqrtF64(%g) = %.17g, want %.17g", x, got, want)
		}
	}
}

func TestTrainingF5Wave4UTF8AndCapBoundaries(t *testing.T) {
	// Non-ASCII UTF-8 RootID and TaskID must be preserved verbatim.
	ctrl := []ArmPrediction{
		{RootID: "root-catēna-日本語", TaskID: "task-résumé-🚀", Target: 1.0, Weight: 1.0, Value: 0.4},
		{RootID: "root-αβγ", TaskID: "task-δεζ", Target: 0.0, Weight: 1.0, Value: 0.6},
	}
	cand := []ArmPrediction{
		{RootID: "root-catēna-日本語", TaskID: "task-résumé-🚀", Target: 1.0, Weight: 1.0, Value: 0.9},
		{RootID: "root-αβγ", TaskID: "task-δεζ", Target: 0.0, Weight: 1.0, Value: 0.1},
	}
	paired, err := PairArmPredictions(ctrl, cand)
	if err != nil {
		t.Fatalf("PairArmPredictions UTF-8 failed: %v", err)
	}
	if len(paired) != 2 || paired[0].RootID != "root-catēna-日本語" || paired[0].TaskID != "task-résumé-🚀" {
		t.Fatalf("UTF-8 IDs corrupted: %+v", paired)
	}

	// Cap (256-byte RootID) succeeds; Cap+1 (257-byte RootID) fails closed.
	r256 := strings.Repeat("a", 256)
	r257 := strings.Repeat("a", 257)
	if _, _, err := ComputeScalarMetrics([]PairedObservation{
		{RootID: r256, TaskID: "t1", Target: 1, Weight: 1, Control: 0.5, Candidate: 0.8},
	}); err != nil {
		t.Fatalf("cap 256-byte RootID failed: %v", err)
	}
	if _, _, err := ComputeScalarMetrics([]PairedObservation{
		{RootID: r257, TaskID: "t1", Target: 1, Weight: 1, Control: 0.5, Candidate: 0.8},
	}); err == nil {
		t.Fatal("cap+1 257-byte RootID must fail closed")
	}

	// Cap (16384 resamples) vs Cap+1 (16385 resamples) fails closed.
	if _, err := EvaluatePairedBootstrap(paired, BootstrapConfig{Metric: MetricBrier, Resamples: 16385, Seed: 42}); err == nil {
		t.Fatal("cap+1 16385 resamples must fail closed")
	}
	if res, err := EvaluatePairedBootstrap(paired, BootstrapConfig{Metric: MetricBrier, Resamples: 16384, Seed: 42}); err != nil || res.Resamples != 16384 {
		t.Fatalf("cap 16384 resamples failed: res=%+v err=%v", res, err)
	}

	// NaN / Inf inputs fail closed.
	if _, err := FitCalibratedLogistic([]LogisticSample{
		{RootID: "r1", TaskID: "t1", Features: []float64{1.0, math.NaN()}, Target: 1.0, Weight: 1.0},
	}, DefaultLogisticFitConfig()); err == nil {
		t.Fatal("NaN feature must fail closed")
	}
	if _, _, err := ComputeScalarMetrics([]PairedObservation{
		{RootID: "r1", TaskID: "t1", Target: 1.0, Weight: math.Inf(1), Control: 0.5, Candidate: 0.8},
	}); err == nil {
		t.Fatal("Inf weight must fail closed")
	}

	// Cap+1 (4097 observations) fails closed.
	obs4097 := make([]PairedObservation, 4097)
	for i := range obs4097 {
		obs4097[i] = PairedObservation{RootID: "r1", TaskID: strings.Repeat("t", 1) + string(rune('0'+i%10)), Target: 1, Weight: 1, Control: 0.5, Candidate: 0.5}
	}
	if _, _, err := ComputeScalarMetrics(obs4097); err == nil {
		t.Fatal("cap+1 4097 observations must fail closed")
	}
}

func FuzzTrainingF5ScalarMetricsParity(f *testing.F) {
	f.Add(0.2, 0.8, 0.3, 0.9, 1.0, 2.0, true, false)
	f.Fuzz(func(t *testing.T, c0, b0, c1, b1, w0, w1 float64, y0, y1 bool) {
		if math.IsNaN(c0) || math.IsInf(c0, 0) || c0 < 0 || c0 > 1 ||
			math.IsNaN(b0) || math.IsInf(b0, 0) || b0 < 0 || b0 > 1 ||
			math.IsNaN(c1) || math.IsInf(c1, 0) || c1 < 0 || c1 > 1 ||
			math.IsNaN(b1) || math.IsInf(b1, 0) || b1 < 0 || b1 > 1 ||
			math.IsNaN(w0) || math.IsInf(w0, 0) || w0 <= 0 || w0 > 1e6 ||
			math.IsNaN(w1) || math.IsInf(w1, 0) || w1 <= 0 || w1 > 1e6 {
			return
		}
		t0, t1 := 0.0, 0.0
		if y0 {
			t0 = 1.0
		}
		if y1 {
			t1 = 1.0
		}
		obs := []PairedObservation{
			{RootID: "r1", TaskID: "t1", Target: t0, Weight: w0, Control: c0, Candidate: b0},
			{RootID: "r2", TaskID: "t2", Target: t1, Weight: w1, Control: c1, Candidate: b1},
		}
		gotC, gotB, err := ComputeScalarMetrics(obs)
		if err != nil {
			t.Fatalf("ComputeScalarMetrics valid input err: %v", err)
		}
		// Independent reference calculation.
		clamp := func(p float64) float64 {
			if p < probClampEps {
				return probClampEps
			}
			if p > 1-probClampEps {
				return 1 - probClampEps
			}
			return p
		}
		pC0, pC1 := clamp(c0), clamp(c1)
		pB0, pB1 := clamp(b0), clamp(b1)
		totW := w0 + w1
		wantCBrier := (w0*(pC0-t0)*(pC0-t0) + w1*(pC1-t1)*(pC1-t1)) / totW
		wantBBrier := (w0*(pB0-t0)*(pB0-t0) + w1*(pB1-t1)*(pB1-t1)) / totW
		wantCLL := (-w0*(t0*math.Log(pC0)+(1-t0)*math.Log(1-pC0)) - w1*(t1*math.Log(pC1)+(1-t1)*math.Log(1-pC1))) / totW
		wantBLL := (-w0*(t0*math.Log(pB0)+(1-t0)*math.Log(1-pB0)) - w1*(t1*math.Log(pB1)+(1-t1)*math.Log(1-pB1))) / totW
		if math.Abs(gotC.Brier-wantCBrier) > 1e-11 || math.Abs(gotB.Brier-wantBBrier) > 1e-11 ||
			math.Abs(gotC.LogLoss-wantCLL) > 1e-11 || math.Abs(gotB.LogLoss-wantBLL) > 1e-11 {
			t.Fatalf("scalar metrics mismatch: gotC=%+v gotB=%+v wantCBrier=%g wantBBrier=%g wantCLL=%g wantBLL=%g",
				gotC, gotB, wantCBrier, wantBBrier, wantCLL, wantBLL)
		}
	})
}
