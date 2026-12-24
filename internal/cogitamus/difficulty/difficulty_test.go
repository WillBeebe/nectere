package difficulty

import (
	"go/parser"
	"go/token"
	"math"
	"os"
	"strings"
	"testing"
)

func TestEncodeFeaturesNormalizedAndZeroProse(t *testing.T) {
	t.Parallel()
	cases := []Features{
		{},
		{
			OwnedPathsCount:       -5,
			DistinctSubreposCount: -2,
			EstimatedLOCBucket:    -1,
			DepFanIn:              -3,
			DepFanOut:             -1,
			GraphDepth:            -2,
			DDPPrior:              math.NaN(),
			RepoMedianCompileMS:   math.Inf(-1),
			RepoReworkRate:        math.NaN(),
			PathChurnRate:         -0.5,
			PeerDirtyOverlapCount: -1,
			WitnessCount:          -1,
		},
		{
			OwnedPathsCount:       999,
			DistinctSubreposCount: 50,
			EstimatedLOCBucket:    100,
			TouchesGoFiles:        true,
			TouchesFariFiles:      true,
			TouchesTests:          true,
			TouchesGoModOrCI:      true,
			ReadOnly:              true,
			DepFanIn:              99,
			DepFanOut:             99,
			IsArticulationPoint:   true,
			GraphDepth:            42,
			DDPPrior:              100,
			RepoMedianCompileMS:   9e9,
			RepoReworkRate:        5.0,
			PathChurnRate:         math.Inf(1),
			PeerDirtyOverlapCount: 99,
			WitnessCount:          99,
		},
	}

	for ci, tc := range cases {
		vec := tc.EncodeFeatures()
		for i, v := range vec {
			if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) || v < 0 || v > 1 {
				t.Fatalf("case %d feature[%d] out of [0,1]: %v", ci, i, v)
			}
		}
	}

	names := FeatureNames()
	if len(names) != NumFeatures {
		t.Fatalf("expected %d feature names, got %d", NumFeatures, len(names))
	}
	for i, n := range names {
		if strings.TrimSpace(n) == "" {
			t.Fatalf("empty feature name at %d", i)
		}
	}
}

func TestPredictEmbeddedInvariantsAndTiers(t *testing.T) {
	t.Parallel()
	if len(embeddedDifficultyV1) == 0 || len(embeddedDifficultyV1) >= 64*1024 {
		t.Fatalf("unexpected embedded difficulty_v1.f32 size: %d bytes", len(embeddedDifficultyV1))
	}
	if len(ModelSHA256()) != 64 || !strings.HasPrefix(ModelID(), "cogitamus-difficulty-v1-") {
		t.Fatalf("unexpected ModelID/SHA: id=%q sha=%q", ModelID(), ModelSHA256())
	}

	// 1. Trivial read-only scout task.
	triv, err := Predict(Features{
		OwnedPathsCount:       1,
		DistinctSubreposCount: 1,
		ReadOnly:              true,
		WitnessCount:          1,
	})
	if err != nil {
		t.Fatalf("Predict trivial: %v", err)
	}
	if triv.FallbackUsed {
		t.Fatalf("expected embedded model without fallback, got reason=%q", triv.FallbackReason)
	}
	if triv.Tier != TierTrivial || triv.PredictedCompileHeavy || triv.SplitCandidate {
		t.Fatalf("trivial read-only mismatch: %+v", triv)
	}

	// 2. Read-only hard invariant holds even across Go/Fari/CI/high churn/10 paths.
	roHeavy, err := Predict(Features{
		OwnedPathsCount:       10,
		DistinctSubreposCount: 5,
		EstimatedLOCBucket:    4,
		TouchesGoFiles:        true,
		TouchesFariFiles:      true,
		TouchesTests:          true,
		TouchesGoModOrCI:      true,
		ReadOnly:              true,
		IsArticulationPoint:   true,
		DepFanOut:             6,
		DDPPrior:              2,
		RepoMedianCompileMS:   90000,
		RepoReworkRate:        0.8,
		PathChurnRate:         0.9,
		WitnessCount:          3,
	})
	if err != nil {
		t.Fatalf("Predict read-only heavy: %v", err)
	}
	if roHeavy.PredictedCompileHeavy || roHeavy.SplitCandidate || roHeavy.DurationBucket == DurationHeavy {
		t.Fatalf("read_only hard invariant violated: %+v", roHeavy)
	}

	// 3. Clean 3-file Go task across 3 dirs without elevated priors stays standard (<70).
	std3, err := Predict(Features{
		OwnedPathsCount:       3,
		DistinctSubreposCount: 3,
		EstimatedLOCBucket:    1,
		TouchesGoFiles:        true,
		WitnessCount:          1,
	})
	if err != nil {
		t.Fatalf("Predict standard 3-path: %v", err)
	}
	if !std3.PredictedCompileHeavy || std3.Tier != TierStandard || std3.ClampedScore >= 70 {
		t.Fatalf("expected clean 3-path Go task to be standard & compile-heavy, got %+v", std3)
	}

	// 4. Complex / critical multi-package bottleneck triggers split + compile heavy.
	comp, err := Predict(Features{
		OwnedPathsCount:       7,
		DistinctSubreposCount: 4,
		EstimatedLOCBucket:    4,
		TouchesGoFiles:        true,
		TouchesFariFiles:      true,
		TouchesTests:          true,
		TouchesGoModOrCI:      true,
		ReadOnly:              false,
		DepFanIn:              4,
		DepFanOut:             6,
		IsArticulationPoint:   true,
		GraphDepth:            4,
		DDPPrior:              2,
		RepoMedianCompileMS:   80000,
		RepoReworkRate:        0.55,
		PathChurnRate:         0.65,
		PeerDirtyOverlapCount: 3,
		WitnessCount:          3,
	})
	if err != nil {
		t.Fatalf("Predict complex/critical: %v", err)
	}
	if (comp.Tier != TierComplex && comp.Tier != TierCritical) || !comp.PredictedCompileHeavy || !comp.SplitCandidate || comp.Confidence < 0.65 {
		t.Fatalf("expected high-confidence complex/critical compile-heavy split candidate, got %+v", comp)
	}
}

func TestPolicyClampingAndCorruptFallback(t *testing.T) {
	t.Parallel()
	// Fari policy boundary checks.
	pol1, err := DecideDifficultyPolicy(DecideDifficultyPolicyInput{
		RawScore:          150,
		ReadOnly:          false,
		OwnedPathsCount:   4,
		ModelCompileHeavy: true,
		ModelDuration:     "heavy",
		ModelSplitFlag:    false,
	})
	if err != nil {
		t.Fatalf("DecideDifficultyPolicy: %v", err)
	}
	if !pol1.ScoreCapped || pol1.Tier != TierCritical || !pol1.SplitCandidate || pol1.DurationBucket != DurationHeavy {
		t.Fatalf("unexpected clamped policy result: %+v", pol1)
	}

	// Corrupt/short/NaN weights trigger DecodeModel error & PredictFromBytes deterministic fallback.
	for _, bad := range [][]byte{nil, {}, []byte("badmagic"), embeddedDifficultyV1[:modelHeaderBytes]} {
		if _, decErr := DecodeModel(bad); decErr == nil {
			t.Fatalf("expected DecodeModel failure for len=%d", len(bad))
		}
		fb, pErr := PredictFromBytes(bad, Features{
			OwnedPathsCount:    5,
			TouchesGoFiles:     true,
			ReadOnly:           false,
			EstimatedLOCBucket: 3,
		})
		if pErr != nil {
			t.Fatalf("PredictFromBytes unexpected error: %v", pErr)
		}
		if !fb.FallbackUsed || !fb.PredictedCompileHeavy || fb.Tier == "" {
			t.Fatalf("expected valid deterministic fallback, got %+v", fb)
		}

		// Verify read_only invariant still holds in fallback mode.
		fbRO, _ := PredictFromBytes(bad, Features{
			OwnedPathsCount: 8,
			TouchesGoFiles:  true,
			ReadOnly:        true,
		})
		if fbRO.PredictedCompileHeavy || fbRO.SplitCandidate || fbRO.DurationBucket == DurationHeavy {
			t.Fatalf("fallback violated read_only invariant: %+v", fbRO)
		}
	}

	// NaN inside float tensor must be rejected on DecodeModel.
	corruptNaN := append([]byte(nil), embeddedDifficultyV1...)
	corruptNaN[modelHeaderBytes] = 0xff
	corruptNaN[modelHeaderBytes+1] = 0xff
	corruptNaN[modelHeaderBytes+2] = 0xff
	corruptNaN[modelHeaderBytes+3] = 0x7f
	if _, err := DecodeModel(corruptNaN); err == nil {
		t.Fatal("expected DecodeModel to reject NaN weight")
	}
}

func TestNoUnsafeOrCgoImportsInDifficulty(t *testing.T) {
	t.Parallel()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") {
			continue
		}
		pf, err := parser.ParseFile(fset, e.Name(), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", e.Name(), err)
		}
		for _, imp := range pf.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if p == "unsafe" || p == "C" {
				t.Fatalf("%s imports forbidden %q", e.Name(), p)
			}
		}
	}
}

func BenchmarkPredict(b *testing.B) {
	f := Features{
		OwnedPathsCount:       5,
		DistinctSubreposCount: 3,
		EstimatedLOCBucket:    2,
		TouchesGoFiles:        true,
		TouchesTests:          true,
		DepFanIn:              2,
		DepFanOut:             3,
		IsArticulationPoint:   true,
		GraphDepth:            2,
		DDPPrior:              1,
		RepoMedianCompileMS:   35000,
		RepoReworkRate:        0.25,
		PathChurnRate:         0.35,
		PeerDirtyOverlapCount: 1,
		WitnessCount:          2,
	}
	// Warm embedded model sync.Once before timing inference.
	if _, err := Predict(f); err != nil {
		b.Fatalf("warm Predict: %v", err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := Predict(f)
		if err != nil || res.Tier == "" {
			b.Fatalf("Predict failed: %v %+v", err, res)
		}
	}
}
