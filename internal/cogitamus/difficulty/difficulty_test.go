package difficulty

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"go/parser"
	"go/token"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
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

func testSHA256Hex(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func buildCustomDifficultyWeights(t *testing.T, scoreBias float32) []byte {
	t.Helper()
	base, err := DecodeModel(embeddedDifficultyV1)
	if err != nil {
		t.Fatalf("DecodeModel embedded: %v", err)
	}
	clone := &Model{
		InDim:  base.InDim,
		H1Dim:  base.H1Dim,
		H2Dim:  base.H2Dim,
		W1:     append([]float32(nil), base.W1...),
		B1:     append([]float32(nil), base.B1...),
		W2:     append([]float32(nil), base.W2...),
		B2:     append([]float32(nil), base.B2...),
		WScore: append([]float32(nil), base.WScore...),
		BScore: [1]float32{scoreBias},
		WTier:  append([]float32(nil), base.WTier...),
		BTier:  base.BTier,
		WHeavy: append([]float32(nil), base.WHeavy...),
		BHeavy: base.BHeavy,
		WDur:   append([]float32(nil), base.WDur...),
		BDur:   base.BDur,
		WSplit: append([]float32(nil), base.WSplit...),
		BSplit: base.BSplit,
	}
	raw, err := EncodeModel(clone)
	if err != nil {
		t.Fatalf("EncodeModel clone: %v", err)
	}
	return raw
}

func writeSignedDifficultyManifest(t *testing.T, dir string, priv ed25519.PrivateKey, keyID string, now int64, raw []byte) {
	t.Helper()
	m := overlay.F32Manifest{
		F32ManifestPayload: overlay.F32ManifestPayload{
			SchemaVersion: overlay.F32ManifestSchemaVersion,
			Source:        overlay.SourceSignedLocalOverlay,
			KeyID:         keyID,
			Models: []overlay.F32ManifestEntry{
				{
					Name:    RuntimeModelFilename,
					SHA256:  testSHA256Hex(raw),
					Bytes:   int64(len(raw)),
					Version: "override-v1",
				},
			},
			CreatedAtUnix: now,
			ExpiresAtUnix: now + 3600,
		},
	}
	if err := overlay.SignF32Manifest(&m, priv, keyID); err != nil {
		t.Fatalf("SignF32Manifest: %v", err)
	}
	manBytes, err := m.CanonicalBytes()
	if err != nil {
		t.Fatalf("CanonicalBytes: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, overlay.F32ManifestFileName), manBytes, 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
}

func TestRuntimeOverrideSignedKillSwitchFailuresAndConcurrentSIGHUP(t *testing.T) {
	t.Cleanup(func() {
		overlay.SetActive(nil)
		_, _ = Reload(overlay.WithForceBuiltin(true))
		_, _ = Reload()
	})

	dir := t.TempDir()
	t.Setenv(overlay.EnvModelDir, dir)
	t.Setenv(overlay.EnvModelPins, "")
	t.Setenv(overlay.EnvModelPinSHA256, "")

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	_, wrongPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey wrong: %v", err)
	}
	now := time.Now().Unix()

	// Construct valid override weights with strong positive score bias so score shifts noticeably.
	highRaw := buildCustomDifficultyWeights(t, 6.0)
	lowRaw := buildCustomDifficultyWeights(t, -6.0)
	modelPath := filepath.Join(dir, RuntimeModelFilename)
	if err := os.WriteFile(modelPath, highRaw, 0o600); err != nil {
		t.Fatalf("write override: %v", err)
	}
	writeSignedDifficultyManifest(t, dir, priv, "ops-diff-1", now, highRaw)

	// 1. Valid signed override loads and affects predictions + ModelID.
	st, err := Reload(overlay.WithTrustedKey("ops-diff-1", pub), overlay.WithNowUnix(now))
	if err != nil {
		t.Fatalf("Reload valid override: %v", err)
	}
	if !st.UsingOverride || !st.Signed || !st.Verified || st.SHA256 != testSHA256Hex(highRaw) {
		t.Fatalf("unexpected override status: %+v", st)
	}
	if ModelSHA256() != testSHA256Hex(highRaw) || ModelSHA256() == EmbeddedModelSHA256() {
		t.Fatalf("ModelSHA256 did not switch to override: got=%s emb=%s", ModelSHA256(), EmbeddedModelSHA256())
	}
	probe := Features{OwnedPathsCount: 1, DistinctSubreposCount: 1, ReadOnly: false}
	highRes, err := Predict(probe)
	if err != nil || highRes.FallbackUsed || highRes.ModelID != ModelID() || highRes.DifficultyScore < 90 {
		t.Fatalf("expected high-biased override prediction, got %+v err=%v", highRes, err)
	}

	// 2. Builtin kill-switch forces immediate fallback to embedded weights.
	t.Setenv(overlay.EnvModelDir, "builtin")
	stBuiltin, err := Reload(overlay.WithTrustedKey("ops-diff-1", pub), overlay.WithNowUnix(now))
	if err != nil || stBuiltin.UsingOverride || stBuiltin.FallbackReason != "forced_builtin" {
		t.Fatalf("expected forced_builtin fallback, got st=%+v err=%v", stBuiltin, err)
	}
	if ModelSHA256() != EmbeddedModelSHA256() {
		t.Fatalf("expected embedded sha after builtin kill-switch")
	}
	t.Setenv(overlay.EnvModelDir, dir)

	// 3. Symlink rejection falls back cleanly to embedded weights.
	outsidePath := filepath.Join(t.TempDir(), "outside.f32")
	if err := os.WriteFile(outsidePath, highRaw, 0o600); err != nil {
		t.Fatalf("write outside: %v", err)
	}
	_ = os.Remove(modelPath)
	if err := os.Symlink(outsidePath, modelPath); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}
	if stSym, err := Reload(overlay.WithTrustedKey("ops-diff-1", pub), overlay.WithNowUnix(now)); !errors.Is(err, overlay.ErrSymlinkRejected) || stSym.UsingOverride || ModelSHA256() != EmbeddedModelSHA256() {
		t.Fatalf("expected symlink fallback: st=%+v err=%v", stSym, err)
	}
	_ = os.Remove(modelPath)
	if err := os.WriteFile(modelPath, highRaw, 0o600); err != nil {
		t.Fatalf("restore modelPath: %v", err)
	}

	// 4. Hash mismatch rejection falls back to embedded.
	if err := os.WriteFile(modelPath, lowRaw, 0o600); err != nil {
		t.Fatalf("write mismatched model: %v", err)
	}
	if stHash, err := Reload(overlay.WithTrustedKey("ops-diff-1", pub), overlay.WithNowUnix(now)); !errors.Is(err, overlay.ErrInvalidBundle) || stHash.UsingOverride || ModelSHA256() != EmbeddedModelSHA256() {
		t.Fatalf("expected hash mismatch fallback: st=%+v err=%v", stHash, err)
	}

	// 5. Bad Ed25519 signature rejection falls back to embedded.
	writeSignedDifficultyManifest(t, dir, wrongPriv, "ops-diff-1", now, lowRaw)
	if stSig, err := Reload(overlay.WithTrustedKey("ops-diff-1", pub), overlay.WithNowUnix(now)); !errors.Is(err, overlay.ErrUntrustedBundle) || stSig.UsingOverride || ModelSHA256() != EmbeddedModelSHA256() {
		t.Fatalf("expected signature rejection fallback: st=%+v err=%v", stSig, err)
	}

	// 6. DecodeModel rejection on validly pinned/signed corrupt .f32 weights falls back to embedded.
	badMagic := []byte("BADMAGIC-CORRUPT-F32-PAYLOAD")
	writeSignedDifficultyManifest(t, dir, priv, "ops-diff-1", now, badMagic)
	if err := os.WriteFile(modelPath, badMagic, 0o600); err != nil {
		t.Fatalf("write badMagic: %v", err)
	}
	if stDec, err := Reload(overlay.WithTrustedKey("ops-diff-1", pub), overlay.WithNowUnix(now)); !errors.Is(err, ErrInvalidWeights) || stDec.UsingOverride || stDec.FallbackReason != "decode_invalid" || ModelSHA256() != EmbeddedModelSHA256() {
		t.Fatalf("expected DecodeModel rejection fallback: st=%+v err=%v", stDec, err)
	}

	// 7. Concurrent readers + SIGHUP hot-reload swap from highRaw -> lowRaw under -race.
	if err := os.WriteFile(modelPath, highRaw, 0o600); err != nil {
		t.Fatalf("write highRaw: %v", err)
	}
	writeSignedDifficultyManifest(t, dir, priv, "ops-diff-1", now, highRaw)
	if _, err := Reload(overlay.WithTrustedKey("ops-diff-1", pub), overlay.WithNowUnix(now)); err != nil {
		t.Fatalf("Reload highRaw: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hupDone := make(chan error, 4)
	go overlay.WatchF32SIGHUP(ctx, func(_ []overlay.F32LoadStatus, rErr error) {
		hupDone <- rErr
	}, overlay.WithTrustedKey("ops-diff-1", pub))

	// Give signal.Notify a moment to register before sending SIGHUP.
	time.Sleep(25 * time.Millisecond)

	if err := os.WriteFile(modelPath, lowRaw, 0o600); err != nil {
		t.Fatalf("write lowRaw: %v", err)
	}
	writeSignedDifficultyManifest(t, dir, priv, "ops-diff-1", time.Now().Unix(), lowRaw)

	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 40; j++ {
				res, pErr := Predict(probe)
				if pErr != nil || res.Tier == "" || res.ModelID == "" {
					t.Errorf("concurrent Predict failed: res=%+v err=%v", res, pErr)
					return
				}
				_ = RuntimeStatus()
				_ = ModelID()
			}
		}()
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatalf("send SIGHUP: %v", err)
	}
	select {
	case rErr := <-hupDone:
		if rErr != nil {
			t.Fatalf("SIGHUP reload error: %v", rErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for SIGHUP reload")
	}
	wg.Wait()

	lowRes, err := Predict(probe)
	if err != nil || lowRes.DifficultyScore > 10 || ModelSHA256() != testSHA256Hex(lowRaw) {
		t.Fatalf("expected low-biased override after SIGHUP, got %+v sha=%s", lowRes, ModelSHA256())
	}
}
