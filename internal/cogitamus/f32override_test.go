package cogitamus

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/difficulty"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
)

func testF32SHA256(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func cloneWithTweakedLastFloat32(t *testing.T, src []byte, delta float32) []byte {
	t.Helper()
	if len(src) < 4 {
		t.Fatalf("short checkpoint %d bytes", len(src))
	}
	out := append([]byte(nil), src...)
	off := len(out) - 4
	v := math.Float32frombits(binary.LittleEndian.Uint32(out[off:]))
	binary.LittleEndian.PutUint32(out[off:], math.Float32bits(v+delta))
	return out
}

func writeSignedRuntimeDirManifest(t *testing.T, dir string, priv ed25519.PrivateKey, keyID string, now int64, files map[string][]byte) {
	t.Helper()
	entries := make([]overlay.F32ManifestEntry, 0, len(files))
	for name, raw := range files {
		if err := os.WriteFile(filepath.Join(dir, name), raw, 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		entries = append(entries, overlay.F32ManifestEntry{
			Name:    name,
			SHA256:  testF32SHA256(raw),
			Bytes:   int64(len(raw)),
			Version: "test-v1",
		})
	}
	m := overlay.F32Manifest{
		F32ManifestPayload: overlay.F32ManifestPayload{
			SchemaVersion: overlay.F32ManifestSchemaVersion,
			Source:        overlay.SourceSignedLocalOverlay,
			KeyID:         keyID,
			Models:        entries,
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

func TestRuntimeF32OverridesAllModelsAndDefaultHomeResolution(t *testing.T) {
	t.Cleanup(func() {
		overlay.SetActive(nil)
		_, _ = ReloadRuntimeModels(overlay.WithForceBuiltin(true))
		_, _ = ReloadRuntimeModels()
	})

	homeDir := t.TempDir()
	t.Setenv("HOME", homeDir)
	t.Setenv(overlay.EnvModelDir, "")
	t.Setenv(overlay.EnvModelPins, "")
	t.Setenv(overlay.EnvModelPinSHA256, "")
	t.Setenv(overlay.EnvOverlayPath, "")

	defaultModelsDir := filepath.Join(homeDir, ".config", "nectere", "models")
	if err := os.MkdirAll(defaultModelsDir, 0o700); err != nil {
		t.Fatalf("mkdir default models dir: %v", err)
	}

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	now := time.Now().Unix()

	origGraphID := GraphModelID()
	origPlanID := PlanModelID()
	origAdmID := ContextAdmissionModelID()
	origValID := ContextValueModelID()
	origTapID := ContextTaperModelID()
	origResID := ContextRestoreModelID()
	origAffID := ContextAffinityModelID()
	origArbID := ContextArbiterV2ModelID()

	files := map[string][]byte{
		"graph.f32":                cloneWithTweakedLastFloat32(t, graphCheckpoint, 0.001),
		"plan.f32":                 cloneWithTweakedLastFloat32(t, planCheckpoint, 0.001),
		"context_admission_v1.f32": cloneWithTweakedLastFloat32(t, contextAdmissionCheckpoint, 0.001),
		"context_value_v1.f32":     cloneWithTweakedLastFloat32(t, contextValueCheckpoint, 0.001),
		"context_taper_v1.f32":     cloneWithTweakedLastFloat32(t, contextTaperCheckpoint, 0.001),
		"context_restore_v1.f32":   cloneWithTweakedLastFloat32(t, contextRestoreCheckpoint, 0.001),
		"context_affinity_v1.f32":  cloneWithTweakedLastFloat32(t, contextAffinityCheckpoint, 0.001),
		"context_arbiter_v2.f32":   cloneWithTweakedLastFloat32(t, contextArbiterV2Checkpoint, 0.001),
	}
	writeSignedRuntimeDirManifest(t, defaultModelsDir, priv, "home-ops-1", now, files)

	// Reload through overlay.Reload("", ...) just as dag-runner does at startup/SIGHUP.
	_, err = overlay.Reload("", overlay.WithTrustedKey("home-ops-1", pub), overlay.WithNowUnix(now))
	if err != nil {
		t.Fatalf("overlay.Reload with default ~/.config/nectere/models failed: %v", err)
	}

	for _, st := range RuntimeModelStatuses() {
		if !st.UsingOverride || !st.Signed || !st.Verified {
			t.Fatalf("model %s not loaded from runtime override: %+v", st.ModelName, st)
		}
		rawSt, _ := json.Marshal(st)
		if strings.Contains(string(rawSt), homeDir) || strings.Contains(string(rawSt), "/") {
			t.Fatalf("redacted status leaked path: %s", rawSt)
		}
	}

	if GraphModelID() == origGraphID || PlanModelID() == origPlanID ||
		ContextAdmissionModelID() == origAdmID || ContextValueModelID() == origValID ||
		ContextTaperModelID() == origTapID || ContextRestoreModelID() == origResID ||
		ContextAffinityModelID() == origAffID || ContextArbiterV2ModelID() == origArbID {
		t.Fatal("expected all active model IDs to update after override load")
	}

	// Verify inference paths continue functioning cleanly on overridden models.
	if tasks, err := Plan("Design a clean sensor protocol"); err != nil || len(tasks) < 2 {
		t.Fatalf("Plan with overridden weights failed: tasks=%v err=%v", tasks, err)
	}
	if _, err := ContextAdmission(ContextAdmissionInput{Kind: ContextAdmissionKindBuildOK, SizeBin: 2, HasValidRef: true, Allowlisted: true}); err != nil {
		t.Fatalf("ContextAdmission with overridden weights failed: %v", err)
	}
}

func buildSyntheticGraphF32(vocabLine, headerLine string, allowed []byte, inputWords int, numTokens int) []byte {
	return buildSyntheticGraphF32WithWeights(vocabLine, headerLine, allowed, inputWords, numTokens, 1.0, 1.0, 1.0, 1.0)
}

func buildSyntheticGraphF32WithWeights(vocabLine, headerLine string, allowed []byte, inputWords, numTokens int, inputVal, biasVal, outputVal, scoreVal float32) []byte {
	var buf bytes.Buffer
	buf.WriteString(vocabLine)
	buf.WriteByte('\n')
	buf.WriteString(headerLine)
	buf.WriteByte('\n')
	buf.Write(allowed)
	inputDim := int(roleCount) + inputWords + numTokens + 12
	writeFloatN := func(v float32, count int) {
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], math.Float32bits(v))
		for i := 0; i < count; i++ {
			buf.Write(b[:])
		}
	}
	writeFloatN(inputVal, 64*inputDim)
	writeFloatN(biasVal, 64)
	writeFloatN(outputVal, numTokens*64)
	writeFloatN(scoreVal, numTokens)
	return buf.Bytes()
}

func TestRuntimeF32RejectsCorruptDecodeSymlinkHashSigAndFallsBack(t *testing.T) {
	t.Cleanup(func() {
		overlay.SetActive(nil)
		_, _ = ReloadRuntimeModels(overlay.WithForceBuiltin(true))
		_, _ = ReloadRuntimeModels()
	})

	dir := t.TempDir()
	t.Setenv(overlay.EnvModelDir, dir)
	t.Setenv(overlay.EnvModelPins, "")
	t.Setenv(overlay.EnvModelPinSHA256, "")
	t.Setenv(overlay.EnvOverlayPath, "")

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	_, otherPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey other: %v", err)
	}
	now := time.Now().Unix()

	origPlanID := PlanModelID()
	origGraphID := GraphModelID()
	origAdmID := ContextAdmissionModelID()

	// 1. DecodeModel structural rejection on graph.f32 (unknown action token in header)
	// even with valid Ed25519 signature -> must not panic and must keep embedded weights.
	badGraph := bytes.Replace(graphCheckpoint, []byte("+clarify"), []byte("+unknown_action_xyz"), 1)
	if bytes.Equal(badGraph, graphCheckpoint) {
		t.Fatal("failed to construct invalid action token graph fixture")
	}
	badPlan := []byte("ALPHA BETA\nnot-enough-weight-bytes")
	badAdm := make([]byte, len(contextAdmissionCheckpoint))
	copy(badAdm, contextAdmissionCheckpoint)
	binary.LittleEndian.PutUint32(badAdm[:4], math.Float32bits(float32(math.NaN())))

	writeSignedRuntimeDirManifest(t, dir, priv, "ops-k1", now, map[string][]byte{
		"graph.f32":                badGraph,
		"plan.f32":                 badPlan,
		"context_admission_v1.f32": badAdm,
	})
	sts, err := ReloadRuntimeModels(overlay.WithTrustedKey("ops-k1", pub), overlay.WithNowUnix(now))
	if err == nil {
		t.Fatal("expected decode errors for invalid graph/plan/context_admission checkpoints")
	}
	for _, st := range sts {
		if st.ModelName == "graph.f32" || st.ModelName == "plan.f32" || st.ModelName == "context_admission_v1.f32" {
			if st.UsingOverride || st.FallbackReason != "decode_invalid" {
				t.Fatalf("expected decode_invalid fallback for %s, got %+v", st.ModelName, st)
			}
		}
	}
	if GraphModelID() != origGraphID || PlanModelID() != origPlanID || ContextAdmissionModelID() != origAdmID {
		t.Fatal("model IDs did not stay on embedded baseline after decode failure")
	}

	// 1b. Duplicate vocab words in signed graph.f32 must be rejected as decode_invalid
	// without causing an out-of-bounds panic in Plan("dup").
	dupVocab := "@missing @pair @reviewlist @team" + strings.Repeat(" dup", 20)
	dupAllowed := make([]byte, (2+1)*2)
	dupAllowed[2*2+0] = 1
	dupGraph := buildSyntheticGraphF32(dupVocab, ".scope stop", dupAllowed, 5, 2)
	writeSignedRuntimeDirManifest(t, dir, priv, "ops-k1", now, map[string][]byte{
		"graph.f32": dupGraph,
	})
	sts, err = ReloadRuntimeModels(overlay.WithTrustedKey("ops-k1", pub), overlay.WithNowUnix(now))
	if err == nil {
		t.Fatal("expected decode error for duplicate vocab graph.f32")
	}
	for _, st := range sts {
		if st.ModelName == "graph.f32" {
			if st.UsingOverride || st.FallbackReason != "decode_invalid" {
				t.Fatalf("expected decode_invalid for duplicate vocab graph.f32, got %+v", st)
			}
		}
	}
	if GraphModelID() != origGraphID {
		t.Fatal("graph model ID changed after duplicate vocab rejection")
	}
	if tasks, planErr := Plan("dup"); planErr != nil || len(tasks) == 0 {
		t.Fatalf("Plan(\"dup\") failed after fallback: tasks=%v err=%v", tasks, planErr)
	}

	// 1c. Isolated invalid start-row transitions: enable valid root '.scope' (col 0),
	// disable 'stop' (col 2), and enable exactly one illegal non-root start edge (col 1)
	// per case ('^', '>', '=', '+'). Each must reject as decode_invalid without panicking.
	for _, badEdge := range []string{"^design", ">design", "=design", "+synthesize"} {
		badStartAllowed := make([]byte, (3+1)*3)
		for prev := 0; prev < 3; prev++ {
			badStartAllowed[prev*3+0] = 1
			badStartAllowed[prev*3+1] = 1
			badStartAllowed[prev*3+2] = 1
		}
		badStartAllowed[3*3+0] = 1 // valid root '.scope'
		badStartAllowed[3*3+1] = 1 // single illegal non-root start edge
		badStartAllowed[3*3+2] = 0 // start-stop disabled
		badStartGraph := buildSyntheticGraphF32("@missing @pair @reviewlist @team", ".scope "+badEdge+" stop", badStartAllowed, 4, 3)
		writeSignedRuntimeDirManifest(t, dir, priv, "ops-k1", now, map[string][]byte{
			"graph.f32": badStartGraph,
		})
		sts, err = ReloadRuntimeModels(overlay.WithTrustedKey("ops-k1", pub), overlay.WithNowUnix(now))
		if err == nil {
			t.Fatalf("expected decode error for invalid start-row transition %q", badEdge)
		}
		for _, st := range sts {
			if st.ModelName == "graph.f32" {
				if st.UsingOverride || st.FallbackReason != "decode_invalid" {
					t.Fatalf("edge %q: expected decode_invalid for invalid start-row graph.f32, got %+v", badEdge, st)
				}
			}
		}
		if GraphModelID() != origGraphID {
			t.Fatalf("graph model ID changed after invalid start-row rejection for %q", badEdge)
		}
	}
	if tasks, planErr := Plan("Design something"); planErr != nil || len(tasks) == 0 {
		t.Fatalf("Plan failed after invalid start-row fallback: tasks=%v err=%v", tasks, planErr)
	}

	// 1d. Duplicate header token in signed graph.f32 must return decode_invalid
	// without causing matrix index mismatch or panics.
	dupHdrAllowed := make([]byte, (3+1)*3)
	dupHdrAllowed[3*3+0] = 1
	dupHdrGraph := buildSyntheticGraphF32("@missing @pair @reviewlist @team", ".scope .scope stop", dupHdrAllowed, 4, 3)
	writeSignedRuntimeDirManifest(t, dir, priv, "ops-k1", now, map[string][]byte{
		"graph.f32": dupHdrGraph,
	})
	sts, err = ReloadRuntimeModels(overlay.WithTrustedKey("ops-k1", pub), overlay.WithNowUnix(now))
	if err == nil {
		t.Fatal("expected decode error for duplicate header token graph.f32")
	}
	for _, st := range sts {
		if st.ModelName == "graph.f32" {
			if st.UsingOverride || st.FallbackReason != "decode_invalid" {
				t.Fatalf("expected decode_invalid for duplicate header token graph.f32, got %+v", st)
			}
		}
	}
	if GraphModelID() != origGraphID {
		t.Fatal("graph model ID changed after duplicate header token rejection")
	}

	// 1e. Start-row allowing 'stop' (or lacking any root '.') must be rejected
	// as decode_invalid so decode() cannot emit zero actions.
	stopStartAllowed := make([]byte, (2+1)*2)
	stopStartAllowed[2*2+0] = 1 // valid root '.scope'
	stopStartAllowed[2*2+1] = 1 // 'stop' allowed on start row must still fail
	stopStartGraph := buildSyntheticGraphF32("@missing @pair @reviewlist @team", ".scope stop", stopStartAllowed, 4, 2)
	writeSignedRuntimeDirManifest(t, dir, priv, "ops-k1", now, map[string][]byte{
		"graph.f32": stopStartGraph,
	})
	sts, err = ReloadRuntimeModels(overlay.WithTrustedKey("ops-k1", pub), overlay.WithNowUnix(now))
	if err == nil {
		t.Fatal("expected decode error for start-row stop transition graph.f32")
	}
	for _, st := range sts {
		if st.ModelName == "graph.f32" {
			if st.UsingOverride || st.FallbackReason != "decode_invalid" {
				t.Fatalf("expected decode_invalid for start-row stop graph.f32, got %+v", st)
			}
		}
	}
	if GraphModelID() != origGraphID {
		t.Fatal("graph model ID changed after start-row stop rejection")
	}

	// 1f. Duplicate vocab entry in signed plan.f32 must be rejected as decode_invalid.
	var dupPlanBuf bytes.Buffer
	dupPlanBuf.WriteString("design Design\n")
	planFloatCount := 2*16 + int(roleCount)*16 + int(roleCount) + 16*(2*int(roleCount)+1) + 16 + 2*16 + 2
	var pf [4]byte
	binary.LittleEndian.PutUint32(pf[:], math.Float32bits(1.0))
	for i := 0; i < planFloatCount; i++ {
		dupPlanBuf.Write(pf[:])
	}
	writeSignedRuntimeDirManifest(t, dir, priv, "ops-k1", now, map[string][]byte{
		"plan.f32": dupPlanBuf.Bytes(),
	})
	sts, err = ReloadRuntimeModels(overlay.WithTrustedKey("ops-k1", pub), overlay.WithNowUnix(now))
	if err == nil {
		t.Fatal("expected decode error for duplicate vocab plan.f32")
	}
	for _, st := range sts {
		if st.ModelName == "plan.f32" {
			if st.UsingOverride || st.FallbackReason != "decode_invalid" {
				t.Fatalf("expected decode_invalid for duplicate vocab plan.f32, got %+v", st)
			}
		}
	}
	if PlanModelID() != origPlanID {
		t.Fatal("plan model ID changed after duplicate vocab rejection")
	}
	if tasks, planErr := Plan("Design something"); planErr != nil || len(tasks) == 0 {
		t.Fatalf("Plan failed after invalid plan.f32 fallback: tasks=%v err=%v", tasks, planErr)
	}

	// 1g. graphDeps must safely return nil without panicking on empty or invalid edges/tasks.
	for _, tc := range []struct {
		tok   string
		tasks []PlanTask
		final bool
	}{
		{"", nil, false},
		{"?invalid", []PlanTask{{Name: "t1"}}, false},
		{"^design", nil, false},
		{">design", nil, false},
		{"=design", nil, false},
	} {
		if deps := graphDeps(tc.tok, tc.tasks, nil, tc.final); deps != nil {
			t.Fatalf("expected nil deps for %+v, got %v", tc, deps)
		}
	}

	// 2. Builtin kill-switch on valid signed override.
	validPlan := cloneWithTweakedLastFloat32(t, planCheckpoint, 0.002)
	writeSignedRuntimeDirManifest(t, dir, priv, "ops-k1", now, map[string][]byte{
		"plan.f32": validPlan,
	})
	t.Setenv(overlay.EnvModelDir, "builtin")
	sts, err = ReloadRuntimeModels(overlay.WithTrustedKey("ops-k1", pub), overlay.WithNowUnix(now))
	if err != nil {
		t.Fatalf("builtin kill-switch should succeed with embedded fallback, got err=%v", err)
	}
	for _, st := range sts {
		if st.UsingOverride || st.FallbackReason != "forced_builtin" {
			t.Fatalf("expected forced_builtin for %s, got %+v", st.ModelName, st)
		}
	}
	t.Setenv(overlay.EnvModelDir, dir)

	// 3. Symlinked plan.f32 fails closed with ErrSymlinkRejected.
	planTarget := filepath.Join(t.TempDir(), "real-plan.f32")
	if err := os.WriteFile(planTarget, validPlan, 0o600); err != nil {
		t.Fatalf("write planTarget: %v", err)
	}
	planPath := filepath.Join(dir, "plan.f32")
	_ = os.Remove(planPath)
	if err := os.Symlink(planTarget, planPath); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}
	if _, err := ReloadRuntimeModels(overlay.WithTrustedKey("ops-k1", pub), overlay.WithNowUnix(now)); !errors.Is(err, overlay.ErrSymlinkRejected) {
		t.Fatalf("expected ErrSymlinkRejected for symlinked plan.f32, got %v", err)
	}
	_ = os.Remove(planPath)

	// 4. Bad signature fails closed with ErrUntrustedBundle.
	writeSignedRuntimeDirManifest(t, dir, otherPriv, "ops-k1", now, map[string][]byte{
		"plan.f32": validPlan,
	})
	if _, err := ReloadRuntimeModels(overlay.WithTrustedKey("ops-k1", pub), overlay.WithNowUnix(now)); !errors.Is(err, overlay.ErrUntrustedBundle) {
		t.Fatalf("expected ErrUntrustedBundle for untrusted manifest signature, got %v", err)
	}

	// 5. Hash mismatch fails closed with ErrInvalidBundle.
	writeSignedRuntimeDirManifest(t, dir, priv, "ops-k1", now, map[string][]byte{
		"plan.f32": validPlan,
	})
	if err := os.WriteFile(planPath, planCheckpoint, 0o600); err != nil {
		t.Fatalf("overwrite plan.f32: %v", err)
	}
	if _, err := ReloadRuntimeModels(overlay.WithTrustedKey("ops-k1", pub), overlay.WithNowUnix(now)); !errors.Is(err, overlay.ErrInvalidBundle) {
		t.Fatalf("expected ErrInvalidBundle on hash mismatch, got %v", err)
	}
}

func TestRuntimeF32ExtremeFiniteWeightsSafePlan(t *testing.T) {
	t.Cleanup(func() {
		overlay.SetActive(nil)
		_, _ = ReloadRuntimeModels(overlay.WithForceBuiltin(true))
		_, _ = ReloadRuntimeModels()
	})

	dir := t.TempDir()
	t.Setenv(overlay.EnvModelDir, dir)
	t.Setenv(overlay.EnvModelPins, "")
	t.Setenv(overlay.EnvModelPinSHA256, "")
	t.Setenv(overlay.EnvOverlayPath, "")

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	now := time.Now().Unix()
	origGraphID := GraphModelID()

	// Valid transition matrix: start row (3) allows only '.scope' (col 0);
	// non-start rows allow '.scope', '+synthesize', and 'stop'.
	validAllowed := make([]byte, (3+1)*3)
	for prev := 0; prev < 3; prev++ {
		validAllowed[prev*3+0] = 1
		validAllowed[prev*3+1] = 1
		validAllowed[prev*3+2] = 1
	}
	validAllowed[3*3+0] = 1

	for _, tc := range []struct {
		name                             string
		inVal, biasVal, outVal, scoreVal float32
	}{
		{"output-maxfloat32", 1.0, 2.0, math.MaxFloat32, math.MaxFloat32},
		{"input-maxfloat32", math.MaxFloat32, math.MaxFloat32, 1.0, 1.0},
	} {
		extremeGraph := buildSyntheticGraphF32WithWeights(
			"@missing @pair @reviewlist @team",
			".scope +synthesize stop",
			validAllowed,
			4,
			3,
			tc.inVal, tc.biasVal, tc.outVal, tc.scoreVal,
		)
		writeSignedRuntimeDirManifest(t, dir, priv, "ops-k1", now, map[string][]byte{
			"graph.f32": extremeGraph,
		})
		sts, err := ReloadRuntimeModels(overlay.WithTrustedKey("ops-k1", pub), overlay.WithNowUnix(now))
		if err != nil {
			t.Fatalf("%s: expected valid extreme-finite graph.f32 override to load, got err=%v", tc.name, err)
		}
		var loadedGraph bool
		for _, st := range sts {
			if st.ModelName == "graph.f32" {
				loadedGraph = true
				if !st.UsingOverride || st.FallbackReason != "" {
					t.Fatalf("%s: expected UsingOverride=true with empty fallback reason, got %+v", tc.name, st)
				}
			}
		}
		if !loadedGraph || GraphModelID() == origGraphID {
			t.Fatalf("%s: expected active graph.f32 override (loaded=%v id=%q orig=%q)", tc.name, loadedGraph, GraphModelID(), origGraphID)
		}
		tasks, planErr := Plan("Design something")
		if planErr != nil || len(tasks) < 2 {
			t.Fatalf("%s: Plan failed under extreme-finite weights: tasks=%v err=%v", tc.name, tasks, planErr)
		}
	}
}

func TestConcurrentSIGHUPHotReloadAcrossDifficultyAndSiblingModels(t *testing.T) {
	t.Cleanup(func() {
		overlay.SetActive(nil)
		_, _ = ReloadRuntimeModels(overlay.WithForceBuiltin(true))
		_, _ = ReloadRuntimeModels()
	})

	dir := t.TempDir()
	t.Setenv(overlay.EnvModelDir, dir)
	t.Setenv(overlay.EnvModelPins, "")
	t.Setenv(overlay.EnvModelPinSHA256, "")
	t.Setenv(overlay.EnvOverlayPath, "")

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	now := time.Now().Unix()

	// Seed v1 weights (including difficulty_v1.f32 via difficulty package init hook).
	v1Adm := cloneWithTweakedLastFloat32(t, contextAdmissionCheckpoint, 0.001)
	v1Graph := cloneWithTweakedLastFloat32(t, graphCheckpoint, 0.001)
	v1Plan := cloneWithTweakedLastFloat32(t, planCheckpoint, 0.001)
	v1Diff, err := difficulty.DecodeModel(mustReadEmbeddedDifficultyForTest(t))
	if err != nil {
		t.Fatalf("DecodeModel embedded difficulty: %v", err)
	}
	v1Diff.BScore = [1]float32{3.0}
	v1DiffBytes, err := difficulty.EncodeModel(v1Diff)
	if err != nil {
		t.Fatalf("EncodeModel v1Diff: %v", err)
	}

	writeSignedRuntimeDirManifest(t, dir, priv, "sighup-key", now, map[string][]byte{
		"context_admission_v1.f32": v1Adm,
		"graph.f32":                v1Graph,
		"plan.f32":                 v1Plan,
		"difficulty_v1.f32":        v1DiffBytes,
	})
	if _, err := ReloadRuntimeModels(overlay.WithTrustedKey("sighup-key", pub), overlay.WithNowUnix(now)); err != nil {
		t.Fatalf("initial ReloadRuntimeModels: %v", err)
	}

	v2Adm := cloneWithTweakedLastFloat32(t, contextAdmissionCheckpoint, 0.002)
	v2DiffBytes := func() []byte {
		v1Diff.BScore = [1]float32{-4.0}
		b, e := difficulty.EncodeModel(v1Diff)
		if e != nil {
			t.Fatalf("EncodeModel v2Diff: %v", e)
		}
		return b
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reloaded := make(chan error, 4)
	go WatchRuntimeModelsSIGHUP(ctx, func(_ []overlay.F32LoadStatus, rErr error) {
		reloaded <- rErr
	}, overlay.WithTrustedKey("sighup-key", pub))

	time.Sleep(25 * time.Millisecond)

	// Stage v2 weights on disk and send SIGHUP while concurrent goroutines run inference.
	writeSignedRuntimeDirManifest(t, dir, priv, "sighup-key", time.Now().Unix(), map[string][]byte{
		"context_admission_v1.f32": v2Adm,
		"graph.f32":                v1Graph,
		"plan.f32":                 v1Plan,
		"difficulty_v1.f32":        v2DiffBytes,
	})

	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				if _, pErr := Plan("Inspect sensor telemetry and summarize findings"); pErr != nil {
					t.Errorf("concurrent Plan failed: %v", pErr)
					return
				}
				if _, aErr := ContextAdmission(ContextAdmissionInput{Kind: ContextAdmissionKindBuildOK, SizeBin: 2, HasValidRef: true, Allowlisted: true}); aErr != nil {
					t.Errorf("concurrent ContextAdmission failed: %v", aErr)
					return
				}
				if _, dErr := difficulty.Predict(difficulty.Features{OwnedPathsCount: 2, DistinctSubreposCount: 1, TouchesGoFiles: true}); dErr != nil {
					t.Errorf("concurrent difficulty.Predict failed: %v", dErr)
					return
				}
				_ = RuntimeModelStatuses()
			}
		}()
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatalf("send SIGHUP: %v", err)
	}
	select {
	case rErr := <-reloaded:
		if rErr != nil {
			t.Fatalf("SIGHUP ReloadRuntimeModels error: %v", rErr)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for SIGHUP reload")
	}
	wg.Wait()

	if got := ContextAdmissionModelID(); got == "" || ContextAdmissionSlotStatusSHA(t) != testF32SHA256(v2Adm) {
		t.Fatalf("ContextAdmission did not hot-reload to v2: id=%s gotSHA=%s want=%s", got, ContextAdmissionSlotStatusSHA(t), testF32SHA256(v2Adm))
	}
	if difficulty.ModelSHA256() != testF32SHA256(v2DiffBytes) {
		t.Fatalf("difficulty did not hot-reload to v2: got=%s want=%s", difficulty.ModelSHA256(), testF32SHA256(v2DiffBytes))
	}
}

func ContextAdmissionSlotStatusSHA(t *testing.T) string {
	t.Helper()
	for _, st := range RuntimeModelStatuses() {
		if st.ModelName == "context_admission_v1.f32" {
			return st.SHA256
		}
	}
	t.Fatal("missing context_admission_v1.f32 status")
	return ""
}

func mustReadEmbeddedDifficultyForTest(t *testing.T) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("difficulty", "difficulty_v1.f32"))
	if err != nil {
		t.Fatalf("read embedded difficulty_v1.f32: %v", err)
	}
	return raw
}
