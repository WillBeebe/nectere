package experience

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

func mustEmbeddedBundle(t *testing.T) *startermemoria.StarterBundle {
	t.Helper()
	b, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	return b
}

func makeSignedReplacementBundle(
	t *testing.T,
	mutate func(*startermemoria.StarterBundle),
) (*startermemoria.StarterBundle, []byte, ed25519.PublicKey, string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	b := mustEmbeddedBundle(t)
	cp := *b
	cp.Source = startermemoria.SourceSignedLocal
	cp.BundleVersion = "2026.12.22-replacement-v2"
	cp.Duration[0] = [3]float64{0.15, 0.25, 0.60}
	if mutate != nil {
		mutate(&cp)
	}
	const keyID = "test-signer-k1"
	if err := cp.Sign(priv, keyID); err != nil {
		t.Fatalf("Sign: %v", err)
	}
	raw, err := cp.CanonicalBytes()
	if err != nil {
		t.Fatalf("CanonicalBytes: %v", err)
	}
	return &cp, raw, pub, keyID
}

func freshTimeForBundle(b *startermemoria.StarterBundle) time.Time {
	return time.Unix(b.CreatedAtUnix+3600, 0).UTC()
}

func TestLoadWithStarterAndForecastBlending(t *testing.T) {
	dir := t.TempDir()
	s := NewStore(dir)
	emb := mustEmbeddedBundle(t)
	now := freshTimeForBundle(emb)

	// 1. Cold start: existing Load/Forecast stays uniform; LoadWithStarter/ForecastWithStarter
	// uses embedded DurationStarter with strict Evidence == 0 (never inflated by w=12 or w=24).
	cold, err := LoadWithStarter(dir, "", StarterOptions{
		Blend: startermemoria.BlendConfig{PriorWeight: 24},
		Now:   now,
	})
	if err != nil {
		t.Fatalf("LoadWithStarter cold: %v", err)
	}
	legacy := cold.Forecast(0, 0)
	checkDistribution(t, legacy.Probabilities, [3]float64{1.0 / 3, 1.0 / 3, 1.0 / 3})
	if legacy.Evidence != 0 || legacy.Samples != 0 {
		t.Fatalf("legacy Forecast mutated: %+v", legacy)
	}

	sf := cold.ForecastWithStarter(0, 0)
	if !sf.UsedStarter || sf.Abstained || sf.AbstainReason != startermemoria.AbstainNone {
		t.Fatalf("expected active starter on cold start, got %+v", sf)
	}
	if sf.AdvisoryMode != startermemoria.ModeStarterActive {
		t.Fatalf("advisory_mode = %q, want %q", sf.AdvisoryMode, startermemoria.ModeStarterActive)
	}
	if sf.Evidence != 0 || sf.Samples != 0 || sf.MeetsMinEvidence(24) || sf.MeetsMinEvidence(1) {
		t.Fatalf("starter weight leaked into real Evidence: %+v", sf)
	}
	if sf.RequestedPriorWeight != 24 || sf.EffectivePriorWeight != 24 || sf.LocalTakeoverDecay != 1.0 {
		t.Fatalf("unexpected cold weights: req=%v eff=%v decay=%v", sf.RequestedPriorWeight, sf.EffectivePriorWeight, sf.LocalTakeoverDecay)
	}
	if sf.StarterDigest != startermemoria.EmbeddedBundleSHA256 {
		t.Fatalf("StarterDigest = %q, want %q", sf.StarterDigest, startermemoria.EmbeddedBundleSHA256)
	}
	checkDistribution(t, sf.Probabilities, emb.Duration[0])
	checkDistribution(t, sf.LocalProbabilities, legacy.Probabilities)

	// 2. Real local evidence == 23 with PriorWeight == 12 (nLocal + w = 35 >= 24):
	// f.Evidence MUST remain strictly 23 and NEVER satisfy Evidence >= 24!
	// Batch 1 (12 events): 12 slow outcomes in cell (0,0).
	// Batch 2 (12 events): 11 slow outcomes in cell (0,0) + 1 in cell (1,1) => cell (0,0) has exact 23 local obs.
	learn(t, s, "swarm-batch-1", observations(12, memoria.Event{A: 0, B: 0, Outcome: 2}))
	b2 := append(observations(11, memoria.Event{A: 0, B: 0, Outcome: 2}), memoria.Event{A: 1, B: 1, Outcome: 1})
	learn(t, s, "swarm-batch-2", b2)
	v23, err := memoria.Current(dir, Room)
	if err != nil || v23 == "" {
		t.Fatalf("memoria.Current: %q err=%v", v23, err)
	}

	// Compare shift-decay ON (default) vs shift-decay OFF (DisableShiftDecay: true) on shifted cell (0,0).
	// Starter row 0 is [0.72, 0.21, 0.07] (fast), whereas local is [0, 0, 23] (slow).
	mShiftOn, err := LoadWithStarter(dir, v23, StarterOptions{Now: now})
	if err != nil {
		t.Fatalf("LoadWithStarter shift on: %v", err)
	}
	mShiftOff, err := LoadWithStarter(dir, v23, StarterOptions{Now: now, DisableShiftDecay: true})
	if err != nil {
		t.Fatalf("LoadWithStarter shift off: %v", err)
	}

	fOn := mShiftOn.ForecastWithStarter(0, 0)
	fOff := mShiftOff.ForecastWithStarter(0, 0)

	// CRITICAL INVARIANT: both must report exact real local Evidence == 23 (< 24) and Samples == 24.
	for name, got := range map[string]StarterForecast{"shift_on": fOn, "shift_off": fOff} {
		if got.Evidence != 23 || got.Forecast.Evidence != 23 || got.Samples != 24 {
			t.Fatalf("%s violated real local evidence: Evidence=%d Samples=%d", name, got.Evidence, got.Samples)
		}
		if got.MeetsMinEvidence(24) {
			t.Fatalf("%s falsely satisfied MeetsMinEvidence(24) with only 23 real local observations", name)
		}
		if !got.MeetsMinEvidence(23) {
			t.Fatalf("%s failed MeetsMinEvidence(23) with 23 real local observations", name)
		}
		if got.RequestedPriorWeight != startermemoria.DefaultPriorWeight {
			t.Fatalf("%s RequestedPriorWeight=%v, want %v", name, got.RequestedPriorWeight, startermemoria.DefaultPriorWeight)
		}
	}

	// Shift-decay OFF: exact closed-form (c + 12*starter) / (23 + 12), ShiftGuardFactor == 1.
	if fOff.ShiftDecayEnabled || fOff.ShiftGuardFactor != 1.0 || fOff.EffectivePriorWeight != 12.0 {
		t.Fatalf("shift_off unexpected damping: %+v", fOff)
	}
	if fOff.AdvisoryMode != startermemoria.ModeStarterActive {
		t.Fatalf("shift_off advisory_mode = %q, want starter_active", fOff.AdvisoryMode)
	}
	wantOff := [3]float64{
		(0 + 12*emb.Duration[0][0]) / 35.0,
		(0 + 12*emb.Duration[0][1]) / 35.0,
		(23 + 12*emb.Duration[0][2]) / 35.0,
	}
	checkDistribution(t, fOff.Probabilities, wantOff)

	// Shift-decay ON: severe KL/TV regime shift damps wEff sharply so local slow distribution dominates.
	if !fOn.ShiftDecayEnabled || fOn.ShiftGuardFactor >= 0.25 || fOn.EffectivePriorWeight >= 3.0 {
		t.Fatalf("shift_on failed to damp shifted prior: guard=%v wEff=%v tv=%v kl=%v",
			fOn.ShiftGuardFactor, fOn.EffectivePriorWeight, fOn.TotalVariation, fOn.KLDivergence)
	}
	if fOn.AdvisoryMode != startermemoria.ModeShiftDamped {
		t.Fatalf("shift_on advisory_mode = %q, want shift_damped", fOn.AdvisoryMode)
	}
	if fOn.Probabilities[2] <= fOff.Probabilities[2] || fOn.Probabilities[2] < 0.90 {
		t.Fatalf("shift_on did not adapt faster to local shift: pOn[2]=%v pOff[2]=%v", fOn.Probabilities[2], fOff.Probabilities[2])
	}

	// Existing m.Forecast(0, 0) remains 100% identical to Load(dir, v23).Forecast(0, 0).
	plain, err := Load(dir, v23)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if mShiftOn.Forecast(0, 0) != plain.Forecast(0, 0) {
		t.Fatalf("LoadWithStarter altered legacy Forecast: got=%+v want=%+v", mShiftOn.Forecast(0, 0), plain.Forecast(0, 0))
	}

	// 3. Push cell (0,0) to >= 24 real local observations (non-shifted cell (2,2) with 24 slow obs).
	// Embedded starter row 8 = [0.08, 0.26, 0.66], aligned with slow obs -> ModeLocalTakeover!
	learn(t, s, "swarm-batch-3", observations(12, memoria.Event{A: 2, B: 2, Outcome: 2}))
	learn(t, s, "swarm-batch-4", observations(12, memoria.Event{A: 2, B: 2, Outcome: 2}))
	v24, err := memoria.Current(dir, Room)
	if err != nil {
		t.Fatalf("memoria.Current v24: %v", err)
	}
	m24, err := LoadWithStarter(dir, v24, StarterOptions{Now: now, DisableShiftDecay: true})
	if err != nil {
		t.Fatalf("LoadWithStarter v24: %v", err)
	}
	f24 := m24.ForecastWithStarter(2, 2)
	if f24.Evidence != 24 || !f24.MeetsMinEvidence(24) {
		t.Fatalf("expected Evidence==24 & MeetsMinEvidence(24), got %+v", f24)
	}
	if f24.AdvisoryMode != startermemoria.ModeLocalTakeover {
		t.Fatalf("advisory_mode = %q, want local_takeover", f24.AdvisoryMode)
	}

	// 4. Nil receiver and out-of-range context fail closed.
	var nilModel *Model
	if nf := nilModel.ForecastWithStarter(0, 0); !nf.Abstained || nf.UsedStarter || nf.PredictionIndex != -1 {
		t.Fatalf("nil Model should fail closed, got %+v", nf)
	}
	if bad := m24.ForecastWithStarter(-1, 3); !bad.Abstained || bad.UsedStarter || bad.PredictionIndex != -1 {
		t.Fatalf("out-of-range context should fail closed, got %+v", bad)
	}
}

func TestDualPinningAcrossRestartsAndReplacements(t *testing.T) {
	dir := t.TempDir()
	s := NewStore(dir)
	emb := mustEmbeddedBundle(t)
	now := freshTimeForBundle(emb)

	// 1. Cold root swarm pinned with embedded starter.
	coldM, coldPin, err := s.PinWithStarter("private-root/cold", StarterOptions{Now: now})
	if err != nil {
		t.Fatalf("PinWithStarter cold: %v", err)
	}
	if coldPin.LocalRoomSHA256 != "" || coldPin.StarterBundleSHA256 != startermemoria.EmbeddedBundleSHA256 {
		t.Fatalf("unexpected cold dual pin: %+v", coldPin)
	}
	coldF := coldM.ForecastWithStarter(0, 0)

	// 2. Publish local v1 (12 obs) and pin root v1 with embedded starter.
	learn(t, s, "private-root/train-1", observations(12, memoria.Event{A: 0, B: 0, Outcome: 0}))
	v1M, v1Pin, err := s.PinWithStarter("private-root/v1", StarterOptions{Now: now})
	if err != nil {
		t.Fatalf("PinWithStarter v1: %v", err)
	}
	if len(v1Pin.LocalRoomSHA256) != 64 || v1Pin.StarterBundleSHA256 != startermemoria.EmbeddedBundleSHA256 {
		t.Fatalf("unexpected v1 dual pin: %+v", v1Pin)
	}
	v1F := v1M.ForecastWithStarter(0, 0)

	// 3. Publish local v2 (12 more obs) and pin root v2 with a signed replacement starter bundle.
	learn(t, s, "private-root/train-2", observations(12, memoria.Event{A: 0, B: 0, Outcome: 2}))
	repBundle, _, pub, keyID := makeSignedReplacementBundle(t, nil)
	repDigest, err := repBundle.CanonicalBundleSHA256()
	if err != nil {
		t.Fatalf("CanonicalBundleSHA256: %v", err)
	}
	repOpts := StarterOptions{
		Bundle: repBundle,
		Blend: startermemoria.BlendConfig{
			Trust: startermemoria.TrustAnchor{
				TrustedKeys: map[string]ed25519.PublicKey{keyID: pub},
			},
		},
		Now: now,
	}
	v2M, v2Pin, err := s.PinWithStarter("private-root/v2-signed", repOpts)
	if err != nil {
		t.Fatalf("PinWithStarter v2-signed: %v", err)
	}
	if len(v2Pin.LocalRoomSHA256) != 64 || v2Pin.LocalRoomSHA256 == v1Pin.LocalRoomSHA256 {
		t.Fatalf("expected distinct local v2 room pin, got %+v", v2Pin)
	}
	if v2Pin.StarterBundleSHA256 != repDigest || !v2Pin.StarterSigned {
		t.Fatalf("unexpected signed replacement dual pin: %+v want digest=%s", v2Pin, repDigest)
	}
	v2F := v2M.ForecastWithStarter(0, 0)
	if !v2F.UsedStarter || v2F.StarterDigest != repDigest {
		t.Fatalf("signed replacement forecast did not activate: %+v", v2F)
	}

	// 4. Also pin a legacy root via Store.Pin (no starter).
	legacyM, err := s.Pin("private-root/legacy")
	if err != nil {
		t.Fatalf("legacy Pin: %v", err)
	}

	// 5. Simulate daemon restart + additional local learning (v3) after restart.
	s = NewStore(dir)
	learn(t, s, "private-root/train-3", observations(12, memoria.Event{A: 2, B: 2, Outcome: 1}))

	coldM2, coldPin2, err := s.PinWithStarter("private-root/cold", StarterOptions{Now: now})
	if err != nil {
		t.Fatalf("restart cold PinWithStarter: %v", err)
	}
	if coldPin2 != coldPin || coldM2.ForecastWithStarter(0, 0) != coldF {
		t.Fatalf("cold pin drifted across restart: pin=%+v forecast=%+v", coldPin2, coldM2.ForecastWithStarter(0, 0))
	}

	v1M2, v1Pin2, err := s.PinWithStarter("private-root/v1", StarterOptions{Now: now})
	if err != nil {
		t.Fatalf("restart v1 PinWithStarter: %v", err)
	}
	if v1Pin2 != v1Pin || v1M2.ForecastWithStarter(0, 0) != v1F {
		t.Fatalf("v1 pin drifted across restart: pin=%+v", v1Pin2)
	}

	// Legacy Store.Pin must read the DualPin record transparently and return exact v1 local model.
	v1Legacy, err := s.Pin("private-root/v1")
	if err != nil {
		t.Fatalf("legacy Pin on dual-pinned root: %v", err)
	}
	if v1Legacy.Forecast(0, 0) != v1M.Forecast(0, 0) {
		t.Fatalf("legacy Pin mismatch on dual-pinned root")
	}

	// Legacy-pinned root reopened via PinWithStarter must NOT retroactively enable starter mid-swarm.
	legacyReopen, legacyDP, err := s.PinWithStarter("private-root/legacy", StarterOptions{Now: now})
	if err != nil {
		t.Fatalf("PinWithStarter on legacy root: %v", err)
	}
	if legacyDP.LocalRoomSHA256 != legacyM.LocalVersion() || legacyDP.StarterBundleSHA256 != "" {
		t.Fatalf("unexpected legacy dual pin: %+v", legacyDP)
	}
	if lf := legacyReopen.ForecastWithStarter(0, 0); lf.UsedStarter || !lf.Abstained {
		t.Fatalf("legacy root retroactively activated starter: %+v", lf)
	}

	// Signed replacement root recovers identically across restart (including via raw canonical BundleJSON).
	v2M2, v2Pin2, err := s.PinWithStarter("private-root/v2-signed", repOpts)
	if err != nil {
		t.Fatalf("restart v2-signed PinWithStarter: %v", err)
	}
	if v2Pin2 != v2Pin || v2M2.ForecastWithStarter(0, 0) != v2F {
		t.Fatalf("v2-signed pin drifted across restart")
	}
	repJSON, err := repBundle.CanonicalBytes()
	if err != nil {
		t.Fatalf("CanonicalBytes: %v", err)
	}
	v2JSONM, v2JSONPin, err := s.PinWithStarter("private-root/v2-signed", StarterOptions{
		BundleJSON: repJSON,
		Blend: startermemoria.BlendConfig{
			Trust: startermemoria.TrustAnchor{
				TrustedKeys: map[string]ed25519.PublicKey{keyID: pub},
			},
		},
		Now: now,
	})
	if err != nil {
		t.Fatalf("restart v2-signed BundleJSON PinWithStarter: %v", err)
	}
	if v2JSONPin != v2Pin || v2JSONM.ForecastWithStarter(0, 0) != v2F {
		t.Fatalf("v2-signed BundleJSON reload mismatch")
	}

	// ReadPin returns persisted pin without creating one for unknown roots.
	gotDP, found, err := s.ReadPin("private-root/v2-signed")
	if err != nil || !found || gotDP != v2Pin {
		t.Fatalf("ReadPin existing: got=%+v found=%v err=%v", gotDP, found, err)
	}
	if _, found, err := s.ReadPin("private-root/unseen"); err != nil || found {
		t.Fatalf("ReadPin unseen should return found=false, got found=%v err=%v", found, err)
	}

	// Privacy check: raw swarm identity must never appear in any filename or file contents.
	if err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if strings.Contains(d.Name(), "private-root") {
			t.Errorf("raw swarm identity in file name %s", d.Name())
		}
		if d.IsDir() {
			return nil
		}
		data, err := os.ReadFile(path)
		if bytes.Contains(data, []byte("private-root")) {
			t.Errorf("raw swarm identity in file %s", d.Name())
		}
		return err
	}); err != nil {
		t.Fatalf("WalkDir: %v", err)
	}
}

func TestDualPinNegativeControlsTamperStaleWrongEnv(t *testing.T) {
	dir := t.TempDir()
	s := NewStore(dir)
	learn(t, s, "seed", observations(12, memoria.Event{A: 0, B: 0, Outcome: 1}))
	v1, err := memoria.Current(dir, Room)
	if err != nil {
		t.Fatalf("memoria.Current: %v", err)
	}
	plain, err := Load(dir, v1)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	wantLocal := plain.Forecast(0, 0)
	emb := mustEmbeddedBundle(t)
	now := freshTimeForBundle(emb)

	assertFailClosed := func(t *testing.T, sf StarterForecast, wantReason startermemoria.AbstainReason) {
		t.Helper()
		if sf.UsedStarter || !sf.Abstained {
			t.Fatalf("expected fail-closed abstention (%s), got UsedStarter=%v Abstained=%v", wantReason, sf.UsedStarter, sf.Abstained)
		}
		if sf.AbstainReason != wantReason {
			t.Fatalf("AbstainReason = %q, want %q", sf.AbstainReason, wantReason)
		}
		if sf.AdvisoryMode != startermemoria.ModeAbstain || sf.EffectivePriorWeight != 0 || sf.LocalTakeoverDecay != 0 {
			t.Fatalf("non-zero starter weight or active mode on abstention: %+v", sf)
		}
		if sf.Forecast != wantLocal {
			t.Fatalf("local fallback Forecast altered: got=%+v want=%+v", sf.Forecast, wantLocal)
		}
	}

	t.Run("tampered_matrix_struct", func(t *testing.T) {
		tampered := *emb
		tampered.Duration[0][0] = 0.50
		m, err := LoadWithStarter(dir, v1, StarterOptions{Bundle: &tampered, Now: now})
		if err != nil {
			t.Fatalf("LoadWithStarter: %v", err)
		}
		assertFailClosed(t, m.ForecastWithStarter(0, 0), startermemoria.AbstainDigestMismatch)
	})

	t.Run("tampered_noncanonical_json", func(t *testing.T) {
		pretty, _ := json.MarshalIndent(emb, "", "  ")
		m, err := LoadWithStarter(dir, v1, StarterOptions{BundleJSON: pretty, Now: now})
		if err != nil {
			t.Fatalf("LoadWithStarter: %v", err)
		}
		assertFailClosed(t, m.ForecastWithStarter(0, 0), startermemoria.AbstainDigestMismatch)
	})

	t.Run("tampered_signature", func(t *testing.T) {
		rep, _, pub, keyID := makeSignedReplacementBundle(t, nil)
		badSig := *rep
		// Flip last hex nibble of signature.
		last := badSig.Signature[len(badSig.Signature)-1]
		if last == 'a' {
			badSig.Signature = badSig.Signature[:len(badSig.Signature)-1] + "b"
		} else {
			badSig.Signature = badSig.Signature[:len(badSig.Signature)-1] + "a"
		}
		m, err := LoadWithStarter(dir, v1, StarterOptions{
			Bundle: &badSig,
			Blend: startermemoria.BlendConfig{
				Trust: startermemoria.TrustAnchor{TrustedKeys: map[string]ed25519.PublicKey{keyID: pub}},
			},
			Now: now,
		})
		if err != nil {
			t.Fatalf("LoadWithStarter: %v", err)
		}
		assertFailClosed(t, m.ForecastWithStarter(0, 0), startermemoria.AbstainDigestMismatch)
	})

	t.Run("untrusted_self_labeled_replacement", func(t *testing.T) {
		untrusted := *emb
		untrusted.Source = startermemoria.SourceSignedLocal
		untrusted.Duration[0] = [3]float64{0.2, 0.3, 0.5}
		if err := untrusted.SetDigest(); err != nil {
			t.Fatalf("SetDigest: %v", err)
		}
		m, dp, err := s.PinWithStarter("neg-untrusted", StarterOptions{Bundle: &untrusted, Now: now})
		if err != nil {
			t.Fatalf("PinWithStarter: %v", err)
		}
		if dp.StarterBundleSHA256 != "" || dp.StarterPinnedAbstainReason != string(startermemoria.AbstainUntrustedSource) {
			t.Fatalf("untrusted bundle must not pin starter digest: %+v", dp)
		}
		assertFailClosed(t, m.ForecastWithStarter(0, 0), startermemoria.AbstainUntrustedSource)
	})

	t.Run("schema_mismatch", func(t *testing.T) {
		badSchema, _, pub, keyID := makeSignedReplacementBundle(t, func(b *startermemoria.StarterBundle) {
			b.SchemaVersion = "nectere/starter-memoria/v99"
		})
		m, err := LoadWithStarter(dir, v1, StarterOptions{
			Bundle: badSchema,
			Blend: startermemoria.BlendConfig{
				Trust: startermemoria.TrustAnchor{TrustedKeys: map[string]ed25519.PublicKey{keyID: pub}},
			},
			Now: now,
		})
		if err != nil {
			t.Fatalf("LoadWithStarter: %v", err)
		}
		assertFailClosed(t, m.ForecastWithStarter(0, 0), startermemoria.AbstainSchemaMismatch)
	})

	t.Run("stale_and_expired_and_future_across_restart", func(t *testing.T) {
		// Pin while fresh, then advance clock past ExpiresAtUnix after restart.
		_, dp, err := s.PinWithStarter("neg-stale", StarterOptions{Now: now})
		if err != nil || dp.StarterBundleSHA256 != startermemoria.EmbeddedBundleSHA256 {
			t.Fatalf("PinWithStarter fresh: dp=%+v err=%v", dp, err)
		}
		s2 := NewStore(dir)
		expiredNow := time.Unix(emb.ExpiresAtUnix+60, 0).UTC()
		mExp, _, err := s2.PinWithStarter("neg-stale", StarterOptions{Now: expiredNow})
		if err != nil {
			t.Fatalf("PinWithStarter expired restart: %v", err)
		}
		assertFailClosed(t, mExp.ForecastWithStarter(0, 0), startermemoria.AbstainExpiredOrStale)

		// MaxAge staleness check.
		staleMaxAge := time.Unix(emb.CreatedAtUnix+int64((48*time.Hour)/time.Second), 0).UTC()
		mAge, err := LoadWithStarter(dir, v1, StarterOptions{
			Blend: startermemoria.BlendConfig{MaxAge: 24 * time.Hour},
			Now:   staleMaxAge,
		})
		if err != nil {
			t.Fatalf("LoadWithStarter maxAge: %v", err)
		}
		assertFailClosed(t, mAge.ForecastWithStarter(0, 0), startermemoria.AbstainExpiredOrStale)

		// Future-dated bundle (now < created_at_unix).
		beforeCreate := time.Unix(emb.CreatedAtUnix-60, 0).UTC()
		assertFailClosed(t, mExp.ForecastWithStarterAt(0, 0, beforeCreate), startermemoria.AbstainExpiredOrStale)
	})

	t.Run("wrong_compat_env", func(t *testing.T) {
		wrongEnv := startermemoria.DefaultCompatEnv()
		wrongEnv.FeatureSpace = "v9-incompatible-grid"
		m, err := LoadWithStarter(dir, v1, StarterOptions{Env: wrongEnv, Now: now})
		if err != nil {
			t.Fatalf("LoadWithStarter wrong env: %v", err)
		}
		assertFailClosed(t, m.ForecastWithStarter(0, 0), startermemoria.AbstainEnvMismatch)
	})

	t.Run("tied_posterior", func(t *testing.T) {
		tied, _, pub, keyID := makeSignedReplacementBundle(t, func(b *startermemoria.StarterBundle) {
			b.Duration[0] = [3]float64{0.45, 0.45, 0.10}
		})
		m, err := LoadWithStarter(dir, "", StarterOptions{
			Bundle: tied,
			Blend: startermemoria.BlendConfig{
				Trust: startermemoria.TrustAnchor{TrustedKeys: map[string]ed25519.PublicKey{keyID: pub}},
			},
			Now: now,
		})
		if err != nil {
			t.Fatalf("LoadWithStarter tied: %v", err)
		}
		sf := m.ForecastWithStarter(0, 0)
		if !sf.Abstained || sf.UsedStarter || sf.AbstainReason != startermemoria.AbstainTiedPosterior || sf.PredictionIndex != -1 {
			t.Fatalf("expected tied_posterior abstention, got %+v", sf)
		}
	})

	t.Run("swapped_starter_rejected_against_saved_root_pin", func(t *testing.T) {
		// Root pinned to embedded starter; after restart caller supplies a DIFFERENT signed replacement.
		_, dp, err := s.PinWithStarter("neg-pin-swap", StarterOptions{Now: now})
		if err != nil || dp.StarterBundleSHA256 != startermemoria.EmbeddedBundleSHA256 {
			t.Fatalf("initial PinWithStarter: dp=%+v err=%v", dp, err)
		}
		rep, _, pub, keyID := makeSignedReplacementBundle(t, nil)
		s2 := NewStore(dir)
		swappedM, dp2, err := s2.PinWithStarter("neg-pin-swap", StarterOptions{
			Bundle: rep,
			Blend: startermemoria.BlendConfig{
				Trust: startermemoria.TrustAnchor{TrustedKeys: map[string]ed25519.PublicKey{keyID: pub}},
			},
			Now: now,
		})
		if err != nil {
			t.Fatalf("restart PinWithStarter swapped: %v", err)
		}
		if dp2 != dp {
			t.Fatalf("saved dual pin mutated on swap attempt: got=%+v want=%+v", dp2, dp)
		}
		assertFailClosed(t, swappedM.ForecastWithStarter(0, 0), startermemoria.AbstainDigestMismatch)
	})

	t.Run("corrupt_and_contradictory_saved_pin_files_rejected_across_restart", func(t *testing.T) {
		// 1. Verify valid explicit cold+disabled dual pin survives restart cleanly.
		coldDisM, coldDisDP, err := s.PinWithStarter("neg-valid-disabled", StarterOptions{
			DisableStarter: true,
			Now:            now,
		})
		if err != nil {
			t.Fatalf("PinWithStarter disabled: %v", err)
		}
		if coldDisDP.StarterBundleSHA256 != "" || coldDisDP.StarterPinnedAbstainReason != "disabled" {
			t.Fatalf("unexpected disabled dual pin: %+v", coldDisDP)
		}
		if f := coldDisM.ForecastWithStarter(0, 0); f.UsedStarter || !f.Abstained {
			t.Fatalf("disabled starter should abstain: %+v", f)
		}
		sDisRestart := NewStore(dir)
		coldDisM2, coldDisDP2, err := sDisRestart.PinWithStarter("neg-valid-disabled", StarterOptions{Now: now})
		if err != nil {
			t.Fatalf("restart PinWithStarter disabled: %v", err)
		}
		if coldDisDP2 != coldDisDP || coldDisM2.ForecastWithStarter(0, 0).UsedStarter {
			t.Fatalf("disabled pin did not survive restart cleanly: dp=%+v", coldDisDP2)
		}

		// 2. Pin a real root first, then overwrite its persisted pin with empty objects,
		// missing/null/duplicate keys, and contradictory active+abstained payloads across restart.
		const corruptRoot = "neg-corrupt-pin"
		if _, _, err := s.PinWithStarter(corruptRoot, StarterOptions{Now: now}); err != nil {
			t.Fatalf("seed PinWithStarter: %v", err)
		}
		pinPath := filepath.Join(dir, "pins", digest([]byte(corruptRoot)))
		embHex := startermemoria.EmbeddedBundleSHA256

		badPayloads := []struct {
			name string
			json string
		}{
			{"empty_object", `{}`},
			{"missing_starter_key", `{"local_room_sha256":""}`},
			{"missing_local_key", `{"starter_bundle_sha256":"` + embHex + `"}`},
			{"null_local_key", `{"local_room_sha256":null,"starter_bundle_sha256":"` + embHex + `"}`},
			{"null_starter_key", `{"local_room_sha256":"","starter_bundle_sha256":null}`},
			{"null_optional_field", `{"local_room_sha256":"","starter_bundle_sha256":"` + embHex + `","starter_pinned_abstain_reason":null}`},
			{"empty_both_without_reason", `{"local_room_sha256":"","starter_bundle_sha256":""}`},
			{"empty_both_with_empty_reason", `{"local_room_sha256":"","starter_bundle_sha256":"","starter_pinned_abstain_reason":""}`},
			{"contradictory_active_and_disabled", `{"local_room_sha256":"","starter_bundle_sha256":"` + embHex + `","starter_pinned_abstain_reason":"disabled"}`},
			{"contradictory_active_and_abstained", `{"local_room_sha256":"` + v1 + `","starter_bundle_sha256":"` + embHex + `","starter_pinned_abstain_reason":"untrusted_source"}`},
			{"contradictory_disabled_with_signed_flag", `{"local_room_sha256":"` + v1 + `","starter_bundle_sha256":"","starter_pinned_abstain_reason":"disabled","starter_signed":true}`},
			{"contradictory_disabled_with_source", `{"local_room_sha256":"` + v1 + `","starter_bundle_sha256":"","starter_pinned_abstain_reason":"disabled","starter_source":"embedded-pinned"}`},
			{"duplicate_key", `{"local_room_sha256":"not-hex","local_room_sha256":"","starter_bundle_sha256":"` + embHex + `"}`},
			{"case_alias_local_room_override", `{"local_room_sha256":"bad","LOCAL_ROOM_SHA256":"","starter_bundle_sha256":"","starter_pinned_abstain_reason":"disabled"}`},
			{"case_alias_starter_bundle_override", `{"local_room_sha256":"","starter_bundle_sha256":"bad","STARTER_BUNDLE_SHA256":"` + embHex + `"}`},
			{"case_alias_abstain_override", `{"local_room_sha256":"","starter_bundle_sha256":"` + embHex + `","Starter_Pinned_Abstain_Reason":"disabled"}`},
			{"case_alias_single_local_key", `{"Local_Room_SHA256":"","starter_bundle_sha256":"` + embHex + `"}`},
			{"case_alias_single_starter_key", `{"local_room_sha256":"","STARTER_BUNDLE_SHA256":"` + embHex + `"}`},
			{"case_alias_optional_signed", `{"local_room_sha256":"","starter_bundle_sha256":"` + embHex + `","STARTER_SIGNED":true}`},
			{"case_alias_optional_abstain_reason", `{"local_room_sha256":"","starter_bundle_sha256":"","STARTER_PINNED_ABSTAIN_REASON":"disabled"}`},
			{"bad_local_hex", `{"local_room_sha256":"not-hex","starter_bundle_sha256":"` + embHex + `"}`},
			{"unknown_field", `{"local_room_sha256":"","starter_bundle_sha256":"` + embHex + `","unknown_field":1}`},
			{"corrupt_legacy_string", `"not-a-64-hex-sha"`},
			{"null_literal", `null`},
			{"number_literal", `12345`},
		}

		for _, tc := range badPayloads {
			if err := os.WriteFile(pinPath, []byte(tc.json), 0600); err != nil {
				t.Fatal(err)
			}
			// Simulate daemon restart on every payload to verify reload reports corruption.
			sRestart := NewStore(dir)
			if _, _, err := sRestart.PinWithStarter(corruptRoot, StarterOptions{Now: now}); err == nil {
				t.Fatalf("case %s: PinWithStarter accepted corrupt pin payload %s", tc.name, tc.json)
			}
			if _, err := sRestart.Pin(corruptRoot); err == nil {
				t.Fatalf("case %s: legacy Pin accepted corrupt pin payload %s", tc.name, tc.json)
			}
			if _, _, err := sRestart.ReadPin(corruptRoot); err == nil {
				t.Fatalf("case %s: ReadPin accepted corrupt pin payload %s", tc.name, tc.json)
			}
		}
	})
}

func TestDualPinVisibilityBoundaryCrashAndRaceSafety(t *testing.T) {
	dir := t.TempDir()
	s := NewStore(dir)
	emb := mustEmbeddedBundle(t)
	now := freshTimeForBundle(emb)

	learn(t, s, "vis-seed-1", observations(12, memoria.Event{A: 1, B: 1, Outcome: 0}))
	v1, err := memoria.Current(dir, Room)
	if err != nil {
		t.Fatalf("memoria.Current: %v", err)
	}

	// 1. Interruption BEFORE visibility point (atomic pin rename): zero pin visible on disk.
	preErr := errors.New("crash before pin rename")
	s.beforePinHook = func() error { return preErr }
	if _, _, err := s.PinWithStarter("vis-root", StarterOptions{Now: now}); !errors.Is(err, preErr) {
		t.Fatalf("expected preErr, got %v", err)
	}
	s.beforePinHook = nil
	if _, found, err := s.ReadPin("vis-root"); err != nil || found {
		t.Fatalf("pre-commit crash left pin visible: found=%v err=%v", found, err)
	}

	// 2. Interruption AFTER visibility point (atomic pin rename succeeded, caller dropped ACK):
	// both LocalRoomSHA256 (v1) and StarterBundleSHA256 are atomically visible on disk.
	postErr := errors.New("crash after pin rename")
	s.afterPinHook = func() error { return postErr }
	if _, _, err := s.PinWithStarter("vis-root", StarterOptions{Now: now}); !errors.Is(err, postErr) {
		t.Fatalf("expected postErr, got %v", err)
	}
	s.afterPinHook = nil

	// Advance local room to v2 BEFORE retry to prove recovery preserves the exact committed v1 pin.
	learn(t, s, "vis-seed-2", observations(12, memoria.Event{A: 1, B: 1, Outcome: 2}))
	sRestart := NewStore(dir)
	m, dp, err := sRestart.PinWithStarter("vis-root", StarterOptions{Now: now})
	if err != nil {
		t.Fatalf("recovery PinWithStarter: %v", err)
	}
	if dp.LocalRoomSHA256 != v1 || dp.StarterBundleSHA256 != startermemoria.EmbeddedBundleSHA256 {
		t.Fatalf("recovery did not preserve exact v1 dual pin: got=%+v want local=%s", dp, v1)
	}
	if sf := m.ForecastWithStarter(1, 1); !sf.UsedStarter || sf.Evidence != 12 || sf.Counts != [3]int{12, 0, 0} {
		t.Fatalf("unexpected recovered forecast: %+v", sf)
	}

	// 3. Concurrent race safety across PinWithStarter, ReadPin, Pin, Forecast, and ForecastWithStarter.
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id := fmt.Sprintf("race-root-%d", idx%4)
			mod, pin, err := sRestart.PinWithStarter(id, StarterOptions{Now: now})
			if err != nil {
				errs <- err
				return
			}
			for a := 0; a < 3; a++ {
				for b := 0; b < 3; b++ {
					sf := mod.ForecastWithStarter(a, b)
					if sf.UsedStarter && math.Abs(sf.Probabilities[0]+sf.Probabilities[1]+sf.Probabilities[2]-1.0) > 1e-6 {
						errs <- fmt.Errorf("non-normalized posterior: %v", sf.Probabilities)
						return
					}
					_ = mod.Forecast(a, b)
				}
			}
			gotDP, ok, err := sRestart.ReadPin(id)
			if err != nil || !ok || gotDP != pin {
				errs <- fmt.Errorf("ReadPin mismatch: ok=%v err=%v", ok, err)
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent error: %v", err)
	}
}
