package startermemoria

import (
	"bytes"
	"crypto/ed25519"
	"math"
	"strings"
	"testing"
	"time"
)

const (
	testNowUnix = int64(1797910700)
	testKeyID   = "test-starter-key-v1"
)

func testSigningKeyPair(seedByte byte) (ed25519.PrivateKey, ed25519.PublicKey) {
	seed := make([]byte, ed25519.SeedSize)
	for i := range seed {
		seed[i] = seedByte + byte(i)
	}
	priv := ed25519.NewKeyFromSeed(seed)
	pub := priv.Public().(ed25519.PublicKey)
	return priv, pub
}

func cloneBundle(t *testing.T, b *StarterBundle) *StarterBundle {
	t.Helper()
	cp := *b
	return &cp
}

func signReplacementBundle(t *testing.T, b *StarterBundle, priv ed25519.PrivateKey, keyID string) {
	t.Helper()
	b.Source = SourceSignedLocal
	if err := b.Sign(priv, keyID); err != nil {
		t.Fatalf("Sign replacement bundle: %v", err)
	}
}

func TestLoadEmbeddedStarterBundle(t *testing.T) {
	b, err := LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle() unexpected error: %v", err)
	}
	if b.SchemaVersion != SchemaVersion {
		t.Fatalf("SchemaVersion = %q, want %q", b.SchemaVersion, SchemaVersion)
	}
	if !b.VerifyDigest() {
		t.Fatal("VerifyDigest() returned false for embedded bundle")
	}
	if err := b.ValidateSchema(); err != nil {
		t.Fatalf("ValidateSchema() unexpected error: %v", err)
	}
	if !IsRecognizedSourceLabel(b.Source) {
		t.Fatalf("embedded Source %q not recognized", b.Source)
	}
	trusted, reason, err := b.VerifyProvenance(TrustAnchor{})
	if !trusted || reason != AbstainNone || err != nil {
		t.Fatalf("embedded VerifyProvenance failed: trusted=%v reason=%q err=%v", trusted, reason, err)
	}
	if len(b.Duration) != DurationContexts || len(b.ReworkRisk) != ReworkRiskContexts ||
		len(b.EligibilityWake) != EligibilityWakeContexts || len(b.TaperCache) != TaperCacheContexts {
		t.Fatal("unexpected specialist matrix dimensions")
	}

	// Mutating the returned copy must never affect subsequent loads.
	b.Duration[0][0] = 0.01
	b2, err := LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("second LoadEmbeddedStarterBundle() error: %v", err)
	}
	if b2.Duration[0][0] == 0.01 {
		t.Fatal("mutation leaked across LoadEmbeddedStarterBundle calls")
	}
}

func TestCanonicalJSONAndTamperControls(t *testing.T) {
	b, err := LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	canonical, err := b.CanonicalBytes()
	if err != nil {
		t.Fatalf("CanonicalBytes: %v", err)
	}
	if !bytes.Equal(canonical, EmbeddedBundleJSON()) {
		t.Fatal("CanonicalBytes differs from embedded starter_bundle_v1.json")
	}

	// Round-trip parse succeeds.
	parsed, err := ParseStarterBundle(canonical)
	if err != nil {
		t.Fatalf("ParseStarterBundle(canonical) failed: %v", err)
	}
	if parsed.BundleSHA256 != b.BundleSHA256 {
		t.Fatalf("digest mismatch: %s != %s", parsed.BundleSHA256, b.BundleSHA256)
	}

	// 1. Single-byte tamper in probability value.
	tampered := append([]byte(nil), canonical...)
	idx := bytes.Index(tampered, []byte("0.72"))
	if idx < 0 {
		t.Fatal("missing test marker in canonical JSON")
	}
	tampered[idx+3] = '3' // 0.72 -> 0.73 without updating digest
	if _, err := ParseStarterBundle(tampered); AbstainReasonOf(err) != AbstainDigestMismatch {
		t.Fatalf("single-byte tamper gave reason=%q err=%v, want %q", AbstainReasonOf(err), err, AbstainDigestMismatch)
	}

	// 2. Non-canonical whitespace rejected as digest_mismatch.
	padded := append([]byte(" "), canonical...)
	if _, err := ParseStarterBundle(padded); AbstainReasonOf(err) != AbstainDigestMismatch {
		t.Fatalf("padded JSON gave reason=%q, want %q", AbstainReasonOf(err), AbstainDigestMismatch)
	}

	// 3. Unknown JSON field rejected as digest_mismatch.
	withExtra := bytes.Replace(canonical, []byte(`"bundle_version":`), []byte(`"extra":1,"bundle_version":`), 1)
	if _, err := ParseStarterBundle(withExtra); AbstainReasonOf(err) != AbstainDigestMismatch {
		t.Fatalf("unknown field JSON gave reason=%q, want %q", AbstainReasonOf(err), AbstainDigestMismatch)
	}

	// 4. Trailing data rejected as digest_mismatch.
	if _, err := ParseStarterBundle(append(canonical, []byte("{}")...)); AbstainReasonOf(err) != AbstainDigestMismatch {
		t.Fatalf("trailing JSON gave reason=%q, want %q", AbstainReasonOf(err), AbstainDigestMismatch)
	}
}

func TestFailClosedAbstentionAllReasons(t *testing.T) {
	base, err := LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	env := DefaultCompatEnv()
	cfg := DefaultBlendConfig()

	t.Run("digest_mismatch_nil_and_tampered_struct", func(t *testing.T) {
		resNil := BlendPosterior(nil, SpecialistDuration, 0, []float64{5, 1, 0}, env, testNowUnix, cfg)
		if !resNil.Abstained || resNil.AbstainReason != AbstainDigestMismatch || resNil.UsedStarter || resNil.EffectivePriorWeight != 0 {
			t.Fatalf("nil bundle failed to abstain cleanly: %+v", resNil)
		}
		if resNil.LocalEvidenceCount != 6 || len(resNil.Probabilities) != 3 || math.Abs(resNil.Probabilities[0]-(5.0/6.0)) > 1e-9 {
			t.Fatalf("local-only fallback incorrect on nil bundle: %+v", resNil)
		}

		tampered := cloneBundle(t, base)
		tampered.Duration[0] = [3]float64{0.10, 0.20, 0.70} // mutated without re-signing
		res := BlendPosterior(tampered, SpecialistDuration, 0, nil, env, testNowUnix, cfg)
		if !res.Abstained || res.AbstainReason != AbstainDigestMismatch || res.UsedStarter || res.EffectivePriorWeight != 0 || res.AdvisoryMode != ModeAbstain {
			t.Fatalf("tampered struct should fail closed with digest_mismatch: %+v", res)
		}
	})

	t.Run("schema_mismatch", func(t *testing.T) {
		priv, pub := testSigningKeyPair(1)
		trustedCfg := cfg
		trustedCfg.Trust.TrustedKeys = map[string]ed25519.PublicKey{testKeyID: pub}

		wrongSchema := cloneBundle(t, base)
		wrongSchema.SchemaVersion = "nectere/starter-memoria/v0"
		signReplacementBundle(t, wrongSchema, priv, testKeyID)
		res := BlendPosterior(wrongSchema, SpecialistDuration, 0, nil, env, testNowUnix, trustedCfg)
		if !res.Abstained || res.AbstainReason != AbstainSchemaMismatch || res.UsedStarter {
			t.Fatalf("wrong schema should fail with schema_mismatch: %+v", res)
		}

		badMatrix := cloneBundle(t, base)
		badMatrix.Duration[0] = [3]float64{0.5, 0.5, 0.5}
		signReplacementBundle(t, badMatrix, priv, testKeyID)
		resBad := BlendPosterior(badMatrix, SpecialistDuration, 0, nil, env, testNowUnix, trustedCfg)
		if !resBad.Abstained || resBad.AbstainReason != AbstainSchemaMismatch || resBad.UsedStarter {
			t.Fatalf("invalid stochastic row should fail with schema_mismatch: %+v", resBad)
		}

		// Out-of-bounds context index and wrong localCounts arity also fail closed.
		resCtx := BlendPosterior(base, SpecialistDuration, 99, nil, env, testNowUnix, cfg)
		if !resCtx.Abstained || resCtx.AbstainReason != AbstainSchemaMismatch {
			t.Fatalf("out-of-range context should fail with schema_mismatch: %+v", resCtx)
		}
		resLen := BlendPosterior(base, SpecialistDuration, 0, []float64{1, 2}, env, testNowUnix, cfg)
		if !resLen.Abstained || resLen.AbstainReason != AbstainSchemaMismatch || resLen.UsedStarter ||
			resLen.LocalEvidenceCount != 0 || resLen.MeetsMinEvidence(1) ||
			resLen.LocalOnlyProbabilities != nil || resLen.Probabilities != nil || resLen.PredictionIndex != -1 {
			t.Fatalf("mismatched localCounts length for duration leaked state: %+v", resLen)
		}

		// Concrete wrong-arity 4-element localCounts on 2-class SpecialistReworkRisk (valid bundle & nil bundle).
		resReworkLen := BlendPosterior(base, SpecialistReworkRisk, 0, []float64{1, 2, 3, 40}, env, testNowUnix, cfg)
		if !resReworkLen.Abstained || resReworkLen.AbstainReason != AbstainSchemaMismatch || resReworkLen.UsedStarter ||
			resReworkLen.LocalEvidenceCount != 0 || resReworkLen.MeetsMinEvidence(1) || resReworkLen.MeetsMinEvidence(24) ||
			resReworkLen.LocalOnlyProbabilities != nil || resReworkLen.Probabilities != nil || resReworkLen.PredictionIndex != -1 {
			t.Fatalf("wrong-arity localCounts for ReworkRisk leaked state: %+v", resReworkLen)
		}
		resReworkNil := BlendPosterior(nil, SpecialistReworkRisk, 0, []float64{1, 2, 3, 40}, env, testNowUnix, cfg)
		if !resReworkNil.Abstained || resReworkNil.AbstainReason != AbstainDigestMismatch || resReworkNil.UsedStarter ||
			resReworkNil.LocalEvidenceCount != 0 || resReworkNil.MeetsMinEvidence(1) ||
			resReworkNil.LocalOnlyProbabilities != nil || resReworkNil.Probabilities != nil || resReworkNil.PredictionIndex != -1 {
			t.Fatalf("wrong-arity localCounts with nil bundle leaked state: %+v", resReworkNil)
		}

		// Unknown SpecialistID with non-empty localCounts also fails closed cleanly.
		resUnknownSpec := BlendPosterior(base, SpecialistID("unknown_spec"), 0, []float64{10, 20}, env, testNowUnix, cfg)
		if !resUnknownSpec.Abstained || resUnknownSpec.AbstainReason != AbstainSchemaMismatch || resUnknownSpec.UsedStarter ||
			resUnknownSpec.LocalEvidenceCount != 0 || resUnknownSpec.MeetsMinEvidence(1) ||
			resUnknownSpec.LocalOnlyProbabilities != nil || resUnknownSpec.Probabilities != nil || resUnknownSpec.PredictionIndex != -1 {
			t.Fatalf("unknown SpecialistID leaked state: %+v", resUnknownSpec)
		}
		resUnknownNil := BlendPosterior(nil, SpecialistID("unknown_spec"), 0, []float64{10, 20}, env, testNowUnix, cfg)
		if !resUnknownNil.Abstained || resUnknownNil.AbstainReason != AbstainDigestMismatch || resUnknownNil.UsedStarter ||
			resUnknownNil.LocalEvidenceCount != 0 || resUnknownNil.MeetsMinEvidence(1) ||
			resUnknownNil.LocalOnlyProbabilities != nil || resUnknownNil.Probabilities != nil || resUnknownNil.PredictionIndex != -1 {
			t.Fatalf("unknown SpecialistID with nil bundle leaked state: %+v", resUnknownNil)
		}
	})

	t.Run("untrusted_source", func(t *testing.T) {
		priv, pub := testSigningKeyPair(2)
		trustedCfg := cfg
		trustedCfg.Trust.TrustedKeys = map[string]ed25519.PublicKey{testKeyID: pub}

		// 1. Unknown source label rejected even with valid signature.
		untrusted := cloneBundle(t, base)
		untrusted.Source = "untrusted-remote"
		if err := untrusted.Sign(priv, testKeyID); err != nil {
			t.Fatal(err)
		}
		res := BlendPosterior(untrusted, SpecialistReworkRisk, 0, nil, env, testNowUnix, trustedCfg)
		if !res.Abstained || res.AbstainReason != AbstainUntrustedSource || res.UsedStarter {
			t.Fatalf("untrusted source should fail with untrusted_source: %+v", res)
		}

		// 2. Self-labeled unsigned replacement (valid checksum, no signature/pin) MUST fail closed.
		unsignedLocal := cloneBundle(t, base)
		unsignedLocal.Source = SourceSignedLocal
		unsignedLocal.ReworkRisk[0] = [2]float64{0.91, 0.09}
		if err := unsignedLocal.SetDigest(); err != nil {
			t.Fatal(err)
		}
		resUnsigned := BlendPosterior(unsignedLocal, SpecialistReworkRisk, 0, nil, env, testNowUnix, trustedCfg)
		if !resUnsigned.Abstained || resUnsigned.AbstainReason != AbstainUntrustedSource || resUnsigned.UsedStarter {
			t.Fatalf("self-labeled unsigned signed-local replacement must fail with untrusted_source: %+v", resUnsigned)
		}

		unsignedArtifact := cloneBundle(t, base)
		unsignedArtifact.Source = SourceVerifiedArtifact
		if err := unsignedArtifact.SetDigest(); err != nil {
			t.Fatal(err)
		}
		resArtifact := BlendPosterior(unsignedArtifact, SpecialistReworkRisk, 0, nil, env, testNowUnix, cfg)
		if !resArtifact.Abstained || resArtifact.AbstainReason != AbstainUntrustedSource || resArtifact.UsedStarter {
			t.Fatalf("self-labeled unsigned verified-artifact replacement must fail with untrusted_source: %+v", resArtifact)
		}

		// 3. Modified embedded-pinned bundle with recomputed checksum must fail closed without external pin/sig.
		forgedEmbedded := cloneBundle(t, base)
		forgedEmbedded.Duration[0] = [3]float64{0.10, 0.20, 0.70}
		if err := forgedEmbedded.SetDigest(); err != nil {
			t.Fatal(err)
		}
		resForgedEmb := BlendPosterior(forgedEmbedded, SpecialistDuration, 0, nil, env, testNowUnix, cfg)
		if !resForgedEmb.Abstained || resForgedEmb.AbstainReason != AbstainUntrustedSource || resForgedEmb.UsedStarter {
			t.Fatalf("modified embedded-pinned replacement without pin/sig must fail with untrusted_source: %+v", resForgedEmb)
		}
	})

	t.Run("env_mismatch", func(t *testing.T) {
		wrongProto := env
		wrongProto.ProtocolFamily = "other-protocol"
		res := BlendPosterior(base, SpecialistEligibilityWake, 0, nil, wrongProto, testNowUnix, cfg)
		if !res.Abstained || res.AbstainReason != AbstainEnvMismatch || res.UsedStarter {
			t.Fatalf("wrong protocol should fail with env_mismatch: %+v", res)
		}

		priv, pub := testSigningKeyPair(3)
		trustedCfg := cfg
		trustedCfg.Trust.TrustedKeys = map[string]ed25519.PublicKey{testKeyID: pub}

		scopedBundle := cloneBundle(t, base)
		scopedBundle.CompatEnv.WorkspaceMode = "worktree"
		signReplacementBundle(t, scopedBundle, priv, testKeyID)
		sharedEnv := env
		sharedEnv.WorkspaceMode = "shared"
		resMode := BlendPosterior(scopedBundle, SpecialistTaperCache, 0, nil, sharedEnv, testNowUnix, trustedCfg)
		if !resMode.Abstained || resMode.AbstainReason != AbstainEnvMismatch || resMode.UsedStarter {
			t.Fatalf("workspace mode mismatch should fail with env_mismatch: %+v", resMode)
		}
	})

	t.Run("expired_or_stale", func(t *testing.T) {
		// Past expires_at_unix.
		resExpired := BlendPosterior(base, SpecialistTaperCache, 0, nil, env, base.ExpiresAtUnix, cfg)
		if !resExpired.Abstained || resExpired.AbstainReason != AbstainExpiredOrStale || resExpired.UsedStarter {
			t.Fatalf("expired bundle should fail with expired_or_stale: %+v", resExpired)
		}
		// Before created_at_unix.
		resFuture := BlendPosterior(base, SpecialistTaperCache, 0, nil, env, base.CreatedAtUnix-1, cfg)
		if !resFuture.Abstained || resFuture.AbstainReason != AbstainExpiredOrStale {
			t.Fatalf("not-yet-valid bundle should fail with expired_or_stale: %+v", resFuture)
		}
		// Stale due to short MaxAge despite before ExpiresAtUnix.
		shortCfg := cfg
		shortCfg.MaxAge = 24 * time.Hour
		resStale := BlendPosterior(base, SpecialistTaperCache, 0, nil, env, base.CreatedAtUnix+48*3600, shortCfg)
		if !resStale.Abstained || resStale.AbstainReason != AbstainExpiredOrStale {
			t.Fatalf("stale bundle should fail with expired_or_stale: %+v", resStale)
		}
	})

	t.Run("tied_posterior", func(t *testing.T) {
		priv, pub := testSigningKeyPair(4)

		// Replaceable bundle with exact tied specialist row.
		tiedBundle := cloneBundle(t, base)
		tiedBundle.ReworkRisk[0] = [2]float64{0.5, 0.5}
		signReplacementBundle(t, tiedBundle, priv, testKeyID)
		trustedCfg := cfg
		trustedCfg.Trust.TrustedKeys = map[string]ed25519.PublicKey{testKeyID: pub}

		res := BlendPosterior(tiedBundle, SpecialistReworkRisk, 0, nil, env, testNowUnix, trustedCfg)
		if !res.Abstained || res.AbstainReason != AbstainTiedPosterior || res.UsedStarter || res.PredictionIndex != -1 {
			t.Fatalf("tied starter row should abstain with tied_posterior and idx=-1: %+v", res)
		}

		// Unshifted blended tie: [0.55, 0.45]*10 + [1, 2] -> [6.5, 6.5] -> [0.5, 0.5].
		balancedBundle := cloneBundle(t, base)
		balancedBundle.ReworkRisk[1] = [2]float64{0.55, 0.45}
		signReplacementBundle(t, balancedBundle, priv, testKeyID)
		tieCfg := trustedCfg
		tieCfg.PriorWeight = 10.0
		resBlendTie := BlendPosterior(balancedBundle, SpecialistReworkRisk, 1, []float64{1, 2}, env, testNowUnix, tieCfg)
		if !resBlendTie.Abstained || resBlendTie.AbstainReason != AbstainTiedPosterior || resBlendTie.UsedStarter || resBlendTie.PredictionIndex != -1 {
			t.Fatalf("blended tie should abstain with tied_posterior: %+v", resBlendTie)
		}
	})
}

func TestReplacementProvenanceControls(t *testing.T) {
	base, err := LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	priv, pub := testSigningKeyPair(10)
	roguePriv, _ := testSigningKeyPair(99)
	env := DefaultCompatEnv()
	cfg := DefaultBlendConfig()

	// 1. Self-labeled unsigned replacement rejected by ParseStarterBundle AND BlendPosterior.
	unsigned := cloneBundle(t, base)
	unsigned.Source = SourceSignedLocal
	unsigned.ReworkRisk[0] = [2]float64{0.88, 0.12}
	if err := unsigned.SetDigest(); err != nil {
		t.Fatal(err)
	}
	unsignedRaw, err := unsigned.CanonicalBytes()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseStarterBundle(unsignedRaw); AbstainReasonOf(err) != AbstainUntrustedSource {
		t.Fatalf("ParseStarterBundle accepted self-labeled unsigned replacement: reason=%q err=%v", AbstainReasonOf(err), err)
	}
	if _, err := ParseStarterBundle(unsignedRaw, WithTrustedKey(testKeyID, pub)); AbstainReasonOf(err) != AbstainUntrustedSource {
		t.Fatalf("ParseStarterBundle with key trusted unsigned replacement: reason=%q err=%v", AbstainReasonOf(err), err)
	}

	// 2. Independently pinned digest accepts the pinned unsigned replacement, and rejects a mismatched bundle.
	pin, err := unsigned.CanonicalBundleSHA256()
	if err != nil {
		t.Fatal(err)
	}
	parsedPinned, err := ParseStarterBundle(unsignedRaw, WithPinnedDigest(pin))
	if err != nil {
		t.Fatalf("ParseStarterBundle(WithPinnedDigest) unexpected failure: %v", err)
	}
	pinCfg := cfg
	pinCfg.Trust.PinnedDigests = []string{pin}
	resPinOK := BlendPosterior(parsedPinned, SpecialistReworkRisk, 0, nil, env, testNowUnix, pinCfg)
	if resPinOK.Abstained || !resPinOK.UsedStarter || resPinOK.AdvisoryMode != ModeStarterActive {
		t.Fatalf("pinned replacement failed unexpectedly: %+v", resPinOK)
	}
	other := cloneBundle(t, unsigned)
	other.ReworkRisk[0] = [2]float64{0.60, 0.40}
	if err := other.SetDigest(); err != nil {
		t.Fatal(err)
	}
	otherRaw, err := other.CanonicalBytes()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseStarterBundle(otherRaw, WithPinnedDigest(pin)); AbstainReasonOf(err) != AbstainDigestMismatch {
		t.Fatalf("wrong pinned bundle gave reason=%q, want %q", AbstainReasonOf(err), AbstainDigestMismatch)
	}
	resPinMismatch := BlendPosterior(other, SpecialistReworkRisk, 0, nil, env, testNowUnix, pinCfg)
	if !resPinMismatch.Abstained || resPinMismatch.AbstainReason != AbstainDigestMismatch || resPinMismatch.UsedStarter {
		t.Fatalf("wrong pinned struct should fail with digest_mismatch: %+v", resPinMismatch)
	}

	// 3. Ed25519 signed replacement accepted ONLY by trusted key, rejected for rogue key or post-sign tamper.
	signed := cloneBundle(t, base)
	signed.ReworkRisk[0] = [2]float64{0.85, 0.15}
	signReplacementBundle(t, signed, priv, testKeyID)
	signedRaw, err := signed.CanonicalBytes()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseStarterBundle(signedRaw); AbstainReasonOf(err) != AbstainUntrustedSource {
		t.Fatalf("signed bundle without trust anchor should fail with untrusted_source, got %v", err)
	}
	if _, err := ParseStarterBundle(signedRaw, WithTrustedKey(testKeyID, pub)); err != nil {
		t.Fatalf("ParseStarterBundle(WithTrustedKey) failed: %v", err)
	}
	if _, err := ParseStarterBundle(signedRaw, WithTrustedPublicKey(pub)); err != nil {
		t.Fatalf("ParseStarterBundle(WithTrustedPublicKey) failed: %v", err)
	}

	// Rogue key rejected.
	rogueSigned := cloneBundle(t, base)
	rogueSigned.ReworkRisk[0] = [2]float64{0.85, 0.15}
	signReplacementBundle(t, rogueSigned, roguePriv, "rogue-key")
	rogueRaw, err := rogueSigned.CanonicalBytes()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseStarterBundle(rogueRaw, WithTrustedKey(testKeyID, pub)); AbstainReasonOf(err) != AbstainUntrustedSource {
		t.Fatalf("rogue key should fail with untrusted_source, got reason=%q err=%v", AbstainReasonOf(err), err)
	}

	// Post-sign payload tamper with recomputed SHA-256 fails cryptographic signature verification as digest_mismatch.
	tamperedSigned := cloneBundle(t, signed)
	tamperedSigned.ReworkRisk[0] = [2]float64{0.20, 0.80}
	if err := tamperedSigned.SetDigest(); err != nil {
		t.Fatal(err)
	}
	tamperedRaw, err := tamperedSigned.CanonicalBytes()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseStarterBundle(tamperedRaw, WithTrustedKey(testKeyID, pub)); AbstainReasonOf(err) != AbstainDigestMismatch {
		t.Fatalf("tampered signed bundle gave reason=%q, want %q", AbstainReasonOf(err), AbstainDigestMismatch)
	}
	keyCfg := cfg
	keyCfg.Trust.TrustedKeys = map[string]ed25519.PublicKey{testKeyID: pub}
	resTampered := BlendPosterior(tamperedSigned, SpecialistReworkRisk, 0, nil, env, testNowUnix, keyCfg)
	if !resTampered.Abstained || resTampered.AbstainReason != AbstainDigestMismatch || resTampered.UsedStarter {
		t.Fatalf("tampered signed struct should fail with digest_mismatch: %+v", resTampered)
	}
}

func TestStrictLocalEvidenceSeparationInvariant(t *testing.T) {
	b, err := LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	env := DefaultCompatEnv()

	// Weight clamping checks across bounds [1..24], default 12.
	cases := []struct {
		in   float64
		want float64
	}{
		{0, 12.0},
		{math.NaN(), 12.0},
		{-10, 1.0},
		{0.25, 1.0},
		{1.0, 1.0},
		{12.0, 12.0},
		{24.0, 24.0},
		{99.0, 24.0},
	}
	for _, tc := range cases {
		if got := ClampPriorWeight(tc.in); got != tc.want {
			t.Fatalf("ClampPriorWeight(%v) = %v, want %v", tc.in, got, tc.want)
		}
	}

	// Maximum PriorWeight (24.0) must NEVER inflate LocalEvidenceCount.
	maxWeightCfg := DefaultBlendConfig()
	maxWeightCfg.PriorWeight = 999 // clamps to 24.0
	resZero := BlendPosterior(b, SpecialistDuration, 0, nil, env, testNowUnix, maxWeightCfg)
	if resZero.Abstained || !resZero.UsedStarter {
		t.Fatalf("unexpected abstain on valid blend: %+v", resZero)
	}
	if resZero.RequestedPriorWeight != 24.0 || resZero.LocalEvidenceCount != 0 || resZero.MeetsMinEvidence(1) || resZero.MeetsMinEvidence(24) {
		t.Fatalf("PriorWeight leaked into LocalEvidenceCount on zero local observations: %+v", resZero)
	}

	res23 := BlendPosterior(b, SpecialistDuration, 0, []float64{20, 2, 1}, env, testNowUnix, maxWeightCfg)
	if res23.LocalEvidenceCount != 23 {
		t.Fatalf("LocalEvidenceCount = %d, want 23 (never inflated by weight 24)", res23.LocalEvidenceCount)
	}
	if res23.MeetsMinEvidence(24) {
		t.Fatal("MeetsMinEvidence(24) returned true with only 23 real local samples")
	}

	// Regression test immediately below 24: fractional sums like [23.9999999995, 0]
	// must strictly floor to 23 (no 1e-9 epsilon rounding up across threshold 24).
	resJustBelowRework := BlendPosterior(b, SpecialistReworkRisk, 0, []float64{23.9999999995, 0}, env, testNowUnix, maxWeightCfg)
	if resJustBelowRework.LocalEvidenceCount != 23 {
		t.Fatalf("LocalEvidenceCount([23.9999999995, 0]) = %d, want 23", resJustBelowRework.LocalEvidenceCount)
	}
	if resJustBelowRework.MeetsMinEvidence(24) {
		t.Fatal("MeetsMinEvidence(24) returned true for [23.9999999995, 0]")
	}
	if resJustBelowRework.AdvisoryMode == ModeLocalTakeover {
		t.Fatalf("AdvisoryMode crossed ModeLocalTakeover below 24: %+v", resJustBelowRework)
	}

	resJustBelowDuration := BlendPosterior(b, SpecialistDuration, 0, []float64{23.9999999995, 0, 0}, env, testNowUnix, maxWeightCfg)
	if resJustBelowDuration.LocalEvidenceCount != 23 || resJustBelowDuration.MeetsMinEvidence(24) || resJustBelowDuration.AdvisoryMode == ModeLocalTakeover {
		t.Fatalf("Duration below-24 regression failed: %+v", resJustBelowDuration)
	}

	res24 := BlendPosterior(b, SpecialistDuration, 0, []float64{20, 3, 1}, env, testNowUnix, maxWeightCfg)
	if res24.LocalEvidenceCount != 24 || !res24.MeetsMinEvidence(24) {
		t.Fatalf("LocalEvidenceCount=24 gate failed: %+v", res24)
	}
	if res24.AdvisoryMode != ModeLocalTakeover {
		t.Fatalf("expected AdvisoryMode=%q at 24 aligned local samples, got %q", ModeLocalTakeover, res24.AdvisoryMode)
	}

	// Regression tests for invalid/nonfinite/overflowing local counts:
	// must fail closed with zero evidence, nil probabilities, and AbstainSchemaMismatch.
	invalidLocalCases := []struct {
		name   string
		counts []float64
	}{
		{"negative_element_with_24", []float64{24, -1}},
		{"nan_element_with_24", []float64{24, math.NaN()}},
		{"inf_element", []float64{24, math.Inf(1)}},
		{"overflow_sum_to_inf", []float64{math.MaxFloat64, math.MaxFloat64}},
		{"exceeds_max_int_evidence", []float64{math.MaxFloat64, 0}},
	}
	for _, tc := range invalidLocalCases {
		res := BlendPosterior(b, SpecialistReworkRisk, 0, tc.counts, env, testNowUnix, maxWeightCfg)
		if res.LocalEvidenceCount != 0 {
			t.Fatalf("%s: LocalEvidenceCount = %d, want 0", tc.name, res.LocalEvidenceCount)
		}
		if res.MeetsMinEvidence(1) || res.MeetsMinEvidence(24) {
			t.Fatalf("%s: MeetsMinEvidence returned true on invalid local counts: %+v", tc.name, res)
		}
		if res.LocalOnlyProbabilities != nil || res.Probabilities != nil {
			t.Fatalf("%s: expected nil probabilities on invalid local counts, got local=%v probs=%v",
				tc.name, res.LocalOnlyProbabilities, res.Probabilities)
		}
		if !res.Abstained || res.AbstainReason != AbstainSchemaMismatch || res.UsedStarter || res.EffectivePriorWeight != 0 || res.PredictionIndex != -1 || res.AdvisoryMode != ModeAbstain {
			t.Fatalf("%s: expected fail-closed schema_mismatch abstain, got %+v", tc.name, res)
		}
	}
}

func TestLocalTakeoverAndKLTVShiftGuardDecay(t *testing.T) {
	b, err := LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	priv, pub := testSigningKeyPair(7)
	// Replaceable runtime bundle signed with an Ed25519 trust root.
	custom := cloneBundle(t, b)
	custom.ReworkRisk[0] = [2]float64{0.91, 0.09}
	signReplacementBundle(t, custom, priv, testKeyID)
	raw, err := custom.CanonicalBytes()
	if err != nil {
		t.Fatal(err)
	}
	reloaded, err := ParseStarterBundle(raw, WithTrustedKey(testKeyID, pub))
	if err != nil {
		t.Fatalf("ParseStarterBundle(custom): %v", err)
	}

	env := DefaultCompatEnv()
	cfg := DefaultBlendConfig() // w=12.0
	cfg.Trust.TrustedKeys = map[string]ed25519.PublicKey{testKeyID: pub}

	// Part A: Aligned local stream yields monotonic natural decay w/(w+n) with ShiftGuardFactor=1.
	prevShare := 2.0
	for _, n := range []float64{0, 6, 12, 24, 60, 120} {
		var loc []float64
		if n > 0 {
			loc = []float64{n * 0.90, n * 0.10}
		}
		res := BlendPosterior(reloaded, SpecialistReworkRisk, 0, loc, env, testNowUnix, cfg)
		if res.Abstained || !res.UsedStarter {
			t.Fatalf("aligned n=%v unexpectedly abstained: %+v", n, res)
		}
		if res.ShiftGuardFactor != 1.0 {
			t.Fatalf("aligned n=%v triggered shift guard (%v), TV=%v KL=%v", n, res.ShiftGuardFactor, res.TotalVariation, res.KLDivergence)
		}
		if res.LocalTakeoverDecay >= prevShare {
			t.Fatalf("LocalTakeoverDecay did not decrease monotonically: n=%v got=%v prev=%v", n, res.LocalTakeoverDecay, prevShare)
		}
		prevShare = res.LocalTakeoverDecay
	}

	// Part B: Regime shift (all rework [0, k] against starter [0.91, 0.09]) activates KL/TV shift guard.
	r1 := BlendPosterior(reloaded, SpecialistReworkRisk, 0, []float64{0, 1}, env, testNowUnix, cfg)
	r6 := BlendPosterior(reloaded, SpecialistReworkRisk, 0, []float64{0, 6}, env, testNowUnix, cfg)
	r12 := BlendPosterior(reloaded, SpecialistReworkRisk, 0, []float64{0, 12}, env, testNowUnix, cfg)

	if r6.TotalVariation <= 0.85 || r6.KLDivergence <= 2.0 {
		t.Fatalf("expected high TV/KL under regime flip, got TV=%v KL=%v", r6.TotalVariation, r6.KLDivergence)
	}
	if r6.ShiftGuardFactor >= r1.ShiftGuardFactor || r12.ShiftGuardFactor >= r6.ShiftGuardFactor {
		t.Fatalf("ShiftGuardFactor should decay monotonically with shifted local samples: r1=%v r6=%v r12=%v",
			r1.ShiftGuardFactor, r6.ShiftGuardFactor, r12.ShiftGuardFactor)
	}
	if r6.EffectivePriorWeight >= cfg.PriorWeight*0.25 {
		t.Fatalf("expected sharp shift-guard damping at n=6, got EffectivePriorWeight=%v", r6.EffectivePriorWeight)
	}
	if r6.AdvisoryMode != ModeShiftDamped {
		t.Fatalf("expected AdvisoryMode=%q under shift, got %q", ModeShiftDamped, r6.AdvisoryMode)
	}
	if r6.PredictionIndex != 1 || r6.Probabilities[1] <= 0.85 {
		t.Fatalf("shifted local stream should take over class=1 by n=6, got idx=%d probs=%v", r6.PredictionIndex, r6.Probabilities)
	}
}

func TestAllFourSpecialistsActiveAndNormalized(t *testing.T) {
	b, err := LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	env := DefaultCompatEnv()
	cfg := DefaultBlendConfig()

	specs := []struct {
		spec SpecialistID
		rows int
		cols int
	}{
		{SpecialistDuration, DurationContexts, DurationClasses},
		{SpecialistReworkRisk, ReworkRiskContexts, ReworkRiskClasses},
		{SpecialistEligibilityWake, EligibilityWakeContexts, EligibilityWakeClasses},
		{SpecialistTaperCache, TaperCacheContexts, TaperCacheClasses},
	}
	for _, sp := range specs {
		for idx := 0; idx < sp.rows; idx++ {
			res := BlendPosterior(b, sp.spec, idx, nil, env, testNowUnix, cfg)
			if res.Abstained || !res.UsedStarter {
				t.Fatalf("%s[%d] abstained unexpectedly: %+v", sp.spec, idx, res)
			}
			if len(res.Probabilities) != sp.cols {
				t.Fatalf("%s[%d] probs len=%d, want %d", sp.spec, idx, len(res.Probabilities), sp.cols)
			}
			var sum float64
			for _, p := range res.Probabilities {
				sum += p
			}
			if math.Abs(sum-1.0) > 1e-6 {
				t.Fatalf("%s[%d] probs sum=%g != 1.0", sp.spec, idx, sum)
			}
		}
	}
}

func TestFitAdditiveSoftmaxDuration(t *testing.T) {
	var counts [DurationContexts][DurationClasses]float64
	for a := 0; a < 3; a++ {
		for b := 0; b < 3; b++ {
			ctx := 3*a + b
			slow := float64(4*(a+b) + 2)
			fast := float64(20 - 3*(a+b))
			med := 10.0
			counts[ctx] = [3]float64{fast, med, slow}
		}
	}
	mat := FitAdditiveSoftmaxDuration(counts)
	for i, row := range mat {
		var sum float64
		for _, v := range row {
			if v <= 0 || v >= 1 || math.IsNaN(v) {
				t.Fatalf("row %d invalid value %v", i, v)
			}
			sum += v
		}
		if math.Abs(sum-1.0) > 1e-9 {
			t.Fatalf("row %d sum=%v", i, sum)
		}
	}
	if mat[0][0] <= mat[8][0] || mat[8][2] <= mat[0][2] {
		t.Fatalf("additive softmax failed to capture fast->slow gradient: row0=%v row8=%v", mat[0], mat[8])
	}

	// Regression: large real-world telemetry counts (1000x scale) must stay
	// strictly inside (0, 1) without gradient explosion or softmax saturation.
	var large [DurationContexts][DurationClasses]float64
	for i := range counts {
		for k := range counts[i] {
			large[i][k] = counts[i][k] * 1000.0
		}
	}
	largeMat := FitAdditiveSoftmaxDuration(large)
	for i, row := range largeMat {
		var sum float64
		for _, v := range row {
			if v <= 0 || v >= 1 || math.IsNaN(v) || math.IsInf(v, 0) {
				t.Fatalf("large-corpus row %d invalid value %v", i, v)
			}
			sum += v
		}
		if math.Abs(sum-1.0) > 1e-9 {
			t.Fatalf("large-corpus row %d sum=%v", i, sum)
		}
	}
	if largeMat[0][0] <= largeMat[8][0] || largeMat[8][2] <= largeMat[0][2] {
		t.Fatalf("large-corpus additive softmax lost gradient: row0=%v row8=%v", largeMat[0], largeMat[8])
	}
}

func TestFariStarterAdvisoryGateParity(t *testing.T) {
	if !strings.Contains(string(EmbeddedBundleJSON()), `"schema_version":"nectere/starter-memoria/v1"`) {
		t.Fatal("embedded JSON missing canonical schema header")
	}

	// Default zeroed input must fail closed.
	decDef, err := EvaluateAdvisoryGate(DefaultEvalStarterAdvisoryGateInput())
	if err != nil {
		t.Fatalf("EvaluateAdvisoryGate(default) error: %v", err)
	}
	if decDef.Allow || decDef.AdvisoryMode != ModeAbstain || decDef.AbstainReason != AbstainDigestMismatch {
		t.Fatalf("default gate input must fail closed: %+v", decDef)
	}

	baseGood := EvalStarterAdvisoryGateInput{
		DigestOk:      true,
		SchemaOk:      true,
		SourceTrusted: true,
		EnvOk:         true,
		FreshOk:       true,
		TiedPosterior: false,
	}
	decGood, err := EvaluateAdvisoryGate(baseGood)
	if err != nil || !decGood.Allow || decGood.AbstainReason != AbstainNone || decGood.AdvisoryMode != ModeStarterActive {
		t.Fatalf("valid gate input should allow starter_active: %+v err=%v", decGood, err)
	}

	// Precedence & single-fault checks.
	faults := []struct {
		name   string
		mutate func(*EvalStarterAdvisoryGateInput)
		want   AbstainReason
	}{
		{"digest", func(in *EvalStarterAdvisoryGateInput) { in.DigestOk = false }, AbstainDigestMismatch},
		{"schema", func(in *EvalStarterAdvisoryGateInput) { in.SchemaOk = false }, AbstainSchemaMismatch},
		{"source", func(in *EvalStarterAdvisoryGateInput) { in.SourceTrusted = false }, AbstainUntrustedSource},
		{"env", func(in *EvalStarterAdvisoryGateInput) { in.EnvOk = false }, AbstainEnvMismatch},
		{"fresh", func(in *EvalStarterAdvisoryGateInput) { in.FreshOk = false }, AbstainExpiredOrStale},
		{"tied", func(in *EvalStarterAdvisoryGateInput) { in.TiedPosterior = true }, AbstainTiedPosterior},
	}
	for _, f := range faults {
		in := baseGood
		f.mutate(&in)
		dec, err := EvaluateAdvisoryGate(in)
		if err != nil {
			t.Fatalf("%s error: %v", f.name, err)
		}
		if dec.Allow || dec.AbstainReason != f.want || dec.AdvisoryMode != ModeAbstain {
			t.Fatalf("gate fault %s gave %+v, want %q", f.name, dec, f.want)
		}
	}
}
