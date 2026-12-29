package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

const (
	daySec = int64(86400)

	embeddedCreatedUnix  = int64(1797724800) // 2026-12-20T00:00:00Z
	embeddedExpiresUnix  = int64(1805500800) // 2027-03-20T00:00:00Z
	embeddedPayloadSHA   = "795726091382d819a3abaf7fe8a0051672f6a99ba26a284fd3ad7b657a34900d"
	embeddedBundleVer    = "2026.12.22-v1"
	testSigningKeyID     = "test-starter-check-k1"
	threshold45DaysSec   = 45 * daySec // 3888000
	threshold30DaysSec   = 30 * daySec // 2592000
	threshold14DaysSec   = 14 * daySec // 1209600
	threshold7DaysSec    = 7 * daySec  // 604800
	testFixedHealthyUnix = int64(1798243200)
)

func testKeyPair(seedByte byte) (ed25519.PrivateKey, ed25519.PublicKey) {
	seed := make([]byte, ed25519.SeedSize)
	for i := range seed {
		seed[i] = seedByte + byte(i)
	}
	priv := ed25519.NewKeyFromSeed(seed)
	return priv, priv.Public().(ed25519.PublicKey)
}

func fixedClock(unixSec int64) func() time.Time {
	return func() time.Time {
		return time.Unix(unixSec, 0).UTC()
	}
}

func signedTestBundle(t *testing.T, priv ed25519.PrivateKey, keyID string, mut func(*startermemoria.StarterBundle)) (*startermemoria.StarterBundle, []byte) {
	t.Helper()
	b, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	b.Source = startermemoria.SourceSignedLocal
	if mut != nil {
		mut(b)
	}
	if err := b.Sign(priv, keyID); err != nil {
		t.Fatalf("Sign: %v", err)
	}
	raw, err := b.CanonicalBytes()
	if err != nil {
		t.Fatalf("CanonicalBytes: %v", err)
	}
	return b, raw
}

func TestEmbeddedBaselineAndDigestsUnmutated(t *testing.T) {
	if startermemoria.EmbeddedBundleSHA256 != "473eef5584e2eee81b0f00ba6a9b0a43877cc61df8b9e6d5fb030dc4cc80c8d9" {
		t.Fatalf("EmbeddedBundleSHA256 unexpectedly altered: %s", startermemoria.EmbeddedBundleSHA256)
	}
	rawSum := sha256.Sum256(startermemoria.EmbeddedBundleJSON())
	if got := hex.EncodeToString(rawSum[:]); got != startermemoria.EmbeddedBundleSHA256 {
		t.Fatalf("embedded JSON SHA256 = %s, want %s", got, startermemoria.EmbeddedBundleSHA256)
	}

	for _, mode := range []string{modeReport, modeRelease} {
		rep := evaluateStarter(checkOptions{
			Mode:  mode,
			Clock: fixedClock(testFixedHealthyUnix),
		})
		if !rep.OK || rep.Verdict != "allow" || rep.Severity != "ok" || rep.Reason != "fresh" {
			t.Fatalf("mode=%s baseline failed: %+v", mode, rep)
		}
		if rep.BundleVersion != embeddedBundleVer || rep.SchemaVersion != startermemoria.SchemaVersion || rep.Source != startermemoria.SourceEmbeddedPinned {
			t.Fatalf("mode=%s unexpected metadata: %+v", mode, rep)
		}
		if rep.FullBundleSHA256 != startermemoria.EmbeddedBundleSHA256 || rep.PayloadSHA256 != embeddedPayloadSHA {
			t.Fatalf("mode=%s digest mismatch: full=%s payload=%s", mode, rep.FullBundleSHA256, rep.PayloadSHA256)
		}
		if rep.CreatedAtUnix != embeddedCreatedUnix || rep.ExpiresAtUnix != embeddedExpiresUnix || rep.EffectiveDeadlineUnix != embeddedExpiresUnix {
			t.Fatalf("mode=%s timing mismatch: %+v", mode, rep)
		}
		if !rep.DigestOK || !rep.SchemaOK || !rep.ProvenanceOK || !rep.EnvOK || !rep.FreshOK {
			t.Fatalf("mode=%s checks not all true: %+v", mode, rep)
		}
	}
}

func TestContractEThresholdsPlusMinusOneSecond(t *testing.T) {
	cases := []struct {
		name              string
		nowUnix           int64
		wantRemaining     int64
		wantReportOK      bool
		wantReportVerdict string
		wantReportSev     string
		wantReleaseOK     bool
		wantReleaseVerd   string
		wantReleaseSev    string
		wantReason        string
	}{
		{
			name:              "future_creation_minus_1s",
			nowUnix:           embeddedCreatedUnix - 1,
			wantRemaining:     0,
			wantReportOK:      false,
			wantReportVerdict: "fail",
			wantReportSev:     "critical",
			wantReleaseOK:     false,
			wantReleaseVerd:   "block",
			wantReleaseSev:    "critical",
			wantReason:        "future_creation",
		},
		{
			name:              "exact_creation",
			nowUnix:           embeddedCreatedUnix,
			wantRemaining:     embeddedExpiresUnix - embeddedCreatedUnix,
			wantReportOK:      true,
			wantReportVerdict: "allow",
			wantReportSev:     "ok",
			wantReleaseOK:     true,
			wantReleaseVerd:   "allow",
			wantReleaseSev:    "ok",
			wantReason:        "fresh",
		},
		{
			name:              "45d_plus_1s",
			nowUnix:           embeddedExpiresUnix - threshold45DaysSec - 1,
			wantRemaining:     threshold45DaysSec + 1,
			wantReportOK:      true,
			wantReportVerdict: "allow",
			wantReportSev:     "ok",
			wantReleaseOK:     true,
			wantReleaseVerd:   "allow",
			wantReleaseSev:    "ok",
			wantReason:        "fresh",
		},
		{
			name:              "45d_exact",
			nowUnix:           embeddedExpiresUnix - threshold45DaysSec,
			wantRemaining:     threshold45DaysSec,
			wantReportOK:      true,
			wantReportVerdict: "warn",
			wantReportSev:     "warn",
			wantReleaseOK:     true,
			wantReleaseVerd:   "allow",
			wantReleaseSev:    "warn",
			wantReason:        "review_45d",
		},
		{
			name:              "45d_minus_1s",
			nowUnix:           embeddedExpiresUnix - threshold45DaysSec + 1,
			wantRemaining:     threshold45DaysSec - 1,
			wantReportOK:      true,
			wantReportVerdict: "warn",
			wantReportSev:     "warn",
			wantReleaseOK:     true,
			wantReleaseVerd:   "allow",
			wantReleaseSev:    "warn",
			wantReason:        "review_45d",
		},
		{
			name:              "30d_plus_1s",
			nowUnix:           embeddedExpiresUnix - threshold30DaysSec - 1,
			wantRemaining:     threshold30DaysSec + 1,
			wantReportOK:      true,
			wantReportVerdict: "warn",
			wantReportSev:     "warn",
			wantReleaseOK:     true,
			wantReleaseVerd:   "allow",
			wantReleaseSev:    "warn",
			wantReason:        "review_45d",
		},
		{
			name:              "30d_exact",
			nowUnix:           embeddedExpiresUnix - threshold30DaysSec,
			wantRemaining:     threshold30DaysSec,
			wantReportOK:      true,
			wantReportVerdict: "warn",
			wantReportSev:     "warn",
			wantReleaseOK:     true,
			wantReleaseVerd:   "allow",
			wantReleaseSev:    "warn",
			wantReason:        "candidate_due_30d",
		},
		{
			name:              "30d_minus_1s",
			nowUnix:           embeddedExpiresUnix - threshold30DaysSec + 1,
			wantRemaining:     threshold30DaysSec - 1,
			wantReportOK:      true,
			wantReportVerdict: "warn",
			wantReportSev:     "warn",
			wantReleaseOK:     true,
			wantReleaseVerd:   "allow",
			wantReleaseSev:    "warn",
			wantReason:        "candidate_due_30d",
		},
		{
			name:              "14d_plus_1s",
			nowUnix:           embeddedExpiresUnix - threshold14DaysSec - 1,
			wantRemaining:     threshold14DaysSec + 1,
			wantReportOK:      true,
			wantReportVerdict: "warn",
			wantReportSev:     "warn",
			wantReleaseOK:     true,
			wantReleaseVerd:   "allow",
			wantReleaseSev:    "warn",
			wantReason:        "candidate_due_30d",
		},
		{
			name:              "14d_exact_release_blocks",
			nowUnix:           embeddedExpiresUnix - threshold14DaysSec,
			wantRemaining:     threshold14DaysSec,
			wantReportOK:      true,
			wantReportVerdict: "warn",
			wantReportSev:     "warn",
			wantReleaseOK:     false,
			wantReleaseVerd:   "block",
			wantReleaseSev:    "critical",
			wantReason:        "release_block_14d",
		},
		{
			name:              "14d_minus_1s",
			nowUnix:           embeddedExpiresUnix - threshold14DaysSec + 1,
			wantRemaining:     threshold14DaysSec - 1,
			wantReportOK:      true,
			wantReportVerdict: "warn",
			wantReportSev:     "warn",
			wantReleaseOK:     false,
			wantReleaseVerd:   "block",
			wantReleaseSev:    "critical",
			wantReason:        "release_block_14d",
		},
		{
			name:              "7d_plus_1s",
			nowUnix:           embeddedExpiresUnix - threshold7DaysSec - 1,
			wantRemaining:     threshold7DaysSec + 1,
			wantReportOK:      true,
			wantReportVerdict: "warn",
			wantReportSev:     "warn",
			wantReleaseOK:     false,
			wantReleaseVerd:   "block",
			wantReleaseSev:    "critical",
			wantReason:        "release_block_14d",
		},
		{
			name:              "7d_exact_escalates",
			nowUnix:           embeddedExpiresUnix - threshold7DaysSec,
			wantRemaining:     threshold7DaysSec,
			wantReportOK:      true,
			wantReportVerdict: "warn",
			wantReportSev:     "escalate",
			wantReleaseOK:     false,
			wantReleaseVerd:   "block",
			wantReleaseSev:    "critical",
			wantReason:        "escalate_7d",
		},
		{
			name:              "7d_minus_1s",
			nowUnix:           embeddedExpiresUnix - threshold7DaysSec + 1,
			wantRemaining:     threshold7DaysSec - 1,
			wantReportOK:      true,
			wantReportVerdict: "warn",
			wantReportSev:     "escalate",
			wantReleaseOK:     false,
			wantReleaseVerd:   "block",
			wantReleaseSev:    "critical",
			wantReason:        "escalate_7d",
		},
		{
			name:              "expiry_minus_1s_still_valid",
			nowUnix:           embeddedExpiresUnix - 1,
			wantRemaining:     1,
			wantReportOK:      true,
			wantReportVerdict: "warn",
			wantReportSev:     "escalate",
			wantReleaseOK:     false,
			wantReleaseVerd:   "block",
			wantReleaseSev:    "critical",
			wantReason:        "escalate_7d",
		},
		{
			name:              "exact_expiry_fails_both",
			nowUnix:           embeddedExpiresUnix,
			wantRemaining:     0,
			wantReportOK:      false,
			wantReportVerdict: "fail",
			wantReportSev:     "critical",
			wantReleaseOK:     false,
			wantReleaseVerd:   "block",
			wantReleaseSev:    "critical",
			wantReason:        "expired_or_stale",
		},
		{
			name:              "expiry_plus_1s_fails_both",
			nowUnix:           embeddedExpiresUnix + 1,
			wantRemaining:     -1,
			wantReportOK:      false,
			wantReportVerdict: "fail",
			wantReportSev:     "critical",
			wantReleaseOK:     false,
			wantReleaseVerd:   "block",
			wantReleaseSev:    "critical",
			wantReason:        "expired_or_stale",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rep := evaluateStarter(checkOptions{
				Mode:  modeReport,
				Clock: fixedClock(tc.nowUnix),
			})
			if rep.OK != tc.wantReportOK || rep.Verdict != tc.wantReportVerdict || rep.Severity != tc.wantReportSev || rep.Reason != tc.wantReason || rep.SecondsRemaining != tc.wantRemaining {
				t.Fatalf("report mismatch: got ok=%v verdict=%q sev=%q reason=%q rem=%d; want ok=%v verdict=%q sev=%q reason=%q rem=%d",
					rep.OK, rep.Verdict, rep.Severity, rep.Reason, rep.SecondsRemaining,
					tc.wantReportOK, tc.wantReportVerdict, tc.wantReportSev, tc.wantReason, tc.wantRemaining)
			}

			rel := evaluateStarter(checkOptions{
				Mode:  modeRelease,
				Clock: fixedClock(tc.nowUnix),
			})
			if rel.OK != tc.wantReleaseOK || rel.Verdict != tc.wantReleaseVerd || rel.Severity != tc.wantReleaseSev || rel.Reason != tc.wantReason || rel.SecondsRemaining != tc.wantRemaining {
				t.Fatalf("release mismatch: got ok=%v verdict=%q sev=%q reason=%q rem=%d; want ok=%v verdict=%q sev=%q reason=%q rem=%d",
					rel.OK, rel.Verdict, rel.Severity, rel.Reason, rel.SecondsRemaining,
					tc.wantReleaseOK, tc.wantReleaseVerd, tc.wantReleaseSev, tc.wantReason, tc.wantRemaining)
			}
		})
	}
}

func TestCheckedArithmeticOverflowEarlierMaxAgeAndDisabledMaxAge(t *testing.T) {
	priv, pub := testKeyPair(21)
	trust := startermemoria.TrustAnchor{
		TrustedKeys: map[string]ed25519.PublicKey{testSigningKeyID: pub},
	}

	t.Run("checked_deadline_overflow", func(t *testing.T) {
		nearMaxCreated := int64(math.MaxInt64 - 60*daySec)
		_, raw := signedTestBundle(t, priv, testSigningKeyID, func(b *startermemoria.StarterBundle) {
			b.CreatedAtUnix = nearMaxCreated
			b.ExpiresAtUnix = math.MaxInt64
		})

		// created + 120d + 1 overflows int64, so checked arithmetic keeps EffectiveDeadlineUnix == MaxInt64.
		rep := evaluateStarter(checkOptions{
			Mode:     modeRelease,
			RawBytes: raw,
			Trust:    trust,
			MaxAge:   120 * 24 * time.Hour,
			Clock:    fixedClock(nearMaxCreated + 10*daySec),
		})
		if !rep.OK || !rep.FreshOK || rep.EffectiveDeadlineUnix != math.MaxInt64 || rep.SecondsRemaining != 50*daySec {
			t.Fatalf("overflow deadline wrapped or failed: %+v", rep)
		}

		// Also verify tight 100s window near MaxInt64 in report mode (50s remaining).
		tightCreated := int64(math.MaxInt64 - 100)
		_, rawTight := signedTestBundle(t, priv, testSigningKeyID, func(b *startermemoria.StarterBundle) {
			b.CreatedAtUnix = tightCreated
			b.ExpiresAtUnix = math.MaxInt64
		})
		repTight := evaluateStarter(checkOptions{
			Mode:     modeReport,
			RawBytes: rawTight,
			Trust:    trust,
			MaxAge:   200 * time.Second,
			Clock:    fixedClock(tightCreated + 50),
		})
		if !repTight.OK || !repTight.FreshOK || repTight.EffectiveDeadlineUnix != math.MaxInt64 || repTight.SecondsRemaining != 50 {
			t.Fatalf("tight overflow deadline wrapped or failed: %+v", repTight)
		}

		// Direct helper edge checks: exact MaxInt64 before +1, and huge maxAgeSec.
		if got := computeEffectiveDeadline(1000, math.MaxInt64, math.MaxInt64-1000, true); got != math.MaxInt64 {
			t.Fatalf("computeEffectiveDeadline exact MaxInt64+1 overflow = %d, want MaxInt64", got)
		}
		if got := computeEffectiveDeadline(embeddedCreatedUnix, embeddedExpiresUnix, math.MaxInt64-10, true); got != embeddedExpiresUnix {
			t.Fatalf("computeEffectiveDeadline huge maxAge = %d, want %d", got, embeddedExpiresUnix)
		}
		hugeSec := int64(math.MaxInt64 - 10)
		repHuge := evaluateStarter(checkOptions{
			Mode:         modeReport,
			MaxAgeSecPtr: &hugeSec,
			Clock:        fixedClock(testFixedHealthyUnix),
		})
		if !repHuge.OK || repHuge.EffectiveDeadlineUnix != embeddedExpiresUnix {
			t.Fatalf("MaxAgeSecPtr overflow failed: %+v", repHuge)
		}
	})

	t.Run("earlier_max_age_strict_boundary", func(t *testing.T) {
		maxAge := 30 * 24 * time.Hour // 30d (< 90d embedded expires)
		wantDeadline := embeddedCreatedUnix + int64(maxAge/time.Second) + 1

		// 1s before deadline: fresh, but <=14d so report warns and release blocks.
		rBefore := evaluateStarter(checkOptions{
			Mode:   modeReport,
			MaxAge: maxAge,
			Clock:  fixedClock(wantDeadline - 1),
		})
		if !rBefore.OK || !rBefore.FreshOK || rBefore.EffectiveDeadlineUnix != wantDeadline || rBefore.SecondsRemaining != 1 {
			t.Fatalf("earlier maxAge -1s report failed: %+v", rBefore)
		}
		relBefore := evaluateStarter(checkOptions{
			Mode:   modeRelease,
			MaxAge: maxAge,
			Clock:  fixedClock(wantDeadline - 1),
		})
		if relBefore.OK || relBefore.Verdict != "block" || relBefore.Reason != "escalate_7d" {
			t.Fatalf("earlier maxAge -1s release should block: %+v", relBefore)
		}

		// Exact deadline: expired_or_stale in both.
		for _, m := range []string{modeReport, modeRelease} {
			rAt := evaluateStarter(checkOptions{
				Mode:   m,
				MaxAge: maxAge,
				Clock:  fixedClock(wantDeadline),
			})
			if rAt.OK || rAt.FreshOK || rAt.SecondsRemaining != 0 || rAt.Reason != "expired_or_stale" {
				t.Fatalf("mode=%s earlier maxAge exact expiry failed: %+v", m, rAt)
			}
		}

		// >14d before earlier maxAge deadline: release passes!
		relHealthy := evaluateStarter(checkOptions{
			Mode:   modeRelease,
			MaxAge: maxAge,
			Clock:  fixedClock(wantDeadline - threshold14DaysSec - 1),
		})
		if !relHealthy.OK || relHealthy.Verdict != "allow" {
			t.Fatalf("earlier maxAge >14d release should allow: %+v", relHealthy)
		}
	})

	t.Run("disabled_max_age_respects_expires", func(t *testing.T) {
		longExpires := embeddedCreatedUnix + 120*daySec
		_, raw := signedTestBundle(t, priv, testSigningKeyID, func(b *startermemoria.StarterBundle) {
			b.ExpiresAtUnix = longExpires
		})

		// At day 100: fails with default 90d maxAge, succeeds when maxAge disabled (<0).
		day100 := embeddedCreatedUnix + 100*daySec
		repDefault := evaluateStarter(checkOptions{
			Mode:     modeReport,
			RawBytes: raw,
			Trust:    trust,
			Clock:    fixedClock(day100),
		})
		if repDefault.OK || repDefault.FreshOK || repDefault.Reason != "expired_or_stale" {
			t.Fatalf("day 100 with default maxAge should be stale: %+v", repDefault)
		}

		repDisabled := evaluateStarter(checkOptions{
			Mode:          modeRelease,
			RawBytes:      raw,
			Trust:         trust,
			MaxAge:        -1,
			MaxAgeDisable: true,
			Clock:         fixedClock(day100),
		})
		if !repDisabled.OK || !repDisabled.FreshOK || !repDisabled.MaxAgeDisabled || repDisabled.EffectiveDeadlineUnix != longExpires || repDisabled.SecondsRemaining != 20*daySec {
			t.Fatalf("day 100 with disabled maxAge should allow: %+v", repDisabled)
		}

		// Still expires at longExpires even when maxAge is disabled.
		repExp := evaluateStarter(checkOptions{
			Mode:          modeReport,
			RawBytes:      raw,
			Trust:         trust,
			MaxAge:        -1,
			MaxAgeDisable: true,
			Clock:         fixedClock(longExpires),
		})
		if repExp.OK || repExp.FreshOK || repExp.Reason != "expired_or_stale" {
			t.Fatalf("disabled maxAge must still enforce expires: %+v", repExp)
		}
	})

	t.Run("invalid_timestamp_window", func(t *testing.T) {
		_, raw := signedTestBundle(t, priv, testSigningKeyID, func(b *startermemoria.StarterBundle) {
			b.ExpiresAtUnix = b.CreatedAtUnix
		})
		for _, m := range []string{modeReport, modeRelease} {
			rep := evaluateStarter(checkOptions{
				Mode:     m,
				RawBytes: raw,
				Trust:    trust,
				Clock:    fixedClock(embeddedCreatedUnix),
			})
			if rep.OK || rep.FreshOK || rep.Reason != "expired_or_stale" {
				t.Fatalf("mode=%s zero-length window should fail closed: %+v", m, rep)
			}
		}
	})
}

func TestTamperReplacedPinAndProvenanceControls(t *testing.T) {
	embeddedBytes := startermemoria.EmbeddedBundleJSON()
	priv, pub := testKeyPair(33)
	roguePriv, _ := testKeyPair(77)

	assertFailsBoth := func(t *testing.T, name string, baseOpts checkOptions, wantReason string) {
		t.Helper()
		for _, m := range []string{modeReport, modeRelease} {
			opts := baseOpts
			opts.Mode = m
			opts.Clock = fixedClock(testFixedHealthyUnix)
			rep := evaluateStarter(opts)
			if rep.OK || rep.Reason != wantReason || rep.Severity != "critical" {
				t.Fatalf("%s (%s): got ok=%v reason=%q sev=%q, want ok=false reason=%q sev=critical",
					name, m, rep.OK, rep.Reason, rep.Severity, wantReason)
			}
		}
	}

	// 1. Replaced JSON with unchanged EmbeddedBundleSHA256 pin (recomputed inner digest).
	replacedEmbedded, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatal(err)
	}
	replacedEmbedded.Duration[0] = [3]float64{0.10, 0.20, 0.70}
	if err := replacedEmbedded.SetDigest(); err != nil {
		t.Fatal(err)
	}
	replacedRaw, err := replacedEmbedded.CanonicalBytes()
	if err != nil {
		t.Fatal(err)
	}
	// Without explicit pin override: fails provenance against compile-time EmbeddedBundleSHA256.
	assertFailsBoth(t, "replaced_embedded_no_anchor", checkOptions{RawBytes: replacedRaw}, "untrusted_source")
	// With unchanged compile-time pin explicitly checked: fails digest mismatch.
	assertFailsBoth(t, "replaced_json_unchanged_pin", checkOptions{
		RawBytes:    replacedRaw,
		ExpectedPin: startermemoria.EmbeddedBundleSHA256,
	}, "digest_mismatch")

	// 2. Invalid inner bundle_sha256 digest (canonical JSON, full pin updated, inner digest corrupted).
	badInner := make([]byte, len(embeddedBytes))
	copy(badInner, embeddedBytes)
	flipTarget := []byte(`"bundle_sha256":"` + embeddedPayloadSHA[:4])
	replacement := []byte(`"bundle_sha256":"` + "ffff")
	if bytes.Equal(flipTarget, replacement) {
		t.Fatal("test setup collision")
	}
	badInner = bytes.Replace(badInner, flipTarget, replacement, 1)
	badInnerPinSum := sha256.Sum256(badInner)
	badInnerPin := hex.EncodeToString(badInnerPinSum[:])
	assertFailsBoth(t, "invalid_inner_digest_even_with_full_pin", checkOptions{
		RawBytes:    badInner,
		ExpectedPin: badInnerPin,
	}, "digest_mismatch")

	// 3. Non-canonical JSON whitespace / unknown field / corrupted JSON.
	assertFailsBoth(t, "non_canonical_whitespace", checkOptions{
		RawBytes: append([]byte(" "), embeddedBytes...),
	}, "digest_mismatch")
	assertFailsBoth(t, "corrupted_json", checkOptions{
		RawBytes: []byte("{not-json"),
	}, "digest_mismatch")

	// 4. Signed-local vs embedded provenance, rogue signer, and post-sign tamper.
	_, signedRaw := signedTestBundle(t, priv, testSigningKeyID, func(b *startermemoria.StarterBundle) {
		b.Duration[0] = [3]float64{0.60, 0.25, 0.15}
	})
	trust := startermemoria.TrustAnchor{
		TrustedKeys: map[string]ed25519.PublicKey{testSigningKeyID: pub},
	}
	for _, m := range []string{modeReport, modeRelease} {
		rep := evaluateStarter(checkOptions{
			Mode:     m,
			RawBytes: signedRaw,
			Trust:    trust,
			Clock:    fixedClock(testFixedHealthyUnix),
		})
		if !rep.OK || rep.Source != startermemoria.SourceSignedLocal || !rep.ProvenanceOK || !rep.DigestOK {
			t.Fatalf("signed-local (%s) failed unexpectedly: %+v", m, rep)
		}
	}
	// Missing trust anchor rejects signed-local.
	assertFailsBoth(t, "signed_local_missing_trust", checkOptions{RawBytes: signedRaw}, "untrusted_source")

	// Rogue signer rejected.
	_, rogueRaw := signedTestBundle(t, roguePriv, "rogue-key", nil)
	assertFailsBoth(t, "rogue_signer", checkOptions{RawBytes: rogueRaw, Trust: trust}, "untrusted_source")

	// Post-sign tamper with recomputed inner digest fails signature verification.
	tamperedSigned, _ := signedTestBundle(t, priv, testSigningKeyID, nil)
	tamperedSigned.Duration[0] = [3]float64{0.20, 0.30, 0.50}
	if err := tamperedSigned.SetDigest(); err != nil {
		t.Fatal(err)
	}
	tamperedRaw, err := tamperedSigned.CanonicalBytes()
	if err != nil {
		t.Fatal(err)
	}
	assertFailsBoth(t, "signed_post_tamper", checkOptions{RawBytes: tamperedRaw, Trust: trust}, "digest_mismatch")

	// 5. Invalid schema (signed with trusted key, stochastic invariant broken).
	_, badSchemaRaw := signedTestBundle(t, priv, testSigningKeyID, func(b *startermemoria.StarterBundle) {
		b.Duration[0] = [3]float64{0.50, 0.50, 0.50}
	})
	assertFailsBoth(t, "invalid_schema", checkOptions{RawBytes: badSchemaRaw, Trust: trust}, "schema_mismatch")

	// 6. Incompatible environment.
	wrongEnv := startermemoria.DefaultCompatEnv()
	wrongEnv.ProtocolFamily = "other-protocol"
	assertFailsBoth(t, "env_mismatch", checkOptions{TargetEnv: &wrongEnv}, "env_mismatch")

	// 7. Struct-level tamper caught via VerifyDigest / VerifyProvenance.
	mutStruct, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatal(err)
	}
	mutStruct.Duration[0] = [3]float64{0.10, 0.20, 0.70}
	assertFailsBoth(t, "struct_tamper", checkOptions{Bundle: mutStruct}, "digest_mismatch")
}

func TestStaleFallbackLocalObservationsAndEmptyStore(t *testing.T) {
	b, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	env := startermemoria.DefaultCompatEnv()
	cfg := startermemoria.DefaultBlendConfig()

	// At exact expiry and +1s: starter-check fails both modes AND BlendPosterior
	// falls back cleanly to local-only (with observations) or abstains nil (empty store).
	for _, ts := range []int64{embeddedExpiresUnix, embeddedExpiresUnix + 1} {
		for _, m := range []string{modeReport, modeRelease} {
			rep := evaluateStarter(checkOptions{
				Mode:  m,
				Clock: fixedClock(ts),
			})
			if rep.OK || rep.FreshOK || rep.Reason != "expired_or_stale" {
				t.Fatalf("ts=%d mode=%s expected expired_or_stale failure, got %+v", ts, m, rep)
			}
		}

		// Local observations fallback: pure normalized empirical distribution, 0 prior weight.
		resLocal := startermemoria.BlendPosterior(b, startermemoria.SpecialistDuration, 0, []float64{5, 1, 0}, env, ts, cfg)
		if !resLocal.Abstained || resLocal.AbstainReason != startermemoria.AbstainExpiredOrStale ||
			resLocal.UsedStarter || resLocal.EffectivePriorWeight != 0 || resLocal.AdvisoryMode != startermemoria.ModeAbstain {
			t.Fatalf("ts=%d local fallback did not abstain cleanly: %+v", ts, resLocal)
		}
		if resLocal.LocalEvidenceCount != 6 || resLocal.PredictionIndex != 0 || len(resLocal.Probabilities) != 3 ||
			math.Abs(resLocal.Probabilities[0]-(5.0/6.0)) > 1e-9 {
			t.Fatalf("ts=%d local empirical fallback wrong: %+v", ts, resLocal)
		}

		// Empty store fallback: abstain with nil probabilities and PredictionIndex=-1.
		resEmpty := startermemoria.BlendPosterior(b, startermemoria.SpecialistDuration, 0, nil, env, ts, cfg)
		if !resEmpty.Abstained || resEmpty.AbstainReason != startermemoria.AbstainExpiredOrStale ||
			resEmpty.UsedStarter || resEmpty.EffectivePriorWeight != 0 || resEmpty.AdvisoryMode != startermemoria.ModeAbstain {
			t.Fatalf("ts=%d empty fallback did not abstain cleanly: %+v", ts, resEmpty)
		}
		if resEmpty.LocalEvidenceCount != 0 || resEmpty.Probabilities != nil || resEmpty.LocalOnlyProbabilities != nil || resEmpty.PredictionIndex != -1 {
			t.Fatalf("ts=%d empty fallback leaked predictions: %+v", ts, resEmpty)
		}
	}

	// Contrast: 1s before expiry starter still informs BlendPosterior while release blocks.
	resBefore := startermemoria.BlendPosterior(b, startermemoria.SpecialistDuration, 0, nil, env, embeddedExpiresUnix-1, cfg)
	if resBefore.Abstained || !resBefore.UsedStarter || resBefore.AbstainReason != startermemoria.AbstainNone {
		t.Fatalf("1s before expiry should still use starter: %+v", resBefore)
	}
}

func TestCLIRealUTCAndNoPathsOrSecrets(t *testing.T) {
	// 1. CLI uses real UTC in both report and release modes (clock-independent assertion
	// so this test keeps passing even after March 20, 2027).
	for _, mode := range []string{modeReport, modeRelease} {
		var stdout, stderr bytes.Buffer
		before := time.Now().UTC().Unix()
		code := runCLI([]string{"--mode=" + mode, "--json"}, &stdout, &stderr)
		after := time.Now().UTC().Unix()

		if stderr.Len() != 0 {
			t.Fatalf("mode=%s unexpected stderr: %s", mode, stderr.String())
		}
		var rep Report
		if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
			t.Fatalf("mode=%s invalid JSON: %v\n%s", mode, err, stdout.String())
		}
		if rep.CheckedAtUnix < before || rep.CheckedAtUnix > after {
			t.Fatalf("mode=%s CheckedAtUnix=%d outside real UTC window [%d,%d]", mode, rep.CheckedAtUnix, before, after)
		}
		expected := evaluateStarter(checkOptions{
			Mode:  mode,
			Clock: fixedClock(rep.CheckedAtUnix),
		})
		if rep.OK != expected.OK || rep.Verdict != expected.Verdict || rep.Reason != expected.Reason {
			t.Fatalf("mode=%s CLI report %+v disagrees with fixed-clock %+v", mode, rep, expected)
		}
		wantCode := 0
		if !rep.OK {
			wantCode = 1
		}
		if code != wantCode {
			t.Fatalf("mode=%s exit code = %d, want %d", mode, code, wantCode)
		}
	}

	// 2. Unknown --now clock-override flag must be rejected (cannot fake release check).
	var outFake, errFake bytes.Buffer
	if code := runCLI([]string{"--mode=release", "--now=1798243200"}, &outFake, &errFake); code != 2 {
		t.Fatalf("--now flag must be rejected with code 2, got %d", code)
	}

	// 3. Disabling max-age in release mode must be rejected.
	var outMaxAge, errMaxAge bytes.Buffer
	if code := runCLI([]string{"--mode=release", "--max-age=-1h"}, &outMaxAge, &errMaxAge); code != 2 {
		t.Fatalf("--max-age=-1h in release mode must be rejected with code 2, got %d", code)
	}

	// 4. Invalid --mode must return exit code 2.
	var outBadMode, errBadMode bytes.Buffer
	if code := runCLI([]string{"--mode=invalid"}, &outBadMode, &errBadMode); code != 2 {
		t.Fatalf("invalid --mode exit code = %d, want 2", code)
	}

	// 5. File bundle check must not leak filesystem paths or signing key material.
	priv, pub := testKeyPair(55)
	pubHex := hex.EncodeToString(pub)
	privHex := hex.EncodeToString(priv)
	_, signedRaw := signedTestBundle(t, priv, testSigningKeyID, func(b *startermemoria.StarterBundle) {
		b.BundleVersion = "custom-local-v1"
		b.CreatedAtUnix = time.Now().UTC().Unix() - 60
		b.ExpiresAtUnix = b.CreatedAtUnix + 60*daySec
	})
	tmpDir := t.TempDir()
	bundleFile := filepath.Join(tmpDir, "secret-bundle.json")
	if err := os.WriteFile(bundleFile, signedRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	for _, args := range [][]string{
		{"--mode=release", "--json", "--bundle=" + bundleFile, "--trust-pubkey=" + pubHex, "--key-id=" + testSigningKeyID},
		{"--mode=release", "--bundle=" + bundleFile, "--trust-pubkey=" + pubHex, "--key-id=" + testSigningKeyID},
	} {
		var stdout, stderr bytes.Buffer
		code := runCLI(args, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("signed file CLI %v failed (code=%d): stdout=%s stderr=%s", args, code, stdout.String(), stderr.String())
		}
		combined := stdout.String() + stderr.String()
		for _, secret := range []string{tmpDir, bundleFile, "secret-bundle.json", pubHex, privHex, testSigningKeyID} {
			if strings.Contains(combined, secret) {
				t.Fatalf("CLI output leaked forbidden path/secret %q:\n%s", secret, combined)
			}
		}
	}

	// 6. Missing file must not echo the path in output/stderr.
	var missOut, missErr bytes.Buffer
	missingFile := filepath.Join(tmpDir, "nonexistent-secret.json")
	if code := runCLI([]string{"--mode=report", "--bundle=" + missingFile}, &missOut, &missErr); code != 1 {
		t.Fatalf("missing bundle file exit code = %d, want 1", code)
	}
	if strings.Contains(missOut.String()+missErr.String(), tmpDir) || strings.Contains(missOut.String()+missErr.String(), "nonexistent-secret.json") {
		t.Fatalf("missing bundle error leaked path: %s %s", missOut.String(), missErr.String())
	}
}
