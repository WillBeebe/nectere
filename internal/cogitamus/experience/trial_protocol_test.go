package experience

import (
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

func testDurationUpProtocol(t *testing.T, s *Store, protoID string) (ProtocolSpec, *startermemoria.StarterBundle) {
	t.Helper()
	b, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	return testDurationUpProtocolWithBundle(t, s, protoID, b), b
}

func testDurationUpProtocolWithBundle(t *testing.T, s *Store, protoID string, b *startermemoria.StarterBundle) ProtocolSpec {
	t.Helper()
	canon, err := b.CanonicalBundleSHA256()
	if err != nil {
		t.Fatalf("CanonicalBundleSHA256: %v", err)
	}
	localVer, err := s.CurrentVersion()
	if err != nil {
		t.Fatalf("CurrentVersion: %v", err)
	}
	blend := DefaultStarterBlendSpec()
	return ProtocolSpec{
		ProtocolID:           protoID,
		PolicyDigest:         "policy-duration-up-v1",
		BinaryCohort:         "2.6.2+aaa111222333",
		HostCohort:           "antigravity",
		ModelCatalogDigest:   "catalog-v1",
		LocalRoomSHA256:      localVer,
		StarterMode:          "active",
		StarterBundleSHA256:  canon,
		StarterPayloadSHA256: b.BundleSHA256,
		StarterCreatedAtUnix: b.CreatedAtUnix,
		StarterExpiresAtUnix: b.ExpiresAtUnix,
		StarterBlend:         &blend,
		ExperimentSeed:       protoID,
		HorizonSeconds:       3600,
		TargetSampleSize:     10,
		RolloutScope:         "resident_live_roots",
	}
}

func makeSignedStarterBundle(t *testing.T, createdAt, expiresAt time.Time, row6 [3]float64) (*startermemoria.StarterBundle, startermemoria.TrustAnchor) {
	t.Helper()
	emb, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	b := *emb
	b.Source = startermemoria.SourceSignedLocal
	b.BundleVersion = "2026.12.26-test"
	b.CreatedAtUnix = createdAt.UTC().Unix()
	b.ExpiresAtUnix = expiresAt.UTC().Unix()
	b.Duration[6] = row6
	b.BundleSHA256 = ""
	b.Signature = ""
	b.SignerKeyID = ""

	seed := sha256.Sum256([]byte("d1-trial-protocol-test-key"))
	priv := ed25519.NewKeyFromSeed(seed[:])
	pub := priv.Public().(ed25519.PublicKey)
	if err := b.Sign(priv, "d1-test-key"); err != nil {
		t.Fatalf("Sign starter bundle: %v", err)
	}
	trust := startermemoria.TrustAnchor{
		TrustedKeys: map[string]ed25519.PublicKey{"d1-test-key": pub},
	}
	return &b, trust
}

func TestDurationUpProtocol_IsolationAndLegacyParity(t *testing.T) {
	for _, bad := range []string{"", TrialID, "ledger", "../bad", "other-trial", DurationUpTrialPrefix, "memoria-duration-up-a/b"} {
		if err := ValidateDurationUpProtocolID(bad); err == nil {
			t.Fatalf("expected ValidateDurationUpProtocolID(%q) error", bad)
		}
	}
	for _, good := range []string{DurationUpTrialID, DurationUpTrialID + "-r2", "memoria-duration-up-v2"} {
		if err := ValidateDurationUpProtocolID(good); err != nil {
			t.Fatalf("ValidateDurationUpProtocolID(%q) = %v", good, err)
		}
	}

	dir := t.TempDir()
	s := NewStore(dir)
	now := time.Unix(1798000000, 0).UTC()

	// Seed >= 24 real local events so CurrentVersion is non-empty and frozen.
	ev := make([]memoria.Event, 24)
	for i := range ev {
		ev[i] = memoria.Event{A: 0, B: 0, Outcome: 2}
	}
	if err := s.Learn("seed-batch", ev); err != nil {
		t.Fatalf("Learn seed-batch: %v", err)
	}
	frozenVer, err := s.CurrentVersion()
	if err != nil || len(frozenVer) != 64 {
		t.Fatalf("CurrentVersion = (%q, %v)", frozenVer, err)
	}

	// Enroll and record a legacy memoria-start-v1 root independently.
	legArm, err := s.Assign("legacy-root-1", now, 24, true)
	if err != nil || legArm != AssistArm {
		t.Fatalf("legacy Assign = (%q, %v)", legArm, err)
	}
	if err := s.Record("legacy-root-1", "legacy-root-1", Outcome{
		Finished:  now.Add(10 * time.Second),
		Completed: true,
		Tasks:     1,
	}); err != nil {
		t.Fatalf("legacy Record: %v", err)
	}

	// Freeze D1 protocol v1.
	spec, b := testDurationUpProtocol(t, s, DurationUpTrialID)
	opts := StarterOptions{Bundle: b}
	st, model, dp, err := s.EnsureProtocol(spec, opts, now)
	if err != nil || st.Stopped || model == nil || dp.LocalRoomSHA256 != frozenVer {
		t.Fatalf("EnsureProtocol = (%+v, model=%v, dp=%+v, err=%v)", st, model, dp, err)
	}

	// Reject overlapping active revision v2 while v1 is active.
	spec2 := spec
	spec2.ProtocolID = DurationUpTrialID + "-r2"
	if _, _, _, err := s.EnsureProtocol(spec2, opts, now); err == nil {
		t.Fatal("expected overlapping active protocol error")
	}

	// Enroll odd pair across restart; lookup-only ignores unenrolled roots.
	if got, err := s.AssignForProtocol(DurationUpTrialID, "pre-trial", time.Time{}, 0, true, now); err != nil || got != "" {
		t.Fatalf("lookup-only enrolled unknown root: (%q, %v)", got, err)
	}
	arm1, err := s.AssignForProtocol(DurationUpTrialID, "d1-root-1", now, 24, false, now)
	if err != nil || arm1 != ForecastArm {
		t.Fatalf("d1-root-1 = (%q, %v)", arm1, err)
	}

	// Reopen store after restart: root-1 rejoins ForecastArm; root-2 gets complementary AssistArm.
	sRestarted := NewStore(dir)
	if pid, arm, err := sRestarted.LookupRootProtocol("d1-root-1"); err != nil || pid != DurationUpTrialID || arm != ForecastArm {
		t.Fatalf("LookupRootProtocol(d1-root-1) = (%q, %q, %v)", pid, arm, err)
	}
	if pid, arm, err := sRestarted.LookupRootProtocol("legacy-root-1"); err != nil || pid != "" || arm != "" {
		t.Fatalf("LookupRootProtocol leaked legacy root: (%q, %q, %v)", pid, arm, err)
	}
	if rejoin, err := sRestarted.AssignForProtocol(DurationUpTrialID, "d1-root-1", time.Time{}, 0, true, now); err != nil || rejoin != ForecastArm {
		t.Fatalf("rejoin d1-root-1 = (%q, %v)", rejoin, err)
	}
	arm2, err := sRestarted.AssignForProtocol(DurationUpTrialID, "d1-root-2", now.Add(time.Second), 24, false, now)
	if err != nil || arm2 != AssistArm {
		t.Fatalf("d1-root-2 = (%q, %v)", arm2, err)
	}
	if err := sRestarted.RecordForTrial(DurationUpTrialID, "d1-root-1", "d1-root-1", Outcome{
		Finished:  now.Add(20 * time.Second),
		Completed: true,
		Tasks:     1,
	}); err != nil {
		t.Fatalf("RecordForTrial d1-root-1: %v", err)
	}

	// Ordinary Learn advances ledger.CurrentVersion, while frozen protocol stays pinned to frozenVer.
	if err := sRestarted.Learn("newer-batch", ev); err != nil {
		t.Fatalf("Learn newer-batch: %v", err)
	}
	newVer, _ := sRestarted.CurrentVersion()
	if newVer == frozenVer {
		t.Fatal("expected CurrentVersion to advance after Learn")
	}
	specWithNewHead := spec
	specWithNewHead.LocalRoomSHA256 = newVer
	stKeep, frozenM, frozenDP, err := sRestarted.EnsureProtocol(specWithNewHead, opts, now)
	if err != nil || stKeep.Stopped || frozenM == nil || frozenDP.LocalRoomSHA256 != frozenVer {
		t.Fatalf("expected frozen pin preserved across ordinary Learn: st=%+v dp=%+v err=%v", stKeep, frozenDP, err)
	}
	if got := frozenM.Forecast(0, 0).Evidence; got != 24 {
		t.Fatalf("frozen model Evidence = %d, want 24 (unmoved by newer-batch)", got)
	}

	// Verify legacy ledger untouched and omits cost_known, while D1 ledger explicitly includes cost_known:false.
	legRaw, err := os.ReadFile(filepath.Join(dir, TrialID+".json"))
	if err != nil {
		t.Fatalf("missing legacy ledger file: %v", err)
	}
	if strings.Contains(string(legRaw), "cost_known") {
		t.Fatalf("legacy ledger unexpectedly serialized cost_known: %s", legRaw)
	}
	d1Raw, err := os.ReadFile(filepath.Join(dir, DurationUpTrialID+".json"))
	if err != nil {
		t.Fatalf("missing D1 ledger file: %v", err)
	}
	if !strings.Contains(string(d1Raw), `"cost_known":false`) {
		t.Fatalf("D1 ledger missing explicit cost_known:false: %s", d1Raw)
	}

	legRep, err := sRestarted.Report(now.Add(2 * time.Hour))
	if err != nil || legRep.Trial != TrialID || legRep.Overall.Assist.Assigned != 1 || legRep.Overall.Forecast.Assigned != 0 {
		t.Fatalf("legacy Report altered: %+v (%v)", legRep, err)
	}
	d1Rep, err := sRestarted.ReportForTrial(DurationUpTrialID, now.Add(2*time.Hour))
	if err != nil || d1Rep.Trial != DurationUpTrialID || d1Rep.Protocol == nil || d1Rep.Overall.Forecast.Assigned != 1 || d1Rep.Overall.Assist.Assigned != 1 {
		t.Fatalf("D1 Report = %+v (%v)", d1Rep, err)
	}

	// After stopping v1 and starting r2, LookupRootProtocol still finds d1-root-1 under v1,
	// and d1-root-1 cannot be enrolled into r2.
	if err := sRestarted.StopProtocol(DurationUpTrialID, "operator_stop", now); err != nil {
		t.Fatalf("StopProtocol: %v", err)
	}
	st2, _, _, err := sRestarted.EnsureProtocol(spec2, opts, now)
	if err != nil || st2.Stopped {
		t.Fatalf("EnsureProtocol r2 = (%+v, %v)", st2, err)
	}
	if _, err := sRestarted.AssignForProtocol(spec2.ProtocolID, "d1-root-1", now, 24, true, now); err == nil {
		t.Fatal("expected error enrolling v1 root into r2")
	}
	if pid, arm, err := sRestarted.LookupRootProtocol("d1-root-1"); err != nil || pid != DurationUpTrialID || arm != ForecastArm {
		t.Fatalf("LookupRootProtocol after r2 = (%q, %q, %v)", pid, arm, err)
	}
}

func TestDurationUpProtocol_StopOnExpiryDriftAndOutcomeCostFields(t *testing.T) {
	now := time.Unix(1798000000, 0).UTC()
	emb, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatal(err)
	}
	exactExpiry := time.Unix(emb.ExpiresAtUnix, 0).UTC()

	cases := []struct {
		name       string
		mutateSpec func(s *ProtocolSpec, dir string, b *startermemoria.StarterBundle) StarterOptions
		evalAt     time.Time
		wantReason string
	}{
		{
			name: "starter_expired_exact_second",
			mutateSpec: func(_ *ProtocolSpec, _ string, b *startermemoria.StarterBundle) StarterOptions {
				return StarterOptions{Bundle: b}
			},
			evalAt:     exactExpiry,
			wantReason: "starter_expired",
		},
		{
			name: "binary_cohort_changed",
			mutateSpec: func(s *ProtocolSpec, _ string, b *startermemoria.StarterBundle) StarterOptions {
				s.BinaryCohort = "2.6.3+bbb222333444"
				return StarterOptions{Bundle: b}
			},
			evalAt:     now,
			wantReason: "binary_cohort_changed",
		},
		{
			name: "host_cohort_changed",
			mutateSpec: func(s *ProtocolSpec, _ string, b *startermemoria.StarterBundle) StarterOptions {
				s.HostCohort = "codex"
				return StarterOptions{Bundle: b}
			},
			evalAt:     now,
			wantReason: "host_cohort_changed",
		},
		{
			name: "model_catalog_changed",
			mutateSpec: func(s *ProtocolSpec, _ string, b *startermemoria.StarterBundle) StarterOptions {
				s.ModelCatalogDigest = "catalog-v2"
				return StarterOptions{Bundle: b}
			},
			evalAt:     now,
			wantReason: "model_catalog_changed",
		},
		{
			name: "starter_changed",
			mutateSpec: func(s *ProtocolSpec, _ string, _ *startermemoria.StarterBundle) StarterOptions {
				s.StarterMode = "off"
				s.StarterDisabled = true
				s.StarterBundleSHA256 = ""
				s.StarterPayloadSHA256 = ""
				s.StarterCreatedAtUnix = 0
				s.StarterExpiresAtUnix = 0
				s.StarterBlend = nil
				return StarterOptions{DisableStarter: true}
			},
			evalAt:     now,
			wantReason: "starter_changed",
		},
		{
			name: "starter_mode_changed",
			mutateSpec: func(s *ProtocolSpec, _ string, b *startermemoria.StarterBundle) StarterOptions {
				s.StarterMode = "shadow"
				return StarterOptions{Bundle: b}
			},
			evalAt:     now,
			wantReason: "starter_mode_changed",
		},
		{
			name: "starter_blend_prior_weight_changed",
			mutateSpec: func(s *ProtocolSpec, _ string, b *startermemoria.StarterBundle) StarterOptions {
				bl := *s.StarterBlend
				bl.PriorWeight = 20
				s.StarterBlend = &bl
				return StarterOptions{Bundle: b, Blend: bl.ToBlendConfig(startermemoria.TrustAnchor{})}
			},
			evalAt:     now,
			wantReason: "starter_blend_changed",
		},
		{
			name: "starter_blend_shift_thresholds_changed",
			mutateSpec: func(s *ProtocolSpec, _ string, b *startermemoria.StarterBundle) StarterOptions {
				bl := *s.StarterBlend
				bl.ShiftTVThreshold = 0.40
				bl.ShiftKLThreshold = 0.30
				bl.ShiftDecayRate = 2.0
				bl.DisableShiftDecay = true
				s.StarterBlend = &bl
				return StarterOptions{Bundle: b, Blend: bl.ToBlendConfig(startermemoria.TrustAnchor{}), DisableShiftDecay: true}
			},
			evalAt:     now,
			wantReason: "starter_blend_changed",
		},
		{
			name: "starter_blend_live_opts_only_changed",
			mutateSpec: func(_ *ProtocolSpec, _ string, b *startermemoria.StarterBundle) StarterOptions {
				return StarterOptions{Bundle: b, Blend: startermemoria.BlendConfig{PriorWeight: 6}}
			},
			evalAt:     now,
			wantReason: "starter_blend_changed",
		},
		{
			name: "frozen_model_unavailable",
			mutateSpec: func(_ *ProtocolSpec, dir string, _ *startermemoria.StarterBundle) StarterOptions {
				_ = os.RemoveAll(filepath.Join(dir, Room))
				return StarterOptions{DisableStarter: false}
			},
			evalAt:     now,
			wantReason: "frozen_model_unavailable",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			s := NewStore(dir)
			ev := make([]memoria.Event, 24)
			if err := s.Learn("seed", ev); err != nil {
				t.Fatal(err)
			}
			spec, b := testDurationUpProtocol(t, s, DurationUpTrialID)
			opts := StarterOptions{Bundle: b}
			if _, _, _, err := s.EnsureProtocol(spec, opts, now); err != nil {
				t.Fatal(err)
			}
			if _, err := s.AssignForProtocol(DurationUpTrialID, "enrolled-root", now, 24, false, now); err != nil {
				t.Fatal(err)
			}

			// 1 second before exact expiry remains active/fresh.
			if tc.name == "starter_expired_exact_second" {
				stPre, _, _, err := s.EnsureProtocol(spec, opts, exactExpiry.Add(-time.Second))
				if err != nil || stPre.Stopped {
					t.Fatalf("expected fresh 1s before expiry, got st=%+v err=%v", stPre, err)
				}
			}

			// Trigger drift / expiry / unavailability.
			mutated := spec
			if spec.StarterBlend != nil {
				bcp := *spec.StarterBlend
				mutated.StarterBlend = &bcp
			}
			opts2 := tc.mutateSpec(&mutated, dir, b)
			st, _, _, err := s.EnsureProtocol(mutated, opts2, tc.evalAt)
			if err != nil {
				t.Fatalf("EnsureProtocol stop err = %v", err)
			}
			if !st.Stopped || st.StopReason != tc.wantReason {
				t.Fatalf("Stopped=%v StopReason=%q, want (true, %q)", st.Stopped, st.StopReason, tc.wantReason)
			}

			// Enrollment stops for new roots, while assigned root remains preserved for lookup & recording.
			if got, err := s.AssignForProtocol(DurationUpTrialID, "late-root", tc.evalAt, 24, true, tc.evalAt); err != nil || got != "" {
				t.Fatalf("expected stopped protocol to reject late-root, got (%q, %v)", got, err)
			}
			if got, err := s.AssignForProtocol(DurationUpTrialID, "enrolled-root", time.Time{}, 0, false, tc.evalAt); err != nil || got != ForecastArm {
				t.Fatalf("expected enrolled-root preserved as %q, got (%q, %v)", ForecastArm, got, err)
			}
			if err := s.RecordForTrial(DurationUpTrialID, "enrolled-root", "enrolled-root", Outcome{
				Finished:   now.Add(10 * time.Second),
				Completed:  true,
				Tasks:      1,
				Accepted:   1,
				Evaluated:  1,
				WouldRaise: 1,
				CostKnown:  true,
				CostUnit:   "usd",
				CostValue:  0.42,
			}); err != nil {
				t.Fatalf("RecordForTrial failed on preserved root: %v", err)
			}
			// Duplicate record is idempotent; invalid cost is sanitized to cost_known=false.
			if err := s.RecordForTrial(DurationUpTrialID, "enrolled-root", "child-1", Outcome{
				Finished:  now.Add(5 * time.Second),
				Completed: true,
				Tasks:     1,
				CostKnown: true,
				CostUnit:  "",
				CostValue: 99,
			}); err != nil {
				t.Fatal(err)
			}
			rep, err := s.ReportForTrial(DurationUpTrialID, now.Add(2*time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			fc := rep.Overall.Forecast
			if fc.Assigned != 1 || fc.WouldRaise != 1 || fc.CostKnownRoots != 1 || fc.CostUnit != "usd" || fc.CostValueTotal != 0.42 {
				t.Fatalf("unexpected preserved Forecast totals: %+v", fc)
			}
			if rep.Protocol == nil || !rep.Protocol.Stopped || rep.Protocol.StopReason != tc.wantReason {
				t.Fatalf("Report missing stopped protocol state: %+v", rep.Protocol)
			}

			// New protocol revision must start cleanly (not Stopped) after previous stops.
			specR2 := spec
			specR2.ProtocolID = DurationUpTrialID + "-r2"
			specR2.HostCohort = "antigravity"
			if tc.name == "frozen_model_unavailable" {
				specR2.LocalRoomSHA256 = ""
			}
			st2, _, _, err := s.EnsureProtocol(specR2, StarterOptions{Bundle: b}, now)
			if err != nil {
				t.Fatalf("unexpected err starting v2 after stopped v1: %v", err)
			}
			if st2.Stopped {
				t.Fatalf("expected new revision v2 to be active, got stopped (%s)", st2.StopReason)
			}
		})
	}
}

func TestDurationUpProtocol_FreshnessStalenessAndPreFreezeValidation(t *testing.T) {
	created := time.Unix(1798000000, 0).UTC()
	// Long-lived bundle (365d expiry) goes stale after DefaultMaxAge (90d) even while not expired.
	longBundle, trust := makeSignedStarterBundle(t, created, created.Add(365*24*time.Hour), [3]float64{0.05, 0.15, 0.80})
	opts := StarterOptions{Bundle: longBundle, Blend: startermemoria.BlendConfig{Trust: trust}}

	t.Run("reject_stale_and_exact_expiry_before_freeze", func(t *testing.T) {
		dir := t.TempDir()
		s := NewStore(dir)
		spec := testDurationUpProtocolWithBundle(t, s, DurationUpTrialID, longBundle)

		// Past 90-day max age (not expired yet).
		staleAt := created.Add(startermemoria.DefaultMaxAge + time.Second)
		if _, _, _, err := s.EnsureProtocol(spec, opts, staleAt); err == nil {
			t.Fatal("expected pre-freeze rejection for stale >90d bundle")
		}
		// Before created_at.
		if _, _, _, err := s.EnsureProtocol(spec, opts, created.Add(-time.Second)); err == nil {
			t.Fatal("expected pre-freeze rejection for bundle not yet created")
		}
		// Exact Unix epoch 0 must not fall back to wall-clock time.
		if _, _, _, err := s.EnsureProtocol(spec, opts, time.Unix(0, 0).UTC()); err == nil {
			t.Fatal("expected pre-freeze rejection for epoch-zero timestamp")
		}
		// Exact expiry second on embedded bundle.
		embSpec, emb := testDurationUpProtocol(t, s, DurationUpTrialID)
		if _, _, _, err := s.EnsureProtocol(embSpec, StarterOptions{Bundle: emb}, time.Unix(emb.ExpiresAtUnix, 0).UTC()); err == nil {
			t.Fatal("expected pre-freeze rejection at exact expiry second")
		}
		if _, err := os.Stat(filepath.Join(dir, DurationUpTrialID+protocolFileSuffix)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected no protocol file persisted after failed freeze checks, err=%v", err)
		}
	})

	t.Run("stop_on_90d_staleness_after_freeze_and_assign_guard", func(t *testing.T) {
		dir := t.TempDir()
		s := NewStore(dir)
		spec := testDurationUpProtocolWithBundle(t, s, DurationUpTrialID, longBundle)

		// Freeze at exact 90-day boundary succeeds (IsFresh allows now - created <= 90d).
		atLimit := created.Add(startermemoria.DefaultMaxAge)
		st, _, _, err := s.EnsureProtocol(spec, opts, atLimit)
		if err != nil || st.Stopped {
			t.Fatalf("expected fresh at exact 90d limit, got st=%+v err=%v", st, err)
		}
		// 1 second past 90d stops enrollment as starter_stale even though expires_at is 275d away.
		st2, _, _, err := s.EnsureProtocol(spec, opts, atLimit.Add(time.Second))
		if err != nil || !st2.Stopped || st2.StopReason != "starter_stale" {
			t.Fatalf("expected starter_stale at 90d+1s, got st=%+v err=%v", st2, err)
		}

		// Direct AssignForProtocol also stops when called past 90d without re-calling EnsureProtocol.
		dir2 := t.TempDir()
		s2 := NewStore(dir2)
		spec2 := testDurationUpProtocolWithBundle(t, s2, DurationUpTrialID, longBundle)
		if _, _, _, err := s2.EnsureProtocol(spec2, opts, created.Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
		arm, err := s2.AssignForProtocol(DurationUpTrialID, "r-stale", atLimit.Add(time.Second), 0, true, atLimit.Add(time.Second))
		if err != nil || arm != "" {
			t.Fatalf("expected AssignForProtocol to stop on stale bundle, got (%q, %v)", arm, err)
		}
		persisted, err := s2.ReadProtocol(DurationUpTrialID)
		if err != nil || !persisted.Stopped || persisted.StopReason != "starter_stale" {
			t.Fatalf("expected persisted starter_stale stop, got (%+v, %v)", persisted, err)
		}
	})

	t.Run("reject_unknown_binary_and_empty_catalog", func(t *testing.T) {
		dir := t.TempDir()
		s := NewStore(dir)
		spec, b := testDurationUpProtocol(t, s, DurationUpTrialID)
		baseOpts := StarterOptions{Bundle: b}
		for _, badBin := range []string{"", "unknown", "dev", "DEVEL", "(devel)", "none"} {
			bad := spec
			bad.BinaryCohort = badBin
			if _, _, _, err := s.EnsureProtocol(bad, baseOpts, created); err == nil {
				t.Fatalf("expected rejection for binary cohort %q", badBin)
			}
		}
		for _, badCat := range []string{"", emptyCatalogSHA256} {
			bad := spec
			bad.ModelCatalogDigest = badCat
			if _, _, _, err := s.EnsureProtocol(bad, baseOpts, created); err == nil {
				t.Fatalf("expected rejection for catalog digest %q", badCat)
			}
		}
		badMode := spec
		badMode.StarterMode = "off"
		badMode.StarterDisabled = false
		if _, _, _, err := s.EnsureProtocol(badMode, baseOpts, created); err == nil {
			t.Fatal("expected rejection for mismatched starter_mode/starter_disabled")
		}
	})

	t.Run("load_frozen_protocol_ignores_live_blend_overrides", func(t *testing.T) {
		dir := t.TempDir()
		s := NewStore(dir)
		ev := make([]memoria.Event, 0, 24)
		for range 2 {
			ev = append(ev, memoria.Event{A: 2, B: 0, Outcome: 0})
		}
		for range 7 {
			ev = append(ev, memoria.Event{A: 2, B: 0, Outcome: 1})
		}
		for range 15 {
			ev = append(ev, memoria.Event{A: 2, B: 0, Outcome: 2})
		}
		if err := s.Learn("seed", ev); err != nil {
			t.Fatal(err)
		}
		frozenBlend := NormalizeStarterBlend(startermemoria.BlendConfig{
			PriorWeight:      24,
			ShiftTVThreshold: 0.30,
			ShiftKLThreshold: 0.20,
			ShiftDecayRate:   3.0,
		}, false)
		spec := testDurationUpProtocolWithBundle(t, s, DurationUpTrialID, longBundle)
		spec.StarterBlend = &frozenBlend
		freezeOpts := StarterOptions{
			Bundle: longBundle,
			Blend:  frozenBlend.ToBlendConfig(trust),
		}
		_, frozenAtStart, _, err := s.EnsureProtocol(spec, freezeOpts, created.Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		wantSF := frozenAtStart.ForecastWithStarterAt(2, 0, created.Add(time.Hour))

		// Pass drastically different live blend settings to LoadFrozenProtocol;
		// only Trust is honored, while all blend parameters stay frozen.
		driftedOpts := StarterOptions{
			Bundle: longBundle,
			Blend: startermemoria.BlendConfig{
				Trust:            trust,
				PriorWeight:      1,
				ShiftTVThreshold: 0.01,
				ShiftKLThreshold: 0.01,
				ShiftDecayRate:   9.0,
			},
			DisableShiftDecay: true,
		}
		stLoaded, reloaded, _, err := s.LoadFrozenProtocol(DurationUpTrialID, driftedOpts, created.Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		if stLoaded.Protocol.StarterBlend == nil || *stLoaded.Protocol.StarterBlend != frozenBlend {
			t.Fatalf("loaded StarterBlend drifted: %+v != %+v", stLoaded.Protocol.StarterBlend, frozenBlend)
		}
		gotSF := reloaded.ForecastWithStarterAt(2, 0, created.Add(time.Hour))
		if math.Abs(gotSF.Probabilities[2]-wantSF.Probabilities[2]) > 1e-12 || gotSF.RequestedPriorWeight != 24 || !gotSF.ShiftDecayEnabled {
			t.Fatalf("LoadFrozenProtocol did not enforce frozen blend: got p2=%v w=%v decay=%v, want p2=%v w=24 decay=true",
				gotSF.Probabilities[2], gotSF.RequestedPriorWeight, gotSF.ShiftDecayEnabled, wantSF.Probabilities[2])
		}
	})
}

func TestDurationUpProtocol_HonorsHorizonSecondsAndLegacyOneHour(t *testing.T) {
	dir := t.TempDir()
	s := NewStore(dir)
	t0 := time.Unix(1798000000, 0).UTC()

	spec, b := testDurationUpProtocol(t, s, DurationUpTrialID)
	spec.HorizonSeconds = 7200
	if _, _, _, err := s.EnsureProtocol(spec, StarterOptions{Bundle: b}, t0); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AssignForProtocol(DurationUpTrialID, "r1", t0, 0, false, t0); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AssignForProtocol(DurationUpTrialID, "r2", t0, 0, false, t0); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordForTrial(DurationUpTrialID, "r1", "r1", Outcome{Finished: t0.Add(4000 * time.Second), Completed: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordForTrial(DurationUpTrialID, "r2", "r2", Outcome{Finished: t0.Add(8000 * time.Second), Completed: true}); err != nil {
		t.Fatal(err)
	}

	// At 3600s and 7199s, pair is not yet matured under a 7200s horizon.
	for _, dt := range []time.Duration{3600 * time.Second, 7199 * time.Second} {
		rep, err := s.ReportForTrial(DurationUpTrialID, t0.Add(dt))
		if err != nil {
			t.Fatal(err)
		}
		if rep.HorizonSeconds != 7200 || rep.Overall.CappedSeconds != nil {
			t.Fatalf("at +%s: horizon=%d capped=%+v, want 7200 and nil", dt, rep.HorizonSeconds, rep.Overall.CappedSeconds)
		}
		if rep.Overall.Forecast.OnTime != 1 || rep.Overall.Assist.OnTime != 0 {
			t.Fatalf("at +%s: OnTime forecast=%d assist=%d, want 1/0 (4000<=7200, 8000>7200)", dt, rep.Overall.Forecast.OnTime, rep.Overall.Assist.OnTime)
		}
	}

	// At 7200s, pair matures and caps at 7200s (not 3600s) for both Overall and Blocks.
	rep, err := s.ReportForTrial(DurationUpTrialID, t0.Add(7200*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	for label, p := range map[string]Period{"overall": rep.Overall, "block0": rep.Blocks[0]} {
		if p.CappedSeconds == nil || p.CappedSeconds.Pairs != 1 || p.CappedSeconds.ForecastMean != 4000 || p.CappedSeconds.AssistMean != 7200 {
			t.Fatalf("%s: CappedSeconds=%+v, want pairs=1 forecast=4000 assist=7200", label, p.CappedSeconds)
		}
	}

	// Legacy TrialID still honors 3600s.
	if _, err := s.Assign("l1", t0, 0, false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Assign("l2", t0, 0, false); err != nil {
		t.Fatal(err)
	}
	if err := s.Record("l1", "l1", Outcome{Finished: t0.Add(4000 * time.Second), Completed: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.Record("l2", "l2", Outcome{Finished: t0.Add(8000 * time.Second), Completed: true}); err != nil {
		t.Fatal(err)
	}
	legRep, err := s.Report(t0.Add(3600 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if legRep.HorizonSeconds != 3600 || legRep.Overall.CappedSeconds == nil ||
		legRep.Overall.CappedSeconds.ForecastMean != 3600 || legRep.Overall.CappedSeconds.AssistMean != 3600 ||
		legRep.Overall.Forecast.OnTime != 0 || legRep.Overall.Assist.OnTime != 0 {
		t.Fatalf("legacy Report did not keep 3600s horizon: %+v (capped=%+v)", legRep, legRep.Overall.CappedSeconds)
	}
}
