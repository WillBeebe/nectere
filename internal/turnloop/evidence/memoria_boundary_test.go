package evidence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func approvedPolicy(room string) MemoriaPolicy {
	return MemoriaPolicy{
		ApprovedRooms: map[string]RoomPermission{
			room: {
				AllowExport:    true,
				AllowedSchemas: []string{MemoriaExportSchema},
			},
		},
	}
}

func sampleVerifiedOutcome(id, decisionID string, at time.Time) contract.Outcome {
	return contract.Outcome{
		SchemaVersion: contract.SchemaVersion,
		OutcomeID:     id,
		DecisionID:    decisionID,
		ActionIDs:     []string{"act-1"},
		SwarmID:       "swm-20261220-private",
		PolicyVersion: "deterministic-v1",
		WorkloadClass: contract.WorkClassTest,
		ProfileID:     "test-medium",
		Status:        contract.OutcomeVerifiedProgress,
		VerifiedProgress: contract.ProgressDelta{
			AcceptedOutputs:     1,
			VerifiedCheckpoints: 2,
		},
		ObservedUsage: &contract.ObservedResourceUsage{
			Known:         true,
			PeakCPUMilli:  2000,
			PeakMemoryMiB: 2048,
			CPUDuration:   30 * time.Second,
			WallDuration:  15 * time.Second,
		},
		ForecastRef:          "forecast-private-ref-1",
		UnchosenAlternatives: []string{"alt-scale-to-60"},
		EvidenceRefs:         []contract.EvidenceRef{{Kind: "artifact", RefID: "art-1", Digest: strings.Repeat("b", 64)}},
		RecordedAt:           at,
	}
}

func TestMemoriaPinFailClosedAbstentionAndPinnedReadOnly(t *testing.T) {
	now := time.Date(2026, 12, 20, 5, 0, 0, 0, time.UTC)

	// Verify Fari CallerMemoria authority: advise allowed, admission/grant/start denied.
	if err := contract.CheckCallerAuthority(contract.CallerMemoria, contract.OpAdvise); err != nil {
		t.Fatalf("CallerMemoria OpAdvise denied: %v", err)
	}
	for _, op := range []contract.AuthorityOperation{contract.OpAdmit, contract.OpCommitGrant, contract.OpConsumeStart, contract.OpSubmit} {
		if err := contract.CheckCallerAuthority(contract.CallerMemoria, op); err == nil {
			t.Fatalf("CallerMemoria should be denied %s", op)
		}
	}

	validSnap := MemoriaOutcomeSnapshot{
		Schema:            MemoriaExportSchema,
		Room:              "turnloop-outcomes",
		GeneratedAtUTC:    now.Add(-5 * time.Minute),
		ContainsForecasts: false,
		ContainsHeldOut:   false,
		Records: []MemoriaAggregateRecord{{
			WorkloadClass:         contract.WorkClassTest,
			PolicyVersion:         "deterministic-v1",
			ProfileID:             "test-medium",
			ObservedCount:         3,
			VerifiedProgressCount: 3,
			AcceptedOutputsTotal:  3,
		}},
	}
	canonicalBytes, err := json.Marshal(validSnap)
	if err != nil {
		t.Fatalf("marshal validSnap: %v", err)
	}
	sum := sha256.Sum256(canonicalBytes)
	validHex := hex.EncodeToString(sum[:])

	// Build an in-memory FS where <room>/current is DELIBERATELY CORRUPT/DIFFERENT
	// to prove OpenPinnedOutcomeSnapshot NEVER follows <room>/current.
	memFS := fstest.MapFS{
		"turnloop-outcomes/" + validHex + ".json": {Data: canonicalBytes},
		"turnloop-outcomes/current":               {Data: []byte("corrupt-pointer-never-read\n")},
	}

	validPin := &contract.MemoriaPin{
		Room:          "turnloop-outcomes",
		VersionSHA256: validHex,
		ObservedAt:    now.Add(-2 * time.Minute),
		MaxAge:        10 * time.Minute,
		Trusted:       true,
	}

	gotSnap, res := OpenPinnedOutcomeSnapshot(memFS, validPin, now)
	if res.Abstained || !res.Usable || res.Reason != contract.ReasonOK {
		t.Fatalf("expected valid pinned read to succeed, got %+v", res)
	}
	if len(gotSnap.Records) != 1 || gotSnap.Records[0].VerifiedProgressCount != 3 {
		t.Fatalf("unexpected snapshot: %+v", gotSnap)
	}

	// Exhaustive fail-closed abstention cases.
	abstainCases := []struct {
		name       string
		fs         fstest.MapFS
		pin        *contract.MemoriaPin
		wantReason contract.ReasonCode
		wantTamper bool
	}{
		{
			name:       "nil_pin",
			fs:         memFS,
			pin:        nil,
			wantReason: contract.ReasonMissingEvidence,
		},
		{
			name:       "untrusted_pin",
			fs:         memFS,
			pin:        &contract.MemoriaPin{Room: "turnloop-outcomes", VersionSHA256: validHex, ObservedAt: now.Add(-time.Minute), MaxAge: time.Hour, Trusted: false},
			wantReason: contract.ReasonMissingEvidence,
		},
		{
			name:       "stale_pin",
			fs:         memFS,
			pin:        &contract.MemoriaPin{Room: "turnloop-outcomes", VersionSHA256: validHex, ObservedAt: now.Add(-20 * time.Minute), MaxAge: 10 * time.Minute, Trusted: true},
			wantReason: contract.ReasonStaleAuthority,
		},
		{
			name:       "future_pin",
			fs:         memFS,
			pin:        &contract.MemoriaPin{Room: "turnloop-outcomes", VersionSHA256: validHex, ObservedAt: now.Add(time.Minute), MaxAge: 10 * time.Minute, Trusted: true},
			wantReason: contract.ReasonStaleAuthority,
		},
		{
			name:       "tied_pin",
			fs:         memFS,
			pin:        &contract.MemoriaPin{Room: "turnloop-outcomes", VersionSHA256: validHex, ObservedAt: now.Add(-time.Minute), MaxAge: 10 * time.Minute, Trusted: true, Tied: true},
			wantReason: contract.ReasonNoChange,
		},
		{
			name:       "path_traversal_room",
			fs:         memFS,
			pin:        &contract.MemoriaPin{Room: "../etc", VersionSHA256: validHex, ObservedAt: now.Add(-time.Minute), MaxAge: 10 * time.Minute, Trusted: true},
			wantReason: contract.ReasonMissingEvidence,
		},
		{
			name:       "missing_file",
			fs:         fstest.MapFS{},
			pin:        validPin,
			wantReason: contract.ReasonMissingEvidence,
		},
		{
			name: "tampered_bytes",
			fs: fstest.MapFS{
				"turnloop-outcomes/" + validHex + ".json": {Data: append(append([]byte(nil), canonicalBytes...), ' ')},
			},
			pin:        validPin,
			wantReason: contract.ReasonMissingEvidence,
			wantTamper: true,
		},
		{
			name: "non_canonical_pretty_json_matching_sha",
			fs: func() fstest.MapFS {
				pretty, _ := json.MarshalIndent(validSnap, "", "  ")
				s := sha256.Sum256(pretty)
				h := hex.EncodeToString(s[:])
				return fstest.MapFS{"turnloop-outcomes/" + h + ".json": {Data: pretty}}
			}(),
			pin: func() *contract.MemoriaPin {
				pretty, _ := json.MarshalIndent(validSnap, "", "  ")
				s := sha256.Sum256(pretty)
				return &contract.MemoriaPin{Room: "turnloop-outcomes", VersionSHA256: hex.EncodeToString(s[:]), ObservedAt: now.Add(-time.Minute), MaxAge: time.Hour, Trusted: true}
			}(),
			wantReason: contract.ReasonMissingEvidence,
			wantTamper: true,
		},
		{
			name: "contains_forecasts_flag_rejected",
			fs: func() fstest.MapFS {
				bad := validSnap
				bad.ContainsForecasts = true
				raw, _ := json.Marshal(bad)
				s := sha256.Sum256(raw)
				return fstest.MapFS{"turnloop-outcomes/" + hex.EncodeToString(s[:]) + ".json": {Data: raw}}
			}(),
			pin: func() *contract.MemoriaPin {
				bad := validSnap
				bad.ContainsForecasts = true
				raw, _ := json.Marshal(bad)
				s := sha256.Sum256(raw)
				return &contract.MemoriaPin{Room: "turnloop-outcomes", VersionSHA256: hex.EncodeToString(s[:]), ObservedAt: now.Add(-time.Minute), MaxAge: time.Hour, Trusted: true}
			}(),
			wantReason: contract.ReasonMissingEvidence,
			wantTamper: true,
		},
	}

	for _, tc := range abstainCases {
		t.Run(tc.name, func(t *testing.T) {
			_, got := OpenPinnedOutcomeSnapshot(tc.fs, tc.pin, now)
			if !got.Abstained || got.Usable || got.Reason != tc.wantReason {
				t.Fatalf("case %s: got %+v, want Abstained=true Reason=%s", tc.name, got, tc.wantReason)
			}
			if tc.wantTamper && !got.Tampered {
				t.Fatalf("case %s: expected Tampered=true, got %+v", tc.name, got)
			}
		})
	}
}

func TestNoPredictedOutcomesOrHeldOutAsObservations(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 5, 10, 0, 0, time.UTC)
	room := "turnloop-outcomes"
	store := NewStore(Config{MemoriaPolicy: approvedPolicy(room)})

	// 1. Predicted / forecast outcomes MUST be rejected from observed streams.
	forecastCases := []struct {
		name string
		cand ExportCandidate
	}{
		{
			name: "is_forecast_flag",
			cand: ExportCandidate{Outcome: sampleVerifiedOutcome("o-f1", "dec-1", now), IsForecast: true},
		},
		{
			name: "source_predicted_flag",
			cand: ExportCandidate{Outcome: sampleVerifiedOutcome("o-f2", "dec-1", now), SourcePredicted: true},
		},
		{
			name: "predicted_label",
			cand: ExportCandidate{Outcome: sampleVerifiedOutcome("o-f3", "dec-1", now), PredictedLabel: "predicted_fast"},
		},
		{
			name: "forecast_evidence_ref_kind",
			cand: ExportCandidate{Outcome: func() contract.Outcome {
				o := sampleVerifiedOutcome("o-f4", "dec-1", now)
				o.EvidenceRefs = []contract.EvidenceRef{{Kind: "forecast", RefID: "sim-1"}}
				return o
			}()},
		},
	}
	for _, tc := range forecastCases {
		if err := store.RecordOutcomeCandidate(ctx, tc.cand); !errors.Is(err, ErrForecastAsObservation) {
			t.Fatalf("case %s: expected ErrForecastAsObservation, got %v", tc.name, err)
		}
	}
	// Also test direct EvidenceSink.RecordOutcome rejecting forecast evidence ref.
	forecastDirect := sampleVerifiedOutcome("o-f5", "dec-1", now)
	forecastDirect.EvidenceRefs = []contract.EvidenceRef{{Kind: "predicted_outcome", RefID: "pred-1"}}
	if err := store.RecordOutcome(ctx, forecastDirect); !errors.Is(err, ErrForecastAsObservation) {
		t.Fatalf("direct RecordOutcome forecast expected ErrForecastAsObservation, got %v", err)
	}

	// Messages/heartbeats/retries alone NEVER constitute verified progress.
	chatterOnly := sampleVerifiedOutcome("o-chatter", "dec-1", now)
	chatterOnly.VerifiedProgress = contract.ProgressDelta{Messages: 42, Heartbeats: 10, Retries: 5}
	if err := store.RecordOutcome(ctx, chatterOnly); !errors.Is(err, contract.ErrInvalidDecision) {
		t.Fatalf("chatter-only verified_progress should fail with ErrInvalidDecision, got %v", err)
	}

	// Verify zero observed outcomes leaked in from rejected forecasts.
	ms := store.MetricsSnapshot()
	if ms.VerifiedCompletions != 0 || ms.ForecastsRejected != 5 {
		t.Fatalf("after forecast rejections: completions=%d rejected=%d, want 0/5", ms.VerifiedCompletions, ms.ForecastsRejected)
	}

	// 2. Held-out observed trace updates private metrics but NEVER enters Memoria export.
	heldOut := ExportCandidate{
		Outcome:   sampleVerifiedOutcome("o-heldout", "dec-1", now),
		IsHeldOut: true,
	}
	if err := ValidateExportCandidate(heldOut); !errors.Is(err, ErrHeldOutExcluded) {
		t.Fatalf("ValidateExportCandidate(heldOut) expected ErrHeldOutExcluded, got %v", err)
	}
	if err := store.RecordOutcomeCandidate(ctx, heldOut); err != nil {
		t.Fatalf("RecordOutcomeCandidate(heldOut): %v", err)
	}
	// 3. Real observed non-held-out outcome (even carrying private ForecastRef/UnchosenAlternatives)
	// enters observed metrics AND Memoria export with forecasts/alternatives/IDs stripped.
	observed := sampleVerifiedOutcome("o-real-1", "dec-1", now)
	if err := store.RecordOutcome(ctx, observed); err != nil {
		t.Fatalf("RecordOutcome(real): %v", err)
	}

	ms = store.MetricsSnapshot()
	if ms.VerifiedCompletions != 2 || ms.HeldOutExcluded != 1 {
		t.Fatalf("private metrics completions=%d heldOut=%d, want 2/1", ms.VerifiedCompletions, ms.HeldOutExcluded)
	}
	memStatus := store.MemoriaStatus()
	if memStatus.BufferedVerified != 1 || memStatus.HeldOutExcluded != 1 || memStatus.ForecastsRejected != 5 {
		t.Fatalf("memoria status = %+v, want buffered=1 heldOut=1 rejected=5", memStatus)
	}

	// Export to temp dir and verify raw JSON contains ONLY the 1 non-held-out aggregate,
	// with zero forecast_ref, unchosen_alternatives, or raw swarm IDs.
	dir := t.TempDir()
	exp, err := store.ExportVerifiedOutcomes(ctx, dir, room, "", now, nil)
	if err != nil || !exp.Published || exp.RecordCount != 1 {
		t.Fatalf("ExportVerifiedOutcomes = %+v err=%v", exp, err)
	}
	rawBytes, err := os.ReadFile(filepath.Join(dir, room, exp.VersionSHA256+".json"))
	if err != nil {
		t.Fatalf("ReadFile published snapshot: %v", err)
	}
	rawText := string(rawBytes)
	for _, forbidden := range []string{"forecast-private-ref", "alt-scale-to-60", "swm-20261220-private", "o-heldout", "o-real-1"} {
		if strings.Contains(rawText, forbidden) {
			t.Fatalf("published Memoria snapshot leaked %q:\n%s", forbidden, rawText)
		}
	}
	snap, check := OpenPinnedOutcomeSnapshot(os.DirFS(dir), &contract.MemoriaPin{
		Room:          room,
		VersionSHA256: exp.VersionSHA256,
		ObservedAt:    now,
		MaxAge:        time.Hour,
		Trusted:       true,
	}, now)
	if check.Abstained || len(snap.Records) != 1 || snap.Records[0].ObservedCount != 1 {
		t.Fatalf("reopened snapshot = %+v check=%+v, want exactly 1 non-held-out observation", snap, check)
	}
}

func TestMemoriaRoomPermissionGatingKeepsPrivateMetricsIntact(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 5, 15, 0, 0, time.UTC)
	dir := t.TempDir()

	store := NewStore(Config{
		MemoriaPolicy: MemoriaPolicy{
			ApprovedRooms: map[string]RoomPermission{
				"disabled-room": {AllowExport: false, AllowedSchemas: []string{MemoriaExportSchema}},
				"wrong-schema":  {AllowExport: true, AllowedSchemas: []string{"other/v0"}},
			},
		},
	})
	if err := store.RecordOutcome(ctx, sampleVerifiedOutcome("o-1", "dec-1", now)); err != nil {
		t.Fatalf("RecordOutcome: %v", err)
	}

	// Unapproved room (including path-like name to test skip reason redaction).
	res, err := store.ExportVerifiedOutcomes(ctx, dir, "/etc/evil", "", now, nil)
	if !errors.Is(err, ErrRoomNotApproved) || !res.Skipped || res.Published {
		t.Fatalf("unapproved room got res=%+v err=%v", res, err)
	}
	// Disabled export.
	if _, err := store.ExportVerifiedOutcomes(ctx, dir, "disabled-room", "", now, nil); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("disabled room expected ErrPermissionDenied, got %v", err)
	}
	// Disallowed schema.
	if _, err := store.ExportVerifiedOutcomes(ctx, dir, "wrong-schema", "", now, nil); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("wrong schema expected ErrPermissionDenied, got %v", err)
	}

	// Private operational metrics must remain completely intact and public views audit clean.
	if store.MetricsSnapshot().VerifiedCompletions != 1 {
		t.Fatalf("private operational metrics were disturbed: %+v", store.MetricsSnapshot())
	}
	if err := store.AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews failed after rejected room export: %v", err)
	}
}

func TestMemoriaPublishVisibilityBoundaryAndCrashRecovery(t *testing.T) {
	// Visibility invariant:
	//   os.Rename(.current.tmp, <room>/current) is the single point where a
	//   new Memoria version becomes visible. Test interruption on EACH side of
	//   that point and prove RecoverPublishLock leaves one consistent result.
	dir := t.TempDir()
	room := "turnloop-outcomes"
	policy := approvedPolicy(room)
	now := time.Date(2026, 12, 20, 5, 20, 0, 0, time.UTC)

	makeRec := func(n uint64) []MemoriaAggregateRecord {
		return []MemoriaAggregateRecord{{
			WorkloadClass:         contract.WorkClassBuild,
			PolicyVersion:         "deterministic-v1",
			ObservedCount:         n,
			VerifiedProgressCount: n,
			AcceptedOutputsTotal:  n,
		}}
	}

	// Establish baseline V1 cleanly.
	v1Res, err := PublishVerifiedSnapshot(dir, room, "", makeRec(1), now, policy, nil)
	if err != nil || !v1Res.Published {
		t.Fatalf("baseline V1 publish failed: res=%+v err=%v", v1Res, err)
	}
	v1 := v1Res.VersionSHA256

	simulatedCrash := errors.New("simulated process crash")

	// Side 1a: Interruption BEFORE immutable version file rename (pre-visibility).
	_, err = PublishVerifiedSnapshot(dir, room, v1, makeRec(2), now.Add(time.Minute), policy, &PublishHook{
		BeforeVersionRename: func(string) error { return simulatedCrash },
	})
	if !errors.Is(err, simulatedCrash) {
		t.Fatalf("expected simulatedCrash before version rename, got %v", err)
	}
	recovered, err := RecoverPublishLock(dir, room)
	if err != nil || recovered != v1 {
		t.Fatalf("recovery after pre-version crash = %q err=%v, want %q", recovered, err, v1)
	}
	// Retry after recovery succeeds cleanly with exact expectedPrev=v1 -> V2.
	v2Res, err := PublishVerifiedSnapshot(dir, room, recovered, makeRec(2), now.Add(time.Minute), policy, nil)
	if err != nil || !v2Res.Published || v2Res.PrevVersion != v1 {
		t.Fatalf("retry V2 after recovery failed: res=%+v err=%v", v2Res, err)
	}
	v2 := v2Res.VersionSHA256

	// Side 1b: Interruption RIGHT BEFORE <room>/current rename (immutable file written, not yet visible).
	var stagedV3 string
	_, err = PublishVerifiedSnapshot(dir, room, v2, makeRec(3), now.Add(2*time.Minute), policy, &PublishHook{
		BeforeCurrentRename: func(ver string) error {
			stagedV3 = ver
			return simulatedCrash
		},
	})
	if !errors.Is(err, simulatedCrash) {
		t.Fatalf("expected simulatedCrash before current rename, got %v", err)
	}
	if stagedV3 == "" {
		t.Fatal("expected stagedV3 hash before current rename")
	}
	// Current pointer MUST still be v2 (new version not yet visible).
	recovered, err = RecoverPublishLock(dir, room)
	if err != nil || recovered != v2 {
		t.Fatalf("recovery after pre-current crash = %q err=%v, want %q", recovered, err, v2)
	}
	// Retry with v2 succeeds cleanly and produces the exact consistent V3.
	v3Res, err := PublishVerifiedSnapshot(dir, room, recovered, makeRec(3), now.Add(2*time.Minute), policy, nil)
	if err != nil || !v3Res.Published || v3Res.VersionSHA256 != stagedV3 {
		t.Fatalf("retry V3 failed: res=%+v err=%v want=%s", v3Res, err, stagedV3)
	}
	v3 := v3Res.VersionSHA256

	// Side 2: Interruption RIGHT AFTER <room>/current rename (visible, before lock removal).
	var visibleV4 string
	_, err = PublishVerifiedSnapshot(dir, room, v3, makeRec(4), now.Add(3*time.Minute), policy, &PublishHook{
		AfterCurrentRename: func(ver string) error {
			visibleV4 = ver
			return simulatedCrash
		},
	})
	if !errors.Is(err, simulatedCrash) {
		t.Fatalf("expected simulatedCrash after current rename, got %v", err)
	}
	// Lock is still present until recovery, yet V4 is ALREADY valid and readable by pin.
	if _, statErr := os.Stat(filepath.Join(dir, room, ".publishing")); statErr != nil {
		t.Fatalf("expected .publishing lock after post-rename crash: %v", statErr)
	}
	recovered, err = RecoverPublishLock(dir, room)
	if err != nil || recovered != visibleV4 {
		t.Fatalf("recovery after post-current crash = %q err=%v, want visible %q", recovered, err, visibleV4)
	}
	// Stale retry using old base v3 MUST fail with ErrStaleBaseSnapshot without overwriting V4!
	if _, err := PublishVerifiedSnapshot(dir, room, v3, makeRec(4), now.Add(3*time.Minute), policy, nil); !errors.Is(err, ErrStaleBaseSnapshot) {
		t.Fatalf("stale retry after visible V4 expected ErrStaleBaseSnapshot, got %v", err)
	}
	// Pinned read of recovered V4 succeeds with exact expected record count=4.
	snapV4, check := OpenPinnedOutcomeSnapshot(os.DirFS(dir), &contract.MemoriaPin{
		Room:          room,
		VersionSHA256: recovered,
		ObservedAt:    now.Add(3 * time.Minute),
		MaxAge:        time.Hour,
		Trusted:       true,
	}, now.Add(4*time.Minute))
	if check.Abstained || len(snapV4.Records) != 1 || snapV4.Records[0].ObservedCount != 4 {
		t.Fatalf("recovered V4 pinned read failed: snap=%+v check=%+v", snapV4, check)
	}
}

func TestComparePolicyReplaysPromotionGate(t *testing.T) {
	control := PolicyReplayMetrics{
		PolicyVersion:         "deterministic-v1",
		HeldOutEvaluated:      true,
		VerifiedCompletions:   100,
		MedianCompletionTime:  60 * time.Second,
		MissedTaskSeconds:     120,
		CompletionsPerCPUHour: 25,
		ReworkCount:           4,
		FailedAttempts:        2,
		Timeouts:              1,
		AbandonedRuns:         0,
		ExtraBillableCalls:    0,
	}

	// Valid improvement on held-out traces with zero regressions -> Promote=true.
	better := control
	better.PolicyVersion = "cogitamus-v2"
	better.MedianCompletionTime = 45 * time.Second
	better.MissedTaskSeconds = 40
	rep := ComparePolicyReplays(control, better)
	if !rep.Promote || len(rep.Improvements) < 2 || len(rep.BlockingReasons) != 0 {
		t.Fatalf("expected promotion approval, got %+v", rep)
	}

	// Refuse promotion if not held-out evaluated.
	notHeldOut := better
	notHeldOut.HeldOutEvaluated = false
	if r := ComparePolicyReplays(control, notHeldOut); r.Promote {
		t.Fatalf("must refuse promotion without held-out evaluation: %+v", r)
	}

	// Refuse promotion if rework, failures, timeouts, or extra billable calls increase.
	regressRework := better
	regressRework.ReworkCount = 5
	if r := ComparePolicyReplays(control, regressRework); r.Promote {
		t.Fatalf("must refuse promotion on higher rework: %+v", r)
	}
	regressBillable := better
	regressBillable.ExtraBillableCalls = 1
	if r := ComparePolicyReplays(control, regressBillable); r.Promote {
		t.Fatalf("must refuse promotion on extra billable calls: %+v", r)
	}
	// Refuse promotion if identical (no improvement over deterministic control).
	if r := ComparePolicyReplays(control, control); r.Promote {
		t.Fatalf("must refuse promotion without primary outcome improvement: %+v", r)
	}
}
