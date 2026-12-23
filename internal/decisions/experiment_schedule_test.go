package decisions

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"go/parser"
	"go/token"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	testVerifierTieringLaunchSec uint64 = 1797552000 // 2026-12-18T00:00:00Z
	testWave2LaunchSec           uint64 = 1797580800 // 2026-12-18T08:00:00Z
)

func TestExperimentScheduleFiles_NoSQLiteImportAndStructLayout(t *testing.T) {
	fset := token.NewFileSet()
	for _, name := range []string{"experiment_schedule.go", "experiment_schedule_gen.go"} {
		file, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range file.Imports {
			p := strings.ToLower(strings.Trim(imp.Path.Value, `"`))
			if strings.Contains(p, "sqlite") {
				t.Fatalf("production file %s must not import sqlite driver %q", name, p)
			}
		}
	}

	var hasPtr func(reflect.Type) bool
	hasPtr = func(rt reflect.Type) bool {
		switch rt.Kind() {
		case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
			return true
		case reflect.Array:
			return rt.Len() > 0 && hasPtr(rt.Elem())
		case reflect.Struct:
			for i := range rt.NumField() {
				if hasPtr(rt.Field(i).Type) {
					return true
				}
			}
		}
		return false
	}

	for _, tc := range []struct {
		name string
		typ  reflect.Type
	}{
		{"ScheduledExperimentEntry", reflect.TypeOf(ScheduledExperimentEntry{})},
		{"ExperimentScheduleHistoryEntry", reflect.TypeOf(ExperimentScheduleHistoryEntry{})},
		{"ExperimentScheduleSyncResult", reflect.TypeOf(ExperimentScheduleSyncResult{})},
	} {
		seenScalar := false
		for i := range tc.typ.NumField() {
			f := tc.typ.Field(i)
			if !hasPtr(f.Type) {
				seenScalar = true
			} else if seenScalar {
				t.Fatalf("struct %s has pointer-containing field %s (%s) after scalar field", tc.name, f.Name, f.Type)
			}
		}
	}
}

func TestExperimentScheduleSHA256AndIDs(t *testing.T) {
	raw, err := os.ReadFile("experiment_schedule.fari")
	if err != nil {
		t.Fatalf("read experiment_schedule.fari: %v", err)
	}
	sum := sha256.Sum256(raw)
	wantSHA := hex.EncodeToString(sum[:])

	gotSHA := ExperimentScheduleSHA256()
	if gotSHA != wantSHA {
		t.Fatalf("ExperimentScheduleSHA256() = %q, want %q", gotSHA, wantSHA)
	}
	for name, digest := range map[string]string{
		"pct_for":            (ExperimentSchedulePctForResult{}).SourceSHA256(),
		"window_start":       (ExperimentScheduleWindowStartResult{}).SourceSHA256(),
		"window_end":         (ExperimentScheduleWindowEndResult{}).SourceSHA256(),
		"flag_key_for":       (ExperimentScheduleFlagKeyForResult{}).SourceSHA256(),
		"layer_for":          (ExperimentScheduleLayerForResult{}).SourceSHA256(),
		"layer_mode_for":     (ExperimentScheduleLayerModeForResult{}).SourceSHA256(),
		"bucket_start_for":   (ExperimentScheduleBucketStartForResult{}).SourceSHA256(),
		"bucket_end_for":     (ExperimentScheduleBucketEndForResult{}).SourceSHA256(),
		"primary_metric_for": (ExperimentSchedulePrimaryMetricForResult{}).SourceSHA256(),
	} {
		if digest != wantSHA {
			t.Fatalf("%s SourceSHA256() = %q, want %q", name, digest, wantSHA)
		}
	}

	ids := ScheduledExperimentIDs()
	if len(ids) != 7 {
		t.Fatalf("len(ScheduledExperimentIDs()) = %d, want 7", len(ids))
	}
	if !slices.IsSorted(ids) {
		t.Fatalf("ScheduledExperimentIDs() = %v, want sorted", ids)
	}
	ids[0] = "mutated"
	if ScheduledExperimentIDs()[0] == "mutated" {
		t.Fatal("ScheduledExperimentIDs() must return a fresh clone")
	}
}

func TestEvaluateExperimentSchedule_LiveAndPreWindow(t *testing.T) {
	wantMeta := map[string]struct {
		flagKey       string
		layer         string
		layerMode     string
		primaryMetric string
		bucketStart   int
		bucketEnd     int
		windowStart   uint64
		windowEnd     uint64
		treatmentPct  int
		killed        bool
		liveAtLaunch  bool
	}{
		"exp-3p-verifier-tiering": {
			flagKey: "3p_verifier_tiering", layer: "verification", layerMode: LayerModeExclusive,
			primaryMetric: "wtu_consumed_est", bucketStart: 0, bucketEnd: 100,
			windowStart: testVerifierTieringLaunchSec, windowEnd: 0, treatmentPct: 0, killed: true,
		},
		"exp-wtu-ver-rotate-2": {
			flagKey: "wtu_verifier_rotate_2", layer: "verifier_lifecycle", layerMode: LayerModeOrthogonal,
			primaryMetric: "wtu_consumed_est", bucketStart: 0, bucketEnd: 100,
			windowStart: testWave2LaunchSec, treatmentPct: 100,
		},
		"exp-3p-pace-envelope": {
			flagKey: "3p_pace_envelope", layer: "quota_pacing", layerMode: LayerModeOrthogonal,
			primaryMetric: "wtu_consumed_est", bucketStart: 0, bucketEnd: 100,
			windowStart: testWave2LaunchSec, treatmentPct: 0, killed: true,
		},
		"exp-gemini-call-balance": {
			flagKey: "gemini_call_balance", layer: "cascade_scoring", layerMode: LayerModeOrthogonal,
			primaryMetric: "trimmed_mean_cost_usd", bucketStart: 0, bucketEnd: 100,
			windowStart: testWave2LaunchSec, treatmentPct: 0, killed: true,
		},
		"exp-dual-google-verify-std": {
			flagKey: "dual_google_verify_std", layer: "verification", layerMode: LayerModeExclusive,
			primaryMetric: "wtu_consumed_est", bucketStart: 0, bucketEnd: 100,
			windowStart: testVerifierTieringLaunchSec, treatmentPct: 50, liveAtLaunch: true,
		},
		"exp-free-flash-precheck": {
			flagKey: "flash_precheck_witness", layer: "verify_staging", layerMode: LayerModeOrthogonal,
			primaryMetric: "wtu_consumed_est", bucketStart: 0, bucketEnd: 100,
			windowStart: testWave2LaunchSec, treatmentPct: 75,
		},
		"exp-fari-candidate-emit": {
			flagKey: "fari_candidate_telemetry", layer: "code_hygiene", layerMode: LayerModeOrthogonal,
			primaryMetric: "trimmed_mean_cost_usd", bucketStart: 0, bucketEnd: 100,
			windowStart: testWave2LaunchSec, treatmentPct: 100,
		},
	}

	checkAt := func(t *testing.T, ts time.Time, wantLiveCount int) {
		t.Helper()
		entries, err := EvaluateExperimentSchedule(ts)
		if err != nil {
			t.Fatalf("EvaluateExperimentSchedule(%v): %v", ts, err)
		}
		if len(entries) != 7 {
			t.Fatalf("got %d entries, want 7", len(entries))
		}
		nowSec := uint64(max(0, ts.UTC().Unix()))
		liveCount := 0
		for _, e := range entries {
			w, ok := wantMeta[e.ExperimentID]
			if !ok {
				t.Fatalf("unexpected experiment_id %q", e.ExperimentID)
			}
			wantState := ExperimentStateDraft
			if w.killed {
				wantState = ExperimentStateKilled
			} else if w.windowStart > 0 && nowSec >= w.windowStart {
				wantState = ExperimentStateRunning
				liveCount++
			}
			if e.State != wantState {
				t.Errorf("%s at %v: state=%q, want %q", e.ExperimentID, ts, e.State, wantState)
			}
			if e.TreatmentPct != w.treatmentPct {
				t.Errorf("%s: treatment_pct=%d, want %d", e.ExperimentID, e.TreatmentPct, w.treatmentPct)
			}
			if e.FlagKey != w.flagKey || e.Layer != w.layer || e.LayerMode != w.layerMode ||
				e.BucketStart != w.bucketStart || e.BucketEnd != w.bucketEnd ||
				e.PrimaryMetric != w.primaryMetric || e.WindowStartSec != w.windowStart || e.WindowEndSec != w.windowEnd {
				t.Errorf("%s metadata mismatch: got %+v, want %+v", e.ExperimentID, e, w)
			}
			if e.ScheduleSHA256 != ExperimentScheduleSHA256() {
				t.Errorf("%s schedule_sha256=%q, want %q", e.ExperimentID, e.ScheduleSHA256, ExperimentScheduleSHA256())
			}
			if e.Reason == "" || e.Description == "" {
				t.Errorf("%s expected non-empty reason and description: %+v", e.ExperimentID, e)
			}
		}
		if liveCount != wantLiveCount {
			t.Fatalf("liveCount=%d, want %d", liveCount, wantLiveCount)
		}
	}

	t.Run("pre_window_draft", func(t *testing.T) {
		checkAt(t, time.Unix(int64(testVerifierTieringLaunchSec-1), 0).UTC(), 0)
	})
	t.Run("pre_epoch_negative_time", func(t *testing.T) {
		checkAt(t, time.Unix(-100, 0).UTC(), 0)
	})
	t.Run("exact_launch_boundary", func(t *testing.T) {
		checkAt(t, time.Unix(int64(testVerifierTieringLaunchSec), 0).UTC(), 1)
	})
	t.Run("before_wave2_boundary", func(t *testing.T) {
		checkAt(t, time.Unix(int64(testWave2LaunchSec-1), 0).UTC(), 1)
	})
	t.Run("exact_wave2_boundary", func(t *testing.T) {
		checkAt(t, time.Unix(int64(testWave2LaunchSec), 0).UTC(), 4)
	})
	t.Run("post_window_live", func(t *testing.T) {
		checkAt(t, time.Unix(int64(testVerifierTieringLaunchSec+86400), 0).UTC(), 4)
	})
}

func TestReplayExperimentSchedule(t *testing.T) {
	sha := ExperimentScheduleSHA256()

	t.Run("unavailable", func(t *testing.T) {
		status, entry, err := ReplayExperimentSchedule("exp-3p-verifier-tiering", testVerifierTieringLaunchSec, "")
		if err != nil || status != ScheduleReplayUnavailable || entry.ExperimentID != "" {
			t.Fatalf("got (%q, %+v, %v), want unavailable", status, entry, err)
		}
		status2, _, err2 := ReplayExperimentScheduleDecision("exp-3p-verifier-tiering", testVerifierTieringLaunchSec, "   ", ExperimentStateRunning, 50)
		if err2 != nil || status2 != ScheduleReplayUnavailable {
			t.Fatalf("decision replay got (%q, %v), want unavailable", status2, err2)
		}
	})

	t.Run("different_source", func(t *testing.T) {
		status, entry, err := ReplayExperimentSchedule("exp-3p-verifier-tiering", testVerifierTieringLaunchSec, strings.Repeat("0", 64))
		if err != nil || status != ScheduleReplayDifferentSource || entry.ExperimentID != "" {
			t.Fatalf("got (%q, %+v, %v), want different_source", status, entry, err)
		}
		status2, _, err2 := ReplayExperimentScheduleDecision("exp-3p-verifier-tiering", testVerifierTieringLaunchSec, strings.Repeat("a", 64), ExperimentStateRunning, 50)
		if err2 != nil || status2 != ScheduleReplayDifferentSource {
			t.Fatalf("decision replay got (%q, %v), want different_source", status2, err2)
		}
	})

	t.Run("unknown_id", func(t *testing.T) {
		status, _, err := ReplayExperimentSchedule("exp-does-not-exist", testVerifierTieringLaunchSec, sha)
		if status != ScheduleReplayUnknown || !errors.Is(err, ErrExperimentNotFound) {
			t.Fatalf("got (%q, %v), want unknown + ErrExperimentNotFound", status, err)
		}
	})

	t.Run("match_live_and_pre_window", func(t *testing.T) {
		status, entry, err := ReplayExperimentSchedule("exp-dual-google-verify-std", testVerifierTieringLaunchSec, sha)
		if err != nil || status != ScheduleReplayMatch || entry.State != ExperimentStateRunning || entry.TreatmentPct != 50 {
			t.Fatalf("live replay got (%q, %+v, %v), want match running@50", status, entry, err)
		}
		status, entry, err = ReplayExperimentSchedule("exp-dual-google-verify-std", testVerifierTieringLaunchSec-1, sha)
		if err != nil || status != ScheduleReplayMatch || entry.State != ExperimentStateDraft || entry.TreatmentPct != 50 {
			t.Fatalf("pre-window replay got (%q, %+v, %v), want match draft@50", status, entry, err)
		}
		status, entry, err = ReplayExperimentScheduleDecision("exp-dual-google-verify-std", testVerifierTieringLaunchSec, sha, ExperimentStateRunning, 50)
		if err != nil || status != ScheduleReplayMatch || entry.State != ExperimentStateRunning {
			t.Fatalf("decision match replay got (%q, %+v, %v)", status, entry, err)
		}
	})

	t.Run("changed", func(t *testing.T) {
		status, entry, err := ReplayExperimentScheduleDecision("exp-dual-google-verify-std", testVerifierTieringLaunchSec, sha, ExperimentStateDraft, 50)
		if err != nil || status != ScheduleReplayChanged || entry.State != ExperimentStateRunning {
			t.Fatalf("state mismatch replay got (%q, %+v, %v), want changed", status, entry, err)
		}
		status, entry, err = ReplayExperimentScheduleDecision("exp-dual-google-verify-std", testVerifierTieringLaunchSec, sha, ExperimentStateRunning, 25)
		if err != nil || status != ScheduleReplayChanged || entry.TreatmentPct != 50 {
			t.Fatalf("pct mismatch replay got (%q, %+v, %v), want changed", status, entry, err)
		}
		status, entry, err = ReplayExperimentScheduleDecision("exp-3p-verifier-tiering", testVerifierTieringLaunchSec, sha, ExperimentStateRunning, 50)
		if err != nil || status != ScheduleReplayChanged || entry.State != ExperimentStateKilled {
			t.Fatalf("killed mismatch replay got (%q, %+v, %v), want changed", status, entry, err)
		}
	})
}

func TestSyncExperimentScheduleFromFari_IdempotentAndWindowTransition(t *testing.T) {
	st := openTestExperimentStore(t)
	ctx := context.Background()
	sha := ExperimentScheduleSHA256()

	// Empty history verifies cleanly.
	ok, count, err := st.VerifyExperimentScheduleHistory(ctx)
	if err != nil || !ok || count != 0 {
		t.Fatalf("empty VerifyExperimentScheduleHistory = (%v, %d, %v), want (true, 0, nil)", ok, count, err)
	}
	emptyHist, err := st.ListExperimentScheduleHistory(ctx, 10)
	if err != nil || emptyHist == nil || len(emptyHist) != 0 {
		t.Fatalf("empty ListExperimentScheduleHistory = (%#v, %v)", emptyHist, err)
	}

	// Sync 1: pre-window -> all 7 inserted as draft.
	preNow := time.Unix(int64(testVerifierTieringLaunchSec-60), 0).UTC()
	res1, err := st.SyncExperimentScheduleFromFari(ctx, preNow, false)
	if err != nil {
		t.Fatalf("sync pre-window: %v", err)
	}
	if res1.AppliedCount != 7 || res1.SkippedCount != 0 || !res1.HistoryAppended || res1.HistorySeq != 1 || res1.ScheduleSHA256 != sha {
		t.Fatalf("unexpected sync1 result: %+v", res1)
	}
	exps, err := st.ListExperiments(ctx, ExperimentFilter{})
	if err != nil || len(exps) != 7 {
		t.Fatalf("ListExperiments after sync1: len=%d err=%v", len(exps), err)
	}
	for _, exp := range exps {
		wantState := ExperimentStateDraft
		wantPct := 50
		switch exp.ID {
		case "exp-3p-pace-envelope", "exp-gemini-call-balance", "exp-3p-verifier-tiering":
			wantState, wantPct = ExperimentStateKilled, 0
		case "exp-wtu-ver-rotate-2", "exp-fari-candidate-emit":
			wantPct = 100
		case "exp-free-flash-precheck":
			wantPct = 75
		}
		if exp.State != wantState || exp.TreatmentPct != wantPct || exp.Owner != "fari-schedule" {
			t.Fatalf("pre-window exp %s = state:%q pct:%d owner:%q (want %q/%d)", exp.ID, exp.State, exp.TreatmentPct, exp.Owner, wantState, wantPct)
		}
	}

	// Sync 2: repeat pre-window -> idempotent no-op, no duplicate history row.
	res2, err := st.SyncExperimentScheduleFromFari(ctx, preNow.Add(10*time.Second), false)
	if err != nil {
		t.Fatalf("repeat sync pre-window: %v", err)
	}
	if res2.AppliedCount != 0 || res2.HistoryAppended {
		t.Fatalf("expected no-op sync2, got %+v", res2)
	}

	// Sync 3: at launch window -> only exp-dual-google-verify-std moves draft -> running.
	liveNow := time.Unix(int64(testVerifierTieringLaunchSec), 0).UTC()
	res3, err := st.SyncExperimentScheduleFromFari(ctx, liveNow, false)
	if err != nil {
		t.Fatalf("sync live window: %v", err)
	}
	if res3.AppliedCount != 1 || !slices.Equal(res3.Applied, []string{"exp-dual-google-verify-std"}) || !res3.HistoryAppended || res3.HistorySeq != 2 {
		t.Fatalf("unexpected sync3 result: %+v", res3)
	}
	expLive, err := st.GetExperiment(ctx, "exp-dual-google-verify-std")
	if err != nil || expLive.State != ExperimentStateRunning || expLive.TreatmentPct != 50 {
		t.Fatalf("exp-dual-google-verify-std after sync3: %+v err=%v", expLive, err)
	}
	for _, id := range ScheduledExperimentIDs() {
		if id == "exp-dual-google-verify-std" {
			continue
		}
		wantState, wantPct := ExperimentStateDraft, 50
		switch id {
		case "exp-3p-pace-envelope", "exp-gemini-call-balance", "exp-3p-verifier-tiering":
			wantState, wantPct = ExperimentStateKilled, 0
		case "exp-wtu-ver-rotate-2", "exp-fari-candidate-emit":
			wantPct = 100
		case "exp-free-flash-precheck":
			wantPct = 75
		}
		got, err := st.GetExperiment(ctx, id)
		if err != nil || got.State != wantState || got.TreatmentPct != wantPct {
			t.Fatalf("staged exp %s after sync3: %+v err=%v (want %q/%d)", id, got, err, wantState, wantPct)
		}
	}

	// Transition audit row recorded with fari-schedule:<sha[:12]>.
	transitions, err := st.ListExperimentTransitions(ctx, "exp-dual-google-verify-std", 10)
	if err != nil || len(transitions) != 1 {
		t.Fatalf("transitions for exp-dual-google-verify-std: len=%d err=%v", len(transitions), err)
	}
	wantActor := "fari-schedule:" + sha[:12]
	if transitions[0].Actor != wantActor || transitions[0].FromState != ExperimentStateDraft || transitions[0].ToState != ExperimentStateRunning {
		t.Fatalf("unexpected transition row: %+v", transitions[0])
	}

	// Sync 4: repeat live window -> idempotent no-op, skips empty duplicate history row.
	res4, err := st.SyncExperimentScheduleFromFari(ctx, liveNow.Add(30*time.Second), false)
	if err != nil {
		t.Fatalf("repeat sync live window: %v", err)
	}
	if res4.AppliedCount != 0 || res4.HistoryAppended {
		t.Fatalf("expected no-op sync4, got %+v", res4)
	}

	// History list + exact hash formula verification.
	hist, err := st.ListExperimentScheduleHistory(ctx, 0)
	if err != nil || len(hist) != 2 {
		t.Fatalf("ListExperimentScheduleHistory: len=%d err=%v", len(hist), err)
	}
	if hist[0].Seq != 2 || hist[1].Seq != 1 {
		t.Fatalf("expected newest-first seq [2, 1], got [%d, %d]", hist[0].Seq, hist[1].Seq)
	}
	if hist[1].PrevEntrySHA256 != "genesis" || hist[0].PrevEntrySHA256 != hist[1].EntrySHA256 {
		t.Fatalf("chain linkage mismatch: row1=%+v row2=%+v", hist[1], hist[0])
	}
	for _, row := range hist {
		payload := "nectere.exp.schedule.v1\x00" +
			row.PrevEntrySHA256 + "\x00" +
			row.ScheduleSHA256 + "\x00" +
			row.SnapshotJSON + "\x00" +
			strconv.FormatInt(row.AppliedAtNs, 10) + "\x00" +
			strconv.FormatInt(row.RuntimeEpoch, 10)
		sum := sha256.Sum256([]byte(payload))
		wantEntrySHA := hex.EncodeToString(sum[:])
		if row.EntrySHA256 != wantEntrySHA {
			t.Fatalf("seq %d entry_sha256=%q, want %q", row.Seq, row.EntrySHA256, wantEntrySHA)
		}
		var snap []ScheduledExperimentEntry
		if err := json.Unmarshal([]byte(row.SnapshotJSON), &snap); err != nil || len(snap) != 7 {
			t.Fatalf("seq %d invalid snapshot_json: len=%d err=%v", row.Seq, len(snap), err)
		}
	}

	limited, err := st.ListExperimentScheduleHistory(ctx, 1)
	if err != nil || len(limited) != 1 || limited[0].Seq != 2 {
		t.Fatalf("limited history = %+v err=%v", limited, err)
	}

	ok, count, err = st.VerifyExperimentScheduleHistory(ctx)
	if err != nil || !ok || count != 2 {
		t.Fatalf("VerifyExperimentScheduleHistory = (%v, %d, %v), want (true, 2, nil)", ok, count, err)
	}
}

func TestSyncExperimentScheduleFromFari_NonRevivalAndManualPreservation(t *testing.T) {
	st := openTestExperimentStore(t)
	ctx := context.Background()
	liveNow := time.Unix(int64(testVerifierTieringLaunchSec+100), 0).UTC()

	if _, err := st.SyncExperimentScheduleFromFari(ctx, liveNow, false); err != nil {
		t.Fatalf("initial sync: %v", err)
	}

	protected := map[string]ExperimentState{
		"exp-dual-google-verify-std": ExperimentStateKilled,
		"exp-wtu-ver-rotate-2":       ExperimentStateRolledBack,
		"exp-3p-pace-envelope":       ExperimentStateGraduated,
		"exp-gemini-call-balance":    ExperimentStatePaused,
		"exp-free-flash-precheck":    ExperimentStateBaking,
		"exp-fari-candidate-emit":    ExperimentStateAwaitingGraduationApproval,
	}
	for id, state := range protected {
		if _, err := st.SetExperimentState(ctx, id, state); err != nil {
			t.Fatalf("SetExperimentState(%s, %s): %v", id, state, err)
		}
	}

	// Non-forced sync with same schedule SHA must preserve all 6 protected states.
	res, err := st.SyncExperimentScheduleFromFari(ctx, liveNow.Add(time.Minute), false)
	if err != nil {
		t.Fatalf("non-forced sync: %v", err)
	}
	if res.AppliedCount != 0 || res.SkippedCount != 6 || res.HistoryAppended {
		t.Fatalf("expected 0 applied, 6 skipped, no history append; got %+v", res)
	}
	for id, wantState := range protected {
		got, err := st.GetExperiment(ctx, id)
		if err != nil || got.State != wantState {
			t.Fatalf("%s state=%q, want preserved %q (err=%v)", id, got.State, wantState, err)
		}
	}

	// Simulate an older history SHA: killed/rolled_back/graduated STILL must NOT
	// be revived without force, whereas paused/baking/awaiting_graduation_approval
	// reconcile to the new schedule SHA.
	oldSHA := strings.Repeat("b", 64)
	if _, err := st.writeDB.ExecContext(ctx, `UPDATE jev_experiment_schedule_history SET schedule_sha256 = ?`, oldSHA); err != nil {
		t.Fatalf("rewrite schedule_sha256 for test: %v", err)
	}
	resNewSHA, err := st.SyncExperimentScheduleFromFari(ctx, liveNow.Add(2*time.Minute), false)
	if err != nil {
		t.Fatalf("sync after schedule SHA change: %v", err)
	}
	if resNewSHA.SkippedCount != 3 || resNewSHA.AppliedCount != 3 || !resNewSHA.HistoryAppended {
		t.Fatalf("expected 3 terminal skipped and 3 manual updated; got %+v", resNewSHA)
	}
	for id, wantTerminal := range map[string]ExperimentState{
		"exp-dual-google-verify-std": ExperimentStateKilled,
		"exp-wtu-ver-rotate-2":       ExperimentStateRolledBack,
		"exp-3p-pace-envelope":       ExperimentStateGraduated,
	} {
		got, err := st.GetExperiment(ctx, id)
		if err != nil || got.State != wantTerminal {
			t.Fatalf("terminal %s was revived to %q, want %q", id, got.State, wantTerminal)
		}
	}
	for id, wantState := range map[string]ExperimentState{
		"exp-gemini-call-balance": ExperimentStateKilled,
		"exp-free-flash-precheck": ExperimentStateDraft,
		"exp-fari-candidate-emit": ExperimentStateDraft,
	} {
		got, err := st.GetExperiment(ctx, id)
		if err != nil || got.State != wantState {
			t.Fatalf("manual %s state=%q, want reconciled %q", id, got.State, wantState)
		}
	}

	// Explicit force=true reconciles even killed/rolled_back/graduated experiments.
	resForce, err := st.SyncExperimentScheduleFromFari(ctx, liveNow.Add(3*time.Minute), true)
	if err != nil {
		t.Fatalf("forced sync: %v", err)
	}
	if resForce.AppliedCount != 3 || resForce.SkippedCount != 0 || !resForce.HistoryAppended {
		t.Fatalf("expected 3 forced updates, got %+v", resForce)
	}
	if got, err := st.GetExperiment(ctx, "exp-dual-google-verify-std"); err != nil || got.State != ExperimentStateRunning {
		t.Fatalf("exp-dual-google-verify-std after force: %+v err=%v", got, err)
	}
	if got, err := st.GetExperiment(ctx, "exp-wtu-ver-rotate-2"); err != nil || got.State != ExperimentStateDraft {
		t.Fatalf("exp-wtu-ver-rotate-2 after force: %+v err=%v", got, err)
	}
	if got, err := st.GetExperiment(ctx, "exp-3p-pace-envelope"); err != nil || got.State != ExperimentStateKilled {
		t.Fatalf("exp-3p-pace-envelope after force: %+v err=%v", got, err)
	}
}

func TestVerifyExperimentScheduleHistory_TamperDetection(t *testing.T) {
	ctx := context.Background()

	seedThreeRows := func(t *testing.T) *Store {
		t.Helper()
		st := openTestExperimentStore(t)
		pre := time.Unix(int64(testVerifierTieringLaunchSec-10), 0).UTC()
		live := time.Unix(int64(testVerifierTieringLaunchSec), 0).UTC()
		if _, err := st.SyncExperimentScheduleFromFari(ctx, pre, false); err != nil {
			t.Fatalf("seed 1: %v", err)
		}
		if _, err := st.SyncExperimentScheduleFromFari(ctx, live, false); err != nil {
			t.Fatalf("seed 2: %v", err)
		}
		if _, err := st.SyncExperimentScheduleFromFari(ctx, live.Add(time.Second), true); err != nil {
			t.Fatalf("seed 3: %v", err)
		}
		ok, count, err := st.VerifyExperimentScheduleHistory(ctx)
		if err != nil || !ok || count != 3 {
			t.Fatalf("seeded VerifyExperimentScheduleHistory = (%v, %d, %v), want (true, 3, nil)", ok, count, err)
		}
		return st
	}

	cases := []struct {
		name      string
		tamper    func(t *testing.T, st *Store)
		wantCount int
	}{
		{
			name: "tamper_snapshot_json",
			tamper: func(t *testing.T, st *Store) {
				if _, err := st.writeDB.ExecContext(ctx, `UPDATE jev_experiment_schedule_history SET snapshot_json = '[]' WHERE seq = 2`); err != nil {
					t.Fatal(err)
				}
			},
			wantCount: 2,
		},
		{
			name: "tamper_schedule_sha256",
			tamper: func(t *testing.T, st *Store) {
				if _, err := st.writeDB.ExecContext(ctx, `UPDATE jev_experiment_schedule_history SET schedule_sha256 = ? WHERE seq = 1`, strings.Repeat("f", 64)); err != nil {
					t.Fatal(err)
				}
			},
			wantCount: 1,
		},
		{
			name: "tamper_applied_at_ns",
			tamper: func(t *testing.T, st *Store) {
				if _, err := st.writeDB.ExecContext(ctx, `UPDATE jev_experiment_schedule_history SET applied_at_ns = applied_at_ns + 1 WHERE seq = 3`); err != nil {
					t.Fatal(err)
				}
			},
			wantCount: 3,
		},
		{
			name: "tamper_runtime_epoch",
			tamper: func(t *testing.T, st *Store) {
				if _, err := st.writeDB.ExecContext(ctx, `UPDATE jev_experiment_schedule_history SET runtime_epoch = 99 WHERE seq = 2`); err != nil {
					t.Fatal(err)
				}
			},
			wantCount: 2,
		},
		{
			name: "tamper_prev_entry_sha256",
			tamper: func(t *testing.T, st *Store) {
				if _, err := st.writeDB.ExecContext(ctx, `UPDATE jev_experiment_schedule_history SET prev_entry_sha256 = ? WHERE seq = 2`, strings.Repeat("e", 64)); err != nil {
					t.Fatal(err)
				}
			},
			wantCount: 2,
		},
		{
			name: "delete_genesis_row",
			tamper: func(t *testing.T, st *Store) {
				if _, err := st.writeDB.ExecContext(ctx, `DELETE FROM jev_experiment_schedule_history WHERE seq = 1`); err != nil {
					t.Fatal(err)
				}
			},
			wantCount: 1,
		},
		{
			name: "rehash_row1_breaks_row2_link",
			tamper: func(t *testing.T, st *Store) {
				hist, err := st.ListExperimentScheduleHistory(ctx, 0)
				if err != nil {
					t.Fatal(err)
				}
				row1 := hist[len(hist)-1]
				newSnap := `[{"tampered":true}]`
				rehashed := computeScheduleHistoryEntrySHA256(row1.PrevEntrySHA256, row1.ScheduleSHA256, newSnap, row1.AppliedAtNs, row1.RuntimeEpoch)
				if _, err := st.writeDB.ExecContext(ctx, `UPDATE jev_experiment_schedule_history SET snapshot_json = ?, entry_sha256 = ? WHERE seq = 1`, newSnap, rehashed); err != nil {
					t.Fatal(err)
				}
			},
			wantCount: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := seedThreeRows(t)
			tc.tamper(t, st)
			ok, count, err := st.VerifyExperimentScheduleHistory(ctx)
			if ok || err == nil || count != tc.wantCount {
				t.Fatalf("VerifyExperimentScheduleHistory after %s = (%v, %d, %v), want (false, %d, non-nil err)",
					tc.name, ok, count, err, tc.wantCount)
			}
		})
	}
}

func TestExperimentSchedule_RegistryFacadeAndNilSafety(t *testing.T) {
	ctx := context.Background()
	var nilReg *ExperimentRegistry
	if _, err := nilReg.SyncExperimentScheduleFromFari(ctx, time.Now(), false); !errors.Is(err, errNilExperimentRegistry) {
		t.Fatalf("nilReg.SyncExperimentScheduleFromFari err=%v", err)
	}
	if _, err := nilReg.ListExperimentScheduleHistory(ctx, 10); !errors.Is(err, errNilExperimentRegistry) {
		t.Fatalf("nilReg.ListExperimentScheduleHistory err=%v", err)
	}
	if ok, _, err := nilReg.VerifyExperimentScheduleHistory(ctx); ok || !errors.Is(err, errNilExperimentRegistry) {
		t.Fatalf("nilReg.VerifyExperimentScheduleHistory ok=%v err=%v", ok, err)
	}

	var nilStore *Store
	if _, err := nilStore.SyncExperimentScheduleFromFari(ctx, time.Now(), false); !errors.Is(err, errNilStore) {
		t.Fatalf("nilStore.SyncExperimentScheduleFromFari err=%v", err)
	}
	if _, err := nilStore.ListExperimentScheduleHistory(ctx, 10); !errors.Is(err, errNilStore) {
		t.Fatalf("nilStore.ListExperimentScheduleHistory err=%v", err)
	}
	if ok, _, err := nilStore.VerifyExperimentScheduleHistory(ctx); ok || !errors.Is(err, errNilStore) {
		t.Fatalf("nilStore.VerifyExperimentScheduleHistory ok=%v err=%v", ok, err)
	}

	st := openTestExperimentStore(t)
	reg := NewExperimentRegistry(st)
	liveNow := time.Unix(int64(testVerifierTieringLaunchSec), 0).UTC()
	res, err := reg.SyncExperimentScheduleFromFari(ctx, liveNow, false)
	if err != nil || res.AppliedCount != 7 || !res.HistoryAppended {
		t.Fatalf("reg.SyncExperimentScheduleFromFari: %+v err=%v", res, err)
	}
	hist, err := reg.ListExperimentScheduleHistory(ctx, 10)
	if err != nil || len(hist) != 1 {
		t.Fatalf("reg.ListExperimentScheduleHistory: len=%d err=%v", len(hist), err)
	}
	ok, count, err := reg.VerifyExperimentScheduleHistory(ctx)
	if err != nil || !ok || count != 1 {
		t.Fatalf("reg.VerifyExperimentScheduleHistory = (%v, %d, %v)", ok, count, err)
	}
}

func TestSyncExperimentScheduleFromFari_ConcurrentRace(t *testing.T) {
	st := openTestExperimentStore(t)
	ctx := context.Background()
	liveNow := time.Unix(int64(testVerifierTieringLaunchSec+5), 0).UTC()

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			force := idx%3 == 0
			if _, err := st.SyncExperimentScheduleFromFari(ctx, liveNow.Add(time.Duration(idx)*time.Second), force); err != nil {
				errs <- err
				return
			}
			if _, err := st.ListExperimentScheduleHistory(ctx, 5); err != nil {
				errs <- err
				return
			}
			if ok, _, err := st.VerifyExperimentScheduleHistory(ctx); err != nil || !ok {
				errs <- errors.New("concurrent verify failed")
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent schedule error: %v", err)
	}

	ok, count, err := st.VerifyExperimentScheduleHistory(ctx)
	if err != nil || !ok || count < 1 {
		t.Fatalf("final VerifyExperimentScheduleHistory = (%v, %d, %v)", ok, count, err)
	}
}

func TestExperimentScheduleKeepsRunningRampUntilForcedOrWindowChanges(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	const id = "exp-dual-google-verify-std"
	launch := time.Unix(int64(testVerifierTieringLaunchSec), 0).UTC()
	syncAt := func(now time.Time, force bool, wantPct int, wantState string) ExperimentScheduleSyncResult {
		t.Helper()
		res, err := st.SyncExperimentScheduleFromFari(ctx, now, force)
		if err != nil {
			t.Fatal(err)
		}
		exp, err := st.GetExperiment(ctx, id)
		if err != nil || exp.TreatmentPct != wantPct || exp.State != wantState {
			t.Fatalf("sync at %v (force=%t): %+v, err=%v", now, force, exp, err)
		}
		return res
	}
	syncAt(launch, false, 50, ExperimentStateRunning)
	if _, err := st.SetExperimentPercentage(ctx, id, 75, nil, nil); err != nil {
		t.Fatal(err)
	}
	if res := syncAt(launch.Add(time.Hour), false, 75, ExperimentStateRunning); res.HistoryAppended || res.AppliedCount != 0 {
		t.Fatalf("unchanged schedule rewrote the ramp: %+v", res)
	}
	syncAt(launch.Add(2*time.Hour), true, 50, ExperimentStateRunning)
	if _, err := st.SetExperimentPercentage(ctx, id, 25, nil, nil); err != nil {
		t.Fatal(err)
	}
	syncAt(launch.Add(-time.Hour), false, 50, ExperimentStateDraft)
	syncAt(launch, false, 50, ExperimentStateRunning)
}

func TestSyncExperimentScheduleFromFari_PreservesManualRunningWhenWindowUnchanged(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)
	wave1Now := time.Unix(int64(testVerifierTieringLaunchSec+100), 0).UTC()

	if _, err := st.SyncExperimentScheduleFromFari(ctx, wave1Now, false); err != nil {
		t.Fatalf("initial sync: %v", err)
	}
	// Manually resume a wave-2 draft experiment before wave 2 starts.
	if _, err := st.SetExperimentState(ctx, "exp-free-flash-precheck", ExperimentStateRunning); err != nil {
		t.Fatalf("resume exp-free-flash-precheck: %v", err)
	}

	// Non-forced same-SHA sync while the entry's window is unchanged preserves running.
	resSame, err := st.SyncExperimentScheduleFromFari(ctx, wave1Now.Add(time.Minute), false)
	if err != nil {
		t.Fatalf("same-SHA sync: %v", err)
	}
	if resSame.AppliedCount != 0 || resSame.SkippedCount != 1 || resSame.HistoryAppended {
		t.Fatalf("expected 0 applied, 1 skipped, no history append; got %+v", resSame)
	}
	if got, err := st.GetExperiment(ctx, "exp-free-flash-precheck"); err != nil || got.State != ExperimentStateRunning {
		t.Fatalf("exp-free-flash-precheck got %+v err=%v, want preserved running", got, err)
	}

	// Explicit force=true reconciles back to draft even on the same SHA.
	resForce, err := st.SyncExperimentScheduleFromFari(ctx, wave1Now.Add(2*time.Minute), true)
	if err != nil {
		t.Fatalf("forced sync: %v", err)
	}
	if resForce.AppliedCount != 1 || resForce.SkippedCount != 0 || !resForce.HistoryAppended {
		t.Fatalf("expected 1 forced update, got %+v", resForce)
	}
	if got, err := st.GetExperiment(ctx, "exp-free-flash-precheck"); err != nil || got.State != ExperimentStateDraft {
		t.Fatalf("exp-free-flash-precheck after force: %+v err=%v, want draft", got, err)
	}

	// Re-resume, then advance to a new compiled schedule SHA -> reconciles back to draft.
	if _, err := st.SetExperimentState(ctx, "exp-free-flash-precheck", ExperimentStateRunning); err != nil {
		t.Fatalf("re-resume exp-free-flash-precheck: %v", err)
	}
	if _, err := st.writeDB.ExecContext(ctx, `UPDATE jev_experiment_schedule_history SET schedule_sha256 = ?`, strings.Repeat("c", 64)); err != nil {
		t.Fatalf("rewrite schedule_sha256: %v", err)
	}
	resNewSHA, err := st.SyncExperimentScheduleFromFari(ctx, wave1Now.Add(3*time.Minute), false)
	if err != nil {
		t.Fatalf("new-SHA sync: %v", err)
	}
	if resNewSHA.AppliedCount != 1 || resNewSHA.SkippedCount != 0 || !resNewSHA.HistoryAppended {
		t.Fatalf("expected 1 applied on new SHA, got %+v", resNewSHA)
	}

	// At wave 2 launch, the 3 active orthogonal experiments activate (exp-wtu-ver-rotate-2 @100%,
	// exp-fari-candidate-emit @100%, exp-free-flash-precheck @75%), and the 3 killed experiments
	// remain killed @0%.
	resWave2, err := st.SyncExperimentScheduleFromFari(ctx, time.Unix(int64(testWave2LaunchSec), 0).UTC(), false)
	if err != nil {
		t.Fatalf("wave2 sync: %v", err)
	}
	if resWave2.AppliedCount != 3 || !resWave2.HistoryAppended {
		t.Fatalf("expected 3 wave2 activations, got %+v", resWave2)
	}
	if got, err := st.GetExperiment(ctx, "exp-dual-google-verify-std"); err != nil || got.State != ExperimentStateRunning || got.TreatmentPct != 50 || got.BucketStart != 0 || got.BucketEnd != 100 {
		t.Fatalf("exp-dual-google-verify-std after wave2: %+v err=%v, want running@50 [0,100)", got, err)
	}
	if got, err := st.GetExperiment(ctx, "exp-free-flash-precheck"); err != nil || got.State != ExperimentStateRunning || got.TreatmentPct != 75 {
		t.Fatalf("exp-free-flash-precheck after wave2: %+v err=%v, want running@75", got, err)
	}
	for _, killedID := range []string{"exp-3p-pace-envelope", "exp-gemini-call-balance", "exp-3p-verifier-tiering"} {
		if got, err := st.GetExperiment(ctx, killedID); err != nil || got.State != ExperimentStateKilled || got.TreatmentPct != 0 {
			t.Fatalf("killed %s after wave2: %+v err=%v, want killed@0", killedID, got, err)
		}
	}
}
