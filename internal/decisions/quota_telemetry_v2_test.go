package decisions

import (
	"context"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"math"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestQuotaTelemetryV2_NoSQLiteImportAndStructLayout(t *testing.T) {
	fset := token.NewFileSet()
	for _, name := range []string{"quota_telemetry.go", "quota_telemetry_v2.go", "taper_store.go"} {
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
		{"QuotaTelemetryStoreStats", reflect.TypeOf(QuotaTelemetryStoreStats{})},
		{"QuotaCycleCursor", reflect.TypeOf(QuotaCycleCursor{})},
		{"UsageSegment", reflect.TypeOf(UsageSegment{})},
		{"UsageSegmentFilter", reflect.TypeOf(UsageSegmentFilter{})},
		{"RouteTrace", reflect.TypeOf(RouteTrace{})},
		{"RouteTraceFilter", reflect.TypeOf(RouteTraceFilter{})},
		{"Quota429Event", reflect.TypeOf(Quota429Event{})},
		{"Quota429Filter", reflect.TypeOf(Quota429Filter{})},
		{"QuotaCycleSummary", reflect.TypeOf(QuotaCycleSummary{})},
		{"QuotaCycleFilter", reflect.TypeOf(QuotaCycleFilter{})},
		{"QuotaBurnTick", reflect.TypeOf(QuotaBurnTick{})},
		{"TaperSwitchEvent", reflect.TypeOf(TaperSwitchEvent{})},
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

func TestQuotaTelemetryV2_LegacyDBMigrationBackwardCompat(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	// Simulate a pre-Phase-1 legacy SQLite database lacking new columns on
	// jev_quota_cycle_summaries and jev_quota_burn_ticks, and lacking all v2 tables.
	legacyDDL := `
CREATE TABLE jev_quota_cycle_summaries (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	bucket_id TEXT NOT NULL DEFAULT '',
	family TEXT NOT NULL DEFAULT '',
	cycle_start_ns INTEGER NOT NULL DEFAULT 0,
	cycle_end_ns INTEGER NOT NULL DEFAULT 0,
	expired_unused_pct REAL NOT NULL DEFAULT 0,
	reset_to_pct REAL NOT NULL DEFAULT 0,
	minutes_at_or_below_soft REAL NOT NULL DEFAULT 0,
	minutes_frozen REAL NOT NULL DEFAULT 0,
	peak_5m_burn_pct REAL NOT NULL DEFAULT 0,
	peak_1h_burn_pct REAL NOT NULL DEFAULT 0,
	time_to_first_floor_hr REAL NOT NULL DEFAULT 0,
	pace_area_error REAL NOT NULL DEFAULT 0,
	sample_count INTEGER NOT NULL DEFAULT 0,
	created_at_ns INTEGER NOT NULL
);
CREATE TABLE jev_quota_burn_ticks (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	bucket_id TEXT NOT NULL DEFAULT '',
	ts_ns INTEGER NOT NULL,
	remaining_pct REAL NOT NULL DEFAULT 0,
	total_delta_pct REAL NOT NULL DEFAULT 0,
	total_delta_wtu_est REAL NOT NULL DEFAULT 0,
	nectere_worker_wtu_delta REAL NOT NULL DEFAULT 0,
	nectere_verifier_wtu_delta REAL NOT NULL DEFAULT 0,
	nectere_coordinator_wtu_delta REAL NOT NULL DEFAULT 0,
	unattributed_external_delta REAL NOT NULL DEFAULT 0,
	active_workers INTEGER NOT NULL DEFAULT 0,
	active_verifiers INTEGER NOT NULL DEFAULT 0,
	active_coordinators INTEGER NOT NULL DEFAULT 0,
	created_at_ns INTEGER NOT NULL
);`
	if _, err := st.writeDB.ExecContext(ctx, legacyDDL); err != nil {
		t.Fatalf("create legacy tables: %v", err)
	}
	if _, err := st.writeDB.ExecContext(ctx, `
		INSERT INTO jev_quota_cycle_summaries (
			bucket_id, family, cycle_start_ns, cycle_end_ns, expired_unused_pct, reset_to_pct, sample_count, created_at_ns
		) VALUES ('synthBucketLegacy', 'google', 100, 500, 14.2, 100.0, 25, 501)
	`); err != nil {
		t.Fatalf("insert legacy cycle row: %v", err)
	}
	if _, err := st.writeDB.ExecContext(ctx, `
		INSERT INTO jev_quota_burn_ticks (
			bucket_id, ts_ns, remaining_pct, total_delta_pct, total_delta_wtu_est, created_at_ns
		) VALUES ('synthBucketLegacy', 600, 88.0, -2.0, 1.5, 600)
	`); err != nil {
		t.Fatalf("insert legacy burn tick row: %v", err)
	}

	// Reading via Store triggers safe ALTER TABLE migrations + v2 schema creation.
	cycles, err := st.ListQuotaCycleSummaries(ctx, QuotaCycleFilter{BucketID: "synthBucketLegacy"})
	if err != nil || len(cycles) != 1 {
		t.Fatalf("post-migration ListQuotaCycleSummaries: len=%d err=%v", len(cycles), err)
	}
	if cycles[0].ExpiredUnusedPct != 14.2 || cycles[0].ScopeKey != "" || cycles[0].PrevResetAtNs != 0 || cycles[0].SkippedEpochs != 0 {
		t.Fatalf("unexpected legacy cycle defaults: %+v", cycles[0])
	}

	ticks, err := st.ListQuotaBurnTicks(ctx, QuotaBurnFilter{BucketID: "synthBucketLegacy"})
	if err != nil || len(ticks) != 1 {
		t.Fatalf("post-migration ListQuotaBurnTicks: len=%d err=%v", len(ticks), err)
	}
	if ticks[0].RemainingPct != 88.0 || ticks[0].Unit != "" || ticks[0].SignedResidual != 0 || ticks[0].ExecutingMembers != 0 {
		t.Fatalf("unexpected legacy burn tick defaults: %+v", ticks[0])
	}

	// Re-running column migration directly (bypassing sync.Map cache) must be idempotent.
	if err := st.ensureQuotaTelemetryColumns(ctx); err != nil {
		t.Fatalf("idempotent ensureQuotaTelemetryColumns: %v", err)
	}

	// Writing new v1 + v2 records on top of migrated legacy DB succeeds cleanly.
	inserted, err := st.RecordQuotaCycleSummaryIdempotent(ctx, QuotaCycleSummary{
		BucketID: "synthBucketLegacy", Family: "google", ScopeKey: "host-a",
		CycleStartNs: 500, CycleEndNs: 900, PrevResetAtNs: 900, ObservedRolloverNs: 905,
		EvidenceSource: "anchor_advance", Confidence: "confirmed", Unit: "calls",
		Capacity: 250, CoveragePct: 99.0, SampleAgeSec: 3.5, CreatedAtNs: 910,
	})
	if err != nil || !inserted {
		t.Fatalf("RecordQuotaCycleSummaryIdempotent after migration: inserted=%v err=%v", inserted, err)
	}
	if err := st.RecordQuotaBurnTick(ctx, QuotaBurnTick{
		BucketID: "synthBucketLegacy", TsNs: 950, Unit: "calls",
		KnownLocalDelta: 4.0, SignedResidual: -0.5, PendingMembers: 1, ExecutingMembers: 2,
		CoveragePct: 92.0, CreatedAtNs: 950,
	}); err != nil {
		t.Fatalf("RecordQuotaBurnTick after migration: %v", err)
	}
}

func TestQuotaTelemetryV2_IdempotentCycleCloseAndCursors(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	// Missing bucket_id returns validation error without incrementing WriteErrors.
	if ins, err := st.RecordQuotaCycleSummaryIdempotent(ctx, QuotaCycleSummary{ScopeKey: "s1"}); err == nil || ins {
		t.Fatalf("expected error for missing bucket_id, got ins=%v err=%v", ins, err)
	}
	if err := st.UpsertQuotaCycleCursor(ctx, QuotaCycleCursor{ScopeKey: "s1"}); err == nil {
		t.Fatal("expected error for cursor missing bucket_id")
	}
	if got := st.QuotaTelemetryStoreStats().WriteErrors; got != 0 {
		t.Fatalf("validation errors must not count as SQLite WriteErrors, got %d", got)
	}

	// Pre-seed reliable anchor via UpsertQuotaCycleCursor.
	if err := st.UpsertQuotaCycleCursor(ctx, QuotaCycleCursor{
		ScopeKey: "scope-1", BucketID: "synthBucket3P",
		LastReliableRemPct: 88.98, LastReliableResetNs: 1000,
		LastProviderEpoch: "pe-1", LastObservedNs: 950, UpdatedAtNs: 950,
	}); err != nil {
		t.Fatalf("UpsertQuotaCycleCursor seed: %v", err)
	}

	// First close inserts summary + updates closed cursor while preserving reliable anchor fields.
	cs1 := QuotaCycleSummary{
		BucketID: "synthBucket3P", Family: "anthropic", ScopeKey: "scope-1",
		CycleStartNs: 500, CycleEndNs: 1000, PrevResetAtNs: 1000, ObservedRolloverNs: 1010,
		EvidenceSource: "anchor_advance", Confidence: "confirmed", Unit: "WTU",
		Capacity: 1000, CoveragePct: 97.5, SampleAgeSec: 8.0,
		ExpiredUnusedPct: 11.02, ResetToPct: 100.0, SampleCount: 40, CreatedAtNs: 1015,
	}
	ins1, err := st.RecordQuotaCycleSummaryIdempotent(ctx, cs1)
	if err != nil || !ins1 {
		t.Fatalf("first RecordQuotaCycleSummaryIdempotent = (%v, %v)", ins1, err)
	}

	// Duplicate close of same epoch (even with different non-key fields) is a clean no-op.
	cs1Dup := cs1
	cs1Dup.ExpiredUnusedPct = 99.0
	insDup, err := st.RecordQuotaCycleSummaryIdempotent(ctx, cs1Dup)
	if err != nil || insDup {
		t.Fatalf("duplicate RecordQuotaCycleSummaryIdempotent = (%v, %v), want (false, nil)", insDup, err)
	}

	// Older epoch (PrevResetAtNs < LastClosedResetNs) is also suppressed.
	csOld := cs1
	csOld.PrevResetAtNs = 800
	csOld.EpochKey = ""
	insOld, err := st.RecordQuotaCycleSummaryIdempotent(ctx, csOld)
	if err != nil || insOld {
		t.Fatalf("stale epoch RecordQuotaCycleSummaryIdempotent = (%v, %v), want (false, nil)", insOld, err)
	}

	// Interrupted write (canceled ctx) leaves state unchanged and increments WriteErrors.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	cs2 := cs1
	cs2.PrevResetAtNs = 2000
	cs2.ObservedRolloverNs = 2005
	cs2.EpochKey = ""
	if insErr, err := st.RecordQuotaCycleSummaryIdempotent(canceledCtx, cs2); err == nil || insErr {
		t.Fatalf("expected canceled ctx error, got (%v, %v)", insErr, err)
	}
	if got := st.QuotaTelemetryStoreStats().WriteErrors; got != 1 {
		t.Fatalf("expected WriteErrors=1 after failed tx, got %d", got)
	}

	// Retry cs2 succeeds once.
	ins2, err := st.RecordQuotaCycleSummaryIdempotent(ctx, cs2)
	if err != nil || !ins2 {
		t.Fatalf("retry cs2 RecordQuotaCycleSummaryIdempotent = (%v, %v)", ins2, err)
	}

	// Verify cursors persisted and reliable anchor preserved, plus poll upsert preserves closed cursor.
	cursors, err := st.LoadQuotaCycleCursors(ctx, "scope-1")
	if err != nil || len(cursors) != 1 {
		t.Fatalf("LoadQuotaCycleCursors: %+v err=%v", cursors, err)
	}
	if cursors[0].LastClosedEpochKey != "scope-1|synthBucket3P|2000" || cursors[0].LastClosedResetNs != 2000 ||
		cursors[0].LastReliableRemPct != 88.98 || cursors[0].LastProviderEpoch != "pe-1" {
		t.Fatalf("unexpected cursor state: %+v", cursors[0])
	}

	if err := st.UpsertQuotaCycleCursor(ctx, QuotaCycleCursor{
		ScopeKey: "scope-1", BucketID: "synthBucket3P",
		LastReliableRemPct: 0.0, LastReliableResetNs: 3000,
		LastProviderEpoch: "pe-2", LastObservedNs: 2500, UpdatedAtNs: 2500,
	}); err != nil {
		t.Fatalf("UpsertQuotaCycleCursor poll update: %v", err)
	}
	allCursors, err := st.LoadQuotaCycleCursors(ctx, "")
	if err != nil || len(allCursors) != 1 || allCursors[0].LastClosedEpochKey != "scope-1|synthBucket3P|2000" ||
		allCursors[0].LastReliableRemPct != 0.0 || allCursors[0].LastProviderEpoch != "pe-2" {
		t.Fatalf("poll upsert clobbered or failed: %+v err=%v", allCursors, err)
	}

	summaries, err := st.ListQuotaCycleSummaries(ctx, QuotaCycleFilter{ScopeKey: "scope-1"})
	if err != nil || len(summaries) != 2 {
		t.Fatalf("expected 2 summaries for scope-1, got %d err=%v", len(summaries), err)
	}
}

func TestQuotaTelemetryV2_CycleCloseScopeAndBucketIsolation(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	// Two distinct scopes sharing the exact same provider epoch key ("e1") and bucket ("synthBucketX"),
	// plus a second bucket ("synthBucketY") in scope A sharing "e1": each (scope_key, bucket_id, epoch_key)
	// tuple must insert independently once and deduplicate on repeated closes.
	cases := []struct {
		scope  string
		bucket string
		epoch  string
		endNs  int64
	}{
		{scope: "scope-A", bucket: "synthBucketX", epoch: "e1", endNs: 1000},
		{scope: "scope-B", bucket: "synthBucketX", epoch: "e1", endNs: 1000},
		{scope: "scope-A", bucket: "synthBucketY", epoch: "e1", endNs: 1000},
	}

	for _, tc := range cases {
		cs := QuotaCycleSummary{
			ScopeKey:           tc.scope,
			BucketID:           tc.bucket,
			Family:             "google",
			EpochKey:           tc.epoch,
			CycleStartNs:       500,
			CycleEndNs:         tc.endNs,
			PrevResetAtNs:      tc.endNs,
			ObservedRolloverNs: tc.endNs + 5,
			EvidenceSource:     "provider_epoch",
			Confidence:         "confirmed",
			Unit:               "calls",
			CreatedAtNs:        tc.endNs + 10,
		}
		ins, err := st.RecordQuotaCycleSummaryIdempotent(ctx, cs)
		if err != nil || !ins {
			t.Fatalf("first close (%s,%s,%s) = (%v, %v), want (true, nil)", tc.scope, tc.bucket, tc.epoch, ins, err)
		}
	}

	// Repeat every close; each must deduplicate cleanly.
	for _, tc := range cases {
		cs := QuotaCycleSummary{
			ScopeKey:           tc.scope,
			BucketID:           tc.bucket,
			Family:             "google",
			EpochKey:           tc.epoch,
			CycleStartNs:       500,
			CycleEndNs:         tc.endNs,
			PrevResetAtNs:      tc.endNs,
			ObservedRolloverNs: tc.endNs + 5,
			EvidenceSource:     "provider_epoch",
			Confidence:         "confirmed",
			Unit:               "calls",
			CreatedAtNs:        tc.endNs + 20,
		}
		ins, err := st.RecordQuotaCycleSummaryIdempotent(ctx, cs)
		if err != nil || ins {
			t.Fatalf("repeat close (%s,%s,%s) = (%v, %v), want (false, nil)", tc.scope, tc.bucket, tc.epoch, ins, err)
		}
	}

	// Advance scope-A/synthBucketX to e2, then retry e1 (PrevResetAtNs=0 so cursor check falls through
	// to the summary tuple check) — must still deduplicate e1 for scope-A without affecting scope-B.
	if ins, err := st.RecordQuotaCycleSummaryIdempotent(ctx, QuotaCycleSummary{
		ScopeKey: "scope-A", BucketID: "synthBucketX", EpochKey: "e2",
		CycleStartNs: 1000, CycleEndNs: 2000, PrevResetAtNs: 2000, CreatedAtNs: 2010,
	}); err != nil || !ins {
		t.Fatalf("scope-A e2 close = (%v, %v), want (true, nil)", ins, err)
	}
	if ins, err := st.RecordQuotaCycleSummaryIdempotent(ctx, QuotaCycleSummary{
		ScopeKey: "scope-A", BucketID: "synthBucketX", EpochKey: "e1",
		CycleStartNs: 500, CycleEndNs: 1000, PrevResetAtNs: 0, CreatedAtNs: 2020,
	}); err != nil || ins {
		t.Fatalf("scope-A historical e1 retry = (%v, %v), want (false, nil)", ins, err)
	}
	if ins, err := st.RecordQuotaCycleSummaryIdempotent(ctx, QuotaCycleSummary{
		ScopeKey: "scope-B", BucketID: "synthBucketX", EpochKey: "e2",
		CycleStartNs: 1000, CycleEndNs: 2000, PrevResetAtNs: 2000, CreatedAtNs: 2030,
	}); err != nil || !ins {
		t.Fatalf("scope-B e2 close (sharing e2 with scope-A) = (%v, %v), want (true, nil)", ins, err)
	}

	allA, err := st.ListQuotaCycleSummaries(ctx, QuotaCycleFilter{ScopeKey: "scope-A"})
	if err != nil || len(allA) != 3 {
		t.Fatalf("expected 3 summaries for scope-A (X:e1, Y:e1, X:e2), got len=%d err=%v", len(allA), err)
	}
	allB, err := st.ListQuotaCycleSummaries(ctx, QuotaCycleFilter{ScopeKey: "scope-B"})
	if err != nil || len(allB) != 2 {
		t.Fatalf("expected 2 summaries for scope-B (X:e1, X:e2), got len=%d err=%v", len(allB), err)
	}
	cursorsA, err := st.LoadQuotaCycleCursors(ctx, "scope-A")
	if err != nil || len(cursorsA) != 2 {
		t.Fatalf("expected 2 cursors for scope-A, got %+v err=%v", cursorsA, err)
	}
	cursorsB, err := st.LoadQuotaCycleCursors(ctx, "scope-B")
	if err != nil || len(cursorsB) != 1 || cursorsB[0].LastClosedEpochKey != "e2" {
		t.Fatalf("expected 1 cursor (e2) for scope-B, got %+v err=%v", cursorsB, err)
	}
}

func TestQuotaTelemetryV2_UsageSegmentsRouteTracesAnd429Events(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	// 1. UsageSegments: validation + INSERT OR IGNORE + filters + uint64 clamp.
	if err := st.RecordUsageSegment(ctx, UsageSegment{SwarmID: "s1"}); err == nil {
		t.Fatal("expected error for missing segment_id")
	}
	seg1 := UsageSegment{
		SegmentID: "seg-1", ScopeKey: "scope-1", SwarmID: "swm-1", TaskName: "t1",
		MemberName: "w-1", RoleGroup: "worker", ConvID: "conv-1",
		UsageEpoch: 2, AttemptGen: 1, ModelEnum: "MODEL_SYNTH_PRO_NEXT", ModelLabel: "pro-next",
		BucketID: "google-pro", Unit: "calls", StartedAtNs: 1000, EndedAtNs: 2000,
		CloseReason: "model_switch", InputTokens: 12000, OutputTokens: 3000, CacheReadTokens: 8000,
		ModelCalls: 4, CallsValid: true, WTUWeight: 1.5, WTUEst: 22.5, WTUValid: true,
		CrossesReset: false, InvalidityReason: "", CreatedAtNs: 2005,
	}
	if err := st.RecordUsageSegment(ctx, seg1); err != nil {
		t.Fatalf("RecordUsageSegment: %v", err)
	}
	// Duplicate segment_id is ignored (immutable).
	seg1Dup := seg1
	seg1Dup.ModelCalls = 999
	if err := st.RecordUsageSegment(ctx, seg1Dup); err != nil {
		t.Fatalf("RecordUsageSegment duplicate: %v", err)
	}
	seg2 := UsageSegment{
		SegmentID: "seg-2", ScopeKey: "scope-1", SwarmID: "swm-1", TaskName: "t1",
		MemberName: "ver-1", RoleGroup: "verifier", ConvID: "conv-2",
		UsageEpoch: 1, AttemptGen: 1, ModelEnum: "MODEL_SYNTH_FLASH_NEXT", ModelLabel: "flash-next",
		BucketID: "google-flash", Unit: "calls", StartedAtNs: 2100, EndedAtNs: 2500,
		CloseReason: "review", InputTokens: 5000, OutputTokens: 500,
		ModelCalls: 1, CallsValid: true, WTUWeight: 0.0, WTUEst: 0.0, WTUValid: true,
		CrossesReset: true, InvalidityReason: "crosses_reset", CreatedAtNs: 2505,
	}
	if err := st.RecordUsageSegment(ctx, seg2); err != nil {
		t.Fatalf("RecordUsageSegment seg2: %v", err)
	}
	segs, err := st.ListUsageSegments(ctx, UsageSegmentFilter{SwarmID: "swm-1"})
	if err != nil || len(segs) != 2 {
		t.Fatalf("ListUsageSegments len=%d err=%v", len(segs), err)
	}
	if segs[0].SegmentID != "seg-2" || !segs[0].CrossesReset || segs[0].InvalidityReason != "crosses_reset" || segs[0].SchemaVersion != 1 {
		t.Fatalf("seg-2 mismatch: %+v", segs[0])
	}
	if segs[1].SegmentID != "seg-1" || segs[1].ModelCalls != 4 || segs[1].InputTokens != 12000 || segs[1].CacheReadTokens != 8000 {
		t.Fatalf("seg-1 immutability/round-trip mismatch: %+v", segs[1])
	}
	if flt, err := st.ListUsageSegments(ctx, UsageSegmentFilter{RoleGroup: "worker", CloseReason: "model_switch", SinceNs: 2000, UntilNs: 2100}); err != nil || len(flt) != 1 || flt[0].SegmentID != "seg-1" {
		t.Fatalf("UsageSegment filter mismatch: %+v err=%v", flt, err)
	}

	// 2. RouteTrace CRUD + immutability + partial UpdateRouteTraceOutcome.
	if err := st.RecordRouteTrace(ctx, RouteTrace{SwarmID: "swm-1"}); err == nil {
		t.Fatal("expected error for missing decision_id")
	}
	if err := st.UpdateRouteTraceOutcome(ctx, "", "m", "b", "ok"); err == nil {
		t.Fatal("expected error for UpdateRouteTraceOutcome missing decision_id")
	}
	rt := RouteTrace{
		DecisionID: "dec-1", SwarmID: "swm-1", TaskName: "t1", MemberName: "w-1",
		EntryPoint: "spawn", Provisional: true, Role: "worker",
		DeclaredCostTier: "standard", EffectiveCostTier: "complex",
		MemberRank: 3, ReadOnly: false, OwnedPathsCount: 2, DistinctPkgs: 1,
		Generation: 1, WorkerWidth: 3, GraphDifficultyPrior: 2,
		PreArbiterProfile: "p1", PostArbiterProfile: "p2", PostRuleProfile: "p3",
		EffectiveRankFloor: 2, RankFloorReason: "soft_floor",
		CurrentModel: "pro-next", BaselineModel: "pro-next", BaselineBucket: "google-pro", BaselineOperator: "cascade",
		ShadowModel: "flash-next", ShadowBucket: "google-flash", ShadowReason: "stranded_window", ShadowDiffers: true,
		EligibleCandidatesJSON: `["pro-next","flash-next"]`, RejectedCandidatesJSON: `[]`, BucketsJSON: `{"google-pro":70}`,
		QueueReady: 2, QueueBlocked: 1, QueueStalled: 0, QueueIneligible: 0,
		ExperimentID: "exp-1", AssignedArm: "control", FlagActuallyRead: true,
		RuntimeRev: "rev-1", ProfileSHA256: "profsha", ScheduleSHA256: "schedsha",
		SpecialistIDs: "sp-1", OptimizerSeq: 42, ResolvedFlagsJSON: `{"shadow":false}`,
		OutcomeStatus: "pending", CreatedAtNs: 3000,
	}
	if err := st.RecordRouteTrace(ctx, rt); err != nil {
		t.Fatalf("RecordRouteTrace: %v", err)
	}
	// Duplicate DecisionID must be ignored (immutable).
	rtMut := rt
	rtMut.BaselineModel = "mutated"
	if err := st.RecordRouteTrace(ctx, rtMut); err != nil {
		t.Fatalf("RecordRouteTrace duplicate: %v", err)
	}

	// Partial outcome update 1: populate first call without erasing outcome_status.
	if err := st.UpdateRouteTraceOutcome(ctx, "dec-1", "pro-next", "google-pro", ""); err != nil {
		t.Fatalf("UpdateRouteTraceOutcome call: %v", err)
	}
	// Partial outcome update 2: update outcome_status without erasing first_call_model/bucket.
	if err := st.UpdateRouteTraceOutcome(ctx, "dec-1", "", "", "accepted"); err != nil {
		t.Fatalf("UpdateRouteTraceOutcome status: %v", err)
	}

	traces, err := st.ListRouteTraces(ctx, RouteTraceFilter{ShadowDiffersOnly: true, EntryPoint: "spawn"})
	if err != nil || len(traces) != 1 {
		t.Fatalf("ListRouteTraces len=%d err=%v", len(traces), err)
	}
	gotRT := traces[0]
	if gotRT.BaselineModel != "pro-next" || gotRT.ShadowModel != "flash-next" || !gotRT.ShadowDiffers ||
		!gotRT.Provisional || !gotRT.FlagActuallyRead || gotRT.OptimizerSeq != 42 ||
		gotRT.FirstCallModel != "pro-next" || gotRT.FirstCallBucket != "google-pro" || gotRT.OutcomeStatus != "accepted" {
		t.Fatalf("RouteTrace mismatch: %+v", gotRT)
	}

	// 3. Quota429Event CRUD + NaN sanitization + filters.
	if err := st.RecordQuota429Event(ctx, Quota429Event{
		BucketID: "anthropic-3p", Family: "anthropic", BucketPct: math.NaN(),
		SwarmID: "swm-1", TaskName: "t1", MemberName: "w-1", ModelID: "anthropic-3p-low", CreatedAtNs: 4000,
	}); err != nil {
		t.Fatalf("RecordQuota429Event 1: %v", err)
	}
	if err := st.RecordQuota429Event(ctx, Quota429Event{
		BucketID: "google-pro", Family: "google", BucketPct: 12.5,
		SwarmID: "swm-2", TaskName: "t2", MemberName: "w-2", ModelID: "pro-next", CreatedAtNs: 5000,
	}); err != nil {
		t.Fatalf("RecordQuota429Event 2: %v", err)
	}
	ev429, err := st.ListQuota429Events(ctx, Quota429Filter{BucketID: "anthropic-3p"})
	if err != nil || len(ev429) != 1 || ev429[0].BucketPct != -1 || ev429[0].ModelID != "anthropic-3p-low" {
		t.Fatalf("ListQuota429Events mismatch: %+v err=%v", ev429, err)
	}
	evRecent, err := st.ListQuota429Events(ctx, Quota429Filter{SinceNs: 4500, Limit: 5})
	if err != nil || len(evRecent) != 1 || evRecent[0].BucketID != "google-pro" {
		t.Fatalf("ListQuota429Events since filter: %+v err=%v", evRecent, err)
	}
}

func TestQuotaTelemetryV2_WriteErrorCounterAndConcurrencyRace(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	// Concurrently exercise all new v2 write & read APIs under -race, plus
	// verify 16 goroutines racing RecordQuotaCycleSummaryIdempotent on the exact
	// same epoch produce exactly one inserted row.
	var (
		wg               sync.WaitGroup
		sameEpochInserts atomic.Int64
	)
	for i := range 16 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ins, err := st.RecordQuotaCycleSummaryIdempotent(ctx, QuotaCycleSummary{
				BucketID: "synthBucketSameEpoch", ScopeKey: "scope-race-same",
				PrevResetAtNs: 5555, CycleStartNs: 5000, CycleEndNs: 5555,
				EvidenceSource: "anchor_advance", Confidence: "confirmed", Unit: "WTU",
			})
			if err == nil && ins {
				sameEpochInserts.Add(1)
			}
		}(i)
	}
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, _ = st.RecordQuotaCycleSummaryIdempotent(ctx, QuotaCycleSummary{
				BucketID: "synthBucketRace", ScopeKey: fmt.Sprintf("scope-%d", idx%2),
				PrevResetAtNs: int64(1000 + idx), CycleStartNs: 500, CycleEndNs: int64(1000 + idx),
				EvidenceSource: "anchor_advance", Confidence: "confirmed", Unit: "calls",
			})
			_ = st.UpsertQuotaCycleCursor(ctx, QuotaCycleCursor{
				ScopeKey: fmt.Sprintf("scope-%d", idx%2), BucketID: "synthBucketRace",
				LastReliableRemPct: float64(50 + idx), LastReliableResetNs: int64(2000 + idx),
			})
			_ = st.RecordUsageSegment(ctx, UsageSegment{
				SegmentID: fmt.Sprintf("seg-race-%d", idx), SwarmID: "race",
				BucketID: "synthBucketRace", Unit: "calls", ModelCalls: idx + 1, CallsValid: true,
			})
			_ = st.RecordRouteTrace(ctx, RouteTrace{
				DecisionID: fmt.Sprintf("dec-race-%d", idx), SwarmID: "race",
				EntryPoint: "next_ready", BaselineModel: "flash-next",
			})
			_ = st.UpdateRouteTraceOutcome(ctx, fmt.Sprintf("dec-race-%d", idx), "flash-next", "synthBucketRace", "accepted")
			_ = st.RecordQuota429Event(ctx, Quota429Event{
				BucketID: "synthBucketRace", SwarmID: "race", BucketPct: 10.0, ModelID: "flash-next",
			})
			_, _ = st.LoadQuotaCycleCursors(ctx, "")
			_, _ = st.ListUsageSegments(ctx, UsageSegmentFilter{SwarmID: "race"})
			_, _ = st.ListRouteTraces(ctx, RouteTraceFilter{SwarmID: "race"})
			_, _ = st.ListQuota429Events(ctx, Quota429Filter{SwarmID: "race"})
			_ = st.QuotaTelemetryStoreStats()
		}(i)
	}
	wg.Wait()

	if got := sameEpochInserts.Load(); got != 1 {
		t.Fatalf("expected exactly 1 insert across 16 concurrent identical epoch closes, got %d", got)
	}
	sameRows, err := st.ListQuotaCycleSummaries(ctx, QuotaCycleFilter{ScopeKey: "scope-race-same", BucketID: "synthBucketSameEpoch"})
	if err != nil || len(sameRows) != 1 {
		t.Fatalf("expected 1 persisted row for scope-race-same, got len=%d err=%v", len(sameRows), err)
	}

	if got := st.QuotaTelemetryStoreStats().WriteErrors; got != 0 {
		t.Fatalf("expected WriteErrors=0 after healthy concurrent ops, got %d", got)
	}

	// Trigger SQLite write errors via PRAGMA query_only=ON and verify atomic counter increments.
	if _, err := st.writeDB.ExecContext(ctx, `PRAGMA query_only = ON`); err != nil {
		t.Fatalf("enable query_only: %v", err)
	}
	if err := st.RecordUsageSegment(ctx, UsageSegment{SegmentID: "seg-ro"}); err == nil {
		t.Fatal("expected write error under query_only=ON for RecordUsageSegment")
	}
	if err := st.RecordRouteTrace(ctx, RouteTrace{DecisionID: "dec-ro", EntryPoint: "spawn"}); err == nil {
		t.Fatal("expected write error under query_only=ON for RecordRouteTrace")
	}
	if err := st.UpdateRouteTraceOutcome(ctx, "dec-race-0", "pro-next", "google-pro", "failed"); err == nil {
		t.Fatal("expected write error under query_only=ON for UpdateRouteTraceOutcome")
	}
	if err := st.RecordQuota429Event(ctx, Quota429Event{BucketID: "synthBucketRace"}); err == nil {
		t.Fatal("expected write error under query_only=ON for RecordQuota429Event")
	}
	if err := st.UpsertQuotaCycleCursor(ctx, QuotaCycleCursor{ScopeKey: "s", BucketID: "b"}); err == nil {
		t.Fatal("expected write error under query_only=ON for UpsertQuotaCycleCursor")
	}
	if _, err := st.RecordQuotaCycleSummaryIdempotent(ctx, QuotaCycleSummary{BucketID: "b", PrevResetAtNs: 9999}); err == nil {
		t.Fatal("expected write error under query_only=ON for RecordQuotaCycleSummaryIdempotent")
	}
	if got := st.QuotaTelemetryStoreStats().WriteErrors; got != 6 {
		t.Fatalf("expected WriteErrors=6 after 6 failed SQLite writes, got %d", got)
	}

	// Closed store also returns error and increments WriteErrors (and stats remain readable post-Close).
	if _, err := st.writeDB.ExecContext(ctx, `PRAGMA query_only = OFF`); err != nil {
		t.Fatalf("disable query_only: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := st.RecordQuota429Event(ctx, Quota429Event{BucketID: "b"}); !errors.Is(err, errNilStore) {
		t.Fatalf("expected errNilStore after Close, got %v", err)
	}
	if got := st.QuotaTelemetryStoreStats().WriteErrors; got != 7 {
		t.Fatalf("expected WriteErrors=7 after post-Close write, got %d", got)
	}
	var nilStore *Store
	if got := nilStore.QuotaTelemetryStoreStats().WriteErrors; got != 0 {
		t.Fatalf("expected nil store WriteErrors=0, got %d", got)
	}
}

func TestQuotaTelemetryV2_Uint64BoundaryRoundTrip(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	const (
		uMaxInt64      uint64 = math.MaxInt64
		uMaxInt64Plus1 uint64 = uint64(math.MaxInt64) + 1 // 1<<63
		uMaxUint64     uint64 = math.MaxUint64
	)

	// 1. RouteTrace Generation and OptimizerSeq must round-trip losslessly and stay
	// strictly distinct across 0, MaxInt64, MaxInt64+1 (1<<63), and MaxUint64.
	rtCases := []struct {
		id     string
		gen    uint64
		optSeq uint64
		ts     int64
	}{
		{id: "dec-u64-zero", gen: 0, optSeq: 0, ts: 1001},
		{id: "dec-u64-maxint64", gen: uMaxInt64, optSeq: uMaxInt64, ts: 1002},
		{id: "dec-u64-highbit", gen: uMaxInt64Plus1, optSeq: uMaxInt64Plus1, ts: 1003},
		{id: "dec-u64-maxuint64", gen: uMaxInt64Plus1, optSeq: uMaxUint64, ts: 1004},
	}
	for _, tc := range rtCases {
		if err := st.RecordRouteTrace(ctx, RouteTrace{
			DecisionID:   tc.id,
			SwarmID:      "swm-u64",
			EntryPoint:   "spawn",
			Generation:   tc.gen,
			OptimizerSeq: tc.optSeq,
			CreatedAtNs:  tc.ts,
		}); err != nil {
			t.Fatalf("RecordRouteTrace(%s): %v", tc.id, err)
		}
	}

	traces, err := st.ListRouteTraces(ctx, RouteTraceFilter{SwarmID: "swm-u64"})
	if err != nil || len(traces) != len(rtCases) {
		t.Fatalf("ListRouteTraces(swm-u64): len=%d err=%v", len(traces), err)
	}
	traceByID := make(map[string]RouteTrace, len(traces))
	for _, tr := range traces {
		traceByID[tr.DecisionID] = tr
	}
	for _, tc := range rtCases {
		got, ok := traceByID[tc.id]
		if !ok {
			t.Fatalf("missing RouteTrace %s", tc.id)
		}
		if got.Generation != tc.gen || got.OptimizerSeq != tc.optSeq {
			t.Fatalf("RouteTrace %s uint64 mismatch: got (gen=%d, optSeq=%d), want (gen=%d, optSeq=%d)",
				tc.id, got.Generation, got.OptimizerSeq, tc.gen, tc.optSeq)
		}
	}
	if traceByID["dec-u64-maxint64"].Generation == traceByID["dec-u64-highbit"].Generation {
		t.Fatal("MaxInt64 and MaxInt64+1 Generation collided")
	}
	if traceByID["dec-u64-maxint64"].OptimizerSeq == traceByID["dec-u64-maxuint64"].OptimizerSeq {
		t.Fatal("MaxInt64 and MaxUint64 OptimizerSeq collided")
	}

	// 2. UsageSegment AttemptGen and token counters sharing the same uint64 codec
	// must also round-trip losslessly across MaxInt64, MaxInt64+1 (1<<63), and MaxUint64.
	segCases := []struct {
		id    string
		gen   uint64
		in    uint64
		out   uint64
		cache uint64
		ts    int64
	}{
		{id: "seg-u64-zero", gen: 0, in: 0, out: 0, cache: 0, ts: 2001},
		{id: "seg-u64-maxint64", gen: uMaxInt64, in: uMaxInt64, out: uMaxInt64, cache: uMaxInt64, ts: 2002},
		{id: "seg-u64-highbit", gen: uMaxInt64Plus1, in: uMaxInt64Plus1, out: uMaxInt64Plus1, cache: uMaxInt64Plus1, ts: 2003},
		{id: "seg-u64-maxuint64", gen: uMaxUint64, in: uMaxUint64, out: uMaxInt64Plus1, cache: uMaxInt64, ts: 2004},
	}
	for _, tc := range segCases {
		if err := st.RecordUsageSegment(ctx, UsageSegment{
			SegmentID:       tc.id,
			SwarmID:         "swm-u64",
			BucketID:        "synthBucketU64",
			Unit:            "WTU",
			AttemptGen:      tc.gen,
			InputTokens:     tc.in,
			OutputTokens:    tc.out,
			CacheReadTokens: tc.cache,
			CreatedAtNs:     tc.ts,
		}); err != nil {
			t.Fatalf("RecordUsageSegment(%s): %v", tc.id, err)
		}
	}

	segs, err := st.ListUsageSegments(ctx, UsageSegmentFilter{SwarmID: "swm-u64"})
	if err != nil || len(segs) != len(segCases) {
		t.Fatalf("ListUsageSegments(swm-u64): len=%d err=%v", len(segs), err)
	}
	segByID := make(map[string]UsageSegment, len(segs))
	for _, s := range segs {
		segByID[s.SegmentID] = s
	}
	for _, tc := range segCases {
		got, ok := segByID[tc.id]
		if !ok {
			t.Fatalf("missing UsageSegment %s", tc.id)
		}
		if got.AttemptGen != tc.gen || got.InputTokens != tc.in || got.OutputTokens != tc.out || got.CacheReadTokens != tc.cache {
			t.Fatalf("UsageSegment %s uint64 mismatch: got (%d,%d,%d,%d), want (%d,%d,%d,%d)",
				tc.id, got.AttemptGen, got.InputTokens, got.OutputTokens, got.CacheReadTokens,
				tc.gen, tc.in, tc.out, tc.cache)
		}
	}
	if segByID["seg-u64-maxint64"].InputTokens == segByID["seg-u64-highbit"].InputTokens {
		t.Fatal("MaxInt64 and MaxInt64+1 InputTokens collided")
	}
	if segByID["seg-u64-maxint64"].AttemptGen == segByID["seg-u64-maxuint64"].AttemptGen {
		t.Fatal("MaxInt64 and MaxUint64 AttemptGen collided")
	}
}
