package decisions

import (
	"context"
	"errors"
	"go/parser"
	"go/token"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestScheduledWakes_NoSQLiteImportAndStructLayout(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "scheduled_wakes.go", nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("parse scheduled_wakes.go: %v", err)
	}
	for _, imp := range file.Imports {
		p := strings.ToLower(strings.Trim(imp.Path.Value, `"`))
		if strings.Contains(p, "sqlite") {
			t.Fatalf("production file scheduled_wakes.go must not import sqlite driver %q", p)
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
		{"ScheduledWake", reflect.TypeOf(ScheduledWake{})},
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

func TestComputeNextCronTime_ValidAndEdgeCases(t *testing.T) {
	cases := []struct {
		name  string
		expr  string
		after time.Time
		want  time.Time
	}{
		{
			name:  "every_minute_strictly_after_exact",
			expr:  "* * * * *",
			after: time.Date(2026, 6, 15, 10, 30, 0, 0, time.UTC),
			want:  time.Date(2026, 6, 15, 10, 31, 0, 0, time.UTC),
		},
		{
			name:  "every_minute_truncates_seconds",
			expr:  "* * * * *",
			after: time.Date(2026, 6, 15, 10, 30, 45, 500, time.UTC),
			want:  time.Date(2026, 6, 15, 10, 31, 0, 0, time.UTC),
		},
		{
			name:  "step_15_minutes",
			expr:  "*/15 * * * *",
			after: time.Date(2026, 6, 15, 10, 15, 0, 0, time.UTC),
			want:  time.Date(2026, 6, 15, 10, 30, 0, 0, time.UTC),
		},
		{
			name:  "range_with_step_and_list",
			expr:  "5-25/10,40 9,17 * * 1-5",
			after: time.Date(2026, 6, 15, 9, 15, 0, 0, time.UTC), // Monday
			want:  time.Date(2026, 6, 15, 9, 25, 0, 0, time.UTC),
		},
		{
			name:  "single_value_with_step",
			expr:  "5/20 * * * *",
			after: time.Date(2026, 6, 15, 10, 26, 0, 0, time.UTC),
			want:  time.Date(2026, 6, 15, 10, 45, 0, 0, time.UTC),
		},
		{
			name:  "dow_7_equals_sunday_0",
			expr:  "0 12 * * 7",
			after: time.Date(2026, 6, 15, 10, 0, 0, 0, time.UTC), // Monday
			want:  time.Date(2026, 6, 21, 12, 0, 0, 0, time.UTC), // Sunday
		},
		{
			name:  "dow_range_5_to_7_wraps_sunday",
			expr:  "30 8 * * 5-7",
			after: time.Date(2026, 6, 20, 9, 0, 0, 0, time.UTC),  // Saturday
			want:  time.Date(2026, 6, 21, 8, 30, 0, 0, time.UTC), // Sunday
		},
		{
			name:  "year_rollover_dec_31",
			expr:  "59 23 31 12 *",
			after: time.Date(2026, 12, 31, 23, 59, 0, 0, time.UTC),
			want:  time.Date(2027, 12, 31, 23, 59, 0, 0, time.UTC),
		},
		{
			name:  "leap_day_from_non_leap_year",
			expr:  "0 0 29 2 *",
			after: time.Date(2025, 3, 1, 0, 0, 0, 0, time.UTC),
			want:  time.Date(2028, 2, 29, 0, 0, 0, 0, time.UTC),
		},
		{
			name:  "leap_day_exact_4_year_rollover",
			expr:  "0 0 29 2 *",
			after: time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC),
			want:  time.Date(2028, 2, 29, 0, 0, 0, 0, time.UTC),
		},
		{
			name:  "dom_and_dow_restricted_posix_or_semantics",
			expr:  "0 0 15 * 1",                                 // 15th OR Monday
			after: time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC), // Sunday June 7 -> Monday June 8 matches dow=1
			want:  time.Date(2026, 6, 8, 0, 0, 0, 0, time.UTC),
		},
		{
			name:  "non_utc_timezone_converted_to_utc",
			expr:  "0 15 * * *",
			after: time.Date(2026, 6, 15, 10, 0, 0, 0, time.FixedZone("UTC-4", -4*3600)), // 14:00 UTC
			want:  time.Date(2026, 6, 15, 15, 0, 0, 0, time.UTC),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ComputeNextCronTime(tc.expr, tc.after)
			if err != nil {
				t.Fatalf("ComputeNextCronTime(%q, %v) unexpected err: %v", tc.expr, tc.after, err)
			}
			if !got.Equal(tc.want) || got.Location() != time.UTC {
				t.Fatalf("ComputeNextCronTime(%q, %v) = %v (%s), want %v (UTC)",
					tc.expr, tc.after, got, got.Location(), tc.want)
			}
		})
	}
}

func TestComputeNextCronTime_InvalidExpressions(t *testing.T) {
	after := time.Date(2026, 6, 15, 10, 0, 0, 0, time.UTC)
	invalid := []string{
		"",
		"* * * *",
		"* * * * * *",
		"60 * * * *",
		"-1 * * * *",
		"* 24 * * *",
		"* * 0 * *",
		"* * 32 * *",
		"* * * 0 *",
		"* * * 13 *",
		"* * * * 8",
		"5-2 * * * *",
		"*/0 * * * *",
		"*/-3 * * * *",
		"*/ * * * *",
		"*/2/3 * * * *",
		"1,,2 * * * *",
		",1 * * * *",
		"1, * * * *",
		"1-2-3 * * * *",
		"foo * * * *",
		"0 0 30 2 *", // impossible calendar date
		"0 0 31 4 *", // April has 30 days
	}

	for _, expr := range invalid {
		if got, err := ComputeNextCronTime(expr, after); err == nil {
			t.Fatalf("ComputeNextCronTime(%q) unexpectedly succeeded with %v", expr, got)
		} else if !errors.Is(err, ErrInvalidScheduledWake) {
			t.Fatalf("ComputeNextCronTime(%q) err = %v, want ErrInvalidScheduledWake", expr, err)
		}
	}
}

func TestScheduledWakes_CRUDDisableNextFireAndOutcome(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	// Empty list returns non-nil empty slice.
	empty, err := st.ListScheduledWakes(ctx, "", false)
	if err != nil || empty == nil || len(empty) != 0 {
		t.Fatalf("empty ListScheduledWakes = %v err=%v", empty, err)
	}

	// Not found errors.
	if _, err := st.GetScheduledWake(ctx, "missing"); !errors.Is(err, ErrScheduledWakeNotFound) {
		t.Fatalf("GetScheduledWake(missing) err=%v, want ErrScheduledWakeNotFound", err)
	}
	if err := st.DeleteScheduledWake(ctx, "missing"); !errors.Is(err, ErrScheduledWakeNotFound) {
		t.Fatalf("DeleteScheduledWake(missing) err=%v, want ErrScheduledWakeNotFound", err)
	}
	if err := st.DisableScheduledWake(ctx, "missing"); !errors.Is(err, ErrScheduledWakeNotFound) {
		t.Fatalf("DisableScheduledWake(missing) err=%v, want ErrScheduledWakeNotFound", err)
	}
	if err := st.UpdateScheduledWakeNextFire(ctx, "missing", time.Now().UTC()); !errors.Is(err, ErrScheduledWakeNotFound) {
		t.Fatalf("UpdateScheduledWakeNextFire(missing) err=%v, want ErrScheduledWakeNotFound", err)
	}
	if err := st.RecordScheduledWakeOutcome(ctx, "missing", "ok", time.Now().UTC()); !errors.Is(err, ErrScheduledWakeNotFound) {
		t.Fatalf("RecordScheduledWakeOutcome(missing) err=%v, want ErrScheduledWakeNotFound", err)
	}

	// Validation errors.
	for i, bad := range []ScheduledWake{
		{TriggerKind: WakeTriggerOnceAt, TriggerExpr: "2026-12-20T00:00:00Z"},                                             // missing swarm_id
		{SwarmID: "s1", TriggerKind: "bogus"},                                                                             // bad trigger
		{SwarmID: "s1", TriggerKind: WakeTriggerOnQuotaReset, ActionKind: "bogus"},                                        // bad action
		{SwarmID: "s1", TriggerKind: WakeTriggerOnceAt, TriggerExpr: "not-a-timestamp"},                                   // bad once_at
		{SwarmID: "s1", TriggerKind: WakeTriggerCron, TriggerExpr: "60 * * * *"},                                          // bad cron
		{SwarmID: "s1", TriggerKind: WakeTriggerOnQuotaReset, TriggerExpr: "*/5 * * * *"},                                 // non-empty expr for quota reset
		{SwarmID: "s1\nbad", TriggerKind: WakeTriggerOnQuotaReset},                                                        // control char
		{SwarmID: "s1", TriggerKind: WakeTriggerOnQuotaReset, Prompt: strings.Repeat("x", maxScheduledWakePromptBytes+1)}, // oversized prompt
	} {
		if _, err := st.CreateScheduledWake(ctx, bad); !errors.Is(err, ErrInvalidScheduledWake) {
			t.Fatalf("bad case %d: expected ErrInvalidScheduledWake, got %v", i, err)
		}
	}

	baseTime := time.Date(2026, 12, 18, 5, 0, 0, 0, time.UTC)

	w1, err := st.CreateScheduledWake(ctx, ScheduledWake{
		SwarmID:     "swm-a",
		TriggerKind: WakeTriggerOnceAt,
		TriggerExpr: "2026-12-18T06:00:00Z",
		Prompt:      "check progress",
		CreatedAtNs: baseTime.UnixNano(),
	})
	if err != nil {
		t.Fatalf("CreateScheduledWake once_at: %v", err)
	}
	if w1.ScheduleID == "" || w1.MemberName != DefaultWakeMemberName || w1.ActionKind != WakeActionWakeMember ||
		w1.MinFariCandidates != DefaultWakeMinFariCandidates || !w1.Enabled {
		t.Fatalf("unexpected defaults on once_at wake: %+v", w1)
	}
	if w1.NextFireAtNs != time.Date(2026, 12, 18, 6, 0, 0, 0, time.UTC).UnixNano() {
		t.Fatalf("once_at NextFireAtNs = %d", w1.NextFireAtNs)
	}

	// Duplicate ID rejected.
	if _, err := st.CreateScheduledWake(ctx, ScheduledWake{
		ScheduleID:  w1.ScheduleID,
		SwarmID:     "swm-a",
		TriggerKind: WakeTriggerOnQuotaReset,
	}); !errors.Is(err, ErrInvalidScheduledWake) {
		t.Fatalf("duplicate schedule_id err=%v, want ErrInvalidScheduledWake", err)
	}

	w2, err := st.CreateScheduledWake(ctx, ScheduledWake{
		ScheduleID:  "sched-cron-1",
		SwarmID:     "swm-a",
		MemberName:  "w-1",
		TriggerKind: WakeTriggerCron,
		TriggerExpr: "*/15 * * * *",
		ActionKind:  WakeActionEvaluateAndRetrain,
		ApplyEval:   true,
		CreatedAtNs: baseTime.UnixNano(),
	})
	if err != nil {
		t.Fatalf("CreateScheduledWake cron: %v", err)
	}
	wantCronNext := time.Date(2026, 12, 18, 5, 15, 0, 0, time.UTC).UnixNano()
	if w2.NextFireAtNs != wantCronNext {
		t.Fatalf("cron NextFireAtNs = %d, want %d", w2.NextFireAtNs, wantCronNext)
	}

	w3, err := st.CreateScheduledWake(ctx, ScheduledWake{
		ScheduleID:        "sched-quota-1",
		SwarmID:           "swm-b",
		TriggerKind:       WakeTriggerOnQuotaReset,
		ActionKind:        WakeActionEvaluateRetrainAndWake,
		AlwaysWake:        true,
		MinFariCandidates: 5,
		CreatedAtNs:       baseTime.UnixNano(),
	})
	if err != nil {
		t.Fatalf("CreateScheduledWake on_quota_reset: %v", err)
	}
	if w3.BucketID != DefaultWakeBucketID || !w3.AlwaysWake || w3.MinFariCandidates != 5 {
		t.Fatalf("unexpected on_quota_reset wake: %+v", w3)
	}

	// Get & List filtering.
	gotW2, err := st.GetScheduledWake(ctx, w2.ScheduleID)
	if err != nil || gotW2.ScheduleID != w2.ScheduleID || !gotW2.ApplyEval || gotW2.MemberName != "w-1" {
		t.Fatalf("GetScheduledWake = %+v err=%v", gotW2, err)
	}
	allSwarms, err := st.ListScheduledWakes(ctx, "", true)
	if err != nil || len(allSwarms) != 3 {
		t.Fatalf("ListScheduledWakes all = %d err=%v", len(allSwarms), err)
	}
	onlyA, err := st.ListScheduledWakes(ctx, "swm-a", true)
	if err != nil || len(onlyA) != 2 {
		t.Fatalf("ListScheduledWakes swm-a = %d err=%v", len(onlyA), err)
	}

	// UpdateScheduledWakeNextFire + RecordScheduledWakeOutcome + DisableScheduledWake.
	newNext := baseTime.Add(2 * time.Hour)
	if err := st.UpdateScheduledWakeNextFire(ctx, w2.ScheduleID, newNext); err != nil {
		t.Fatalf("UpdateScheduledWakeNextFire: %v", err)
	}
	longUTF8Status := strings.Repeat("✓", 400) // 1200 bytes > 1024 byte cap
	if err := st.RecordScheduledWakeOutcome(ctx, w2.ScheduleID, longUTF8Status, baseTime.Add(time.Minute)); err != nil {
		t.Fatalf("RecordScheduledWakeOutcome: %v", err)
	}
	gotW2, err = st.GetScheduledWake(ctx, w2.ScheduleID)
	if err != nil {
		t.Fatalf("GetScheduledWake after updates: %v", err)
	}
	if gotW2.NextFireAtNs != newNext.UnixNano() {
		t.Fatalf("NextFireAtNs = %d, want %d", gotW2.NextFireAtNs, newNext.UnixNano())
	}
	if len(gotW2.LastStatus) > maxScheduledWakeStatusBytes || len(gotW2.LastStatus) == 0 {
		t.Fatalf("unexpected LastStatus byte len=%d", len(gotW2.LastStatus))
	}

	if err := st.DisableScheduledWake(ctx, w1.ScheduleID); err != nil {
		t.Fatalf("DisableScheduledWake: %v", err)
	}
	enabledA, err := st.ListScheduledWakes(ctx, "swm-a", true)
	if err != nil || len(enabledA) != 1 || enabledA[0].ScheduleID != w2.ScheduleID {
		t.Fatalf("enabled swm-a wakes = %+v err=%v", enabledA, err)
	}
	allA, err := st.ListScheduledWakes(ctx, "swm-a", false)
	if err != nil || len(allA) != 2 {
		t.Fatalf("all swm-a wakes = %+v err=%v", allA, err)
	}

	// Delete removes schedule cleanly.
	if err := st.DeleteScheduledWake(ctx, w3.ScheduleID); err != nil {
		t.Fatalf("DeleteScheduledWake: %v", err)
	}
	if _, err := st.GetScheduledWake(ctx, w3.ScheduleID); !errors.Is(err, ErrScheduledWakeNotFound) {
		t.Fatalf("expected ErrScheduledWakeNotFound after delete, got %v", err)
	}
}

func TestScheduledWakes_ClaimDueWake_OnceAtAndCron(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	dueAt := t0.Add(10 * time.Minute)

	once, err := st.CreateScheduledWake(ctx, ScheduledWake{
		ScheduleID:  "once-1",
		SwarmID:     "swm-1",
		TriggerKind: WakeTriggerOnceAt,
		TriggerExpr: dueAt.Format(time.RFC3339),
		CreatedAtNs: t0.UnixNano(),
	})
	if err != nil {
		t.Fatalf("create once: %v", err)
	}

	// Before dueAt -> not claimed.
	claimed, _, err := st.ClaimDueWake(ctx, once.ScheduleID, dueAt.Add(-time.Second), 0, "")
	if err != nil || claimed {
		t.Fatalf("early once_at claim = (%v, %v), want (false, nil)", claimed, err)
	}

	// At dueAt -> claimed and auto-disabled.
	claimed, woke, err := st.ClaimDueWake(ctx, once.ScheduleID, dueAt, 0, "")
	if err != nil || !claimed {
		t.Fatalf("due once_at claim = (%v, %v), want (true, nil)", claimed, err)
	}
	if woke.Enabled || woke.FireCount != 1 || woke.LastFiredAtNs != dueAt.UnixNano() {
		t.Fatalf("unexpected claimed once_at state: %+v", woke)
	}

	// Second claim -> rejected because auto-disabled.
	claimed, _, err = st.ClaimDueWake(ctx, once.ScheduleID, dueAt.Add(time.Minute), 0, "")
	if err != nil || claimed {
		t.Fatalf("repeat once_at claim = (%v, %v), want (false, nil)", claimed, err)
	}

	// Cron schedule every 5 minutes.
	cronW, err := st.CreateScheduledWake(ctx, ScheduledWake{
		ScheduleID:  "cron-1",
		SwarmID:     "swm-1",
		TriggerKind: WakeTriggerCron,
		TriggerExpr: "*/5 * * * *",
		CreatedAtNs: t0.UnixNano(),
	})
	if err != nil {
		t.Fatalf("create cron: %v", err)
	}
	firstDue := time.Date(2026, 12, 18, 12, 5, 0, 0, time.UTC)
	if cronW.NextFireAtNs != firstDue.UnixNano() {
		t.Fatalf("initial cron next_fire = %v, want %v", time.Unix(0, cronW.NextFireAtNs).UTC(), firstDue)
	}

	// Early claim rejected.
	claimed, _, err = st.ClaimDueWake(ctx, cronW.ScheduleID, firstDue.Add(-time.Second), 0, "")
	if err != nil || claimed {
		t.Fatalf("early cron claim = (%v, %v), want (false, nil)", claimed, err)
	}

	// First due claim advances next_fire_at_ns to 12:10.
	claimed, woke, err = st.ClaimDueWake(ctx, cronW.ScheduleID, firstDue, 0, "")
	if err != nil || !claimed {
		t.Fatalf("first cron claim = (%v, %v), want (true, nil)", claimed, err)
	}
	secondDue := time.Date(2026, 12, 18, 12, 10, 0, 0, time.UTC)
	if !woke.Enabled || woke.FireCount != 1 || woke.NextFireAtNs != secondDue.UnixNano() || woke.LastFiredAtNs != firstDue.UnixNano() {
		t.Fatalf("unexpected first cron wake: %+v", woke)
	}

	// Duplicate claim at firstDue or before secondDue rejected.
	for _, ts := range []time.Time{firstDue, firstDue.Add(2 * time.Minute), secondDue.Add(-time.Nanosecond)} {
		claimed, _, err = st.ClaimDueWake(ctx, cronW.ScheduleID, ts, 0, "")
		if err != nil || claimed {
			t.Fatalf("duplicate/early cron claim at %v = (%v, %v), want (false, nil)", ts, claimed, err)
		}
	}

	// Claim at secondDue succeeds and advances to 12:15.
	claimed, woke, err = st.ClaimDueWake(ctx, cronW.ScheduleID, secondDue, 0, "")
	if err != nil || !claimed {
		t.Fatalf("second cron claim = (%v, %v), want (true, nil)", claimed, err)
	}
	thirdDue := time.Date(2026, 12, 18, 12, 15, 0, 0, time.UTC)
	if woke.FireCount != 2 || woke.NextFireAtNs != thirdDue.UnixNano() {
		t.Fatalf("unexpected second cron wake: %+v", woke)
	}

	// Missing schedule returns ErrScheduledWakeNotFound.
	if _, _, err := st.ClaimDueWake(ctx, "no-such-schedule", secondDue, 0, ""); !errors.Is(err, ErrScheduledWakeNotFound) {
		t.Fatalf("missing ClaimDueWake err=%v, want ErrScheduledWakeNotFound", err)
	}
}

func TestScheduledWakes_ClaimDueWake_WildcardAndBucketDedup(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	now := time.Date(2026, 12, 18, 14, 0, 0, 0, time.UTC)
	resetT1 := now.Add(time.Hour).UnixNano()
	resetT2 := now.Add(6 * time.Hour).UnixNano()

	wild1, err := st.CreateScheduledWake(ctx, ScheduledWake{
		ScheduleID:  "wild-1",
		SwarmID:     "swm-1",
		TriggerKind: WakeTriggerOnQuotaReset,
		BucketID:    "*",
		ActionKind:  WakeActionEvaluateAndRetrain,
		CreatedAtNs: now.UnixNano(),
	})
	if err != nil {
		t.Fatalf("create wild1: %v", err)
	}
	wild2, err := st.CreateScheduledWake(ctx, ScheduledWake{
		ScheduleID:  "wild-2",
		SwarmID:     "swm-2",
		TriggerKind: WakeTriggerOnQuotaReset,
		BucketID:    "*",
		ActionKind:  WakeActionWakeMember,
		CreatedAtNs: now.UnixNano(),
	})
	if err != nil {
		t.Fatalf("create wild2: %v", err)
	}
	single, err := st.CreateScheduledWake(ctx, ScheduledWake{
		ScheduleID:  "single-anthropic",
		SwarmID:     "swm-1",
		TriggerKind: WakeTriggerOnQuotaReset,
		BucketID:    "anthropic_opus",
		CreatedAtNs: now.UnixNano(),
	})
	if err != nil {
		t.Fatalf("create single: %v", err)
	}

	// Wildcard schedule fires once for gemini_pro at T1.
	claimed, woke, err := st.ClaimDueWake(ctx, wild1.ScheduleID, now, resetT1, "gemini_pro")
	if err != nil || !claimed || woke.FireCount != 1 {
		t.Fatalf("wild1 gemini_pro@T1 = (%v, %+v, %v)", claimed, woke, err)
	}
	// Duplicate gemini_pro at T1 rejected.
	claimed, _, err = st.ClaimDueWake(ctx, wild1.ScheduleID, now.Add(time.Second), resetT1, "gemini_pro")
	if err != nil || claimed {
		t.Fatalf("duplicate wild1 gemini_pro@T1 = (%v, %v), want false", claimed, err)
	}
	// Simultaneous reset of another bucket (anthropic_opus) at SAME T1 MUST succeed!
	claimed, woke, err = st.ClaimDueWake(ctx, wild1.ScheduleID, now.Add(2*time.Second), resetT1, "anthropic_opus")
	if err != nil || !claimed || woke.FireCount != 2 {
		t.Fatalf("wild1 anthropic_opus@T1 = (%v, %+v, %v)", claimed, woke, err)
	}
	// Duplicate anthropic_opus at T1 rejected.
	claimed, _, err = st.ClaimDueWake(ctx, wild1.ScheduleID, now.Add(3*time.Second), resetT1, "anthropic_opus")
	if err != nil || claimed {
		t.Fatalf("duplicate wild1 anthropic_opus@T1 = (%v, %v), want false", claimed, err)
	}
	// Next cycle reset T2 for gemini_pro succeeds.
	claimed, woke, err = st.ClaimDueWake(ctx, wild1.ScheduleID, now.Add(5*time.Hour), resetT2, "gemini_pro")
	if err != nil || !claimed || woke.FireCount != 3 {
		t.Fatalf("wild1 gemini_pro@T2 = (%v, %+v, %v)", claimed, woke, err)
	}
	// Independent wildcard schedule wild2 is NOT blocked by wild1's dedup records.
	claimed, woke, err = st.ClaimDueWake(ctx, wild2.ScheduleID, now, resetT1, "gemini_pro")
	if err != nil || !claimed || woke.FireCount != 1 {
		t.Fatalf("wild2 gemini_pro@T1 = (%v, %+v, %v)", claimed, woke, err)
	}

	// Single-bucket schedule rejects non-matching bucket.
	claimed, _, err = st.ClaimDueWake(ctx, single.ScheduleID, now, resetT1, "gemini_pro")
	if err != nil || claimed {
		t.Fatalf("single wrong bucket = (%v, %v), want false", claimed, err)
	}
	// Single-bucket matches anthropic_opus at T1 once, rejects duplicate, allows T2.
	claimed, woke, err = st.ClaimDueWake(ctx, single.ScheduleID, now, resetT1, "anthropic_opus")
	if err != nil || !claimed || woke.FireCount != 1 || woke.LastFiredResetAtNs != resetT1 {
		t.Fatalf("single anthropic@T1 = (%v, %+v, %v)", claimed, woke, err)
	}
	claimed, _, err = st.ClaimDueWake(ctx, single.ScheduleID, now.Add(time.Second), resetT1, "anthropic_opus")
	if err != nil || claimed {
		t.Fatalf("single duplicate anthropic@T1 = (%v, %v), want false", claimed, err)
	}
	claimed, woke, err = st.ClaimDueWake(ctx, single.ScheduleID, now.Add(5*time.Hour), resetT2, "anthropic_opus")
	if err != nil || !claimed || woke.FireCount != 2 || woke.LastFiredResetAtNs != resetT2 {
		t.Fatalf("single anthropic@T2 = (%v, %+v, %v)", claimed, woke, err)
	}
	// Delete cleans up jev_scheduled_wake_fires rows too.
	if err := st.DeleteScheduledWake(ctx, wild1.ScheduleID); err != nil {
		t.Fatalf("DeleteScheduledWake(wild1): %v", err)
	}
	var fireRows int
	if err := st.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM jev_scheduled_wake_fires WHERE schedule_id = ?`, wild1.ScheduleID).Scan(&fireRows); err != nil {
		t.Fatalf("count wake fires: %v", err)
	}
	if fireRows != 0 {
		t.Fatalf("expected 0 orphan jev_scheduled_wake_fires rows after delete, got %d", fireRows)
	}
}

func TestScheduledWakes_ConcurrentClaimRace(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	t0 := time.Date(2026, 12, 18, 16, 0, 0, 0, time.UTC)
	dueAt := t0.Add(5 * time.Minute)
	resetAtNs := t0.Add(2 * time.Hour).UnixNano()

	if _, err := st.CreateScheduledWake(ctx, ScheduledWake{
		ScheduleID:  "race-once",
		SwarmID:     "swm-race",
		TriggerKind: WakeTriggerOnceAt,
		TriggerExpr: dueAt.Format(time.RFC3339),
		CreatedAtNs: t0.UnixNano(),
	}); err != nil {
		t.Fatalf("create race-once: %v", err)
	}
	if _, err := st.CreateScheduledWake(ctx, ScheduledWake{
		ScheduleID:  "race-cron",
		SwarmID:     "swm-race",
		TriggerKind: WakeTriggerCron,
		TriggerExpr: "*/5 * * * *",
		CreatedAtNs: t0.UnixNano(),
	}); err != nil {
		t.Fatalf("create race-cron: %v", err)
	}
	if _, err := st.CreateScheduledWake(ctx, ScheduledWake{
		ScheduleID:  "race-wild",
		SwarmID:     "swm-race",
		TriggerKind: WakeTriggerOnQuotaReset,
		BucketID:    "*",
		CreatedAtNs: t0.UnixNano(),
	}); err != nil {
		t.Fatalf("create race-wild: %v", err)
	}

	const workers = 20
	var (
		onceWins    atomic.Int32
		cronWins    atomic.Int32
		bucketAWins atomic.Int32
		bucketBWins atomic.Int32
		errCount    atomic.Int32
		startCh     = make(chan struct{})
		wg          sync.WaitGroup
	)

	for range workers {
		wg.Add(4)
		go func() {
			defer wg.Done()
			<-startCh
			ok, _, err := st.ClaimDueWake(ctx, "race-once", dueAt, 0, "")
			if err != nil {
				errCount.Add(1)
				return
			}
			if ok {
				onceWins.Add(1)
			}
		}()
		go func() {
			defer wg.Done()
			<-startCh
			ok, _, err := st.ClaimDueWake(ctx, "race-cron", dueAt, 0, "")
			if err != nil {
				errCount.Add(1)
				return
			}
			if ok {
				cronWins.Add(1)
			}
		}()
		go func() {
			defer wg.Done()
			<-startCh
			ok, _, err := st.ClaimDueWake(ctx, "race-wild", dueAt, resetAtNs, "bucket_a")
			if err != nil {
				errCount.Add(1)
				return
			}
			if ok {
				bucketAWins.Add(1)
			}
		}()
		go func() {
			defer wg.Done()
			<-startCh
			ok, _, err := st.ClaimDueWake(ctx, "race-wild", dueAt, resetAtNs, "bucket_b")
			if err != nil {
				errCount.Add(1)
				return
			}
			if ok {
				bucketBWins.Add(1)
			}
		}()
	}

	close(startCh)
	wg.Wait()

	if errCount.Load() != 0 {
		t.Fatalf("unexpected ClaimDueWake errors under contention: %d", errCount.Load())
	}
	if onceWins.Load() != 1 {
		t.Fatalf("once_at winners = %d, want 1", onceWins.Load())
	}
	if cronWins.Load() != 1 {
		t.Fatalf("cron winners = %d, want 1", cronWins.Load())
	}
	if bucketAWins.Load() != 1 || bucketBWins.Load() != 1 {
		t.Fatalf("wildcard winners = (bucketA=%d, bucketB=%d), want (1, 1)", bucketAWins.Load(), bucketBWins.Load())
	}

	wWild, err := st.GetScheduledWake(ctx, "race-wild")
	if err != nil {
		t.Fatalf("GetScheduledWake(race-wild): %v", err)
	}
	if wWild.FireCount != 2 {
		t.Fatalf("race-wild FireCount = %d, want 2", wWild.FireCount)
	}
}
