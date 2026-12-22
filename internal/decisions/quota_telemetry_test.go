package decisions

import (
	"bytes"
	"context"
	"fmt"
	"go/parser"
	"go/token"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func TestQuotaTelemetry_NoSQLiteImportAndStructLayout(t *testing.T) {
	fset := token.NewFileSet()
	for _, name := range []string{"quota_telemetry.go", "fari_candidates.go"} {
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
		{"RoutingEvent", reflect.TypeOf(RoutingEvent{})},
		{"RoutingEventFilter", reflect.TypeOf(RoutingEventFilter{})},
		{"RoutingEventSummary", reflect.TypeOf(RoutingEventSummary{})},
		{"QuotaOvershoot", reflect.TypeOf(QuotaOvershoot{})},
		{"QuotaOvershootFilter", reflect.TypeOf(QuotaOvershootFilter{})},
		{"QuotaOvershootSummary", reflect.TypeOf(QuotaOvershootSummary{})},
		{"QuotaCycleSummary", reflect.TypeOf(QuotaCycleSummary{})},
		{"QuotaCycleFilter", reflect.TypeOf(QuotaCycleFilter{})},
		{"QuotaBurnTick", reflect.TypeOf(QuotaBurnTick{})},
		{"QuotaBurnFilter", reflect.TypeOf(QuotaBurnFilter{})},
		{"FariCandidate", reflect.TypeOf(FariCandidate{})},
		{"FariCandidateFilter", reflect.TypeOf(FariCandidateFilter{})},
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

func TestQuotaTelemetry_RoutingEventsAndSummary(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	// Empty state returns non-nil slice and maps.
	empty, err := st.ListRoutingEvents(ctx, RoutingEventFilter{})
	if err != nil || empty == nil || len(empty) != 0 {
		t.Fatalf("empty ListRoutingEvents = %v err=%v", empty, err)
	}
	emptySum, err := st.SummarizeRoutingEvents(ctx, RoutingEventFilter{})
	if err != nil || emptySum.Total != 0 || emptySum.ByReason == nil || emptySum.ByBucket == nil || emptySum.ByModel == nil {
		t.Fatalf("empty SummarizeRoutingEvents = %+v err=%v", emptySum, err)
	}

	events := []RoutingEvent{
		{
			SwarmID: "swm-1", TaskName: "t1", MemberName: "ver-a", Role: "verifier", CostTier: "standard",
			RequestedModel: "opus-high", ChosenModel: "opus-low", BucketID: "anthropic_opus",
			BucketPct: 62.5, HoursToReset: 3.5, TargetPacePct: 50.0, WTUWeight: 0.4, WTUAvoidedEst: 0.6,
			Reason: "verifier_tiering", ExperimentID: "exp-3p-verifier-tiering", Arm: " TREATMENT ", CreatedAtNs: 1000,
		},
		{
			SwarmID: "swm-1", TaskName: "t2", MemberName: "ver-g", Role: "verifier", CostTier: "standard",
			RequestedModel: "opus-low", ChosenModel: "flash", BucketID: "anthropic_opus",
			BucketPct: 40.0, HoursToReset: 4.0, TargetPacePct: 55.0, WTUWeight: 0.0, WTUAvoidedEst: 1.0,
			Reason: "flash_precheck_caught", ExperimentID: "exp-free-flash-precheck", Arm: "treatment", CreatedAtNs: 2000,
		},
		{
			SwarmID: "swm-2", TaskName: "t3", MemberName: "w-1", Role: "worker", CostTier: "complex",
			RequestedModel: "opus-medium", ChosenModel: "pro", BucketID: "google_pro",
			BucketPct: math.NaN(), WTUAvoidedEst: -2.0, Reason: "pace_shed", CreatedAtNs: 3000,
		},
	}
	for i, ev := range events {
		if err := st.RecordRoutingEvent(ctx, ev); err != nil {
			t.Fatalf("RecordRoutingEvent[%d]: %v", i, err)
		}
	}

	all, err := st.ListRoutingEvents(ctx, RoutingEventFilter{})
	if err != nil || len(all) != 3 {
		t.Fatalf("ListRoutingEvents all len=%d err=%v", len(all), err)
	}
	if all[0].TaskName != "t3" || all[0].BucketPct != -1 || all[0].WTUAvoidedEst != 0 {
		t.Fatalf("unexpected newest event / sanitization: %+v", all[0])
	}
	if all[2].TaskName != "t1" || all[2].Arm != "treatment" || all[2].WTUAvoidedEst != 0.6 {
		t.Fatalf("unexpected oldest event: %+v", all[2])
	}

	// Filters + Limit.
	if f, err := st.ListRoutingEvents(ctx, RoutingEventFilter{BucketID: "anthropic_opus", Reason: "flash_precheck_caught"}); err != nil || len(f) != 1 || f[0].TaskName != "t2" {
		t.Fatalf("filter bucket+reason: %+v err=%v", f, err)
	}
	if f, err := st.ListRoutingEvents(ctx, RoutingEventFilter{ExperimentID: "exp-3p-verifier-tiering"}); err != nil || len(f) != 1 || f[0].TaskName != "t1" {
		t.Fatalf("filter experiment_id: %+v err=%v", f, err)
	}
	if f, err := st.ListRoutingEvents(ctx, RoutingEventFilter{SwarmID: "swm-2", SinceNs: 2500, Limit: 1}); err != nil || len(f) != 1 || f[0].TaskName != "t3" {
		t.Fatalf("filter swarm+since+limit: %+v err=%v", f, err)
	}

	// Summary ignores Limit and aggregates all matching rows.
	sum, err := st.SummarizeRoutingEvents(ctx, RoutingEventFilter{Limit: 1})
	if err != nil {
		t.Fatalf("SummarizeRoutingEvents: %v", err)
	}
	if sum.Total != 3 || sum.FlashPrecheckCaught != 1 ||
		sum.ByReason["verifier_tiering"] != 1 || sum.ByReason["flash_precheck_caught"] != 1 || sum.ByReason["pace_shed"] != 1 ||
		sum.ByBucket["anthropic_opus"] != 2 || sum.ByBucket["google_pro"] != 1 ||
		sum.ByModel["opus-low"] != 1 || sum.ByModel["flash"] != 1 || sum.ByModel["pro"] != 1 {
		t.Fatalf("unexpected routing summary: %+v", sum)
	}
	approxEq(t, sum.TotalWTUAvoidedEst, 1.6, 1e-9, "routing total wtu avoided")
}

func TestQuotaTelemetry_OvershootsCyclesBurnAndCandidates(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	// 1. Overshoots.
	for _, ov := range []QuotaOvershoot{
		{
			BucketID: "anthropic_opus", Family: "anthropic", BucketPct: 8.5, FreezeFloorPct: 10.0,
			Origin: "stale_quota_poll", StalePollAgeSec: 720, SwarmID: "swm-1", TaskName: "t1",
			MemberName: "ver-a", ModelID: "opus-low", WTUEst: 0.4, CreatedAtNs: 1000,
		},
		{
			BucketID: "anthropic_opus", Family: "anthropic", BucketPct: 6.0, FreezeFloorPct: 10.0,
			Origin: "explicit_strict_pin", StalePollAgeSec: 30, SwarmID: "swm-1", TaskName: "t2",
			MemberName: "ver-a", ModelID: "opus-high", WTUEst: 1.0, CreatedAtNs: 2000,
		},
	} {
		if err := st.RecordQuotaOvershoot(ctx, ov); err != nil {
			t.Fatalf("RecordQuotaOvershoot: %v", err)
		}
	}
	ovs, err := st.ListQuotaOvershoots(ctx, QuotaOvershootFilter{BucketID: "anthropic_opus", SinceNs: 1500})
	if err != nil || len(ovs) != 1 || ovs[0].Origin != "explicit_strict_pin" {
		t.Fatalf("ListQuotaOvershoots: %+v err=%v", ovs, err)
	}
	ovSum, err := st.SummarizeQuotaOvershoots(ctx, QuotaOvershootFilter{Limit: 1})
	if err != nil || ovSum.Total != 2 || ovSum.ByOrigin["stale_quota_poll"] != 1 ||
		ovSum.ByOrigin["explicit_strict_pin"] != 1 || ovSum.ByBucket["anthropic_opus"] != 2 {
		t.Fatalf("SummarizeQuotaOvershoots: %+v err=%v", ovSum, err)
	}
	approxEq(t, ovSum.TotalWTUEst, 1.4, 1e-9, "overshoot total wtu")

	// 2. Cycle summaries (including additive Phase 1A metadata + filters).
	for _, cs := range []QuotaCycleSummary{
		{
			BucketID: "anthropic-3p", Family: "anthropic", ScopeKey: "scope-a",
			CycleStartNs: 100, CycleEndNs: 1000, PrevResetAtNs: 1000, ObservedRolloverNs: 1005,
			EvidenceSource: "anchor_advance", Confidence: "confirmed", Unit: "WTU",
			Capacity: 1000.0, CoveragePct: 98.5, SampleAgeSec: 12.0,
			EpochKey: "scope-a|anthropic-3p|1000", SkippedEpochs: 0,
			ExpiredUnusedPct: 12.5, ResetToPct: 100.0, MinutesAtOrBelowSoft: 45, MinutesFrozen: 10,
			Peak5mBurnPct: 8.0, Peak1hBurnPct: 30.0, TimeToFirstFloorHr: 3.25, PaceAreaError: 4.5,
			SampleCount: 120, CreatedAtNs: 1001,
		},
		{
			BucketID: "google-pro", Family: "google", ScopeKey: "scope-b",
			CycleStartNs: 200, CycleEndNs: 2000, PrevResetAtNs: 2000, ObservedRolloverNs: 2010,
			EvidenceSource: "provider_epoch", Confidence: "confirmed", Unit: "calls",
			Capacity: 500.0, CoveragePct: 100.0, SampleAgeSec: 5.0,
			EpochKey: "scope-b|google-pro|2000", SkippedEpochs: 1,
			ExpiredUnusedPct: 35.0, ResetToPct: 100.0, TimeToFirstFloorHr: -1, SampleCount: 60, CreatedAtNs: 2001,
		},
	} {
		if err := st.RecordQuotaCycleSummary(ctx, cs); err != nil {
			t.Fatalf("RecordQuotaCycleSummary: %v", err)
		}
	}
	cycles, err := st.ListQuotaCycleSummaries(ctx, QuotaCycleFilter{SinceNs: 1500, ScopeKey: "scope-b", Confidence: "confirmed"})
	if err != nil || len(cycles) != 1 || cycles[0].BucketID != "google-pro" || cycles[0].TimeToFirstFloorHr != -1 ||
		cycles[0].EvidenceSource != "provider_epoch" || cycles[0].Unit != "calls" || cycles[0].Capacity != 500.0 ||
		cycles[0].SkippedEpochs != 1 || cycles[0].EpochKey != "scope-b|google-pro|2000" {
		t.Fatalf("ListQuotaCycleSummaries: %+v err=%v", cycles, err)
	}

	// 3. Burn ticks (including additive native-unit residual fields).
	for _, tick := range []QuotaBurnTick{
		{
			BucketID: "anthropic-3p", TsNs: 1000, RemainingPct: 80.0, TotalDeltaPct: -5.0, TotalDeltaWTUEst: 2.0,
			NectereWorkerWTUDelta: 0.5, NectereVerifierWTUDelta: 1.0, NectereCoordinatorWTUDelta: 0.2,
			UnattributedExternalDelta: 0.3, Unit: "WTU", KnownLocalDelta: 1.7, SignedResidual: 0.3,
			PendingMembers: 1, ExecutingMembers: 3, InvalidityReason: "", CoveragePct: 95.0,
			ActiveWorkers: 2, ActiveVerifiers: 1, ActiveCoordinators: 1, CreatedAtNs: 1000,
		},
		{
			BucketID: "anthropic-3p", TsNs: 2000, RemainingPct: 75.0, TotalDeltaPct: -5.0, TotalDeltaWTUEst: 1.0,
			NectereWorkerWTUDelta: 0.8, NectereVerifierWTUDelta: 0.4, NectereCoordinatorWTUDelta: 0.0,
			UnattributedExternalDelta: -0.2, Unit: "WTU", KnownLocalDelta: 1.2, SignedResidual: -0.2,
			PendingMembers: 0, ExecutingMembers: 2, InvalidityReason: "stale_usage", CoveragePct: 80.0,
			ActiveWorkers: 1, ActiveVerifiers: 1, ActiveCoordinators: 1, CreatedAtNs: 2000,
		},
	} {
		if err := st.RecordQuotaBurnTick(ctx, tick); err != nil {
			t.Fatalf("RecordQuotaBurnTick: %v", err)
		}
	}
	ticks, err := st.ListQuotaBurnTicks(ctx, QuotaBurnFilter{BucketID: "anthropic-3p", Limit: 1})
	if err != nil || len(ticks) != 1 || ticks[0].TsNs != 2000 || ticks[0].UnattributedExternalDelta != -0.2 ||
		ticks[0].Unit != "WTU" || ticks[0].KnownLocalDelta != 1.2 || ticks[0].SignedResidual != -0.2 ||
		ticks[0].PendingMembers != 0 || ticks[0].ExecutingMembers != 2 || ticks[0].InvalidityReason != "stale_usage" ||
		ticks[0].CoveragePct != 80.0 {
		t.Fatalf("ListQuotaBurnTicks: %+v err=%v", ticks, err)
	}

	// 4. Fari candidates (validation + UNIQUE upsert + score DESC ordering).
	if err := st.RecordFariCandidate(ctx, FariCandidate{FuncName: "OnlyFunc"}); err == nil {
		t.Fatal("expected error for missing file_path")
	}
	if err := st.RecordFariCandidate(ctx, FariCandidate{FilePath: "internal/foo.go"}); err == nil {
		t.Fatal("expected error for missing func_name")
	}
	if err := st.RecordFariCandidate(ctx, FariCandidate{
		SwarmID: "swm-1", TaskName: "t1", MemberName: "w-1",
		FilePath: "internal/swarm/policy.go", FuncName: "pickTier",
		Line: 42, BranchCount: 5, ParamCount: 2, Score: 78,
		Reasons:      []string{"pure_no_io_or_concurrency", "branches=5"},
		ExperimentID: "exp-fari-candidate-emit", Arm: "treatment", CreatedAtNs: 1000,
	}); err != nil {
		t.Fatalf("RecordFariCandidate initial: %v", err)
	}
	// Duplicate UNIQUE key updates score/reasons in place rather than inserting a second row.
	if err := st.RecordFariCandidate(ctx, FariCandidate{
		SwarmID: "swm-1", TaskName: "t1", MemberName: "w-1",
		FilePath: "internal/swarm/policy.go", FuncName: "pickTier",
		Line: 44, BranchCount: 7, ParamCount: 2, Score: 92,
		Reasons:      []string{"pure_no_io_or_concurrency", "branches=7", "switch_decision_table"},
		ExperimentID: "exp-fari-candidate-emit", Arm: "treatment", CreatedAtNs: 2000,
	}); err != nil {
		t.Fatalf("RecordFariCandidate upsert: %v", err)
	}
	if err := st.RecordFariCandidate(ctx, FariCandidate{
		SwarmID: "swm-1", TaskName: "t2", MemberName: "w-2",
		FilePath: "internal/swarm/other.go", FuncName: "classifyMode",
		Line: 10, BranchCount: 4, ParamCount: 1, Score: 65,
		Reasons: []string{"pure_no_io_or_concurrency"}, CreatedAtNs: 3000,
	}); err != nil {
		t.Fatalf("RecordFariCandidate second: %v", err)
	}

	cands, err := st.ListFariCandidates(ctx, FariCandidateFilter{MinScore: 60})
	if err != nil || len(cands) != 2 {
		t.Fatalf("ListFariCandidates len=%d err=%v", len(cands), err)
	}
	if cands[0].FuncName != "pickTier" || cands[0].Score != 92 || cands[0].Line != 44 || len(cands[0].Reasons) != 3 {
		t.Fatalf("expected updated pickTier first: %+v", cands[0])
	}
	if cands[1].FuncName != "classifyMode" || cands[1].Score != 65 {
		t.Fatalf("expected classifyMode second: %+v", cands[1])
	}
	hiOnly, err := st.ListFariCandidates(ctx, FariCandidateFilter{MinScore: 80})
	if err != nil || len(hiOnly) != 1 || hiOnly[0].FuncName != "pickTier" {
		t.Fatalf("ListFariCandidates min_score=80: %+v err=%v", hiOnly, err)
	}

	// 5. Concurrent writes across all 5 tables under -race.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_ = st.RecordRoutingEvent(ctx, RoutingEvent{SwarmID: "race", TaskName: fmt.Sprintf("t-%d", idx), BucketID: "b1", Reason: "pace_shed"})
			_ = st.RecordQuotaOvershoot(ctx, QuotaOvershoot{BucketID: "b1", Origin: "in_flight_turn", WTUEst: 0.2})
			_ = st.RecordQuotaCycleSummary(ctx, QuotaCycleSummary{BucketID: "b1", SampleCount: idx + 1})
			_ = st.RecordQuotaBurnTick(ctx, QuotaBurnTick{BucketID: "b1", RemainingPct: 50})
			_ = st.RecordFariCandidate(ctx, FariCandidate{SwarmID: "race", TaskName: "t", FilePath: "f.go", FuncName: fmt.Sprintf("fn%d", idx), Score: 70 + idx})
		}(i)
	}
	wg.Wait()
}

func TestScanGoFileForFariCandidates(t *testing.T) {
	pureSample := []byte(`package sample

import (
	"context"
	"database/sql"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

type Config struct {
	Strict bool
	Level  int
}

// High-scoring 8-branch pure switch decision table.
func SelectVerifierModel(tier string, gen int, strict bool) string {
	if strict {
		return "opus-high"
	}
	if gen > 1 {
		return "opus-high"
	}
	switch strings.ToLower(tier) {
	case "trivial":
		return "flash"
	case "standard":
		return "opus-low"
	case "complex":
		return "opus-medium"
	case "critical":
		return "opus-high"
	default:
		return "opus-low"
	}
}

// 4-branch pure if/else chain (should also be detected, lower score than SelectVerifierModel).
func ClassifyPressure(pct float64, floor float64) string {
	if pct <= floor {
		return "frozen"
	} else if pct <= floor+10 {
		return "critical"
	} else if pct <= 50 {
		return "soft"
	} else {
		return "healthy"
	}
}

// 4-branch pure assign-then-return switch with value receiver.
func (c Config) ResolveBucketWeight(tier string) float64 {
	w := 1.0
	switch tier {
	case "trivial":
		w = 0.25
	case "standard":
		w = 0.5
	case "complex":
		w = 1.0
	case "critical":
		w = 2.0
	}
	return w
}

// Excluded: fewer than 4 branches.
func TooFewBranches(tier string) string {
	switch tier {
	case "a":
		return "1"
	case "b":
		return "2"
	default:
		return "3"
	}
}

// Excluded: > 12 params.
func TooManyParams(a, b, c, d, e, f, g, h, i, j, k, l, m int) int {
	switch a {
	case 1:
		return b
	case 2:
		return c
	case 3:
		return d
	default:
		return m
	}
}

// Excluded: pointer parameter.
func MutatesPtr(cfg *Config, tier string) string {
	switch tier {
	case "a":
		return "1"
	case "b":
		return "2"
	case "c":
		return "3"
	default:
		return "4"
	}
}

// Excluded: context parameter.
func UsesContext(ctx context.Context, tier string) string {
	_ = ctx
	switch tier {
	case "a":
		return "1"
	case "b":
		return "2"
	case "c":
		return "3"
	default:
		return "4"
	}
}

// Excluded: os I/O call.
func UsesOS(tier string) string {
	if os.Getenv("X") != "" {
		return "env"
	}
	switch tier {
	case "a":
		return "1"
	case "b":
		return "2"
	case "c":
		return "3"
	default:
		return "4"
	}
}

// Excluded: io/http/sql calls.
func UsesIO(r io.Reader, tier string) string {
	_ = r
	switch tier {
	case "a":
		return "1"
	case "b":
		return "2"
	case "c":
		return "3"
	default:
		return "4"
	}
}

func UsesHTTP(tier string) string {
	_, _ = http.Get("https://example.invalid")
	switch tier {
	case "a":
		return "1"
	case "b":
		return "2"
	case "c":
		return "3"
	default:
		return "4"
	}
}

func UsesSQL(db *sql.DB, tier string) string {
	_ = db
	switch tier {
	case "a":
		return "1"
	case "b":
		return "2"
	case "c":
		return "3"
	default:
		return "4"
	}
}

// Excluded: lock / sync / concurrency / time.Now.
var globalMu sync.Mutex

func UsesLock(tier string) string {
	globalMu.Lock()
	globalMu.Unlock()
	switch tier {
	case "a":
		return "1"
	case "b":
		return "2"
	case "c":
		return "3"
	default:
		return "4"
	}
}

func UsesGoroutine(tier string) string {
	go func() {}()
	switch tier {
	case "a":
		return "1"
	case "b":
		return "2"
	case "c":
		return "3"
	default:
		return "4"
	}
}

func UsesChan(tier string) string {
	ch := make(chan int, 1)
	ch <- 1
	switch tier {
	case "a":
		return "1"
	case "b":
		return "2"
	case "c":
		return "3"
	default:
		return "4"
	}
}

func UsesTimeNow(tier string) string {
	if time.Now().Unix() > 0 {
		return "now"
	}
	switch tier {
	case "a":
		return "1"
	case "b":
		return "2"
	case "c":
		return "3"
	default:
		return "4"
	}
}

type fakeFariRes struct{ Ruling, Value string }

func evalFake(x string) fakeFariRes { return fakeFariRes{Ruling: "grant", Value: x} }

// Excluded: already calls a Fari ruling (.Ruling).
func AlreadyFari(tier string) string {
	res := evalFake(tier)
	if res.Ruling == "grant" {
		return res.Value
	}
	switch tier {
	case "a":
		return "1"
	case "b":
		return "2"
	case "c":
		return "3"
	default:
		return "4"
	}
}

// Excluded: sequential error propagation (not a decision tree).
func helperErr(s string) (string, error) { return s, nil }

func ErrorChain(s string) (string, error) {
	a, err := helperErr(s)
	if err != nil {
		return "", err
	}
	b, err := helperErr(a)
	if err != nil {
		return "", err
	}
	c, err := helperErr(b)
	if err != nil {
		return "", err
	}
	d, err := helperErr(c)
	if err != nil {
		return "", err
	}
	return d, nil
}
`)

	// 1. Pre-filters: *_test.go, *_gen.go, generated header, >256KiB, non-.go.
	for _, skipPath := range []string{"internal/foo_test.go", "internal/foo_gen.go", "internal/README.md"} {
		got, err := ScanGoFileForFariCandidates(skipPath, pureSample)
		if err != nil || len(got) != 0 {
			t.Fatalf("expected skip for %s, got %+v err=%v", skipPath, got, err)
		}
	}
	genHeaderSrc := append([]byte("// Code generated by tool. DO NOT EDIT.\n"), pureSample...)
	if got, err := ScanGoFileForFariCandidates("internal/generated.go", genHeaderSrc); err != nil || len(got) != 0 {
		t.Fatalf("expected skip for Code generated header, got %+v err=%v", got, err)
	}
	oversized := append(bytes.Clone(pureSample), bytes.Repeat([]byte(" "), maxFariCandidateFileBytes+1)...)
	if got, err := ScanGoFileForFariCandidates("internal/huge.go", oversized); err != nil || len(got) != 0 {
		t.Fatalf("expected skip for >256KiB file, got %+v err=%v", got, err)
	}

	// 2. Scan mixed file: only the 3 pure >=4-branch decision functions should be returned, sorted desc.
	got, err := ScanGoFileForFariCandidates("internal/swarm/policy.go", pureSample)
	if err != nil {
		t.Fatalf("ScanGoFileForFariCandidates: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 candidates, got %d: %+v", len(got), got)
	}
	if got[0].FuncName != "SelectVerifierModel" || got[0].Score < 90 || got[0].BranchCount != 7 || got[0].ParamCount != 3 {
		t.Fatalf("unexpected top candidate: %+v", got[0])
	}
	if got[0].Score < got[1].Score || got[1].Score < got[2].Score {
		t.Fatalf("candidates not sorted descending by score: %+v", got)
	}
	names := map[string]bool{}
	for _, c := range got {
		names[c.FuncName] = true
		if c.FilePath != "internal/swarm/policy.go" || c.Line <= 0 || c.Score < 60 || c.Score > 100 || len(c.Reasons) == 0 {
			t.Fatalf("invalid candidate metadata: %+v", c)
		}
	}
	for _, want := range []string{"SelectVerifierModel", "ClassifyPressure", "Config.ResolveBucketWeight"} {
		if !names[want] {
			t.Fatalf("missing expected candidate %q in %+v", want, got)
		}
	}

	// 3. Invalid Go source returns parse error.
	if _, err := ScanGoFileForFariCandidates("internal/bad.go", []byte("package bad\nfunc broken( {")); err == nil {
		t.Fatal("expected parse error for invalid Go syntax")
	}
}
