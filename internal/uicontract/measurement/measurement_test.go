package measurement

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func strPtr(s string) *string   { return &s }
func f64Ptr(v float64) *float64 { return &v }
func i64Ptr(v int64) *int64     { return &v }

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	return b
}

func assertNear(t *testing.T, name string, got, want, tol float64) {
	t.Helper()
	if math.Abs(got-want) > tol {
		t.Errorf("%s = %.3f, want %.3f (±%.3f)", name, got, want, tol)
	}
}

func TestCalibrationFromEnv(t *testing.T) {
	path := os.Getenv("NECTERE_MEASURE_HISTORY")
	if path == "" {
		t.Skip("NECTERE_MEASURE_HISTORY unset")
	}

	s, err := SummarizeFile(path)
	if err != nil {
		t.Fatalf("SummarizeFile(%q): %v", path, err)
	}

	if s.AcceptanceStatus != "measured" || s.LaunchToAcceptanceSec == nil {
		t.Fatalf("expected measured acceptance, got status=%q val=%v", s.AcceptanceStatus, s.LaunchToAcceptanceSec)
	}
	assertNear(t, "LaunchToAcceptanceSec", *s.LaunchToAcceptanceSec, 17731, 1.0)
	assertNear(t, "SpanWallSec", s.SpanWallSec, 17731, 1.0)
	if s.UnionWallSec <= 0 || s.UnionWallSec > s.SpanWallSec {
		t.Errorf("UnionWallSec = %.3f out of range (0, %.3f]", s.UnionWallSec, s.SpanWallSec)
	}
	if s.Cost.Status != "unavailable" || s.Cost.USD != nil {
		t.Errorf("Cost = %+v, want status=unavailable and USD=nil", s.Cost)
	}
	if s.OperationalInterruptions.Count == 0 {
		t.Errorf("expected operational interruptions in calibration log")
	}
	for _, it := range s.OperationalInterruptions.Items {
		if it.IsDefect {
			t.Errorf("operational interruption %+v must not be marked as defect", it)
		}
	}

	out, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		t.Fatalf("marshal summary: %v", err)
	}
	t.Logf("CALIBRATION_SUMMARY_JSON:\n%s", string(out))
}

func TestSequentialAndParallelWithMeasuredCost(t *testing.T) {
	log := HistoryLog{
		HeadSeq: 9,
		Entries: []HistoryEntry{
			{Seq: 1, Action: "goal_created", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
			{Seq: 2, TaskName: strPtr("a"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:00:10Z"},
			{Seq: 3, TaskName: strPtr("b"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:00:20Z"},
			{Seq: 4, TaskName: strPtr("a"), Action: "work_reported", Author: "w-1", TS: "2026-01-01T00:01:10Z", USD: f64Ptr(0.12), InputTokens: i64Ptr(1000), OutputTokens: i64Ptr(250), ModelCalls: i64Ptr(1)},
			{Seq: 5, TaskName: strPtr("b"), Action: "work_reported", Author: "w-2", TS: "2026-01-01T00:01:20Z", CostUSD: f64Ptr(0.08), InputTokens: i64Ptr(800), OutputTokens: i64Ptr(200), ModelCalls: i64Ptr(1)},
			{Seq: 6, TaskName: strPtr("a"), Action: "witness_reviewed", Author: "v-1", TS: "2026-01-01T00:01:30Z", USD: f64Ptr(0.03), InputTokens: i64Ptr(400), OutputTokens: i64Ptr(50), ModelCalls: i64Ptr(1)},
			{Seq: 7, TaskName: strPtr("a"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:01:30Z", Verdict: strPtr("ACCEPTED")},
			{Seq: 8, TaskName: strPtr("b"), Action: "witness_reviewed", Author: "v-1", TS: "2026-01-01T00:01:40Z", USD: f64Ptr(0.02), InputTokens: i64Ptr(300), OutputTokens: i64Ptr(40), ModelCalls: i64Ptr(1)},
			{Seq: 9, TaskName: strPtr("b"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:01:40Z", Verdict: strPtr("ACCEPTED")},
		},
	}

	s, err := SummarizeJSON(mustMarshal(t, log))
	if err != nil {
		t.Fatalf("SummarizeJSON: %v", err)
	}
	assertNear(t, "SpanWallSec", s.SpanWallSec, 100, 0.001)
	assertNear(t, "WorkWindowSec", s.WorkWindowSec, 70, 0.001)
	assertNear(t, "WorkWorkerSec", s.WorkWorkerSec, 120, 0.001)
	assertNear(t, "ReviewWindowSec", s.ReviewWindowSec, 30, 0.001)
	assertNear(t, "ReviewWitnessSec", s.ReviewWitnessSec, 40, 0.001)
	assertNear(t, "UnionWallSec", s.UnionWallSec, 90, 0.001)
	assertNear(t, "UncoveredGapSec", s.UncoveredGapSec, 10, 0.001)
	assertNear(t, "OverlapSec", s.OverlapSec, 70, 0.001)
	if s.RetryCount != 0 || s.RetriedWorkSec != 0 {
		t.Errorf("unexpected retries: count=%d sec=%.3f", s.RetryCount, s.RetriedWorkSec)
	}
	if s.Cost.Status != "measured" {
		t.Errorf("Cost.Status = %q, want measured", s.Cost.Status)
	}
	if s.Cost.USD == nil || math.Abs(*s.Cost.USD-0.25) > 1e-6 {
		t.Errorf("Cost.USD = %v, want 0.25", s.Cost.USD)
	}
	if s.Cost.InputTokens == nil || *s.Cost.InputTokens != 2500 {
		t.Errorf("Cost.InputTokens = %v, want 2500", s.Cost.InputTokens)
	}
	if s.Cost.OutputTokens == nil || *s.Cost.OutputTokens != 540 {
		t.Errorf("Cost.OutputTokens = %v, want 540", s.Cost.OutputTokens)
	}
	if s.Cost.ModelCalls == nil || *s.Cost.ModelCalls != 4 {
		t.Errorf("Cost.ModelCalls = %v, want 4", s.Cost.ModelCalls)
	}
}

func TestSingleRetryAfterRejection(t *testing.T) {
	log := HistoryLog{
		HeadSeq: 10,
		Entries: []HistoryEntry{
			{Seq: 1, Action: "goal_created", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
			{Seq: 2, TaskName: strPtr("t1"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
			{Seq: 3, TaskName: strPtr("t1"), Action: "work_reported", Author: "w-1", TS: "2026-01-01T00:01:00Z", USD: f64Ptr(0.10)},
			{Seq: 4, TaskName: strPtr("t1"), Action: "witness_reviewed", Author: "v-1", TS: "2026-01-01T00:01:30Z"},
			{Seq: 5, TaskName: strPtr("t1"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:01:30Z", Verdict: strPtr("Finalized task \"t1\" -> REJECTED")},
			{Seq: 6, TaskName: strPtr("t1"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:01:30Z"},
			{Seq: 7, TaskName: strPtr("t1"), Action: "work_reported", Author: "w-1", TS: "2026-01-01T00:02:15Z"},
			{Seq: 8, TaskName: strPtr("t1"), Action: "witness_reviewed", Author: "v-1", TS: "2026-01-01T00:02:45Z"},
			{Seq: 9, TaskName: strPtr("t1"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:02:45Z", Verdict: strPtr("Finalized task \"t1\" -> ACCEPTED")},
			{Seq: 10, TaskName: strPtr("cg_01"), Action: "task_skipped", Author: "coordinator", TS: "2026-01-01T00:02:45Z"},
		},
	}

	s, err := SummarizeJSON(mustMarshal(t, log))
	if err != nil {
		t.Fatalf("SummarizeJSON: %v", err)
	}
	if s.RetryCount != 1 {
		t.Errorf("RetryCount = %d, want 1", s.RetryCount)
	}
	assertNear(t, "RetriedWorkSec", s.RetriedWorkSec, 45, 0.001)
	assertNear(t, "WorkWorkerSec", s.WorkWorkerSec, 105, 0.001)
	if len(s.SkippedOrSupersededTasks) != 1 || s.SkippedOrSupersededTasks[0] != "cg_01" {
		t.Errorf("SkippedOrSupersededTasks = %v, want [cg_01]", s.SkippedOrSupersededTasks)
	}
	if s.Cost.Status != "partial" {
		t.Errorf("Cost.Status = %q, want partial", s.Cost.Status)
	}
	if s.Cost.USD == nil || math.Abs(*s.Cost.USD-0.10) > 1e-6 {
		t.Errorf("Cost.USD = %v, want 0.10", s.Cost.USD)
	}
}

func TestConcurrentOverlappingWitnesses(t *testing.T) {
	log := HistoryLog{
		HeadSeq: 6,
		Entries: []HistoryEntry{
			{Seq: 1, Action: "goal_created", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
			{Seq: 2, TaskName: strPtr("t1"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
			{Seq: 3, TaskName: strPtr("t1"), Action: "work_reported", Author: "w-1", TS: "2026-01-01T00:01:00Z"},
			{Seq: 4, TaskName: strPtr("t1"), Action: "witness_reviewed", Author: "v-1", TS: "2026-01-01T00:01:40Z"},
			{Seq: 5, TaskName: strPtr("t1"), Action: "witness_reviewed", Author: "v-2", TS: "2026-01-01T00:02:30Z"},
			{Seq: 6, TaskName: strPtr("t1"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:02:30Z", Verdict: strPtr("ACCEPTED")},
		},
	}

	s, err := SummarizeJSON(mustMarshal(t, log))
	if err != nil {
		t.Fatalf("SummarizeJSON: %v", err)
	}
	assertNear(t, "ReviewWindowSec", s.ReviewWindowSec, 90, 0.001)
	assertNear(t, "ReviewWitnessSec", s.ReviewWitnessSec, 130, 0.001)
	assertNear(t, "OverlapSec", s.OverlapSec, 40, 0.001)
	assertNear(t, "SpanWallSec", s.SpanWallSec, 150, 0.001)
	assertNear(t, "UnionWallSec", s.UnionWallSec, 150, 0.001)
}

func TestOperationalInterruptionNotDefect(t *testing.T) {
	log := HistoryLog{
		HeadSeq: 9,
		Entries: []HistoryEntry{
			{Seq: 1, Action: "goal_created", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
			{Seq: 2, TaskName: strPtr("s1"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
			{Seq: 3, TaskName: strPtr("s1"), Action: "member_mcp_detached", Author: "coordinator", TS: "2026-01-01T00:01:00Z"},
			{Seq: 4, TaskName: strPtr("s1"), Action: "member_killed", Author: "coordinator", TS: "2026-01-01T00:01:20Z"},
			{Seq: 5, TaskName: strPtr("s1"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:01:30Z", Verdict: strPtr("Finalized task \"s1\" -> INCOMPLETE")},
			{Seq: 6, TaskName: strPtr("s1_v2"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:02:00Z"},
			{Seq: 7, TaskName: strPtr("s1_v2"), Action: "work_reported", Author: "w-2", TS: "2026-01-01T00:03:00Z"},
			{Seq: 8, TaskName: strPtr("s1_v2"), Action: "witness_reviewed", Author: "v-1", TS: "2026-01-01T00:03:10Z"},
			{Seq: 9, TaskName: strPtr("s1_v2"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:03:10Z", Verdict: strPtr("ACCEPTED")},
		},
	}

	s, err := SummarizeJSON(mustMarshal(t, log))
	if err != nil {
		t.Fatalf("SummarizeJSON: %v", err)
	}
	if s.RetryCount != 0 {
		t.Errorf("RetryCount = %d, want 0 (incomplete predecessor is operational interruption, not retry)", s.RetryCount)
	}
	if s.OperationalInterruptions.Count != 2 {
		t.Errorf("OperationalInterruptions.Count = %d, want 2", s.OperationalInterruptions.Count)
	}
	assertNear(t, "OperationalInterruptions.TotalDurationSec", s.OperationalInterruptions.TotalDurationSec, 30, 0.001)
	for _, it := range s.OperationalInterruptions.Items {
		if it.IsDefect {
			t.Errorf("interruption %+v must have IsDefect=false", it)
		}
	}
	assertNear(t, "UncoveredGapSec", s.UncoveredGapSec, 30, 0.001)
}

func TestMissingCostUnavailableNilUSD(t *testing.T) {
	log := HistoryLog{
		HeadSeq: 2,
		Entries: []HistoryEntry{
			{Seq: 1, Action: "goal_created", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
			{Seq: 2, TaskName: strPtr("t1"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:00:10Z", Verdict: strPtr("ACCEPTED")},
		},
	}

	s, err := SummarizeJSON(mustMarshal(t, log))
	if err != nil {
		t.Fatalf("SummarizeJSON: %v", err)
	}
	if s.Cost.Status != "unavailable" {
		t.Errorf("Cost.Status = %q, want unavailable", s.Cost.Status)
	}
	if s.Cost.USD != nil || s.Cost.InputTokens != nil || s.Cost.OutputTokens != nil || s.Cost.ModelCalls != nil {
		t.Errorf("expected all cost pointers nil when unavailable, got %+v", s.Cost)
	}

	raw, err := json.Marshal(s.Cost)
	if err != nil {
		t.Fatalf("marshal cost: %v", err)
	}
	if !strings.Contains(string(raw), `"usd":null`) {
		t.Errorf("expected explicit null usd in JSON, got %s", string(raw))
	}
}

func TestLongVerdictStringDoesNotPanic(t *testing.T) {
	longVerdict := strings.Repeat("x", 400) + " ACCEPTED"
	log := HistoryLog{
		HeadSeq: 2,
		Entries: []HistoryEntry{
			{Seq: 1, Action: "goal_created", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
			{Seq: 2, TaskName: strPtr("t1"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:00:05Z", Verdict: strPtr(longVerdict)},
		},
	}
	if _, err := SummarizeJSON(mustMarshal(t, log)); err != nil {
		t.Fatalf("SummarizeJSON failed on long verdict: %v", err)
	}
}

func TestPostAcceptanceActivityConsistentSpan(t *testing.T) {
	// Launch 0, claim 5, report 8, accept 10, another claim 11, report 21.
	log := HistoryLog{
		HeadSeq: 6,
		Entries: []HistoryEntry{
			{Seq: 1, Action: "goal_created", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
			{Seq: 2, TaskName: strPtr("t1"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:00:05Z"},
			{Seq: 3, TaskName: strPtr("t1"), Action: "work_reported", Author: "w-1", TS: "2026-01-01T00:00:08Z"},
			{Seq: 4, TaskName: strPtr("t1"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:00:10Z", Verdict: strPtr("ACCEPTED")},
			{Seq: 5, TaskName: strPtr("t2"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:00:11Z"},
			{Seq: 6, TaskName: strPtr("t2"), Action: "work_reported", Author: "w-2", TS: "2026-01-01T00:00:21Z"},
		},
	}

	s, err := SummarizeJSON(mustMarshal(t, log))
	if err != nil {
		t.Fatalf("SummarizeJSON: %v", err)
	}
	assertNear(t, "SpanWallSec", s.SpanWallSec, 21, 0.001)
	assertNear(t, "UnionWallSec", s.UnionWallSec, 15, 0.001)
	assertNear(t, "UncoveredGapSec", s.UncoveredGapSec, 6, 0.001)
	if s.UnionWallSec > s.SpanWallSec {
		t.Errorf("UnionWallSec %.3f > SpanWallSec %.3f", s.UnionWallSec, s.SpanWallSec)
	}
	if s.AcceptanceStatus != "measured" || s.LaunchToAcceptanceSec == nil {
		t.Fatalf("expected measured acceptance, got status=%q val=%v", s.AcceptanceStatus, s.LaunchToAcceptanceSec)
	}
	assertNear(t, "LaunchToAcceptanceSec", *s.LaunchToAcceptanceSec, 10, 0.001)
	if s.AcceptanceTS != "2026-01-01T00:00:10Z" {
		t.Errorf("AcceptanceTS = %q, want 2026-01-01T00:00:10Z", s.AcceptanceTS)
	}
}

func TestNoAcceptanceUnavailableNotFabricated(t *testing.T) {
	log := HistoryLog{
		HeadSeq: 5,
		Entries: []HistoryEntry{
			{Seq: 1, Action: "goal_created", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
			{Seq: 2, TaskName: strPtr("t1"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:00:05Z"},
			{Seq: 3, TaskName: strPtr("t1"), Action: "work_reported", Author: "w-1", TS: "2026-01-01T00:00:15Z"},
			{Seq: 4, TaskName: strPtr("t1"), Action: "witness_reviewed", Author: "v-1", TS: "2026-01-01T00:00:20Z"},
			{Seq: 5, TaskName: strPtr("t1"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:00:25Z", Verdict: strPtr("REJECTED: needs fixes")},
		},
	}

	s, err := SummarizeJSON(mustMarshal(t, log))
	if err != nil {
		t.Fatalf("SummarizeJSON: %v", err)
	}
	if s.AcceptanceStatus != "unavailable" {
		t.Errorf("AcceptanceStatus = %q, want unavailable", s.AcceptanceStatus)
	}
	if s.AcceptanceTS != "" {
		t.Errorf("AcceptanceTS = %q, want empty when no acceptance occurred", s.AcceptanceTS)
	}
	if s.LaunchToAcceptanceSec != nil {
		t.Errorf("LaunchToAcceptanceSec = %v, want nil when no acceptance occurred", *s.LaunchToAcceptanceSec)
	}
	assertNear(t, "SpanWallSec", s.SpanWallSec, 25, 0.001)
	assertNear(t, "UnionWallSec", s.UnionWallSec, 20, 0.001)
	assertNear(t, "UncoveredGapSec", s.UncoveredGapSec, 5, 0.001)

	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("marshal summary: %v", err)
	}
	if !strings.Contains(string(raw), `"launch_to_acceptance_sec":null`) {
		t.Errorf("expected explicit null launch_to_acceptance_sec in JSON, got %s", string(raw))
	}
}

func TestVerdictLeadingTokenNotSubstring(t *testing.T) {
	log := HistoryLog{
		HeadSeq: 9,
		Entries: []HistoryEntry{
			{Seq: 1, Action: "goal_created", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
			{Seq: 2, TaskName: strPtr("t1"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
			{Seq: 3, TaskName: strPtr("t1"), Action: "work_reported", Author: "w-1", TS: "2026-01-01T00:00:30Z"},
			{Seq: 4, TaskName: strPtr("t1"), Action: "witness_reviewed", Author: "v-1", TS: "2026-01-01T00:00:40Z"},
			{Seq: 5, TaskName: strPtr("t1"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:00:40Z", Verdict: strPtr("REJECTED: not accepted")},
			{Seq: 6, TaskName: strPtr("t1"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:00:40Z"},
			{Seq: 7, TaskName: strPtr("t1"), Action: "work_reported", Author: "w-1", TS: "2026-01-01T00:01:05Z"},
			{Seq: 8, TaskName: strPtr("t1"), Action: "witness_reviewed", Author: "v-1", TS: "2026-01-01T00:01:15Z"},
			{Seq: 9, TaskName: strPtr("t1"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:01:15Z", Verdict: strPtr(`Finalized task "t1" -> ACCEPTED: verified`)},
		},
	}

	s, err := SummarizeJSON(mustMarshal(t, log))
	if err != nil {
		t.Fatalf("SummarizeJSON: %v", err)
	}
	if s.RetryCount != 1 {
		t.Errorf("RetryCount = %d, want 1 (REJECTED: not accepted must not match ACCEPTED)", s.RetryCount)
	}
	assertNear(t, "RetriedWorkSec", s.RetriedWorkSec, 25, 0.001)
	if len(s.Tasks) != 1 || s.Tasks[0].Rejections != 1 || s.Tasks[0].Status != "accepted" {
		t.Errorf("unexpected task summary: %+v", s.Tasks)
	}
}

func TestBoundsAndMalformedInputs(t *testing.T) {
	cases := []struct {
		name string
		data []byte
	}{
		{name: "empty", data: []byte("   ")},
		{name: "invalid_json", data: []byte("{bad")},
		{name: "trailing_garbage", data: []byte(`{"head_seq":1,"entries":[{"seq":1,"action":"goal_created","author":"c","ts":"2026-01-01T00:00:00Z"}]} {}`)},
		{name: "no_entries", data: []byte(`{"head_seq":0,"entries":[]}`)},
		{name: "negative_head_seq", data: []byte(`{"head_seq":-1,"entries":[{"seq":1,"action":"goal_created","author":"c","ts":"2026-01-01T00:00:00Z"}]}`)},
		{name: "zero_seq", data: []byte(`{"head_seq":1,"entries":[{"seq":0,"action":"goal_created","author":"c","ts":"2026-01-01T00:00:00Z"}]}`)},
		{name: "seq_exceeds_head", data: []byte(`{"head_seq":1,"entries":[{"seq":2,"action":"goal_created","author":"c","ts":"2026-01-01T00:00:00Z"}]}`)},
		{name: "duplicate_seq", data: []byte(`{"head_seq":2,"entries":[{"seq":1,"action":"goal_created","author":"c","ts":"2026-01-01T00:00:00Z"},{"seq":1,"action":"post","author":"c","ts":"2026-01-01T00:00:01Z"}]}`)},
		{name: "bad_ts", data: []byte(`{"head_seq":1,"entries":[{"seq":1,"action":"goal_created","author":"c","ts":"not-a-time"}]}`)},
		{name: "negative_usd", data: []byte(`{"head_seq":1,"entries":[{"seq":1,"action":"goal_created","author":"c","ts":"2026-01-01T00:00:00Z","usd":-0.01}]}`)},
		{name: "negative_tokens", data: []byte(`{"head_seq":1,"entries":[{"seq":1,"action":"goal_created","author":"c","ts":"2026-01-01T00:00:00Z","input_tokens":-5}]}`)},
		{name: "oversized_bytes", data: make([]byte, MaxInputBytes+1)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := SummarizeJSON(tc.data); err == nil {
				t.Errorf("expected error for %s, got nil", tc.name)
			}
		})
	}

	t.Run("too_many_entries", func(t *testing.T) {
		entries := make([]HistoryEntry, MaxEntries+1)
		for i := range entries {
			entries[i] = HistoryEntry{Seq: int64(i + 1), Action: "post", Author: "c", TS: "2026-01-01T00:00:00Z"}
		}
		_, err := summarizeLog(HistoryLog{HeadSeq: int64(len(entries)), Entries: entries})
		if err == nil {
			t.Errorf("expected error for > MaxEntries, got nil")
		}
	})

	t.Run("oversized_file", func(t *testing.T) {
		tmp := filepath.Join(t.TempDir(), "big.json")
		f, err := os.Create(tmp)
		if err != nil {
			t.Fatalf("create temp file: %v", err)
		}
		if err := f.Truncate(MaxInputBytes + 10); err != nil {
			f.Close()
			t.Fatalf("truncate: %v", err)
		}
		f.Close()
		if _, err := SummarizeFile(tmp); err == nil {
			t.Errorf("expected error for oversized file, got nil")
		}
	})
}

func TestMixedCostTopUSDWithEntryTokens(t *testing.T) {
	t.Run("complete_entry_tokens", func(t *testing.T) {
		log := HistoryLog{
			HeadSeq: 4,
			Cost:    &CostInput{USD: f64Ptr(12.5)},
			Entries: []HistoryEntry{
				{Seq: 1, Action: "goal_created", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
				{Seq: 2, TaskName: strPtr("t1"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:00:01Z"},
				{Seq: 3, TaskName: strPtr("t1"), Action: "work_reported", Author: "w-1", TS: "2026-01-01T00:00:10Z", InputTokens: i64Ptr(500)},
				{Seq: 4, TaskName: strPtr("t1"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:00:12Z", Verdict: strPtr("ACCEPTED")},
			},
		}
		s, err := SummarizeJSON(mustMarshal(t, log))
		if err != nil {
			t.Fatalf("SummarizeJSON: %v", err)
		}
		if s.Cost.Status != "measured" {
			t.Errorf("Cost.Status = %q, want measured", s.Cost.Status)
		}
		if s.Cost.USD == nil || math.Abs(*s.Cost.USD-12.5) > 1e-6 {
			t.Errorf("Cost.USD = %v, want 12.5 (must not fabricate 0)", s.Cost.USD)
		}
		if s.Cost.InputTokens == nil || *s.Cost.InputTokens != 500 {
			t.Errorf("Cost.InputTokens = %v, want 500", s.Cost.InputTokens)
		}
		if s.Cost.OutputTokens != nil || s.Cost.ModelCalls != nil {
			t.Errorf("expected nil OutputTokens/ModelCalls, got out=%v calls=%v", s.Cost.OutputTokens, s.Cost.ModelCalls)
		}
	})

	t.Run("partial_entry_tokens", func(t *testing.T) {
		log := HistoryLog{
			HeadSeq: 5,
			Cost:    &CostInput{USD: f64Ptr(12.5)},
			Entries: []HistoryEntry{
				{Seq: 1, Action: "goal_created", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
				{Seq: 2, TaskName: strPtr("t1"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:00:01Z"},
				{Seq: 3, TaskName: strPtr("t1"), Action: "work_reported", Author: "w-1", TS: "2026-01-01T00:00:10Z", InputTokens: i64Ptr(500)},
				{Seq: 4, TaskName: strPtr("t1"), Action: "witness_reviewed", Author: "v-1", TS: "2026-01-01T00:00:11Z"},
				{Seq: 5, TaskName: strPtr("t1"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:00:12Z", Verdict: strPtr("ACCEPTED")},
			},
		}
		s, err := SummarizeJSON(mustMarshal(t, log))
		if err != nil {
			t.Fatalf("SummarizeJSON: %v", err)
		}
		if s.Cost.Status != "partial" {
			t.Errorf("Cost.Status = %q, want partial (1/2 billable entries have tokens)", s.Cost.Status)
		}
		if s.Cost.USD == nil || math.Abs(*s.Cost.USD-12.5) > 1e-6 {
			t.Errorf("Cost.USD = %v, want 12.5", s.Cost.USD)
		}
		if s.Cost.InputTokens == nil || *s.Cost.InputTokens != 500 {
			t.Errorf("Cost.InputTokens = %v, want 500", s.Cost.InputTokens)
		}
		if s.Cost.OutputTokens != nil || s.Cost.ModelCalls != nil {
			t.Errorf("expected nil OutputTokens/ModelCalls, got out=%v calls=%v", s.Cost.OutputTokens, s.Cost.ModelCalls)
		}
	})
}

func TestMixedCostEntryUSDWithTopTokens(t *testing.T) {
	t.Run("complete_entry_usd", func(t *testing.T) {
		log := HistoryLog{
			HeadSeq: 4,
			Cost:    &CostInput{InputTokens: i64Ptr(1000), OutputTokens: i64Ptr(200)},
			Entries: []HistoryEntry{
				{Seq: 1, Action: "goal_created", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
				{Seq: 2, TaskName: strPtr("t1"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:00:01Z"},
				{Seq: 3, TaskName: strPtr("t1"), Action: "work_reported", Author: "w-1", TS: "2026-01-01T00:00:10Z", USD: f64Ptr(0.25)},
				{Seq: 4, TaskName: strPtr("t1"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:00:12Z", Verdict: strPtr("ACCEPTED")},
			},
		}
		s, err := SummarizeJSON(mustMarshal(t, log))
		if err != nil {
			t.Fatalf("SummarizeJSON: %v", err)
		}
		if s.Cost.Status != "measured" {
			t.Errorf("Cost.Status = %q, want measured", s.Cost.Status)
		}
		if s.Cost.USD == nil || math.Abs(*s.Cost.USD-0.25) > 1e-6 {
			t.Errorf("Cost.USD = %v, want 0.25", s.Cost.USD)
		}
		if s.Cost.InputTokens == nil || *s.Cost.InputTokens != 1000 {
			t.Errorf("Cost.InputTokens = %v, want 1000 (must not fabricate 0)", s.Cost.InputTokens)
		}
		if s.Cost.OutputTokens == nil || *s.Cost.OutputTokens != 200 {
			t.Errorf("Cost.OutputTokens = %v, want 200 (must not fabricate 0)", s.Cost.OutputTokens)
		}
		if s.Cost.ModelCalls != nil {
			t.Errorf("expected nil ModelCalls, got %v", *s.Cost.ModelCalls)
		}
	})

	t.Run("partial_entry_usd", func(t *testing.T) {
		log := HistoryLog{
			HeadSeq: 5,
			Cost:    &CostInput{InputTokens: i64Ptr(1000)},
			Entries: []HistoryEntry{
				{Seq: 1, Action: "goal_created", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
				{Seq: 2, TaskName: strPtr("t1"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:00:01Z"},
				{Seq: 3, TaskName: strPtr("t1"), Action: "work_reported", Author: "w-1", TS: "2026-01-01T00:00:10Z", USD: f64Ptr(0.25)},
				{Seq: 4, TaskName: strPtr("t1"), Action: "witness_reviewed", Author: "v-1", TS: "2026-01-01T00:00:11Z"},
				{Seq: 5, TaskName: strPtr("t1"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:00:12Z", Verdict: strPtr("ACCEPTED")},
			},
		}
		s, err := SummarizeJSON(mustMarshal(t, log))
		if err != nil {
			t.Fatalf("SummarizeJSON: %v", err)
		}
		if s.Cost.Status != "partial" {
			t.Errorf("Cost.Status = %q, want partial (1/2 billable entries have USD)", s.Cost.Status)
		}
		if s.Cost.USD == nil || math.Abs(*s.Cost.USD-0.25) > 1e-6 {
			t.Errorf("Cost.USD = %v, want 0.25", s.Cost.USD)
		}
		if s.Cost.InputTokens == nil || *s.Cost.InputTokens != 1000 {
			t.Errorf("Cost.InputTokens = %v, want 1000", s.Cost.InputTokens)
		}
		if s.Cost.OutputTokens != nil || s.Cost.ModelCalls != nil {
			t.Errorf("expected nil OutputTokens/ModelCalls, got out=%v calls=%v", s.Cost.OutputTokens, s.Cost.ModelCalls)
		}
	})
}

func TestMixedCostEntryPrecedencePerMetric(t *testing.T) {
	log := HistoryLog{
		HeadSeq: 4,
		Cost:    &CostInput{USD: f64Ptr(99.0), ModelCalls: i64Ptr(3)},
		Entries: []HistoryEntry{
			{Seq: 1, Action: "goal_created", Author: "coordinator", TS: "2026-01-01T00:00:00Z"},
			{Seq: 2, TaskName: strPtr("t1"), Action: "task_claimed", Author: "coordinator", TS: "2026-01-01T00:00:01Z"},
			{Seq: 3, TaskName: strPtr("t1"), Action: "work_reported", Author: "w-1", TS: "2026-01-01T00:00:10Z", USD: f64Ptr(0.25)},
			{Seq: 4, TaskName: strPtr("t1"), Action: "task_finalized", Author: "coordinator", TS: "2026-01-01T00:00:12Z", Verdict: strPtr("ACCEPTED")},
		},
	}
	s, err := SummarizeJSON(mustMarshal(t, log))
	if err != nil {
		t.Fatalf("SummarizeJSON: %v", err)
	}
	if s.Cost.Status != "measured" {
		t.Errorf("Cost.Status = %q, want measured", s.Cost.Status)
	}
	if s.Cost.USD == nil || math.Abs(*s.Cost.USD-0.25) > 1e-6 {
		t.Errorf("Cost.USD = %v, want 0.25 (entry takes precedence over top per metric)", s.Cost.USD)
	}
	if s.Cost.ModelCalls == nil || *s.Cost.ModelCalls != 3 {
		t.Errorf("Cost.ModelCalls = %v, want 3 (top fills missing metric)", s.Cost.ModelCalls)
	}
	if s.Cost.InputTokens != nil || s.Cost.OutputTokens != nil {
		t.Errorf("expected nil InputTokens/OutputTokens, got in=%v out=%v", s.Cost.InputTokens, s.Cost.OutputTokens)
	}
}

func TestEmptyTopCostDoesNotUpgradePartialOrUnavailable(t *testing.T) {
	t.Run("empty_top_with_partial_entries", func(t *testing.T) {
		raw := `{
			"head_seq": 5,
			"cost": {},
			"entries": [
				{"seq": 1, "action": "goal_created", "author": "c", "ts": "2026-01-01T00:00:00Z"},
				{"seq": 2, "task_name": "t1", "action": "task_claimed", "author": "c", "ts": "2026-01-01T00:00:01Z"},
				{"seq": 3, "task_name": "t1", "action": "work_reported", "author": "w-1", "ts": "2026-01-01T00:00:10Z", "usd": 0.10},
				{"seq": 4, "task_name": "t1", "action": "witness_reviewed", "author": "v-1", "ts": "2026-01-01T00:00:11Z"},
				{"seq": 5, "task_name": "t1", "action": "task_finalized", "author": "c", "ts": "2026-01-01T00:00:12Z", "verdict": "ACCEPTED"}
			]
		}`
		s, err := SummarizeJSON([]byte(raw))
		if err != nil {
			t.Fatalf("SummarizeJSON: %v", err)
		}
		if s.Cost.Status != "partial" {
			t.Errorf("Cost.Status = %q, want partial (empty cost {} must not upgrade to measured)", s.Cost.Status)
		}
		if s.Cost.USD == nil || math.Abs(*s.Cost.USD-0.10) > 1e-6 {
			t.Errorf("Cost.USD = %v, want 0.10", s.Cost.USD)
		}
		if s.Cost.InputTokens != nil || s.Cost.OutputTokens != nil || s.Cost.ModelCalls != nil {
			t.Errorf("expected nil tokens/calls, got %+v", s.Cost)
		}
	})

	t.Run("empty_top_with_no_entry_cost", func(t *testing.T) {
		raw := `{
			"head_seq": 2,
			"cost": {},
			"entries": [
				{"seq": 1, "action": "goal_created", "author": "c", "ts": "2026-01-01T00:00:00Z"},
				{"seq": 2, "task_name": "t1", "action": "task_finalized", "author": "c", "ts": "2026-01-01T00:00:10Z", "verdict": "ACCEPTED"}
			]
		}`
		s, err := SummarizeJSON([]byte(raw))
		if err != nil {
			t.Fatalf("SummarizeJSON: %v", err)
		}
		if s.Cost.Status != "unavailable" || s.Cost.USD != nil || s.Cost.InputTokens != nil || s.Cost.OutputTokens != nil || s.Cost.ModelCalls != nil {
			t.Errorf("expected unavailable with all nil fields, got %+v", s.Cost)
		}
	})

	t.Run("explicit_zero_usd_distinct_from_nil", func(t *testing.T) {
		raw := `{
			"head_seq": 2,
			"cost": {"usd": 0},
			"entries": [
				{"seq": 1, "action": "goal_created", "author": "c", "ts": "2026-01-01T00:00:00Z"},
				{"seq": 2, "task_name": "t1", "action": "task_finalized", "author": "c", "ts": "2026-01-01T00:00:10Z", "verdict": "ACCEPTED"}
			]
		}`
		s, err := SummarizeJSON([]byte(raw))
		if err != nil {
			t.Fatalf("SummarizeJSON: %v", err)
		}
		if s.Cost.Status != "measured" || s.Cost.USD == nil || *s.Cost.USD != 0 {
			t.Errorf("expected measured USD=0, got %+v", s.Cost)
		}
	})

	t.Run("top_partial_flag_honored", func(t *testing.T) {
		raw := `{
			"head_seq": 4,
			"cost": {"partial": true},
			"entries": [
				{"seq": 1, "action": "goal_created", "author": "c", "ts": "2026-01-01T00:00:00Z"},
				{"seq": 2, "task_name": "t1", "action": "task_claimed", "author": "c", "ts": "2026-01-01T00:00:01Z"},
				{"seq": 3, "task_name": "t1", "action": "work_reported", "author": "w-1", "ts": "2026-01-01T00:00:10Z", "usd": 0.10},
				{"seq": 4, "task_name": "t1", "action": "task_finalized", "author": "c", "ts": "2026-01-01T00:00:12Z", "verdict": "ACCEPTED"}
			]
		}`
		s, err := SummarizeJSON([]byte(raw))
		if err != nil {
			t.Fatalf("SummarizeJSON: %v", err)
		}
		if s.Cost.Status != "partial" {
			t.Errorf("Cost.Status = %q, want partial", s.Cost.Status)
		}
	})
}

func TestTokenOverflowRejected(t *testing.T) {
	log := HistoryLog{
		HeadSeq: 2,
		Entries: []HistoryEntry{
			{Seq: 1, Action: "work_reported", Author: "w-1", TS: "2026-01-01T00:00:00Z", InputTokens: i64Ptr(math.MaxInt64)},
			{Seq: 2, Action: "work_reported", Author: "w-2", TS: "2026-01-01T00:00:01Z", InputTokens: i64Ptr(1)},
		},
	}
	if _, err := SummarizeJSON(mustMarshal(t, log)); err == nil {
		t.Errorf("expected error on input_tokens int64 overflow, got nil")
	}
}
