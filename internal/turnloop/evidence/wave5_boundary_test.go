package evidence

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence/internal/evidw5"
)

func TestWave5ClampStrAndFiniteFloatBoundaries(t *testing.T) {
	if got := evClampStr("hello", 0); got != "" {
		t.Fatalf("evClampStr maxBytes=0 = %q", got)
	}
	if got := evClampStr("hello", -5); got != "" {
		t.Fatalf("evClampStr maxBytes=-5 = %q", got)
	}
	// Multi-byte UTF-8 boundary: "日本" is 6 bytes (3 bytes each); maxBytes=4 must clamp to "日" (3 bytes).
	if got := evClampStr("日本語", 4); got != "日" || !utf8.ValidString(got) {
		t.Fatalf("evClampStr multi-byte = %q", got)
	}
	// Invalid UTF-8 replaced with "!" before clamping.
	if got := evClampStr("a\xff\xfeb", 16); got != "a!b" {
		t.Fatalf("evClampStr invalid utf8 = %q, want a!b", got)
	}
	// Large Unicode expansion (>2048 bytes) with maxBytes <= 2048 and maxBytes > 2048.
	bigUnicode := strings.Repeat("日", 900) // 2700 bytes
	c256 := evClampStr(bigUnicode, 256)
	if len(c256) != 255 || !utf8.ValidString(c256) {
		t.Fatalf("evClampStr >2048 to 256 got len=%d valid=%v", len(c256), utf8.ValidString(c256))
	}
	c2048 := evClampStr(bigUnicode, 2048)
	if len(c2048) != 2046 || !utf8.ValidString(c2048) {
		t.Fatalf("evClampStr >2048 to 2048 got len=%d valid=%v", len(c2048), utf8.ValidString(c2048))
	}
	c2500 := evClampStr(bigUnicode, 2500)
	if len(c2500) != 2499 || !utf8.ValidString(c2500) {
		t.Fatalf("evClampStr >2048 to 2500 got len=%d valid=%v", len(c2500), utf8.ValidString(c2500))
	}
	// Dotted capital I expansion via evLowerClampStr.
	if got := evLowerClampStr(strings.Repeat("\u0130", 800), 128); len(got) > 128 || !utf8.ValidString(got) {
		t.Fatalf("evLowerClampStr dotted I invalid: len=%d valid=%v", len(got), utf8.ValidString(got))
	}

	// Finite float handling of NaN / +Inf / -Inf / finite values.
	for _, v := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if got := evFiniteFloat(v); got != 0 {
			t.Fatalf("evFiniteFloat(%v) = %v, want 0", v, got)
		}
	}
	if got := evFiniteFloat(-42.5); got != -42.5 {
		t.Fatalf("evFiniteFloat(-42.5) = %v", got)
	}
}

func TestWave5BlockerOverlayAndProjectionCaps(t *testing.T) {
	if out, red := SanitizeBlockerOverlay(nil); out != nil || red != 0 {
		t.Fatalf("nil overlay = (%v, %d), want (nil, 0)", out, red)
	}
	if out, red := SanitizeBlockerOverlay(&contract.BlockerOverlay{
		Blocker: contract.BlockerNone,
		Reason:  contract.ReasonOK,
	}); out != nil || red != 1 {
		t.Fatalf("BlockerNone overlay = (%v, %d), want (nil, 1)", out, red)
	}
	out, red := SanitizeBlockerOverlay(&contract.BlockerOverlay{
		Blocker:        contract.BlockerDependency,
		Reason:         contract.ReasonWaitingDependency,
		MissingFactRef: "swm-20261224-secret",
	})
	if out == nil || red != 1 || out.MissingFactRef != OtherLabel {
		t.Fatalf("unsafe MissingFactRef overlay = (%+v, %d)", out, red)
	}

	cNeg, err := evidw5.TryCapProjectedCount(-3, 16)
	if err != nil || cNeg != 0 {
		t.Fatalf("TryCapProjectedCount(-3, 16) = (%d, %v)", cNeg, err)
	}
	cCap, err := evidw5.TryCapProjectedCount(100, 16)
	if err != nil || cCap != 16 {
		t.Fatalf("TryCapProjectedCount(100, 16) = (%d, %v)", cCap, err)
	}
}

func TestWave5MemoriaPolicyPinAndOutcomeBoundaries(t *testing.T) {
	pol := MemoriaPolicy{
		ApprovedRooms: map[string]RoomPermission{
			"closed_room": {AllowExport: false, AllowedSchemas: []string{MemoriaExportSchema}},
			"open_room":   {AllowExport: true, AllowedSchemas: []string{MemoriaExportSchema}},
		},
	}
	if err := pol.CheckPublishAllowed("../bad", MemoriaExportSchema); !errors.Is(err, ErrRoomNotApproved) {
		t.Fatalf("invalid room err = %v", err)
	}
	if err := pol.CheckPublishAllowed("unknown_room", MemoriaExportSchema); !errors.Is(err, ErrRoomNotApproved) {
		t.Fatalf("unapproved room err = %v", err)
	}
	if err := pol.CheckPublishAllowed("closed_room", MemoriaExportSchema); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("disabled export err = %v", err)
	}
	if err := pol.CheckPublishAllowed("open_room", "wrong/schema"); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("wrong schema err = %v", err)
	}
	if err := pol.CheckPublishAllowed("open_room", MemoriaExportSchema); err != nil {
		t.Fatalf("valid publish check failed: %v", err)
	}

	now := time.Now().UTC()
	validHex := strings.Repeat("a1", 32)
	if res := CheckMemoriaPin(nil, now); !res.Abstained || res.Usable {
		t.Fatalf("nil pin should abstain: %+v", res)
	}
	if res := CheckMemoriaPin(&contract.MemoriaPin{
		Room:          "open_room",
		VersionSHA256: validHex,
		ObservedAt:    now.Add(-time.Minute),
		MaxAge:        time.Hour,
		Trusted:       false,
	}, now); !res.Abstained || res.VersionSHA256 != validHex {
		t.Fatalf("untrusted pin with valid sha should abstain and preserve sha: %+v", res)
	}
	if res := CheckMemoriaPin(&contract.MemoriaPin{
		Room:          "../bad",
		VersionSHA256: validHex,
		ObservedAt:    now.Add(-time.Minute),
		MaxAge:        time.Hour,
		Trusted:       true,
	}, now); !res.Abstained || res.Detail != "invalid memoria room name" {
		t.Fatalf("invalid room pin should abstain: %+v", res)
	}

	// Forecast evidence kind checks including oversized & invalid UTF-8.
	for _, k := range []string{"forecast", " PREDICTION ", "Simulated"[:0] + "simulation", "synthetic_forecast"} {
		if !isForecastEvidenceKind(k) {
			t.Fatalf("expected %q to be forecast kind", k)
		}
	}
	for _, k := range []string{"", "receipt", strings.Repeat("f", 100), "forecast\xff"} {
		if isForecastEvidenceKind(k) {
			t.Fatalf("expected %q not forecast kind", k)
		}
	}

	// Hex64 boundaries.
	if !isLowerHex64(validHex) || isLowerHex64(strings.Repeat("A", 64)) || isLowerHex64(strings.Repeat("a", 200)) || isLowerHex64("\xff"+strings.Repeat("a", 63)) {
		t.Fatalf("unexpected isLowerHex64 behavior")
	}

	// AggregateVerifiedOutcomes overflow folding past MaxMemoriaAggregateRecords (256).
	cands := make([]ExportCandidate, 0, MaxMemoriaAggregateRecords+5)
	for i := 0; i < MaxMemoriaAggregateRecords+5; i++ {
		cands = append(cands, ExportCandidate{
			Outcome: contract.Outcome{
				SchemaVersion: contract.SchemaVersion,
				OutcomeID:     fmt.Sprintf("o-%d", i),
				DecisionID:    fmt.Sprintf("d-%d", i),
				ActionIDs:     []string{"act-1"},
				SwarmID:       "swm-1",
				WorkloadClass: contract.WorkClassTest,
				PolicyVersion: fmt.Sprintf("pol_%d", i),
				Status:        contract.OutcomeVerifiedProgress,
				RecordedAt:    now,
				VerifiedProgress: contract.ProgressDelta{
					AcceptedOutputs:     1,
					VerifiedCheckpoints: 2,
				},
				ObservedUsage: &contract.ObservedResourceUsage{
					Known:         true,
					CPUDuration:   10 * time.Millisecond,
					WallDuration:  5 * time.Millisecond,
					PeakCPUMilli:  1000,
					PeakMemoryMiB: int64(i + 1),
				},
			},
		})
	}
	recs, fRej, hExcl, err := AggregateVerifiedOutcomes(cands)
	if err != nil || fRej != 0 || hExcl != 0 {
		t.Fatalf("AggregateVerifiedOutcomes err=%v fRej=%d hExcl=%d", err, fRej, hExcl)
	}
	foundOther := false
	for _, r := range recs {
		if r.PolicyVersion == OtherLabel {
			foundOther = true
			if r.ObservedCount != 5 || r.VerifiedProgressCount != 5 {
				t.Fatalf("expected 5 overflow records folded into other, got %+v", r)
			}
		}
	}
	if !foundOther {
		t.Fatalf("expected overflow bucket with PolicyVersion=%q", OtherLabel)
	}
}

func TestWave5LatencyAndPoolBoundaries(t *testing.T) {
	lat := newBoundedLatency(-10)
	if lat.maxWin != DefaultMaxLatencySamples {
		t.Fatalf("expected default maxWin, got %d", lat.maxWin)
	}

	// Small window ring wraparound + negative ignore + overflow bucket.
	small := newBoundedLatency(3)
	small.observe(-5 * time.Millisecond)
	if small.count != 0 {
		t.Fatalf("negative duration must be ignored")
	}
	for _, d := range []time.Duration{
		1 * time.Millisecond,
		10 * time.Millisecond,
		100 * time.Millisecond,
		70000 * time.Millisecond,
		5 * time.Millisecond,
	} {
		small.observe(d)
	}
	snap := small.snapshot()
	if snap.Count != 5 || snap.OverflowCount != 1 || snap.MaxMs != 70000 || !small.filled || small.writeIdx != 2 {
		t.Fatalf("unexpected latency snapshot: %+v filled=%v writeIdx=%d", snap, small.filled, small.writeIdx)
	}
	if snap.Buckets[0].Count != 1 || snap.Buckets[len(snap.Buckets)-1].Count != 4 {
		t.Fatalf("unexpected cumulative buckets: %+v", snap.Buckets)
	}

	// ProjectPoolStatus negative validation & OldestWaitMs conversion.
	validCap := contract.PoolCapacitySnapshot{
		PoolID:          "pool_a",
		PoolIncarnation: "inc_1",
		OwnerEpoch:      1,
		Envelope:        contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
		Free:            contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
	}
	if _, err := ProjectPoolStatus(contract.PoolStatusSnapshot{Capacity: validCap, QuarantinedCount: -1}, 0); !errors.Is(err, contract.ErrInvalidSnapshot) {
		t.Fatalf("expected ErrInvalidSnapshot for negative count, got %v", err)
	}
	if _, err := ProjectPoolStatus(contract.PoolStatusSnapshot{Capacity: validCap, OldestWait: -time.Millisecond}, 0); !errors.Is(err, contract.ErrInvalidSnapshot) {
		t.Fatalf("expected ErrInvalidSnapshot for negative OldestWait, got %v", err)
	}
	pv, err := ProjectPoolStatus(contract.PoolStatusSnapshot{
		PoolID:          "pool_a",
		PoolIncarnation: "inc_1",
		Capacity:        validCap,
		OldestWait:      2500 * time.Millisecond,
	}, 3)
	if err != nil || pv.OldestWaitMs != 2500 || pv.LaunchFailures != 3 {
		t.Fatalf("unexpected ProjectPoolStatus: %+v err=%v", pv, err)
	}
}

func TestWave5MetricsCollectorTransitions(t *testing.T) {
	mc := newMetricsCollector(0, 2)
	if mc.maxPolicyLabels != 2 {
		t.Fatalf("expected maxPolicyLabels=2, got %d", mc.maxPolicyLabels)
	}

	// Driver coverage gap & explicit gap reason.
	mc.recordDriverCoverage([]contract.DriverCoverageStatus{
		{
			Runtime:          contract.RuntimeExec,
			MemberRole:       contract.RoleWorker,
			SupportsPreTurn:  true,
			SupportsPostTurn: false,
			SupportsFailure:  true,
			SupportsCancel:   true,
		},
	})
	st := mc.ensureCoverage(contract.RuntimeExec, contract.RoleWorker)
	if !st.CoverageGap || st.GapReason != contract.ReasonCoverageGap {
		t.Fatalf("expected default coverage gap reason, got %+v", st)
	}

	// Turn event duplicate short-circuit vs gap + missing hook.
	mc.recordTurnEvent(contract.TurnEvent{Runtime: contract.RuntimeExec, MemberRole: contract.RoleWorker}, contract.SequenceObserveResult{Duplicate: true})
	if st.DuplicateEvents != 1 || st.ObservedTurns != 0 {
		t.Fatalf("duplicate event must short-circuit: %+v", st)
	}
	mc.recordTurnEvent(contract.TurnEvent{
		Runtime:     contract.RuntimeExec,
		MemberRole:  contract.RoleWorker,
		MissingHook: true,
	}, contract.SequenceObserveResult{OutOfOrder: true, GapDetected: true, MissingCount: 4})
	if st.ObservedTurns != 1 || st.OutOfOrderEvents != 1 || st.SequenceGaps != 1 || st.MissingEvents != 4 || st.MissingHooks != 1 {
		t.Fatalf("unexpected turn event coverage update: %+v", st)
	}

	// Outcome policy overflow & status counters.
	for i, status := range []contract.OutcomeStatus{
		contract.OutcomeVerifiedProgress,
		contract.OutcomeRejected,
		contract.OutcomeTimeout,
		contract.OutcomeRolledBack,
	} {
		o := contract.Outcome{
			Status:        status,
			PolicyVersion: fmt.Sprintf("p_%d", i),
			WorkloadClass: contract.WorkClassTest,
			VerifiedProgress: contract.ProgressDelta{
				VerifiedCheckpoints: 1,
			},
			ObservedUsage: &contract.ObservedResourceUsage{
				Known:         true,
				CPUDuration:   30 * time.Minute,
				PeakCPUMilli:  int64(1000 * (i + 1)),
				PeakMemoryMiB: int64(512 * (i + 1)),
			},
		}
		mc.recordOutcome(o)
	}
	if mc.outcomePolicy[OtherLabel] != 2 || mc.verifiedCompletions != 1 || mc.quality.ReworkCount != 2 || mc.quality.FailedAttempts != 2 || mc.quality.Timeouts != 1 || mc.quality.Reversals != 1 {
		t.Fatalf("unexpected outcome counters: policy=%v vc=%d quality=%+v", mc.outcomePolicy, mc.verifiedCompletions, mc.quality)
	}

	// Terminal receipt double-quarantine deduplication & lifecycle latency gating.
	base := time.Now().UTC()
	before := base.Add(-time.Second)
	after := base.Add(25 * time.Millisecond)
	mc.recordTerminalReceipt(contract.TerminalReceipt{
		FinalState:        contract.ExecQuarantined,
		TerminationReason: contract.TerminationQuarantined,
		Lifecycle: contract.LifecycleTimestamps{
			QueuedAtUTC:  base,
			HeldAtUTC:    &before, // before queued -> must NOT observe
			StartedAtUTC: &after,  // after queued -> observes 25ms
		},
		Usage: contract.ObservedResourceUsage{Known: false},
	})
	if mc.quality.QuarantinedHolds != 1 || mc.queueDelay.count != 0 || mc.admissionLatency.count != 1 || mc.unknownUsageSamples != 1 {
		t.Fatalf("unexpected terminal receipt state: quality=%+v q=%d adm=%d unk=%d",
			mc.quality, mc.queueDelay.count, mc.admissionLatency.count, mc.unknownUsageSamples)
	}

	// Phase latency & goal lifecycle negative guards.
	if err := mc.recordPhaseLatency(contract.PhaseLatencySample{QueueDelay: -1}); !errors.Is(err, contract.ErrInvalidEvent) {
		t.Fatalf("expected negative phase latency error, got %v", err)
	}
	if err := mc.recordGoalLifecycle(GoalLifecycleSample{TimeToVerifiedCompletion: -1}); !errors.Is(err, contract.ErrInvalidEvent) {
		t.Fatalf("expected negative goal lifecycle error, got %v", err)
	}

	// Operational event default count=0 -> 1 and extra_billable_call.
	if err := mc.recordOperationalEvent(OpEventDissent, "", "", 0); err != nil || mc.quality.DissentCount != 1 {
		t.Fatalf("expected dissent=1, got %d err=%v", mc.quality.DissentCount, err)
	}
	if err := mc.recordOperationalEvent(OpEventExtraBillable, contract.RuntimeExec, contract.RoleWorker, 3); err != nil || st.ExtraBillableCalls != 3 {
		t.Fatalf("expected extra billable=3, got %d err=%v", st.ExtraBillableCalls, err)
	}

	// Snapshot CPU efficiency parity with time.Duration.Hours().
	snap := mc.snapshot()
	wantHours := mc.observedCPUDur.Hours()
	if !snap.CompletionsPerCPUHourKnown || snap.ObservedCPUHours != wantHours || snap.CompletionsPerCPUHour != float64(mc.verifiedCompletions)/wantHours {
		t.Fatalf("unexpected CPU efficiency: got hours=%v rate=%v want hours=%v", snap.ObservedCPUHours, snap.CompletionsPerCPUHour, wantHours)
	}
}
