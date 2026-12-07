package swarm

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestTelemetryStateTaskPhaseTransitionsAndSnapshot(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	rec := &TaskRecord{Name: "t1"}

	initTaskPhaseLocked(rec, TaskStatusWaitingDeps, t0)
	if rec.Status != TaskStatusWaitingDeps {
		t.Fatalf("expected status %q, got %q", TaskStatusWaitingDeps, rec.Status)
	}
	if rec.PhaseEnteredAt == nil || !rec.PhaseEnteredAt.Equal(t0) {
		t.Fatalf("expected PhaseEnteredAt=%v, got %v", t0, rec.PhaseEnteredAt)
	}
	if rec.FirstReadyAt != nil || rec.ClaimedAt != nil {
		t.Fatalf("expected nil FirstReadyAt/ClaimedAt in waiting_deps, got %v / %v", rec.FirstReadyAt, rec.ClaimedAt)
	}

	// Non-mutating snapshot mid-phase.
	t1 := t0.Add(150 * time.Millisecond)
	snap1 := SnapshotTaskPhaseDurations(rec, t1)
	if snap1[TaskStatusWaitingDeps] != 150 {
		t.Fatalf("expected in-flight waiting_deps=150ms, got %d", snap1[TaskStatusWaitingDeps])
	}
	if len(rec.PhaseDurationsMs) != 0 {
		t.Fatalf("expected SnapshotTaskPhaseDurations to be non-mutating, got %v", rec.PhaseDurationsMs)
	}

	// Transition waiting_deps -> unclaimed -> active -> reported -> reviewed -> accepted.
	t2 := t0.Add(200 * time.Millisecond)
	setTaskStatusLocked(rec, TaskStatusUnclaimed, t2)
	if rec.FirstReadyAt == nil || !rec.FirstReadyAt.Equal(t2) {
		t.Fatalf("expected FirstReadyAt=%v, got %v", t2, rec.FirstReadyAt)
	}

	t3 := t2.Add(300 * time.Millisecond)
	setTaskStatusLocked(rec, TaskStatusActive, t3)
	if rec.ClaimedAt == nil || !rec.ClaimedAt.Equal(t3) {
		t.Fatalf("expected ClaimedAt=%v, got %v", t3, rec.ClaimedAt)
	}

	// Idempotent transition must not reset PhaseEnteredAt.
	setTaskStatusLocked(rec, TaskStatusActive, t3.Add(50*time.Millisecond))
	if !rec.PhaseEnteredAt.Equal(t3) {
		t.Fatalf("expected PhaseEnteredAt to stay %v on idempotent status, got %v", t3, rec.PhaseEnteredAt)
	}

	t4 := t3.Add(500 * time.Millisecond)
	setTaskStatusLocked(rec, TaskStatusReported, t4)
	t5 := t4.Add(100 * time.Millisecond)
	setTaskStatusLocked(rec, TaskStatusReviewed, t5)
	t6 := t5.Add(250 * time.Millisecond)
	setTaskStatusLocked(rec, TaskStatusAccepted, t6)

	// Terminal phase must not accumulate even long after t6.
	t7 := t6.Add(10 * time.Second)
	finalSnap := SnapshotTaskPhaseDurations(rec, t7)
	want := map[string]int64{
		TaskStatusWaitingDeps: 200,
		TaskStatusUnclaimed:   300,
		TaskStatusActive:      500,
		TaskStatusReported:    100,
		TaskStatusReviewed:    250,
	}
	for k, w := range want {
		if finalSnap[k] != w {
			t.Fatalf("phase %q: want %dms, got %dms", k, w, finalSnap[k])
		}
	}
	if _, ok := finalSnap[TaskStatusAccepted]; ok {
		t.Fatalf("expected terminal phase %q not to accumulate, got %v", TaskStatusAccepted, finalSnap[TaskStatusAccepted])
	}

	// Reclaim from rejected must not accumulate rejected duration, and preserves original ClaimedAt.
	rej := &TaskRecord{Name: "t2"}
	initTaskPhaseLocked(rej, TaskStatusActive, t0)
	setTaskStatusLocked(rej, TaskStatusRejected, t0.Add(400*time.Millisecond))
	setTaskStatusLocked(rej, TaskStatusActive, t0.Add(5*time.Second))
	if rej.PhaseDurationsMs[TaskStatusRejected] != 0 {
		t.Fatalf("expected rejected phase not to accumulate, got %d", rej.PhaseDurationsMs[TaskStatusRejected])
	}
	if rej.ClaimedAt == nil || !rej.ClaimedAt.Equal(t0) {
		t.Fatalf("expected original ClaimedAt=%v preserved, got %v", t0, rej.ClaimedAt)
	}
}

func TestTelemetryStateNegativeElapsedClamping(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 12, 0, 10, 0, time.UTC)
	earlier := t0.Add(-5 * time.Second)

	rec := &TaskRecord{Name: "t-clamp"}
	initTaskPhaseLocked(rec, TaskStatusActive, t0)
	if snap := SnapshotTaskPhaseDurations(rec, earlier); snap[TaskStatusActive] != 0 {
		t.Fatalf("expected clamped 0ms for negative elapsed snapshot, got %d", snap[TaskStatusActive])
	}
	setTaskStatusLocked(rec, TaskStatusReported, earlier)
	if rec.PhaseDurationsMs[TaskStatusActive] != 0 {
		t.Fatalf("expected clamped 0ms on negative elapsed transition, got %d", rec.PhaseDurationsMs[TaskStatusActive])
	}

	st := &SwarmSnapshot{
		SwarmID: "swm-clamp",
		Status:  SwarmStatusActive,
		Members: map[string]*MemberRecord{
			"w1": {Name: "w1", State: MemberStateWorking},
		},
	}
	sampleMemberOccupancyLocked(st, t0)
	sampleMemberOccupancyLocked(st, earlier)
	if st.RuntimeMetrics.WorkingMemberMs != 0 {
		t.Fatalf("expected WorkingMemberMs=0 on negative elapsed sample, got %d", st.RuntimeMetrics.WorkingMemberMs)
	}
	snapRM := SnapshotRuntimeMetrics(st, earlier.Add(-time.Second))
	if snapRM.WorkingMemberMs != 0 {
		t.Fatalf("expected SnapshotRuntimeMetrics WorkingMemberMs=0 on negative elapsed, got %d", snapRM.WorkingMemberMs)
	}
}

func TestTelemetryStateMemberOccupancyAndDutyCycle(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	w1 := &MemberRecord{Name: "w1", State: MemberStateWorking}
	w2 := &MemberRecord{Name: "w2", State: MemberStateWaiting}
	st := &SwarmSnapshot{
		SwarmID: "swm-duty",
		Status:  SwarmStatusActive,
		Members: map[string]*MemberRecord{
			"w1": w1,
			"w2": w2,
		},
	}

	sampleMemberOccupancyLocked(st, t0)
	if st.RuntimeMetrics.PeakConcurrentWorking != 1 || st.RuntimeMetrics.PeakConcurrentWaiting != 1 || st.RuntimeMetrics.PeakTotalMembers != 2 {
		t.Fatalf("unexpected initial peaks: %+v", st.RuntimeMetrics)
	}

	// [t0, t0+100ms): w1=working, w2=waiting -> +100ms working, +100ms waiting.
	t1 := t0.Add(100 * time.Millisecond)
	setMemberStateLocked(st, w2, MemberStateWorking, t1)
	if st.RuntimeMetrics.WorkingMemberMs != 100 || st.RuntimeMetrics.WaitingMemberMs != 100 {
		t.Fatalf("unexpected duty cycle at t1: %+v", st.RuntimeMetrics)
	}
	if st.RuntimeMetrics.PeakConcurrentWorking != 2 || st.RuntimeMetrics.PeakTotalMembers != 2 {
		t.Fatalf("expected PeakConcurrentWorking=2 at t1, got %+v", st.RuntimeMetrics)
	}

	// Non-mutating snapshot at t2 = t1 + 250ms: 2 working -> +500ms working = 600ms total.
	t2 := t1.Add(250 * time.Millisecond)
	snapRM := SnapshotRuntimeMetrics(st, t2)
	if snapRM.WorkingMemberMs != 600 || snapRM.WaitingMemberMs != 100 {
		t.Fatalf("unexpected SnapshotRuntimeMetrics at t2: %+v", snapRM)
	}
	// Underlying st.RuntimeMetrics must remain at t1 values.
	if st.RuntimeMetrics.WorkingMemberMs != 100 || !st.RuntimeMetrics.LastSampleAt.Equal(t1) {
		t.Fatalf("expected SnapshotRuntimeMetrics not to mutate st, got %+v", st.RuntimeMetrics)
	}

	// Kill w2 at t2, then complete swarm at t3 = t2 + 100ms.
	setMemberStateLocked(st, w2, MemberStateKilled, t2)
	t3 := t2.Add(100 * time.Millisecond)
	sampleMemberOccupancyLocked(st, t3)
	st.Status = SwarmStatusCompleted

	// Completed swarm must not accumulate post-completion elapsed time.
	completedSnap := SnapshotRuntimeMetrics(st, t3.Add(30*time.Second))
	if completedSnap.WorkingMemberMs != 700 || completedSnap.WaitingMemberMs != 100 {
		t.Fatalf("expected frozen metrics after completion (700/100), got %+v", completedSnap)
	}
	if completedSnap.PeakConcurrentWorking != 2 || completedSnap.PeakTotalMembers != 2 {
		t.Fatalf("expected preserved historical peaks, got %+v", completedSnap)
	}
}

func TestTelemetryStateBackwardCompatibilityJSON(t *testing.T) {
	legacyJSON := `{
		"swarm_id": "swm-legacy",
		"title": "Legacy",
		"goal_purpose": "Compat",
		"status": "active",
		"permission_policy": "auto",
		"coordinator_conversation_id": "c-coord",
		"nexum_goal_id": "g-1",
		"nexum_plan_head": "h-1",
		"members": {
			"w1": {"name": "w1", "role": "worker", "conversation_id": "c-w1", "public_id": "p1", "workspace_mode": "inherit", "state": "working"}
		},
		"tasks": {
			"t1": {"name": "t1", "purpose": "p", "acceptance_criteria": "ac", "scope": "s", "outputs": [], "failure_outputs": [], "dissent_policy": "block_fast", "status": "active"}
		}
	}`

	var st SwarmSnapshot
	if err := json.Unmarshal([]byte(legacyJSON), &st); err != nil {
		t.Fatalf("unmarshal legacy snapshot: %v", err)
	}
	if st.RuntimeMetrics != nil {
		t.Fatalf("expected nil RuntimeMetrics on legacy snapshot, got %+v", st.RuntimeMetrics)
	}

	now := time.Date(2026, 12, 7, 13, 0, 0, 0, time.UTC)
	durations := SnapshotTaskPhaseDurations(st.Tasks["t1"], now)
	if len(durations) != 0 {
		t.Fatalf("expected empty durations for legacy task without PhaseEnteredAt, got %v", durations)
	}
	rm := SnapshotRuntimeMetrics(&st, now)
	if rm.PeakConcurrentWorking != 1 || rm.PeakTotalMembers != 1 || rm.WorkingMemberMs != 0 {
		t.Fatalf("unexpected legacy runtime metrics snapshot: %+v", rm)
	}
	if st.RuntimeMetrics != nil {
		t.Fatalf("expected SnapshotRuntimeMetrics not to mutate legacy snapshot")
	}

	// Verify omitempty on nil fields.
	encoded, err := json.Marshal(&st)
	if err != nil {
		t.Fatalf("marshal legacy snapshot: %v", err)
	}
	raw := string(encoded)
	for _, omitted := range []string{"runtime_metrics", "claimed_at", "first_ready_at", "phase_entered_at", "phase_durations_ms"} {
		if strings.Contains(raw, omitted) {
			t.Fatalf("expected %q to be omitted when nil/empty, got %s", omitted, raw)
		}
	}
}

func TestTelemetryStateTerminalStatusDoesNotRaisePeaks(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 14, 0, 0, 0, time.UTC)
	w1 := &MemberRecord{Name: "w1", State: MemberStateWorking}
	w2 := &MemberRecord{Name: "w2", State: MemberStateWorking}
	st := &SwarmSnapshot{
		SwarmID: "swm-term-peaks",
		Status:  SwarmStatusActive,
		Members: map[string]*MemberRecord{
			"w1": w1,
			"w2": w2,
		},
	}

	sampleMemberOccupancyLocked(st, t0)
	if st.RuntimeMetrics.PeakConcurrentWorking != 2 || st.RuntimeMetrics.PeakConcurrentWaiting != 0 || st.RuntimeMetrics.PeakTotalMembers != 2 {
		t.Fatalf("unexpected active peaks: %+v", st.RuntimeMetrics)
	}

	// Simulate terminal transition (as in lineage.go finishSwarmCascade / Prune):
	// flipping working members to waiting after Status becomes terminal must NOT raise PeakConcurrentWaiting.
	t1 := t0.Add(200 * time.Millisecond)
	sampleMemberOccupancyLocked(st, t1)
	st.Status = SwarmStatusCompleted
	setMemberStateLocked(st, w1, MemberStateWaiting, t1)
	setMemberStateLocked(st, w2, MemberStateWaiting, t1)
	if st.RuntimeMetrics.PeakConcurrentWorking != 2 || st.RuntimeMetrics.PeakConcurrentWaiting != 0 || st.RuntimeMetrics.PeakTotalMembers != 2 {
		t.Fatalf("terminal setMemberStateLocked raised peaks: %+v", st.RuntimeMetrics)
	}

	// Adding more members and sampling directly while terminal must NOT raise any of the three peaks.
	st.Members["w3"] = &MemberRecord{Name: "w3", State: MemberStateWaiting}
	st.Members["w4"] = &MemberRecord{Name: "w4", State: MemberStateWorking}
	sampleMemberOccupancyLocked(st, t1.Add(5*time.Second))
	if st.RuntimeMetrics.PeakConcurrentWorking != 2 || st.RuntimeMetrics.PeakConcurrentWaiting != 0 || st.RuntimeMetrics.PeakTotalMembers != 2 {
		t.Fatalf("terminal sampleMemberOccupancyLocked raised peaks: %+v", st.RuntimeMetrics)
	}

	// SnapshotRuntimeMetrics on a terminal snapshot must NOT raise peaks above recorded values.
	for _, termStatus := range []string{SwarmStatusCompleted, SwarmStatusPruned, SwarmStatusCancelled} {
		st.Status = termStatus
		rm := SnapshotRuntimeMetrics(st, t1.Add(10*time.Second))
		if rm.PeakConcurrentWorking != 2 || rm.PeakConcurrentWaiting != 0 || rm.PeakTotalMembers != 2 {
			t.Fatalf("SnapshotRuntimeMetrics(%q) raised peaks: %+v", termStatus, rm)
		}
	}

	// Legacy terminal snapshot with nil RuntimeMetrics must not raise peaks from 0.
	legacyTerm := &SwarmSnapshot{
		SwarmID: "swm-legacy-term",
		Status:  SwarmStatusCompleted,
		Members: map[string]*MemberRecord{
			"coord": {Name: "coord", State: MemberStateWaiting},
			"w1":    {Name: "w1", State: MemberStateWorking},
		},
	}
	legacyRM := SnapshotRuntimeMetrics(legacyTerm, t1)
	if legacyRM.PeakConcurrentWorking != 0 || legacyRM.PeakConcurrentWaiting != 0 || legacyRM.PeakTotalMembers != 0 {
		t.Fatalf("legacy terminal SnapshotRuntimeMetrics raised peaks: %+v", legacyRM)
	}
	if legacyTerm.RuntimeMetrics != nil {
		t.Fatalf("expected SnapshotRuntimeMetrics not to mutate legacyTerm")
	}

	// Empty status still behaves as active/non-terminal.
	emptyStatus := &SwarmSnapshot{
		SwarmID: "swm-empty-status",
		Members: map[string]*MemberRecord{
			"w1": {Name: "w1", State: MemberStateWorking},
		},
	}
	sampleMemberOccupancyLocked(emptyStatus, t0)
	if emptyStatus.RuntimeMetrics.PeakConcurrentWorking != 1 || emptyStatus.RuntimeMetrics.PeakTotalMembers != 1 {
		t.Fatalf("empty status sampleMemberOccupancyLocked failed to record peaks: %+v", emptyStatus.RuntimeMetrics)
	}
}
