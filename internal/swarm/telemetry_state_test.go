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
	wantTrue(t, rec.Status == TaskStatusWaitingDeps && rec.PhaseEnteredAt != nil && rec.PhaseEnteredAt.Equal(t0) && rec.FirstReadyAt == nil && rec.ClaimedAt == nil, "unexpected init state: %+v", rec)
	snap := SnapshotTaskPhaseDurations(rec, t0.Add(150*time.Millisecond))
	wantEq(t, snap[TaskStatusWaitingDeps], int64(150), "mid-phase snapshot")
	wantEq(t, len(rec.PhaseDurationsMs), 0, "stored durations should be empty")

	t2 := t0.Add(200 * time.Millisecond)
	setTaskStatusLocked(rec, TaskStatusUnclaimed, t2)
	wantTrue(t, rec.FirstReadyAt != nil && rec.FirstReadyAt.Equal(t2), "FirstReadyAt=%v want %v", rec.FirstReadyAt, t2)
	t3 := t2.Add(300 * time.Millisecond)
	setTaskStatusLocked(rec, TaskStatusActive, t3)
	wantTrue(t, rec.ClaimedAt != nil && rec.ClaimedAt.Equal(t3), "ClaimedAt=%v want %v", rec.ClaimedAt, t3)
	// Idempotent transition must not reset PhaseEnteredAt.
	setTaskStatusLocked(rec, TaskStatusActive, t3.Add(50*time.Millisecond))
	wantTrue(t, rec.PhaseEnteredAt.Equal(t3), "idempotent transition mutated PhaseEnteredAt: %v", rec.PhaseEnteredAt)

	t4, t5, t6 := t3.Add(500*time.Millisecond), t3.Add(600*time.Millisecond), t3.Add(850*time.Millisecond)
	setTaskStatusLocked(rec, TaskStatusReported, t4)
	setTaskStatusLocked(rec, TaskStatusReviewed, t5)
	setTaskStatusLocked(rec, TaskStatusAccepted, t6)

	finalSnap := SnapshotTaskPhaseDurations(rec, t6.Add(10*time.Second))
	for phase, want := range map[string]int64{
		TaskStatusWaitingDeps: 200, TaskStatusUnclaimed: 300, TaskStatusActive: 500, TaskStatusReported: 100, TaskStatusReviewed: 250,
	} {
		wantEq(t, finalSnap[phase], want, "phase", phase)
	}
	_, hasTerminal := finalSnap[TaskStatusAccepted]
	wantTrue(t, !hasTerminal, "terminal phase %q accumulated", TaskStatusAccepted)

	rej := &TaskRecord{Name: "t2"}
	initTaskPhaseLocked(rej, TaskStatusActive, t0)
	setTaskStatusLocked(rej, TaskStatusRejected, t0.Add(400*time.Millisecond))
	setTaskStatusLocked(rej, TaskStatusActive, t0.Add(5*time.Second))
	wantTrue(t, rej.PhaseDurationsMs[TaskStatusRejected] == 0 && rej.ClaimedAt != nil && rej.ClaimedAt.Equal(t0), "reclaim from rejected: %+v", rej)
}

func TestTelemetryStateNegativeElapsedClamping(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 12, 0, 10, 0, time.UTC)
	earlier := t0.Add(-5 * time.Second)

	rec := &TaskRecord{Name: "t-clamp"}
	initTaskPhaseLocked(rec, TaskStatusActive, t0)
	wantEq(t, SnapshotTaskPhaseDurations(rec, earlier)[TaskStatusActive], int64(0), "clamped snapshot")
	setTaskStatusLocked(rec, TaskStatusReported, earlier)
	wantEq(t, rec.PhaseDurationsMs[TaskStatusActive], int64(0), "clamped transition")

	st := &SwarmSnapshot{SwarmID: "swm-clamp", Status: SwarmStatusActive, Members: map[string]*MemberRecord{"w1": {Name: "w1", State: MemberStateWorking}}}
	sampleMemberOccupancyLocked(st, t0)
	sampleMemberOccupancyLocked(st, earlier)
	wantTrue(t, st.RuntimeMetrics.WorkingMemberMs == 0 && SnapshotRuntimeMetrics(st, earlier.Add(-time.Second)).WorkingMemberMs == 0, "expected clamped 0ms occupancy")
}

func TestTelemetryStateMemberOccupancyAndDutyCycle(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	w1, w2 := &MemberRecord{Name: "w1", State: MemberStateWorking}, &MemberRecord{Name: "w2", State: MemberStateWaiting}
	st := &SwarmSnapshot{SwarmID: "swm-duty", Status: SwarmStatusActive, Members: map[string]*MemberRecord{"w1": w1, "w2": w2}}

	sampleMemberOccupancyLocked(st, t0)
	wantTrue(t, st.RuntimeMetrics.PeakConcurrentWorking == 1 && st.RuntimeMetrics.PeakConcurrentWaiting == 1 && st.RuntimeMetrics.PeakTotalMembers == 2, "initial peaks: %+v", st.RuntimeMetrics)

	t1 := t0.Add(100 * time.Millisecond)
	setMemberStateLocked(st, w2, MemberStateWorking, t1)
	wantTrue(t, st.RuntimeMetrics.WorkingMemberMs == 100 && st.RuntimeMetrics.WaitingMemberMs == 100 && st.RuntimeMetrics.PeakConcurrentWorking == 2, "metrics at t1: %+v", st.RuntimeMetrics)

	t2 := t1.Add(250 * time.Millisecond)
	snapRM := SnapshotRuntimeMetrics(st, t2)
	wantTrue(t, snapRM.WorkingMemberMs == 600 && snapRM.WaitingMemberMs == 100, "snapshot at t2: %+v", snapRM)
	wantTrue(t, st.RuntimeMetrics.WorkingMemberMs == 100 && st.RuntimeMetrics.LastSampleAt.Equal(t1), "SnapshotRuntimeMetrics mutated st: %+v", st.RuntimeMetrics)

	setMemberStateLocked(st, w2, MemberStateKilled, t2)
	t3 := t2.Add(100 * time.Millisecond)
	sampleMemberOccupancyLocked(st, t3)
	st.Status = SwarmStatusCompleted
	comp := SnapshotRuntimeMetrics(st, t3.Add(30*time.Second))
	wantTrue(t, comp.WorkingMemberMs == 700 && comp.WaitingMemberMs == 100 && comp.PeakConcurrentWorking == 2 && comp.PeakTotalMembers == 2, "completed metrics: %+v", comp)
}

func TestTelemetryStateBackwardCompatibilityJSON(t *testing.T) {
	legacyJSON := `{"swarm_id":"swm-legacy","title":"Legacy","goal_purpose":"Compat","status":"active","permission_policy":"auto","coordinator_conversation_id":"c-coord","nexum_goal_id":"g-1","nexum_plan_head":"h-1","members":{"w1":{"name":"w1","role":"worker","conversation_id":"c-w1","public_id":"p1","workspace_mode":"inherit","state":"working"}},"tasks":{"t1":{"name":"t1","purpose":"p","acceptance_criteria":"ac","scope":"s","outputs":[],"failure_outputs":[],"dissent_policy":"block_fast","status":"active"}}}`
	var st SwarmSnapshot
	noErr(t, json.Unmarshal([]byte(legacyJSON), &st), "unmarshal legacy")
	wantTrue(t, st.RuntimeMetrics == nil, "expected nil RuntimeMetrics, got %+v", st.RuntimeMetrics)
	now := time.Date(2026, 12, 7, 13, 0, 0, 0, time.UTC)
	wantEq(t, len(SnapshotTaskPhaseDurations(st.Tasks["t1"], now)), 0, "legacy durations empty")
	rm := SnapshotRuntimeMetrics(&st, now)
	wantTrue(t, rm.PeakConcurrentWorking == 1 && rm.PeakTotalMembers == 1 && rm.WorkingMemberMs == 0 && st.RuntimeMetrics == nil, "unexpected legacy snapshot: %+v", rm)
	encoded, err := json.Marshal(&st)
	noErr(t, err, "marshal legacy")
	raw := string(encoded)
	for _, omitted := range []string{"runtime_metrics", "claimed_at", "first_ready_at", "phase_entered_at", "phase_durations_ms"} {
		wantTrue(t, !strings.Contains(raw, omitted), "expected %q omitted, got %s", omitted, raw)
	}
}

func TestTelemetryStateTerminalStatusDoesNotRaisePeaks(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 14, 0, 0, 0, time.UTC)
	w1, w2 := &MemberRecord{Name: "w1", State: MemberStateWorking}, &MemberRecord{Name: "w2", State: MemberStateWorking}
	st := &SwarmSnapshot{SwarmID: "swm-term-peaks", Status: SwarmStatusActive, Members: map[string]*MemberRecord{"w1": w1, "w2": w2}}

	sampleMemberOccupancyLocked(st, t0)
	t1 := t0.Add(200 * time.Millisecond)
	sampleMemberOccupancyLocked(st, t1)
	st.Status = SwarmStatusCompleted
	setMemberStateLocked(st, w1, MemberStateWaiting, t1)
	setMemberStateLocked(st, w2, MemberStateWaiting, t1)
	st.Members["w3"], st.Members["w4"] = &MemberRecord{Name: "w3", State: MemberStateWaiting}, &MemberRecord{Name: "w4", State: MemberStateWorking}
	sampleMemberOccupancyLocked(st, t1.Add(5*time.Second))
	wantTrue(t, st.RuntimeMetrics.PeakConcurrentWorking == 2 && st.RuntimeMetrics.PeakConcurrentWaiting == 0 && st.RuntimeMetrics.PeakTotalMembers == 2, "terminal updates raised peaks: %+v", st.RuntimeMetrics)
	for _, term := range []string{SwarmStatusCompleted, SwarmStatusPruned, SwarmStatusCancelled} {
		st.Status = term
		rm := SnapshotRuntimeMetrics(st, t1.Add(10*time.Second))
		wantTrue(t, rm.PeakConcurrentWorking == 2 && rm.PeakConcurrentWaiting == 0 && rm.PeakTotalMembers == 2, "SnapshotRuntimeMetrics(%q) raised peaks: %+v", term, rm)
	}

	legacyTerm := &SwarmSnapshot{SwarmID: "swm-legacy-term", Status: SwarmStatusCompleted, Members: map[string]*MemberRecord{"coord": {Name: "coord", State: MemberStateWaiting}, "w1": {Name: "w1", State: MemberStateWorking}}}
	rm := SnapshotRuntimeMetrics(legacyTerm, t1)
	wantTrue(t, rm.PeakConcurrentWorking == 0 && rm.PeakConcurrentWaiting == 0 && rm.PeakTotalMembers == 0 && legacyTerm.RuntimeMetrics == nil, "legacy terminal raised peaks: %+v", rm)

	emptyStatus := &SwarmSnapshot{SwarmID: "swm-empty", Members: map[string]*MemberRecord{"w1": {Name: "w1", State: MemberStateWorking}}}
	sampleMemberOccupancyLocked(emptyStatus, t0)
	wantTrue(t, emptyStatus.RuntimeMetrics.PeakConcurrentWorking == 1 && emptyStatus.RuntimeMetrics.PeakTotalMembers == 1, "empty status peaks: %+v", emptyStatus.RuntimeMetrics)
}
