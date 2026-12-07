package swarm

import "time"

func isTerminalTelemetryPhase(status string) bool {
	switch status {
	case TaskStatusAccepted, TaskStatusRejected, TaskStatusIncomplete:
		return true
	default:
		return false
	}
}

func clampElapsedMs(from, to time.Time) int64 {
	if from.IsZero() || to.IsZero() || !to.After(from) {
		return 0
	}
	ms := to.Sub(from).Milliseconds()
	if ms < 0 {
		return 0
	}
	return ms
}

func normalizeTelemetryTime(now time.Time) time.Time {
	if now.IsZero() {
		return time.Now().UTC()
	}
	return now.UTC()
}

func setTaskMilestoneLocked(rec *TaskRecord, status string, ts time.Time) {
	if status == TaskStatusUnclaimed && rec.FirstReadyAt == nil {
		fr := ts
		rec.FirstReadyAt = &fr
	}
	if status == TaskStatusActive && rec.ClaimedAt == nil {
		ca := ts
		rec.ClaimedAt = &ca
	}
}

// initTaskPhaseLocked initializes a TaskRecord's status and phase entry timestamp.
// Caller must hold ls.mu.
func initTaskPhaseLocked(rec *TaskRecord, status string, now time.Time) {
	if rec == nil {
		return
	}
	ts := normalizeTelemetryTime(now)
	rec.Status = status
	entered := ts
	rec.PhaseEnteredAt = &entered
	setTaskMilestoneLocked(rec, status, ts)
}

// setTaskStatusLocked transitions rec.Status to newStatus while accumulating
// elapsed time in the previous non-terminal phase. Caller must hold ls.mu.
func setTaskStatusLocked(rec *TaskRecord, newStatus string, now time.Time) {
	if rec == nil {
		return
	}
	ts := normalizeTelemetryTime(now)
	if rec.Status == newStatus {
		// Preserve PhaseEnteredAt on idempotent transitions, but backfill nil
		// PhaseEnteredAt for legacy snapshots loaded without phase timestamps.
		if rec.PhaseEnteredAt == nil && !isTerminalTelemetryPhase(newStatus) {
			entered := ts
			rec.PhaseEnteredAt = &entered
		}
		setTaskMilestoneLocked(rec, newStatus, ts)
		return
	}

	if rec.Status != "" && !isTerminalTelemetryPhase(rec.Status) && rec.PhaseEnteredAt != nil {
		elapsedMs := clampElapsedMs(*rec.PhaseEnteredAt, ts)
		if rec.PhaseDurationsMs == nil {
			rec.PhaseDurationsMs = make(map[string]int64)
		}
		rec.PhaseDurationsMs[rec.Status] += elapsedMs
	}

	rec.Status = newStatus
	entered := ts
	rec.PhaseEnteredAt = &entered
	setTaskMilestoneLocked(rec, newStatus, ts)
}

// SnapshotTaskPhaseDurations returns a non-mutating copy of rec.PhaseDurationsMs
// including any in-flight duration in the current non-terminal phase up to now.
func SnapshotTaskPhaseDurations(rec *TaskRecord, now time.Time) map[string]int64 {
	if rec == nil {
		return nil
	}
	out := make(map[string]int64, len(rec.PhaseDurationsMs)+1)
	for phase, ms := range rec.PhaseDurationsMs {
		if ms < 0 {
			ms = 0
		}
		out[phase] = ms
	}
	if rec.Status != "" && !isTerminalTelemetryPhase(rec.Status) && rec.PhaseEnteredAt != nil && !rec.PhaseEnteredAt.IsZero() {
		ts := normalizeTelemetryTime(now)
		out[rec.Status] += clampElapsedMs(*rec.PhaseEnteredAt, ts)
	}
	return out
}

func countMemberStates(members map[string]*MemberRecord) (working, waiting, total int) {
	for _, mem := range members {
		if mem == nil || mem.State == MemberStateKilled {
			continue
		}
		total++
		switch mem.State {
		case MemberStateWorking:
			working++
		case MemberStateWaiting:
			waiting++
		}
	}
	return working, waiting, total
}

func isSwarmTelemetryActive(st *SwarmSnapshot) bool {
	return st != nil && (st.Status == "" || st.Status == SwarmStatusActive)
}

// sampleMemberOccupancyLocked advances cumulative WorkingMemberMs/WaitingMemberMs
// up to now and updates peak concurrency counters on st.RuntimeMetrics while the
// swarm is active. Caller must hold ls.mu.
func sampleMemberOccupancyLocked(st *SwarmSnapshot, now time.Time) {
	if st == nil {
		return
	}
	ts := normalizeTelemetryTime(now)
	if st.RuntimeMetrics == nil {
		st.RuntimeMetrics = &SwarmRuntimeMetrics{}
	}
	rm := st.RuntimeMetrics
	working, waiting, total := countMemberStates(st.Members)

	if rm.LastSampleAt != nil && !rm.LastSampleAt.IsZero() {
		elapsedMs := clampElapsedMs(*rm.LastSampleAt, ts)
		rm.WorkingMemberMs += int64(working) * elapsedMs
		rm.WaitingMemberMs += int64(waiting) * elapsedMs
	}
	if isSwarmTelemetryActive(st) {
		if working > rm.PeakConcurrentWorking {
			rm.PeakConcurrentWorking = working
		}
		if waiting > rm.PeakConcurrentWaiting {
			rm.PeakConcurrentWaiting = waiting
		}
		if total > rm.PeakTotalMembers {
			rm.PeakTotalMembers = total
		}
	}
	last := ts
	rm.LastSampleAt = &last
}

// setMemberStateLocked samples occupancy prior to the state change, updates
// mem.State to newState, and updates peak concurrency counts while active.
// Caller must hold ls.mu.
func setMemberStateLocked(st *SwarmSnapshot, mem *MemberRecord, newState string, now time.Time) {
	ts := normalizeTelemetryTime(now)
	if st != nil {
		sampleMemberOccupancyLocked(st, ts)
	}
	if mem != nil {
		mem.State = newState
	}
	if st != nil {
		sampleMemberOccupancyLocked(st, ts)
	}
}

// SnapshotRuntimeMetrics returns a non-mutating copy of st.RuntimeMetrics,
// projecting in-flight occupancy up to now for active swarms and safely
// handling zero-value or nil RuntimeMetrics on legacy snapshots.
func SnapshotRuntimeMetrics(st *SwarmSnapshot, now time.Time) *SwarmRuntimeMetrics {
	if st == nil {
		return &SwarmRuntimeMetrics{}
	}
	active := isSwarmTelemetryActive(st)
	working, waiting, total := countMemberStates(st.Members)
	if st.RuntimeMetrics == nil {
		if !active {
			return &SwarmRuntimeMetrics{}
		}
		return &SwarmRuntimeMetrics{
			PeakConcurrentWorking: working,
			PeakConcurrentWaiting: waiting,
			PeakTotalMembers:      total,
		}
	}

	rm := st.RuntimeMetrics
	out := &SwarmRuntimeMetrics{
		PeakConcurrentWorking: rm.PeakConcurrentWorking,
		PeakConcurrentWaiting: rm.PeakConcurrentWaiting,
		PeakTotalMembers:      rm.PeakTotalMembers,
		WorkingMemberMs:       rm.WorkingMemberMs,
		WaitingMemberMs:       rm.WaitingMemberMs,
	}
	if out.WorkingMemberMs < 0 {
		out.WorkingMemberMs = 0
	}
	if out.WaitingMemberMs < 0 {
		out.WaitingMemberMs = 0
	}
	if active {
		if working > out.PeakConcurrentWorking {
			out.PeakConcurrentWorking = working
		}
		if waiting > out.PeakConcurrentWaiting {
			out.PeakConcurrentWaiting = waiting
		}
		if total > out.PeakTotalMembers {
			out.PeakTotalMembers = total
		}
	}

	if rm.LastSampleAt != nil && !rm.LastSampleAt.IsZero() {
		if active {
			ts := normalizeTelemetryTime(now)
			elapsedMs := clampElapsedMs(*rm.LastSampleAt, ts)
			out.WorkingMemberMs += int64(working) * elapsedMs
			out.WaitingMemberMs += int64(waiting) * elapsedMs
			last := ts
			out.LastSampleAt = &last
		} else {
			last := *rm.LastSampleAt
			out.LastSampleAt = &last
		}
	}
	return out
}
