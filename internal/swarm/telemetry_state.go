package swarm

import "time"

func isTerminalTelemetryPhase(status string) bool {
	return status == TaskStatusAccepted || status == TaskStatusRejected || status == TaskStatusIncomplete
}

func clampElapsedMs(from, to time.Time) int64 {
	if from.IsZero() || to.IsZero() || !to.After(from) {
		return 0
	}
	return max(0, to.Sub(from).Milliseconds())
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

func setTaskStatusLocked(rec *TaskRecord, newStatus string, now time.Time) {
	if rec == nil {
		return
	}
	ts := normalizeTelemetryTime(now)
	if rec.Status == newStatus {
		if rec.PhaseEnteredAt == nil && !isTerminalTelemetryPhase(newStatus) {
			entered := ts
			rec.PhaseEnteredAt = &entered
		}
		setTaskMilestoneLocked(rec, newStatus, ts)
		return
	}
	if rec.Status != "" && !isTerminalTelemetryPhase(rec.Status) && rec.PhaseEnteredAt != nil {
		if rec.PhaseDurationsMs == nil {
			rec.PhaseDurationsMs = make(map[string]int64)
		}
		rec.PhaseDurationsMs[rec.Status] += clampElapsedMs(*rec.PhaseEnteredAt, ts)
	}
	rec.Status = newStatus
	entered := ts
	rec.PhaseEnteredAt = &entered
	setTaskMilestoneLocked(rec, newStatus, ts)
}

// SnapshotTaskPhaseDurations returns a non-mutating copy of rec.PhaseDurationsMs including in-flight elapsed time.
func SnapshotTaskPhaseDurations(rec *TaskRecord, now time.Time) map[string]int64 {
	if rec == nil {
		return nil
	}
	out := make(map[string]int64, len(rec.PhaseDurationsMs)+1)
	for phase, ms := range rec.PhaseDurationsMs {
		out[phase] = max(0, ms)
	}
	if rec.Status != "" && !isTerminalTelemetryPhase(rec.Status) && rec.PhaseEnteredAt != nil && !rec.PhaseEnteredAt.IsZero() {
		out[rec.Status] += clampElapsedMs(*rec.PhaseEnteredAt, normalizeTelemetryTime(now))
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

func raiseRuntimePeaks(rm *SwarmRuntimeMetrics, working, waiting, total int) {
	rm.PeakConcurrentWorking = max(rm.PeakConcurrentWorking, working)
	rm.PeakConcurrentWaiting = max(rm.PeakConcurrentWaiting, waiting)
	rm.PeakTotalMembers = max(rm.PeakTotalMembers, total)
}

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
		raiseRuntimePeaks(rm, working, waiting, total)
	}
	last := ts
	rm.LastSampleAt = &last
}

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

// SnapshotRuntimeMetrics returns a non-mutating copy of st.RuntimeMetrics, projecting active occupancy up to now.
func SnapshotRuntimeMetrics(st *SwarmSnapshot, now time.Time) *SwarmRuntimeMetrics {
	if st == nil {
		return &SwarmRuntimeMetrics{}
	}
	active := isSwarmTelemetryActive(st)
	working, waiting, total := countMemberStates(st.Members)
	if st.RuntimeMetrics == nil {
		out := &SwarmRuntimeMetrics{}
		if active {
			raiseRuntimePeaks(out, working, waiting, total)
		}
		return out
	}
	rm := st.RuntimeMetrics
	out := &SwarmRuntimeMetrics{
		PeakConcurrentWorking: rm.PeakConcurrentWorking,
		PeakConcurrentWaiting: rm.PeakConcurrentWaiting,
		PeakTotalMembers:      rm.PeakTotalMembers,
		WorkingMemberMs:       max(0, rm.WorkingMemberMs),
		WaitingMemberMs:       max(0, rm.WaitingMemberMs),
	}
	if active {
		raiseRuntimePeaks(out, working, waiting, total)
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
