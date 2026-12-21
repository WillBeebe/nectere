package swarm

import (
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
)

func isTerminalTelemetryPhase(status string) bool {
	result, err := TaskStateTelemetry(TaskStateTelemetryInput{Status: faritext.Exact(status)})
	return err == nil && result.Terminal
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
	lifecycle.SetTaskStatus(rec, newStatus, normalizeTelemetryTime(now))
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
	return lifecycle.CountMemberStates(members)
}

func isSwarmTelemetryActive(st *SwarmSnapshot) bool { return lifecycle.IsSwarmTelemetryActive(st) }

func raiseRuntimePeaks(rm *SwarmRuntimeMetrics, working, waiting, total int) {
	lifecycle.RaiseRuntimePeaks(rm, working, waiting, total)
}

func sampleMemberOccupancyLocked(st *SwarmSnapshot, now time.Time) {
	lifecycle.SampleMemberOccupancy(st, normalizeTelemetryTime(now))
}

func setMemberStateLocked(st *SwarmSnapshot, mem *MemberRecord, newState string, now time.Time) {
	lifecycle.SetMemberState(st, mem, newState, normalizeTelemetryTime(now))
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
