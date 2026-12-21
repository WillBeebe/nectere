package lifecycle

import "github.com/WillBeebe/nectere/v2/internal/swarm/model"
import (
	"time"
)

func CountMemberStates(members map[string]*model.MemberRecord) (working, waiting, total int) {
	for _, mem := range members {
		if mem == nil || mem.State == model.MemberStateKilled {
			continue
		}
		total++
		switch mem.State {
		case model.MemberStateWorking:
			working++
		case model.MemberStateWaiting:
			waiting++
		}
	}
	return working, waiting, total
}

func IsSwarmTelemetryActive(st *model.SwarmSnapshot) bool {
	return st != nil && (st.Status == "" || st.Status == model.SwarmStatusActive)
}

func RaiseRuntimePeaks(rm *model.SwarmRuntimeMetrics, working, waiting, total int) {
	rm.PeakConcurrentWorking = max(rm.PeakConcurrentWorking, working)
	rm.PeakConcurrentWaiting = max(rm.PeakConcurrentWaiting, waiting)
	rm.PeakTotalMembers = max(rm.PeakTotalMembers, total)
}

func SampleMemberOccupancy(st *model.SwarmSnapshot, now time.Time) {
	if st == nil {
		return
	}
	ts := now.UTC()
	if st.RuntimeMetrics == nil {
		st.RuntimeMetrics = &model.SwarmRuntimeMetrics{}
	}
	rm := st.RuntimeMetrics
	working, waiting, total := CountMemberStates(st.Members)
	if rm.LastSampleAt != nil && !rm.LastSampleAt.IsZero() {
		elapsedMs := max(0, ts.Sub(*rm.LastSampleAt).Milliseconds())
		rm.WorkingMemberMs += int64(working) * elapsedMs
		rm.WaitingMemberMs += int64(waiting) * elapsedMs
	}
	if IsSwarmTelemetryActive(st) {
		RaiseRuntimePeaks(rm, working, waiting, total)
	}
	last := ts
	rm.LastSampleAt = &last
}

func SetMemberState(st *model.SwarmSnapshot, mem *model.MemberRecord, newState string, now time.Time) {
	if mem != nil && mem.State == model.MemberStateKilled && newState != model.MemberStateKilled {
		return
	}
	ts := now.UTC()
	if st != nil {
		SampleMemberOccupancy(st, ts)
	}
	if mem != nil {
		mem.State = newState
	}
	if st != nil {
		SampleMemberOccupancy(st, ts)
	}
}
