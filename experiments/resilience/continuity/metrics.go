package continuity

import (
	"slices"
	"sync"
	"time"
)

// SuspensionWindow records one controlled write-suspension interval measured
// using the injected deterministic clock.
type SuspensionWindow struct {
	WindowID         uint64        `json:"window_id"`
	Reason           string        `json:"reason"`
	TargetTier       Tier          `json:"target_tier"`
	FromGen          uint64        `json:"from_gen"`
	ToGen            uint64        `json:"to_gen"`
	FromEpoch        uint64        `json:"from_epoch"`
	ToEpoch          uint64        `json:"to_epoch"`
	StartedAt        time.Time     `json:"started_at"`
	DrainCompletedAt time.Time     `json:"drain_completed_at"`
	ResumedAt        time.Time     `json:"resumed_at"`
	Duration         time.Duration `json:"duration"`
	DrainDuration    time.Duration `json:"drain_duration"`
	InFlightDrained  uint64        `json:"in_flight_drained"`
	RejectedWrites   uint64        `json:"rejected_writes"`
	TimedOut         bool          `json:"timed_out,omitempty"`
}

// UnavailabilitySnapshot summarizes cumulative availability and handoff
// accounting computed strictly from the injected deterministic clock.
type UnavailabilitySnapshot struct {
	WindowStart                 time.Time          `json:"window_start"`
	ObservedAt                  time.Time          `json:"observed_at"`
	TotalObserved               time.Duration      `json:"total_observed"`
	WriteSuspensionCount        uint64             `json:"write_suspension_count"`
	TotalWriteUnavailable       time.Duration      `json:"total_write_unavailable"`
	MaxWriteUnavailable         time.Duration      `json:"max_write_unavailable"`
	LastWriteUnavailable        time.Duration      `json:"last_write_unavailable"`
	CurrentlySuspended          bool               `json:"currently_suspended"`
	CurrentSuspendDuration      time.Duration      `json:"current_suspend_duration"`
	ReadSuspensionCount         uint64             `json:"read_suspension_count"`
	TotalReadUnavailable        time.Duration      `json:"total_read_unavailable"`
	WriteAvailabilityRatio      float64            `json:"write_availability_ratio"`
	ReadAvailabilityRatio       float64            `json:"read_availability_ratio"`
	TotalDrainDuration          time.Duration      `json:"total_drain_duration"`
	MaxDrainDuration            time.Duration      `json:"max_drain_duration"`
	RejectedWritesDuringSuspend uint64             `json:"rejected_writes_during_suspend"`
	StaleOwnerRejections        uint64             `json:"stale_owner_rejections"`
	StaleCoordinatorRejections  uint64             `json:"stale_coordinator_rejections"`
	StaleWorkerRejections       uint64             `json:"stale_worker_rejections"`
	StaleReplicaRejections      uint64             `json:"stale_replica_rejections"`
	DrainTimeouts               uint64             `json:"drain_timeouts"`
	HandoffCount                uint64             `json:"handoff_count"`
	RollbackCount               uint64             `json:"rollback_count"`
	Windows                     []SuspensionWindow `json:"windows"`
}

type metricsTracker struct {
	mu          sync.Mutex
	start       time.Time
	windows     []SuspensionWindow
	active      *SuspensionWindow
	readStart   time.Time
	readActive  bool
	readCount   uint64
	readTotal   time.Duration
	staleCoord  uint64
	staleWorker uint64
	staleRep    uint64
	drainTO     uint64
	handoffs    uint64
	rollbacks   uint64
}

func newMetricsTracker(start time.Time) *metricsTracker {
	return &metricsTracker{start: start.UTC()}
}

func (m *metricsTracker) startSuspension(windowID uint64, reason string, tier Tier, fromGen, toGen, fromEpoch uint64, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := now.UTC()
	m.active = &SuspensionWindow{
		WindowID:   windowID,
		Reason:     reason,
		TargetTier: tier,
		FromGen:    fromGen,
		ToGen:      toGen,
		FromEpoch:  fromEpoch,
		ToEpoch:    fromEpoch,
		StartedAt:  t,
	}
}

func (m *metricsTracker) markDrainComplete(now time.Time, drained uint64, timedOut bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active == nil {
		return
	}
	t := now.UTC()
	m.active.DrainCompletedAt = t
	if !t.Before(m.active.StartedAt) {
		m.active.DrainDuration = t.Sub(m.active.StartedAt)
	}
	m.active.InFlightDrained = drained
	m.active.TimedOut = timedOut
	if timedOut {
		m.drainTO++
	}
}

func (m *metricsTracker) recordRejectedWrite() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active != nil {
		m.active.RejectedWrites++
	}
}

func (m *metricsTracker) endSuspension(now time.Time, toGen, toEpoch uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active == nil {
		return
	}
	t := now.UTC()
	w := *m.active
	w.ToGen = toGen
	w.ToEpoch = toEpoch
	w.ResumedAt = t
	if w.DrainCompletedAt.IsZero() {
		w.DrainCompletedAt = t
		if !t.Before(w.StartedAt) {
			w.DrainDuration = t.Sub(w.StartedAt)
		}
	}
	if !t.Before(w.StartedAt) {
		w.Duration = t.Sub(w.StartedAt)
	}
	m.windows = append(m.windows, w)
	m.active = nil
}

func (m *metricsTracker) recordStaleRejection(tier Tier) {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch tier {
	case TierWorker:
		m.staleWorker++
	case TierReplica:
		m.staleRep++
	case TierNectereCoordinator, TierMemoriaCoordinator:
		m.staleCoord++
	}
}

func (m *metricsTracker) recordHandoff() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.handoffs++
}

func (m *metricsTracker) recordRollback() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rollbacks++
}

func (m *metricsTracker) snapshot(now time.Time) UnavailabilitySnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()

	obs := now.UTC()
	totalObserved := time.Duration(0)
	if !obs.Before(m.start) {
		totalObserved = obs.Sub(m.start)
	}

	var totalWrite, maxWrite, lastWrite, totalDrain, maxDrain time.Duration
	var rejectedWrites uint64
	wins := slices.Clone(m.windows)
	for _, w := range wins {
		totalWrite += w.Duration
		if w.Duration > maxWrite {
			maxWrite = w.Duration
		}
		lastWrite = w.Duration
		totalDrain += w.DrainDuration
		if w.DrainDuration > maxDrain {
			maxDrain = w.DrainDuration
		}
		rejectedWrites += w.RejectedWrites
	}

	suspCount := uint64(len(wins))
	var currentDur time.Duration
	currentlySuspended := m.active != nil
	if m.active != nil {
		suspCount++
		if !obs.Before(m.active.StartedAt) {
			currentDur = obs.Sub(m.active.StartedAt)
		}
		totalWrite += currentDur
		if currentDur > maxWrite {
			maxWrite = currentDur
		}
		if !m.active.DrainCompletedAt.IsZero() {
			totalDrain += m.active.DrainDuration
			if m.active.DrainDuration > maxDrain {
				maxDrain = m.active.DrainDuration
			}
		} else {
			totalDrain += currentDur
			if currentDur > maxDrain {
				maxDrain = currentDur
			}
		}
		rejectedWrites += m.active.RejectedWrites
	}

	readTotal := m.readTotal
	if m.readActive && !obs.Before(m.readStart) {
		readTotal += obs.Sub(m.readStart)
	}

	writeRatio := 1.0
	if totalObserved > 0 {
		avail := totalObserved - totalWrite
		if avail < 0 {
			avail = 0
		}
		writeRatio = float64(avail) / float64(totalObserved)
	} else if totalWrite > 0 {
		writeRatio = 0.0
	}

	readRatio := 1.0
	if totalObserved > 0 {
		avail := totalObserved - readTotal
		if avail < 0 {
			avail = 0
		}
		readRatio = float64(avail) / float64(totalObserved)
	} else if readTotal > 0 {
		readRatio = 0.0
	}

	return UnavailabilitySnapshot{
		WindowStart:                 m.start,
		ObservedAt:                  obs,
		TotalObserved:               totalObserved,
		WriteSuspensionCount:        suspCount,
		TotalWriteUnavailable:       totalWrite,
		MaxWriteUnavailable:         maxWrite,
		LastWriteUnavailable:        lastWrite,
		CurrentlySuspended:          currentlySuspended,
		CurrentSuspendDuration:      currentDur,
		ReadSuspensionCount:         m.readCount,
		TotalReadUnavailable:        readTotal,
		WriteAvailabilityRatio:      writeRatio,
		ReadAvailabilityRatio:       readRatio,
		TotalDrainDuration:          totalDrain,
		MaxDrainDuration:            maxDrain,
		RejectedWritesDuringSuspend: rejectedWrites,
		StaleOwnerRejections:        m.staleCoord + m.staleWorker + m.staleRep,
		StaleCoordinatorRejections:  m.staleCoord,
		StaleWorkerRejections:       m.staleWorker,
		StaleReplicaRejections:      m.staleRep,
		DrainTimeouts:               m.drainTO,
		HandoffCount:                m.handoffs,
		RollbackCount:               m.rollbacks,
		Windows:                     wins,
	}
}
