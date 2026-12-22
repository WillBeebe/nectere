package swarm

import (
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

// RecordGraphAck accepts at most one browser acknowledgment per kind from any
// tab. Only roots launched in this process carry a monotonic start timestamp.
func (m *Manager) RecordGraphAck(id string, provisional bool) {
	m.mu.RLock()
	ls := m.swarms[id]
	m.mu.RUnlock()
	if ls == nil || ls.graphLaunch.IsZero() {
		return
	}
	ls.mu.Lock()
	bit := uint8(1)
	if !provisional {
		bit = 2
	}
	first := ls.graphAcks == 0
	if ls.graphAcks&bit == 0 {
		ls.graphAcks |= bit
		telemetry.Default().GraphLaunch.Ack(time.Since(ls.graphLaunch), provisional, first)
		if !ls.promptSubmit.IsZero() {
			telemetry.Default().GraphLaunch.PromptToFirstAck(time.Since(ls.promptSubmit), first)
		}
	}
	ls.mu.Unlock()
}
