package swarm

import "io"

// closeFailedStartup releases constructed owners without waiting on the dirty
// flusher/archive loops that have not started, or persisting a failed recovery.
func (m *Manager) closeFailedStartup() {
	if m == nil {
		return
	}
	m.closing.Store(true)
	m.deliveries.Stop()
	if pool := m.execProcesses.Load(); pool != nil {
		pool.Close()
	}
	if m.waker != nil {
		m.waker.Stop()
	}
	if m.promptSupervisor != nil {
		m.promptSupervisor.Stop()
	}
	m.stopWorkspaceDebounceTimers()
	if m.wsBus != nil {
		m.wsBus.close()
	}
	for _, ls := range m.swarms {
		UnregisterBlackboardPutHook(ls.swarmID)
		_ = ls.residency.MarkClosing()
	}
	_ = m.storeRegistry.Close()
	m.closeEffectOutboxes()
	if closer, ok := m.backend.(io.Closer); ok {
		_ = closer.Close()
	}
}
