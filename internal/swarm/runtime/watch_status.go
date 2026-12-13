package runtime

import (
	"context"
	"maps"
	"time"
)

// WatchStatus is a detached diagnostic view. Callers never receive runtime maps.
type WatchStatus struct {
	HandledSteps     map[string]bool
	WitnessRewoken   map[string]time.Time
	WitnessEscalated map[string]bool
	ActiveRecovered  map[string]time.Time
	ActiveEscalated  map[string]bool
}

func (w *Watchdog) Status() WatchStatus {
	w.mu.Lock()
	defer w.mu.Unlock()
	return WatchStatus{maps.Clone(w.handledSteps), maps.Clone(w.witnessRewoken), maps.Clone(w.witnessEscalated), maps.Clone(w.activeRecovered), maps.Clone(w.activeEscalated)}
}
func (w *Watchdog) Timing() (time.Duration, time.Duration, time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.witnessStallTimeout, w.witnessEscalateTimeout, w.activeStallTimeout
}
func (w *Watchdog) LivenessTiming() (time.Duration, time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.readyStarvationTimeout, w.ghostWorkingTimeout
}
func (w *Watchdog) SupervisorConversation(id string) string {
	w.coordMu.Lock()
	defer w.coordMu.Unlock()
	return w.coordConvs[id]
}

// Join waits for already scheduled asynchronous observation commands.
func (w *Watchdog) Join() { w.wg.Wait() }
func (w *Watchdog) SetPeriodicHookForTests(h func(context.Context, time.Time)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.periodicHook = h
}
func (w *Watchdog) ResetPeriodicForTests() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.lastPeriodicAt = time.Time{}
}
func (w *Watchdog) ResetRecoveryForTests() {
	w.mu.Lock()
	defer w.mu.Unlock()
	clear(w.activeRecovered)
	clear(w.activeEscalated)
}
