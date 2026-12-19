package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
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
	handled := make(map[string]bool, len(w.handledSteps))
	for key := range w.handledSteps {
		handled[key] = true
	}
	return WatchStatus{handled, maps.Clone(w.witnessRewoken), maps.Clone(w.witnessEscalated), maps.Clone(w.activeRecovered), maps.Clone(w.activeEscalated)}
}
func (w *Watchdog) Timing() (time.Duration, time.Duration, time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.witnessStallTimeout, w.witnessEscalateTimeout, w.activeStallTimeout
}
func (w *Watchdog) LocalWitnessMaxReviewTimeout() time.Duration {
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.localWitnessMaxReviewTimeout <= 0 {
		return defaultLocalWitnessMaxReviewTimeout
	}
	return w.localWitnessMaxReviewTimeout
}
func (w *Watchdog) LivenessTiming() (time.Duration, time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.readyStarvationTimeout, w.ghostWorkingTimeout
}
func (w *Watchdog) WaitingActiveLeaseStallTimeout() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.waitingActiveLeaseStallTimeout
}
func (w *Watchdog) SwarmQuiescenceTimeout() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.swarmQuiescenceTimeout
}
func (w *Watchdog) PeriodicInterval() time.Duration {
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.periodicInterval
}
func (w *Watchdog) SetPeriodicInterval(d time.Duration) {
	if w == nil || d <= 0 {
		return
	}
	w.mu.Lock()
	w.periodicInterval = d
	w.mu.Unlock()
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

// The host may reuse a step index after changing the question, or reopen a
// resolved question. Only strict manual prompts need this extra tracking.
func strictStepBinding(target WatchedMember, ws lsclient.WaitingStep) [32]byte {
	if target.PermissionPolicy != schema.PermissionPolicyStrict {
		return [32]byte{}
	}
	input, _ := json.Marshal([]any{target.SwarmID, target.MemberName, target.ConvID, target.ActiveTaskName, ws.TrajectoryID, ws.Kind, ws.PermissionSpec, ws.Questions})
	return sha256.Sum256(input)
}
