package swarm

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/swarm/runtime/host"
)

const (
	defaultWakeDebounce       = 200 * time.Millisecond
	urgentWakeDebounce        = 10 * time.Millisecond
	maxCoalesceDeadline       = 150 * time.Millisecond
	urgentMaxCoalesceDeadline = 25 * time.Millisecond
	fanInWakeDebounce         = 800 * time.Millisecond
	wakeTrajCacheTTL          = 50 * time.Millisecond
	maxWakeStepProbes         = 4096
	wakeStepProbeTTL          = 15 * time.Minute
)

// Closed-vocabulary WakeMetrics dispatch outcomes, retry reasons, and deferral reasons.
const (
	wakeOutcomeDelivered         = "ok"
	wakeOutcomeDeferredRetry     = "deferred_retry"
	wakeOutcomeDeferredExhausted = "deferred_exhausted"
	wakeOutcomeSkippedRunning    = "skipped_running"
	wakeOutcomeSkippedKilled     = "skipped_killed"
	wakeOutcomeRateLimited       = "rate_limited"
	wakeOutcomeSendError         = "error"
	wakeOutcomeCanceledStale     = "canceled_stale"

	wakeReasonRunning   = "running"
	wakeReasonRateLimit = "rate_limit"
	wakeReasonSendError = "send_error"
)

type wakeRequest struct {
	swarmID      string
	memberName   string
	convID       string
	modelEnum    string
	seq          uint64
	reason       string
	actionPrompt string
	urgent       bool
	urgentPeer   bool
	fanIn        bool
	commitment   bool
	freshStatus  bool
	debounce     time.Duration
	cancelRemote bool
	taskName     string
	generation   uint64
	dissenter    string
	peer         string
	deliveryKey  string
}
type wakeRouter struct {
	*swarmruntime.WakeRouter
	extMu          sync.RWMutex
	onExternalWake func(wakeRequest) bool
	extSet         atomic.Bool
}

func newWakeRouter(ls lsclient.API, debounce time.Duration, onWake func(string, string, uint64, string)) *wakeRouter {
	var h host.WakeHost
	if ls != nil {
		h = host.New(ls)
	}
	return &wakeRouter{WakeRouter: swarmruntime.NewWakeRouter(h, debounce, onWake, MaxLocalActiveFromEnv(), nil)}
}

func (w *wakeRouter) SetExternalWakeCallback(fn func(wakeRequest) bool) {
	if w == nil {
		return
	}
	w.extMu.Lock()
	w.onExternalWake = fn
	w.extMu.Unlock()
	w.extSet.Store(fn != nil)
}

func (w *wakeRouter) EnsureExternalWakeCallback(fn func(wakeRequest) bool) {
	if w == nil || fn == nil || w.extSet.Load() {
		return
	}
	w.extMu.Lock()
	if w.onExternalWake == nil {
		w.onExternalWake = fn
		w.extSet.Store(true)
	}
	w.extMu.Unlock()
}
func (r wakeRequest) runtimeRequest() swarmruntime.WakeRequest {
	return swarmruntime.WakeRequest{
		SwarmID:      r.swarmID,
		MemberName:   r.memberName,
		ConvID:       r.convID,
		ModelEnum:    r.modelEnum,
		Seq:          r.seq,
		Reason:       r.reason,
		ActionPrompt: r.actionPrompt,
		Urgent:       r.urgent,
		UrgentPeer:   r.urgentPeer,
		FanIn:        r.fanIn,
		Commitment:   r.commitment,
		FreshStatus:  r.freshStatus,
		Debounce:     r.debounce,
		CancelRemote: r.cancelRemote,
		TaskName:     r.taskName,
		Generation:   r.generation,
		Dissenter:    r.dissenter,
		Peer:         r.peer,
		DeliveryKey:  r.deliveryKey,
	}
}

// Schedule converts a wake reason into a wakeRequest and delegates to ScheduleEvent.
// Callers MUST NOT hold any liveSwarm.mu (read or write lock) or Manager.mu.
func (w *wakeRouter) Schedule(swarmID, memberName, convID, modelEnum string, seq uint64, reason string) {
	if w == nil {
		return
	}
	low := strings.ToLower(reason)
	isCommitment := strings.Contains(low, "accord") ||
		strings.Contains(low, "ballot") ||
		strings.Contains(low, "review") ||
		strings.Contains(low, "leased") ||
		strings.Contains(low, "resolved") ||
		strings.Contains(low, "dissent")
	w.ScheduleEvent(wakeRequest{
		swarmID:    swarmID,
		memberName: memberName,
		convID:     convID,
		modelEnum:  modelEnum,
		seq:        seq,
		reason:     reason,
		commitment: isCommitment,
	})
}

// ScheduleEvent routes r through onExternalWake when installed, falling back to
// the embedded runtime WakeRouter queue. Callers MUST NOT hold any liveSwarm.mu
// (read or write lock) or Manager.mu, because onExternalWake (e.g.
// Manager.dispatchExternalWakeRequest) may acquire both synchronously.
func (w *wakeRouter) ScheduleEvent(r wakeRequest) {
	if w == nil {
		return
	}
	if w.extSet.Load() {
		w.extMu.RLock()
		fn := w.onExternalWake
		w.extMu.RUnlock()
		if fn != nil && fn(r) {
			return
		}
	}
	w.WakeRouter.ScheduleEvent(r.runtimeRequest())
}
func (w *wakeRouter) cachedSummaries(ctx context.Context, fresh bool) (map[string]lsclient.TrajectorySummary, error) {
	return w.CachedSummaries(ctx, fresh)
}
func (w *wakeRouter) resolveDebounceLocked(r wakeRequest) time.Duration {
	return w.DebounceFor(r.runtimeRequest())
}
func extractMentions(s string) []string { return swarmruntime.ExtractMentions(s) }
func isComlinkConvID(s string) bool     { return swarmruntime.IsComlinkConvID(s) }
func isRemoteCancelNotification(r wakeRequest) bool {
	return swarmruntime.IsRemoteCancelNotification(r.runtimeRequest())
}
func buildRemoteCancelRequestFromWake(r wakeRequest) RemoteTaskCancelRequest {
	return swarmruntime.BuildRemoteCancelRequestFromWake(r.runtimeRequest())
}
