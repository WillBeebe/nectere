package swarm

import (
	"context"
	"github.com/WillBeebe/nectere/internal/lsclient"
	swarmruntime "github.com/WillBeebe/nectere/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/internal/swarm/runtime/host"
	"time"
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
	debounce     time.Duration
	cancelRemote bool
	taskName     string
	generation   uint64
	dissenter    string
	peer         string
}
type wakeRouter struct{ *swarmruntime.WakeRouter }

func newWakeRouter(ls lsclient.API, debounce time.Duration, onWake func(string, string, uint64, string)) *wakeRouter {
	var h host.WakeHost
	if ls != nil {
		h = host.New(ls)
	}
	return &wakeRouter{swarmruntime.NewWakeRouter(h, debounce, onWake, MaxLocalActiveFromEnv(), nil)}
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
		Debounce:     r.debounce,
		CancelRemote: r.cancelRemote,
		TaskName:     r.taskName,
		Generation:   r.generation,
		Dissenter:    r.dissenter,
		Peer:         r.peer,
	}
}
func (w *wakeRouter) ScheduleEvent(r wakeRequest) { w.WakeRouter.ScheduleEvent(r.runtimeRequest()) }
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
