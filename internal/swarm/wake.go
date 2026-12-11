package swarm

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/telemetry"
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

type wakeStepProbe struct {
	deliveredAt   time.Time
	baseStepCount uint32
	hasBase       bool
}

var defaultRunningRetryBackoffs = []time.Duration{
	150 * time.Millisecond,
	300 * time.Millisecond,
	600 * time.Millisecond,
	1200 * time.Millisecond,
	2500 * time.Millisecond,
	5000 * time.Millisecond,
}

var mentionRe = regexp.MustCompile(`(?:^|[^a-zA-Z0-9_-])@([a-zA-Z0-9][a-zA-Z0-9_-]{0,31})`)

// extractMentions extracts unique lowercase @member tokens from message text.
func extractMentions(text string) []string {
	matches := mentionRe.FindAllStringSubmatch(text, -1)
	if len(matches) == 0 {
		return nil
	}
	var out []string
	for _, m := range matches {
		name := strings.ToLower(strings.TrimSpace(m[1]))
		if name != "" && !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	return out
}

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

type wakeTarget struct {
	swarmID       string
	memberName    string
	convID        string
	modelEnum     string
	reasons       []string
	actionPrompts []string
	latestSeq     uint64
	commitment    bool
	urgent        bool
	urgentPeer    bool
	fanIn         bool
	retryCount    int
	firstQueuedAt time.Time
	urgentSince   time.Time
}

// wakeRouter coalesces rapid bursts of Nexum events / @mentions and wakes
// parked swarm members at zero idle token cost via SendUserCascadeMessage,
// using adaptive debouncing (50ms urgent handoffs, 800ms fan-in bursts),
// bounded RUNNING retry backoff with PendingWakeSeq tracking, and actionable prompts.
type wakeRouter struct {
	ls lsclient.API

	mu             sync.Mutex
	debounce       time.Duration
	urgentDebounce time.Duration
	fanInDebounce  time.Duration
	retryBackoffs  []time.Duration
	pending        map[string]*wakeTarget // key: swarmID + ":" + memberName
	timers         map[string]*time.Timer
	onWake         func(swarmID, memberName string, seq uint64, reason string)
	onWakeDeferred func(swarmID, memberName string, seq uint64, reason string)
	onRateLimit    func(swarmID, memberName, modelEnum string)
	isWaiting      func(swarmID, memberName string) bool
	kickoffPrefix  func(swarmID, memberName string) string
	steeringPrefix func(swarmID, memberName string) string
	swarmPrefix    func(swarmID, convID string) string
	remoteCanceler RemoteTaskCanceler
	cancelRemoteFn func(ctx context.Context, req RemoteTaskCancelRequest) error
	closed         bool
	wg             sync.WaitGroup

	sem         chan struct{}
	trajMu      sync.Mutex
	trajCache   map[string]lsclient.TrajectorySummary
	trajAt      time.Time
	trajFlight  usageFlightGroup[map[string]lsclient.TrajectorySummary]
	metrics     atomic.Pointer[telemetry.WakeMetrics]
	stepProbeMu sync.Mutex
	stepProbes  map[string]wakeStepProbe
}

func newWakeRouter(ls lsclient.API, debounce time.Duration, onWake func(swarmID, memberName string, seq uint64, reason string)) *wakeRouter {
	if debounce <= 0 {
		debounce = defaultWakeDebounce
	}
	semCap := MaxLocalActiveFromEnv()
	if semCap < 64 {
		semCap = 64
	}
	w := &wakeRouter{
		ls:             ls,
		debounce:       debounce,
		urgentDebounce: urgentWakeDebounce,
		fanInDebounce:  fanInWakeDebounce,
		retryBackoffs:  slices.Clone(defaultRunningRetryBackoffs),
		pending:        make(map[string]*wakeTarget),
		timers:         make(map[string]*time.Timer),
		onWake:         onWake,
		sem:            make(chan struct{}, semCap),
		stepProbes:     make(map[string]wakeStepProbe),
	}
	w.metrics.Store(telemetry.Default().Wake)
	return w
}

// SetWakeMetrics sets the WakeMetrics collector (nil resets to telemetry.Default().Wake).
func (w *wakeRouter) SetWakeMetrics(m *telemetry.WakeMetrics) {
	if w == nil {
		return
	}
	if m == nil {
		m = telemetry.Default().Wake
	}
	w.metrics.Store(m)
}

func (w *wakeRouter) wakeMetrics() *telemetry.WakeMetrics {
	if w == nil {
		return nil
	}
	if m := w.metrics.Load(); m != nil {
		return m
	}
	return telemetry.Default().Wake
}

func (w *wakeRouter) SetCallbacks(
	onDeferred func(swarmID, memberName string, seq uint64, reason string),
	isWaiting func(swarmID, memberName string) bool,
	kickoffPrefix func(swarmID, memberName string) string,
) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.onWakeDeferred = onDeferred
	w.isWaiting = isWaiting
	w.kickoffPrefix = kickoffPrefix
	w.mu.Unlock()
}

func (w *wakeRouter) SetSwarmPrefixCallback(fn func(swarmID, convID string) string) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.swarmPrefix = fn
	w.mu.Unlock()
}

func (w *wakeRouter) SetSteeringPrefixCallback(fn func(swarmID, memberName string) string) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.steeringPrefix = fn
	w.mu.Unlock()
}

func (w *wakeRouter) SetRateLimitCallback(fn func(swarmID, memberName, modelEnum string)) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.onRateLimit = fn
	w.mu.Unlock()
}

// SetRemoteCanceler configures an optional RemoteTaskCanceler used when cancel or
// supersede wake notifications target synthetic "comlink:*" conversations.
func (w *wakeRouter) SetRemoteCanceler(canceler RemoteTaskCanceler) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.remoteCanceler = canceler
	w.mu.Unlock()
}

// SetCancelRemoteCallback configures the Manager hook (typically m.cancelRemoteTask)
// used when cancel or supersede wake notifications target synthetic "comlink:*" conversations.
func (w *wakeRouter) SetCancelRemoteCallback(fn func(ctx context.Context, req RemoteTaskCancelRequest) error) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.cancelRemoteFn = fn
	w.mu.Unlock()
}

func (w *wakeRouter) SetDebounce(d time.Duration) {
	if w == nil || d <= 0 {
		return
	}
	w.mu.Lock()
	w.debounce = d
	if d < w.urgentDebounce {
		w.urgentDebounce = d
	}
	w.fanInDebounce = d
	w.mu.Unlock()
}

func (w *wakeRouter) SetAdaptiveDebounces(urgent, normal, fanIn time.Duration) {
	if w == nil {
		return
	}
	w.mu.Lock()
	if urgent > 0 {
		w.urgentDebounce = urgent
	}
	if normal > 0 {
		w.debounce = normal
	}
	if fanIn > 0 {
		w.fanInDebounce = fanIn
	}
	w.mu.Unlock()
}

func (w *wakeRouter) SetRetryBackoffs(backoffs []time.Duration) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.retryBackoffs = slices.Clone(backoffs)
	w.mu.Unlock()
}

// FlushDeferredForMember immediately reschedules any queued RUNNING-retry timer for
// (swarmID, memberName) to fire urgently once the conversation parks cleanly.
func (w *wakeRouter) FlushDeferredForMember(swarmID, memberName string) bool {
	if w == nil || swarmID == "" || memberName == "" {
		return false
	}
	key := swarmID + ":" + memberName
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return false
	}
	t, ok := w.pending[key]
	if !ok || t == nil {
		return false
	}
	t.retryCount = 0
	t.urgent = true
	delay := w.urgentDebounce
	if delay <= 0 {
		delay = urgentWakeDebounce
	}
	if timer, exists := w.timers[key]; exists {
		timer.Reset(delay)
	} else {
		w.timers[key] = time.AfterFunc(delay, func() {
			w.flush(key)
		})
	}
	return true
}

// CancelStale cancels any pending debounced wake timer for (swarmID, memberName)
// whose latestSeq is already covered by readSeq, preventing a stale timer from
// firing after MarkWait parks the member and flipping its state back to working.
func (w *wakeRouter) CancelStale(swarmID, memberName string, readSeq uint64) {
	if w == nil || readSeq == 0 {
		return
	}
	key := swarmID + ":" + memberName
	canceled := false
	w.mu.Lock()
	if t, ok := w.pending[key]; ok && t.latestSeq <= readSeq {
		if timer, exists := w.timers[key]; exists {
			timer.Stop()
			delete(w.timers, key)
		}
		delete(w.pending, key)
		canceled = true
	}
	w.mu.Unlock()
	if canceled {
		w.wakeMetrics().ObserveDispatch(wakeOutcomeCanceledStale)
	}
}

// Stop cancels all pending wake timers and waits for any in-flight wake flushes to exit.
func (w *wakeRouter) Stop() {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.closed = true
	for k, t := range w.timers {
		t.Stop()
		delete(w.timers, k)
	}
	for k := range w.pending {
		delete(w.pending, k)
	}
	w.mu.Unlock()
	w.stepProbeMu.Lock()
	clear(w.stepProbes)
	w.stepProbeMu.Unlock()
	w.wg.Wait()
}

// Schedule preserves backward compatibility with existing callers (including accords.go).
func (w *wakeRouter) Schedule(swarmID, memberName, convID, modelEnum string, seq uint64, reason string) {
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

func (w *wakeRouter) resolveDebounceLocked(req wakeRequest) time.Duration {
	if req.debounce > 0 {
		return req.debounce
	}
	if req.urgent {
		return w.urgentDebounce
	}
	if req.fanIn {
		return w.fanInDebounce
	}
	return w.debounce
}

var (
	quotedWakeTaskRe  = regexp.MustCompile(`(?i)\btask\s+["'` + "`" + `']([a-zA-Z0-9._:-]+)["'` + "`" + `']`)
	wakeDissenterByRe = regexp.MustCompile(`(?i)(?:superseded_by:|by\s+)@([a-zA-Z0-9][a-zA-Z0-9._-]*)`)
	wakeGenRe         = regexp.MustCompile(`(?i)\bgen(?:eration)?[=\s]+(\d+)\b`)
)

func isComlinkConvID(convID string) bool {
	return strings.HasPrefix(strings.TrimSpace(convID), "comlink:")
}

func isRemoteCancelNotification(req wakeRequest) bool {
	if req.cancelRemote {
		return true
	}
	lowReason := strings.ToLower(strings.TrimSpace(req.reason))
	lowPrompt := strings.ToLower(strings.TrimSpace(req.actionPrompt))
	// Casual @member board chat mentions must not abort in-flight remote tasks.
	isBoardChat := strings.HasPrefix(lowReason, "@") && strings.Contains(lowReason, " posted #")
	if isBoardChat && !req.commitment {
		return false
	}
	// Auto-reclaim assignments and child-swarm-pruned parent wakeups are forward work, not cancellations.
	if strings.Contains(lowReason, "->reclaimed") || strings.Contains(lowReason, "reclaimed (") || strings.Contains(lowReason, "child swarm ") {
		return false
	}
	for _, tok := range []string{"cancel", "supersed", "revok", "abort"} {
		if strings.Contains(lowReason, tok) {
			return true
		}
	}
	for _, tok := range []string{"nectere supersede", "is superseded", "was fast-rejected", "task canceled", "task cancelled", "lease revoked"} {
		if strings.Contains(lowPrompt, tok) {
			return true
		}
	}
	return false
}

func buildRemoteCancelRequestFromWake(req wakeRequest) RemoteTaskCancelRequest {
	convID := strings.TrimSpace(req.convID)
	swarmID := strings.TrimSpace(req.swarmID)
	memberName := strings.TrimSpace(req.memberName)
	if (swarmID == "" || memberName == "") && strings.HasPrefix(convID, "comlink:") {
		parts := strings.SplitN(strings.TrimPrefix(convID, "comlink:"), ":", 2)
		if len(parts) == 2 {
			if swarmID == "" {
				swarmID = strings.TrimSpace(parts[0])
			}
			if memberName == "" {
				memberName = strings.TrimSpace(parts[1])
			}
		}
	}
	taskName := strings.TrimSpace(req.taskName)
	if taskName == "" {
		if m := quotedWakeTaskRe.FindStringSubmatch(req.reason); len(m) >= 2 {
			taskName = strings.TrimSpace(m[1])
		} else if m := quotedWakeTaskRe.FindStringSubmatch(req.actionPrompt); len(m) >= 2 {
			taskName = strings.TrimSpace(m[1])
		}
	}
	dissenter := strings.TrimSpace(req.dissenter)
	if dissenter == "" {
		if m := wakeDissenterByRe.FindStringSubmatch(req.reason); len(m) >= 2 {
			dissenter = strings.TrimSpace(m[1])
		} else if m := wakeDissenterByRe.FindStringSubmatch(req.actionPrompt); len(m) >= 2 {
			dissenter = strings.TrimSpace(m[1])
		}
	}
	gen := req.generation
	if gen == 0 {
		for _, text := range []string{req.reason, req.actionPrompt} {
			if m := wakeGenRe.FindStringSubmatch(text); len(m) >= 2 {
				var parsed uint64
				if _, err := fmt.Sscanf(m[1], "%d", &parsed); err == nil && parsed > 0 {
					gen = parsed
					break
				}
			}
		}
	}
	reason := strings.TrimSpace(req.reason)
	if reason == "" {
		reason = "wake_remote_cancel"
	}
	return RemoteTaskCancelRequest{
		SwarmID:    swarmID,
		Peer:       strings.TrimSpace(req.peer),
		MemberName: memberName,
		TaskName:   taskName,
		Generation: gen,
		ConvID:     convID,
		Dissenter:  dissenter,
		Reason:     reason,
	}
}

func (w *wakeRouter) dispatchRemoteCancel(req wakeRequest) {
	if w == nil {
		return
	}
	cancelReq := buildRemoteCancelRequestFromWake(req)
	key := cancelReq.SwarmID + ":" + cancelReq.MemberName

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	if timer, exists := w.timers[key]; exists {
		timer.Stop()
		delete(w.timers, key)
	}
	delete(w.pending, key)
	canceler := w.remoteCanceler
	cancelFn := w.cancelRemoteFn
	if canceler == nil && cancelFn == nil {
		w.mu.Unlock()
		return
	}
	w.wg.Add(1)
	w.mu.Unlock()

	go func() {
		defer w.wg.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var err error
		if canceler != nil {
			err = canceler.CancelRemoteTask(ctx, cancelReq)
		} else if cancelFn != nil {
			err = cancelFn(ctx, cancelReq)
		}
		if err != nil {
			w.wakeMetrics().ObserveDispatch(wakeOutcomeSendError)
		} else {
			w.wakeMetrics().ObserveDispatch(wakeOutcomeCanceledStale)
		}
	}()
}

func (w *wakeRouter) ScheduleEvent(req wakeRequest) {
	if w == nil {
		return
	}
	convID := strings.TrimSpace(req.convID)
	if convID == "" || activeconv.IsExecConvID(convID) {
		return
	}
	if isComlinkConvID(convID) {
		if isRemoteCancelNotification(req) {
			req.convID = convID
			w.dispatchRemoteCancel(req)
		}
		return
	}
	if w.ls == nil {
		return
	}
	key := req.swarmID + ":" + req.memberName
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}

	now := time.Now()
	delay := w.resolveDebounceLocked(req)
	coalesced := false
	t, ok := w.pending[key]
	if !ok {
		var urgentSince time.Time
		if req.urgent {
			urgentSince = now
		}
		t = &wakeTarget{
			swarmID:       req.swarmID,
			memberName:    req.memberName,
			convID:        req.convID,
			modelEnum:     req.modelEnum,
			latestSeq:     req.seq,
			commitment:    req.commitment,
			urgent:        req.urgent,
			urgentPeer:    req.urgentPeer,
			fanIn:         req.fanIn,
			firstQueuedAt: now,
			urgentSince:   urgentSince,
		}
		w.pending[key] = t
	} else {
		coalesced = true
		if t.firstQueuedAt.IsZero() {
			t.firstQueuedAt = now
		}
		if req.seq > t.latestSeq {
			t.latestSeq = req.seq
		}
		if req.modelEnum != "" {
			t.modelEnum = req.modelEnum
		}
		if req.commitment {
			t.commitment = true
		}
		if req.urgentPeer {
			t.urgentPeer = true
		}
		if req.urgent {
			if !t.urgent && t.urgentSince.IsZero() {
				t.urgentSince = now
			}
			t.urgent = true
			t.fanIn = false
		} else if req.fanIn && !t.urgent {
			t.fanIn = true
		}
		// Reset retry count when fresh events arrive.
		if req.seq > 0 {
			t.retryCount = 0
		}
		if t.urgent {
			delay = w.urgentDebounce
		} else if t.fanIn {
			delay = w.fanInDebounce
		}
	}
	if req.debounce == 0 {
		delay = w.clampCoalesceDelayLocked(t, delay, now)
	}
	if req.reason != "" && !slices.Contains(t.reasons, req.reason) {
		t.reasons = append(t.reasons, req.reason)
	}
	if req.actionPrompt != "" && !slices.Contains(t.actionPrompts, req.actionPrompt) {
		t.actionPrompts = append(t.actionPrompts, req.actionPrompt)
	}
	if timer, exists := w.timers[key]; exists {
		timer.Reset(delay)
	} else {
		w.timers[key] = time.AfterFunc(delay, func() {
			w.flush(key)
		})
	}
	w.mu.Unlock()
	if coalesced {
		w.wakeMetrics().ObserveCoalesced(1)
	}
}

func (w *wakeRouter) cachedSummaries(ctx context.Context, bypassCache bool) (map[string]lsclient.TrajectorySummary, error) {
	if !bypassCache {
		w.trajMu.Lock()
		if w.trajCache != nil && time.Since(w.trajAt) < wakeTrajCacheTTL {
			// trajCache is swapped immutably on refresh; callers only perform reads.
			hit := w.trajCache
			w.trajMu.Unlock()
			return hit, nil
		}
		w.trajMu.Unlock()
	}

	flightKey := "cached"
	if bypassCache {
		flightKey = "fresh"
	}
	res, err := w.trajFlight.do(ctx, flightKey, func(fctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
		if !bypassCache {
			w.trajMu.Lock()
			if w.trajCache != nil && time.Since(w.trajAt) < wakeTrajCacheTTL {
				hit := w.trajCache
				w.trajMu.Unlock()
				return hit, nil
			}
			w.trajMu.Unlock()
		}
		var (
			summaries map[string]lsclient.TrajectorySummary
			err       error
		)
		if bypassCache {
			if fp, ok := w.ls.(lsclient.FreshTrajectoriesProvider); ok {
				summaries, err = fp.GetAllCascadeTrajectoriesFresh(fctx)
			} else {
				summaries, err = w.ls.GetAllCascadeTrajectories(fctx)
			}
		} else {
			summaries, err = w.ls.GetAllCascadeTrajectories(fctx)
		}
		if err != nil {
			return nil, err
		}
		fetchedAt := time.Now()
		// lsclient already returns a fresh map per RPC and cached callers are read-only.
		w.trajMu.Lock()
		w.trajCache = summaries
		w.trajAt = fetchedAt
		w.trajMu.Unlock()
		w.observeTrajectoriesAt(summaries, fetchedAt)
		return summaries, nil
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

// ObserveTrajectories inspects an already-fetched GetAllCascadeTrajectories map
// to resolve pending wake-to-next-step latency probes without issuing extra RPCs.
func (w *wakeRouter) ObserveTrajectories(summaries map[string]lsclient.TrajectorySummary) {
	w.observeTrajectoriesAt(summaries, time.Now())
}

func (w *wakeRouter) recordWakeDelivered(convID string, deliveredAt time.Time, baseStepCount uint32, hasBase bool) {
	if w == nil || convID == "" {
		return
	}
	if deliveredAt.IsZero() {
		deliveredAt = time.Now()
	}
	w.stepProbeMu.Lock()
	if w.stepProbes == nil {
		w.stepProbes = make(map[string]wakeStepProbe)
	}
	if _, exists := w.stepProbes[convID]; !exists && len(w.stepProbes) >= maxWakeStepProbes {
		for id, p := range w.stepProbes {
			if deliveredAt.Sub(p.deliveredAt) >= wakeStepProbeTTL {
				delete(w.stepProbes, id)
			}
		}
	}
	if _, exists := w.stepProbes[convID]; exists || len(w.stepProbes) < maxWakeStepProbes {
		w.stepProbes[convID] = wakeStepProbe{
			deliveredAt:   deliveredAt,
			baseStepCount: baseStepCount,
			hasBase:       hasBase,
		}
	}
	w.stepProbeMu.Unlock()
}

func (w *wakeRouter) observeTrajectoriesAt(summaries map[string]lsclient.TrajectorySummary, observedAt time.Time) {
	if w == nil || len(summaries) == 0 {
		return
	}
	if observedAt.IsZero() {
		observedAt = time.Now()
	}
	var latencies []time.Duration

	w.stepProbeMu.Lock()
	if len(w.stepProbes) == 0 {
		w.stepProbeMu.Unlock()
		return
	}
	for convID, probe := range w.stepProbes {
		if observedAt.Sub(probe.deliveredAt) >= wakeStepProbeTTL {
			delete(w.stepProbes, convID)
			continue
		}
		if observedAt.Before(probe.deliveredAt) {
			continue
		}
		sum, ok := summaries[convID]
		if !ok {
			continue
		}
		if sum.Killed {
			delete(w.stepProbes, convID)
			continue
		}
		if !probe.hasBase {
			probe.baseStepCount = sum.StepCount
			probe.hasBase = true
			w.stepProbes[convID] = probe
			continue
		}
		if sum.StepCount > probe.baseStepCount {
			latencies = append(latencies, observedAt.Sub(probe.deliveredAt))
			delete(w.stepProbes, convID)
		}
	}
	w.stepProbeMu.Unlock()

	if len(latencies) > 0 {
		m := w.wakeMetrics()
		for _, d := range latencies {
			m.ObserveWakeToStep(d)
		}
	}
}

func (w *wakeRouter) clampCoalesceDelayLocked(t *wakeTarget, delay time.Duration, now time.Time) time.Duration {
	if t == nil {
		return delay
	}
	var deadline time.Time
	switch {
	case t.urgent:
		if w.urgentDebounce > urgentMaxCoalesceDeadline {
			return delay
		}
		start := t.urgentSince
		if start.IsZero() {
			start = t.firstQueuedAt
		}
		if !start.IsZero() {
			deadline = start.Add(urgentMaxCoalesceDeadline)
		}
		if !t.firstQueuedAt.IsZero() {
			normCap := t.firstQueuedAt.Add(maxCoalesceDeadline)
			if deadline.IsZero() || normCap.Before(deadline) {
				deadline = normCap
			}
		}
	case t.fanIn:
		if !t.firstQueuedAt.IsZero() {
			maxWin := w.fanInDebounce
			if maxWin <= 0 {
				maxWin = fanInWakeDebounce
			}
			deadline = t.firstQueuedAt.Add(maxWin)
		}
	default:
		if w.debounce > defaultWakeDebounce {
			return delay
		}
		if !t.firstQueuedAt.IsZero() {
			deadline = t.firstQueuedAt.Add(maxCoalesceDeadline)
		}
	}
	if deadline.IsZero() {
		return delay
	}
	rem := deadline.Sub(now)
	if rem < 0 {
		rem = 0
	}
	if rem < delay {
		return rem
	}
	return delay
}

func (w *wakeRouter) requeueRetry(key string, target *wakeTarget, delay time.Duration) {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	if existing, ok := w.pending[key]; ok {
		// Merge any newer pending target that arrived while flushing.
		if target.latestSeq > existing.latestSeq {
			existing.latestSeq = target.latestSeq
		}
		existing.commitment = existing.commitment || target.commitment
		existing.urgent = existing.urgent || target.urgent
		existing.urgentPeer = existing.urgentPeer || target.urgentPeer
		for _, r := range target.reasons {
			if r != "" && !slices.Contains(existing.reasons, r) {
				existing.reasons = append(existing.reasons, r)
			}
		}
		for _, ap := range target.actionPrompts {
			if ap != "" && !slices.Contains(existing.actionPrompts, ap) {
				existing.actionPrompts = append(existing.actionPrompts, ap)
			}
		}
		if existing.retryCount < target.retryCount {
			existing.retryCount = target.retryCount
		}
		if timer, exists := w.timers[key]; exists {
			timer.Reset(delay)
		} else {
			w.timers[key] = time.AfterFunc(delay, func() {
				w.flush(key)
			})
		}
		w.mu.Unlock()
		w.wakeMetrics().ObserveCoalesced(1)
		return
	}
	w.pending[key] = target
	w.timers[key] = time.AfterFunc(delay, func() {
		w.flush(key)
	})
	w.mu.Unlock()
}

func (w *wakeRouter) flush(key string) {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	target := w.pending[key]
	delete(w.pending, key)
	delete(w.timers, key)
	if target == nil || w.ls == nil {
		w.mu.Unlock()
		return
	}
	onWake := w.onWake
	onDeferred := w.onWakeDeferred
	onRateLimit := w.onRateLimit
	isWaiting := w.isWaiting
	kickoffPrefix := w.kickoffPrefix
	steeringPrefix := w.steeringPrefix
	swarmPrefixFn := w.swarmPrefix
	backoffs := slices.Clone(w.retryBackoffs)
	w.wg.Add(1)
	w.mu.Unlock()
	defer w.wg.Done()

	// Bound concurrent LS wake RPCs to avoid thundering-herd spikes across 50+ members.
	w.sem <- struct{}{}
	defer func() { <-w.sem }()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	reasonSummary := strings.Join(target.reasons, "; ")
	if reasonSummary == "" {
		reasonSummary = fmt.Sprintf("new board activity through #%d", target.latestSeq)
	}

	m := w.wakeMetrics()
	var (
		baseStepCount uint32
		hasBase       bool
	)
	// Check if target is currently busy. If busy and waiting_explicit, commitment, or urgentPeer wake,
	// persist PendingWakeSeq and retry with bounded backoff (1s, 2s, 4s) instead of dropping permanently.
	if summaries, err := w.cachedSummaries(ctx, target.retryCount > 0); err == nil {
		if sum, ok := summaries[target.convID]; ok {
			if sum.Killed {
				m.ObserveDispatch(wakeOutcomeSkippedKilled)
				return
			}
			st := strings.ToUpper(sum.Status)
			if strings.Contains(st, "RUNNING") && len(sum.WaitingSteps) == 0 {
				waitingExplicit := isWaiting != nil && isWaiting(target.swarmID, target.memberName)
				if !target.commitment && !target.urgentPeer && !waitingExplicit {
					m.ObserveDispatch(wakeOutcomeSkippedRunning)
					return
				}
				if onDeferred != nil {
					onDeferred(target.swarmID, target.memberName, target.latestSeq, reasonSummary)
				}
				m.ObserveDeferral(wakeReasonRunning)
				if target.retryCount < len(backoffs) {
					delay := backoffs[target.retryCount]
					retryTarget := *target
					retryTarget.retryCount++
					w.requeueRetry(key, &retryTarget, delay)
					m.ObserveRetry(wakeReasonRunning)
					m.ObserveDispatch(wakeOutcomeDeferredRetry)
				} else {
					m.ObserveDispatch(wakeOutcomeDeferredExhausted)
				}
				return
			}
			baseStepCount = sum.StepCount
			hasBase = true
		} else if summaries != nil {
			baseStepCount = 0
			hasBase = true
		}
	}

	var wakeHeader string
	multiSwarm := false
	if swarmPrefixFn != nil {
		if sp := swarmPrefixFn(target.swarmID, target.convID); sp != "" {
			wakeHeader = fmt.Sprintf("[Nectere Wake %s #%d]", sp, target.latestSeq)
			multiSwarm = true
		}
	}
	if wakeHeader == "" {
		wakeHeader = fmt.Sprintf("[Nectere Wake #%d]", target.latestSeq)
	}

	var prompt string
	if len(target.actionPrompts) > 0 {
		prompt = fmt.Sprintf("%s %s\n%s\nExecute the MCP action(s) above directly (no extra `nex_board_read` needed unless you need surrounding chat).",
			wakeHeader, reasonSummary, strings.Join(target.actionPrompts, "\n"))
	} else if multiSwarm {
		prompt = fmt.Sprintf("%s %s. Call `nex_board_read(swarm_id=%q, unread_only=true)` (or `nex_swarm_status(swarm_id=%q)` if needed) and continue your role.",
			wakeHeader, reasonSummary, target.swarmID, target.swarmID)
	} else {
		prompt = fmt.Sprintf("%s %s. Call `nex_board_read(unread_only=true)` (or `nex_swarm_status` if needed) and continue your role.",
			wakeHeader, reasonSummary)
	}
	if steeringPrefix != nil {
		if sp := steeringPrefix(target.swarmID, target.memberName); sp != "" {
			prompt = sp + "\n\n" + prompt
		}
	}
	if kickoffPrefix != nil {
		if prefix := kickoffPrefix(target.swarmID, target.memberName); prefix != "" {
			prompt = prefix + "\n\n" + prompt
		}
	}

	msgID := fmt.Sprintf("nectere-wake-%s-%s-%d", target.swarmID, target.memberName, target.latestSeq)
	if target.retryCount > 0 {
		msgID = fmt.Sprintf("%s-r%d", msgID, target.retryCount)
	}
	if err := w.ls.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID:       target.convID,
		Prompt:          prompt,
		PlanModel:       target.modelEnum,
		ClientMessageID: msgID,
	}); err == nil {
		w.recordWakeDelivered(target.convID, time.Now(), baseStepCount, hasBase)
		m.ObserveDispatch(wakeOutcomeDelivered)
		if onWake != nil {
			onWake(target.swarmID, target.memberName, target.latestSeq, reasonSummary)
		}
	} else {
		if lsclient.IsRateLimitErr(err) {
			if onRateLimit != nil {
				onRateLimit(target.swarmID, target.memberName, target.modelEnum)
			}
			m.ObserveDeferral(wakeReasonRateLimit)
			m.ObserveDispatch(wakeOutcomeRateLimited)
		} else {
			m.ObserveDeferral(wakeReasonSendError)
			m.ObserveDispatch(wakeOutcomeSendError)
		}
		if onDeferred != nil {
			// Record PendingWakeSeq on send failure so watchdog IDLE reconciliation can retry delivery.
			onDeferred(target.swarmID, target.memberName, target.latestSeq, fmt.Sprintf("wake send error (%v): %s", err, reasonSummary))
		}
	}
}
