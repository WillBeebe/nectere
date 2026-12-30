package runtime

import (
	"context"
	"fmt"
	"log"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/runtime/host"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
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

type precondBackoffEntry struct {
	failures    int
	seq         uint64
	lastFail    time.Time
	nextAllowed time.Time
}

const (
	defaultPrecondBackoffBase = 15 * time.Second
	defaultPrecondBackoffMax  = 15 * time.Minute
	maxPrecondBackoffEntries  = 4096
)

var defaultRunningRetryBackoffs = []time.Duration{
	150 * time.Millisecond,
	300 * time.Millisecond,
	600 * time.Millisecond,
	1200 * time.Millisecond,
	2500 * time.Millisecond,
	5000 * time.Millisecond,
}

var mentionRe = regexp.MustCompile(`(?:^|[^a-zA-Z0-9_-])@([a-zA-Z0-9][a-zA-Z0-9_-]{0,31})`)

// ExtractMentions extracts unique lowercase @member tokens from message text.
func ExtractMentions(text string) []string {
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

type WakeRequest struct {
	SwarmID      string
	MemberName   string
	ConvID       string
	ModelEnum    string
	Seq          uint64
	Reason       string
	ActionPrompt string
	Urgent       bool
	UrgentPeer   bool
	FanIn        bool
	Commitment   bool
	FreshStatus  bool
	Debounce     time.Duration
	CancelRemote bool
	Review       bool
	TaskName     string
	Generation   uint64
	Dissenter    string
	Peer         string
	DeliveryKey  string
}

type wakeTarget struct {
	swarmID        string
	memberName     string
	convID         string
	modelEnum      string
	reasons        []string
	actionPrompts  []string
	latestSeq      uint64
	deliveryKey    string
	taskName       string
	tasks          []WakeTaskIdentity
	generation     uint64
	review         bool
	tasksOverflow  bool
	commitment     bool
	freshStatus    bool
	urgent         bool
	urgentPeer     bool
	fanIn          bool
	retryCount     int
	firstQueuedAt  time.Time
	urgentSince    time.Time
	notBefore      time.Time
	precondDelayed bool
}

// WakeRouter coalesces rapid bursts of Nexum events / @mentions and wakes
// parked swarm members at zero idle token cost via SendUserCascadeMessage,
// using adaptive debouncing (50ms urgent handoffs, 800ms fan-in bursts),
// bounded RUNNING retry backoff with PendingWakeSeq tracking, and actionable prompts.
type WakeRouter struct {
	ls host.WakeHost

	clock          Clock
	stopCtx        context.Context
	stopCancel     context.CancelFunc
	mu             sync.Mutex
	debounce       time.Duration
	urgentDebounce time.Duration
	fanInDebounce  time.Duration
	retryBackoffs  []time.Duration
	sessions       map[string]string
	pending        map[string]*wakeTarget // key: swarmID + ":" + memberName
	inFlight       map[string]*wakeTarget // key: swarmID + ":" + memberName
	flushReset     map[string]bool        // key: swarmID + ":" + memberName
	timers         map[string]Timer
	observer       func(WakeObservation)
	onWake         func(swarmID, memberName string, seq uint64, reason string)
	onWakeDeferred func(swarmID, memberName string, seq uint64, reason string)
	onRateLimit    func(swarmID, memberName, modelEnum string)
	isWaiting      func(swarmID, memberName string) bool
	kickoffPrefix  func(swarmID, memberName string) string
	steeringPrefix func(swarmID, memberName string) string
	swarmPrefix    func(swarmID, convID string) string
	execWake       func(context.Context, *WakeObservation) (bool, error)
	hostDelivery   func(context.Context, WakeObservation, lsclient.SendMessageParams) error
	preSendGuard   func(context.Context, WakeObservation, lsclient.SendMessageParams) error
	remoteCanceler RemoteTaskCanceler
	cancelRemoteFn func(ctx context.Context, req RemoteTaskCancelRequest) error
	closed         bool
	wg             sync.WaitGroup

	sem            chan struct{}
	trajMu         sync.Mutex
	trajCache      map[string]lsclient.TrajectorySummary
	trajAt         time.Time
	trajFlight     lsclient.FlightGroup[map[string]lsclient.TrajectorySummary]
	metrics        atomic.Pointer[telemetry.WakeMetrics]
	lastErrLogNano atomic.Int64
	stepProbeMu    sync.Mutex
	stepProbes     map[string]wakeStepProbe
	precondMu      sync.Mutex
	precondBackoff map[string]precondBackoffEntry
	precondBase    time.Duration
	precondMax     time.Duration
}

func NewWakeRouter(ls host.WakeHost, debounce time.Duration, onWake func(swarmID, memberName string, seq uint64, reason string), concurrency int, clock Clock) *WakeRouter {
	if debounce <= 0 {
		debounce = defaultWakeDebounce
	}
	semCap := concurrency
	if clock == nil {
		clock = RealClock{}
	}
	if semCap < 64 {
		semCap = 64
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := &WakeRouter{
		clock: clock, stopCtx: ctx, stopCancel: cancel,
		ls:             ls,
		debounce:       debounce,
		urgentDebounce: urgentWakeDebounce,
		fanInDebounce:  fanInWakeDebounce,
		retryBackoffs:  slices.Clone(defaultRunningRetryBackoffs),
		pending:        make(map[string]*wakeTarget),
		inFlight:       make(map[string]*wakeTarget),
		flushReset:     make(map[string]bool),
		sessions:       make(map[string]string),
		timers:         make(map[string]Timer),
		onWake:         onWake,
		sem:            make(chan struct{}, semCap),
		stepProbes:     make(map[string]wakeStepProbe),
		precondBackoff: make(map[string]precondBackoffEntry),
		precondBase:    defaultPrecondBackoffBase,
		precondMax:     defaultPrecondBackoffMax,
	}
	w.metrics.Store(telemetry.Default().Wake)
	return w
}

// SetWakeMetrics sets the WakeMetrics collector (nil resets to telemetry.Default().Wake).
func (w *WakeRouter) SetWakeMetrics(m *telemetry.WakeMetrics) {
	if w == nil {
		return
	}
	if m == nil {
		m = telemetry.Default().Wake
	}
	w.metrics.Store(m)
}

func (w *WakeRouter) wakeMetrics() *telemetry.WakeMetrics {
	if w == nil {
		return nil
	}
	if m := w.metrics.Load(); m != nil {
		return m
	}
	return telemetry.Default().Wake
}

func (w *WakeRouter) SetCallbacks(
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

func (w *WakeRouter) SetSwarmPrefixCallback(fn func(swarmID, convID string) string) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.swarmPrefix = fn
	w.mu.Unlock()
}

func (w *WakeRouter) SetSteeringPrefixCallback(fn func(swarmID, memberName string) string) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.steeringPrefix = fn
	w.mu.Unlock()
}

func (w *WakeRouter) SetRateLimitCallback(fn func(swarmID, memberName, modelEnum string)) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.onRateLimit = fn
	w.mu.Unlock()
}

// SetRemoteCanceler configures an optional RemoteTaskCanceler used when cancel or
// supersede wake notifications target synthetic "comlink:*" conversations.
func (w *WakeRouter) SetRemoteCanceler(canceler RemoteTaskCanceler) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.remoteCanceler = canceler
	w.mu.Unlock()
}

// SetCancelRemoteCallback configures the Manager hook (typically m.cancelRemoteTask)
// used when cancel or supersede wake notifications target synthetic "comlink:*" conversations.
func (w *WakeRouter) SetCancelRemoteCallback(fn func(ctx context.Context, req RemoteTaskCancelRequest) error) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.cancelRemoteFn = fn
	w.mu.Unlock()
}

func (w *WakeRouter) SetDebounce(d time.Duration) {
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

func (w *WakeRouter) SetAdaptiveDebounces(urgent, normal, fanIn time.Duration) {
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

func (w *WakeRouter) SetRetryBackoffs(backoffs []time.Duration) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.retryBackoffs = slices.Clone(backoffs)
	w.mu.Unlock()
}

// FlushDeferredForMember immediately reschedules any queued RUNNING-retry timer for
// (swarmID, memberName) to fire urgently once the conversation parks cleanly.
func (w *WakeRouter) FlushDeferredForMember(swarmID, memberName string) bool {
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
		if w.inFlight[key] != nil {
			w.flushReset[key] = true
		}
		return false
	}
	t.retryCount = 0
	t.urgent = true
	t.freshStatus = true
	t.notBefore = time.Time{}
	delay := w.urgentDebounce
	if delay <= 0 {
		delay = urgentWakeDebounce
	}
	if timer, exists := w.timers[key]; exists {
		timer.Reset(delay)
	} else {
		w.timers[key] = w.clock.AfterFunc(delay, func() {
			w.flush(key)
		})
	}
	return true
}

// SetPreconditionBackoffForTests overrides the exponential backoff bounds for
// HTTP 400 failed_precondition wake send failures (e.g. ongoing battle).
func (w *WakeRouter) SetPreconditionBackoffForTests(base, maxDelay time.Duration) {
	if w == nil {
		return
	}
	w.precondMu.Lock()
	if base > 0 {
		w.precondBase = base
	}
	if maxDelay > 0 {
		w.precondMax = maxDelay
	}
	w.precondMu.Unlock()
}

// precondScheduleDecision reports whether convID is inside an HTTP 400
// failed_precondition backoff window for seq.
//   - If seq <= b.seq (same/older watchdog retry), suppress=true (existing behavior).
//   - If seq > b.seq (a newer board event such as auto-reclaim #214 arrived
//     during the base backoff floor), do NOT drop it: return suppress=false and
//     delayFloor = remaining until b.lastFail + base so ScheduleEvent queues and
//     fires the wake once the backoff floor expires.
func (w *WakeRouter) precondBaseFloorLocked(b precondBackoffEntry, now time.Time) time.Duration {
	base := w.precondBase
	if base <= 0 {
		base = defaultPrecondBackoffBase
	}
	until := b.lastFail.Add(base)
	if now.Before(until) {
		return until.Sub(now)
	}
	return 0
}

func (w *WakeRouter) precondBaseFloor(convID string, now time.Time) time.Duration {
	w.precondMu.Lock()
	defer w.precondMu.Unlock()
	b, ok := w.precondBackoff[convID]
	if !ok || !now.Before(b.nextAllowed) {
		return 0
	}
	return w.precondBaseFloorLocked(b, now)
}

func (w *WakeRouter) precondScheduleDecision(convID string, seq uint64, now time.Time) (delayFloor time.Duration, suppress bool) {
	w.precondMu.Lock()
	defer w.precondMu.Unlock()
	b, ok := w.precondBackoff[convID]
	if !ok || !now.Before(b.nextAllowed) {
		return 0, false
	}
	if seq > b.seq {
		return w.precondBaseFloorLocked(b, now), false
	}
	return 0, true
}

func (w *WakeRouter) isPrecondBackedOff(convID string, seq uint64, now time.Time) bool {
	delayFloor, suppress := w.precondScheduleDecision(convID, seq, now)
	return suppress || delayFloor > 0
}

func (w *WakeRouter) precondDelayFor(failures int) time.Duration {
	base := w.precondBase
	if base <= 0 {
		base = defaultPrecondBackoffBase
	}
	maxDelay := w.precondMax
	if maxDelay < base {
		maxDelay = base
	}
	d := base
	for i := 1; i < failures && d < maxDelay; i++ {
		if d > maxDelay/2 {
			d = maxDelay
			break
		}
		d *= 2
	}
	return d
}

func (w *WakeRouter) recordPrecondFailure(convID string, seq uint64, now time.Time) (time.Duration, int) {
	w.precondMu.Lock()
	defer w.precondMu.Unlock()
	if w.precondBackoff == nil {
		w.precondBackoff = make(map[string]precondBackoffEntry)
	}
	b := w.precondBackoff[convID]
	b.failures++
	if seq > b.seq {
		b.seq = seq
	}
	waitFor := w.precondDelayFor(b.failures)
	b.lastFail = now
	b.nextAllowed = now.Add(waitFor)
	if _, exists := w.precondBackoff[convID]; !exists && len(w.precondBackoff) >= maxPrecondBackoffEntries {
		for k, v := range w.precondBackoff {
			if !now.Before(v.nextAllowed) {
				delete(w.precondBackoff, k)
			}
		}
	}
	w.precondBackoff[convID] = b
	return waitFor, b.failures
}

func (w *WakeRouter) clearPrecondBackoff(convID string) {
	w.precondMu.Lock()
	delete(w.precondBackoff, convID)
	w.precondMu.Unlock()
}

// IsPrecondBackedOff reports whether convID is currently inside an HTTP 400
// failed_precondition exponential backoff window for seq.
func (w *WakeRouter) IsPrecondBackedOff(convID string, seq uint64) bool {
	if w == nil || convID == "" {
		return false
	}
	return w.isPrecondBackedOff(convID, seq, w.clock.Now())
}

// ShouldDeferReconcile reports whether WakeRouter already owns an active queued
// wake/retry timer (or in-flight flush) for (swarmID, memberName, seq) or an active
// suppression backoff window for (convID, seq), so reconcilers never defer newer
// unqueued board events that ScheduleEvent would accept.
func (w *WakeRouter) ShouldDeferReconcile(swarmID, memberName, convID string, seq uint64) bool {
	if w == nil || convID == "" {
		return false
	}
	key := swarmID + ":" + memberName
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return false
	}
	if t, ok := w.pending[key]; ok && t != nil && t.convID == convID && t.latestSeq >= seq && w.timers[key] != nil {
		w.mu.Unlock()
		return true
	}
	if inf := w.inFlight[key]; inf != nil && inf.convID == convID && inf.latestSeq >= seq {
		w.mu.Unlock()
		return true
	}
	w.mu.Unlock()
	_, suppress := w.precondScheduleDecision(convID, seq, w.clock.Now())
	return suppress
}

// CancelStale cancels any pending debounced wake timer for (swarmID, memberName)
// whose latestSeq is already covered by readSeq, preventing a stale timer from
// firing after MarkWait parks the member and flipping its state back to working.
// Commitment, urgent-peer, and delivery-keyed wakes are preserved unless readSeq == ^uint64(0).
func (w *WakeRouter) CancelStale(swarmID, memberName string, readSeq uint64) {
	if w == nil || readSeq == 0 {
		return
	}
	key := swarmID + ":" + memberName
	canceled := false
	w.mu.Lock()
	if t, ok := w.pending[key]; ok && t.latestSeq <= readSeq && ((t.deliveryKey == "" && !t.commitment && !t.urgentPeer) || readSeq == ^uint64(0)) {
		if timer, exists := w.timers[key]; exists {
			timer.Stop()
			delete(w.timers, key)
		}
		delete(w.pending, key)
		canceled = true
	}
	sessConv := w.sessions[key]
	if readSeq == ^uint64(0) {
		delete(w.sessions, key)
		delete(w.flushReset, key)
	}
	w.mu.Unlock()
	if readSeq == ^uint64(0) && sessConv != "" {
		w.clearPrecondBackoff(sessConv)
	}
	if canceled {
		w.wakeMetrics().ObserveDispatch(wakeOutcomeCanceledStale)
	}
}

const (
	maxWakeTargetReasons = 16
	maxWakeTargetTasks   = 64
)

func (t *wakeTarget) addTaskIdentity(ti WakeTaskIdentity) {
	ti.TaskName = strings.TrimSpace(ti.TaskName)
	if ti.TaskName == "" && !ti.Review {
		return
	}
	if ti.TaskName != "" {
		t.taskName = ti.TaskName
		t.generation = ti.Generation
	}
	if ti.Review {
		t.review = true
	}
	if slices.Contains(t.tasks, ti) {
		return
	}
	if len(t.tasks) >= maxWakeTargetTasks {
		t.tasksOverflow = true
		return
	}
	t.tasks = append(t.tasks, ti)
}

// Stop cancels all pending wake timers and waits for any in-flight wake flushes to exit.
func (w *WakeRouter) Stop() {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.closed = true
	w.stopCancel()
	for k, t := range w.timers {
		t.Stop()
		delete(w.timers, k)
	}
	clear(w.sessions)
	clear(w.inFlight)
	clear(w.flushReset)
	for k := range w.pending {
		delete(w.pending, k)
	}
	w.mu.Unlock()
	w.wg.Wait()
	w.stepProbeMu.Lock()
	clear(w.stepProbes)
	w.stepProbeMu.Unlock()
	w.precondMu.Lock()
	clear(w.precondBackoff)
	w.precondMu.Unlock()
	w.trajMu.Lock()
	w.trajCache = nil
	w.trajAt = time.Time{}
	w.trajMu.Unlock()
}

// IsCommitmentWakeReason reports whether a WakeRouter.Schedule reason string
// represents a lifecycle or commitment event rather than casual chatter.
func IsCommitmentWakeReason(reason string) bool {
	low := strings.ToLower(reason)
	for _, tok := range []string{
		"accord", "ballot", "review", "leased", "resolved", "dissent",
		"upstream", "resumed", "completed", "blocked", "veto", "partial",
		"claim", "reclaim", "cancel", "supersed", "report",
	} {
		if strings.Contains(low, tok) {
			return true
		}
	}
	return false
}

// Schedule preserves backward compatibility with existing callers (including accords.go).
func (w *WakeRouter) Schedule(swarmID, memberName, convID, modelEnum string, seq uint64, reason string) {
	if w == nil {
		return
	}
	w.ScheduleEvent(WakeRequest{
		SwarmID:    swarmID,
		MemberName: memberName,
		ConvID:     convID,
		ModelEnum:  modelEnum,
		Seq:        seq,
		Reason:     reason,
		Commitment: IsCommitmentWakeReason(reason),
	})
}

func (w *WakeRouter) resolveDebounceLocked(req WakeRequest) time.Duration {
	if req.Debounce > 0 {
		return req.Debounce
	}
	if req.Urgent {
		return w.urgentDebounce
	}
	if req.FanIn {
		return w.fanInDebounce
	}
	return w.debounce
}

var (
	quotedWakeTaskRe  = regexp.MustCompile(`(?i)\btask\s+["'` + "`" + `']([a-zA-Z0-9._:-]+)["'` + "`" + `']`)
	wakeDissenterByRe = regexp.MustCompile(`(?i)(?:superseded_by:|by\s+)@([a-zA-Z0-9][a-zA-Z0-9._-]*)`)
	wakeGenRe         = regexp.MustCompile(`(?i)\bgen(?:eration)?[=\s]+(\d+)\b`)
)

func IsComlinkConvID(convID string) bool {
	return strings.HasPrefix(strings.TrimSpace(convID), "comlink:")
}

func IsRemoteCancelNotification(req WakeRequest) bool {
	if req.CancelRemote {
		return true
	}
	lowReason := strings.ToLower(strings.TrimSpace(req.Reason))
	lowPrompt := strings.ToLower(strings.TrimSpace(req.ActionPrompt))
	// Casual @member board chat mentions must not abort in-flight remote tasks.
	isBoardChat := strings.HasPrefix(lowReason, "@") && strings.Contains(lowReason, " posted #")
	if isBoardChat && !req.Commitment {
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

func BuildRemoteCancelRequestFromWake(req WakeRequest) RemoteTaskCancelRequest {
	convID := strings.TrimSpace(req.ConvID)
	swarmID := strings.TrimSpace(req.SwarmID)
	memberName := strings.TrimSpace(req.MemberName)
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
	taskName := strings.TrimSpace(req.TaskName)
	if taskName == "" {
		if m := quotedWakeTaskRe.FindStringSubmatch(req.Reason); len(m) >= 2 {
			taskName = strings.TrimSpace(m[1])
		} else if m := quotedWakeTaskRe.FindStringSubmatch(req.ActionPrompt); len(m) >= 2 {
			taskName = strings.TrimSpace(m[1])
		}
	}
	dissenter := strings.TrimSpace(req.Dissenter)
	if dissenter == "" {
		if m := wakeDissenterByRe.FindStringSubmatch(req.Reason); len(m) >= 2 {
			dissenter = strings.TrimSpace(m[1])
		} else if m := wakeDissenterByRe.FindStringSubmatch(req.ActionPrompt); len(m) >= 2 {
			dissenter = strings.TrimSpace(m[1])
		}
	}
	gen := req.Generation
	if gen == 0 {
		for _, text := range []string{req.Reason, req.ActionPrompt} {
			if m := wakeGenRe.FindStringSubmatch(text); len(m) >= 2 {
				var parsed uint64
				if _, err := fmt.Sscanf(m[1], "%d", &parsed); err == nil && parsed > 0 {
					gen = parsed
					break
				}
			}
		}
	}
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = "wake_remote_cancel"
	}
	return RemoteTaskCancelRequest{
		SwarmID:    swarmID,
		Peer:       strings.TrimSpace(req.Peer),
		MemberName: memberName,
		TaskName:   taskName,
		Generation: gen,
		ConvID:     convID,
		Dissenter:  dissenter,
		Reason:     reason,
	}
}

func (w *WakeRouter) dispatchRemoteCancel(req WakeRequest) {
	if w == nil {
		return
	}
	cancelReq := BuildRemoteCancelRequestFromWake(req)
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
		ctx, cancel := context.WithTimeout(w.stopCtx, 5*time.Second)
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

func (w *WakeRouter) ScheduleEvent(req WakeRequest) {
	if w == nil {
		return
	}
	convID := strings.TrimSpace(req.ConvID)
	if convID == "" {
		return
	}
	if IsComlinkConvID(convID) {
		if IsRemoteCancelNotification(req) {
			req.ConvID = convID
			w.dispatchRemoteCancel(req)
		}
		return
	}
	if req.CancelRemote {
		// Non-synthetic conversation IDs are not routed to dispatchRemoteCancel here;
		// validated non-synthetic Comlink cancellations are consumed by onExternalWake.
		// Drop rather than enqueueing an ordinary local prompt or execWake delivery.
		return
	}
	if w.ls == nil && !activeconv.IsExecConvID(convID) {
		return
	}
	key := req.SwarmID + ":" + req.MemberName
	w.mu.Lock()
	if w.closed || (activeconv.IsExecConvID(convID) && w.execWake == nil) {
		w.mu.Unlock()
		return
	}

	now := w.clock.Now()
	var precondFloor time.Duration
	var precondDelayed bool
	if strings.TrimSpace(req.DeliveryKey) == "" {
		delayFloor, suppress := w.precondScheduleDecision(convID, req.Seq, now)
		if suppress {
			if !req.FreshStatus {
				w.mu.Unlock()
				return
			}
			precondFloor = w.precondBaseFloor(convID, now)
			precondDelayed = true
		} else {
			precondFloor = delayFloor
			precondDelayed = delayFloor > 0
		}
	}
	delay := w.resolveDebounceLocked(req)
	coalesced := false
	t, ok := w.pending[key]
	w.sessions[key] = req.ConvID
	if ok && t.convID != req.ConvID {
		if timer := w.timers[key]; timer != nil {
			timer.Stop()
			delete(w.timers, key)
		}
		delete(w.pending, key)
		ok = false
	}
	if !ok {
		var urgentSince time.Time
		if req.Urgent {
			urgentSince = now
		}
		var notBefore time.Time
		if precondFloor > 0 {
			notBefore = now.Add(precondFloor)
		}
		t = &wakeTarget{
			swarmID:        req.SwarmID,
			memberName:     req.MemberName,
			convID:         req.ConvID,
			modelEnum:      req.ModelEnum,
			latestSeq:      req.Seq,
			deliveryKey:    strings.TrimSpace(req.DeliveryKey),
			commitment:     req.Commitment,
			freshStatus:    req.FreshStatus,
			urgent:         req.Urgent,
			urgentPeer:     req.UrgentPeer,
			fanIn:          req.FanIn,
			firstQueuedAt:  now,
			urgentSince:    urgentSince,
			notBefore:      notBefore,
			precondDelayed: precondDelayed,
		}
		w.pending[key] = t
	} else {
		coalesced = true
		if t.firstQueuedAt.IsZero() {
			t.firstQueuedAt = now
		}
		if req.Seq > t.latestSeq {
			t.latestSeq = req.Seq
		}
		if dk := strings.TrimSpace(req.DeliveryKey); dk != "" {
			t.deliveryKey = dk
			t.retryCount = 0
		}
		if req.ModelEnum != "" {
			t.modelEnum = req.ModelEnum
		}
		if req.Commitment {
			t.commitment = true
		}
		if req.FreshStatus {
			t.freshStatus = true
		}
		if req.UrgentPeer {
			t.urgentPeer = true
		}
		if req.Urgent {
			if !t.urgent && t.urgentSince.IsZero() {
				t.urgentSince = now
			}
			t.urgent = true
			t.fanIn = false
		} else if req.FanIn && !t.urgent {
			t.fanIn = true
		}
		// Reset retry count when fresh events or explicit fresh-status flushes arrive.
		if req.Seq > 0 || req.FreshStatus {
			t.retryCount = 0
		}
		if t.urgent {
			delay = w.urgentDebounce
		} else if t.fanIn {
			delay = w.fanInDebounce
		}
		if precondDelayed {
			t.precondDelayed = true
		}
		if precondFloor > 0 {
			nb := now.Add(precondFloor)
			if nb.After(t.notBefore) {
				t.notBefore = nb
			}
		}
	}
	if req.Debounce == 0 {
		delay = w.clampCoalesceDelayLocked(t, delay, now)
	}
	if !t.notBefore.IsZero() {
		if rem := t.notBefore.Sub(now); rem > delay {
			delay = rem
		}
	}
	t.addTaskIdentity(WakeTaskIdentity{TaskName: req.TaskName, Generation: req.Generation, Review: req.Review})
	if req.Reason != "" && len(t.reasons) < maxWakeTargetReasons && !slices.Contains(t.reasons, req.Reason) {
		t.reasons = append(t.reasons, req.Reason)
	}
	if req.ActionPrompt != "" && len(t.actionPrompts) < maxWakeTargetReasons && !slices.Contains(t.actionPrompts, req.ActionPrompt) {
		t.actionPrompts = append(t.actionPrompts, req.ActionPrompt)
	}
	if timer, exists := w.timers[key]; exists {
		timer.Reset(delay)
	} else {
		w.timers[key] = w.clock.AfterFunc(delay, func() {
			w.flush(key)
		})
	}
	var deferCb func(swarmID, memberName string, seq uint64, reason string)
	var deferObs func(WakeObservation)
	var deferTarget *wakeTarget
	if precondFloor > 0 && (t.commitment || t.urgentPeer) {
		cp := *t
		cp.reasons = slices.Clone(t.reasons)
		cp.actionPrompts = slices.Clone(t.actionPrompts)
		cp.tasks = slices.Clone(t.tasks)
		deferTarget = &cp
		deferCb = w.onWakeDeferred
		deferObs = w.observer
	}
	w.mu.Unlock()
	if deferTarget != nil {
		msg := "deferred during precondition backoff window"
		if deferObs != nil {
			deferObs(deferTarget.observation(WakeDeferred, msg))
		} else if deferCb != nil {
			deferCb(deferTarget.swarmID, deferTarget.memberName, deferTarget.latestSeq, msg)
		}
	}
	if coalesced {
		w.wakeMetrics().ObserveCoalesced(1)
	}
}

func (w *WakeRouter) cachedSummaries(ctx context.Context, bypassCache bool) (map[string]lsclient.TrajectorySummary, error) {
	if !bypassCache {
		w.trajMu.Lock()
		if w.trajCache != nil && w.clock.Now().Sub(w.trajAt) < wakeTrajCacheTTL {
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
	res, err := w.trajFlight.Do(ctx, flightKey, func(fctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
		if !bypassCache {
			w.trajMu.Lock()
			if w.trajCache != nil && w.clock.Now().Sub(w.trajAt) < wakeTrajCacheTTL {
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
		fetchedAt := w.clock.Now()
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
func (w *WakeRouter) ObserveTrajectories(summaries map[string]lsclient.TrajectorySummary) {
	w.observeTrajectoriesAt(summaries, w.clock.Now())
}

func (w *WakeRouter) recordWakeDelivered(convID string, deliveredAt time.Time, baseStepCount uint32, hasBase bool) {
	if w == nil || convID == "" {
		return
	}
	if deliveredAt.IsZero() {
		deliveredAt = w.clock.Now()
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

func (w *WakeRouter) observeTrajectoriesAt(summaries map[string]lsclient.TrajectorySummary, observedAt time.Time) {
	if w == nil || len(summaries) == 0 {
		return
	}
	if observedAt.IsZero() {
		observedAt = w.clock.Now()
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

func (w *WakeRouter) clampCoalesceDelayLocked(t *wakeTarget, delay time.Duration, now time.Time) time.Duration {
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

func (w *WakeRouter) requeueRetry(key string, target *wakeTarget, delay time.Duration) {
	w.mu.Lock()
	if w.closed || (w.sessions[key] != "" && w.sessions[key] != target.convID) {
		if w.inFlight[key] == target {
			delete(w.inFlight, key)
			delete(w.flushReset, key)
		}
		w.mu.Unlock()
		return
	}
	if w.inFlight[key] == target {
		delete(w.inFlight, key)
	}
	flushedInFlight := w.flushReset[key]
	if flushedInFlight {
		delete(w.flushReset, key)
		target.retryCount = 0
		target.urgent = true
		target.freshStatus = true
		target.notBefore = time.Time{}
		ud := w.urgentDebounce
		if ud <= 0 {
			ud = urgentWakeDebounce
		}
		if ud < delay {
			delay = ud
		}
	}
	if existing, ok := w.pending[key]; ok {
		// Merge any newer pending target that arrived while flushing.
		if target.latestSeq > existing.latestSeq {
			existing.latestSeq = target.latestSeq
		}
		if existing.deliveryKey == "" && target.deliveryKey != "" {
			existing.deliveryKey = target.deliveryKey
		}
		if target.tasksOverflow {
			existing.tasksOverflow = true
		}
		prevTaskName, prevGen := existing.taskName, existing.generation
		for _, ti := range target.tasks {
			existing.addTaskIdentity(ti)
		}
		if len(target.tasks) == 0 && (target.taskName != "" || target.review) {
			existing.addTaskIdentity(WakeTaskIdentity{TaskName: target.taskName, Generation: target.generation, Review: target.review})
		}
		if prevTaskName != "" {
			existing.taskName, existing.generation = prevTaskName, prevGen
		}
		existing.commitment = existing.commitment || target.commitment
		existing.urgent = existing.urgent || target.urgent
		existing.urgentPeer = existing.urgentPeer || target.urgentPeer
		for _, r := range target.reasons {
			if len(existing.reasons) >= maxWakeTargetReasons {
				break
			}
			if r != "" && !slices.Contains(existing.reasons, r) {
				existing.reasons = append(existing.reasons, r)
			}
		}
		for _, ap := range target.actionPrompts {
			if len(existing.actionPrompts) >= maxWakeTargetReasons {
				break
			}
			if ap != "" && !slices.Contains(existing.actionPrompts, ap) {
				existing.actionPrompts = append(existing.actionPrompts, ap)
			}
		}
		staleRetry := existing.latestSeq > target.latestSeq || (existing.freshStatus && !target.freshStatus)
		if !staleRetry && existing.retryCount < target.retryCount {
			existing.retryCount = target.retryCount
		}
		if target.precondDelayed {
			existing.precondDelayed = true
		}
		if !staleRetry && target.notBefore.After(existing.notBefore) {
			existing.notBefore = target.notBefore
		}
		if target.freshStatus {
			existing.freshStatus = true
		}
		now := w.clock.Now()
		retryDelay := delay
		if existing.freshStatus && existing.notBefore.IsZero() {
			ud := w.urgentDebounce
			if ud <= 0 {
				ud = urgentWakeDebounce
			}
			if ud < retryDelay {
				retryDelay = ud
			}
		}
		if !existing.notBefore.IsZero() {
			if rem := existing.notBefore.Sub(now); rem > retryDelay {
				retryDelay = rem
			}
		}
		if timer, exists := w.timers[key]; exists {
			timer.Reset(retryDelay)
		} else {
			w.timers[key] = w.clock.AfterFunc(retryDelay, func() {
				w.flush(key)
			})
		}
		w.mu.Unlock()
		w.wakeMetrics().ObserveCoalesced(1)
		return
	}
	if !target.notBefore.IsZero() {
		if rem := target.notBefore.Sub(w.clock.Now()); rem > delay {
			delay = rem
		}
	}
	w.pending[key] = target
	w.timers[key] = w.clock.AfterFunc(delay, func() {
		w.flush(key)
	})
	w.mu.Unlock()
}

func (w *WakeRouter) consumeInFlightFlushReset(key string, target *wakeTarget) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || !w.flushReset[key] {
		return false
	}
	delete(w.flushReset, key)
	if w.inFlight[key] == target {
		delete(w.inFlight, key)
	}
	return true
}

func (w *WakeRouter) clearInFlight(key string, target *wakeTarget) {
	w.mu.Lock()
	if w.inFlight[key] == target {
		delete(w.inFlight, key)
		delete(w.flushReset, key)
	}
	w.mu.Unlock()
}

func (w *WakeRouter) flush(key string) {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	target := w.pending[key]
	delete(w.pending, key)
	delete(w.timers, key)
	if target == nil || (w.ls == nil && !activeconv.IsExecConvID(target.convID)) {
		w.mu.Unlock()
		return
	}
	w.inFlight[key] = target
	delete(w.flushReset, key)
	observer := w.observer
	hostDelivery := w.hostDelivery
	preSendGuard := w.preSendGuard
	execWake := w.execWake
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
	defer w.clearInFlight(key, target)

	// Bound concurrent LS wake RPCs to avoid thundering-herd spikes across 50+ members.
	select {
	case w.sem <- struct{}{}:
	case <-w.stopCtx.Done():
		return
	}
	defer func() { <-w.sem }()
	if w.stopCtx.Err() != nil {
		return
	}

	ctx, cancel := context.WithTimeout(w.stopCtx, 20*time.Second)
	defer cancel()

	reasonSummary := strings.Join(target.reasons, "; ")
	if reasonSummary == "" {
		reasonSummary = fmt.Sprintf("new board activity through #%d", target.latestSeq)
	}

	if activeconv.IsExecConvID(target.convID) {
		if execWake == nil {
			return
		}
		o := target.observation(WakeDelivered, reasonSummary)
		if preSendGuard != nil {
			params := lsclient.SendMessageParams{
				CascadeID: target.convID,
				PlanModel: target.modelEnum,
			}
			if guardErr := preSendGuard(ctx, o, params); guardErr != nil {
				w.wakeMetrics().ObserveDispatch(wakeOutcomeSendError)
				log.Printf("[nectere/wake] pre_send_blocked swarm=%s member=%s seq=%d err=%v", target.swarmID, target.memberName, target.latestSeq, guardErr)
				msg := fmt.Sprintf("wake blocked (%v): %s", guardErr, reasonSummary)
				if observer != nil {
					observer(target.observation(WakeDeferred, msg))
				} else if onDeferred != nil {
					onDeferred(target.swarmID, target.memberName, target.latestSeq, msg)
				}
				return
			}
		}
		handled, err := execWake(ctx, &o)
		if !handled {
			return
		}
		if err != nil {
			w.wakeMetrics().ObserveDispatch(wakeOutcomeSendError)
			o.Kind = WakeDeferred
			o.Reason = err.Error()
		} else {
			w.wakeMetrics().ObserveDispatch(wakeOutcomeDelivered)
		}
		if observer != nil {
			observer(o)
		}
		return
	}
	m := w.wakeMetrics()
	var (
		baseStepCount uint32
		hasBase       bool
	)
	// Check if target is currently busy. If busy and waiting_explicit, commitment, or urgentPeer wake,
	// persist PendingWakeSeq and retry with bounded backoff (1s, 2s, 4s) instead of dropping permanently.
	if summaries, err := w.cachedSummaries(ctx, target.retryCount > 0 || target.freshStatus); err == nil {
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
				if observer != nil {
					observer(target.observation(WakeDeferred, reasonSummary))
				} else if onDeferred != nil {
					onDeferred(target.swarmID, target.memberName, target.latestSeq, reasonSummary)
				}
				m.ObserveDeferral(wakeReasonRunning)
				if target.retryCount < len(backoffs) {
					delay := backoffs[target.retryCount]
					retryTarget := *target
					retryTarget.tasks = slices.Clone(target.tasks)
					retryTarget.retryCount++
					retryTarget.freshStatus = false
					w.requeueRetry(key, &retryTarget, delay)
					m.ObserveRetry(wakeReasonRunning)
					m.ObserveDispatch(wakeOutcomeDeferredRetry)
				} else if w.consumeInFlightFlushReset(key, target) {
					retryTarget := *target
					retryTarget.tasks = slices.Clone(target.tasks)
					retryTarget.retryCount = 0
					retryTarget.urgent = true
					retryTarget.freshStatus = true
					retryTarget.notBefore = time.Time{}
					delay := w.urgentDebounce
					if delay <= 0 {
						delay = urgentWakeDebounce
					}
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

	prefixes := WakePrefixes{}
	if swarmPrefixFn != nil {
		prefixes.Swarm = swarmPrefixFn(target.swarmID, target.convID)
	}
	if steeringPrefix != nil {
		prefixes.Steering = steeringPrefix(target.swarmID, target.memberName)
		if len(prefixes.Steering) > 8192 {
			log.Printf("[nectere/wake] large_steering_prefix swarm=%s member=%s bytes=%d (preserved verbatim)", target.swarmID, target.memberName, len(prefixes.Steering))
		}
	}
	if kickoffPrefix != nil {
		prefixes.Kickoff = kickoffPrefix(target.swarmID, target.memberName)
	}
	prompt := PrepareWakePrompt(target.swarmID, target.latestSeq, reasonSummary, target.actionPrompts, prefixes)

	msgID := fmt.Sprintf("nectere-wake-%s-%s-%d", target.swarmID, target.memberName, target.latestSeq)
	if dk := strings.TrimSpace(target.deliveryKey); dk != "" {
		msgID = fmt.Sprintf("nectere-wake-%s-%s-%d-%s", target.swarmID, target.memberName, target.latestSeq, dk)
	}
	// A cached retry or watchdog replay of this board sequence is the same host message.
	if ctx.Err() != nil {
		return
	}
	params := lsclient.SendMessageParams{
		CascadeID:       target.convID,
		Prompt:          prompt,
		PlanModel:       target.modelEnum,
		ClientMessageID: msgID,
	}
	var err error
	obs := target.observation(WakeDelivered, reasonSummary)
	if preSendGuard != nil {
		if guardErr := preSendGuard(ctx, obs, params); guardErr != nil {
			m.ObserveDispatch(wakeOutcomeSendError)
			log.Printf("[nectere/wake] pre_send_blocked swarm=%s member=%s seq=%d err=%v", target.swarmID, target.memberName, target.latestSeq, guardErr)
			msg := fmt.Sprintf("wake blocked (%v): %s", guardErr, reasonSummary)
			if observer != nil {
				observer(target.observation(WakeDeferred, msg))
			} else if onDeferred != nil {
				onDeferred(target.swarmID, target.memberName, target.latestSeq, msg)
			}
			return
		}
	}
	if hostDelivery != nil {
		err = hostDelivery(ctx, obs, params)
	} else {
		err = w.ls.SendUserCascadeMessage(ctx, params)
	}
	if err == nil {
		w.clearPrecondBackoff(target.convID)
		w.recordWakeDelivered(target.convID, w.clock.Now(), baseStepCount, hasBase)
		m.ObserveDispatch(wakeOutcomeDelivered)
		if observer != nil {
			observer(target.observation(WakeDelivered, reasonSummary))
		} else if onWake != nil {
			onWake(target.swarmID, target.memberName, target.latestSeq, reasonSummary)
		}
	} else {
		if lsclient.IsRateLimitErr(err) {
			if observer != nil {
				observer(target.observation(WakeRateLimited, reasonSummary))
			} else if onRateLimit != nil {
				onRateLimit(target.swarmID, target.memberName, target.modelEnum)
			}
			m.ObserveDeferral(wakeReasonRateLimit)
			m.ObserveDispatch(wakeOutcomeRateLimited)
		} else if lsclient.IsWakePreconditionBlockedErr(err) {
			m.ObserveDeferral(wakeReasonSendError)
			m.ObserveDispatch(wakeOutcomeSendError)
			failNow := w.clock.Now()
			waitFor, failures := w.recordPrecondFailure(target.convID, target.latestSeq, failNow)
			log.Printf("[nectere/wake] precondition_blocked swarm=%s member=%s seq=%d failures=%d next_retry_in=%s err=%v",
				target.swarmID, target.memberName, target.latestSeq, failures, waitFor, err)
			// Keyed claims (deliveryKey != "") and delayed newer-seq commitment wakes must
			// schedule a bounded, backoff-respecting retry instead of dropping silently on
			// transient HTTP 400 failed_precondition, while keeping unkeyed same-seq
			// watchdog retries suppressed until the next scheduled event.
			if (strings.TrimSpace(target.deliveryKey) != "" || target.precondDelayed) && target.retryCount < len(backoffs) {
				retryTarget := *target
				retryTarget.tasks = slices.Clone(target.tasks)
				retryTarget.retryCount++
				retryTarget.precondDelayed = true
				retryTarget.freshStatus = true
				retryTarget.notBefore = failNow.Add(waitFor)
				w.requeueRetry(key, &retryTarget, waitFor)
				m.ObserveRetry(wakeReasonSendError)
			}
		} else {
			m.ObserveDeferral(wakeReasonSendError)
			m.ObserveDispatch(wakeOutcomeSendError)
			nowNano := w.clock.Now().UnixNano()
			prev := w.lastErrLogNano.Load()
			if nowNano-prev >= int64(15*time.Second) && w.lastErrLogNano.CompareAndSwap(prev, nowNano) {
				log.Printf("[nectere/wake] send_error swarm=%s member=%s seq=%d err=%v", target.swarmID, target.memberName, target.latestSeq, err)
			}
			if target.retryCount < len(backoffs) {
				delay := backoffs[target.retryCount]
				retryTarget := *target
				retryTarget.tasks = slices.Clone(target.tasks)
				retryTarget.retryCount++
				retryTarget.freshStatus = false
				w.requeueRetry(key, &retryTarget, delay)
				m.ObserveRetry(wakeReasonSendError)
			} else if w.consumeInFlightFlushReset(key, target) {
				retryTarget := *target
				retryTarget.tasks = slices.Clone(target.tasks)
				retryTarget.retryCount = 0
				retryTarget.urgent = true
				retryTarget.freshStatus = true
				retryTarget.notBefore = time.Time{}
				delay := w.urgentDebounce
				if delay <= 0 {
					delay = urgentWakeDebounce
				}
				w.requeueRetry(key, &retryTarget, delay)
				m.ObserveRetry(wakeReasonSendError)
			}
		}
		if observer != nil {
			observer(target.observation(WakeDeferred, fmt.Sprintf("wake send error (%v): %s", err, reasonSummary)))
		} else if onDeferred != nil {
			onDeferred(target.swarmID, target.memberName, target.latestSeq, fmt.Sprintf("wake send error (%v): %s", err, reasonSummary))
		}
	}
}

// Pending reports detached queue state without exposing synchronization or timers.
func (w *WakeRouter) Pending(swarmID, member string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	key := swarmID + ":" + member
	return w.pending[key] != nil || w.timers[key] != nil
}
func (w *WakeRouter) Concurrency() int { return cap(w.sem) }
func (w *WakeRouter) DebounceFor(req WakeRequest) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.resolveDebounceLocked(req)
}
func (w *WakeRouter) CachedSummaries(ctx context.Context, fresh bool) (map[string]lsclient.TrajectorySummary, error) {
	return w.cachedSummaries(ctx, fresh)
}

// SetObserver replaces legacy notifications with an identity-bound observation.
// It is invoked without the queue lock; the facade checks ConversationID under
// its aggregate lock before accepting any member or quota mutation.
func (w *WakeRouter) SetExecutableWake(fn func(context.Context, *WakeObservation) (bool, error)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.execWake = fn
}

func (w *WakeRouter) SetHostDelivery(send func(context.Context, WakeObservation, lsclient.SendMessageParams) error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.hostDelivery = send
}

// SetPreSendGuard installs a callback evaluated immediately before hostDelivery
// or SendUserCascadeMessage. Returning a non-nil error suppresses delivery
// without retrying.
func (w *WakeRouter) SetPreSendGuard(fn func(context.Context, WakeObservation, lsclient.SendMessageParams) error) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.preSendGuard = fn
}

func (w *WakeRouter) SetObserver(fn func(WakeObservation)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.observer = fn
}
