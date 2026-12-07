package swarm

import (
	"context"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

const (
	defaultWakeDebounce = 200 * time.Millisecond
	urgentWakeDebounce  = 50 * time.Millisecond
	fanInWakeDebounce   = 800 * time.Millisecond
	wakeTrajCacheTTL    = 50 * time.Millisecond
)

var defaultRunningRetryBackoffs = []time.Duration{
	500 * time.Millisecond,
	1 * time.Second,
	2 * time.Second,
	4 * time.Second,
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
	fanIn        bool
	commitment   bool
	debounce     time.Duration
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
	fanIn         bool
	retryCount    int
}

// wakeRouter coalesces rapid bursts of Nexum events / @mentions and wakes
// parked swarm members at zero idle token cost via SendUserCascadeMessage,
// using adaptive debouncing (50ms urgent handoffs, 800ms fan-in bursts),
// bounded RUNNING retry backoff with PendingWakeSeq tracking, and actionable prompts.
type wakeRouter struct {
	ls lsclient.API

	mu               sync.Mutex
	debounce         time.Duration
	urgentDebounce   time.Duration
	fanInDebounce    time.Duration
	retryBackoffs    []time.Duration
	pending          map[string]*wakeTarget // key: swarmID + ":" + memberName
	timers           map[string]*time.Timer
	onWake           func(swarmID, memberName string, seq uint64, reason string)
	onWakeDeferred   func(swarmID, memberName string, seq uint64, reason string)
	onRateLimit      func(swarmID, memberName, modelEnum string)
	isWaiting        func(swarmID, memberName string) bool
	kickoffPrefix    func(swarmID, memberName string) string
	swarmPrefix      func(swarmID, convID string) string
	resolvePlanModel func(ctx context.Context, swarmID, memberName, currentEnum string) string
	closed           bool
	wg               sync.WaitGroup

	sem        chan struct{}
	trajMu     sync.Mutex
	trajCache  map[string]lsclient.TrajectorySummary
	trajAt     time.Time
	trajFlight usageFlightGroup[map[string]lsclient.TrajectorySummary]
}

func newWakeRouter(ls lsclient.API, debounce time.Duration, onWake func(swarmID, memberName string, seq uint64, reason string)) *wakeRouter {
	if debounce <= 0 {
		debounce = defaultWakeDebounce
	}
	return &wakeRouter{
		ls:             ls,
		debounce:       debounce,
		urgentDebounce: urgentWakeDebounce,
		fanInDebounce:  fanInWakeDebounce,
		retryBackoffs:  slices.Clone(defaultRunningRetryBackoffs),
		pending:        make(map[string]*wakeTarget),
		timers:         make(map[string]*time.Timer),
		onWake:         onWake,
		sem:            make(chan struct{}, 64),
	}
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

func (w *wakeRouter) SetModelResolverCallback(fn func(ctx context.Context, swarmID, memberName, currentEnum string) string) {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.resolvePlanModel = fn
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

// CancelStale cancels any pending debounced wake timer for (swarmID, memberName)
// whose latestSeq is already covered by readSeq, preventing a stale timer from
// firing after MarkWait parks the member and flipping its state back to working.
func (w *wakeRouter) CancelStale(swarmID, memberName string, readSeq uint64) {
	if w == nil || readSeq == 0 {
		return
	}
	key := swarmID + ":" + memberName
	w.mu.Lock()
	if t, ok := w.pending[key]; ok && t.latestSeq <= readSeq {
		if timer, exists := w.timers[key]; exists {
			timer.Stop()
			delete(w.timers, key)
		}
		delete(w.pending, key)
	}
	w.mu.Unlock()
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

func (w *wakeRouter) ScheduleEvent(req wakeRequest) {
	if w == nil || w.ls == nil || strings.TrimSpace(req.convID) == "" {
		return
	}
	key := req.swarmID + ":" + req.memberName
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}

	delay := w.resolveDebounceLocked(req)
	t, ok := w.pending[key]
	if !ok {
		t = &wakeTarget{
			swarmID:    req.swarmID,
			memberName: req.memberName,
			convID:     req.convID,
			modelEnum:  req.modelEnum,
			latestSeq:  req.seq,
			commitment: req.commitment,
			urgent:     req.urgent,
			fanIn:      req.fanIn,
		}
		w.pending[key] = t
	} else {
		if req.seq > t.latestSeq {
			t.latestSeq = req.seq
		}
		if req.modelEnum != "" {
			t.modelEnum = req.modelEnum
		}
		if req.commitment {
			t.commitment = true
		}
		if req.urgent {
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
	if req.reason != "" && !slices.Contains(t.reasons, req.reason) {
		t.reasons = append(t.reasons, req.reason)
	}
	if req.actionPrompt != "" && !slices.Contains(t.actionPrompts, req.actionPrompt) {
		t.actionPrompts = append(t.actionPrompts, req.actionPrompt)
	}
	if timer, exists := w.timers[key]; exists {
		timer.Reset(delay)
		return
	}
	w.timers[key] = time.AfterFunc(delay, func() {
		w.flush(key)
	})
}

func (w *wakeRouter) cachedSummaries(ctx context.Context, bypassCache bool) (map[string]lsclient.TrajectorySummary, error) {
	if !bypassCache {
		w.trajMu.Lock()
		if w.trajCache != nil && time.Since(w.trajAt) < wakeTrajCacheTTL {
			hit := maps.Clone(w.trajCache)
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
				hit := maps.Clone(w.trajCache)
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
		cached := maps.Clone(summaries)
		w.trajMu.Lock()
		w.trajCache = cached
		w.trajAt = time.Now()
		w.trajMu.Unlock()
		return cached, nil
	})
	if err != nil {
		return nil, err
	}
	return maps.Clone(res), nil
}

func (w *wakeRouter) requeueRetry(key string, target *wakeTarget, delay time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}
	if existing, ok := w.pending[key]; ok {
		// Merge any newer pending target that arrived while flushing.
		if target.latestSeq > existing.latestSeq {
			existing.latestSeq = target.latestSeq
		}
		existing.commitment = existing.commitment || target.commitment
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
			return
		}
		w.timers[key] = time.AfterFunc(delay, func() {
			w.flush(key)
		})
		return
	}
	w.pending[key] = target
	w.timers[key] = time.AfterFunc(delay, func() {
		w.flush(key)
	})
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
	swarmPrefixFn := w.swarmPrefix
	resolveModelFn := w.resolvePlanModel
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

	// Check if target is currently busy. If busy and waiting_explicit or commitment wake,
	// persist PendingWakeSeq and retry with bounded backoff (1s, 2s, 4s) instead of dropping permanently.
	if summaries, err := w.cachedSummaries(ctx, target.retryCount > 0); err == nil {
		if sum, ok := summaries[target.convID]; ok {
			if sum.Killed {
				return
			}
			st := strings.ToUpper(sum.Status)
			if strings.Contains(st, "RUNNING") && len(sum.WaitingSteps) == 0 {
				waitingExplicit := isWaiting != nil && isWaiting(target.swarmID, target.memberName)
				if !target.commitment && !waitingExplicit {
					return
				}
				if onDeferred != nil {
					onDeferred(target.swarmID, target.memberName, target.latestSeq, reasonSummary)
				}
				if target.retryCount < len(backoffs) {
					delay := backoffs[target.retryCount]
					retryTarget := *target
					retryTarget.retryCount++
					w.requeueRetry(key, &retryTarget, delay)
				}
				return
			}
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
	if kickoffPrefix != nil {
		if prefix := kickoffPrefix(target.swarmID, target.memberName); prefix != "" {
			prompt = prefix + "\n\n" + prompt
		}
	}

	msgID := fmt.Sprintf("nectere-wake-%s-%s-%d", target.swarmID, target.memberName, target.latestSeq)
	if target.retryCount > 0 {
		msgID = fmt.Sprintf("%s-r%d", msgID, target.retryCount)
	}
	planModel := target.modelEnum
	if resolveModelFn != nil {
		planModel = resolveModelFn(ctx, target.swarmID, target.memberName, planModel)
	}
	if err := w.ls.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID:       target.convID,
		Prompt:          prompt,
		PlanModel:       planModel,
		ClientMessageID: msgID,
	}); err == nil {
		if onWake != nil {
			onWake(target.swarmID, target.memberName, target.latestSeq, reasonSummary)
		}
	} else {
		if lsclient.IsRateLimitErr(err) && onRateLimit != nil {
			onRateLimit(target.swarmID, target.memberName, nonEmpty(planModel, target.modelEnum))
		}
		if onDeferred != nil {
			// Record PendingWakeSeq on send failure so watchdog IDLE reconciliation can retry delivery.
			onDeferred(target.swarmID, target.memberName, target.latestSeq, fmt.Sprintf("wake send error (%v): %s", err, reasonSummary))
		}
	}
}
