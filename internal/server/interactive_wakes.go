package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/lsclient"
)

const (
	defaultWakePing         = 20 * time.Second
	defaultWakeWriteTimeout = 5 * time.Second
	defaultWakeAckTimeout   = 5 * time.Second
	defaultWakeGracePeriod  = 10 * time.Second
	defaultWakeRingSize     = 64
	wakeSubChannelBuf       = 64
)

var (
	errInteractiveWakeClosed       = errors.New("interactive wake hub closed")
	errInteractiveWakeDisconnected = errors.New("interactive wake subscriber disconnected before ack")
)

type interactiveWakeEvent struct {
	ID              string `json:"id"`
	ConvID          string `json:"conv_id"`
	ClientMessageID string `json:"client_message_id,omitempty"`
	Prompt          string `json:"prompt"`
	PlanModel       string `json:"plan_model,omitempty"`
	Swarm           bool   `json:"swarm,omitempty"`
	Seq             uint64 `json:"seq"`
	CreatedAt       string `json:"created_at"`
}

type interactiveCancelEvent struct {
	ID                  string `json:"id"`
	ConvID              string `json:"conv_id"`
	KillBackgroundTasks bool   `json:"kill_background_tasks,omitempty"`
	Seq                 uint64 `json:"seq"`
	CreatedAt           string `json:"created_at"`
}

type interactiveSSEFrame struct {
	id    string
	event string
	data  []byte
	seq   uint64
}

type interactiveWakeSubscriber struct {
	id   uint64
	ch   chan interactiveSSEFrame
	done chan struct{}
	once sync.Once
}

func (s *interactiveWakeSubscriber) closeDone() {
	if s != nil {
		s.once.Do(func() { close(s.done) })
	}
}

type interactiveWakeEntry struct {
	seq   uint64
	event string
	wake  *interactiveWakeEvent
	frame interactiveSSEFrame
	ackCh chan struct{}
	acked bool
}

type interactiveWakeSession struct {
	convID         string
	nextSeq        uint64
	nextSubID      uint64
	subscribers    map[uint64]*interactiveWakeSubscriber
	dropCh         chan struct{} // open while len(subscribers) > 0; closed when hitting 0
	lastDisconnect time.Time
	ring           []*interactiveWakeEntry
	byClientMsgID  map[string]*interactiveWakeEntry
	byWakeID       map[string]*interactiveWakeEntry
	graceTimer     *time.Timer
	activeWaiters  int
}

func newInteractiveWakeSession(convID string) *interactiveWakeSession {
	return &interactiveWakeSession{
		convID:        convID,
		subscribers:   make(map[uint64]*interactiveWakeSubscriber),
		byClientMsgID: make(map[string]*interactiveWakeEntry),
		byWakeID:      make(map[string]*interactiveWakeEntry),
	}
}

func (s *interactiveWakeSession) isActiveLocked(now time.Time, grace time.Duration) bool {
	if s == nil {
		return false
	}
	if len(s.subscribers) > 0 {
		return true
	}
	if !s.lastDisconnect.IsZero() && grace > 0 && now.Sub(s.lastDisconnect) < grace {
		return true
	}
	return false
}

func (s *interactiveWakeSession) appendEntryLocked(e *interactiveWakeEntry, ringCap int) {
	if ringCap <= 0 {
		ringCap = defaultWakeRingSize
	}
	if len(s.ring) >= ringCap {
		evictCount := len(s.ring) - ringCap + 1
		for i := 0; i < evictCount; i++ {
			old := s.ring[i]
			if old != nil && old.wake != nil {
				if cur := s.byWakeID[old.wake.ID]; cur == old {
					delete(s.byWakeID, old.wake.ID)
				}
				if old.wake.ClientMessageID != "" {
					if cur := s.byClientMsgID[old.wake.ClientMessageID]; cur == old {
						delete(s.byClientMsgID, old.wake.ClientMessageID)
					}
				}
			}
		}
		copy(s.ring, s.ring[evictCount:])
		for i := len(s.ring) - evictCount; i < len(s.ring); i++ {
			s.ring[i] = nil
		}
		s.ring = s.ring[:len(s.ring)-evictCount]
	}
	s.ring = append(s.ring, e)
	if e.wake != nil {
		s.byWakeID[e.wake.ID] = e
		if e.wake.ClientMessageID != "" {
			s.byClientMsgID[e.wake.ClientMessageID] = e
		}
	}
}

func (s *interactiveWakeSession) broadcastLocked(f interactiveSSEFrame) {
	for _, sub := range s.subscribers {
		select {
		case sub.ch <- f:
		default:
			// Slow subscriber is closing/stalled; drop its stream so it reconnects with replay.
			sub.closeDone()
		}
	}
}

type interactiveWakeHub struct {
	mu           sync.Mutex
	closed       bool
	closedCh     chan struct{}
	sessions     map[string]*interactiveWakeSession
	pingInterval time.Duration
	writeTimeout time.Duration
	ackTimeout   time.Duration
	gracePeriod  time.Duration
	ringCap      int
	seqRand      atomic.Uint64
}

func newInteractiveWakeHub() *interactiveWakeHub {
	return &interactiveWakeHub{
		closedCh:     make(chan struct{}),
		sessions:     make(map[string]*interactiveWakeSession),
		pingInterval: defaultWakePing,
		writeTimeout: defaultWakeWriteTimeout,
		ackTimeout:   defaultWakeAckTimeout,
		gracePeriod:  defaultWakeGracePeriod,
		ringCap:      defaultWakeRingSize,
	}
}

func (h *interactiveWakeHub) Close() {
	if h == nil {
		return
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	close(h.closedCh)
	for _, sess := range h.sessions {
		if sess.graceTimer != nil {
			sess.graceTimer.Stop()
			sess.graceTimer = nil
		}
		if sess.dropCh != nil {
			close(sess.dropCh)
			sess.dropCh = nil
		}
		for _, sub := range sess.subscribers {
			sub.closeDone()
		}
		sess.subscribers = make(map[uint64]*interactiveWakeSubscriber)
	}
	h.mu.Unlock()
}

func (h *interactiveWakeHub) subscribe(convID string, afterSeq uint64, hasAfterSeq bool) (*interactiveWakeSubscriber, []interactiveSSEFrame, bool) {
	if h == nil || convID == "" {
		return nil, nil, false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, nil, false
	}
	sess := h.sessions[convID]
	if sess == nil {
		sess = newInteractiveWakeSession(convID)
		h.sessions[convID] = sess
	}
	if sess.graceTimer != nil {
		sess.graceTimer.Stop()
		sess.graceTimer = nil
	}
	sess.lastDisconnect = time.Time{}
	if len(sess.subscribers) == 0 && sess.dropCh == nil {
		sess.dropCh = make(chan struct{})
	}
	sess.nextSubID++
	sub := &interactiveWakeSubscriber{
		id:   sess.nextSubID,
		ch:   make(chan interactiveSSEFrame, wakeSubChannelBuf),
		done: make(chan struct{}),
	}
	sess.subscribers[sub.id] = sub

	var replay []interactiveSSEFrame
	for _, e := range sess.ring {
		if e == nil {
			continue
		}
		if hasAfterSeq {
			if e.seq > afterSeq {
				replay = append(replay, e.frame)
			}
			continue
		}
		// Fresh reconnect without Last-Event-ID replays any pending unacked wakes.
		if e.wake != nil && !e.acked {
			replay = append(replay, e.frame)
		}
	}
	return sub, replay, true
}

func (h *interactiveWakeHub) unregister(convID string, subID uint64) {
	if h == nil || convID == "" {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	sess := h.sessions[convID]
	if sess == nil {
		return
	}
	sub, ok := sess.subscribers[subID]
	if ok {
		delete(sess.subscribers, subID)
		sub.closeDone()
	}
	if len(sess.subscribers) == 0 {
		if sess.dropCh != nil {
			close(sess.dropCh)
			sess.dropCh = nil
		}
		sess.lastDisconnect = time.Now()
		h.armGraceCleanupLocked(convID, sess)
	}
}

func (h *interactiveWakeHub) armGraceCleanupLocked(convID string, sess *interactiveWakeSession) {
	if sess.graceTimer != nil {
		sess.graceTimer.Stop()
	}
	grace := h.gracePeriod
	if grace <= 0 {
		if sess.activeWaiters == 0 && len(sess.subscribers) == 0 {
			delete(h.sessions, convID)
		}
		return
	}
	sess.graceTimer = time.AfterFunc(grace, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		cur := h.sessions[convID]
		if cur != sess || h.closed {
			return
		}
		if len(cur.subscribers) == 0 && cur.activeWaiters == 0 && !cur.lastDisconnect.IsZero() && time.Since(cur.lastDisconnect) >= grace {
			delete(h.sessions, convID)
		}
	})
}

func (h *interactiveWakeHub) ack(convID, wakeID string) bool {
	if h == nil || convID == "" || wakeID == "" {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	sess := h.sessions[convID]
	if sess == nil {
		return false
	}
	entry := sess.byWakeID[wakeID]
	if entry == nil || entry.wake == nil {
		return false
	}
	if !entry.acked {
		entry.acked = true
		close(entry.ackCh)
	}
	return true
}

func (h *interactiveWakeHub) nextWakeIDLocked(prefix string, seq uint64) string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		n := h.seqRand.Add(1)
		return fmt.Sprintf("%s-%d-%d", prefix, seq, n)
	}
	return fmt.Sprintf("%s-%d-%s", prefix, seq, hex.EncodeToString(b[:]))
}

func (h *interactiveWakeHub) deliverWake(ctx context.Context, params lsclient.SendMessageParams) (bool, error) {
	if h == nil {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	convID := strings.TrimSpace(params.CascadeID)
	if convID == "" {
		return false, nil
	}

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return false, nil
	}
	now := time.Now()
	sess := h.sessions[convID]
	if !sess.isActiveLocked(now, h.gracePeriod) {
		h.mu.Unlock()
		return false, nil
	}

	clientMsgID := strings.TrimSpace(params.ClientMessageID)
	var entry *interactiveWakeEntry
	requeueExisting := false
	if clientMsgID != "" {
		if existing := sess.byClientMsgID[clientMsgID]; existing != nil {
			if existing.acked {
				h.mu.Unlock()
				return true, nil
			}
			entry = existing
			requeueExisting = len(sess.subscribers) > 0
		}
	}

	if entry == nil {
		sess.nextSeq++
		seq := sess.nextSeq
		wakeID := h.nextWakeIDLocked("wk", seq)
		ev := interactiveWakeEvent{
			ID:              wakeID,
			ConvID:          convID,
			ClientMessageID: clientMsgID,
			Prompt:          params.Prompt,
			PlanModel:       params.PlanModel,
			Swarm:           params.Swarm,
			Seq:             seq,
			CreatedAt:       now.UTC().Format(time.RFC3339Nano),
		}
		raw, err := json.Marshal(ev)
		if err != nil {
			h.mu.Unlock()
			return true, err
		}
		entry = &interactiveWakeEntry{
			seq:   seq,
			event: "wake",
			wake:  &ev,
			frame: interactiveSSEFrame{
				id:    strconv.FormatUint(seq, 10),
				event: "wake",
				data:  raw,
				seq:   seq,
			},
			ackCh: make(chan struct{}),
		}
		sess.appendEntryLocked(entry, h.ringCap)
		sess.broadcastLocked(entry.frame)
	} else if requeueExisting {
		sess.broadcastLocked(entry.frame)
	}

	dropCh := sess.dropCh // non-nil only if subscribers are currently attached
	ackTimeout := h.ackTimeout
	if ackTimeout <= 0 {
		ackTimeout = defaultWakeAckTimeout
	}
	closedCh := h.closedCh
	sess.activeWaiters++
	h.mu.Unlock()

	defer func() {
		h.mu.Lock()
		sess.activeWaiters--
		if sess.activeWaiters == 0 && len(sess.subscribers) == 0 && !sess.lastDisconnect.IsZero() && time.Since(sess.lastDisconnect) >= h.gracePeriod {
			if h.sessions[convID] == sess {
				delete(h.sessions, convID)
			}
		}
		h.mu.Unlock()
	}()

	timer := time.NewTimer(ackTimeout)
	defer timer.Stop()

	select {
	case <-entry.ackCh:
		return true, nil
	case <-closedCh:
		select {
		case <-entry.ackCh:
			return true, nil
		default:
		}
		return true, errInteractiveWakeClosed
	case <-ctx.Done():
		select {
		case <-entry.ackCh:
			return true, nil
		default:
		}
		return true, ctx.Err()
	case <-dropCh:
		select {
		case <-entry.ackCh:
			return true, nil
		default:
		}
		return true, errInteractiveWakeDisconnected
	case <-timer.C:
		select {
		case <-entry.ackCh:
			return true, nil
		default:
		}
		return true, fmt.Errorf("interactive wake %s timed out waiting for ack: %w", entry.wake.ID, context.DeadlineExceeded)
	}
}

func (h *interactiveWakeHub) deliverCancel(ctx context.Context, convID string, killBackgroundTasks bool) (bool, error) {
	if h == nil {
		return false, nil
	}
	if ctx != nil && ctx.Err() != nil {
		return false, ctx.Err()
	}
	convID = strings.TrimSpace(convID)
	if convID == "" {
		return false, nil
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return false, nil
	}
	now := time.Now()
	sess := h.sessions[convID]
	if !sess.isActiveLocked(now, h.gracePeriod) {
		return false, nil
	}
	sess.nextSeq++
	seq := sess.nextSeq
	ev := interactiveCancelEvent{
		ID:                  h.nextWakeIDLocked("cn", seq),
		ConvID:              convID,
		KillBackgroundTasks: killBackgroundTasks,
		Seq:                 seq,
		CreatedAt:           now.UTC().Format(time.RFC3339Nano),
	}
	raw, err := json.Marshal(ev)
	if err != nil {
		return true, err
	}
	entry := &interactiveWakeEntry{
		seq:   seq,
		event: "cancel",
		frame: interactiveSSEFrame{
			id:    strconv.FormatUint(seq, 10),
			event: "cancel",
			data:  raw,
			seq:   seq,
		},
	}
	sess.appendEntryLocked(entry, h.ringCap)
	sess.broadcastLocked(entry.frame)
	return true, nil
}

// DeliverWake routes a cascade wake to an attached/in-grace interactive SSE subscriber
// and waits up to 5s/ctx for explicit ack. When an interactive session is attached or within
// disconnect grace, returns (true, err) on timeout/disconnect so host_delivery retries without
// falling through to spawn a duplicate headless session.
func (s *Server) DeliverWake(ctx context.Context, params lsclient.SendMessageParams) (bool, error) {
	if s == nil || s.interactiveWakes == nil {
		return false, nil
	}
	return s.interactiveWakes.deliverWake(ctx, params)
}

// DeliverCancel emits an SSE "event: cancel" frame to an attached/in-grace interactive
// subscriber for convID, returning intercepted=true when handled interactively.
func (s *Server) DeliverCancel(ctx context.Context, convID string, killBackgroundTasks bool) (bool, error) {
	if s == nil || s.interactiveWakes == nil {
		return false, nil
	}
	return s.interactiveWakes.deliverCancel(ctx, convID, killBackgroundTasks)
}

func (s *Server) handleSessionWakesSSE(w http.ResponseWriter, r *http.Request) {
	if s == nil || !s.isSidecarHeaderAuth(r) {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if s.interactiveWakes == nil {
		writeErr(w, http.StatusServiceUnavailable, "interactive wake hub unavailable")
		return
	}
	convID := strings.TrimSpace(r.PathValue("conv_id"))
	if convID == "" || strings.ContainsAny(convID, "/\\\r\n\x00") {
		writeErr(w, http.StatusBadRequest, "invalid conv_id")
		return
	}

	var afterSeq uint64
	hasAfterSeq := false
	rawAfter := strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	if rawAfter == "" && r.URL != nil {
		rawAfter = strings.TrimSpace(r.URL.Query().Get("since_seq"))
	}
	if rawAfter != "" {
		parsed, err := strconv.ParseUint(rawAfter, 10, 64)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "invalid Last-Event-ID")
			return
		}
		afterSeq = parsed
		hasAfterSeq = true
	}

	sub, replay, ok := s.interactiveWakes.subscribe(convID, afterSeq, hasAfterSeq)
	if !ok {
		writeErr(w, http.StatusServiceUnavailable, "interactive wake hub closed")
		return
	}
	defer s.interactiveWakes.unregister(convID, sub.id)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	rc := http.NewResponseController(w)
	writeTimeout := s.interactiveWakes.writeTimeout
	if writeTimeout <= 0 {
		writeTimeout = defaultWakeWriteTimeout
	}
	writeWithTimeout := func(format string, args ...any) error {
		_ = rc.SetWriteDeadline(time.Now().Add(writeTimeout))
		if _, err := fmt.Fprintf(w, format, args...); err != nil {
			return err
		}
		if err := rc.Flush(); err != nil {
			return err
		}
		_ = rc.SetWriteDeadline(time.Time{})
		return nil
	}

	if err := writeWithTimeout(": connected\n\n"); err != nil {
		return
	}
	for _, f := range replay {
		if err := writeWithTimeout("id: %s\nevent: %s\ndata: %s\n\n", f.id, f.event, f.data); err != nil {
			return
		}
	}

	pingInterval := s.interactiveWakes.pingInterval
	if pingInterval <= 0 {
		pingInterval = defaultWakePing
	}
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-sub.done:
			_ = writeWithTimeout(": closed\n\n")
			return
		case f := <-sub.ch:
			if err := writeWithTimeout("id: %s\nevent: %s\ndata: %s\n\n", f.id, f.event, f.data); err != nil {
				return
			}
		case <-ticker.C:
			if err := writeWithTimeout(": ping\n\n"); err != nil {
				return
			}
		}
	}
}

func (s *Server) handleSessionWakeAck(w http.ResponseWriter, r *http.Request) {
	if s == nil || !s.isSidecarHeaderAuth(r) {
		writeErr(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if s.interactiveWakes == nil {
		writeErr(w, http.StatusServiceUnavailable, "interactive wake hub unavailable")
		return
	}
	convID := strings.TrimSpace(r.PathValue("conv_id"))
	wakeID := strings.TrimSpace(r.PathValue("id"))
	if convID == "" || wakeID == "" || strings.ContainsAny(convID, "/\\\r\n\x00") || strings.ContainsAny(wakeID, "/\\\r\n\x00") {
		writeErr(w, http.StatusBadRequest, "invalid conv_id or wake id")
		return
	}
	if !s.interactiveWakes.ack(convID, wakeID) {
		writeErr(w, http.StatusNotFound, "wake not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"conv_id": convID,
		"id":      wakeID,
		"acked":   true,
	})
}

// WrapLSWithInteractiveWakes wraps base so interactive wake delivery/cancellation intercepts
// SendUserCascadeMessage and CancelCascadeInvocation while preserving every optional interface
// implemented by base (harness.Driver, harness.TranscriptProvider, harness.TailTranscriptProvider,
// lsclient.TokenUsageProvider, lsclient.SessionStateProvider, lsclient.FreshTrajectoriesProvider,
// lsclient.ModelsCacheInvalidator, lsclient.RateLimitHookSetter, lsclient.ModelStatusProvider).
func (s *Server) WrapLSWithInteractiveWakes(base lsclient.API) lsclient.API {
	if base == nil || s == nil || s.interactiveWakes == nil {
		return base
	}
	// Prevent double-wrapping the same hub if called multiple times.
	if existing, ok := base.(interface{ interactiveWakeHubRef() *interactiveWakeHub }); ok && existing.interactiveWakeHubRef() == s.interactiveWakes {
		return base
	}
	core := &interactiveWakeCore{
		hub:  s.interactiveWakes,
		base: base,
	}
	return composeInteractiveWakeWrapper(core, base)
}

type interactiveWakeCore struct {
	hub  *interactiveWakeHub
	base lsclient.API
}

func (c *interactiveWakeCore) interactiveWakeHubRef() *interactiveWakeHub { return c.hub }

func (c *interactiveWakeCore) GetModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	return c.base.GetModels(ctx)
}

func (c *interactiveWakeCore) ResolveModel(ctx context.Context, query string) (lsclient.ResolvedModel, error) {
	return c.base.ResolveModel(ctx, query)
}

func (c *interactiveWakeCore) StartCascade(ctx context.Context, params lsclient.StartCascadeParams) (string, error) {
	return c.base.StartCascade(ctx, params)
}

func (c *interactiveWakeCore) SendUserCascadeMessage(ctx context.Context, params lsclient.SendMessageParams) error {
	if intercepted, err := c.hub.deliverWake(ctx, params); intercepted {
		return err
	}
	return c.base.SendUserCascadeMessage(ctx, params)
}

func (c *interactiveWakeCore) WaitForConversationFullyIdle(ctx context.Context, cascadeID string, returnOnError bool) (bool, error) {
	return c.base.WaitForConversationFullyIdle(ctx, cascadeID, returnOnError)
}

func (c *interactiveWakeCore) GetAllCascadeTrajectories(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return c.base.GetAllCascadeTrajectories(ctx)
}

func (c *interactiveWakeCore) GetCascadeTrajectory(ctx context.Context, cascadeID string) (*lsclient.TrajectorySnapshot, error) {
	return c.base.GetCascadeTrajectory(ctx, cascadeID)
}

func (c *interactiveWakeCore) HandleAskQuestion(ctx context.Context, cascadeID, trajectoryID string, stepIndex uint32, responses []lsclient.AskQuestionEntry) error {
	return c.base.HandleAskQuestion(ctx, cascadeID, trajectoryID, stepIndex, responses)
}

func (c *interactiveWakeCore) HandlePermission(ctx context.Context, cascadeID, trajectoryID string, stepIndex uint32, allow bool, scope, denyInstruction string) error {
	return c.base.HandlePermission(ctx, cascadeID, trajectoryID, stepIndex, allow, scope, denyInstruction)
}

func (c *interactiveWakeCore) CancelCascadeInvocation(ctx context.Context, cascadeID string, killBackgroundTasks bool) error {
	if intercepted, err := c.hub.deliverCancel(ctx, cascadeID, killBackgroundTasks); intercepted {
		return err
	}
	return c.base.CancelCascadeInvocation(ctx, cascadeID, killBackgroundTasks)
}

// Capability mix-in adapters (disjoint method names) combined into concrete wrapper types
// so type assertions in server/swarm/coordinator preserve exact capabilities without reflection.

type wakeDriverAdapter struct{ driver harness.Driver }

func (a wakeDriverAdapter) DriverMeta() harness.Meta { return a.driver.DriverMeta() }
func (a wakeDriverAdapter) Close() error             { return a.driver.Close() }

type wakeTranscriptAdapter struct{ tp harness.TranscriptProvider }

func (a wakeTranscriptAdapter) GetTranscript(ctx context.Context, cid string) (*harness.Transcript, error) {
	return a.tp.GetTranscript(ctx, cid)
}

type wakeTailTranscriptAdapter struct {
	ttp harness.TailTranscriptProvider
}

func (a wakeTailTranscriptAdapter) GetTranscriptTail(ctx context.Context, cid string, limit int) (*harness.Transcript, error) {
	return a.ttp.GetTranscriptTail(ctx, cid, limit)
}

type wakeTokenUsageAdapter struct{ p lsclient.TokenUsageProvider }

func (a wakeTokenUsageAdapter) GetCascadeTokenUsage(ctx context.Context, cid string) (*lsclient.TokenUsage, error) {
	return a.p.GetCascadeTokenUsage(ctx, cid)
}

type wakeSessionStateAdapter struct{ p lsclient.SessionStateProvider }

func (a wakeSessionStateAdapter) GetCascadeSessionState(ctx context.Context, cid string) (*lsclient.SessionState, error) {
	return a.p.GetCascadeSessionState(ctx, cid)
}

type wakeFreshTrajectoriesAdapter struct {
	p lsclient.FreshTrajectoriesProvider
}

func (a wakeFreshTrajectoriesAdapter) GetAllCascadeTrajectoriesFresh(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return a.p.GetAllCascadeTrajectoriesFresh(ctx)
}

type wakeModelsCacheInvalidatorAdapter struct {
	p lsclient.ModelsCacheInvalidator
}

func (a wakeModelsCacheInvalidatorAdapter) InvalidateModelsCache() { a.p.InvalidateModelsCache() }

type wakeRateLimitHookSetterAdapter struct{ p lsclient.RateLimitHookSetter }

func (a wakeRateLimitHookSetterAdapter) SetOnRateLimit(fn func(path string, status int)) {
	a.p.SetOnRateLimit(fn)
}

type wakeModelStatusAdapter struct{ p lsclient.ModelStatusProvider }

func (a wakeModelStatusAdapter) CachedModelStatus() (int, bool) { return a.p.CachedModelStatus() }

// Concrete capability-preserving wrappers across all 512 subsets of optional interfaces.
type wakeCaps struct {
	drv harness.Driver
	tp  harness.TranscriptProvider
	ttp harness.TailTranscriptProvider
	tup lsclient.TokenUsageProvider
	ssp lsclient.SessionStateProvider
	ftp lsclient.FreshTrajectoriesProvider
	mci lsclient.ModelsCacheInvalidator
	rlh lsclient.RateLimitHookSetter
	msp lsclient.ModelStatusProvider
}

var wakeCapBuilders = [512]func(*interactiveWakeCore, wakeCaps) lsclient.API{
	0: func(c *interactiveWakeCore, _ wakeCaps) lsclient.API { return c },
	1: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
		}{c, wakeDriverAdapter{caps.drv}}
	},
	2: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
		}{c, wakeTranscriptAdapter{caps.tp}}
	},
	3: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}}
	},
	4: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}}
	},
	5: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}}
	},
	6: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}}
	},
	7: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}}
	},
	8: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}}
	},
	9: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}}
	},
	10: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}}
	},
	11: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}}
	},
	12: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}}
	},
	13: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}}
	},
	14: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}}
	},
	15: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}}
	},
	16: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeSessionStateAdapter
		}{c, wakeSessionStateAdapter{caps.ssp}}
	},
	17: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeSessionStateAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeSessionStateAdapter{caps.ssp}}
	},
	18: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeSessionStateAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}}
	},
	19: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeSessionStateAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}}
	},
	20: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}}
	},
	21: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}}
	},
	22: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}}
	},
	23: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}}
	},
	24: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}}
	},
	25: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}}
	},
	26: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}}
	},
	27: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}}
	},
	28: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}}
	},
	29: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}}
	},
	30: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}}
	},
	31: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}}
	},
	32: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeFreshTrajectoriesAdapter
		}{c, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	33: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	34: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	35: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	36: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	37: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	38: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	39: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	40: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	41: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	42: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	43: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	44: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	45: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	46: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	47: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	48: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	49: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	50: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	51: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	52: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	53: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	54: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	55: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	56: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	57: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	58: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	59: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	60: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	61: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	62: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	63: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}}
	},
	64: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	65: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	66: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	67: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	68: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	69: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	70: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	71: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	72: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	73: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	74: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	75: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	76: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	77: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	78: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	79: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	80: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	81: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	82: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	83: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	84: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	85: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	86: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	87: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	88: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	89: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	90: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	91: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	92: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	93: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	94: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	95: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	96: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	97: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	98: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	99: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	100: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	101: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	102: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	103: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	104: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	105: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	106: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	107: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	108: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	109: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	110: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	111: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	112: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	113: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	114: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	115: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	116: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	117: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	118: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	119: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	120: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	121: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	122: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	123: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	124: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	125: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	126: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	127: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}}
	},
	128: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeRateLimitHookSetterAdapter
		}{c, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	129: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	130: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	131: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	132: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	133: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	134: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	135: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	136: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	137: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	138: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	139: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	140: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	141: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	142: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	143: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	144: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	145: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	146: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	147: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	148: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	149: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	150: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	151: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	152: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	153: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	154: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	155: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	156: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	157: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	158: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	159: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	160: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	161: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	162: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	163: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	164: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	165: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	166: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	167: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	168: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	169: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	170: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	171: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	172: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	173: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	174: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	175: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	176: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	177: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	178: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	179: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	180: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	181: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	182: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	183: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	184: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	185: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	186: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	187: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	188: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	189: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	190: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	191: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	192: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	193: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	194: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	195: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	196: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	197: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	198: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	199: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	200: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	201: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	202: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	203: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	204: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	205: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	206: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	207: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	208: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	209: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	210: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	211: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	212: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	213: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	214: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	215: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	216: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	217: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	218: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	219: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	220: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	221: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	222: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	223: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	224: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	225: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	226: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	227: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	228: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	229: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	230: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	231: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	232: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	233: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	234: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	235: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	236: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	237: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	238: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	239: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	240: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	241: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	242: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	243: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	244: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	245: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	246: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	247: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	248: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	249: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	250: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	251: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	252: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	253: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	254: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	255: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}}
	},
	256: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeModelStatusAdapter
		}{c, wakeModelStatusAdapter{caps.msp}}
	},
	257: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeModelStatusAdapter{caps.msp}}
	},
	258: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeModelStatusAdapter{caps.msp}}
	},
	259: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeModelStatusAdapter{caps.msp}}
	},
	260: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeModelStatusAdapter{caps.msp}}
	},
	261: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeModelStatusAdapter{caps.msp}}
	},
	262: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeModelStatusAdapter{caps.msp}}
	},
	263: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeModelStatusAdapter{caps.msp}}
	},
	264: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeModelStatusAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeModelStatusAdapter{caps.msp}}
	},
	265: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeModelStatusAdapter{caps.msp}}
	},
	266: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeModelStatusAdapter{caps.msp}}
	},
	267: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeModelStatusAdapter{caps.msp}}
	},
	268: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelStatusAdapter{caps.msp}}
	},
	269: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelStatusAdapter{caps.msp}}
	},
	270: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelStatusAdapter{caps.msp}}
	},
	271: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelStatusAdapter{caps.msp}}
	},
	272: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeSessionStateAdapter
			wakeModelStatusAdapter
		}{c, wakeSessionStateAdapter{caps.ssp}, wakeModelStatusAdapter{caps.msp}}
	},
	273: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeSessionStateAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeSessionStateAdapter{caps.ssp}, wakeModelStatusAdapter{caps.msp}}
	},
	274: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeModelStatusAdapter{caps.msp}}
	},
	275: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeModelStatusAdapter{caps.msp}}
	},
	276: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelStatusAdapter{caps.msp}}
	},
	277: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelStatusAdapter{caps.msp}}
	},
	278: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelStatusAdapter{caps.msp}}
	},
	279: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelStatusAdapter{caps.msp}}
	},
	280: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelStatusAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelStatusAdapter{caps.msp}}
	},
	281: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelStatusAdapter{caps.msp}}
	},
	282: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelStatusAdapter{caps.msp}}
	},
	283: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelStatusAdapter{caps.msp}}
	},
	284: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelStatusAdapter{caps.msp}}
	},
	285: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelStatusAdapter{caps.msp}}
	},
	286: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelStatusAdapter{caps.msp}}
	},
	287: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelStatusAdapter{caps.msp}}
	},
	288: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	289: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	290: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	291: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	292: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	293: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	294: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	295: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	296: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	297: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	298: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	299: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	300: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	301: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	302: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	303: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	304: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	305: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	306: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	307: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	308: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	309: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	310: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	311: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	312: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	313: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	314: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	315: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	316: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	317: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	318: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	319: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelStatusAdapter{caps.msp}}
	},
	320: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	321: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	322: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	323: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	324: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	325: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	326: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	327: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	328: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	329: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	330: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	331: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	332: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	333: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	334: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	335: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	336: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	337: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	338: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	339: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	340: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	341: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	342: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	343: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	344: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	345: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	346: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	347: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	348: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	349: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	350: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	351: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	352: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	353: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	354: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	355: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	356: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	357: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	358: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	359: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	360: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	361: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	362: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	363: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	364: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	365: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	366: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	367: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	368: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	369: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	370: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	371: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	372: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	373: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	374: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	375: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	376: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	377: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	378: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	379: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	380: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	381: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	382: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	383: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeModelStatusAdapter{caps.msp}}
	},
	384: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	385: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	386: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	387: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	388: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	389: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	390: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	391: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	392: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	393: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	394: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	395: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	396: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	397: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	398: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	399: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	400: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	401: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	402: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	403: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	404: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	405: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	406: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	407: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	408: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	409: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	410: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	411: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	412: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	413: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	414: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	415: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	416: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	417: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	418: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	419: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	420: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	421: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	422: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	423: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	424: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	425: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	426: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	427: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	428: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	429: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	430: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	431: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	432: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	433: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	434: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	435: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	436: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	437: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	438: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	439: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	440: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	441: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	442: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	443: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	444: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	445: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	446: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	447: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	448: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	449: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	450: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	451: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	452: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	453: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	454: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	455: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	456: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	457: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	458: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	459: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	460: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	461: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	462: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	463: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	464: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	465: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	466: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	467: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	468: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	469: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	470: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	471: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	472: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	473: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	474: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	475: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	476: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	477: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	478: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	479: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	480: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	481: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	482: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	483: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	484: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	485: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	486: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	487: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	488: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	489: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	490: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	491: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	492: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	493: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	494: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	495: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	496: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	497: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	498: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	499: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	500: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	501: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	502: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	503: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	504: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	505: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	506: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	507: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	508: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	509: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	510: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
	511: func(c *interactiveWakeCore, caps wakeCaps) lsclient.API {
		return &struct {
			*interactiveWakeCore
			wakeDriverAdapter
			wakeTranscriptAdapter
			wakeTailTranscriptAdapter
			wakeTokenUsageAdapter
			wakeSessionStateAdapter
			wakeFreshTrajectoriesAdapter
			wakeModelsCacheInvalidatorAdapter
			wakeRateLimitHookSetterAdapter
			wakeModelStatusAdapter
		}{c, wakeDriverAdapter{caps.drv}, wakeTranscriptAdapter{caps.tp}, wakeTailTranscriptAdapter{caps.ttp}, wakeTokenUsageAdapter{caps.tup}, wakeSessionStateAdapter{caps.ssp}, wakeFreshTrajectoriesAdapter{caps.ftp}, wakeModelsCacheInvalidatorAdapter{caps.mci}, wakeRateLimitHookSetterAdapter{caps.rlh}, wakeModelStatusAdapter{caps.msp}}
	},
}

func composeInteractiveWakeWrapper(core *interactiveWakeCore, base lsclient.API) lsclient.API {
	var mask uint16
	var caps wakeCaps
	if v, ok := base.(harness.Driver); ok {
		caps.drv = v
		mask |= 1 << 0
	}
	if v, ok := base.(harness.TranscriptProvider); ok {
		caps.tp = v
		mask |= 1 << 1
	}
	if v, ok := base.(harness.TailTranscriptProvider); ok {
		caps.ttp = v
		mask |= 1 << 2
	}
	if v, ok := base.(lsclient.TokenUsageProvider); ok {
		caps.tup = v
		mask |= 1 << 3
	}
	if v, ok := base.(lsclient.SessionStateProvider); ok {
		caps.ssp = v
		mask |= 1 << 4
	}
	if v, ok := base.(lsclient.FreshTrajectoriesProvider); ok {
		caps.ftp = v
		mask |= 1 << 5
	}
	if v, ok := base.(lsclient.ModelsCacheInvalidator); ok {
		caps.mci = v
		mask |= 1 << 6
	}
	if v, ok := base.(lsclient.RateLimitHookSetter); ok {
		caps.rlh = v
		mask |= 1 << 7
	}
	if v, ok := base.(lsclient.ModelStatusProvider); ok {
		caps.msp = v
		mask |= 1 << 8
	}
	return wakeCapBuilders[mask](core, caps)
}
