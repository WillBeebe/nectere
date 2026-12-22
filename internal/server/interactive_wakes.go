package server

//go:generate go run ./wakegen/cmd -out interactive_wakes_gen.go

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

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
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

// InteractiveWakeHub coordinates SSE wake and cancel delivery for attached interactive sessions.
type InteractiveWakeHub struct {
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

// NewInteractiveWakeHub constructs an InteractiveWakeHub ready to wrap clients before Server creation.
func NewInteractiveWakeHub() *InteractiveWakeHub {
	return &InteractiveWakeHub{
		closedCh:     make(chan struct{}),
		sessions:     make(map[string]*interactiveWakeSession),
		pingInterval: defaultWakePing,
		writeTimeout: defaultWakeWriteTimeout,
		ackTimeout:   defaultWakeAckTimeout,
		gracePeriod:  defaultWakeGracePeriod,
		ringCap:      defaultWakeRingSize,
	}
}

func (h *InteractiveWakeHub) Close() {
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

func (h *InteractiveWakeHub) subscribe(convID string, afterSeq uint64, hasAfterSeq bool) (*interactiveWakeSubscriber, []interactiveSSEFrame, bool) {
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

func (h *InteractiveWakeHub) unregister(convID string, subID uint64) {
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

func (h *InteractiveWakeHub) armGraceCleanupLocked(convID string, sess *interactiveWakeSession) {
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

func (h *InteractiveWakeHub) ack(convID, wakeID string) bool {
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

func (h *InteractiveWakeHub) nextWakeIDLocked(prefix string, seq uint64) string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		n := h.seqRand.Add(1)
		return fmt.Sprintf("%s-%d-%d", prefix, seq, n)
	}
	return fmt.Sprintf("%s-%d-%s", prefix, seq, hex.EncodeToString(b[:]))
}

func (h *InteractiveWakeHub) deliverWake(ctx context.Context, params lsclient.SendMessageParams) (bool, error) {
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
	// The subscriber may have connected after the caller's capability check.
	// Do not acknowledge a plain wake as a successful native compaction.
	if params.Compact {
		h.mu.Unlock()
		return true, harness.ErrUnsupported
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

func (h *InteractiveWakeHub) deliverCancel(ctx context.Context, convID string, killBackgroundTasks bool) (bool, error) {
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

// WrapLS wraps base so interactive wake delivery/cancellation intercepts
// SendUserCascadeMessage and CancelCascadeInvocation while preserving every optional interface
// implemented by base (harness.Driver, harness.TranscriptProvider, harness.TailTranscriptProvider,
// lsclient.TokenUsageProvider, lsclient.SessionStateProvider, lsclient.FreshTrajectoriesProvider,
// lsclient.ModelsCacheInvalidator, lsclient.RateLimitHookSetter, lsclient.ModelStatusProvider).
func (h *InteractiveWakeHub) WrapLS(base lsclient.API) lsclient.API {
	if base == nil || h == nil {
		return base
	}
	// Prevent double-wrapping the same hub if called multiple times.
	if existing, ok := base.(interface{ interactiveWakeHubRef() *InteractiveWakeHub }); ok && existing.interactiveWakeHubRef() == h {
		return base
	}
	core := &interactiveWakeCore{
		hub:  h,
		base: base,
	}
	return composeInteractiveWakeWrapper(core, base)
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
	return s.interactiveWakes.WrapLS(base)
}

type interactiveWakeCore struct {
	hub  *InteractiveWakeHub
	base lsclient.API
}

func (c *interactiveWakeCore) interactiveWakeHubRef() *InteractiveWakeHub { return c.hub }

func (c *interactiveWakeCore) GetModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	return c.base.GetModels(ctx)
}

func (c *interactiveWakeCore) ResolveModel(ctx context.Context, query string) (lsclient.ResolvedModel, error) {
	return c.base.ResolveModel(ctx, query)
}

func (c *interactiveWakeCore) StartCascade(ctx context.Context, params lsclient.StartCascadeParams) (string, error) {
	return c.base.StartCascade(ctx, params)
}

func (c *interactiveWakeCore) SupportsContextCompact(cascadeID string) bool {
	if !lsclient.SupportsContextCompact(c.base, cascadeID) {
		return false
	}
	// Wake streams deliver a plain prompt, without slash-command scope items.
	h := c.hub
	h.mu.Lock()
	defer h.mu.Unlock()
	return !h.sessions[strings.TrimSpace(cascadeID)].isActiveLocked(time.Now(), h.gracePeriod)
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
