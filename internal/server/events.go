package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	maxSSESubscribers      = 64
	defaultSSECoalesce     = 150 * time.Millisecond
	defaultSSEPing         = 20 * time.Second
	defaultSSETTL          = 5 * time.Minute
	defaultSSEWriteTimeout = 5 * time.Second
)

type sseEvent struct {
	Event     string
	Data      string
	Immediate bool
}

type sseSub struct {
	id        uint64
	createdAt time.Time
	signal    chan struct{}
	urgent    chan struct{}
	evict     chan struct{}
	evictOnce sync.Once
	pending   map[string]sseEvent
}

func (s *sseSub) closeEvict() {
	s.evictOnce.Do(func() {
		close(s.evict)
	})
}

type sseConfig struct {
	coalesce     time.Duration
	ping         time.Duration
	ttl          time.Duration
	writeTimeout time.Duration
}

type eventHub struct {
	mu           sync.Mutex
	subs         map[*sseSub]struct{}
	nextID       uint64
	maxSubs      int
	coalesce     time.Duration
	ping         time.Duration
	ttl          time.Duration
	writeTimeout time.Duration
	closed       bool
}

func newEventHub() *eventHub {
	return &eventHub{
		subs:         make(map[*sseSub]struct{}),
		maxSubs:      maxSSESubscribers,
		coalesce:     defaultSSECoalesce,
		ping:         defaultSSEPing,
		ttl:          defaultSSETTL,
		writeTimeout: defaultSSEWriteTimeout,
	}
}

func (h *eventHub) config() sseConfig {
	h.mu.Lock()
	cfg := sseConfig{
		coalesce:     h.coalesce,
		ping:         h.ping,
		ttl:          h.ttl,
		writeTimeout: h.writeTimeout,
	}
	h.mu.Unlock()
	if cfg.ping <= 0 {
		cfg.ping = defaultSSEPing
	}
	if cfg.ttl <= 0 {
		cfg.ttl = defaultSSETTL
	}
	if cfg.writeTimeout <= 0 {
		cfg.writeTimeout = defaultSSEWriteTimeout
	}
	return cfg
}

func (h *eventHub) ActiveCount() int {
	if h == nil {
		return 0
	}
	h.mu.Lock()
	n := len(h.subs)
	h.mu.Unlock()
	return n
}

func (h *eventHub) Close() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.closed = true
	for sub := range h.subs {
		delete(h.subs, sub)
		sub.closeEvict()
	}
	h.mu.Unlock()
}

func (h *eventHub) subscribe() (*sseSub, bool) {
	if h == nil {
		return nil, false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, false
	}
	limit := h.maxSubs
	if limit <= 0 {
		limit = maxSSESubscribers
	}
	for len(h.subs) >= limit {
		var oldest *sseSub
		for candidate := range h.subs {
			if oldest == nil || candidate.id < oldest.id {
				oldest = candidate
			}
		}
		if oldest == nil {
			break
		}
		delete(h.subs, oldest)
		oldest.closeEvict()
	}
	h.nextID++
	sub := &sseSub{
		id:        h.nextID,
		createdAt: time.Now(),
		signal:    make(chan struct{}, 1),
		urgent:    make(chan struct{}, 1),
		evict:     make(chan struct{}),
		pending:   make(map[string]sseEvent),
	}
	h.subs[sub] = struct{}{}
	return sub, true
}

func (h *eventHub) unsubscribe(sub *sseSub) {
	if h == nil || sub == nil {
		return
	}
	h.mu.Lock()
	delete(h.subs, sub)
	h.mu.Unlock()
}

func (h *eventHub) publish(key string, ev sseEvent) {
	if h == nil {
		return
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	for sub := range h.subs {
		subEv := ev
		if prev, ok := sub.pending[key]; ok && prev.Immediate {
			subEv.Immediate = true
		}
		sub.pending[key] = subEv
		if subEv.Immediate {
			select {
			case sub.urgent <- struct{}{}:
			default:
			}
		} else {
			select {
			case sub.signal <- struct{}{}:
			default:
			}
		}
	}
	h.mu.Unlock()
}

func (h *eventHub) drain(sub *sseSub) []sseEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(sub.pending) == 0 {
		return nil
	}
	keys := make([]string, 0, len(sub.pending))
	for k := range sub.pending {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]sseEvent, 0, len(keys))
	for _, k := range keys {
		out = append(out, sub.pending[k])
		delete(sub.pending, k)
	}
	return out
}

// PublishSwarm enqueues a lightweight coalesced invalidation event for a swarm update.
func (h *eventHub) PublishSwarm(swarmID string, boardSeq uint64) {
	if h == nil || swarmID == "" {
		return
	}
	payload, _ := json.Marshal(map[string]any{
		"swarm_id":  swarmID,
		"board_seq": boardSeq,
	})
	h.publish("swarm:"+swarmID, sseEvent{
		Event: "swarm",
		Data:  string(payload),
	})
}

// PublishRun enqueues a lightweight coalesced invalidation event for a DAG run update.
func (h *eventHub) PublishRun(runID, status string) {
	if h == nil || runID == "" {
		return
	}
	payload, _ := json.Marshal(map[string]any{
		"run_id": runID,
		"status": status,
	})
	urgent := status == "completed" || status == "failed" || status == "cancelled"
	h.publish("run:"+runID, sseEvent{
		Event:     "run",
		Data:      string(payload),
		Immediate: urgent,
	})
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	if s.events == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "event stream unavailable"})
		return
	}
	sub, ok := s.events.subscribe()
	if !ok {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "event stream unavailable"})
		return
	}
	defer s.events.unsubscribe(sub)

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-store")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	rc := http.NewResponseController(w)
	cfg := s.events.config()

	writeSSE := func(payload string) bool {
		_ = rc.SetWriteDeadline(time.Now().Add(cfg.writeTimeout))
		if _, err := fmt.Fprint(w, payload); err != nil {
			return false
		}
		if err := rc.Flush(); err != nil {
			return false
		}
		_ = rc.SetWriteDeadline(time.Time{})
		return true
	}

	if !writeSSE(": connected\n\n") {
		return
	}

	select {
	case <-sub.evict:
		_ = writeSSE("event: evicted\ndata: {\"reason\":\"capacity\"}\n\n")
		return
	default:
	}

	pingTicker := time.NewTicker(cfg.ping)
	defer pingTicker.Stop()

	ttlTimer := time.NewTimer(cfg.ttl)
	defer ttlTimer.Stop()

	var flushTimer *time.Timer
	var flushCh <-chan time.Time
	stopTimer := func() {
		if flushTimer != nil {
			if !flushTimer.Stop() {
				select {
				case <-flushTimer.C:
				default:
				}
			}
			flushTimer = nil
			flushCh = nil
		}
	}
	defer stopTimer()

	writePending := func() bool {
		events := s.events.drain(sub)
		if len(events) == 0 {
			return true
		}
		var sb strings.Builder
		for _, ev := range events {
			fmt.Fprintf(&sb, "event: %s\ndata: %s\n\n", ev.Event, ev.Data)
		}
		return writeSSE(sb.String())
	}

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case <-sub.evict:
			_ = writeSSE("event: evicted\ndata: {\"reason\":\"capacity\"}\n\n")
			return
		case <-ttlTimer.C:
			_ = writeSSE("event: recycle\ndata: {\"reason\":\"ttl\"}\n\n")
			return
		case <-sub.urgent:
			stopTimer()
			if !writePending() {
				return
			}
		case <-sub.signal:
			if cfg.coalesce <= 0 {
				if !writePending() {
					return
				}
				continue
			}
			if flushTimer == nil {
				flushTimer = time.NewTimer(cfg.coalesce)
				flushCh = flushTimer.C
			}
		case <-flushCh:
			flushTimer = nil
			flushCh = nil
			if !writePending() {
				return
			}
		case <-pingTicker.C:
			if !writeSSE(": ping\n\n") {
				return
			}
		}
	}
}
