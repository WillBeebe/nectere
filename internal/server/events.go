package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"
)

const (
	maxSSESubscribers  = 32
	defaultSSECoalesce = 150 * time.Millisecond
	defaultSSEPing     = 20 * time.Second
)

type sseEvent struct {
	Event     string
	Data      string
	Immediate bool
}

type sseSub struct {
	signal  chan struct{}
	urgent  chan struct{}
	pending map[string]sseEvent
}

type eventHub struct {
	mu       sync.Mutex
	subs     map[*sseSub]struct{}
	coalesce time.Duration
	ping     time.Duration
}

func newEventHub() *eventHub {
	return &eventHub{
		subs:     make(map[*sseSub]struct{}),
		coalesce: defaultSSECoalesce,
		ping:     defaultSSEPing,
	}
}

func (h *eventHub) subscribe() (*sseSub, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.subs) >= maxSSESubscribers {
		return nil, false
	}
	sub := &sseSub{
		signal:  make(chan struct{}, 1),
		urgent:  make(chan struct{}, 1),
		pending: make(map[string]sseEvent),
	}
	h.subs[sub] = struct{}{}
	return sub, true
}

func (h *eventHub) unsubscribe(sub *sseSub) {
	h.mu.Lock()
	delete(h.subs, sub)
	h.mu.Unlock()
}

func (h *eventHub) publish(key string, ev sseEvent) {
	h.mu.Lock()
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
	sub, ok := s.events.subscribe()
	if !ok {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "too many live event subscribers"})
		return
	}
	defer s.events.unsubscribe(sub)

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-store")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	rc := http.NewResponseController(w)
	if _, err := fmt.Fprint(w, ": connected\n\n"); err != nil {
		return
	}
	if err := rc.Flush(); err != nil {
		return
	}

	pingInterval := s.events.ping
	if pingInterval <= 0 {
		pingInterval = defaultSSEPing
	}
	pingTicker := time.NewTicker(pingInterval)
	defer pingTicker.Stop()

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
		for _, ev := range events {
			if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Event, ev.Data); err != nil {
				return false
			}
		}
		if len(events) > 0 {
			if err := rc.Flush(); err != nil {
				return false
			}
		}
		return true
	}

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case <-sub.urgent:
			stopTimer()
			if !writePending() {
				return
			}
		case <-sub.signal:
			delay := s.events.coalesce
			if delay <= 0 {
				if !writePending() {
					return
				}
				continue
			}
			if flushTimer == nil {
				flushTimer = time.NewTimer(delay)
				flushCh = flushTimer.C
			}
		case <-flushCh:
			flushTimer = nil
			flushCh = nil
			if !writePending() {
				return
			}
		case <-pingTicker.C:
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		}
	}
}
