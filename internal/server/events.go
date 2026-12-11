package server

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

const (
	maxSSESubscribers      = 64
	maxSSEFilterIDs        = 64
	maxSSEKnownSwarms      = 512
	defaultSSECoalesce     = 150 * time.Millisecond
	defaultSSEPing         = 20 * time.Second
	defaultSSETTL          = 5 * time.Minute
	defaultSSEWriteTimeout = 5 * time.Second
)

type (
	sseEvent struct {
		Event, Data, Frame, Target string
		BoardSeq                   uint64
		Immediate                  bool
	}
	sseFilter struct {
		swarmIDs, wsKeys, runIDs, knownSwarms map[string]struct{}
		includeNew                            bool
	}
	sseSub struct {
		id                    uint64
		createdAt             time.Time
		signal, urgent, evict chan struct{}
		evictOnce             sync.Once
		pending               map[string]sseEvent
		filtered              bool
		filter                sseFilter
		knownSwarms           map[string]struct{}
	}
	sseConfig struct {
		coalesce, ping, ttl, writeTimeout time.Duration
	}
	eventHub struct {
		mu                                sync.Mutex
		subs                              map[*sseSub]struct{}
		nextID                            uint64
		nextBBSeq                         atomic.Uint64
		maxSubs                           int
		coalesce, ping, ttl, writeTimeout time.Duration
		closed                            bool
	}
)

func (f sseFilter) active() bool {
	return len(f.swarmIDs) > 0 || len(f.wsKeys) > 0 || len(f.runIDs) > 0
}

func matchSet(set map[string]struct{}, key string) bool {
	_, wild := set["*"]
	_, ok := set[key]
	return wild || ok
}

func addBoundedSet(dst map[string]struct{}, items []string, limit int, splitCSV, normalizeWS bool) (map[string]struct{}, bool) {
	for _, raw := range items {
		parts := []string{raw}
		if splitCSV {
			parts = strings.Split(raw, ",")
		}
		for _, part := range parts {
			key := strings.TrimSpace(part)
			if key == "" {
				continue
			}
			if normalizeWS && key != "*" {
				if key = activeconv.NormalizeWorkspaceKey(strings.TrimPrefix(key, "workspace:")); key == "" {
					continue
				}
			}
			if dst == nil {
				dst = make(map[string]struct{})
			}
			if _, exists := dst[key]; !exists {
				if len(dst) >= limit {
					return nil, true
				}
				dst[key] = struct{}{}
			}
		}
	}
	return dst, false
}

func snapshotKnownSwarms(ids []string) (map[string]struct{}, bool) {
	m, overflow := addBoundedSet(nil, ids, maxSSEKnownSwarms, false, false)
	return m, !overflow
}

func parseSSEFilter(q url.Values) sseFilter {
	var f sseFilter
	var overflow bool
	for _, spec := range []struct {
		dst         *map[string]struct{}
		key         string
		normalizeWS bool
	}{
		{&f.swarmIDs, "swarm_id", false}, {&f.swarmIDs, "swarm", false},
		{&f.wsKeys, "ws", true}, {&f.wsKeys, "ws_key", true},
		{&f.runIDs, "run_id", false},
	} {
		if *spec.dst, overflow = addBoundedSet(*spec.dst, q[spec.key], maxSSEFilterIDs, true, spec.normalizeWS); overflow {
			return sseFilter{}
		}
	}
	f.includeNew = queryBool(q, "include_new")
	return f
}

func (s *sseSub) matches(ev sseEvent) bool {
	if !s.filtered {
		return true
	}
	if ev.Event == "prefs" {
		return true
	}
	if ev.Event == "run" {
		return matchSet(s.filter.runIDs, ev.Target)
	}
	if ev.Event == "blackboard" {
		return matchSet(s.filter.swarmIDs, ev.Target)
	}
	if ev.Event != "swarm" {
		return false
	}
	if ev.Target == "_workspace" || strings.HasPrefix(ev.Target, "workspace:") {
		if len(s.filter.wsKeys) > 0 {
			if ev.Target == "_workspace" || matchSet(s.filter.wsKeys, "*") {
				return true
			}
			if bare := activeconv.NormalizeWorkspaceKey(strings.TrimPrefix(ev.Target, "workspace:")); bare != "" && matchSet(s.filter.wsKeys, bare) {
				return true
			}
		}
		return matchSet(s.filter.swarmIDs, ev.Target)
	}
	if matchSet(s.filter.swarmIDs, ev.Target) {
		return true
	}
	if s.filter.includeNew && ev.Target != "" {
		if _, seen := s.knownSwarms[ev.Target]; seen {
			return false
		}
		if len(s.knownSwarms) >= maxSSEKnownSwarms {
			s.filter.includeNew = false
			return false
		}
		if s.knownSwarms == nil {
			s.knownSwarms = make(map[string]struct{}, 16)
		}
		s.knownSwarms[ev.Target] = struct{}{}
		return true
	}
	_, ok := s.filter.wsKeys[ev.Target]
	return ok
}

func formatSSEFrame(event, data string) string { return "event: " + event + "\ndata: " + data + "\n\n" }
func (s *sseSub) closeEvict()                  { s.evictOnce.Do(func() { close(s.evict) }) }

func newEventHub() *eventHub {
	return &eventHub{
		subs: make(map[*sseSub]struct{}), maxSubs: maxSSESubscribers,
		coalesce: defaultSSECoalesce, ping: defaultSSEPing, ttl: defaultSSETTL, writeTimeout: defaultSSEWriteTimeout,
	}
}

func (h *eventHub) config() sseConfig {
	h.mu.Lock()
	cfg := sseConfig{h.coalesce, cmp.Or(h.ping, defaultSSEPing), cmp.Or(h.ttl, defaultSSETTL), cmp.Or(h.writeTimeout, defaultSSEWriteTimeout)}
	h.mu.Unlock()
	return cfg
}

func (h *eventHub) ActiveCount() int {
	if h == nil {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs)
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

func (h *eventHub) subscribe() (*sseSub, bool) { return h.subscribeWithFilter(sseFilter{}) }

func (h *eventHub) subscribeWithFilter(f sseFilter) (*sseSub, bool) {
	if h == nil {
		return nil, false
	}
	filtered := f.active()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, false
	}
	for limit := cmp.Or(h.maxSubs, maxSSESubscribers); len(h.subs) >= limit; {
		var oldest *sseSub
		for cand := range h.subs {
			if oldest == nil || cand.id < oldest.id {
				oldest = cand
			}
		}
		if oldest == nil {
			break
		}
		delete(h.subs, oldest)
		oldest.closeEvict()
	}
	h.nextID++
	known := f.knownSwarms
	f.knownSwarms = nil
	sub := &sseSub{
		id: h.nextID, createdAt: time.Now(),
		signal: make(chan struct{}, 1), urgent: make(chan struct{}, 1), evict: make(chan struct{}),
		pending: make(map[string]sseEvent), filtered: filtered, filter: f, knownSwarms: known,
	}
	h.subs[sub] = struct{}{}
	return sub, true
}

func (h *eventHub) unsubscribe(sub *sseSub) {
	if h != nil && sub != nil {
		h.mu.Lock()
		delete(h.subs, sub)
		h.mu.Unlock()
	}
}

func (h *eventHub) publish(key string, ev sseEvent) {
	if h == nil {
		return
	}
	if ev.Frame == "" {
		ev.Frame = formatSSEFrame(ev.Event, ev.Data)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	for sub := range h.subs {
		if !sub.matches(ev) {
			continue
		}
		subEv := ev
		subEv.Immediate = ev.Immediate || sub.pending[key].Immediate
		sub.pending[key] = subEv
		ch := sub.signal
		if subEv.Immediate {
			ch = sub.urgent
		}
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (h *eventHub) drain(sub *sseSub) []sseEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(sub.pending) == 0 {
		return nil
	}
	out := make([]sseEvent, 0, len(sub.pending))
	for _, k := range slices.Sorted(maps.Keys(sub.pending)) {
		out = append(out, sub.pending[k])
		delete(sub.pending, k)
	}
	return out
}

func (h *eventHub) publishJSON(key, event string, payload any, target string, boardSeq uint64, immediate bool) {
	if h == nil {
		return
	}
	b, _ := json.Marshal(payload)
	data := string(b)
	h.publish(key, sseEvent{Event: event, Data: data, Frame: formatSSEFrame(event, data), Target: target, BoardSeq: boardSeq, Immediate: immediate})
}

// PublishSwarm enqueues a coalesced invalidation event for a swarm update.
func (h *eventHub) PublishSwarm(swarmID string, boardSeq uint64) {
	if swarmID != "" {
		h.publishJSON("swarm:"+swarmID, "swarm", map[string]any{"swarm_id": swarmID, "board_seq": boardSeq}, swarmID, boardSeq, false)
	}
}

// PublishRun enqueues a coalesced invalidation event for a DAG run update.
func (h *eventHub) PublishRun(runID, status string) {
	if runID != "" {
		h.publishJSON("run:"+runID, "run", map[string]any{"run_id": runID, "status": status}, runID, 0,
			status == "completed" || status == "failed" || status == "cancelled")
	}
}

// PublishPrefs broadcasts an immediate UI preferences update to all SSE subscribers,
// bypassing per-swarm, workspace, and run stream filters.
func (h *eventHub) PublishPrefs(prefs any) {
	if h == nil || prefs == nil {
		return
	}
	h.publishJSON("prefs", "prefs", prefs, "", 0, true)
}

// PublishBlackboard emits an immediate typed blackboard update event matched by swarm_id filter.
func (h *eventHub) PublishBlackboard(swarmID string, count int, entry any) {
	swarmID = strings.TrimSpace(swarmID)
	if h == nil || swarmID == "" {
		return
	}
	seq := h.nextBBSeq.Add(1)
	payload := map[string]any{
		"swarm_id":         swarmID,
		"blackboard_count": count,
	}
	if entry != nil {
		payload["entry"] = entry
	}
	h.publishJSON(fmt.Sprintf("blackboard:%s:%020d", swarmID, seq), "blackboard", payload, swarmID, 0, true)
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	if s.events == nil {
		writeErr(w, http.StatusServiceUnavailable, "event stream unavailable")
		return
	}
	filter := parseSSEFilter(r.URL.Query())
	if filter.includeNew && filter.active() && s.cfg.Swarms != nil {
		summaries := s.cfg.Swarms.ListSwarmSummaries()
		ids := make([]string, 0, len(summaries))
		for _, sum := range summaries {
			ids = append(ids, sum.SwarmID)
		}
		if known, ok := snapshotKnownSwarms(ids); ok {
			filter.knownSwarms = known
		} else {
			filter.includeNew = false
		}
	}
	sub, ok := s.events.subscribeWithFilter(filter)
	if !ok {
		writeErr(w, http.StatusServiceUnavailable, "event stream unavailable")
		return
	}
	defer s.events.unsubscribe(sub)

	for _, kv := range [][2]string{
		{"Content-Type", "text/event-stream; charset=utf-8"}, {"Cache-Control", "no-cache, no-store"},
		{"Connection", "keep-alive"}, {"X-Accel-Buffering", "no"},
	} {
		w.Header().Set(kv[0], kv[1])
	}
	rc, cfg := http.NewResponseController(w), s.events.config()
	writeSSE := func(payload string) bool {
		_ = rc.SetWriteDeadline(time.Now().Add(cfg.writeTimeout))
		_, err := fmt.Fprint(w, payload)
		if err != nil || rc.Flush() != nil {
			return false
		}
		_ = rc.SetWriteDeadline(time.Time{})
		return true
	}
	if !writeSSE(": connected\n\n") {
		return
	}

	pingTicker, ttlTimer := time.NewTicker(cfg.ping), time.NewTimer(cfg.ttl)
	defer pingTicker.Stop()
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
			flushTimer, flushCh = nil, nil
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
			sb.WriteString(cmp.Or(ev.Frame, formatSSEFrame(ev.Event, ev.Data)))
		}
		return writeSSE(sb.String())
	}

	for ctx := r.Context(); ; {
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
			} else if flushTimer == nil {
				flushTimer = time.NewTimer(cfg.coalesce)
				flushCh = flushTimer.C
			}
		case <-flushCh:
			flushTimer, flushCh = nil, nil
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
