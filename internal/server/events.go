package server

import (
	"cmp"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

const (
	maxSSESubscribers         = 64
	maxSSEFilterIDs           = 64
	maxSSEKnownSwarms         = 512
	maxSSEPendingPerSub       = 512
	resetSSEPendingThreshold  = 32
	maxRetainedSSEBufBytes    = 64 << 10 // 64 KiB
	maxSSEBlackboardBodyBytes = 512
	defaultSSECoalesce        = 150 * time.Millisecond
	defaultSSEPing            = 20 * time.Second
	defaultSSETTL             = 5 * time.Minute
	defaultSSEWriteTimeout    = 5 * time.Second
)

type (
	ssePendingKey struct {
		event, target, action string
		seq                   uint64
	}
	sseEvent struct {
		Event, Data, Frame, Target, Action string
		BoardSeq                           uint64
		Immediate                          bool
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
		pending               map[ssePendingKey]sseEvent
		bbSeqPending          int
		bbSummaryPending      int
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
		subCount                          atomic.Int64
		closedFlag                        atomic.Bool
		closedCh                          chan struct{}
		closeOnce                         sync.Once
		maxSubs                           int
		coalesce, ping, ttl, writeTimeout time.Duration
		closed                            bool
		knownState                        atomic.Uint32 // 0=unloaded, 1=loading, 2=loaded
		knownSwarmsLoaded                 bool
		knownSwarmsOverflow               bool
		knownSwarms                       map[string]struct{}
		knownSwarmsGen                    uint64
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
	if ev.Target == "_history" {
		return true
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

const hexDigits = "0123456789abcdef"

func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' && b != '<' && b != '>' && b != '&' {
				i++
				continue
			}
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			switch b {
			case '"', '\\':
				dst = append(dst, '\\', b)
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0x0f])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, `\ufffd`...)
			i += size
			start = i
			continue
		}
		if r == '\u2028' || r == '\u2029' {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, `\u202`...)
			dst = append(dst, hexDigits[r&0x0f])
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	return append(dst, '"')
}

func appendSSEFrame(dst []byte, ev sseEvent) []byte {
	if ev.Frame != "" {
		return append(dst, ev.Frame...)
	}
	switch ev.Event {
	case "swarm":
		dst = append(dst, "event: swarm\ndata: {\"swarm_id\":"...)
		dst = appendJSONString(dst, ev.Target)
		dst = append(dst, ",\"board_seq\":"...)
		dst = strconv.AppendUint(dst, ev.BoardSeq, 10)
		if ev.Action != "" {
			dst = append(dst, ",\"action\":"...)
			dst = appendJSONString(dst, ev.Action)
		}
		return append(dst, "}\n\n"...)
	case "run":
		dst = append(dst, "event: run\ndata: {\"run_id\":"...)
		dst = appendJSONString(dst, ev.Target)
		dst = append(dst, ",\"status\":"...)
		dst = appendJSONString(dst, ev.Data)
		return append(dst, "}\n\n"...)
	default:
		dst = append(dst, "event: "...)
		dst = append(dst, ev.Event...)
		dst = append(dst, "\ndata: "...)
		dst = append(dst, ev.Data...)
		return append(dst, "\n\n"...)
	}
}

func newEventHub() *eventHub {
	return &eventHub{
		subs: make(map[*sseSub]struct{}), maxSubs: maxSSESubscribers, closedCh: make(chan struct{}),
		coalesce: defaultSSECoalesce, ping: defaultSSEPing, ttl: defaultSSETTL, writeTimeout: defaultSSEWriteTimeout,
	}
}

func (h *eventHub) doneCh() <-chan struct{} {
	if h == nil {
		return nil
	}
	return h.closedCh
}

func (h *eventHub) isClosed() bool {
	return h != nil && h.closedFlag.Load()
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
	return int(h.subCount.Load())
}

func (h *eventHub) Close() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.closed = true
	h.closedFlag.Store(true)
	if h.closedCh != nil {
		h.closeOnce.Do(func() { close(h.closedCh) })
	}
	for sub := range h.subs {
		delete(h.subs, sub)
		sub.closeEvict()
	}
	h.subCount.Store(0)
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
		pending: make(map[ssePendingKey]sseEvent), filtered: filtered, filter: f, knownSwarms: known,
	}
	h.subs[sub] = struct{}{}
	h.subCount.Store(int64(len(h.subs)))
	return sub, true
}

func (h *eventHub) unsubscribe(sub *sseSub) {
	if h != nil && sub != nil {
		h.mu.Lock()
		delete(h.subs, sub)
		h.subCount.Store(int64(len(h.subs)))
		h.mu.Unlock()
	}
}

func (h *eventHub) publish(key ssePendingKey, ev sseEvent) {
	if h == nil || h.subCount.Load() == 0 || h.closedFlag.Load() {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || len(h.subs) == 0 {
		return
	}
	for sub := range h.subs {
		if !sub.matches(ev) {
			continue
		}
		subKey := key
		prev, exists := sub.pending[subKey]
		if subKey.event == "blackboard" && subKey.seq != 0 && !exists {
			if sub.bbSeqPending >= maxSSEPendingPerSub {
				// Coalesce overflowed blackboard seq keys onto a per-swarm summary key (seq=0),
				// bounded separately by maxSSEKnownSwarms. Never drop swarm/run/prefs keys.
				subKey = ssePendingKey{event: "blackboard", target: ev.Target}
				prev, exists = sub.pending[subKey]
				if !exists {
					if sub.bbSummaryPending >= maxSSEKnownSwarms {
						select {
						case sub.urgent <- struct{}{}:
						default:
						}
						continue
					}
					sub.bbSummaryPending++
				}
			} else {
				sub.bbSeqPending++
			}
		}
		subEv := ev
		subEv.Immediate = ev.Immediate || prev.Immediate
		sub.pending[subKey] = subEv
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

func comparePendingSeq(event string, a, b uint64) int {
	if a == b {
		return 0
	}
	if event == "blackboard" {
		// Summary keys (seq==0) hold coalesced overflow updates newer than seq>0 keys.
		if a == 0 {
			return 1
		}
		if b == 0 {
			return -1
		}
	}
	return cmp.Compare(a, b)
}

func (h *eventHub) drainInto(sub *sseSub, dst []sseEvent) []sseEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	if cap(dst) > 0 {
		clear(dst[:cap(dst)])
	}
	n := len(sub.pending)
	if n == 0 {
		return dst[:0]
	}
	if cap(dst) < n {
		dst = make([]sseEvent, 0, n)
	} else {
		dst = dst[:0]
	}
	if n == 1 {
		for _, ev := range sub.pending {
			dst = append(dst, ev)
		}
	} else {
		keys := make([]ssePendingKey, 0, n)
		for k := range sub.pending {
			keys = append(keys, k)
		}
		slices.SortFunc(keys, func(a, b ssePendingKey) int {
			return cmp.Or(
				cmp.Compare(a.event, b.event),
				cmp.Compare(a.target, b.target),
				cmp.Compare(a.action, b.action),
				comparePendingSeq(a.event, a.seq, b.seq),
			)
		})
		for _, k := range keys {
			dst = append(dst, sub.pending[k])
		}
	}
	if n > resetSSEPendingThreshold {
		sub.pending = make(map[ssePendingKey]sseEvent)
	} else {
		clear(sub.pending)
	}
	sub.bbSeqPending = 0
	sub.bbSummaryPending = 0
	return dst
}

func (h *eventHub) drain(sub *sseSub) []sseEvent {
	return h.drainInto(sub, nil)
}

func (h *eventHub) publishJSON(key ssePendingKey, event string, payload any, target string, boardSeq uint64, immediate bool) {
	if h == nil || h.subCount.Load() == 0 || h.closedFlag.Load() {
		return
	}
	b, _ := json.Marshal(payload)
	frame := make([]byte, 0, len("event: \ndata: \n\n")+len(event)+len(b))
	frame = append(frame, "event: "...)
	frame = append(frame, event...)
	frame = append(frame, "\ndata: "...)
	frame = append(frame, b...)
	frame = append(frame, "\n\n"...)
	h.publish(key, sseEvent{Event: event, Frame: string(frame), Target: target, BoardSeq: boardSeq, Immediate: immediate})
}

func isMetaSSETarget(swarmID string) bool {
	return swarmID == "_workspace" || swarmID == "_history" || strings.HasPrefix(swarmID, "workspace:")
}

// PublishSwarm enqueues a coalesced invalidation event for a swarm update.
// New swarms (boardSeq <= 2, excluding meta targets) bypass SSE coalescing immediately.
func (h *eventHub) PublishSwarm(swarmID string, boardSeq uint64) {
	if h == nil || swarmID == "" || h.closedFlag.Load() {
		return
	}
	if h.knownState.Load() != 0 {
		h.noteKnownSwarm(swarmID)
	}
	if h.subCount.Load() == 0 {
		return
	}
	h.publish(ssePendingKey{event: "swarm", target: swarmID}, sseEvent{
		Event: "swarm", Target: swarmID, BoardSeq: boardSeq,
		Immediate: boardSeq <= 2 && !isMetaSSETarget(swarmID),
	})
}

// PublishSwarmImmediate enqueues an uncoalesced invalidation event for a swarm update.
func (h *eventHub) PublishSwarmImmediate(swarmID string, boardSeq uint64) {
	if h == nil || swarmID == "" || h.closedFlag.Load() {
		return
	}
	if h.knownState.Load() != 0 {
		h.noteKnownSwarm(swarmID)
	}
	if h.subCount.Load() == 0 {
		return
	}
	h.publish(ssePendingKey{event: "swarm", target: swarmID}, sseEvent{
		Event: "swarm", Target: swarmID, BoardSeq: boardSeq,
		Immediate: !isMetaSSETarget(swarmID),
	})
}

func (h *eventHub) noteKnownSwarm(swarmID string) {
	if h == nil || swarmID == "" || swarmID == "_workspace" || swarmID == "_history" || strings.HasPrefix(swarmID, "workspace:") {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.knownSwarmsLoaded {
		h.knownSwarmsGen++
		return
	}
	if h.knownSwarmsOverflow {
		return
	}
	if _, exists := h.knownSwarms[swarmID]; exists {
		return
	}
	if h.knownSwarms == nil {
		h.knownSwarms = make(map[string]struct{})
	}
	if len(h.knownSwarms) >= maxSSEKnownSwarms {
		h.knownSwarmsOverflow = true
		h.knownSwarms = nil
		return
	}
	h.knownSwarms[swarmID] = struct{}{}
}

func (h *eventHub) invalidateKnownSwarms() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.knownSwarmsGen++
	h.knownSwarmsLoaded = false
	h.knownSwarmsOverflow = false
	h.knownSwarms = nil
	h.knownState.Store(0)
	h.mu.Unlock()
}

func (h *eventHub) cachedKnownSwarms(load func() []string) (map[string]struct{}, bool) {
	if h == nil {
		return snapshotKnownSwarms(load())
	}
	h.mu.Lock()
	if h.knownSwarmsLoaded {
		overflow := h.knownSwarmsOverflow
		var out map[string]struct{}
		if !overflow {
			out = maps.Clone(h.knownSwarms)
		}
		h.mu.Unlock()
		return out, !overflow
	}
	h.knownState.Store(1)
	gen := h.knownSwarmsGen
	h.mu.Unlock()

	known, ok := snapshotKnownSwarms(load())

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.knownSwarmsLoaded {
		if h.knownSwarmsOverflow {
			return nil, false
		}
		return maps.Clone(h.knownSwarms), true
	}
	if h.knownSwarmsGen == gen {
		h.knownSwarmsLoaded = true
		h.knownSwarmsOverflow = !ok
		if ok {
			h.knownSwarms = maps.Clone(known)
		} else {
			h.knownSwarms = nil
		}
		h.knownState.Store(2)
	} else {
		h.knownState.Store(0)
	}
	return known, ok
}

// PublishRun enqueues a coalesced invalidation event for a DAG run update.
func (h *eventHub) PublishRun(runID, status string) {
	if h == nil || runID == "" || h.subCount.Load() == 0 || h.closedFlag.Load() {
		return
	}
	h.publish(ssePendingKey{event: "run", target: runID}, sseEvent{
		Event: "run", Data: status, Target: runID,
		Immediate: status == "completed" || status == "failed" || status == "cancelled",
	})
}

// PublishPrefs broadcasts an immediate UI preferences update to all SSE subscribers,
// bypassing per-swarm, workspace, and run stream filters.
func (h *eventHub) PublishPrefs(prefs any) {
	if h == nil || prefs == nil || h.subCount.Load() == 0 || h.closedFlag.Load() {
		return
	}
	h.publishJSON(ssePendingKey{event: "prefs"}, "prefs", prefs, "", 0, true)
}

type sseBlackboardEntry struct {
	swarm.BlackboardEntry
	Truncated bool `json:"truncated,omitempty"`
}

func truncateUTF8Bytes(s string, maxBytes int) (string, bool) {
	if maxBytes <= 0 {
		return "", s != ""
	}
	if len(s) <= maxBytes {
		return s, false
	}
	cut := 0
	for i := range s {
		if i > maxBytes {
			break
		}
		cut = i
	}
	return s[:cut], true
}

func slimBlackboardSSEEntry(entry any) (any, bool) {
	switch v := entry.(type) {
	case *swarm.BlackboardEntry:
		if v == nil {
			return nil, false
		}
		body, trunc := truncateUTF8Bytes(v.Body, maxSSEBlackboardBodyBytes)
		if !trunc {
			return v, false
		}
		cp := *v
		cp.Body = body
		return sseBlackboardEntry{BlackboardEntry: cp, Truncated: true}, true
	case swarm.BlackboardEntry:
		body, trunc := truncateUTF8Bytes(v.Body, maxSSEBlackboardBodyBytes)
		if !trunc {
			return v, false
		}
		v.Body = body
		return sseBlackboardEntry{BlackboardEntry: v, Truncated: true}, true
	case map[string]any:
		rawBody, ok := v["body"].(string)
		if !ok {
			return v, false
		}
		body, trunc := truncateUTF8Bytes(rawBody, maxSSEBlackboardBodyBytes)
		if !trunc {
			return v, false
		}
		cp := maps.Clone(v)
		cp["body"] = body
		cp["truncated"] = true
		return cp, true
	default:
		return entry, false
	}
}

func releaseSSEBuffers(drainBuf []sseEvent, frameBuf []byte) ([]sseEvent, []byte) {
	if cap(drainBuf)*int(unsafe.Sizeof(sseEvent{})) > maxRetainedSSEBufBytes {
		drainBuf = nil
	} else if cap(drainBuf) > 0 {
		clear(drainBuf[:cap(drainBuf)])
		drainBuf = drainBuf[:0]
	}
	if cap(frameBuf) > maxRetainedSSEBufBytes {
		frameBuf = nil
	} else {
		frameBuf = frameBuf[:0]
	}
	return drainBuf, frameBuf
}

func (h *eventHub) hasBlackboardSubscriber(swarmID string) bool {
	if h == nil || h.subCount.Load() == 0 || h.closedFlag.Load() {
		return false
	}
	probe := sseEvent{Event: "blackboard", Target: swarmID}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || len(h.subs) == 0 {
		return false
	}
	for sub := range h.subs {
		if sub.matches(probe) {
			return true
		}
	}
	return false
}

// PublishBlackboard emits an immediate typed blackboard update event matched by
// swarm_id filter, skipping JSON marshaling when no subscriber matches.
func (h *eventHub) PublishBlackboard(swarmID string, count int, entry any) {
	if h == nil || h.subCount.Load() == 0 || h.closedFlag.Load() {
		return
	}
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" || !h.hasBlackboardSubscriber(swarmID) {
		return
	}
	seq := h.nextBBSeq.Add(1)
	slimEntry, truncated := slimBlackboardSSEEntry(entry)
	payload := struct {
		SwarmID         string `json:"swarm_id"`
		BlackboardCount int    `json:"blackboard_count"`
		Entry           any    `json:"entry,omitempty"`
		Truncated       bool   `json:"truncated,omitempty"`
	}{
		SwarmID:         swarmID,
		BlackboardCount: count,
		Entry:           slimEntry,
		Truncated:       truncated,
	}
	h.publishJSON(ssePendingKey{event: "blackboard", target: swarmID, seq: seq}, "blackboard", payload, swarmID, 0, true)
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	if s.events == nil {
		writeErr(w, http.StatusServiceUnavailable, "event stream unavailable")
		return
	}
	filter := parseSSEFilter(r.URL.Query())
	if filter.includeNew && filter.active() && s.cfg.Swarms != nil {
		known, ok := s.events.cachedKnownSwarms(func() []string {
			summaries := s.cfg.Swarms.ListSwarmSummaries()
			ids := make([]string, 0, len(summaries))
			for _, sum := range summaries {
				ids = append(ids, sum.SwarmID)
			}
			return ids
		})
		if ok {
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
	writeSSEString := func(payload string) bool {
		_ = rc.SetWriteDeadline(time.Now().Add(cfg.writeTimeout))
		_, err := io.WriteString(w, payload)
		if err != nil || rc.Flush() != nil {
			return false
		}
		_ = rc.SetWriteDeadline(time.Time{})
		return true
	}
	writeSSEBytes := func(payload []byte) bool {
		_ = rc.SetWriteDeadline(time.Now().Add(cfg.writeTimeout))
		_, err := w.Write(payload)
		if err != nil || rc.Flush() != nil {
			return false
		}
		_ = rc.SetWriteDeadline(time.Time{})
		return true
	}
	if !writeSSEString(": connected\n\n") {
		return
	}

	pingTicker, ttlTimer := time.NewTicker(cfg.ping), time.NewTimer(cfg.ttl)
	defer pingTicker.Stop()
	defer ttlTimer.Stop()

	var (
		flushTimer   *time.Timer
		flushCh      <-chan time.Time
		flushPending bool
		drainBuf     []sseEvent
		frameBuf     []byte
	)
	stopTimer := func() {
		if flushTimer != nil && flushPending {
			if !flushTimer.Stop() {
				select {
				case <-flushTimer.C:
				default:
				}
			}
			flushPending = false
			flushCh = nil
		}
	}
	defer func() {
		if flushTimer != nil {
			flushTimer.Stop()
		}
	}()

	writePending := func() bool {
		drainBuf = s.events.drainInto(sub, drainBuf)
		if len(drainBuf) == 0 {
			drainBuf, frameBuf = releaseSSEBuffers(drainBuf, frameBuf)
			return true
		}
		frameBuf = frameBuf[:0]
		for i := range drainBuf {
			frameBuf = appendSSEFrame(frameBuf, drainBuf[i])
		}
		ok := writeSSEBytes(frameBuf)
		drainBuf, frameBuf = releaseSSEBuffers(drainBuf, frameBuf)
		return ok
	}

	for ctx := r.Context(); ; {
		select {
		case <-ctx.Done():
			return
		case <-sub.evict:
			_ = writeSSEString("event: evicted\ndata: {\"reason\":\"capacity\"}\n\n")
			return
		case <-ttlTimer.C:
			_ = writeSSEString("event: recycle\ndata: {\"reason\":\"ttl\"}\n\n")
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
			} else if !flushPending {
				if flushTimer == nil {
					flushTimer = time.NewTimer(cfg.coalesce)
				} else {
					flushTimer.Reset(cfg.coalesce)
				}
				flushCh = flushTimer.C
				flushPending = true
			}
		case <-flushCh:
			flushPending = false
			flushCh = nil
			if !writePending() {
				return
			}
		case <-pingTicker.C:
			if !writeSSEString(": ping\n\n") {
				return
			}
		}
	}
}
