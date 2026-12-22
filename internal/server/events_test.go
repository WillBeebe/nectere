package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func newSSEServer(t *testing.T, tok string, ping, ttl, writeTimeout time.Duration) (*serverTestHarness, string, *http.Client) {
	t.Helper()
	h := newServerTestHarness(t, false, func(c *Config) { c.Token = tok })
	h.Srv.events.mu.Lock()
	h.Srv.events.coalesce, h.Srv.events.ping, h.Srv.events.ttl = 10*time.Millisecond, ping, ttl
	if writeTimeout > 0 {
		h.Srv.events.writeTimeout = writeTimeout
	}
	h.Srv.events.mu.Unlock()
	ts := mustLiveServer(t, h.Handler)
	return h, ts.URL, ts.Client()
}

func TestServer_SSEOldestSubscriberEviction(t *testing.T) {
	if maxSSESubscribers != 64 {
		t.Fatalf("maxSSESubscribers = %d, want 64", maxSSESubscribers)
	}
	const token = "evict-tok"
	h, baseURL, client := newSSEServer(t, token, 5*time.Second, 5*time.Minute, 0)
	if h.Srv.events.maxSubs != 64 {
		t.Fatalf("eventHub.maxSubs = %d, want 64", h.Srv.events.maxSubs)
	}

	subs := make([]*sseTestClient, 0, maxSSESubscribers+1)
	t.Cleanup(func() {
		for _, c := range subs {
			c.close()
		}
	})
	for range maxSSESubscribers {
		subs = append(subs, openSSEStream(t, client, baseURL, token, 10*time.Second))
	}
	if got := h.Srv.events.ActiveCount(); got != maxSSESubscribers {
		t.Fatalf("ActiveCount after %d streams = %d, want %d", maxSSESubscribers, got, maxSSESubscribers)
	}

	var health map[string]any
	if code := h.liveJSON(t, baseURL, http.MethodGet, "/api/health", nil, &health); code != http.StatusOK {
		t.Fatalf("GET /api/health status=%d", code)
	}
	if got, ok := health["active_sse_subscribers"].(float64); !ok || int(got) != maxSSESubscribers {
		t.Fatalf("expected active_sse_subscribers=%d in /api/health, got %#v", maxSSESubscribers, health["active_sse_subscribers"])
	}

	subExtra := openSSEStream(t, client, baseURL, token, 10*time.Second)
	subs = append(subs, subExtra)

	ev, data, err := readSSEEvent(t, subs[0].br)
	if err != nil || ev != "evicted" || data != `{"reason":"capacity"}` {
		t.Fatalf("sub #1 evicted read got ev=%q data=%q err=%v", ev, data, err)
	}
	if rest, err := io.ReadAll(subs[0].br); err != nil || len(rest) != 0 {
		t.Fatalf("sub #1 expected EOF after evicted frame, got %q err=%v", rest, err)
	}
	if got := h.Srv.events.ActiveCount(); got > maxSSESubscribers {
		t.Fatalf("ActiveCount exceeded cap: %d > %d", got, maxSSESubscribers)
	}
	waitActiveCount(t, h.Srv.events, maxSSESubscribers, time.Second)

	h.Srv.events.PublishSwarm("sw-evict", 42)
	if ev, data, err = readSSEEvent(t, subExtra.br); err != nil || ev != "swarm" ||
		!strings.Contains(data, `"swarm_id":"sw-evict"`) || !strings.Contains(data, `"board_seq":42`) {
		t.Fatalf("newest sub unexpected event=%q data=%q err=%v", ev, data, err)
	}
}

func TestServer_SSETTLExpiry(t *testing.T) {
	const token = "ttl-tok"
	h, baseURL, client := newSSEServer(t, token, 5*time.Second, 60*time.Millisecond, 500*time.Millisecond)
	sub := openSSEStream(t, client, baseURL, token, 3*time.Second)
	defer sub.close()

	ev, data, err := readSSEEvent(t, sub.br)
	if err != nil || ev != "recycle" || data != `{"reason":"ttl"}` {
		t.Fatalf("got event=%q data=%q err=%v, want recycle / ttl", ev, data, err)
	}
	if rest, err := io.ReadAll(sub.br); err != nil || len(rest) != 0 {
		t.Fatalf("expected clean EOF after recycle, got %q err=%v", rest, err)
	}
	waitActiveCount(t, h.Srv.events, 0, time.Second)
}

func TestServer_SSECloseTerminatesSubscribers(t *testing.T) {
	const token = "close-tok"
	h, baseURL, client := newSSEServer(t, token, 5*time.Second, 5*time.Minute, 0)
	sub := openSSEStream(t, client, baseURL, token, 3*time.Second)
	defer sub.close()

	if got := h.Srv.events.ActiveCount(); got != 1 {
		t.Fatalf("ActiveCount = %d, want 1", got)
	}
	done := make(chan error, 1)
	go func() { _, err := io.ReadAll(sub.br); done <- err }()

	start := time.Now()
	h.Srv.Close()
	select {
	case err := <-done:
		if err != nil || time.Since(start) > time.Second {
			t.Fatalf("stream Close err=%v elapsed=%v", err, time.Since(start))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for active SSE stream to terminate after srv.Close()")
	}
	if got := h.Srv.events.ActiveCount(); got != 0 {
		t.Fatalf("ActiveCount after Close = %d, want 0", got)
	}
	if code, _, _ := h.doLive(t, baseURL, http.MethodGet, "/api/events", nil); code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 after srv.Close(), got %d", code)
	}
}

func TestServer_SSEWriteDeadlineClearedBetweenPings(t *testing.T) {
	const token = "deadline-tok"
	h, baseURL, client := newSSEServer(t, token, 90*time.Millisecond, 5*time.Second, 40*time.Millisecond)
	sub := openSSEStream(t, client, baseURL, token, 3*time.Second)
	defer sub.close()

	for pingsSeen := 0; pingsSeen < 2; {
		line, err := sub.br.ReadString('\n')
		if err != nil {
			t.Fatalf("expected ping #%d without false write timeout, got err=%v", pingsSeen+1, err)
		}
		if strings.TrimSpace(line) == ": ping" {
			pingsSeen++
		}
	}
	h.Srv.events.PublishSwarm("sw-deadline", 9)
	if ev, data, err := readSSEEvent(t, sub.br); err != nil || ev != "swarm" || !strings.Contains(data, `"board_seq":9`) {
		t.Fatalf("unexpected event after pings: event=%q data=%q err=%v", ev, data, err)
	}
}

func TestEventHub_DrainIntoClearsTrailingSlots(t *testing.T) {
	hub := newEventHub()
	defer hub.Close()
	sub, ok := hub.subscribe()
	if !ok {
		t.Fatal("subscribe failed")
	}
	defer hub.unsubscribe(sub)

	for i := 1; i <= 5; i++ {
		hub.PublishSwarm("sw-clear-"+string(rune('a'+i)), uint64(i))
	}
	buf := hub.drainInto(sub, nil)
	if len(buf) != 5 || cap(buf) < 5 {
		t.Fatalf("first drain got len=%d cap=%d", len(buf), cap(buf))
	}

	// Publish a single event and reuse buf (both full slice and [:0] slice).
	hub.PublishSwarm("sw-only", 99)
	buf = hub.drainInto(sub, buf[:0])
	if len(buf) != 1 {
		t.Fatalf("second drain got len=%d, want 1", len(buf))
	}
	full := buf[:cap(buf)]
	for i := 1; i < len(full); i++ {
		if full[i] != (sseEvent{}) {
			t.Fatalf("trailing slot %d was not cleared: %+v", i, full[i])
		}
	}

	// Empty drain must also clear slot 0.
	buf = hub.drainInto(sub, buf)
	if len(buf) != 0 {
		t.Fatalf("empty drain got len=%d, want 0", len(buf))
	}
	full = buf[:cap(buf)]
	for i := range full {
		if full[i] != (sseEvent{}) {
			t.Fatalf("slot %d not cleared after empty drain: %+v", i, full[i])
		}
	}
}

func TestEventHub_ReleaseSSEBuffersShrinksOversized(t *testing.T) {
	smallDrain := make([]sseEvent, 2, 8)
	smallDrain[0] = sseEvent{Event: "swarm", Frame: "keep-cleared"}
	smallFrame := make([]byte, 128, 1024)

	d1, f1 := releaseSSEBuffers(smallDrain, smallFrame)
	if len(d1) != 0 || cap(d1) != 8 {
		t.Fatalf("small drainBuf should retain cap=8, got len=%d cap=%d", len(d1), cap(d1))
	}
	if d1[:cap(d1)][0] != (sseEvent{}) {
		t.Fatalf("small drainBuf slot 0 not cleared: %+v", d1[:cap(d1)][0])
	}
	if len(f1) != 0 || cap(f1) != 1024 {
		t.Fatalf("small frameBuf should retain cap=1024, got len=%d cap=%d", len(f1), cap(f1))
	}

	overCap := (maxRetainedSSEBufBytes / int(unsafe.Sizeof(sseEvent{}))) + 16
	bigDrain := make([]sseEvent, 1, overCap)
	bigDrain[0] = sseEvent{Event: "swarm", Frame: "huge"}
	bigFrame := make([]byte, 16, maxRetainedSSEBufBytes+1024)

	d2, f2 := releaseSSEBuffers(bigDrain, bigFrame)
	if d2 != nil || cap(d2) != 0 {
		t.Fatalf("oversized drainBuf should shrink to nil, got len=%d cap=%d", len(d2), cap(d2))
	}
	if f2 != nil || cap(f2) != 0 {
		t.Fatalf("oversized frameBuf should shrink to nil, got len=%d cap=%d", len(f2), cap(f2))
	}
}

func TestEventHub_PublishBlackboardCapsBodyTo512Bytes(t *testing.T) {
	hub := newEventHub()
	defer hub.Close()
	sub, ok := hub.subscribe()
	if !ok {
		t.Fatal("subscribe failed")
	}
	defer hub.unsubscribe(sub)

	parsePayload := func(frame string) map[string]any {
		t.Helper()
		_, rest, ok := strings.Cut(frame, "data: ")
		if !ok {
			t.Fatalf("missing data line in frame %q", frame)
		}
		jsonLine, _, _ := strings.Cut(rest, "\n")
		var out map[string]any
		if err := json.Unmarshal([]byte(jsonLine), &out); err != nil {
			t.Fatalf("unmarshal SSE frame JSON %q: %v", jsonLine, err)
		}
		return out
	}

	// 1. Short body stays intact without truncated flag.
	shortEntry := &swarm.BlackboardEntry{
		SwarmID: "sw-bb",
		ID:      "bb-short",
		Kind:    "finding",
		Title:   "Short",
		Body:    "within limit",
	}
	hub.PublishBlackboard("sw-bb", 1, shortEntry)

	// 2. Oversized ASCII body is capped at 512 bytes and marked truncated without mutating caller.
	longASCII := strings.Repeat("A", 1200)
	longPtr := &swarm.BlackboardEntry{
		SwarmID: "sw-bb",
		ID:      "bb-long-ptr",
		Kind:    "contract",
		Title:   "Long ASCII",
		Body:    longASCII,
	}
	hub.PublishBlackboard("sw-bb", 2, longPtr)

	// 3. Oversized multi-byte UTF-8 body is capped <= 512 bytes on a valid rune boundary.
	longUTF8 := strings.Repeat("🚀", 200) // 800 bytes
	hub.PublishBlackboard("sw-bb", 3, swarm.BlackboardEntry{
		SwarmID: "sw-bb",
		ID:      "bb-long-utf8",
		Kind:    "hazard",
		Title:   "Long UTF8",
		Body:    longUTF8,
	})

	// 4. Map entry with oversized body is also capped without mutating caller map.
	rawMap := map[string]any{"id": "bb-map", "body": strings.Repeat("Z", 900)}
	hub.PublishBlackboard("sw-bb", 4, rawMap)

	events := hub.drain(sub)
	if len(events) != 4 {
		t.Fatalf("drained %d events, want 4", len(events))
	}

	// Verify caller structs/maps were never mutated.
	if len(longPtr.Body) != 1200 {
		t.Fatalf("caller BlackboardEntry.Body mutated: len=%d", len(longPtr.Body))
	}
	if len(rawMap["body"].(string)) != 900 {
		t.Fatalf("caller map body mutated: len=%d", len(rawMap["body"].(string)))
	}

	p0 := parsePayload(events[0].Frame)
	e0 := p0["entry"].(map[string]any)
	if e0["body"] != "within limit" {
		t.Fatalf("short body mismatch: %v", e0["body"])
	}
	if _, hasTrunc := e0["truncated"]; hasTrunc {
		t.Fatalf("short entry should omit truncated flag: %+v", e0)
	}

	p1 := parsePayload(events[1].Frame)
	e1 := p1["entry"].(map[string]any)
	b1 := e1["body"].(string)
	if len(b1) != maxSSEBlackboardBodyBytes || e1["truncated"] != true {
		t.Fatalf("long ASCII entry len=%d truncated=%v, want len=%d truncated=true", len(b1), e1["truncated"], maxSSEBlackboardBodyBytes)
	}

	p2 := parsePayload(events[2].Frame)
	e2 := p2["entry"].(map[string]any)
	b2 := e2["body"].(string)
	if len(b2) > maxSSEBlackboardBodyBytes || len(b2) == 0 || !utf8.ValidString(b2) || e2["truncated"] != true {
		t.Fatalf("long UTF8 entry invalid: len=%d valid=%v truncated=%v", len(b2), utf8.ValidString(b2), e2["truncated"])
	}

	p3 := parsePayload(events[3].Frame)
	e3 := p3["entry"].(map[string]any)
	b3 := e3["body"].(string)
	if len(b3) != maxSSEBlackboardBodyBytes || e3["truncated"] != true {
		t.Fatalf("map entry len=%d truncated=%v, want len=%d truncated=true", len(b3), e3["truncated"], maxSSEBlackboardBodyBytes)
	}
}

type countingMarshaler struct {
	calls *atomic.Int64
}

func (c countingMarshaler) MarshalJSON() ([]byte, error) {
	c.calls.Add(1)
	return []byte(`{"ok":true}`), nil
}

func TestEventHub_PublishBlackboardImmediateAndSkipsUnmatched(t *testing.T) {
	hub := newEventHub()
	defer hub.Close()

	var marshals atomic.Int64
	cm := countingMarshaler{calls: &marshals}

	hub.PublishBlackboard("sw-1", 1, cm)
	if marshals.Load() != 0 || hub.nextBBSeq.Load() != 0 {
		t.Fatalf("expected 0 marshals and seq 0 with no subs, got marshals=%d seq=%d", marshals.Load(), hub.nextBBSeq.Load())
	}

	subOther, ok := hub.subscribeWithFilter(parseSSEFilter(url.Values{"swarm_id": {"sw-other"}}))
	if !ok {
		t.Fatal("subscribe failed")
	}
	defer hub.unsubscribe(subOther)

	hub.PublishBlackboard("sw-1", 1, cm)
	if marshals.Load() != 0 || hub.nextBBSeq.Load() != 0 {
		t.Fatalf("expected 0 marshals for unmatched filter, got marshals=%d seq=%d", marshals.Load(), hub.nextBBSeq.Load())
	}

	subMatch, ok := hub.subscribeWithFilter(parseSSEFilter(url.Values{"swarm_id": {"sw-1"}}))
	if !ok {
		t.Fatal("subscribe match failed")
	}
	defer hub.unsubscribe(subMatch)

	hub.PublishBlackboard("sw-1", 2, cm)
	if marshals.Load() != 1 || hub.nextBBSeq.Load() != 1 {
		t.Fatalf("expected 1 marshal and seq 1, got marshals=%d seq=%d", marshals.Load(), hub.nextBBSeq.Load())
	}
	select {
	case <-subMatch.urgent:
	default:
		t.Fatal("expected urgent signal on matching subscriber")
	}
	select {
	case <-subMatch.signal:
		t.Fatal("PublishBlackboard should deliver on urgent, not coalesced signal")
	default:
	}
	evs := hub.drain(subMatch)
	if len(evs) != 1 || !evs[0].Immediate {
		t.Fatalf("unexpected drained events: %+v", evs)
	}
}

func TestEventHub_CachedKnownSwarms(t *testing.T) {
	hub := newEventHub()
	defer hub.Close()

	var loads atomic.Int64
	load := func() []string {
		loads.Add(1)
		return []string{"sw-a"}
	}

	s1, ok := hub.cachedKnownSwarms(load)
	if !ok || loads.Load() != 1 {
		t.Fatalf("initial load failed: ok=%v loads=%d", ok, loads.Load())
	}
	if _, has := s1["sw-a"]; !has {
		t.Fatalf("missing sw-a: %+v", s1)
	}
	s1["sw-mutated"] = struct{}{}

	s2, ok := hub.cachedKnownSwarms(load)
	if !ok || loads.Load() != 1 {
		t.Fatalf("expected cached hit without reload: ok=%v loads=%d", ok, loads.Load())
	}
	if _, has := s2["sw-mutated"]; has {
		t.Fatal("caller mutation leaked into cached knownSwarms")
	}

	hub.PublishSwarm("sw-b", 1)
	hub.PublishSwarm("_workspace", 1)
	s3, ok := hub.cachedKnownSwarms(load)
	if !ok || loads.Load() != 1 {
		t.Fatalf("expected cached hit after PublishSwarm: ok=%v loads=%d", ok, loads.Load())
	}
	if _, has := s3["sw-b"]; !has {
		t.Fatalf("expected sw-b in cached knownSwarms: %+v", s3)
	}
	if _, has := s3["_workspace"]; has {
		t.Fatal("_workspace should not be added to knownSwarms")
	}

	hub.invalidateKnownSwarms()
	_, ok = hub.cachedKnownSwarms(load)
	if !ok || loads.Load() != 2 {
		t.Fatalf("expected reload after invalidate: ok=%v loads=%d", ok, loads.Load())
	}
}

func TestEventHub_PublishNewSwarmImmediateAndZeroAlloc(t *testing.T) {
	hub := newEventHub()
	defer hub.Close()

	if allocs := testing.AllocsPerRun(200, func() {
		hub.PublishSwarm("swm-new", 1)
		hub.PublishSwarmImmediate("swm-new", 1)
	}); allocs != 0 {
		t.Fatalf("zero-subscriber PublishSwarm/PublishSwarmImmediate allocs/op = %.2f, want 0", allocs)
	}

	sub, ok := hub.subscribe()
	if !ok {
		t.Fatal("subscribe failed")
	}
	defer hub.unsubscribe(sub)

	drainPending := func() []sseEvent {
		select {
		case <-sub.urgent:
		default:
		}
		select {
		case <-sub.signal:
		default:
		}
		return hub.drain(sub)
	}

	// Brand-new swarm events (boardSeq <= 2) must set Immediate=true and wake sub.urgent.
	for _, seq := range []uint64{1, 2} {
		hub.PublishSwarm("swm-fresh", seq)
		select {
		case <-sub.urgent:
		default:
			t.Fatalf("boardSeq=%d did not signal urgent", seq)
		}
		select {
		case <-sub.signal:
			t.Fatalf("boardSeq=%d unexpectedly signaled coalesced channel", seq)
		default:
		}
		evs := drainPending()
		if len(evs) != 1 || !evs[0].Immediate || evs[0].BoardSeq != seq {
			t.Fatalf("boardSeq=%d drained = %+v, want Immediate=true", seq, evs)
		}
	}

	// Meta targets remain coalesced even at boardSeq == 1.
	for _, meta := range []string{"_workspace", "_history", "workspace:repo"} {
		hub.PublishSwarm(meta, 1)
		select {
		case <-sub.signal:
		default:
			t.Fatalf("meta target %q should use coalesced signal", meta)
		}
		select {
		case <-sub.urgent:
			t.Fatalf("meta target %q must not bypass coalesce via urgent", meta)
		default:
		}
		evs := drainPending()
		if len(evs) != 1 || evs[0].Immediate {
			t.Fatalf("meta target %q drained = %+v, want Immediate=false", meta, evs)
		}
	}

	// Mature swarm updates (boardSeq >= 3) continue using coalesced signal unless Immediate requested.
	hub.PublishSwarm("swm-mature", 3)
	select {
	case <-sub.signal:
	default:
		t.Fatal("boardSeq=3 should use coalesced signal")
	}
	evs := drainPending()
	if len(evs) != 1 || evs[0].Immediate {
		t.Fatalf("boardSeq=3 drained = %+v, want Immediate=false", evs)
	}

	hub.PublishSwarmImmediate("swm-mature", 5)
	select {
	case <-sub.urgent:
	default:
		t.Fatal("PublishSwarmImmediate should wake urgent")
	}
	evs = drainPending()
	if len(evs) != 1 || !evs[0].Immediate || evs[0].BoardSeq != 5 {
		t.Fatalf("PublishSwarmImmediate drained = %+v, want Immediate=true BoardSeq=5", evs)
	}
}

func TestServer_NewSwarmSSENoCoalesce(t *testing.T) {
	h := newServerTestHarness(t, false, func(c *Config) { c.Token = "tok-imm" })
	h.Srv.events.mu.Lock()
	h.Srv.events.coalesce = 5 * time.Second
	h.Srv.events.ping = 30 * time.Second
	h.Srv.events.ttl = 30 * time.Second
	h.Srv.events.mu.Unlock()
	ts := mustLiveServer(t, h.Handler)

	resp, err := ts.Client().Get(ts.URL + "/api/events?token=tok-imm")
	if err != nil {
		t.Fatalf("GET /api/events: %v", err)
	}
	defer resp.Body.Close()

	evCh := make(chan string, 8)
	go func() {
		buf := make([]byte, 4096)
		var acc string
		for {
			n, err := resp.Body.Read(buf)
			if n > 0 {
				acc += string(buf[:n])
				for idx := strings.Index(acc, "\n\n"); idx >= 0; idx = strings.Index(acc, "\n\n") {
					frame := acc[:idx]
					acc = acc[idx+2:]
					if strings.HasPrefix(frame, "event: ") {
						evCh <- frame
					}
				}
			}
			if err != nil {
				return
			}
		}
	}()

	waitSub := time.Now().Add(time.Second)
	for h.Srv.events.subCount.Load() == 0 && time.Now().Before(waitSub) {
		time.Sleep(5 * time.Millisecond)
	}
	start := time.Now()
	h.Srv.events.PublishSwarmImmediate("swm-boot", 1)

	select {
	case frame := <-evCh:
		if time.Since(start) >= time.Second {
			t.Fatalf("immediate SSE waited for coalesce timer: %v", time.Since(start))
		}
		if !strings.Contains(frame, `"swarm_id":"swm-boot"`) || !strings.Contains(frame, `"board_seq":1`) {
			t.Fatalf("unexpected frame: %q", frame)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for uncoalesced board_seq=1 SSE frame")
	}
}
