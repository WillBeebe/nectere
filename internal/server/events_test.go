package server

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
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
