package server

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type sseTestClient struct {
	resp   *http.Response
	br     *bufio.Reader
	cancel context.CancelFunc
}

func (c *sseTestClient) close() {
	if c == nil {
		return
	}
	c.cancel()
	if c.resp != nil && c.resp.Body != nil {
		_ = c.resp.Body.Close()
	}
}

func openSSEStream(t *testing.T, client *http.Client, baseURL, token string, timeout time.Duration) *sseTestClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/api/events", nil)
	if err != nil {
		cancel()
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("X-Sidecar-Token", token)
	resp, err := client.Do(req)
	if err != nil {
		cancel()
		t.Fatalf("GET /api/events: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		cancel()
		t.Fatalf("expected 200 for /api/events, got %d: %s", resp.StatusCode, string(body))
	}
	br := bufio.NewReader(resp.Body)
	line, err := br.ReadString('\n')
	if err != nil || !strings.HasPrefix(line, ": connected") {
		resp.Body.Close()
		cancel()
		t.Fatalf("expected : connected, got %q err=%v", line, err)
	}
	// Consume blank line separating initial SSE comment frame.
	if _, err := br.ReadString('\n'); err != nil {
		resp.Body.Close()
		cancel()
		t.Fatalf("expected blank line after connected, err=%v", err)
	}
	return &sseTestClient{resp: resp, br: br, cancel: cancel}
}

func readSSEEvent(t *testing.T, br *bufio.Reader) (eventName, data string, err error) {
	t.Helper()
	for {
		line, rerr := br.ReadString('\n')
		if rerr != nil {
			return eventName, data, rerr
		}
		trimmed := strings.TrimRight(line, "\r\n")
		if trimmed == "" {
			if eventName != "" || data != "" {
				return eventName, data, nil
			}
			continue
		}
		if strings.HasPrefix(trimmed, ":") {
			continue
		}
		if strings.HasPrefix(trimmed, "event:") {
			eventName = strings.TrimSpace(strings.TrimPrefix(trimmed, "event:"))
		} else if strings.HasPrefix(trimmed, "data:") {
			data = strings.TrimSpace(strings.TrimPrefix(trimmed, "data:"))
		}
	}
}

func waitActiveCount(t *testing.T, hub *eventHub, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if hub.ActiveCount() == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("ActiveCount() = %d, want %d after %v", hub.ActiveCount(), want, timeout)
}

func TestServer_SSEOldestSubscriberEviction(t *testing.T) {
	if maxSSESubscribers != 64 {
		t.Fatalf("maxSSESubscribers = %d, want 64", maxSSESubscribers)
	}
	const token = "evict-tok"
	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      token,
		LS:         stubLS{},
	})
	if srv.events.maxSubs != 64 {
		t.Fatalf("eventHub.maxSubs = %d, want 64", srv.events.maxSubs)
	}
	srv.events.mu.Lock()
	srv.events.coalesce = 10 * time.Millisecond
	srv.events.ping = 5 * time.Second
	srv.events.ttl = 5 * time.Minute
	srv.events.mu.Unlock()

	ts := httptest.NewServer(srv.Handler())
	defer func() {
		srv.Close()
		ts.Close()
	}()
	client := ts.Client()

	subs := make([]*sseTestClient, 0, maxSSESubscribers+1)
	defer func() {
		for _, c := range subs {
			c.close()
		}
	}()

	for i := 0; i < maxSSESubscribers; i++ {
		subs = append(subs, openSSEStream(t, client, ts.URL, token, 10*time.Second))
	}
	if got := srv.events.ActiveCount(); got != maxSSESubscribers {
		t.Fatalf("ActiveCount after %d streams = %d, want %d", maxSSESubscribers, got, maxSSESubscribers)
	}

	// Verify /api/health reports active_sse_subscribers == 64.
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/health", nil)
	req.Header.Set("X-Sidecar-Token", token)
	hResp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET /api/health failed: %v", err)
	}
	var health map[string]any
	if err := json.NewDecoder(hResp.Body).Decode(&health); err != nil {
		hResp.Body.Close()
		t.Fatalf("decode /api/health: %v", err)
	}
	hResp.Body.Close()
	if got, ok := health["active_sse_subscribers"].(float64); !ok || int(got) != maxSSESubscribers {
		t.Fatalf("expected active_sse_subscribers=%d in /api/health, got %#v", maxSSESubscribers, health["active_sse_subscribers"])
	}

	// Connect 65th subscriber: must evict oldest (sub #1) rather than 503-rejecting.
	subExtra := openSSEStream(t, client, ts.URL, token, 10*time.Second)
	subs = append(subs, subExtra)

	ev, data, err := readSSEEvent(t, subs[0].br)
	if err != nil {
		t.Fatalf("sub #1 read evicted event: %v", err)
	}
	if ev != "evicted" || data != `{"reason":"capacity"}` {
		t.Fatalf("sub #1 got event=%q data=%q, want evicted / capacity", ev, data)
	}
	// Sub #1 stream must reach EOF immediately after eviction.
	rest, err := io.ReadAll(subs[0].br)
	if err != nil {
		t.Fatalf("sub #1 EOF read failed: %v", err)
	}
	if len(rest) != 0 {
		t.Fatalf("sub #1 expected EOF after evicted frame, got trailing %q", string(rest))
	}

	if got := srv.events.ActiveCount(); got > maxSSESubscribers {
		t.Fatalf("ActiveCount exceeded cap: %d > %d", got, maxSSESubscribers)
	}
	waitActiveCount(t, srv.events, maxSSESubscribers, time.Second)

	// Newest subscriber must receive subsequent swarm broadcasts.
	srv.events.PublishSwarm("sw-evict", 42)
	ev, data, err = readSSEEvent(t, subExtra.br)
	if err != nil {
		t.Fatalf("newest sub read swarm event: %v", err)
	}
	if ev != "swarm" || !strings.Contains(data, `"swarm_id":"sw-evict"`) || !strings.Contains(data, `"board_seq":42`) {
		t.Fatalf("newest sub unexpected event=%q data=%q", ev, data)
	}
}

func TestServer_SSETTLExpiry(t *testing.T) {
	const token = "ttl-tok"
	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      token,
		LS:         stubLS{},
	})
	srv.events.mu.Lock()
	srv.events.ttl = 60 * time.Millisecond
	srv.events.ping = 5 * time.Second
	srv.events.writeTimeout = 500 * time.Millisecond
	srv.events.mu.Unlock()

	ts := httptest.NewServer(srv.Handler())
	defer func() {
		srv.Close()
		ts.Close()
	}()
	client := ts.Client()

	sub := openSSEStream(t, client, ts.URL, token, 3*time.Second)
	defer sub.close()

	ev, data, err := readSSEEvent(t, sub.br)
	if err != nil {
		t.Fatalf("read recycle event: %v", err)
	}
	if ev != "recycle" || data != `{"reason":"ttl"}` {
		t.Fatalf("got event=%q data=%q, want recycle / ttl", ev, data)
	}
	rest, err := io.ReadAll(sub.br)
	if err != nil {
		t.Fatalf("read EOF after recycle: %v", err)
	}
	if len(rest) != 0 {
		t.Fatalf("expected clean EOF after recycle, got %q", string(rest))
	}
	waitActiveCount(t, srv.events, 0, time.Second)
}

func TestServer_SSECloseTerminatesSubscribers(t *testing.T) {
	const token = "close-tok"
	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      token,
		LS:         stubLS{},
	})
	srv.events.mu.Lock()
	srv.events.ping = 5 * time.Second
	srv.events.ttl = 5 * time.Minute
	srv.events.mu.Unlock()

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	client := ts.Client()

	sub := openSSEStream(t, client, ts.URL, token, 3*time.Second)
	defer sub.close()

	if got := srv.events.ActiveCount(); got != 1 {
		t.Fatalf("ActiveCount = %d, want 1", got)
	}

	done := make(chan error, 1)
	go func() {
		_, err := io.ReadAll(sub.br)
		done <- err
	}()

	start := time.Now()
	srv.Close()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("active stream read error on Close: %v", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("Close took too long to terminate stream: %v", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for active SSE stream to terminate after srv.Close()")
	}

	if got := srv.events.ActiveCount(); got != 0 {
		t.Fatalf("ActiveCount after Close = %d, want 0", got)
	}

	// New GET /api/events after Close must return 503 Service Unavailable.
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/events", nil)
	req.Header.Set("X-Sidecar-Token", token)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET /api/events after Close failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 after srv.Close(), got %d", resp.StatusCode)
	}
}

func TestServer_SSEWriteDeadlineClearedBetweenPings(t *testing.T) {
	const token = "deadline-tok"
	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      token,
		LS:         stubLS{},
	})
	srv.events.mu.Lock()
	// writeTimeout < ping: if SetWriteDeadline(time.Time{}) were omitted after flush,
	// the TCP deadline from `: connected` would expire before the first ping fires.
	srv.events.writeTimeout = 40 * time.Millisecond
	srv.events.ping = 90 * time.Millisecond
	srv.events.coalesce = 10 * time.Millisecond
	srv.events.ttl = 5 * time.Second
	srv.events.mu.Unlock()

	ts := httptest.NewServer(srv.Handler())
	defer func() {
		srv.Close()
		ts.Close()
	}()
	client := ts.Client()

	sub := openSSEStream(t, client, ts.URL, token, 3*time.Second)
	defer sub.close()

	// Wait for two consecutive pings (> 180ms total, well past 40ms writeTimeout).
	pingsSeen := 0
	for pingsSeen < 2 {
		line, err := sub.br.ReadString('\n')
		if err != nil {
			t.Fatalf("expected ping #%d without false write timeout, got err=%v", pingsSeen+1, err)
		}
		if strings.TrimSpace(line) == ": ping" {
			pingsSeen++
		}
	}

	// Verify live event delivery still succeeds cleanly after multiple pings.
	srv.events.PublishSwarm("sw-deadline", 9)
	ev, data, err := readSSEEvent(t, sub.br)
	if err != nil {
		t.Fatalf("read swarm event after pings: %v", err)
	}
	if ev != "swarm" || !strings.Contains(data, `"board_seq":9`) {
		t.Fatalf("unexpected event after pings: event=%q data=%q", ev, data)
	}
}
