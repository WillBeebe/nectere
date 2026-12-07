package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/mcp"
)

func serverPort(t *testing.T, url string) int {
	t.Helper()
	parts := strings.Split(url, ":")
	p, err := strconv.Atoi(parts[len(parts)-1])
	if err != nil {
		t.Fatalf("parse port from %q: %v", url, err)
	}
	return p
}

func TestConcurrentStdioMCPDispatch(t *testing.T) {
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	allReady := make(chan struct{})
	const totalCalls = 8

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != "tok-concurrent" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		if cur >= 4 {
			select {
			case <-allReady:
			default:
				close(allReady)
			}
		}
		select {
		case <-allReady:
		case <-time.After(150 * time.Millisecond):
		}
		inFlight.Add(-1)

		var req struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		_ = json.NewEncoder(w).Encode(mcp.CallResult{
			Content: []mcp.ContentBlock{{Type: "text", Text: fmt.Sprintf("ok:%v", req.Arguments["seq"])}},
		})
	}))
	defer ts.Close()

	port := serverPort(t, ts.URL)
	var discoverCalls atomic.Int32
	bridge := newMCPBridge()
	bridge.retryBase = 5 * time.Millisecond
	bridge.discover = func() (*mcp.RuntimeInfo, string, error) {
		discoverCalls.Add(1)
		return &mcp.RuntimeInfo{Port: port, Token: "tok-concurrent"}, "test", nil
	}
	// Pre-populate or let first call populate; pre-warming guarantees 1 discover across parallel bursts.
	if _, err := bridge.getRuntime(false); err != nil {
		t.Fatal(err)
	}

	var stdinBuf bytes.Buffer
	stdinBuf.WriteString(`{"jsonrpc":"2.0","id":0,"method":"ping"}` + "\n")
	for i := 1; i <= totalCalls; i++ {
		fmt.Fprintf(&stdinBuf, `{"jsonrpc":"2.0","id":%d,"method":"tools/call","params":{"name":"nex_swarm_status","arguments":{"seq":%d}}}`+"\n", i, i)
	}

	var stdoutBuf bytes.Buffer
	start := time.Now()
	serveStdio(&stdinBuf, &stdoutBuf, bridge)
	elapsed := time.Since(start)

	if maxInFlight.Load() < 4 {
		t.Fatalf("expected >=4 concurrent tool calls in flight, peak was %d (elapsed=%v)", maxInFlight.Load(), elapsed)
	}
	if discoverCalls.Load() != 1 {
		t.Fatalf("expected cached RuntimeInfo (1 discover call), got %d", discoverCalls.Load())
	}

	// Verify every response line is valid JSON with unique expected IDs (no interleaved writes).
	seenIDs := make(map[string]bool)
	sc := bufio.NewScanner(&stdoutBuf)
	for sc.Scan() {
		var resp rpcResponse
		if err := json.Unmarshal(sc.Bytes(), &resp); err != nil {
			t.Fatalf("corrupted JSON line %q: %v", sc.Text(), err)
		}
		idStr := strings.TrimSpace(string(resp.ID))
		if seenIDs[idStr] {
			t.Fatalf("duplicate response ID %s", idStr)
		}
		seenIDs[idStr] = true
	}
	if len(seenIDs) != totalCalls+1 {
		t.Fatalf("expected %d responses (ping + %d tool calls), got %d", totalCalls+1, totalCalls, len(seenIDs))
	}
}

func TestMCPBridgeRediscoversOn401AndConnError(t *testing.T) {
	// Start first sidecar, then rotate token (causing 401) -> bridge must invalidate & rediscover.
	var mu sync.Mutex
	activeToken := "tok-v1"
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		tok := activeToken
		mu.Unlock()
		if r.Header.Get("X-Sidecar-Token") != tok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(mcp.CallResult{
			Content: []mcp.ContentBlock{{Type: "text", Text: "ok:" + tok}},
		})
	}))
	defer srv1.Close()

	// Second sidecar for connection-error re-discovery test.
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != "tok-v3" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(mcp.CallResult{
			Content: []mcp.ContentBlock{{Type: "text", Text: "ok:srv2"}},
		})
	}))
	defer srv2.Close()

	port1 := serverPort(t, srv1.URL)
	port2 := serverPort(t, srv2.URL)

	var discMu sync.Mutex
	curRT := &mcp.RuntimeInfo{Port: port1, Token: "tok-v1"}
	discCount := 0

	bridge := newMCPBridge()
	bridge.retryBase = 5 * time.Millisecond
	bridge.discover = func() (*mcp.RuntimeInfo, string, error) {
		discMu.Lock()
		defer discMu.Unlock()
		discCount++
		cp := *curRT
		return &cp, "mem", nil
	}

	// 1. Initial call caches tok-v1.
	res := bridge.forwardToolCall("nex_swarm_status", map[string]any{})
	if res.IsError || res.Content[0].Text != "ok:tok-v1" {
		t.Fatalf("initial call failed: %+v", res)
	}

	// 2. Rotate token on srv1 -> cached tok-v1 hits 401 -> rediscovers tok-v2 and succeeds.
	mu.Lock()
	activeToken = "tok-v2"
	mu.Unlock()
	discMu.Lock()
	curRT = &mcp.RuntimeInfo{Port: port1, Token: "tok-v2"}
	discMu.Unlock()

	res = bridge.forwardToolCall("nex_swarm_status", map[string]any{})
	if res.IsError || res.Content[0].Text != "ok:tok-v2" {
		t.Fatalf("expected 401 recovery with tok-v2, got %+v", res)
	}

	// 3. Shut down srv1 -> cached port1 hits conn refused -> rediscovers srv2 and succeeds.
	srv1.Close()
	discMu.Lock()
	curRT = &mcp.RuntimeInfo{Port: port2, Token: "tok-v3"}
	discMu.Unlock()

	res = bridge.forwardToolCall("nex_swarm_status", map[string]any{})
	if res.IsError || res.Content[0].Text != "ok:srv2" {
		t.Fatalf("expected conn-error recovery to srv2, got %+v", res)
	}
	discMu.Lock()
	gotDisc := discCount
	discMu.Unlock()
	if gotDisc != 3 {
		t.Fatalf("expected 3 discover calls (initial + 401 + connerr), got %d", gotDisc)
	}
}

func TestStdioMCPDispatch_NexWaitOrderingBarrier(t *testing.T) {
	var arrivalMu sync.Mutex
	var arrivals []string

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Name == "nex_board_post" {
			time.Sleep(80 * time.Millisecond)
		} else if req.Name == "nex_work_report" {
			time.Sleep(50 * time.Millisecond)
		}
		arrivalMu.Lock()
		arrivals = append(arrivals, req.Name)
		arrivalMu.Unlock()

		_ = json.NewEncoder(w).Encode(mcp.CallResult{
			Content: []mcp.ContentBlock{{Type: "text", Text: "done:" + req.Name}},
		})
	}))
	defer ts.Close()

	port := serverPort(t, ts.URL)
	bridge := newMCPBridge()
	bridge.retryBase = 5 * time.Millisecond
	bridge.discover = func() (*mcp.RuntimeInfo, string, error) {
		return &mcp.RuntimeInfo{Port: port, Token: "tok-barrier"}, "mem", nil
	}

	// Pipeline two slow mutating calls immediately followed by nex_wait in a single burst.
	var stdinBuf bytes.Buffer
	stdinBuf.WriteString(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"nex_board_post","arguments":{"text":"hi"}}}` + "\n")
	stdinBuf.WriteString(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"nex_work_report","arguments":{"task_name":"t1","content":"ok"}}}` + "\n")
	stdinBuf.WriteString(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"nex_wait","arguments":{"wake_mode":"mentions"}}}` + "\n")

	var stdoutBuf bytes.Buffer
	serveStdio(&stdinBuf, &stdoutBuf, bridge)

	arrivalMu.Lock()
	gotArrivals := append([]string(nil), arrivals...)
	arrivalMu.Unlock()
	if len(gotArrivals) != 3 {
		t.Fatalf("expected 3 sidecar arrivals, got %v", gotArrivals)
	}
	if gotArrivals[2] != "nex_wait" {
		t.Fatalf("expected nex_wait to arrive strictly AFTER pipelined calls completed, got arrival order %v", gotArrivals)
	}

	// Also assert stdout response order puts id=3 (nex_wait) last.
	var respIDs []string
	sc := bufio.NewScanner(&stdoutBuf)
	for sc.Scan() {
		var resp rpcResponse
		if err := json.Unmarshal(sc.Bytes(), &resp); err != nil {
			t.Fatalf("invalid JSON response %q: %v", sc.Text(), err)
		}
		respIDs = append(respIDs, strings.TrimSpace(string(resp.ID)))
	}
	if len(respIDs) != 3 || respIDs[2] != "3" {
		t.Fatalf("expected nex_wait (id=3) response last, got order %v", respIDs)
	}
}
