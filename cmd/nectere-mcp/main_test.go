package main

import (
	"bufio"
	"bytes"
	"context"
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

	"github.com/WillBeebe/nectere/internal/comlinkbridge"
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

func TestComlinkProbe_ZeroLatencyFastBootWhenUnconfigured(t *testing.T) {
	t.Setenv("NECTERE_COMLINK_HANDSET", "")
	t.Setenv("NECTERE_COMLINK_STATE", "")
	t.Setenv(envMCPComlinkProbe, "")

	var discoverCalls atomic.Int32
	bridge := newMCPBridge()
	bridge.discover = func() (*mcp.RuntimeInfo, string, error) {
		discoverCalls.Add(1)
		return nil, "", fmt.Errorf("discover must not be called when Comlink is unconfigured")
	}

	start := time.Now()
	st := bridge.ProbeComlink(context.Background())
	elapsed := time.Since(start)
	if st.Configured {
		t.Fatalf("expected Configured=false when Comlink env unset, got %+v", st)
	}
	if discoverCalls.Load() != 0 {
		t.Fatalf("expected 0 discover calls when unconfigured, got %d", discoverCalls.Load())
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("unconfigured ProbeComlink took too long: %v", elapsed)
	}

	// initialize and tools/list must complete with zero sidecar discovery calls and expose nex_federation_peers.
	var stdinBuf bytes.Buffer
	stdinBuf.WriteString(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}` + "\n")
	stdinBuf.WriteString(`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}` + "\n")
	stdinBuf.WriteString(`{"jsonrpc":"2.0","id":3,"method":"nectere/comlink_probe","params":{}}` + "\n")
	var stdoutBuf bytes.Buffer
	serveStdio(&stdinBuf, &stdoutBuf, bridge)

	if discoverCalls.Load() != 0 {
		t.Fatalf("expected 0 discover calls during initialize/tools/list/unconfigured probe, got %d", discoverCalls.Load())
	}
	outText := stdoutBuf.String()
	if !strings.Contains(outText, `"nex_federation_peers"`) {
		t.Fatalf("expected tools/list to advertise nex_federation_peers, got: %s", outText)
	}
	if strings.Contains(outText, `"comlink.fyi/bridge"`) {
		t.Fatalf("expected initialize to omit comlink.fyi/bridge when unconfigured, got: %s", outText)
	}
}

func TestComlinkProbe_ConfiguredQueriesSidecarCleanly(t *testing.T) {
	t.Setenv(comlinkbridge.EnvComlinkDualLane, "true")
	t.Setenv(envMCPComlinkProbe, "false")

	var probeHits atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != "tok-probe" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var req struct {
			Name string `json:"name"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Name != "nex_federation_peers" {
			http.Error(w, "unexpected tool "+req.Name, http.StatusBadRequest)
			return
		}
		probeHits.Add(1)
		_ = json.NewEncoder(w).Encode(mcp.CallResult{
			Content: []mcp.ContentBlock{{Type: "text", Text: "ok"}},
			StructuredContent: map[string]any{
				"configured":          true,
				"self_number":         "mother00" + strings.Repeat("a", 120),
				"dual_lane_enabled":   true,
				"outcomes_negotiated": true,
				"max_calls":           128,
				"count":               3,
				"eligible_count":      2,
			},
		})
	}))
	defer ts.Close()

	port := serverPort(t, ts.URL)
	bridge := newMCPBridge()
	bridge.probeTimeout = 2 * time.Second
	bridge.discover = func() (*mcp.RuntimeInfo, string, error) {
		return &mcp.RuntimeInfo{Port: port, Token: "tok-probe"}, "mem", nil
	}
	bridge.comlinkConfigFn = func() (comlinkbridge.Config, bool) {
		return comlinkbridge.Config{
			HandsetBinary: "/usr/local/bin/comlink",
			StateDir:      "/tmp/comlink-state",
			MaxCalls:      128,
		}, true
	}

	// initialize advertises comlink.fyi/bridge metadata without hitting the sidecar when auto-probe is disabled.
	initResp := bridge.handleRequest(rpcRequest{JSONRPC: "2.0", ID: json.RawMessage("1"), Method: "initialize"})
	initJSON, _ := json.Marshal(initResp)
	if !strings.Contains(string(initJSON), `"comlink.fyi/bridge"`) || !strings.Contains(string(initJSON), `"max_calls":128`) {
		t.Fatalf("expected initialize to advertise comlink.fyi/bridge with max_calls=128, got: %s", string(initJSON))
	}
	if probeHits.Load() != 0 {
		t.Fatalf("expected 0 sidecar hits on initialize when auto-probe disabled, got %d", probeHits.Load())
	}

	// Explicit RPC probe queries sidecar nex_federation_peers and caches status.
	rpcResp := bridge.handleRequest(rpcRequest{JSONRPC: "2.0", ID: json.RawMessage("2"), Method: "nectere/comlink_probe"})
	st, ok := rpcResp.Result.(ComlinkProbeStatus)
	if !ok {
		t.Fatalf("expected ComlinkProbeStatus result, got %T", rpcResp.Result)
	}
	if !st.Configured || !st.SidecarReachable || st.MaxCalls != 128 || !st.DualLane || !st.OutcomesNegotiated || st.PeerCount != 3 || st.EligibleCount != 2 {
		t.Fatalf("unexpected ComlinkProbeStatus: %+v", st)
	}
	if last := bridge.LastComlinkProbe(); last == nil || last.PeerCount != 3 {
		t.Fatalf("expected cached LastComlinkProbe, got %+v", last)
	}
}

func TestMCPResourcesAndEagerTools_ZeroSidecarDiscovery(t *testing.T) {
	var discoverCalls atomic.Int32
	bridge := newMCPBridge()
	bridge.discover = func() (*mcp.RuntimeInfo, string, error) {
		discoverCalls.Add(1)
		return nil, "", fmt.Errorf("discover must not be called for initialize/tools/list/resources/*")
	}

	var stdinBuf bytes.Buffer
	stdinBuf.WriteString(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}` + "\n")
	stdinBuf.WriteString(`{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}` + "\n")
	stdinBuf.WriteString(`{"jsonrpc":"2.0","id":3,"method":"resources/list","params":{}}` + "\n")
	stdinBuf.WriteString(`{"jsonrpc":"2.0","id":4,"method":"resources/read","params":{"uri":"ui://nectere/swarm-card.html"}}` + "\n")
	stdinBuf.WriteString(`{"jsonrpc":"2.0","id":5,"method":"resources/read","params":{"uri":"ui://nectere/mesh-card.html"}}` + "\n")
	stdinBuf.WriteString(`{"jsonrpc":"2.0","id":6,"method":"resources/read","params":{"uri":"ui://nectere/proof-card.html"}}` + "\n")
	stdinBuf.WriteString(`{"jsonrpc":"2.0","id":7,"method":"resources/read","params":{"uri":"ui://nectere/unknown.html"}}` + "\n")
	stdinBuf.WriteString(`{"jsonrpc":"2.0","id":8,"method":"resources/read","params":{}}` + "\n")

	var stdoutBuf bytes.Buffer
	serveStdio(&stdinBuf, &stdoutBuf, bridge)

	if discoverCalls.Load() != 0 {
		t.Fatalf("expected 0 discover calls, got %d", discoverCalls.Load())
	}

	resps := make(map[string]rpcResponse)
	sc := bufio.NewScanner(&stdoutBuf)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		var resp rpcResponse
		if err := json.Unmarshal(sc.Bytes(), &resp); err != nil {
			t.Fatalf("decode response line: %v", err)
		}
		resps[strings.TrimSpace(string(resp.ID))] = resp
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scanner error: %v", err)
	}
	if len(resps) != 8 {
		t.Fatalf("expected 8 JSON-RPC responses, got %d", len(resps))
	}

	// 1. initialize advertises resources capability.
	initBytes, _ := json.Marshal(resps["1"].Result)
	var initResult struct {
		Capabilities map[string]any `json:"capabilities"`
	}
	if err := json.Unmarshal(initBytes, &initResult); err != nil {
		t.Fatal(err)
	}
	if _, ok := initResult.Capabilities["resources"].(map[string]any); !ok {
		t.Fatalf("initialize missing capabilities.resources: %s", string(initBytes))
	}

	// 2. tools/list has exactly 4 antigravity/alwaysLoad tools and 4 ui.resourceUri bindings.
	toolsBytes, _ := json.Marshal(resps["2"].Result)
	var toolsResult struct {
		Tools []mcp.ToolDef `json:"tools"`
	}
	if err := json.Unmarshal(toolsBytes, &toolsResult); err != nil {
		t.Fatal(err)
	}
	eagerCount := 0
	uiCount := 0
	for _, td := range toolsResult.Tools {
		if td.Meta == nil {
			continue
		}
		if b, _ := td.Meta["antigravity/alwaysLoad"].(bool); b {
			eagerCount++
		}
		if uiMap, ok := td.Meta["ui"].(map[string]any); ok && uiMap["resourceUri"] != "" {
			uiCount++
		}
	}
	if eagerCount != 4 {
		t.Fatalf("tools/list eager count = %d, want 4", eagerCount)
	}
	if uiCount != 4 {
		t.Fatalf("tools/list UI-bound count = %d, want 4", uiCount)
	}

	// 3. resources/list advertises all 3 ui:// resources with prefersBorder:true.
	resListBytes, _ := json.Marshal(resps["3"].Result)
	var resList struct {
		Resources []mcp.ResourceDef `json:"resources"`
	}
	if err := json.Unmarshal(resListBytes, &resList); err != nil {
		t.Fatal(err)
	}
	if len(resList.Resources) != 3 {
		t.Fatalf("resources/list returned %d resources, want 3", len(resList.Resources))
	}
	for _, r := range resList.Resources {
		if r.MimeType != mcp.MCPAppMimeType {
			t.Fatalf("resources/list %s mimeType=%q, want %q", r.URI, r.MimeType, mcp.MCPAppMimeType)
		}
	}

	// 4. resources/read returns valid single-file HTML bundles for ids 4, 5, 6.
	wantURIs := map[string]string{
		"4": mcp.MCPAppSwarmCardURI,
		"5": mcp.MCPAppMeshCardURI,
		"6": mcp.MCPAppProofCardURI,
	}
	for id, wantURI := range wantURIs {
		r := resps[id]
		if r.Error != nil {
			t.Fatalf("resources/read id=%s returned error: %+v", id, r.Error)
		}
		b, _ := json.Marshal(r.Result)
		var readOut struct {
			Contents []mcp.ResourceContent `json:"contents"`
		}
		if err := json.Unmarshal(b, &readOut); err != nil {
			t.Fatal(err)
		}
		if len(readOut.Contents) != 1 {
			t.Fatalf("resources/read id=%s contents len=%d, want 1", id, len(readOut.Contents))
		}
		c := readOut.Contents[0]
		if c.URI != wantURI || c.MimeType != mcp.MCPAppMimeType {
			t.Fatalf("resources/read id=%s unexpected content header: %+v", id, c)
		}
		if !strings.Contains(c.Text, "ui/initialize") || len(c.Text) >= mcp.MCPAppMaxHTMLBytes {
			t.Fatalf("resources/read id=%s invalid HTML bundle len=%d", id, len(c.Text))
		}
		uiMeta, _ := c.Meta["ui"].(map[string]any)
		if pb, _ := uiMeta["prefersBorder"].(bool); !pb {
			t.Fatalf("resources/read id=%s missing prefersBorder:true in _meta: %+v", id, c.Meta)
		}
	}

	// 5. Unknown URI returns -32002, missing URI returns -32602.
	if resps["7"].Error == nil || resps["7"].Error.Code != -32002 {
		t.Fatalf("expected -32002 for unknown resource URI, got %+v", resps["7"].Error)
	}
	if resps["8"].Error == nil || resps["8"].Error.Code != -32602 {
		t.Fatalf("expected -32602 for empty resource URI, got %+v", resps["8"].Error)
	}
}
