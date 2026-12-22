package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/daemon"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

func mcpReq(t *testing.T, cond bool, format string, args ...any) {
	t.Helper()
	if !cond {
		t.Fatalf(format, args...)
	}
}

func serverPort(t *testing.T, srv *httptest.Server) int {
	t.Helper()
	u, err := url.Parse(srv.URL)
	mcpReq(t, err == nil, "parse URL %q: %v", srv.URL, err)
	p, err := strconv.Atoi(u.Port())
	mcpReq(t, err == nil, "parse port %q: %v", u.Port(), err)
	return p
}

func newTestBridge(discover func() (*mcp.RuntimeInfo, string, error), comlinkFn func() (comlinkbridge.Config, bool)) *mcpBridge {
	b := newMCPBridge()
	b.autoDaemonFn = func() bool { return false }
	b.discover = discover
	b.comlinkConfigFn = comlinkFn
	b.retryBase = 5 * time.Millisecond
	b.probeTimeout = 300 * time.Millisecond
	return b
}

func serveStdioRequests(t *testing.T, b *mcpBridge, reqs ...any) (map[string]rpcResponse, int) {
	t.Helper()
	var in bytes.Buffer
	for _, r := range reqs {
		switch v := r.(type) {
		case string:
			in.WriteString(strings.TrimSpace(v))
		default:
			raw, err := json.Marshal(v)
			mcpReq(t, err == nil, "marshal request: %v", err)
			in.Write(raw)
		}
		in.WriteByte('\n')
	}
	var out bytes.Buffer
	serveStdio(&in, &out, b)

	resps := make(map[string]rpcResponse)
	count := 0
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var r rpcResponse
		mcpReq(t, json.Unmarshal([]byte(line), &r) == nil, "unmarshal response %q", line)
		count++
		resps[strings.TrimSpace(string(r.ID))] = r
	}
	return resps, count
}

func mcpRPC(id any, method string, params any) map[string]any {
	m := map[string]any{"jsonrpc": "2.0", "id": id, "method": method}
	if params != nil {
		m["params"] = params
	}
	return m
}

func mcpToolCall(id int, name string, args map[string]any) map[string]any {
	return mcpRPC(id, "tools/call", map[string]any{"name": name, "arguments": args})
}

func rpcResultMap(t *testing.T, r rpcResponse) map[string]any {
	t.Helper()
	mcpReq(t, r.Error == nil, "unexpected rpc error: %+v", r.Error)
	raw, err := json.Marshal(r.Result)
	mcpReq(t, err == nil, "remarshal result: %v", err)
	var m map[string]any
	mcpReq(t, json.Unmarshal(raw, &m) == nil, "decode result map")
	return m
}

func TestConcurrentStdioMCPDispatch(t *testing.T) {
	var active, maxConc, discoveries atomic.Int64
	var reached sync.Once
	concurrent := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mcpReq(t, r.URL.Path == "/api/mcp/call" && r.Header.Get("X-Sidecar-Token") == "tok-1", "bad path/token: %s %q", r.URL.Path, r.Header.Get("X-Sidecar-Token"))
		var body struct {
			Name string `json:"name"`
		}
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &body)
		cur := active.Add(1)
		for prev := maxConc.Load(); cur > prev && !maxConc.CompareAndSwap(prev, cur); prev = maxConc.Load() {
		}
		if cur >= 4 {
			reached.Do(func() { close(concurrent) })
		}
		select {
		case <-concurrent:
		case <-ctx.Done():
			t.Error("four dispatched requests never overlapped")
		}
		active.Add(-1)
		_ = json.NewEncoder(w).Encode(mcp.CallResult{Content: []mcp.ContentBlock{{Type: "text", Text: "ok:" + body.Name}}})
	}))
	defer srv.Close()

	port := serverPort(t, srv)
	b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
		discoveries.Add(1)
		return &mcp.RuntimeInfo{Port: port, Token: "tok-1"}, "", nil
	}, func() (comlinkbridge.Config, bool) { return comlinkbridge.Config{}, false })

	reqs := []any{
		mcpRPC(1, "initialize", map[string]any{}),
		map[string]any{"jsonrpc": "2.0", "method": "notifications/initialized"},
		mcpRPC(2, "ping", nil),
		mcpRPC(3, "tools/list", nil),
	}
	for i, tool := range []string{"nex_swarm_status", "nex_board_read", "nex_task_claim", "nex_work_report", "nex_accord_vote", "nex_board_post"} {
		reqs = append(reqs, mcpToolCall(4+i, tool, map[string]any{"swarm_id": "swm-1"}))
	}
	resps, count := serveStdioRequests(t, b, reqs...)
	mcpReq(t, count == 9 && len(resps) == 9, "count=%d unique=%d, want 9", count, len(resps))
	for id := 1; id <= 9; id++ {
		r, ok := resps[strconv.Itoa(id)]
		mcpReq(t, ok && r.Error == nil, "id %d missing or erred: %+v", id, r)
	}
	mcpReq(t, maxConc.Load() >= 4, "maxConc=%d, want >= 4", maxConc.Load())
	mcpReq(t, discoveries.Load() == 1, "discoveries=%d, want 1", discoveries.Load())
}

func TestMCPBridgeRediscoversOn401AndConnError(t *testing.T) {
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != "tok-new" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(mcp.CallResult{Content: []mcp.ContentBlock{{Type: "text", Text: "srv1-ok"}}})
	}))
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != "tok-2" {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		_ = json.NewEncoder(w).Encode(mcp.CallResult{Content: []mcp.ContentBlock{{Type: "text", Text: "srv2-ok"}}})
	}))
	defer srv2.Close()

	p1, p2 := serverPort(t, srv1), serverPort(t, srv2)
	var discoveries atomic.Int64
	b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
		switch discoveries.Add(1) {
		case 1:
			return &mcp.RuntimeInfo{Port: p1, Token: "tok-old"}, "", nil
		case 2:
			return &mcp.RuntimeInfo{Port: p1, Token: "tok-new"}, "", nil
		default:
			return &mcp.RuntimeInfo{Port: p2, Token: "tok-2"}, "", nil
		}
	}, nil)

	c1 := b.forwardToolCall("nex_swarm_status", map[string]any{"swarm_id": "swm-1"})
	mcpReq(t, !c1.IsError && len(c1.Content) == 1 && c1.Content[0].Text == "srv1-ok", "c1=%+v", c1)
	// Force a dial failure for the cursor read. An EOF on a pooled connection
	// would leave it unclear whether the sidecar advanced the cursor.
	b.httpClient.CloseIdleConnections()
	srv1.Close()

	c2 := b.forwardToolCall("nex_board_read", map[string]any{"swarm_id": "swm-1"})
	mcpReq(t, !c2.IsError && len(c2.Content) == 1 && c2.Content[0].Text == "srv2-ok", "c2=%+v", c2)
	mcpReq(t, discoveries.Load() == 3, "discoveries=%d, want 3", discoveries.Load())
}

func TestStdioMCPDispatch_NexWaitOrderingBarrier(t *testing.T) {
	var mu sync.Mutex
	var order []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Name string `json:"name"`
		}
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &body)
		switch body.Name {
		case "nex_board_post":
			time.Sleep(35 * time.Millisecond)
		case "nex_work_report":
			time.Sleep(15 * time.Millisecond)
		}
		mu.Lock()
		order = append(order, body.Name)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(mcp.CallResult{Content: []mcp.ContentBlock{{Type: "text", Text: body.Name}}})
	}))
	defer srv.Close()
	port := serverPort(t, srv)

	b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
		return &mcp.RuntimeInfo{Port: port, Token: "tok-wait"}, "", nil
	}, nil)

	var in bytes.Buffer
	for _, line := range []string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"nex_board_post","arguments":{"text":"hi"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"nex_work_report","arguments":{"task_name":"t1","content":"ok"}}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"nex_wait","arguments":{"swarm_id":"swm-1"}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"ping"}`,
	} {
		in.WriteString(line + "\n")
	}
	var out bytes.Buffer
	serveStdio(&in, &out, b)

	var toolRespIDs []string
	var count int
	for _, raw := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		var r rpcResponse
		mcpReq(t, json.Unmarshal([]byte(raw), &r) == nil && r.Error == nil, "resp=%q", raw)
		count++
		if id := strings.TrimSpace(string(r.ID)); id == "2" || id == "3" || id == "4" {
			toolRespIDs = append(toolRespIDs, id)
		}
	}
	mcpReq(t, count == 5 && len(toolRespIDs) == 3 && toolRespIDs[2] == "4", "count=%d toolRespIDs=%v", count, toolRespIDs)
	mcpReq(t, len(order) == 3 && order[2] == "nex_wait", "order=%v, want nex_wait last", order)
}

func TestComlinkProbe_ZeroLatencyFastBootWhenUnconfigured(t *testing.T) {
	t.Setenv("NECTERE_COMLINK_HANDSET", "")
	t.Setenv("NECTERE_COMLINK_STATE", "")
	t.Setenv(envMCPComlinkProbe, "")
	t.Setenv(comlinkbridge.EnvComlinkDualLane, "")
	var discoveries atomic.Int64
	b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
		discoveries.Add(1)
		return nil, "", fmt.Errorf("unexpected discover")
	}, func() (comlinkbridge.Config, bool) { return comlinkbridge.Config{}, false })

	start := time.Now()
	st := b.ProbeComlink(context.Background())
	mcpReq(t, time.Since(start) < 200*time.Millisecond, "probe took too long: %v", time.Since(start))
	mcpReq(t, !st.Configured && !st.SidecarReachable && st.Error == "" && !st.CheckedAt.IsZero(), "st=%+v", st)
	cached := b.LastComlinkProbe()
	mcpReq(t, cached != nil && !cached.Configured, "cached=%+v", cached)

	resps, _ := serveStdioRequests(t, b, mcpRPC(1, "initialize", map[string]any{}), mcpRPC(2, "tools/list", nil), mcpRPC(3, "nectere/comlink_probe", nil))
	initRes := rpcResultMap(t, resps["1"])
	caps, _ := initRes["capabilities"].(map[string]any)
	_, hasExp := caps["experimental"]
	probeRes := rpcResultMap(t, resps["3"])
	toolsRaw, _ := json.Marshal(rpcResultMap(t, resps["2"])["tools"])
	mcpReq(t, !hasExp && probeRes["configured"] == false && discoveries.Load() == 0 && strings.Contains(string(toolsRaw), "nex_federation_peers"), "unexpected network/cap: init=%v probe=%v", initRes, probeRes)
}

func TestComlinkProbe_ConfiguredQueriesSidecarCleanly(t *testing.T) {
	t.Setenv(envMCPComlinkProbe, "false")
	t.Setenv(comlinkbridge.EnvComlinkDualLane, "true")
	var probeHits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		probeHits.Add(1)
		mcpReq(t, r.URL.Path == "/api/mcp/call" && r.Header.Get("X-Sidecar-Token") == "tok-comlink", "bad comlink request")
		var body struct {
			Name string `json:"name"`
		}
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &body)
		mcpReq(t, body.Name == "nex_federation_peers", "tool=%q, want nex_federation_peers", body.Name)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"isError": false,
			"structuredContent": map[string]any{
				"configured": true, "self_number": "+15550100", "dual_lane_enabled": true,
				"outcomes_negotiated": true, "max_calls": 128, "count": 4, "eligible_count": 3,
			},
		})
	}))
	defer srv.Close()

	port := serverPort(t, srv)
	b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
		return &mcp.RuntimeInfo{Port: port, Token: "tok-comlink"}, "", nil
	}, func() (comlinkbridge.Config, bool) { return comlinkbridge.Config{MaxCalls: 128}, true })

	// initialize advertises comlink.fyi/bridge metadata with 0 sidecar hits when auto-probe is disabled.
	initResp, _ := serveStdioRequests(t, b, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{}})
	caps, _ := rpcResultMap(t, initResp["1"])["capabilities"].(map[string]any)
	exp, _ := caps["experimental"].(map[string]any)
	bridgeCap, _ := exp["comlink.fyi/bridge"].(map[string]any)
	mcpReq(t, probeHits.Load() == 0 && bridgeCap["configured"] == true && bridgeCap["dual_lane"] == true && bridgeCap["max_calls"] == float64(128), "hits=%d bridgeCap=%v", probeHits.Load(), bridgeCap)

	st := b.ProbeComlink(context.Background())
	mcpReq(t, probeHits.Load() == 1 && st.Configured && st.SidecarReachable && st.DualLane && st.MaxCalls == 128 && st.SelfNumber == "+15550100" && st.OutcomesNegotiated && st.PeerCount == 4 && st.EligibleCount == 3 && st.Error == "", "st=%+v", st)
	cached := b.LastComlinkProbe()
	mcpReq(t, cached != nil && cached.SidecarReachable && cached.MaxCalls == 128, "cached=%+v", cached)

	resps, _ := serveStdioRequests(t, b, map[string]any{"jsonrpc": "2.0", "id": 2, "method": "comlink/status"})
	statusRes := rpcResultMap(t, resps["2"])
	mcpReq(t, probeHits.Load() == 2 && statusRes["sidecar_reachable"] == true && statusRes["peer_count"] == float64(4), "statusRes=%v", statusRes)
}

func TestMCPResourcesAndEagerTools_ZeroSidecarDiscovery(t *testing.T) {
	t.Setenv("NECTERE_COMLINK_HANDSET", "")
	t.Setenv("NECTERE_COMLINK_STATE", "")
	var discoveries atomic.Int64
	b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
		discoveries.Add(1)
		t.Fatal("discover must not be called")
		return nil, "", nil
	}, nil)

	resps, count := serveStdioRequests(t, b,
		mcpRPC(1, "initialize", map[string]any{}),
		mcpRPC(2, "tools/list", nil),
		mcpRPC(3, "resources/list", nil),
		mcpRPC(4, "resources/read", map[string]any{"uri": mcp.MCPAppSwarmCardURI}),
		mcpRPC(5, "resources/read", map[string]any{"uri": mcp.MCPAppMeshCardURI}),
		mcpRPC(6, "resources/read", map[string]any{"uri": mcp.MCPAppProofCardURI}),
		mcpRPC(7, "resources/read", map[string]any{"uri": "ui://nectere/does-not-exist.html"}),
		mcpRPC(8, "resources/read", map[string]any{}),
	)
	mcpReq(t, count == 8 && discoveries.Load() == 0, "count=%d discoveries=%d", count, discoveries.Load())

	caps, _ := rpcResultMap(t, resps["1"])["capabilities"].(map[string]any)
	mcpReq(t, caps["resources"] != nil && caps["tools"] != nil, "caps=%v", caps)

	toolsRaw, _ := json.Marshal(rpcResultMap(t, resps["2"])["tools"])
	var tools []mcp.ToolDef
	mcpReq(t, json.Unmarshal(toolsRaw, &tools) == nil, "unmarshal tools")
	uiTools := map[string]string{}
	eager := map[string]bool{}
	for _, td := range tools {
		eager[td.Name] = true
		if ui, _ := td.Meta["ui"].(map[string]any); ui != nil {
			if uri, _ := ui["resourceUri"].(string); uri != "" {
				uiTools[td.Name] = uri
			}
		}
	}
	for _, reqName := range []string{"nex_swarm_status", "nex_work_report", "nex_board_read", "nex_wait", "nex_federation_peers"} {
		mcpReq(t, eager[reqName], "missing tool %s", reqName)
	}
	mcpReq(t, uiTools["nex_swarm_init"] == mcp.MCPAppSwarmCardURI && uiTools["nex_swarm_status"] == "" &&
		uiTools["nex_federation_peers"] == "" && uiTools["nex_proof_export"] == mcp.MCPAppProofCardURI, "uiTools=%v", uiTools)

	resListRaw, _ := json.Marshal(rpcResultMap(t, resps["3"])["resources"])
	var resList []mcp.ResourceDef
	mcpReq(t, json.Unmarshal(resListRaw, &resList) == nil && len(resList) == 2, "resList len=%d", len(resList))
	expectedListed := []string{mcp.MCPAppSwarmCardURI, mcp.MCPAppProofCardURI}
	for i, uri := range expectedListed {
		mcpReq(t, resList[i].URI == uri && resList[i].MimeType == mcp.MCPAppMimeType, "resList[%d]=%+v", i, resList[i])
	}
	for i, uri := range []string{mcp.MCPAppSwarmCardURI, mcp.MCPAppMeshCardURI, mcp.MCPAppProofCardURI} {
		cRaw, _ := json.Marshal(rpcResultMap(t, resps[strconv.Itoa(4+i)])["contents"])
		var contents []mcp.ResourceContent
		mcpReq(t, json.Unmarshal(cRaw, &contents) == nil && len(contents) == 1, "contents=%v", cRaw)
		c := contents[0]
		mcpReq(t, c.URI == uri && c.MimeType == mcp.MCPAppMimeType && len(c.Text) > 0 && len(c.Text) <= mcp.MCPAppMaxHTMLBytes && strings.Contains(c.Text, "ui/initialize"), "bad resource %s", uri)
		ui, _ := c.Meta["ui"].(map[string]any)
		mcpReq(t, ui["prefersBorder"] == true, "prefersBorder=%v", ui)
	}
	mcpReq(t, resps["7"].Error != nil && resps["7"].Error.Code == -32002, "unknown uri err=%+v", resps["7"].Error)
	mcpReq(t, resps["8"].Error != nil && resps["8"].Error.Code == -32602, "empty uri err=%+v", resps["8"].Error)
}

func TestMCPResourcesAndEagerTools_ConfiguredMeshIncludesUI(t *testing.T) {
	var discoveries atomic.Int64
	b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
		discoveries.Add(1)
		t.Fatal("discover must not be called")
		return nil, "", nil
	}, func() (comlinkbridge.Config, bool) {
		return comlinkbridge.Config{MaxCalls: 128}, true
	})

	resps, count := serveStdioRequests(t, b,
		mcpRPC(1, "initialize", map[string]any{}),
		mcpRPC(2, "tools/list", nil),
		mcpRPC(3, "resources/list", nil),
	)
	mcpReq(t, count == 3 && discoveries.Load() == 0, "count=%d discoveries=%d", count, discoveries.Load())

	toolsRaw, _ := json.Marshal(rpcResultMap(t, resps["2"])["tools"])
	var tools []mcp.ToolDef
	mcpReq(t, json.Unmarshal(toolsRaw, &tools) == nil, "unmarshal tools")
	uiTools := map[string]string{}
	for _, td := range tools {
		if ui, _ := td.Meta["ui"].(map[string]any); ui != nil {
			if uri, _ := ui["resourceUri"].(string); uri != "" {
				uiTools[td.Name] = uri
			}
		}
	}
	mcpReq(t, uiTools["nex_swarm_init"] == mcp.MCPAppSwarmCardURI && uiTools["nex_swarm_status"] == "" &&
		uiTools["nex_federation_peers"] == mcp.MCPAppMeshCardURI && uiTools["nex_proof_export"] == mcp.MCPAppProofCardURI, "uiTools=%v", uiTools)

	resListRaw, _ := json.Marshal(rpcResultMap(t, resps["3"])["resources"])
	var resList []mcp.ResourceDef
	mcpReq(t, json.Unmarshal(resListRaw, &resList) == nil && len(resList) == 3, "resList len=%d", len(resList))
	for i, uri := range []string{mcp.MCPAppSwarmCardURI, mcp.MCPAppMeshCardURI, mcp.MCPAppProofCardURI} {
		mcpReq(t, resList[i].URI == uri && resList[i].MimeType == mcp.MCPAppMimeType, "resList[%d]=%+v", i, resList[i])
	}
}

func TestShouldAutoStartDaemon_CursorAndInitializeUIExtension(t *testing.T) {
	for _, tc := range []struct {
		name       string
		autoDaemon string
		host       string
		want       bool
	}{
		{"host_cursor", "", "cursor", true},
		{"host_cursor_cli", "", "cursor-cli", true},
		{"host_cursor_agent", "", "cursor-agent", true},
		{"explicit_disable_overrides_cursor", "0", "cursor", false},
		{"explicit_enable_cursor", "1", "cursor", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(envMCPAutoDaemon, tc.autoDaemon)
			t.Setenv(envNectereHost, tc.host)
			mcpReq(t, shouldAutoStartDaemon() == tc.want, "shouldAutoStartDaemon() = %t, want %t", shouldAutoStartDaemon(), tc.want)
		})
	}

	t.Setenv(envMCPAutoDaemon, "")
	t.Setenv(envNectereHost, daemon.HostCursor)
	t.Setenv("PLUGIN_ROOT", "")
	t.Setenv("CURSOR_PLUGIN_ROOT", "/tmp/cursor-nectere-bundle")
	t.Setenv("NECTERE_DATA_DIR", "/tmp/cursor-nectere-data")

	var gotOpts daemon.Options
	b := newTestBridge(nil, func() (comlinkbridge.Config, bool) { return comlinkbridge.Config{}, false })
	b.ensureDaemon = func(_ context.Context, opts daemon.Options) (*mcp.RuntimeInfo, bool, error) {
		gotOpts = opts
		return &mcp.RuntimeInfo{Port: 54321, Token: "tok-cursor", Host: daemon.HostCursor}, true, nil
	}
	rt, err := b.ensureDaemonRunning()
	mcpReq(t, err == nil && rt != nil && rt.Host == daemon.HostCursor, "ensureDaemonRunning err=%v rt=%+v", err, rt)
	mcpReq(t, gotOpts.Host == daemon.HostCursor && gotOpts.PluginRoot == "/tmp/cursor-nectere-bundle" && gotOpts.DataDir == "/tmp/cursor-nectere-data", "gotOpts=%+v", gotOpts)

	resps, count := serveStdioRequests(t, b, mcpRPC(1, "initialize", map[string]any{}))
	mcpReq(t, count == 1, "count=%d want 1", count)
	initRes := rpcResultMap(t, resps["1"])
	caps, _ := initRes["capabilities"].(map[string]any)
	_, hasExp := caps["experimental"]
	mcpReq(t, !hasExp, "expected no experimental cap when Comlink unconfigured: %+v", caps)
	exts, _ := caps["extensions"].(map[string]any)
	uiExt, _ := exts["io.modelcontextprotocol/ui"].(map[string]any)
	mimes, _ := uiExt["mimeTypes"].([]any)
	mcpReq(t, len(mimes) == 1 && mimes[0] == mcp.MCPAppMimeType, "unexpected io.modelcontextprotocol/ui cap: %+v", caps)
}

func TestReadStdioFrame_BoundedAndPooled(t *testing.T) {
	// Frame larger than bufio.ReaderSize(16KiB) succeeds via pooled scratch buffer.
	bigPayload := `{"jsonrpc":"2.0","id":1,"method":"ping","params":"` + strings.Repeat("x", 24*1024) + `"}`
	br := bufio.NewReaderSize(strings.NewReader(bigPayload+"\n"), 16*1024)
	trimmed, release, err := readStdioFrame(br, 64*1024)
	mcpReq(t, err == nil && string(trimmed) == bigPayload, "big frame err=%v len=%d", err, len(trimmed))
	if release != nil {
		release()
	}

	// Oversized frame returns errFrameTooLarge without crashing and leaves next frame readable.
	oversized := strings.Repeat("z", 128) + "\n" + `{"jsonrpc":"2.0","id":2,"method":"ping"}` + "\n"
	br2 := bufio.NewReaderSize(strings.NewReader(oversized), 16)
	_, _, err = readStdioFrame(br2, 64)
	mcpReq(t, errors.Is(err, errFrameTooLarge), "want errFrameTooLarge, got %v", err)
	next, rel2, err := readStdioFrame(br2, 1024)
	mcpReq(t, err == nil && strings.Contains(string(next), `"method":"ping"`), "next frame err=%v got=%q", err, string(next))
	if rel2 != nil {
		rel2()
	}
}

func TestRegisterProfileHostAliases(t *testing.T) {
	p := modelprofile.PublicDefault()
	p.HostAliases["custom-mcp-cursor"] = harness.HostCursor
	p.HostAliases["auto"] = harness.HostAntigravity
	p.HostAliases[harness.HostAntigravity] = harness.HostCodex
	restore := modelprofile.SetActiveForTest(p)
	defer restore()

	registerProfileHostAliases()

	mcpReq(t, daemon.NormalizeHost("custom-mcp-cursor") == daemon.HostCursor, "daemon.NormalizeHost(custom-mcp-cursor)=%q", daemon.NormalizeHost("custom-mcp-cursor"))
	mcpReq(t, harness.NormalizeHost("custom-mcp-cursor") == harness.HostCursor, "harness.NormalizeHost(custom-mcp-cursor)=%q", harness.NormalizeHost("custom-mcp-cursor"))

	t.Setenv(envMCPAutoDaemon, "")
	t.Setenv(envNectereHost, "custom-mcp-cursor")
	mcpReq(t, shouldAutoStartDaemon(), "expected custom-mcp-cursor alias to enable auto-daemon")
}

func TestShouldAutoStartDaemon_ClaudeAndOpenCode(t *testing.T) {
	for _, tc := range []struct {
		name       string
		autoDaemon string
		host       string
		want       bool
	}{
		{"host_claude", "", "claude", true},
		{"host_claude_code", "", "claude-code", true},
		{"host_claude_cli", "", "claude-cli", true},
		{"host_opencode", "", "opencode", true},
		{"host_opencode_cli", "", "opencode-cli", true},
		{"explicit_disable_overrides_claude", "0", "claude", false},
		{"explicit_disable_overrides_opencode", "0", "opencode", false},
		{"explicit_enable_claude", "1", "claude", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(envMCPAutoDaemon, tc.autoDaemon)
			t.Setenv(envNectereHost, tc.host)
			mcpReq(t, shouldAutoStartDaemon() == tc.want, "shouldAutoStartDaemon() = %t, want %t", shouldAutoStartDaemon(), tc.want)
		})
	}

	// Verify ensureDaemonRunning forwards Host=claude and picks up CLAUDE_PLUGIN_ROOT + CLAUDE_PLUGIN_DATA.
	t.Setenv(envMCPAutoDaemon, "")
	t.Setenv(envNectereHost, daemon.HostClaude)
	t.Setenv("PLUGIN_ROOT", "")
	t.Setenv("CURSOR_PLUGIN_ROOT", "")
	t.Setenv("OPENCODE_NECTERE_ROOT", "")
	t.Setenv("CLAUDE_PLUGIN_ROOT", "/tmp/claude-nectere-bundle")
	t.Setenv("NECTERE_DATA_DIR", "")
	t.Setenv("CLAUDE_PLUGIN_DATA", "/tmp/claude-plugin-data")

	var gotOpts daemon.Options
	b := newTestBridge(nil, func() (comlinkbridge.Config, bool) { return comlinkbridge.Config{}, false })
	b.ensureDaemon = func(_ context.Context, opts daemon.Options) (*mcp.RuntimeInfo, bool, error) {
		gotOpts = opts
		return &mcp.RuntimeInfo{Port: 54322, Token: "tok-claude", Host: daemon.HostClaude}, true, nil
	}
	rt, err := b.ensureDaemonRunning()
	mcpReq(t, err == nil && rt != nil && rt.Host == daemon.HostClaude, "ensureDaemonRunning(claude) err=%v rt=%+v", err, rt)
	mcpReq(t, gotOpts.Host == daemon.HostClaude && gotOpts.PluginRoot == "/tmp/claude-nectere-bundle" && gotOpts.DataDir == "/tmp/claude-plugin-data", "gotOpts(claude)=%+v", gotOpts)

	// Verify ensureDaemonRunning forwards Host=opencode and picks up OPENCODE_NECTERE_ROOT without inheriting CLAUDE_PLUGIN_DATA.
	t.Setenv(envNectereHost, daemon.HostOpenCode)
	t.Setenv("CLAUDE_PLUGIN_ROOT", "")
	t.Setenv("OPENCODE_NECTERE_ROOT", "/tmp/opencode-nectere-bundle")
	b.ensureDaemon = func(_ context.Context, opts daemon.Options) (*mcp.RuntimeInfo, bool, error) {
		gotOpts = opts
		return &mcp.RuntimeInfo{Port: 54323, Token: "tok-opencode", Host: daemon.HostOpenCode}, true, nil
	}
	rt, err = b.ensureDaemonRunning()
	mcpReq(t, err == nil && rt != nil && rt.Host == daemon.HostOpenCode, "ensureDaemonRunning(opencode) err=%v rt=%+v", err, rt)
	mcpReq(t, gotOpts.Host == daemon.HostOpenCode && gotOpts.PluginRoot == "/tmp/opencode-nectere-bundle" && gotOpts.DataDir == "", "gotOpts(opencode)=%+v", gotOpts)

	// Auto mode (NECTERE_HOST="" or "auto") with CLAUDE_PLUGIN_DATA sets opts.Host=claude
	// and prioritizes CLAUDE_PLUGIN_ROOT ahead of stale CURSOR_PLUGIN_ROOT.
	for _, rawHost := range []string{"", daemon.HostAuto, "default"} {
		t.Setenv(envNectereHost, rawHost)
		t.Setenv("PLUGIN_ROOT", "")
		t.Setenv("NECTERE_DATA_DIR", "")
		t.Setenv("CURSOR_PLUGIN_ROOT", "/tmp/stale-cursor-root")
		t.Setenv("CLAUDE_PLUGIN_ROOT", "/tmp/claude-auto-root")
		t.Setenv("CLAUDE_PLUGIN_DATA", "/tmp/claude-auto-data")
		t.Setenv("OPENCODE_NECTERE_ROOT", "")
		b.ensureDaemon = func(_ context.Context, opts daemon.Options) (*mcp.RuntimeInfo, bool, error) {
			gotOpts = opts
			return &mcp.RuntimeInfo{Port: 54324, Token: "tok-claude-auto", Host: daemon.HostClaude}, true, nil
		}
		rt, err = b.ensureDaemonRunning()
		mcpReq(t, err == nil && rt != nil && rt.Host == daemon.HostClaude, "ensureDaemonRunning(auto=%q) err=%v rt=%+v", rawHost, err, rt)
		mcpReq(t, gotOpts.Host == daemon.HostClaude && gotOpts.DataDir == "/tmp/claude-auto-data" && gotOpts.PluginRoot == "/tmp/claude-auto-root",
			"auto=%q gotOpts=%+v", rawHost, gotOpts)
	}
}

func TestForwardToolPayload_InvalidatesAndRetriesOnCallerIdentityRejection(t *testing.T) {
	wrongSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"isError":true,"content":[{"type":"text","text":"Error: caller identity verification failed: nectere mcp: invalid caller identity signature"}]}`)
	}))
	defer wrongSrv.Close()

	rightSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"isError":false,"content":[{"type":"text","text":"ok-from-right-daemon"}]}`)
	}))
	defer rightSrv.Close()

	var discoveries atomic.Int64
	b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
		if discoveries.Add(1) == 1 {
			return &mcp.RuntimeInfo{Port: serverPort(t, wrongSrv), Token: "wrong"}, "/tmp/wrong/runtime.json", nil
		}
		return &mcp.RuntimeInfo{Port: serverPort(t, rightSrv), Token: "right"}, "/tmp/right/runtime.json", nil
	}, func() (comlinkbridge.Config, bool) { return comlinkbridge.Config{}, false })

	res := b.forwardToolCall("nex_federation_peers", map[string]any{})
	mcpReq(t, !res.IsError && len(res.Content) == 1 && res.Content[0].Text == "ok-from-right-daemon",
		"expected invalidation + retry onto right daemon, got %+v (discoveries=%d)", res, discoveries.Load())
	mcpReq(t, discoveries.Load() == 2, "expected 2 runtime discoveries, got %d", discoveries.Load())
}

func TestServeStdio_PerCallerWaitBarrierIsolation(t *testing.T) {
	verifyStarted := make(chan struct{})
	releaseVerify := make(chan struct{})
	waitBDone := make(chan struct{})
	var mu sync.Mutex
	var order []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Name      string `json:"name"`
			Arguments struct {
				Conv string `json:"_caller_conv_id"`
			} `json:"arguments"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Name == "nex_verify_run" && body.Arguments.Conv == "conv-a" {
			close(verifyStarted)
			<-releaseVerify
		}
		mu.Lock()
		order = append(order, body.Arguments.Conv+":"+body.Name)
		mu.Unlock()
		if body.Name == "nex_wait" && body.Arguments.Conv == "conv-b" {
			close(waitBDone)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(mcp.CallResult{Content: []mcp.ContentBlock{{Type: "text", Text: "ok"}}})
	}))
	defer srv.Close()

	b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
		return &mcp.RuntimeInfo{Port: serverPort(t, srv), Token: "tok-iso"}, "", nil
	}, nil)

	pr, pw := io.Pipe()
	var out bytes.Buffer
	done := make(chan struct{})
	go func() {
		defer close(done)
		serveStdio(pr, &out, b)
	}()

	send := func(line string) {
		_, _ = io.WriteString(pw, line+"\n")
	}
	send(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"nex_verify_run","arguments":{"_caller_conv_id":"conv-a"}}}`)
	<-verifyStarted
	send(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"nex_wait","arguments":{"_caller_conv_id":"conv-a"}}}`)
	send(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"nex_wait","arguments":{"_caller_conv_id":"conv-b"}}}`)

	select {
	case <-waitBDone:
	case <-time.After(2 * time.Second):
		close(releaseVerify)
		_ = pw.Close()
		<-done
		t.Fatal("conv-b nex_wait was blocked by conv-a's in-flight nex_verify_run")
	}
	close(releaseVerify)
	_ = pw.Close()
	<-done

	mu.Lock()
	got := append([]string(nil), order...)
	mu.Unlock()
	mcpReq(t, len(got) == 3 && got[0] == "conv-b:nex_wait" && got[1] == "conv-a:nex_verify_run" && got[2] == "conv-a:nex_wait",
		"unexpected dispatch order=%v", got)
}

func TestServeStdio_NotificationsCancelledAbortsQueuedWait(t *testing.T) {
	verifyStarted := make(chan struct{})
	releaseVerify := make(chan struct{})
	var waitCalled atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Name string `json:"name"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Name == "nex_verify_run" {
			close(verifyStarted)
			<-releaseVerify
		} else if body.Name == "nex_wait" {
			waitCalled.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(mcp.CallResult{Content: []mcp.ContentBlock{{Type: "text", Text: "ok"}}})
	}))
	defer srv.Close()

	b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
		return &mcp.RuntimeInfo{Port: serverPort(t, srv), Token: "tok-cancel"}, "", nil
	}, nil)

	pr, pw := io.Pipe()
	var out bytes.Buffer
	done := make(chan struct{})
	go func() {
		defer close(done)
		serveStdio(pr, &out, b)
	}()

	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"nex_verify_run","arguments":{"_caller_conv_id":"conv-a"}}}`+"\n")
	<-verifyStarted
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"nex_wait","arguments":{"_caller_conv_id":"conv-a"}}}`+"\n")
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":11,"reason":"client killed"}}`+"\n")
	// Send a synchronous ping so we know notifications/cancelled has been processed by the reader loop.
	_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":12,"method":"ping"}`+"\n")
	time.Sleep(50 * time.Millisecond)
	close(releaseVerify)
	_ = pw.Close()
	<-done

	mcpReq(t, waitCalled.Load() == 0, "canceled queued nex_wait must never reach sidecar; waitCalled=%d", waitCalled.Load())
	mcpReq(t, !strings.Contains(out.String(), `"id":11`), "canceled request must not emit a response: %s", out.String())
}

func TestStdioBridge_MCPProfileAndToolsListChanged(t *testing.T) {
	t.Setenv(mcp.EnvMCPProfile, mcp.MCPProfileVerifier)
	b := newTestBridge(nil, nil)

	initResp := b.handleRequest(rpcRequest{JSONRPC: "2.0", ID: json.RawMessage("1"), Method: "initialize"})
	resMap, ok := initResp.Result.(map[string]any)
	mcpReq(t, ok, "initialize result not map: %T", initResp.Result)
	info, ok := resMap["serverInfo"].(map[string]any)
	mcpReq(t, ok && info["version"] == activeconv.BinaryVersion, "wrong server version: %v", info)
	caps := resMap["capabilities"].(map[string]any)
	toolsCap := caps["tools"].(map[string]any)
	mcpReq(t, toolsCap["listChanged"] == true, "expected capabilities.tools.listChanged=true, got %v", toolsCap["listChanged"])

	listResp := b.handleRequest(rpcRequest{JSONRPC: "2.0", ID: json.RawMessage("2"), Method: "tools/list"})
	rawList, ok := listResp.Result.(json.RawMessage)
	mcpReq(t, ok, "tools/list result not json.RawMessage: %T", listResp.Result)
	var parsed struct {
		Tools []mcp.ToolDef `json:"tools"`
	}
	mcpReq(t, json.Unmarshal(rawList, &parsed) == nil, "unmarshal tools/list failed")
	mcpReq(t, len(parsed.Tools) == len(mcp.ToolDefinitionsForProfile(mcp.MCPProfileVerifier)),
		"verifier profile tools count = %d, want %d", len(parsed.Tools), len(mcp.ToolDefinitionsForProfile(mcp.MCPProfileVerifier)))
	for _, td := range parsed.Tools {
		mcpReq(t, td.Name != "nex_work_report" && td.Name != "nex_swarm_init", "verifier profile leaked tool %q", td.Name)
	}

	// Verify SetMCPProfile emits notifications/tools/list_changed over stdio.
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	linesCh := make(chan string, 16)
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		br := bufio.NewReader(outR)
		for {
			line, err := br.ReadString('\n')
			if line != "" {
				linesCh <- line
			}
			if err != nil {
				return
			}
		}
	}()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer outW.Close()
		serveStdio(inR, outW, b)
	}()

	// Synchronize on a ping reply so serveStdio has registered notifyFn cleanly.
	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":3,"method":"ping"}`+"\n")
	var wireBuf strings.Builder
	select {
	case pingLine := <-linesCh:
		wireBuf.WriteString(pingLine)
		mcpReq(t, strings.Contains(pingLine, `"id":3`), "expected ping reply, got %q", pingLine)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ping reply")
	}

	changed := b.SetMCPProfile(mcp.MCPProfileWorker)
	mcpReq(t, changed, "expected SetMCPProfile(worker) to report changed=true")
	_, _ = io.WriteString(inW, `{"jsonrpc":"2.0","id":4,"method":"tools/list"}`+"\n")
	_ = inW.Close()
	<-done
	<-readDone
	close(linesCh)
	for line := range linesCh {
		wireBuf.WriteString(line)
	}

	wire := wireBuf.String()
	mcpReq(t, strings.Contains(wire, `"method":"notifications/tools/list_changed"`), "expected notifications/tools/list_changed in stdio output: %s", wire)
	mcpReq(t, strings.Contains(wire, `"nex_work_report"`), "expected worker profile tool nex_work_report after profile switch")
}
