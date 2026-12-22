package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func newMCPTestServer(t *testing.T, withSwarms bool, mods ...func(*Config)) *serverTestHarness {
	t.Helper()
	h := newServerTestHarness(t, withSwarms, mods...)
	h.Srv.RegisterDriverAndMCPRoutes(h.Srv.mux)
	return h
}

func doMCPReq(t *testing.T, url string, method string, headers map[string]string, body any) (*http.Response, []byte) {
	t.Helper()
	var rdr io.Reader
	switch v := body.(type) {
	case nil:
	case string:
		rdr = strings.NewReader(v)
	case []byte:
		rdr = bytes.NewReader(v)
	default:
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, rdr)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, raw
}

func TestMCPHTTP_AuthAndOriginProtection(t *testing.T) {
	h := newMCPTestServer(t, false, func(c *Config) {
		c.LS = &tkStubLS{}
		c.Token = "sidecar-secret-mcp"
		c.MCP = &mcp.Executor{LS: c.LS, Token: c.Token}
	})
	ts := mustLiveServer(t, h.Handler)
	mcpURL := ts.URL + "/mcp"

	// Unauthenticated requests must fail closed with 401 + WWW-Authenticate.
	for _, method := range []string{http.MethodPost, http.MethodGet, http.MethodDelete} {
		resp, _ := doMCPReq(t, mcpURL, method, nil, nil)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("unauth %s /mcp status=%d, want 401", method, resp.StatusCode)
		}
		if !strings.Contains(resp.Header.Get("WWW-Authenticate"), "Bearer") {
			t.Fatalf("unauth %s /mcp missing WWW-Authenticate header: %q", method, resp.Header.Get("WWW-Authenticate"))
		}
	}

	// Non-loopback Origin must be rejected with 403 even with valid token.
	for _, badOrigin := range []string{"https://evil.example.com", "http://192.168.1.5:3000", "null", "file://localhost"} {
		resp, _ := doMCPReq(t, mcpURL, http.MethodPost, map[string]string{
			"X-Sidecar-Token": h.Token,
			"Origin":          badOrigin,
		}, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"})
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("Origin %q got %d, want 403", badOrigin, resp.StatusCode)
		}
	}

	// Valid loopback Origin succeeds and returns CORS allow header.
	for _, goodOrigin := range []string{"http://127.0.0.1:4123", "http://localhost:8080", "http://[::1]:9000"} {
		optResp, _ := doMCPReq(t, mcpURL, http.MethodOptions, map[string]string{"Origin": goodOrigin}, nil)
		if optResp.StatusCode != http.StatusNoContent || optResp.Header.Get("Access-Control-Allow-Origin") != goodOrigin {
			t.Fatalf("OPTIONS Origin %q status=%d acao=%q", goodOrigin, optResp.StatusCode, optResp.Header.Get("Access-Control-Allow-Origin"))
		}
		postResp, raw := doMCPReq(t, mcpURL, http.MethodPost, map[string]string{
			"Authorization": "Bearer " + h.Token,
			"Origin":        goodOrigin,
		}, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"})
		if postResp.StatusCode != http.StatusOK || postResp.Header.Get("Access-Control-Allow-Origin") != goodOrigin {
			t.Fatalf("POST Origin %q status=%d body=%s", goodOrigin, postResp.StatusCode, raw)
		}
	}

	// Unsupported HTTP method returns 405 Method Not Allowed.
	putResp, _ := doMCPReq(t, mcpURL, http.MethodPut, map[string]string{"X-Sidecar-Token": h.Token}, "{}")
	if putResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("PUT /mcp status=%d, want 405", putResp.StatusCode)
	}
}

func TestMCPHTTP_StreamableSessionToolsResourcesSSEAndDelete(t *testing.T) {
	h := newMCPTestServer(t, true, func(c *Config) {
		c.LS = &tkStubLS{}
		c.Token = "sidecar-tok-streamable"
		c.MCP = &mcp.Executor{LS: c.LS, Token: c.Token, AllowUnverified: true}
	})
	ts := mustLiveServer(t, h.Handler)
	mcpURL := ts.URL + "/mcp"
	hdrs := map[string]string{"X-Sidecar-Token": h.Token}

	// 1. Initialize creates a session and returns MCP-Protocol-Version + Mcp-Session-Id.
	initResp, initRaw := doMCPReq(t, mcpURL, http.MethodPost, hdrs, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": "2025-03-26"},
	})
	if initResp.StatusCode != http.StatusOK {
		t.Fatalf("initialize status=%d body=%s", initResp.StatusCode, initRaw)
	}
	sid := initResp.Header.Get("Mcp-Session-Id")
	if sid == "" || initResp.Header.Get("MCP-Protocol-Version") != "2025-03-26" {
		t.Fatalf("missing session/protocol headers: sid=%q proto=%q", sid, initResp.Header.Get("MCP-Protocol-Version"))
	}
	var rpcInit mcpRPCResponse
	if err := json.Unmarshal(initRaw, &rpcInit); err != nil || rpcInit.Error != nil {
		t.Fatalf("decode initialize failed: err=%v resp=%+v", err, rpcInit)
	}
	result, _ := rpcInit.Result.(map[string]any)
	info, _ := result["serverInfo"].(map[string]any)
	if info["version"] != activeconv.BinaryVersion {
		t.Fatalf("wrong server version: %v", info)
	}

	sessHdrs := map[string]string{"X-Sidecar-Token": h.Token, "Mcp-Session-Id": sid}

	// 2. Notification produces 202 Accepted with empty body.
	notifResp, notifRaw := doMCPReq(t, mcpURL, http.MethodPost, sessHdrs, map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/initialized",
	})
	if notifResp.StatusCode != http.StatusAccepted || len(bytes.TrimSpace(notifRaw)) != 0 {
		t.Fatalf("notification status=%d body=%q, want 202 empty", notifResp.StatusCode, notifRaw)
	}

	// 3. tools/list returns all 29 tools; resources/list & resources/read serve MCP Apps.
	_, toolsRaw := doMCPReq(t, mcpURL, http.MethodPost, sessHdrs, map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
	var toolsOut struct {
		Result struct {
			Tools []mcp.ToolDef `json:"tools"`
		} `json:"result"`
		Error *mcpRPCError `json:"error"`
	}
	if err := json.Unmarshal(toolsRaw, &toolsOut); err != nil || toolsOut.Error != nil || len(toolsOut.Result.Tools) != len(mcp.AppToolDefinitions()) {
		t.Fatalf("tools/list mismatch: err=%v rpcErr=%+v count=%d", err, toolsOut.Error, len(toolsOut.Result.Tools))
	}

	_, resListRaw := doMCPReq(t, mcpURL, http.MethodPost, sessHdrs, map[string]any{"jsonrpc": "2.0", "id": 3, "method": "resources/list"})
	if !strings.Contains(string(resListRaw), mcp.MCPAppSwarmCardURI) {
		t.Fatalf("resources/list missing swarm card: %s", resListRaw)
	}
	_, resReadRaw := doMCPReq(t, mcpURL, http.MethodPost, sessHdrs, map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "resources/read", "params": map[string]any{"uri": mcp.MCPAppSwarmCardURI},
	})
	if !strings.Contains(string(resReadRaw), "text/html;profile=mcp-app") {
		t.Fatalf("resources/read missing HTML content: %s", resReadRaw)
	}
	_, resMissRaw := doMCPReq(t, mcpURL, http.MethodPost, sessHdrs, map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "resources/read", "params": map[string]any{"uri": "ui://nectere/missing.html"},
	})
	if !strings.Contains(string(resMissRaw), "-32002") {
		t.Fatalf("missing resource expected -32002, got %s", resMissRaw)
	}

	// 4. Batch request with notification + tools/call + Accept: text/event-stream formatting.
	ssePostHdrs := map[string]string{
		"X-Sidecar-Token": h.Token,
		"Mcp-Session-Id":  sid,
		"Accept":          "text/event-stream",
	}
	ssePostResp, ssePostRaw := doMCPReq(t, mcpURL, http.MethodPost, ssePostHdrs, []any{
		map[string]any{"jsonrpc": "2.0", "method": "notifications/ping"},
		map[string]any{"jsonrpc": "2.0", "id": 6, "method": "ping"},
		map[string]any{"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": map[string]any{
			"name": "nex_swarm_init",
			"arguments": map[string]any{
				"title":          "MCP HTTP Swarm",
				"goal":           "Verify Streamable HTTP tools/call",
				"caller_conv_id": "conv-http-coord",
			},
		}},
	})
	if ssePostResp.StatusCode != http.StatusOK || !strings.Contains(ssePostResp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("SSE POST status=%d ct=%q body=%s", ssePostResp.StatusCode, ssePostResp.Header.Get("Content-Type"), ssePostRaw)
	}
	if !strings.Contains(string(ssePostRaw), "event: message\ndata:") || !strings.Contains(string(ssePostRaw), `"MCP HTTP Swarm"`) {
		t.Fatalf("SSE POST payload unexpected: %s", ssePostRaw)
	}

	// 5. GET /mcp rejects Accept: application/json with 406.
	badGetResp, _ := doMCPReq(t, mcpURL, http.MethodGet, map[string]string{
		"X-Sidecar-Token": h.Token, "Mcp-Session-Id": sid, "Accept": "application/json",
	}, nil)
	if badGetResp.StatusCode != http.StatusNotAcceptable {
		t.Fatalf("GET /mcp Accept=application/json status=%d, want 406", badGetResp.StatusCode)
	}

	// 6. GET /mcp opens SSE stream and terminates promptly when DELETE /mcp deletes the session.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	getReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, mcpURL, nil)
	getReq.Header.Set("X-Sidecar-Token", h.Token)
	getReq.Header.Set("Mcp-Session-Id", sid)
	getReq.Header.Set("Accept", "text/event-stream")
	getResp, err := http.DefaultClient.Do(getReq)
	if err != nil {
		t.Fatalf("GET /mcp: %v", err)
	}
	if getResp.StatusCode != http.StatusOK || !strings.Contains(getResp.Header.Get("Content-Type"), "text/event-stream") {
		getResp.Body.Close()
		t.Fatalf("GET /mcp status=%d ct=%q", getResp.StatusCode, getResp.Header.Get("Content-Type"))
	}
	br := bufio.NewReader(getResp.Body)
	if line, err := br.ReadString('\n'); err != nil || !strings.HasPrefix(line, ": connected") {
		getResp.Body.Close()
		t.Fatalf("GET /mcp expected : connected, got %q err=%v", line, err)
	}

	// DELETE without header -> 400.
	delBad, _ := doMCPReq(t, mcpURL, http.MethodDelete, hdrs, nil)
	if delBad.StatusCode != http.StatusBadRequest {
		t.Fatalf("DELETE /mcp without header status=%d, want 400", delBad.StatusCode)
	}

	// DELETE valid session -> 200 and closes GET stream.
	delResp, delRaw := doMCPReq(t, mcpURL, http.MethodDelete, sessHdrs, nil)
	if delResp.StatusCode != http.StatusOK || !strings.Contains(string(delRaw), `"closed":true`) {
		getResp.Body.Close()
		t.Fatalf("DELETE /mcp status=%d body=%s", delResp.StatusCode, delRaw)
	}
	streamDone := make(chan error, 1)
	go func() {
		_, rerr := io.ReadAll(br)
		getResp.Body.Close()
		streamDone <- rerr
	}()
	select {
	case <-streamDone:
	case <-time.After(2 * time.Second):
		t.Fatal("GET /mcp stream did not close after DELETE /mcp")
	}

	// Subsequent request using deleted session returns 404.
	afterDelResp, _ := doMCPReq(t, mcpURL, http.MethodPost, sessHdrs, map[string]any{"jsonrpc": "2.0", "id": 8, "method": "ping"})
	if afterDelResp.StatusCode != http.StatusNotFound {
		t.Fatalf("POST after DELETE status=%d, want 404", afterDelResp.StatusCode)
	}
}

func TestMCPHTTP_ExecAuthBearerIdentityScopingAndConcurrency(t *testing.T) {
	const hmacKey = "mcp-http-execauth-secret-0123456789abcdef"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("execauth.NewIssuer: %v", err)
	}
	h := newMCPTestServer(t, true, func(c *Config) {
		c.LS = &tkStubLS{idle: true}
		c.Token = "sidecar-admin-tok"
		c.HMACKey = hmacKey
		c.MCP = &mcp.Executor{LS: c.LS, Token: c.Token, HMACKey: hmacKey, ExecAuth: iss}
	})
	h.Swarms.SetExecAuthIssuer(iss)

	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Codex ExecAuth MCP HTTP",
		GoalPurpose:       "Verify Streamable HTTP /mcp with member-scoped execauth bearer tokens",
		CoordinatorConvID: "conv-exec-coord",
	})
	_, err = h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-exec-coord",
		Name:         "t_exec_1",
		Purpose:      "Exec task",
	})
	srvMust(t, err)
	tryV(h.Swarms.SpawnMembersMixed(context.Background(), swarm.SpawnMembersMixedRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-exec-coord",
		Members: []swarm.SpawnMemberRequest{
			{Name: "w1", Role: swarm.RoleWorker, Model: "flash-next", Brief: "Worker 1", StartParked: true},
			{Name: "v1", Role: swarm.RoleVerifier, Model: "pro-next", Brief: "Verifier 1", StartParked: true},
		},
	}))(t, "SpawnMembersMixed")

	curSnap, ok := h.Swarms.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatalf("GetSwarm(%s) failed", snap.SwarmID)
	}
	w1Tok := mintExecTokenForTestMember(t, iss, curSnap, "w1")
	v1Tok := mintExecTokenForTestMember(t, iss, curSnap, "v1")

	ts := mustLiveServer(t, h.Handler)
	mcpURL := ts.URL + "/mcp"

	// 1. Initialize with Authorization: Bearer <exec token> binds session ownership to w1.
	w1Hdrs := map[string]string{"Authorization": "Bearer " + w1Tok}
	initResp, initRaw := doMCPReq(t, mcpURL, http.MethodPost, w1Hdrs, map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "initialize",
	})
	if initResp.StatusCode != http.StatusOK {
		t.Fatalf("exec initialize status=%d body=%s", initResp.StatusCode, initRaw)
	}
	w1SID := initResp.Header.Get("Mcp-Session-Id")
	if w1SID == "" {
		t.Fatalf("missing Mcp-Session-Id for execauth initialize")
	}

	// Cross-member session access/delete by v1 must fail closed with 403.
	v1CrossResp, _ := doMCPReq(t, mcpURL, http.MethodDelete, map[string]string{
		"Authorization":  "Bearer " + v1Tok,
		"Mcp-Session-Id": w1SID,
	}, nil)
	if v1CrossResp.StatusCode != http.StatusForbidden {
		t.Fatalf("v1 deleting w1 session got %d, want 403", v1CrossResp.StatusCode)
	}

	// 2. tools/call without _caller_exec_token in JSON args auto-binds w1's bearer token!
	claimResp, claimRaw := doMCPReq(t, mcpURL, http.MethodPost, map[string]string{
		"Authorization":  "Bearer " + w1Tok,
		"Mcp-Session-Id": w1SID,
	}, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "nex_task_claim",
			"arguments": map[string]any{"task_name": "t_exec_1"},
		},
	})
	if claimResp.StatusCode != http.StatusOK {
		t.Fatalf("exec claim status=%d body=%s", claimResp.StatusCode, claimRaw)
	}
	var rpcClaim struct {
		Result mcp.CallResult `json:"result"`
		Error  *mcpRPCError   `json:"error"`
	}
	if err := json.Unmarshal(claimRaw, &rpcClaim); err != nil || rpcClaim.Error != nil || rpcClaim.Result.IsError {
		t.Fatalf("exec claim failed: err=%v rpcErr=%+v callRes=%+v", err, rpcClaim.Error, rpcClaim.Result)
	}
	afterClaim, _ := h.Swarms.GetSwarm(snap.SwarmID)
	if afterClaim.Tasks["t_exec_1"].Assignee != "w1" {
		t.Fatalf("expected task assigned to w1, got %q", afterClaim.Tasks["t_exec_1"].Assignee)
	}

	// 3. Smuggling a different _caller_exec_token in arguments is rejected with 403.
	smuggleResp, smuggleRaw := doMCPReq(t, mcpURL, http.MethodPost, w1Hdrs, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "nex_board_post",
			"arguments": map[string]any{
				"text":               "spoof",
				"_caller_exec_token": v1Tok,
			},
		},
	})
	if smuggleResp.StatusCode != http.StatusForbidden || !strings.Contains(string(smuggleRaw), "mismatch") {
		t.Fatalf("token smuggling got status=%d body=%s, want 403 mismatch", smuggleResp.StatusCode, smuggleRaw)
	}

	// 4. Cross-swarm targeting fails closed inside Executor.
	crossResp, crossRaw := doMCPReq(t, mcpURL, http.MethodPost, w1Hdrs, map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "nex_swarm_status",
			"arguments": map[string]any{"swarm_id": "swm-other-swarm"},
		},
	})
	if crossResp.StatusCode != http.StatusOK || !strings.Contains(string(crossRaw), "scope mismatch") {
		t.Fatalf("cross-swarm status=%d body=%s", crossResp.StatusCode, crossRaw)
	}

	// 5. Conflicting exec header + sidecar token fails closed (401).
	conflictResp, _ := doMCPReq(t, mcpURL, http.MethodPost, map[string]string{
		"X-Sidecar-Token":        h.Token,
		execauth.HeaderExecToken: "nexexec1.invalid.sig",
	}, map[string]any{"jsonrpc": "2.0", "id": 5, "method": "ping"})
	if conflictResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("malformed X-Nectere-Exec-Token with sidecar token got %d, want 401", conflictResp.StatusCode)
	}

	// 6. Concurrent /mcp tools/call traffic passes cleanly under -race.
	var okCount atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			r, b := doMCPReq(t, mcpURL, http.MethodPost, w1Hdrs, map[string]any{
				"jsonrpc": "2.0",
				"id":      100 + idx,
				"method":  "tools/call",
				"params": map[string]any{
					"name":      "nex_swarm_status",
					"arguments": map[string]any{},
				},
			})
			if r.StatusCode == http.StatusOK && !strings.Contains(string(b), `"isError":true`) {
				okCount.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if okCount.Load() != 8 {
		t.Fatalf("concurrent /mcp tools/call okCount=%d, want 8", okCount.Load())
	}

	// Revoking member token rejects subsequent /mcp calls with 401.
	iss.RevokeMember(snap.SwarmID, "w1")
	revResp, _ := doMCPReq(t, mcpURL, http.MethodPost, w1Hdrs, map[string]any{"jsonrpc": "2.0", "id": 9, "method": "ping"})
	if revResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked exec token got %d, want 401", revResp.StatusCode)
	}

	// Verify httptest.NewRequest default Host (example.com) without Origin header still succeeds.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":10,"method":"ping"}`))
	req.Header.Set("X-Sidecar-Token", h.Token)
	h.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("recorder POST /mcp without Origin got %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestMCPHTTP_SignedMemberHeadersAuthenticateAndBindCaller(t *testing.T) {
	const hmacKey = "test-hmac-key-for-member-header-auth"
	h := newMCPTestServer(t, true, func(c *Config) {
		c.HMACKey = hmacKey
		c.MCP = &mcp.Executor{Token: c.Token, HMACKey: hmacKey}
	})
	ts := httptest.NewServer(h.Handler)
	defer ts.Close()
	mcpURL := ts.URL + "/mcp"

	snap, err := h.Swarms.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		CoordinatorConvID: "conv-coord-hdr",
		Title:             "Codex Member Header Auth",
		GoalPurpose:       "Verify signed X-Nectere-Member headers on /mcp",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	if _, err := h.Swarms.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-hdr",
		Name:         "codex-w1",
		Role:         swarm.RoleWorker,
		Brief:        "Execute via Streamable HTTP MCP",
		StartParked:  true,
	}); err != nil {
		t.Fatalf("SpawnMember: %v", err)
	}

	// The member-header signature is made with the daemon HMAC key.
	signKey := hmacKey
	validSig := activeconv.SignCaller(signKey, snap.SwarmID+":codex-w1", 0, "mcp_member_header")
	goodHdrs := map[string]string{
		"X-Sidecar-Token":      h.Token,
		"X-Nectere-Swarm-ID":   snap.SwarmID,
		"X-Nectere-Member":     "codex-w1",
		"X-Nectere-Member-Sig": validSig,
	}

	// SECURITY REGRESSION: the sidecar token must NOT be accepted as a
	// member-header signing key. The sidecar token is a bearer credential
	// handed to every worker, so accepting it here let any worker mint a
	// valid signature for ANY member of the swarm -- the vector used to file
	// 23 witness approvals under the coordinator's identity on swarm
	// swm-20261214-031656-85cdbb24.
	sidecarSig := activeconv.SignCaller(h.Token, snap.SwarmID+":codex-w1", 0, "mcp_member_header")
	sidecarHdrs := map[string]string{
		"X-Sidecar-Token":      h.Token,
		"X-Nectere-Swarm-ID":   snap.SwarmID,
		"X-Nectere-Member":     "codex-w1",
		"X-Nectere-Member-Sig": sidecarSig,
	}
	sidecarResp, _ := doMCPReq(t, mcpURL, http.MethodPost, sidecarHdrs, map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "ping",
	})
	if sidecarResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("sidecar-token-signed member header got %d, want 401", sidecarResp.StatusCode)
	}

	// Forged member signature must fail closed with 401.
	badHdrs := map[string]string{
		"X-Sidecar-Token":      h.Token,
		"X-Nectere-Swarm-ID":   snap.SwarmID,
		"X-Nectere-Member":     "codex-w1",
		"X-Nectere-Member-Sig": "deadbeef",
	}
	badResp, _ := doMCPReq(t, mcpURL, http.MethodPost, badHdrs, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"})
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("forged member sig got %d, want 401", badResp.StatusCode)
	}

	// Valid signed member headers bind codex-w1 identity on tools/call with zero hooks.
	postResp, postBody := doMCPReq(t, mcpURL, http.MethodPost, goodHdrs, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "nex_board_post",
			"arguments": map[string]any{"text": "hello from codex-w1 over /mcp"},
		},
	})
	if postResp.StatusCode != http.StatusOK || strings.Contains(string(postBody), `"isError":true`) || strings.Contains(string(postBody), `"error":`) {
		t.Fatalf("valid member header tools/call failed: status=%d body=%s", postResp.StatusCode, string(postBody))
	}
	entries, _, err := h.Swarms.ReadBoard(snap.SwarmID, "", 0, "", "", "", 50)
	if err != nil {
		t.Fatalf("ReadBoard: %v", err)
	}
	foundByMember := false
	for _, e := range entries {
		if e.Author == "codex-w1" && strings.Contains(e.Text, "hello from codex-w1 over /mcp") {
			foundByMember = true
			break
		}
	}
	if !foundByMember {
		t.Fatalf("expected board post authored by codex-w1, entries=%+v", entries)
	}

	// Spoofing a different _caller_conv_id must fail closed with 403.
	spoofResp, _ := doMCPReq(t, mcpURL, http.MethodPost, goodHdrs, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "nex_board_post",
			"arguments": map[string]any{
				"text":                     "spoof",
				activeconv.CallerConvField: "conv-coord-hdr",
			},
		},
	})
	if spoofResp.StatusCode != http.StatusForbidden {
		t.Fatalf("spoofed caller conv got %d, want 403", spoofResp.StatusCode)
	}
}

func TestMCPHTTP_ProfileFilteringAndToolsListChangedSSE(t *testing.T) {
	t.Setenv(mcp.EnvMCPProfile, mcp.MCPProfileVerifier)
	h := newMCPTestServer(t, true)
	ts := httptest.NewServer(h.Handler)
	defer ts.Close()
	mcpURL := ts.URL + "/mcp"
	hdrs := map[string]string{"X-Sidecar-Token": h.Token}

	// 1. Initialize creates a session and advertises tools.listChanged=true.
	initResp, initBody := doMCPReq(t, mcpURL, http.MethodPost, hdrs, map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "initialize",
	})
	if initResp.StatusCode != http.StatusOK {
		t.Fatalf("initialize status=%d body=%s", initResp.StatusCode, initBody)
	}
	if !strings.Contains(string(initBody), `"listChanged":true`) {
		t.Fatalf("expected tools.listChanged=true in initialize response: %s", initBody)
	}
	sid := initResp.Header.Get(mcpSessionHeader)
	if sid == "" {
		t.Fatalf("expected %s header", mcpSessionHeader)
	}

	// 2. tools/list honors NECTERE_MCP_PROFILE=verifier.
	listResp, listBody := doMCPReq(t, mcpURL, http.MethodPost, hdrs, map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/list",
	})
	if listResp.StatusCode != http.StatusOK {
		t.Fatalf("tools/list status=%d body=%s", listResp.StatusCode, listBody)
	}
	var env struct {
		Result struct {
			Tools []mcp.ToolDef `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(listBody, &env); err != nil {
		t.Fatalf("unmarshal tools/list: %v", err)
	}
	if len(env.Result.Tools) != len(mcp.FilterToolsForProfile(mcp.AppToolDefinitions(), mcp.MCPProfileVerifier)) {
		t.Fatalf("verifier tools count=%d, want %d", len(env.Result.Tools), len(mcp.FilterToolsForProfile(mcp.AppToolDefinitions(), mcp.MCPProfileVerifier)))
	}
	for _, td := range env.Result.Tools {
		if td.Name == "nex_work_report" || td.Name == "nex_swarm_init" {
			t.Fatalf("verifier profile leaked tool %q", td.Name)
		}
	}

	// 3. Per-request X-Nectere-MCP-Profile header overrides env profile.
	wHdrs := map[string]string{"X-Sidecar-Token": h.Token, mcpProfileHeader: mcp.MCPProfileWorker}
	_, wBody := doMCPReq(t, mcpURL, http.MethodPost, wHdrs, map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/list",
	})
	if !strings.Contains(string(wBody), `"nex_work_report"`) || strings.Contains(string(wBody), `"nex_witness_review"`) {
		t.Fatalf("expected worker profile tools with header override, got: %s", wBody)
	}

	// 4. GET SSE stream receives notifications/tools/list_changed when NotifyMCPToolsListChanged is called.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	getReq, err := http.NewRequestWithContext(ctx, http.MethodGet, mcpURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	getReq.Header.Set("Accept", "text/event-stream")
	getReq.Header.Set("X-Sidecar-Token", h.Token)
	getReq.Header.Set(mcpSessionHeader, sid)
	getResp, err := http.DefaultClient.Do(getReq)
	if err != nil {
		t.Fatalf("GET /mcp SSE: %v", err)
	}
	defer getResp.Body.Close()

	br := bufio.NewReader(getResp.Body)
	// Read initial ": connected" comment line.
	if _, err := br.ReadString('\n'); err != nil {
		t.Fatalf("read initial SSE line: %v", err)
	}
	h.Srv.NotifyMCPToolsListChanged()

	foundNotif := false
	for i := 0; i < 10; i++ {
		line, rErr := br.ReadString('\n')
		if strings.Contains(line, `"method":"notifications/tools/list_changed"`) {
			foundNotif = true
			break
		}
		if rErr != nil {
			break
		}
	}
	if !foundNotif {
		t.Fatalf("expected notifications/tools/list_changed over HTTP MCP SSE stream")
	}
}

func TestMCPHTTP_FederationMeshUIGatedByComlinkStatus(t *testing.T) {
	uiKeys := []string{
		"ui",
		"ui/resourceUri",
		"openai/outputTemplate",
		"openai/widgetAccessible",
		"openai/widgetPrefersBorder",
	}
	for _, tc := range []struct {
		name       string
		configured bool
	}{
		{name: "unconfigured", configured: false},
		{name: "configured", configured: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newMCPTestServer(t, true, func(c *Config) {
				c.ComlinkStatus = func() swarm.FederationLifecycleStatus {
					return swarm.FederationLifecycleStatus{Configured: tc.configured}
				}
			})
			ts := mustLiveServer(t, h.Handler)
			mcpURL := ts.URL + "/mcp"
			hdrs := map[string]string{"X-Sidecar-Token": h.Token}

			initResp, initBody := doMCPReq(t, mcpURL, http.MethodPost, hdrs, map[string]any{
				"jsonrpc": "2.0", "id": 1, "method": "initialize",
			})
			if initResp.StatusCode != http.StatusOK {
				t.Fatalf("initialize status=%d body=%s", initResp.StatusCode, initBody)
			}
			sid := initResp.Header.Get(mcpSessionHeader)
			if sid == "" {
				t.Fatalf("expected %s header", mcpSessionHeader)
			}
			sessHdrs := map[string]string{"X-Sidecar-Token": h.Token, mcpSessionHeader: sid}

			toolsResp, toolsRaw := doMCPReq(t, mcpURL, http.MethodPost, sessHdrs, map[string]any{
				"jsonrpc": "2.0", "id": 2, "method": "tools/list",
			})
			if toolsResp.StatusCode != http.StatusOK {
				t.Fatalf("tools/list status=%d body=%s", toolsResp.StatusCode, toolsRaw)
			}
			var toolsOut struct {
				Result struct {
					Tools []mcp.ToolDef `json:"tools"`
				} `json:"result"`
				Error *mcpRPCError `json:"error"`
			}
			if err := json.Unmarshal(toolsRaw, &toolsOut); err != nil || toolsOut.Error != nil {
				t.Fatalf("tools/list decode failed: err=%v rpcErr=%+v body=%s", err, toolsOut.Error, toolsRaw)
			}
			if len(toolsOut.Result.Tools) != len(mcp.AppToolDefinitions()) {
				t.Fatalf("tools/list count=%d, want %d", len(toolsOut.Result.Tools), len(mcp.AppToolDefinitions()))
			}

			var peersTool *mcp.ToolDef
			for i := range toolsOut.Result.Tools {
				if toolsOut.Result.Tools[i].Name == "nex_federation_peers" {
					peersTool = &toolsOut.Result.Tools[i]
					break
				}
			}
			if peersTool == nil {
				t.Fatalf("tools/list missing nex_federation_peers")
			}
			if tc.configured {
				if peersTool.Meta == nil {
					t.Fatalf("expected non-nil Meta on nex_federation_peers when configured=true")
				}
				for _, k := range uiKeys {
					if _, ok := peersTool.Meta[k]; !ok {
						t.Fatalf("expected UI _meta key %q on nex_federation_peers when configured=true, meta=%v", k, peersTool.Meta)
					}
				}
			} else {
				for _, k := range uiKeys {
					if _, ok := peersTool.Meta[k]; ok {
						t.Fatalf("unexpected UI _meta key %q on nex_federation_peers when configured=false, meta=%v", k, peersTool.Meta)
					}
				}
			}

			resResp, resListRaw := doMCPReq(t, mcpURL, http.MethodPost, sessHdrs, map[string]any{
				"jsonrpc": "2.0", "id": 3, "method": "resources/list",
			})
			if resResp.StatusCode != http.StatusOK {
				t.Fatalf("resources/list status=%d body=%s", resResp.StatusCode, resListRaw)
			}
			var resOut struct {
				Result struct {
					Resources []struct {
						URI string `json:"uri"`
					} `json:"resources"`
				} `json:"result"`
				Error *mcpRPCError `json:"error"`
			}
			if err := json.Unmarshal(resListRaw, &resOut); err != nil || resOut.Error != nil {
				t.Fatalf("resources/list decode failed: err=%v rpcErr=%+v body=%s", err, resOut.Error, resListRaw)
			}
			var hasMeshCard, hasSwarmCard bool
			for _, res := range resOut.Result.Resources {
				switch res.URI {
				case mcp.MCPAppMeshCardURI:
					hasMeshCard = true
				case mcp.MCPAppSwarmCardURI:
					hasSwarmCard = true
				}
			}
			if !hasSwarmCard {
				t.Fatalf("resources/list missing %q: %s", mcp.MCPAppSwarmCardURI, resListRaw)
			}
			if hasMeshCard != tc.configured {
				t.Fatalf("resources/list hasMeshCard=%v, want %v: %s", hasMeshCard, tc.configured, resListRaw)
			}

			// resources/read still serves mesh-card.html cleanly in both states.
			readResp, resReadRaw := doMCPReq(t, mcpURL, http.MethodPost, sessHdrs, map[string]any{
				"jsonrpc": "2.0", "id": 4, "method": "resources/read", "params": map[string]any{"uri": mcp.MCPAppMeshCardURI},
			})
			if readResp.StatusCode != http.StatusOK || !strings.Contains(string(resReadRaw), "text/html;profile=mcp-app") {
				t.Fatalf("resources/read mesh-card status=%d body=%s", readResp.StatusCode, resReadRaw)
			}
		})
	}
}
