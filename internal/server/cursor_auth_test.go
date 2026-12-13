package server

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestMCPHTTP_InitializeAdvertisesUIExtension(t *testing.T) {
	const hmacKey = "cursor-mcp-http-ui-ext-secret-0123456789"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("execauth.NewIssuer: %v", err)
	}
	h := newMCPTestServer(t, true, func(c *Config) {
		c.LS = &tkStubLS{idle: true}
		c.Token = "sidecar-ui-ext-tok"
		c.HMACKey = hmacKey
		c.MCP = &mcp.Executor{LS: c.LS, Token: c.Token, HMACKey: hmacKey, ExecAuth: iss}
	})
	h.Swarms.SetExecAuthIssuer(iss)

	ts := mustLiveServer(t, h.Handler)
	mcpURL := ts.URL + "/mcp"

	resp, raw := doMCPReq(t, mcpURL, http.MethodPost, map[string]string{
		"X-Sidecar-Token": h.Token,
	}, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": "2025-03-26"},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /mcp initialize status=%d body=%s", resp.StatusCode, raw)
	}
	var out struct {
		Result struct {
			Capabilities struct {
				Extensions map[string]struct {
					MimeTypes []string `json:"mimeTypes"`
				} `json:"extensions"`
			} `json:"capabilities"`
		} `json:"result"`
		Error *mcpRPCError `json:"error"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || out.Error != nil {
		t.Fatalf("decode initialize failed: err=%v rpcErr=%+v body=%s", err, out.Error, raw)
	}
	uiExt, ok := out.Result.Capabilities.Extensions["io.modelcontextprotocol/ui"]
	if !ok || len(uiExt.MimeTypes) != 1 || uiExt.MimeTypes[0] != mcp.MCPAppMimeType {
		t.Fatalf("missing io.modelcontextprotocol/ui extension in /mcp initialize: %+v", out.Result.Capabilities.Extensions)
	}
}

func TestCursorPreToolEndpoint_AuthAndValidation(t *testing.T) {
	const hmacKey = "cursor-pre-tool-auth-secret-0123456789ab"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("execauth.NewIssuer: %v", err)
	}
	prevExp := time.Now().UTC().Add(30 * time.Second)
	h := newMCPTestServer(t, true, func(c *Config) {
		c.LS = &tkStubLS{idle: true}
		c.Token = "cursor-sidecar-tok"
		c.PreviousToken = "cursor-prev-tok"
		c.PreviousTokenExpiresAt = prevExp
		c.HMACKey = hmacKey
		c.MCP = &mcp.Executor{
			LS:                     c.LS,
			Token:                  c.Token,
			HMACKey:                hmacKey,
			PreviousToken:          c.PreviousToken,
			PreviousTokenExpiresAt: prevExp,
			ExecAuth:               iss,
		}
	})
	h.Swarms.SetExecAuthIssuer(iss)

	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Cursor Auth Test Swarm",
		GoalPurpose:       "Test exec token forbidden on hook endpoint",
		CoordinatorConvID: "coord-conv-auth",
	})
	tryV(h.Swarms.SpawnMembersMixed(context.Background(), swarm.SpawnMembersMixedRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "coord-conv-auth",
		Members:      []swarm.SpawnMemberRequest{{Name: "w1", Role: swarm.RoleWorker, Model: "flash-next", Brief: "w1", StartParked: true}},
	}))(t, "SpawnMembersMixed")
	curSnap, _ := h.Swarms.GetSwarm(snap.SwarmID)
	w1Tok := mintExecTokenForTestMember(t, iss, curSnap, "w1")

	ts := mustLiveServer(t, h.Handler)
	validHash := mcp.CanonicalArgsSHA256(map[string]any{"swarm_id": snap.SwarmID, "text": "hello"})
	validBody := map[string]any{
		"conversation_id":      "cursor-conv-1",
		"root_conversation_id": "cursor-root-1",
		"tool_name":            "MCP:nex_board_post",
		"args_sha256":          validHash,
		"generation_id":        "gen-1",
		"tool_use_id":          "tu-1",
		"mcp_server_name":      "nectere",
		"hook_event_name":      "preToolUse",
	}

	for _, route := range []string{"/api/hooks/cursor-pre-tool", "/api/hooks/pre-tool-ticket"} {
		t.Run(route, func(t *testing.T) {
			hookURL := ts.URL + route

			// 1. Unauthenticated -> 401.
			resp, _ := doMCPReq(t, hookURL, http.MethodPost, nil, validBody)
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("unauth POST %s status=%d, want 401", route, resp.StatusCode)
			}

			// 2. Wrong X-Sidecar-Token -> 401.
			resp, _ = doMCPReq(t, hookURL, http.MethodPost, map[string]string{"X-Sidecar-Token": "wrong"}, validBody)
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("wrong token status=%d, want 401", resp.StatusCode)
			}

			// 3. Exec bearer token -> 403 Forbidden (workers cannot forge hook tickets).
			resp, _ = doMCPReq(t, hookURL, http.MethodPost, map[string]string{"Authorization": "Bearer " + w1Tok}, validBody)
			if resp.StatusCode != http.StatusForbidden {
				t.Fatalf("exec token POST %s status=%d, want 403", route, resp.StatusCode)
			}

			// 4. Query ?token=... or Authorization: Bearer <sidecar-token> without X-Sidecar-Token header -> 401.
			resp, _ = doMCPReq(t, hookURL+"?token="+h.Token, http.MethodPost, nil, validBody)
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("query token without X-Sidecar-Token status=%d, want 401", resp.StatusCode)
			}
			resp, _ = doMCPReq(t, hookURL, http.MethodPost, map[string]string{"Authorization": "Bearer " + h.Token}, validBody)
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("Bearer sidecar token without X-Sidecar-Token status=%d, want 401", resp.StatusCode)
			}

			// 5. Validation errors -> 400 Bad Request.
			sidecarHdr := map[string]string{"X-Sidecar-Token": h.Token}
			for name, badBody := range map[string]any{
				"empty":          "",
				"malformed_json": "{bad",
				"missing_conv":   map[string]any{"tool_name": "nex_board_post", "args_sha256": validHash},
				"synthetic_conv": map[string]any{"conversation_id": "exec:swm-1:w1", "tool_name": "nex_board_post", "args_sha256": validHash},
				"missing_tool":   map[string]any{"conversation_id": "c1", "args_sha256": validHash},
				"bad_hash":       map[string]any{"conversation_id": "c1", "tool_name": "nex_board_post", "args_sha256": "abc123"},
				"bad_alt_hash":   map[string]any{"conversation_id": "c1", "tool_name": "nex_board_post", "args_sha256": validHash, "alt_args_sha256": "xyz"},
			} {
				r, body := doMCPReq(t, hookURL, http.MethodPost, sidecarHdr, badBody)
				if r.StatusCode != http.StatusBadRequest {
					t.Fatalf("case %s got status=%d body=%s, want 400", name, r.StatusCode, body)
				}
			}

			// 6. Valid X-Sidecar-Token -> 200 OK with normalized tool_name and 30s TTL.
			resp, raw := doMCPReq(t, hookURL, http.MethodPost, sidecarHdr, validBody)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("valid POST %s status=%d body=%s", route, resp.StatusCode, raw)
			}
			var okResp struct {
				OK               bool   `json:"ok"`
				ToolName         string `json:"tool_name"`
				ExpiresInSeconds int    `json:"expires_in_seconds"`
			}
			if err := json.Unmarshal(raw, &okResp); err != nil || !okResp.OK || okResp.ToolName != "nex_board_post" || okResp.ExpiresInSeconds != 30 {
				t.Fatalf("unexpected 200 response on %s: %+v raw=%s", route, okResp, raw)
			}

			// 7. PreviousToken within grace window via X-Sidecar-Token -> 200 OK.
			resp, raw = doMCPReq(t, hookURL, http.MethodPost, map[string]string{"X-Sidecar-Token": "cursor-prev-tok"}, validBody)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("prev token X-Sidecar-Token on %s status=%d body=%s", route, resp.StatusCode, raw)
			}
		})
	}
}

func TestCursorPreToolFallback_EndToEndOverMCPCallAndMCPHTTP(t *testing.T) {
	now := time.Date(2026, 12, 12, 17, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	const hmacKey = "cursor-e2e-fallback-secret-0123456789abc"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("execauth.NewIssuer: %v", err)
	}
	ticketStore := mcp.NewCursorTicketStore(30*time.Second, 64, clock)
	h := newMCPTestServer(t, true, func(c *Config) {
		c.LS = &tkStubLS{idle: true}
		c.Token = "cursor-e2e-sidecar-tok"
		c.HMACKey = hmacKey
		c.MCP = &mcp.Executor{
			LS:            c.LS,
			Token:         c.Token,
			HMACKey:       hmacKey,
			ExecAuth:      iss,
			CursorTickets: ticketStore,
		}
	})
	h.Swarms.SetExecAuthIssuer(iss)

	ts := mustLiveServer(t, h.Handler)
	hookURL := ts.URL + "/api/hooks/cursor-pre-tool"
	genericHookURL := ts.URL + "/api/hooks/pre-tool-ticket"
	callURL := ts.URL + "/api/mcp/call"
	mcpURL := ts.URL + "/mcp"
	sidecarHdr := map[string]string{"X-Sidecar-Token": h.Token}

	convID := "cursor-session-42"
	rootConvID := "cursor-root-42"
	wsDir := t.TempDir()

	// 1. Register ticket for nex_swarm_init with both primary and alt_args_sha256 (matching preToolUse workspace_uris injection).
	initArgsRaw := map[string]any{
		"title":        "Cursor Fallback Swarm",
		"goal_purpose": "Verify /api/hooks/cursor-pre-tool -> /api/mcp/call",
	}
	initArgsAlt := map[string]any{
		"title":          "Cursor Fallback Swarm",
		"goal_purpose":   "Verify /api/hooks/cursor-pre-tool -> /api/mcp/call",
		"workspace_uris": []string{"file://" + wsDir},
	}
	resp, raw := doMCPReq(t, hookURL, http.MethodPost, sidecarHdr, map[string]any{
		"conversation_id":      convID,
		"root_conversation_id": rootConvID,
		"tool_name":            "MCP:nex_swarm_init",
		"args_sha256":          mcp.CanonicalArgsSHA256(initArgsRaw),
		"alt_args_sha256":      mcp.CanonicalArgsSHA256(initArgsAlt),
		"generation_id":        "gen-10",
		"tool_use_id":          "tu-init-1",
		"workspace_paths":      []string{wsDir},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("register init ticket status=%d body=%s", resp.StatusCode, raw)
	}

	// Call /api/mcp/call using alt args (simulating Cursor stripping _caller_* while keeping workspace_uris).
	resp, raw = doMCPReq(t, callURL, http.MethodPost, sidecarHdr, map[string]any{
		"name":      "nex_swarm_init",
		"arguments": initArgsAlt,
	})
	if resp.StatusCode != http.StatusOK || strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("ticket-authed /api/mcp/call nex_swarm_init failed: status=%d body=%s", resp.StatusCode, raw)
	}
	var initOut struct {
		StructuredContent struct {
			SwarmID           string `json:"swarm_id"`
			CoordinatorConvID string `json:"coordinator_conversation_id"`
		} `json:"structuredContent"`
	}
	if err := json.Unmarshal(raw, &initOut); err != nil || initOut.StructuredContent.SwarmID == "" || initOut.StructuredContent.CoordinatorConvID != convID {
		t.Fatalf("unexpected nex_swarm_init result: %+v raw=%s", initOut, raw)
	}
	sid := initOut.StructuredContent.SwarmID

	// Replaying with primary hash MUST fail closed because consuming alt hash invalidated both.
	resp, raw = doMCPReq(t, callURL, http.MethodPost, sidecarHdr, map[string]any{
		"name":      "nex_swarm_init",
		"arguments": initArgsRaw,
	})
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"isError":true`) || !strings.Contains(strings.ToLower(string(raw)), "unverified caller identity") {
		t.Fatalf("replayed primary hash after alt consumption should fail closed, got status=%d body=%s", resp.StatusCode, raw)
	}

	// 1b. Generic /api/hooks/pre-tool-ticket registers single-use ticket consumed over /api/mcp/call and rejects replay.
	genericPostArgs := map[string]any{"swarm_id": sid, "text": "via-pre-tool-ticket-alias"}
	resp, raw = doMCPReq(t, genericHookURL, http.MethodPost, sidecarHdr, map[string]any{
		"conversation_id": convID,
		"tool_name":       "mcp__nectere__nex_board_post",
		"args_sha256":     mcp.CanonicalArgsSHA256(genericPostArgs),
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("register generic pre-tool-ticket status=%d body=%s", resp.StatusCode, raw)
	}
	resp, raw = doMCPReq(t, callURL, http.MethodPost, sidecarHdr, map[string]any{
		"name":      "nex_board_post",
		"arguments": genericPostArgs,
	})
	if resp.StatusCode != http.StatusOK || strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("generic pre-tool-ticket /api/mcp/call failed: status=%d body=%s", resp.StatusCode, raw)
	}
	resp, raw = doMCPReq(t, callURL, http.MethodPost, sidecarHdr, map[string]any{
		"name":      "nex_board_post",
		"arguments": genericPostArgs,
	})
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("replayed generic pre-tool-ticket should fail closed: status=%d body=%s", resp.StatusCode, raw)
	}

	// 2. Authorization: Bearer <sidecar-token> (without X-Sidecar-Token) MUST NOT consume ticket on /api/mcp/call or /mcp.
	postArgs := map[string]any{"swarm_id": sid, "text": "only-via-x-sidecar-token"}
	resp, raw = doMCPReq(t, hookURL, http.MethodPost, sidecarHdr, map[string]any{
		"conversation_id": convID,
		"tool_name":       "nex_board_post",
		"args_sha256":     mcp.CanonicalArgsSHA256(postArgs),
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("register post ticket: status=%d body=%s", resp.StatusCode, raw)
	}
	bearerSidecarHdr := map[string]string{"Authorization": "Bearer " + h.Token}
	resp, raw = doMCPReq(t, callURL, http.MethodPost, bearerSidecarHdr, map[string]any{
		"name":      "nex_board_post",
		"arguments": postArgs,
	})
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("Bearer sidecar token without X-Sidecar-Token must fail closed on /api/mcp/call: status=%d body=%s", resp.StatusCode, raw)
	}
	resp, raw = doMCPReq(t, mcpURL, http.MethodPost, bearerSidecarHdr, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params":  map[string]any{"name": "nex_board_post", "arguments": postArgs},
	})
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("Bearer sidecar token without X-Sidecar-Token must fail closed on /mcp: status=%d body=%s", resp.StatusCode, raw)
	}
	// Now X-Sidecar-Token over Streamable HTTP /mcp consumes the untouched ticket cleanly.
	resp, raw = doMCPReq(t, mcpURL, http.MethodPost, sidecarHdr, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params":  map[string]any{"name": "nex_board_post", "arguments": postArgs},
	})
	if resp.StatusCode != http.StatusOK || strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("X-Sidecar-Token /mcp should consume untouched ticket: status=%d body=%s", resp.StatusCode, raw)
	}

	// 2b. Exec bearer token over /mcp uses execauth and NEVER consumes a Cursor ticket.
	tryV(h.Swarms.SpawnMembersMixed(context.Background(), swarm.SpawnMembersMixedRequest{
		SwarmID:      sid,
		CallerConvID: convID,
		Members:      []swarm.SpawnMemberRequest{{Name: "w1", Role: swarm.RoleWorker, Model: "flash-next", Brief: "w1", StartParked: true}},
	}))(t, "SpawnMembersMixed")
	curSnap, _ := h.Swarms.GetSwarm(sid)
	w1Tok := mintExecTokenForTestMember(t, iss, curSnap, "w1")
	execPostArgs := map[string]any{"swarm_id": sid, "text": "exec-vs-ticket-isolation"}
	resp, raw = doMCPReq(t, hookURL, http.MethodPost, sidecarHdr, map[string]any{
		"conversation_id": convID,
		"tool_name":       "nex_board_post",
		"args_sha256":     mcp.CanonicalArgsSHA256(execPostArgs),
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("register exec-isolation ticket: status=%d body=%s", resp.StatusCode, raw)
	}
	resp, raw = doMCPReq(t, mcpURL, http.MethodPost, map[string]string{"Authorization": "Bearer " + w1Tok}, map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params":  map[string]any{"name": "nex_board_post", "arguments": execPostArgs},
	})
	if resp.StatusCode != http.StatusOK || strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("exec bearer /mcp call failed: status=%d body=%s", resp.StatusCode, raw)
	}
	// The Cursor ticket must still be unconsumed and usable once by the coordinator over X-Sidecar-Token.
	resp, raw = doMCPReq(t, callURL, http.MethodPost, sidecarHdr, map[string]any{
		"name":      "nex_board_post",
		"arguments": execPostArgs,
	})
	if resp.StatusCode != http.StatusOK || strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("expected Cursor ticket to remain unconsumed after exec bearer call: status=%d body=%s", resp.StatusCode, raw)
	}

	// 3. Expired ticket over HTTP fails closed.
	expArgs := map[string]any{"swarm_id": sid, "text": "http-expired"}
	resp, _ = doMCPReq(t, hookURL, http.MethodPost, sidecarHdr, map[string]any{
		"conversation_id": convID,
		"tool_name":       "nex_board_post",
		"args_sha256":     mcp.CanonicalArgsSHA256(expArgs),
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("register exp ticket status=%d", resp.StatusCode)
	}
	advance(31 * time.Second)
	resp, raw = doMCPReq(t, callURL, http.MethodPost, sidecarHdr, map[string]any{
		"name":      "nex_board_post",
		"arguments": expArgs,
	})
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("expired ticket over HTTP should fail closed: status=%d body=%s", resp.StatusCode, raw)
	}

	// 4. Concurrent HTTP race on 1 registered ticket: exactly 1 succeeds, 15 fail closed.
	raceArgs := map[string]any{"swarm_id": sid, "text": "http-race-single-use"}
	resp, raw = doMCPReq(t, hookURL, http.MethodPost, sidecarHdr, map[string]any{
		"conversation_id": convID,
		"tool_name":       "nex_board_post",
		"args_sha256":     mcp.CanonicalArgsSHA256(raceArgs),
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("register race ticket status=%d body=%s", resp.StatusCode, raw)
	}
	const racers = 16
	var okCnt, errCnt atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			r, b := doMCPReq(t, callURL, http.MethodPost, sidecarHdr, map[string]any{
				"name":      "nex_board_post",
				"arguments": raceArgs,
			})
			if r.StatusCode == http.StatusOK && !strings.Contains(string(b), `"isError":true`) {
				okCnt.Add(1)
			} else {
				errCnt.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if okCnt.Load() != 1 || errCnt.Load() != racers-1 {
		t.Fatalf("concurrent HTTP /api/mcp/call race: ok=%d err=%d, want ok=1 err=%d", okCnt.Load(), errCnt.Load(), racers-1)
	}
}

func TestCursorAuth_StandaloneBrowser02API(t *testing.T) {
	prelude := jsDOMShim + `
const toastCalls = [];
const clipboardWrites = [];
const openedUrls = [];
const hostToggleCalls = [];
const domById = {};
const makeRichEl = (tag, id) => {
  const el = makeEl(tag, id);
  el.open = false;
  el.showModal = () => { el.open = true; el.setAttribute('open', 'open'); };
  el.close = () => { el.open = false; el.removeAttribute('open'); };
  el.appendChild = (child) => {
    el.children.push(child);
    if (child.id) domById[child.id] = child;
    return child;
  };
  el.querySelector = (sel) => (sel && sel.startsWith('#') ? domById[sel.slice(1)] || null : null);
  return el;
};
globalThis.Headers ??= class HeadersMock {
  constructor(init) { this._m = new Map(Object.entries(init || {}).map(([k, v]) => [k.toLowerCase(), String(v)])); }
  has(k) { return this._m.has(String(k).toLowerCase()); }
  get(k) { const v = this._m.get(String(k).toLowerCase()); return v === undefined ? null : v; }
  set(k, v) { this._m.set(String(k).toLowerCase(), String(v)); }
};
globalThis.document = {
  readyState: 'complete',
  title: '',
  hidden: false,
  documentElement: makeRichEl('HTML', '__html'),
  head: makeRichEl('HEAD', '__head'),
  body: makeRichEl('BODY', '__body'),
  getElementById: (id) => domById[id] || null,
  createElement: (tag) => makeRichEl(tag, ''),
  querySelectorAll: () => [],
  addEventListener: () => {},
};
globalThis.setInterval = () => 1;
globalThis.clearInterval = () => {};
Object.defineProperty(globalThis, 'navigator', {
  configurable: true,
  value: { clipboard: { writeText: async (txt) => { clipboardWrites.push(txt); } } },
});
globalThis.window.parent = globalThis.window;
globalThis.window.addEventListener = () => {};
globalThis.window.open = (u, t, f) => { openedUrls.push({ u, t, f }); return {}; };
globalThis.window.location = { search: '?token=tok-standalone-1&swarm=swm-1', pathname: '/' };
let mockDriverResp = { name: 'cursor', display_name: 'Cursor', connected: true, capabilities: { supports_aux_pane: false } };
globalThis.fetch = (url) => {
  if (String(url) === '/api/driver') {
    return Promise.resolve({ ok: true, status: 200, json: async () => mockDriverResp });
  }
  return Promise.resolve({ ok: true, status: 200, json: async () => ({ conversation_id: 'c1', items: [] }) });
};
`
	body := `
const N = window.__nectere;
N.ui = { showToast: (msg, opts) => toastCalls.push({ msg, opts }) };

runPromise((async () => {
  assert(window.sidecar && window.sidecar.isHosted === false, 'standalone preload sets isHosted=false');
  assert(typeof N.api.isSidecarHosted === 'function' && N.api.isSidecarHosted() === false, 'isSidecarHosted() false standalone');
  assert(N.api.getCachedDriver() === null, 'getCachedDriver starts null');

  await N.api.getDriver({ force: true });
  assert(N.api.getCachedDriver()?.name === 'cursor', 'getCachedDriver returns cursor driver');

  N.api.setTabTitle('Nectere · 1/2 active');
  assert(document.title === 'Nectere · 1/2 active', 'setTabTitle updates document.title');

  assert(N.api.openWorkspaceFile('/Users/example/repo/a.go') === true, 'cursor openWorkspaceFile returns true');
  assert(openedUrls.at(-1)?.u === 'cursor://file//Users/example/repo/a.go', 'cursor deep link mismatch: ' + openedUrls.at(-1)?.u);

  mockDriverResp = { name: 'claude', display_name: 'Claude Code', connected: true, capabilities: { supports_aux_pane: false } };
  await N.api.getDriver({ force: true });
  assert(N.api.openWorkspaceFile('file:///Users/example/repo/b.go') === true, 'claude openWorkspaceFile returns true');
  assert(openedUrls.at(-1)?.u === 'vscode://file//Users/example/repo/b.go', 'vscode deep link mismatch: ' + openedUrls.at(-1)?.u);

  clipboardWrites.length = 0;
  toastCalls.length = 0;
  await N.api.handoffToChat({ prompt: 'Diagnose task' });
  assert(clipboardWrites.length === 1 && clipboardWrites[0] === 'Diagnose task', 'handoffToChat copied prompt');
  assert(toastCalls.some((t) => t.opts?.variant === 'ok' && t.msg.includes('clipboard')), 'handoffToChat clipboard toast');

  toastCalls.length = 0;
  N.api.requestCredentialRefresh();
  assert(toastCalls.some((t) => t.opts?.variant === 'warn' && t.msg.includes('Reload')), 'standalone credential refresh toast');

  // Hosted with supports_aux_pane=false still reports isSidecarHosted() === false.
  window.sidecar = { isHosted: true, fetch: window.sidecar.fetch, ui: { toggleConversation: (cid) => hostToggleCalls.push(cid) } };
  assert(N.api.isSidecarHosted() === false, 'supports_aux_pane=false gates isSidecarHosted');

  // Hosted Antigravity with supports_aux_pane=true delegates openConversation natively.
  mockDriverResp = { name: 'antigravity', display_name: 'Antigravity', connected: true, capabilities: { supports_aux_pane: true } };
  await N.api.getDriver({ force: true });
  assert(N.api.isSidecarHosted() === true, 'Antigravity hosted enables isSidecarHosted');
  N.api.openConversation('conv-agy-1');
  assert(hostToggleCalls.length === 1 && hostToggleCalls[0] === 'conv-agy-1', 'Antigravity delegates toggleConversation');
})());
`
	runJSHarness(t, "standalone_browser_02_api",
		[]string{"assets/preload.js", "assets/js/01_format.js", "assets/js/02_api.js"},
		true, prelude, body)
}
