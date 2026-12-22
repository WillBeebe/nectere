package server

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type taskAuthTestBridge struct {
	swarm.RemoteControlBridge
	sid   string
	calls atomic.Int32
}

func (b *taskAuthTestBridge) TaskFari(ctx context.Context, sid, caller string, req swarm.FariRequest) (*swarm.FariResponse, bool, error) {
	b.calls.Add(1)
	if caller != "real-cascade" || sid != b.sid || swarm.FariTaskDispatchID(ctx) != "assigned-operation" || req.Action != "inbox" {
		return nil, false, nil
	}
	return &swarm.FariResponse{Threads: []swarm.FariThread{{Peer: "remote-peer", Count: 1}}}, true, nil
}

func TestFariTaskBearerScopeAndLifetime(t *testing.T) {
	iss, err := execauth.NewIssuer("fari-task-auth-key-test-0123456789")
	srvMust(t, err)
	h := newMCPTestServer(t, true, func(cfg *Config) {
		cfg.Token = "sidecar"
		cfg.MCP = &mcp.Executor{ExecAuth: iss, Token: cfg.Token}
	})
	h.Swarms.SetExecAuthIssuer(iss)
	// Same swarm ID, member name and conversation as a real local coordinator.
	// Even this collision must never make a remote task a local principal.
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{GoalPurpose: "local only", CoordinatorConvID: "real-cascade"})
	bridge := &taskAuthTestBridge{sid: snap.SwarmID}
	h.Swarms.SetRemoteControlBridge(bridge)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	g, err := h.Swarms.NewFariTaskGrant(ctx, snap.SwarmID, swarm.RoleCoordinator, "assigned-operation")
	srvMust(t, err)
	defer g.Close()
	token := h.Swarms.FariTaskToken(g.Scope())
	claims, err := iss.Verify(token)
	srvMust(t, err)
	if _, err := h.Swarms.VerifyExecMemberBinding(claims); err == nil {
		t.Fatal("task bearer acquired local authority")
	}
	ts := mustLiveServer(t, h.Handler)
	headers := map[string]string{execauth.HeaderExecToken: token}
	request := func(method string, params any) (int, string) {
		t.Helper()
		resp, raw := doMCPReq(t, ts.URL+"/mcp", http.MethodPost, headers, map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
		if sid := resp.Header.Get("Mcp-Session-Id"); sid != "" {
			headers["Mcp-Session-Id"] = sid
		}
		return resp.StatusCode, string(raw)
	}
	if code, body := request("initialize", nil); code != 200 || strings.Contains(body, "resources") {
		t.Fatalf("pre-start initialization: status %d", code)
	}
	headers["Authorization"] = "Bearer sidecar"
	if code, _ := request("tools/list", nil); code != http.StatusUnauthorized {
		t.Fatalf("mixed credentials accepted: status %d", code)
	}
	headers["Authorization"] = "Bearer " + token
	if code, body := request("tools/list", nil); code != 200 || !strings.Contains(body, "nex_fari") || strings.Contains(body, "nex_board_post") {
		t.Fatal("task discovery exposed the wrong tools")
	}
	args := map[string]any{"name": "nex_fari", "arguments": map[string]any{"swarm_id": snap.SwarmID, "action": "inbox"}}
	if _, body := request("tools/call", args); !strings.Contains(body, "inactive remote") || bridge.calls.Load() != 0 {
		t.Fatal("unbound grant routed a tool")
	}
	g.Bind("real-cascade")
	g.Bind("replacement")
	if code, body := request("tools/call", args); code != 200 || !strings.Contains(body, "remote-peer") {
		t.Fatalf("scoped task call failed: %d %s", code, body)
	}
	for _, params := range []any{
		map[string]any{"name": "nex_board_read", "arguments": map[string]any{"swarm_id": snap.SwarmID}},
		map[string]any{"name": "nex_fari", "arguments": map[string]any{"swarm_id": "wrong", "action": "inbox"}},
		map[string]any{"name": "nex_fari", "arguments": map[string]any{"swarm_id": snap.SwarmID, "action": "inbox", "_caller_conv_id": "spoof"}},
	} {
		code, body := request("tools/call", params)
		if code == 200 && !strings.Contains(body, `"isError":true`) && !strings.Contains(body, `"error"`) {
			t.Fatalf("accepted wrong scope: %s", body)
		}
	}
	if bridge.calls.Load() != 1 {
		t.Fatal("unauthorized call reached task route")
	}
	bearer := map[string]string{"Authorization": "Bearer " + token}
	if resp, _ := doMCPReq(t, ts.URL+"/api/swarms/"+snap.SwarmID, http.MethodGet, bearer, nil); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("non-MCP endpoint status %d", resp.StatusCode)
	}
	resp, raw := doMCPReq(t, ts.URL+"/api/mcp/call", http.MethodPost, bearer, args)
	var result mcp.CallResult
	if resp.StatusCode != 200 || json.Unmarshal(raw, &result) != nil || result.IsError || bridge.calls.Load() != 2 {
		t.Fatalf("exec bearer transport: %d %s", resp.StatusCode, raw)
	}
	next, err := h.Swarms.NewFariTaskGrant(ctx, snap.SwarmID, swarm.RoleCoordinator, "other-operation")
	srvMust(t, err)
	defer next.Close()
	next.Bind("real-cascade")
	other := h.Swarms.FariTaskToken(next.Scope())
	if other == token || next.Scope() == g.Scope() {
		t.Fatal("reused launch identity")
	}
	delete(headers, "Authorization")
	headers[execauth.HeaderExecToken] = other
	if code, _ := request("tools/list", nil); code != http.StatusForbidden {
		t.Fatalf("new run reused old MCP session: %d", code)
	}
	headers[execauth.HeaderExecToken] = token
	cancel()
	if code, _ := request("tools/call", args); code != http.StatusUnauthorized || h.Swarms.FariTaskToken(g.Scope()) != "" {
		t.Fatalf("canceled task remained authorized: %d", code)
	}
}
