package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

func TestMCPHTTP_ConvHeadersAuthAndCORS(t *testing.T) {
	hmacKey := "test-hmac-key"
	prevTok := "prev-rot-token"
	h := newMCPTestServer(t, true, func(c *Config) {
		c.HMACKey = hmacKey
		c.PreviousToken = prevTok
		c.PreviousTokenExpiresAt = time.Now().Add(10 * time.Minute)
		c.MCP = &mcp.Executor{Token: c.Token, HMACKey: hmacKey}
	})
	srv, mgr := h.Srv, h.Swarms

	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	mcpURL := ts.URL + "/mcp"

	convID := activeconv.RelayConvIDPrefix + "operator-1"
	hmacSig := activeconv.SignCaller(hmacKey, convID, 0, "mcp_conv_header")
	tokSig := activeconv.SignCaller(srv.cfg.Token, convID, 0, "mcp_conv_header")
	prevSig := activeconv.SignCaller(prevTok, convID, 0, "mcp_conv_header")

	// 1. CORS preflight advertises X-Nectere-Conv-ID and X-Nectere-Conv-Sig.
	optReq, err := http.NewRequest(http.MethodOptions, mcpURL, nil)
	if err != nil {
		t.Fatalf("NewRequest OPTIONS: %v", err)
	}
	optReq.Header.Set("Origin", "http://127.0.0.1:41999")
	optResp, err := http.DefaultClient.Do(optReq)
	if err != nil {
		t.Fatalf("OPTIONS /mcp: %v", err)
	}
	optResp.Body.Close()
	allowHdrs := optResp.Header.Get("Access-Control-Allow-Headers")
	if !strings.Contains(allowHdrs, HeaderConvID) || !strings.Contains(allowHdrs, HeaderConvSig) {
		t.Fatalf("CORS Access-Control-Allow-Headers=%q missing %s / %s", allowHdrs, HeaderConvID, HeaderConvSig)
	}

	// 2. Authenticate with HMACKey / Token / PreviousToken signatures + X-Sidecar-Token.
	for _, tc := range []struct {
		name string
		tok  string
		sig  string
	}{
		{name: "hmac_key", tok: srv.cfg.Token, sig: hmacSig},
		{name: "current_token", tok: srv.cfg.Token, sig: tokSig},
		{name: "previous_token_sig", tok: srv.cfg.Token, sig: prevSig},
		{name: "previous_token_header", tok: srv.cfg.PreviousToken, sig: prevSig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, raw := doMCPReq(t, mcpURL, http.MethodPost, map[string]string{
				"X-Sidecar-Token": tc.tok,
				HeaderConvID:      convID,
				HeaderConvSig:     tc.sig,
			}, map[string]any{
				"jsonrpc": "2.0",
				"id":      1,
				"method":  "initialize",
				"params":  map[string]any{},
			})
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("%s initialize status=%d body=%s", tc.name, resp.StatusCode, raw)
			}
			sid := resp.Header.Get("Mcp-Session-Id")
			if sid == "" {
				t.Fatalf("%s missing Mcp-Session-Id", tc.name)
			}

			// Verify mcpSessionOwnerKey binds conv:<convID> so another conv or plain sidecar cannot reuse session.
			otherConv := activeconv.RelayConvIDPrefix + "operator-other"
			otherSig := activeconv.SignCaller(srv.cfg.HMACKey, otherConv, 0, "mcp_conv_header")
			badSessResp, _ := doMCPReq(t, mcpURL, http.MethodPost, map[string]string{
				"X-Sidecar-Token": srv.cfg.Token,
				HeaderConvID:      otherConv,
				HeaderConvSig:     otherSig,
				"Mcp-Session-Id":  sid,
			}, map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
			if badSessResp.StatusCode == http.StatusOK {
				t.Fatalf("%s session ID must be isolated per conv:<convID>", tc.name)
			}
			plainSessResp, _ := doMCPReq(t, mcpURL, http.MethodPost, map[string]string{
				"X-Sidecar-Token": srv.cfg.Token,
				"Mcp-Session-Id":  sid,
			}, map[string]any{"jsonrpc": "2.0", "id": 3, "method": "tools/list"})
			if plainSessResp.StatusCode == http.StatusOK {
				t.Fatalf("%s plain sidecar request must not reuse conv-bound session", tc.name)
			}
		})
	}

	// 3. Expired PreviousToken signature must be rejected.
	expH := newMCPTestServer(t, true, func(c *Config) {
		c.HMACKey = hmacKey
		c.PreviousToken = prevTok
		c.PreviousTokenExpiresAt = time.Now().Add(-time.Minute)
	})
	expTS := httptest.NewServer(expH.Handler)
	defer expTS.Close()
	resp, _ := doMCPReq(t, expTS.URL+"/mcp", http.MethodPost, map[string]string{
		"X-Sidecar-Token": expH.Token,
		HeaderConvID:      convID,
		HeaderConvSig:     prevSig,
	}, map[string]any{"jsonrpc": "2.0", "id": 4, "method": "initialize", "params": map[string]any{}})
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expired PreviousToken sig status=%d, want 401", resp.StatusCode)
	}

	// 4. Reject partial headers, bad sig, or combinations with Bearer / ?token= / X-Nectere-Member / execauth.
	memberSig := activeconv.SignCaller(srv.cfg.HMACKey, "swm-1:w1", 0, "mcp_member_header")
	for _, tc := range []struct {
		name string
		url  string
		hdrs map[string]string
	}{
		{
			name: "missing_sig",
			url:  mcpURL,
			hdrs: map[string]string{"X-Sidecar-Token": srv.cfg.Token, HeaderConvID: convID},
		},
		{
			name: "missing_conv_id",
			url:  mcpURL,
			hdrs: map[string]string{"X-Sidecar-Token": srv.cfg.Token, HeaderConvSig: hmacSig},
		},
		{
			name: "bad_sig",
			url:  mcpURL,
			hdrs: map[string]string{"X-Sidecar-Token": srv.cfg.Token, HeaderConvID: convID, HeaderConvSig: "deadbeef"},
		},
		{
			name: "combined_with_bearer_only",
			url:  mcpURL,
			hdrs: map[string]string{"Authorization": "Bearer " + srv.cfg.Token, HeaderConvID: convID, HeaderConvSig: hmacSig},
		},
		{
			name: "combined_with_bearer_and_sidecar",
			url:  mcpURL,
			hdrs: map[string]string{"X-Sidecar-Token": srv.cfg.Token, "Authorization": "Bearer " + srv.cfg.Token, HeaderConvID: convID, HeaderConvSig: hmacSig},
		},
		{
			name: "combined_with_query_token_only",
			url:  mcpURL + "?token=" + srv.cfg.Token,
			hdrs: map[string]string{HeaderConvID: convID, HeaderConvSig: hmacSig},
		},
		{
			name: "combined_with_query_token_and_sidecar",
			url:  mcpURL + "?token=" + srv.cfg.Token,
			hdrs: map[string]string{"X-Sidecar-Token": srv.cfg.Token, HeaderConvID: convID, HeaderConvSig: hmacSig},
		},
		{
			name: "combined_with_member_headers",
			url:  mcpURL,
			hdrs: map[string]string{
				"X-Sidecar-Token":      srv.cfg.Token,
				"X-Nectere-Swarm-ID":   "swm-1",
				"X-Nectere-Member":     "w1",
				"X-Nectere-Member-Sig": memberSig,
				HeaderConvID:           convID,
				HeaderConvSig:          hmacSig,
			},
		},
		{
			name: "combined_with_exec_token",
			url:  mcpURL,
			hdrs: map[string]string{
				"X-Sidecar-Token":      srv.cfg.Token,
				"X-Nectere-Exec-Token": "exec_fake",
				HeaderConvID:           convID,
				HeaderConvSig:          hmacSig,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := doMCPReq(t, tc.url, http.MethodPost, tc.hdrs, map[string]any{
				"jsonrpc": "2.0",
				"id":      10,
				"method":  "initialize",
				"params":  map[string]any{},
			})
			if r.StatusCode != http.StatusUnauthorized {
				t.Fatalf("%s status=%d, want 401", tc.name, r.StatusCode)
			}
		})
	}

	// Duplicate X-Nectere-Conv-ID header must be rejected fail-closed.
	dupReq, err := http.NewRequest(http.MethodPost, mcpURL, strings.NewReader(`{"jsonrpc":"2.0","id":11,"method":"initialize","params":{}}`))
	if err != nil {
		t.Fatalf("NewRequest dup: %v", err)
	}
	dupReq.Header.Set("Content-Type", "application/json")
	dupReq.Header.Set("X-Sidecar-Token", srv.cfg.Token)
	dupReq.Header.Add(HeaderConvID, convID)
	dupReq.Header.Add(HeaderConvID, activeconv.RelayConvIDPrefix+"spoof-2")
	dupReq.Header.Set(HeaderConvSig, hmacSig)
	dupResp, err := http.DefaultClient.Do(dupReq)
	if err != nil {
		t.Fatalf("dup header request: %v", err)
	}
	dupResp.Body.Close()
	if dupResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("duplicate %s status=%d, want 401", HeaderConvID, dupResp.StatusCode)
	}

	// 5. Reject mismatched _caller_conv_id, strip spoofed _caller_* fields, and stamp signed caller fields.
	convHdrs := map[string]string{
		"X-Sidecar-Token": srv.cfg.Token,
		HeaderConvID:      convID,
		HeaderConvSig:     hmacSig,
	}
	mismatchResp, mismatchRaw := doMCPReq(t, mcpURL, http.MethodPost, convHdrs, map[string]any{
		"jsonrpc": "2.0",
		"id":      20,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "nex_swarm_init",
			"arguments": map[string]any{
				"goal_purpose":             "should fail on mismatch",
				activeconv.CallerConvField: "other-conv",
			},
		},
	})
	var rpcErr struct {
		Error *mcpRPCError `json:"error"`
	}
	_ = json.Unmarshal([]byte(mismatchRaw), &rpcErr)
	if mismatchResp.StatusCode == http.StatusOK && (rpcErr.Error == nil) {
		t.Fatalf("mismatched _caller_conv_id unexpectedly succeeded: status=%d body=%s", mismatchResp.StatusCode, mismatchRaw)
	}

	// Valid call with spoofed _caller_step_idx, _caller_sig, _caller_root_conv_id must succeed via stamped signature!
	initResp, initRaw := doMCPReq(t, mcpURL, http.MethodPost, convHdrs, map[string]any{
		"jsonrpc": "2.0",
		"id":      21,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "nex_swarm_init",
			"arguments": map[string]any{
				"title":                        "Relay Header Swarm",
				"goal_purpose":                 "Verify signed conv header binds caller",
				activeconv.CallerConvField:     convID,
				activeconv.CallerStepField:     999,
				activeconv.CallerSigField:      "spoofed-sig",
				activeconv.CallerRootConvField: "spoofed-root",
			},
		},
	})
	if initResp.StatusCode != http.StatusOK {
		t.Fatalf("tools/call nex_swarm_init status=%d body=%s", initResp.StatusCode, initRaw)
	}
	var initRPC struct {
		Error  *mcpRPCError `json:"error"`
		Result struct {
			IsError           bool           `json:"isError"`
			StructuredContent map[string]any `json:"structuredContent"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(initRaw), &initRPC); err != nil {
		t.Fatalf("decode initRPC: %v (%s)", err, initRaw)
	}
	if initRPC.Error != nil || initRPC.Result.IsError {
		t.Fatalf("nex_swarm_init via signed conv headers failed: err=%+v res=%s", initRPC.Error, initRaw)
	}
	swarmID, _ := initRPC.Result.StructuredContent["swarm_id"].(string)
	snap, ok := mgr.GetSwarm(swarmID)
	if !ok || snap == nil || snap.CoordinatorConvID != convID {
		t.Fatalf("coordinator conv mismatch: snap=%+v want %q", snap, convID)
	}
}
