package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/reviewhttp"
	"github.com/WillBeebe/nectere/v2/internal/sidecarapi"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type parityFariBridge struct {
	swarm.RemoteControlBridge
	sid   string
	calls atomic.Int32
}

func (b *parityFariBridge) TaskFari(_ context.Context, sid, caller string, req swarm.FariRequest) (*swarm.FariResponse, bool, error) {
	b.calls.Add(1)
	if sid != b.sid || caller != "coord-parity" || req.Action != "inbox" {
		return nil, false, nil
	}
	return &swarm.FariResponse{Threads: []swarm.FariThread{{Peer: "parity-peer", Count: 2}}}, true, nil
}

type parityHarness struct {
	mgr     *swarm.Manager
	exec    *mcp.Executor
	snap    *swarm.SwarmSnapshot
	handler http.Handler
	execTok string
	taskTok string
	token   string
	prevTok string
	bridge  *parityFariBridge
	srv     *Server
}

func newParityHarness(t *testing.T, useFullServer bool) *parityHarness {
	t.Helper()
	dir := t.TempDir()
	key, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dir, "vault.key"))
	srvMust(t, err)
	mgr, err := swarm.NewManager(nil, dir, dir, swarm.NewLocalEncryptedBackend(filepath.Join(dir, "swarms"), key))
	srvMust(t, err)
	t.Cleanup(mgr.Close)

	iss, err := execauth.NewIssuer("sidecarapi-parity-hmac-key-0123456789")
	srvMust(t, err)
	mgr.SetExecAuthIssuer(iss)

	snap, err := mgr.InitSwarm(t.Context(), swarm.InitSwarmRequest{
		CoordinatorConvID: "coord-parity",
		GoalPurpose:       "X1 parity verification",
		WorkspaceURIs:     []string{"file://" + dir},
		PermissionPolicy:  "strict",
	})
	srvMust(t, err)

	if _, err := mgr.SpawnMember(t.Context(), swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "coord-parity",
		Name:         "w-1",
		Role:         swarm.RoleWorker,
		Transport:    swarm.TransportExec,
		Brief:        "parity worker",
		StartParked:  true,
	}); err != nil {
		t.Fatalf("SpawnMember: %v", err)
	}
	env, ok := mgr.ExecAuthEnvelope(snap.SwarmID, "w-1")
	if !ok {
		t.Fatal("missing exec auth envelope")
	}

	bridge := &parityFariBridge{sid: snap.SwarmID}
	mgr.SetRemoteControlBridge(bridge)
	g, err := mgr.NewFariTaskGrant(t.Context(), snap.SwarmID, swarm.RoleCoordinator, "op-parity")
	srvMust(t, err)
	t.Cleanup(g.Close)
	g.Bind("coord-parity")

	tok := "parity-primary-token"
	prevTok := "parity-prev-token"
	prevExp := time.Now().Add(time.Minute)
	e := &mcp.Executor{
		Swarms:                 mgr,
		DataDir:                dir,
		Token:                  tok,
		PreviousToken:          prevTok,
		PreviousTokenExpiresAt: prevExp,
		HMACKey:                "parity-hmac-key",
		ExecAuth:               iss,
	}

	h := &parityHarness{
		mgr:     mgr,
		exec:    e,
		snap:    snap,
		execTok: env.ExecToken,
		taskTok: mgr.FariTaskToken(g.Scope()),
		token:   tok,
		prevTok: prevTok,
		bridge:  bridge,
	}
	if useFullServer {
		srv := New(Config{
			DataDir:                dir,
			Token:                  tok,
			PreviousToken:          prevTok,
			PreviousTokenExpiresAt: prevExp,
			HMACKey:                e.HMACKey,
			MCP:                    e,
			Swarms:                 mgr,
		})
		t.Cleanup(srv.Close)
		h.srv = srv
		h.handler = srv.Handler()
	} else {
		h.handler = sidecarapi.NewLoopbackHandler(sidecarapi.Config{
			Token:                  tok,
			PreviousToken:          prevTok,
			PreviousTokenExpiresAt: prevExp,
			MCP:                    e,
			Swarms:                 mgr,
		}, snap.SwarmID)
	}
	return h
}

func doParityReq(ctx context.Context, h http.Handler, method, target string, hdrs map[string]string, body []byte) *httptest.ResponseRecorder {
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req := httptest.NewRequest(method, target, rdr).WithContext(ctx)
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestSidecarAPI_HeaderConstantsSingleSourceOfTruth(t *testing.T) {
	if HeaderConvID != sidecarapi.HeaderConvID || HeaderConvSig != sidecarapi.HeaderConvSig {
		t.Fatalf("header alias drift: server=(%q,%q) sidecarapi=(%q,%q)", HeaderConvID, HeaderConvSig, sidecarapi.HeaderConvID, sidecarapi.HeaderConvSig)
	}
}

func TestSidecarAPI_ServerAndLoopbackParity(t *testing.T) {
	full := newParityHarness(t, true)
	loop := newParityHarness(t, false)
	if loop.exec.ContextResolver != nil {
		t.Fatal("loopback sidecarapi handler mutated MCP.ContextResolver")
	}

	type reqCase struct {
		name      string
		method    string
		path      func(*parityHarness) string
		hdrs      func(*parityHarness) map[string]string
		body      func(*parityHarness) []byte
		cancel    bool
		wantCode  int
		wantSub   string
		checkJSON bool
	}

	execHdr := func(h *parityHarness) map[string]string {
		return map[string]string{execauth.HeaderExecToken: h.execTok, "Authorization": "Bearer " + h.execTok}
	}
	opHdr := func(h *parityHarness) map[string]string {
		return map[string]string{"X-Sidecar-Token": h.token}
	}
	taskHdr := func(h *parityHarness) map[string]string {
		return map[string]string{execauth.HeaderExecToken: h.taskTok}
	}
	swarmPath := func(h *parityHarness) string { return "/api/swarms/" + h.snap.SwarmID }
	mcpPath := func(*parityHarness) string { return "/api/mcp/call" }

	cases := []reqCase{
		{"get_swarm_unauth", http.MethodGet, swarmPath, nil, nil, false, http.StatusUnauthorized, "unauthorized", true},
		{"get_swarm_operator", http.MethodGet, swarmPath, opHdr, nil, false, http.StatusOK, `"swarm"`, false},
		{"get_swarm_prev_token", http.MethodGet, swarmPath, func(h *parityHarness) map[string]string {
			return map[string]string{"Authorization": "Bearer " + h.prevTok}
		}, nil, false, http.StatusOK, `"effective_stats"`, false},
		{"get_swarm_exec_scoped", http.MethodGet, swarmPath, execHdr, nil, false, http.StatusOK, `"blackboard_count"`, false},
		{"get_swarm_wrong_id", http.MethodGet, func(*parityHarness) string { return "/api/swarms/swm-wrong" }, opHdr, nil, false, http.StatusNotFound, "swarm not found", true},
		{"get_swarm_wrong_id_exec", http.MethodGet, func(*parityHarness) string { return "/api/swarms/swm-wrong" }, execHdr, nil, false, http.StatusForbidden, "exec token scope forbids this endpoint", true},
		{"head_swarm_unauth", http.MethodHead, swarmPath, nil, nil, false, http.StatusUnauthorized, "", true},
		{"head_swarm_operator", http.MethodHead, swarmPath, opHdr, nil, false, http.StatusOK, "", false},
		{"head_swarm_exec", http.MethodHead, swarmPath, execHdr, nil, false, http.StatusForbidden, "exec token scope forbids this endpoint", true},
		{"head_swarm_fari_task", http.MethodHead, swarmPath, taskHdr, nil, false, http.StatusForbidden, "remote task permits only nex_fari", true},
		{"post_swarm_405", http.MethodPost, swarmPath, opHdr, nil, false, http.StatusMethodNotAllowed, "", false},
		{"delete_swarm_405", http.MethodDelete, swarmPath, opHdr, nil, false, http.StatusMethodNotAllowed, "", false},
		{"get_mcp_405", http.MethodGet, mcpPath, opHdr, nil, false, http.StatusMethodNotAllowed, "", false},
		{"mcp_empty_body", http.MethodPost, mcpPath, execHdr, nil, false, http.StatusOK, "unknown", false},
		{"mcp_whitespace_body", http.MethodPost, mcpPath, execHdr, func(*parityHarness) []byte { return []byte(" \n\t ") }, false, http.StatusOK, "unknown", false},
		{"mcp_top_null", http.MethodPost, mcpPath, execHdr, func(*parityHarness) []byte { return []byte("null") }, false, http.StatusOK, "unknown", false},
		{"mcp_omitted_name", http.MethodPost, mcpPath, execHdr, func(*parityHarness) []byte { return []byte(`{}`) }, false, http.StatusOK, "unknown", false},
		{"mcp_null_name", http.MethodPost, mcpPath, execHdr, func(*parityHarness) []byte { return []byte(`{"name":null}`) }, false, http.StatusOK, "unknown", false},
		{"mcp_omitted_args", http.MethodPost, mcpPath, execHdr, func(*parityHarness) []byte { return []byte(`{"name":"nex_swarm_status"}`) }, false, http.StatusOK, "", false},
		{"mcp_null_args", http.MethodPost, mcpPath, execHdr, func(*parityHarness) []byte { return []byte(`{"name":"nex_swarm_status","arguments":null}`) }, false, http.StatusOK, "", false},
		{"mcp_non_object_env", http.MethodPost, mcpPath, execHdr, func(*parityHarness) []byte { return []byte(`[]`) }, false, http.StatusBadRequest, "JSON object", true},
		{"mcp_non_object_args", http.MethodPost, mcpPath, execHdr, func(*parityHarness) []byte { return []byte(`{"name":"nex_swarm_status","arguments":42}`) }, false, http.StatusBadRequest, "JSON object", true},
		{"mcp_dup_key", http.MethodPost, mcpPath, execHdr, func(*parityHarness) []byte {
			return []byte(`{"name":"nex_swarm_status","arguments":{"swarm_id":"a","swarm_id":"b"}}`)
		}, false, http.StatusBadRequest, "duplicate", true},
		{"mcp_trailing", http.MethodPost, mcpPath, execHdr, func(*parityHarness) []byte { return []byte(`{"name":"nex_swarm_status"} 123`) }, false, http.StatusBadRequest, "after top-level value", true},
		{"mcp_oversize", http.MethodPost, mcpPath, execHdr, func(*parityHarness) []byte { return bytes.Repeat([]byte("x"), reviewhttp.MaxJSONBodyBytes+8) }, false, http.StatusRequestEntityTooLarge, "too large", true},
		{"mcp_exec_tok_null", http.MethodPost, mcpPath, execHdr, func(*parityHarness) []byte {
			return []byte(`{"name":"nex_swarm_status","arguments":{"` + activeconv.CallerExecTokenField + `":null}}`)
		}, false, http.StatusForbidden, "exec token mismatch", true},
		{"mcp_exec_tok_case", http.MethodPost, mcpPath, execHdr, func(*parityHarness) []byte {
			return []byte(`{"name":"nex_swarm_status","arguments":{"_Caller_Exec_Token":"bad"}}`)
		}, false, http.StatusForbidden, "exec token mismatch", true},
		{"mcp_exec_tok_num", http.MethodPost, mcpPath, execHdr, func(*parityHarness) []byte {
			return []byte(`{"name":"nex_swarm_status","arguments":{"` + activeconv.CallerExecTokenField + `":9}}`)
		}, false, http.StatusForbidden, "exec token mismatch", true},
		{"mcp_exec_tok_mismatch", http.MethodPost, mcpPath, execHdr, func(*parityHarness) []byte {
			return []byte(`{"name":"nex_swarm_status","arguments":{"` + activeconv.CallerExecTokenField + `":"other"}}`)
		}, false, http.StatusForbidden, "exec token mismatch", true},
		{"mcp_fari_task_ok", http.MethodPost, mcpPath, taskHdr, func(h *parityHarness) []byte {
			return []byte(`{"name":"nex_fari","arguments":{"swarm_id":"` + h.snap.SwarmID + `","action":"inbox"}}`)
		}, false, http.StatusOK, "parity-peer", false},
		{"mcp_fari_task_denied", http.MethodPost, mcpPath, taskHdr, func(h *parityHarness) []byte {
			return []byte(`{"name":"nex_swarm_status","arguments":{"swarm_id":"` + h.snap.SwarmID + `"}}`)
		}, false, http.StatusForbidden, "remote task permits only nex_fari", true},
		{"mcp_fari_task_mixed_invalid_sidecar", http.MethodPost, mcpPath, func(h *parityHarness) map[string]string {
			return map[string]string{execauth.HeaderExecToken: h.taskTok, "X-Sidecar-Token": "invalid-sidecar"}
		}, func(h *parityHarness) []byte {
			return []byte(`{"name":"nex_fari","arguments":{"swarm_id":"` + h.snap.SwarmID + `","action":"inbox"}}`)
		}, false, http.StatusUnauthorized, "unauthorized", true},
		// Pre-X1 precedence: valid X-Sidecar-Token satisfies AuthMiddleware before
		// AuthenticateExecRequest runs, while IsSidecarHeaderAuth stays false because
		// X-Nectere-Exec-Token is present, so neither TaskFari nor sidecar-header auth triggers.
		{"mcp_fari_task_mixed_valid_sidecar", http.MethodPost, mcpPath, func(h *parityHarness) map[string]string {
			return map[string]string{execauth.HeaderExecToken: h.taskTok, "X-Sidecar-Token": h.token}
		}, func(h *parityHarness) []byte {
			return []byte(`{"name":"nex_fari","arguments":{"swarm_id":"` + h.snap.SwarmID + `","action":"inbox"}}`)
		}, false, http.StatusOK, `"isError":true`, false},
		{"get_swarm_canceled", http.MethodGet, swarmPath, opHdr, nil, true, http.StatusOK, `"effective_stats"`, false},
		{"mcp_canceled", http.MethodPost, mcpPath, opHdr, func(h *parityHarness) []byte {
			return []byte(`{"name":"nex_swarm_status","arguments":{"swarm_id":"` + h.snap.SwarmID + `"}}`)
		}, true, http.StatusOK, `"content"`, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			if tc.cancel {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			var fHdrs, lHdrs map[string]string
			if tc.hdrs != nil {
				fHdrs = tc.hdrs(full)
				lHdrs = tc.hdrs(loop)
			}
			var fBody, lBody []byte
			if tc.body != nil {
				fBody = tc.body(full)
				lBody = tc.body(loop)
			}
			snapState := func(h *parityHarness) (uint64, int, int32) {
				ro, ok := h.mgr.GetSwarmReadOnly(h.snap.SwarmID)
				if !ok || ro == nil {
					t.Fatalf("missing swarm snapshot %s", h.snap.SwarmID)
				}
				return ro.BoardSeq, h.mgr.CountBlackboard(h.snap.SwarmID, true), h.bridge.calls.Load()
			}
			fSeqBefore, fBBBefore, fBridgeBefore := snapState(full)
			lSeqBefore, lBBBefore, lBridgeBefore := snapState(loop)

			fRec := doParityReq(ctx, full.handler, tc.method, tc.path(full), fHdrs, fBody)
			lRec := doParityReq(ctx, loop.handler, tc.method, tc.path(loop), lHdrs, lBody)

			fSeqAfter, fBBAfter, fBridgeAfter := snapState(full)
			lSeqAfter, lBBAfter, lBridgeAfter := snapState(loop)

			assertSec := func() {
				t.Helper()
				for label, hdr := range map[string]http.Header{"full": fRec.Header(), "loop": lRec.Header()} {
					if hdr.Get("X-Content-Type-Options") != "nosniff" || hdr.Get("Referrer-Policy") != "no-referrer" {
						t.Fatalf("%s missing security headers: %v", label, hdr)
					}
				}
			}

			// Note: loopback restricts outer mux to exact swarmID, so swm-wrong returns
			// ServeMux's 404 before HandleGetSwarm (404 JSON on full server; 403 on full server for exec).
			if tc.name == "get_swarm_wrong_id" {
				if fRec.Code != http.StatusNotFound || !strings.Contains(fRec.Body.String(), "swarm not found") {
					t.Fatalf("full server wrong_id status=%d body=%q", fRec.Code, fRec.Body.String())
				}
				if lRec.Code != http.StatusNotFound {
					t.Fatalf("loopback exact-ID wrong_id status=%d want 404", lRec.Code)
				}
				assertSec()
				return
			}
			// Note: full server registers catch-all "GET /" static handler so GET /api/mcp/call
			// yields 404 there while loopback (no static catch-all) yields 405.
			if tc.name == "get_mcp_405" {
				if fRec.Code != http.StatusNotFound {
					t.Fatalf("full server GET /api/mcp/call status=%d want 404 (catch-all GET /)", fRec.Code)
				}
				if lRec.Code != http.StatusMethodNotAllowed {
					t.Fatalf("loopback GET /api/mcp/call status=%d want 405", lRec.Code)
				}
				assertSec()
				return
			}
			if tc.name == "get_swarm_wrong_id_exec" {
				if fRec.Code != http.StatusForbidden || !strings.Contains(fRec.Body.String(), "exec token scope forbids this endpoint") {
					t.Fatalf("full server wrong_id_exec status=%d body=%q want 403", fRec.Code, fRec.Body.String())
				}
				if lRec.Code != http.StatusNotFound {
					t.Fatalf("loopback exact-ID wrong_id_exec status=%d want 404", lRec.Code)
				}
				assertSec()
				return
			}

			if fRec.Code != tc.wantCode || lRec.Code != tc.wantCode {
				t.Fatalf("status mismatch: full=%d (%s) loop=%d (%s) want=%d", fRec.Code, fRec.Body.String(), lRec.Code, lRec.Body.String(), tc.wantCode)
			}
			assertSec()
			if tc.wantSub != "" {
				if !strings.Contains(fRec.Body.String(), tc.wantSub) || !strings.Contains(lRec.Body.String(), tc.wantSub) {
					t.Fatalf("body missing %q: full=%q loop=%q", tc.wantSub, fRec.Body.String(), lRec.Body.String())
				}
			}
			if tc.checkJSON && fRec.Body.String() != lRec.Body.String() {
				t.Fatalf("exact JSON mismatch:\nfull=%s\nloop=%s", fRec.Body.String(), lRec.Body.String())
			}
			if tc.name == "mcp_fari_task_mixed_invalid_sidecar" || tc.name == "mcp_fari_task_mixed_valid_sidecar" {
				for label, hdr := range map[string]http.Header{"full": fRec.Header(), "loop": lRec.Header()} {
					if ct := hdr.Get("Content-Type"); ct != "application/json" {
						t.Fatalf("%s Content-Type=%q want application/json", label, ct)
					}
				}
				if fBridgeAfter != fBridgeBefore || lBridgeAfter != lBridgeBefore {
					t.Fatalf("mixed credentials must not invoke TaskFari bridge: full=%d->%d loop=%d->%d", fBridgeBefore, fBridgeAfter, lBridgeBefore, lBridgeAfter)
				}
				if fSeqAfter != fSeqBefore || fBBAfter != fBBBefore || lSeqAfter != lSeqBefore || lBBAfter != lBBBefore {
					t.Fatalf("mixed credentials mutated swarm state: full=(%d->%d,%d->%d) loop=(%d->%d,%d->%d)", fSeqBefore, fSeqAfter, fBBBefore, fBBAfter, lSeqBefore, lSeqAfter, lBBBefore, lBBAfter)
				}
				if tc.name == "mcp_fari_task_mixed_valid_sidecar" {
					fNorm := strings.ReplaceAll(fRec.Body.String(), full.snap.SwarmID, "<SWARM>")
					lNorm := strings.ReplaceAll(lRec.Body.String(), loop.snap.SwarmID, "<SWARM>")
					if fNorm != lNorm {
						t.Fatalf("mixed valid sidecar normalized body mismatch:\nfull=%s\nloop=%s", fNorm, lNorm)
					}
				}
			}
			if tc.cancel {
				for label, hdr := range map[string]http.Header{"full": fRec.Header(), "loop": lRec.Header()} {
					if ct := hdr.Get("Content-Type"); ct != "application/json" {
						t.Fatalf("%s Content-Type=%q want application/json", label, ct)
					}
				}
				if fSeqAfter != fSeqBefore || fBBAfter != fBBBefore || fBridgeAfter != fBridgeBefore ||
					lSeqAfter != lSeqBefore || lBBAfter != lBBBefore || lBridgeAfter != lBridgeBefore {
					t.Fatalf("canceled request mutated state: full=(seq %d->%d, bb %d->%d, bridge %d->%d) loop=(seq %d->%d, bb %d->%d, bridge %d->%d)",
						fSeqBefore, fSeqAfter, fBBBefore, fBBAfter, fBridgeBefore, fBridgeAfter,
						lSeqBefore, lSeqAfter, lBBBefore, lBBAfter, lBridgeBefore, lBridgeAfter)
				}
				if tc.name == "get_swarm_canceled" {
					var fObj, lObj map[string]any
					if err := json.Unmarshal(fRec.Body.Bytes(), &fObj); err != nil {
						t.Fatalf("full unmarshal: %v", err)
					}
					if err := json.Unmarshal(lRec.Body.Bytes(), &lObj); err != nil {
						t.Fatalf("loop unmarshal: %v", err)
					}
					fSwarm, _ := fObj["swarm"].(map[string]any)
					lSwarm, _ := lObj["swarm"].(map[string]any)
					if fSwarm["swarm_id"] != full.snap.SwarmID || lSwarm["swarm_id"] != loop.snap.SwarmID {
						t.Fatalf("canceled GET swarm_id mismatch: full=%v loop=%v", fSwarm["swarm_id"], lSwarm["swarm_id"])
					}
					for _, k := range []string{"effective_stats", "ready_tasks", "orphan_hints", "blackboard_count"} {
						fb, _ := json.Marshal(fObj[k])
						lb, _ := json.Marshal(lObj[k])
						if !bytes.Equal(fb, lb) {
							t.Fatalf("canceled GET field %q mismatch: full=%s loop=%s", k, fb, lb)
						}
					}
				}
				if tc.name == "mcp_canceled" {
					var fRes, lRes mcp.CallResult
					if err := json.Unmarshal(fRec.Body.Bytes(), &fRes); err != nil {
						t.Fatalf("full unmarshal CallResult: %v", err)
					}
					if err := json.Unmarshal(lRec.Body.Bytes(), &lRes); err != nil {
						t.Fatalf("loop unmarshal CallResult: %v", err)
					}
					if fRes.IsError != lRes.IsError || len(fRes.Content) == 0 || len(lRes.Content) == 0 {
						t.Fatalf("canceled POST shape mismatch: full=(err=%v,n=%d) loop=(err=%v,n=%d)", fRes.IsError, len(fRes.Content), lRes.IsError, len(lRes.Content))
					}
					norm := func(s string, snap *swarm.SwarmSnapshot) string {
						var pairs []string
						pairs = append(pairs, snap.SwarmID, "<SWARM>")
						if snap.NexumGoalID != "" {
							pairs = append(pairs, snap.NexumGoalID, "<GOAL>")
							if len(snap.NexumGoalID) >= 16 {
								pairs = append(pairs, snap.NexumGoalID[:16], "<GOAL>")
							}
						}
						if snap.NexumPlanHead != "" {
							pairs = append(pairs, snap.NexumPlanHead, "<PLAN>")
							if len(snap.NexumPlanHead) >= 16 {
								pairs = append(pairs, snap.NexumPlanHead[:16], "<PLAN>")
							}
						}
						return strings.NewReplacer(pairs...).Replace(s)
					}
					fTxt := norm(fRes.Content[0].Text, full.snap)
					lTxt := norm(lRes.Content[0].Text, loop.snap)
					if fTxt == "" || fTxt != lTxt {
						t.Fatalf("canceled POST text mismatch:\nfull=%q\nloop=%q", fTxt, lTxt)
					}
				}
			}
			if tc.name == "get_swarm_exec_scoped" {
				for label, raw := range map[string][]byte{"full": fRec.Body.Bytes(), "loop": lRec.Body.Bytes()} {
					var obj map[string]any
					if err := json.Unmarshal(raw, &obj); err != nil {
						t.Fatalf("%s unmarshal: %v", label, err)
					}
					if _, has := obj["routing"]; has {
						t.Fatalf("%s scoped GET leaked operator routing", label)
					}
				}
			}
		})
	}

	// Side-effect parity: mutating blackboard via verified exec token updates both managers
	// and bumps full server's bbVersion while leaving loop's ContextResolver nil.
	bbBefore := full.srv.bbVersion.Load()
	postBB := func(h *parityHarness) *httptest.ResponseRecorder {
		body := []byte(`{"name":"nex_blackboard_put","arguments":{"swarm_id":"` + h.snap.SwarmID + `","kind":"finding","title":"parity","body":"ok"}}`)
		return doParityReq(t.Context(), h.handler, http.MethodPost, "/api/mcp/call", execHdr(h), body)
	}
	fBB := postBB(full)
	lBB := postBB(loop)
	if fBB.Code != http.StatusOK || lBB.Code != http.StatusOK {
		t.Fatalf("blackboard_put statuses: full=%d loop=%d", fBB.Code, lBB.Code)
	}
	if strings.Contains(fBB.Body.String(), `"isError":true`) || strings.Contains(lBB.Body.String(), `"isError":true`) {
		t.Fatalf("blackboard_put returned error: full=%s loop=%s", fBB.Body.String(), lBB.Body.String())
	}
	if full.mgr.CountBlackboard(full.snap.SwarmID, true) != loop.mgr.CountBlackboard(loop.snap.SwarmID, true) {
		t.Fatal("blackboard count diverged between full server and loopback handler")
	}
	if full.srv.bbVersion.Load() <= bbBefore {
		t.Fatal("full server OnMCPToolSuccess hook did not bump bbVersion")
	}
	if loop.exec.ContextResolver != nil {
		t.Fatal("loopback handler mutated MCP.ContextResolver")
	}
}
