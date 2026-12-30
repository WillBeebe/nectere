package sidecarapi_test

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

type taskBridge struct {
	swarm.RemoteControlBridge
	sid   string
	calls atomic.Int32
}

func (b *taskBridge) TaskFari(_ context.Context, sid, caller string, req swarm.FariRequest) (*swarm.FariResponse, bool, error) {
	b.calls.Add(1)
	if sid != b.sid || caller != "coord-conv" || req.Action != "inbox" {
		return nil, false, nil
	}
	return &swarm.FariResponse{Threads: []swarm.FariThread{{Peer: "peer-a", Count: 1}}}, true, nil
}

type testEnv struct {
	mgr      *swarm.Manager
	exec     *mcp.Executor
	snap     *swarm.SwarmSnapshot
	execTok  string
	taskTok  string
	bridge   *taskBridge
	tok      string
	prevTok  string
	prevExp  time.Time
	grantOff func()
}

func newTestEnv(t *testing.T, prevExp time.Time) *testEnv {
	t.Helper()
	dir := t.TempDir()
	key, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dir, "vault.key"))
	if err != nil {
		t.Fatalf("LoadOrCreateVaultKey: %v", err)
	}
	mgr, err := swarm.NewManager(nil, dir, dir, swarm.NewLocalEncryptedBackend(filepath.Join(dir, "swarms"), key))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)
	iss, err := execauth.NewIssuer("sidecarapi-unit-test-hmac-key-0123456789")
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	mgr.SetExecAuthIssuer(iss)
	snap, err := mgr.InitSwarm(t.Context(), swarm.InitSwarmRequest{
		CoordinatorConvID: "coord-conv",
		GoalPurpose:       "Verify sidecarapi contracts",
		WorkspaceURIs:     []string{"file://" + dir},
		PermissionPolicy:  "strict",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	if _, err := mgr.SpawnMember(t.Context(), swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "coord-conv",
		Name:         "w-1",
		Role:         swarm.RoleWorker,
		Transport:    swarm.TransportExec,
		Brief:        "worker",
		StartParked:  true,
	}); err != nil {
		t.Fatalf("SpawnMember: %v", err)
	}
	env, ok := mgr.ExecAuthEnvelope(snap.SwarmID, "w-1")
	if !ok {
		t.Fatal("missing exec auth envelope for w-1")
	}
	bridge := &taskBridge{sid: snap.SwarmID}
	mgr.SetRemoteControlBridge(bridge)
	g, err := mgr.NewFariTaskGrant(t.Context(), snap.SwarmID, swarm.RoleCoordinator, "op-1")
	if err != nil {
		t.Fatalf("NewFariTaskGrant: %v", err)
	}
	g.Bind("coord-conv")
	taskTok := mgr.FariTaskToken(g.Scope())

	tok := "primary-token-unit"
	prevTok := "previous-token-unit"
	e := &mcp.Executor{
		Swarms:                 mgr,
		DataDir:                dir,
		Token:                  tok,
		PreviousToken:          prevTok,
		PreviousTokenExpiresAt: prevExp,
		HMACKey:                "hmac-unit-key",
		ExecAuth:               iss,
	}
	t.Cleanup(g.Close)
	return &testEnv{
		mgr:      mgr,
		exec:     e,
		snap:     snap,
		execTok:  env.ExecToken,
		taskTok:  taskTok,
		bridge:   bridge,
		tok:      tok,
		prevTok:  prevTok,
		prevExp:  prevExp,
		grantOff: g.Close,
	}
}

func doReq(h http.Handler, method, target string, hdrs map[string]string, body []byte) *httptest.ResponseRecorder {
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req := httptest.NewRequest(method, target, rdr)
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func assertSecurityHeaders(t *testing.T, h http.Header) {
	t.Helper()
	if got := h.Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("X-Content-Type-Options = %q, want nosniff", got)
	}
	if got := h.Get("Referrer-Policy"); got != "no-referrer" {
		t.Fatalf("Referrer-Policy = %q, want no-referrer", got)
	}
}

func TestSidecarAPI_AuthAndRouteIsolation(t *testing.T) {
	env := newTestEnv(t, time.Now().Add(time.Minute))
	cfg := sidecarapi.Config{
		Token:                  env.tok,
		PreviousToken:          env.prevTok,
		PreviousTokenExpiresAt: env.prevExp,
		Swarms:                 env.mgr,
		MCP:                    env.exec,
	}
	h := sidecarapi.NewLoopbackHandler(cfg, env.snap.SwarmID)

	if rec := doReq(h, http.MethodGet, "/api/swarms/"+env.snap.SwarmID, nil, nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth GET status=%d want 401", rec.Code)
	} else {
		assertSecurityHeaders(t, rec.Header())
	}
	if rec := doReq(h, http.MethodGet, "/api/swarms/other-swarm", map[string]string{"X-Sidecar-Token": env.tok}, nil); rec.Code != http.StatusNotFound {
		t.Fatalf("other swarm status=%d want 404", rec.Code)
	} else {
		assertSecurityHeaders(t, rec.Header())
	}
	if rec := doReq(h, http.MethodGet, "/api/mcp/call", map[string]string{"X-Sidecar-Token": env.tok}, nil); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /api/mcp/call status=%d want 405", rec.Code)
	} else {
		assertSecurityHeaders(t, rec.Header())
	}
	if rec := doReq(h, http.MethodGet, "/api/swarms/"+env.snap.SwarmID, map[string]string{"Authorization": "Bearer " + env.prevTok}, nil); rec.Code != http.StatusOK {
		t.Fatalf("active previous token status=%d want 200 body=%s", rec.Code, rec.Body.String())
	}
	if env.exec.ContextResolver != nil {
		t.Fatal("NewLoopbackHandler must not mutate MCP.ContextResolver")
	}

	expiredCfg := cfg
	expiredCfg.PreviousTokenExpiresAt = time.Now().Add(-time.Second)
	expiredH := sidecarapi.NewLoopbackHandler(expiredCfg, env.snap.SwarmID)
	if rec := doReq(expiredH, http.MethodGet, "/api/swarms/"+env.snap.SwarmID, map[string]string{"Authorization": "Bearer " + env.prevTok}, nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expired previous token status=%d want 401", rec.Code)
	}
}

func TestSidecarAPI_MCPCallDecodingAndBinding(t *testing.T) {
	env := newTestEnv(t, time.Now().Add(time.Minute))
	cfg := sidecarapi.Config{
		Token:  env.tok,
		Swarms: env.mgr,
		MCP:    env.exec,
	}
	h := sidecarapi.NewLoopbackHandler(cfg, env.snap.SwarmID)

	execHdr := map[string]string{execauth.HeaderExecToken: env.execTok, "Authorization": "Bearer " + env.execTok}
	for _, tc := range []struct {
		name string
		hdrs map[string]string
		body []byte
		want int
		sub  string
	}{
		{"empty_body", execHdr, nil, http.StatusOK, "unknown"},
		{"whitespace_body", execHdr, []byte("   \n\t "), http.StatusOK, "unknown"},
		{"top_level_null", execHdr, []byte("null"), http.StatusOK, "unknown"},
		{"omitted_args", execHdr, []byte(`{"name":"nex_swarm_status"}`), http.StatusOK, env.snap.SwarmID},
		{"null_args", execHdr, []byte(`{"name":"nex_swarm_status","arguments":null}`), http.StatusOK, env.snap.SwarmID},
		{"array_envelope", execHdr, []byte(`[]`), http.StatusBadRequest, "JSON object"},
		{"array_args", execHdr, []byte(`{"name":"nex_swarm_status","arguments":[]}`), http.StatusBadRequest, "JSON object"},
		{"string_args", execHdr, []byte(`{"name":"nex_swarm_status","arguments":"bad"}`), http.StatusBadRequest, "JSON object"},
		{"dup_arg_key", execHdr, []byte(`{"name":"nex_swarm_status","arguments":{"swarm_id":"a","swarm_id":"b"}}`), http.StatusBadRequest, "duplicate"},
		{"trailing_data", execHdr, []byte(`{"name":"nex_swarm_status"} {}`), http.StatusBadRequest, "after top-level value"},
		{"oversize_4MiB", execHdr, bytes.Repeat([]byte("a"), reviewhttp.MaxJSONBodyBytes+16), http.StatusRequestEntityTooLarge, "too large"},
		{"null_exec_tok", execHdr, []byte(`{"name":"nex_swarm_status","arguments":{"` + activeconv.CallerExecTokenField + `":null}}`), http.StatusForbidden, "exec token mismatch"},
		{"case_variant_tok", execHdr, []byte(`{"name":"nex_swarm_status","arguments":{"_Caller_Exec_Token":"wrong"}}`), http.StatusForbidden, "exec token mismatch"},
		{"non_string_tok", execHdr, []byte(`{"name":"nex_swarm_status","arguments":{"` + activeconv.CallerExecTokenField + `":123}}`), http.StatusForbidden, "exec token mismatch"},
		{"mismatch_tok", execHdr, []byte(`{"name":"nex_swarm_status","arguments":{"` + activeconv.CallerExecTokenField + `":"wrong"}}`), http.StatusForbidden, "exec token mismatch"},
		{"fari_task_ok", map[string]string{execauth.HeaderExecToken: env.taskTok}, []byte(`{"name":"nex_fari","arguments":{"swarm_id":"` + env.snap.SwarmID + `","action":"inbox"}}`), http.StatusOK, "peer-a"},
		{"fari_task_wrong_tool", map[string]string{execauth.HeaderExecToken: env.taskTok}, []byte(`{"name":"nex_swarm_status","arguments":{"swarm_id":"` + env.snap.SwarmID + `"}}`), http.StatusForbidden, "remote task permits only nex_fari"},
		{"fari_task_mixed_hdr", map[string]string{execauth.HeaderExecToken: env.taskTok, "X-Sidecar-Token": "wrong"}, []byte(`{"name":"nex_fari","arguments":{}}`), http.StatusUnauthorized, "unauthorized"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := doReq(h, http.MethodPost, "/api/mcp/call", tc.hdrs, tc.body)
			assertSecurityHeaders(t, rec.Header())
			if rec.Code != tc.want {
				t.Fatalf("status=%d want %d body=%s", rec.Code, tc.want, rec.Body.String())
			}
			if tc.sub != "" && !strings.Contains(rec.Body.String(), tc.sub) {
				t.Fatalf("body=%q missing %q", rec.Body.String(), tc.sub)
			}
		})
	}
}

func TestSidecarAPI_IsSidecarHeaderAuthStrict(t *testing.T) {
	cfg := sidecarapi.Config{Token: "tok"}
	rHeader := httptest.NewRequest(http.MethodPost, "/api/mcp/call", nil)
	rHeader.Header.Set("X-Sidecar-Token", "tok")
	if !cfg.IsSidecarHeaderAuth(rHeader) {
		t.Fatal("expected X-Sidecar-Token alone to pass IsSidecarHeaderAuth")
	}
	for _, mod := range []func(*http.Request){
		func(r *http.Request) { r.Header.Set("Authorization", "Bearer tok") },
		func(r *http.Request) { r.Header.Set(execauth.HeaderExecToken, "nexexec1.fake") },
		func(r *http.Request) { r.URL.RawQuery = "token=tok" },
		func(r *http.Request) { r.URL.RawQuery = "token=" },
	} {
		r := rHeader.Clone(rHeader.Context())
		r.Header = rHeader.Header.Clone()
		mod(r)
		if cfg.IsSidecarHeaderAuth(r) {
			t.Fatalf("expected IsSidecarHeaderAuth=false for modified request %s %v", r.URL.RawQuery, r.Header)
		}
	}
}

func TestSidecarAPI_HeadSwarmScopesAndCancel(t *testing.T) {
	env := newTestEnv(t, time.Now().Add(time.Minute))
	h := sidecarapi.NewLoopbackHandler(sidecarapi.Config{
		Token:  env.tok,
		Swarms: env.mgr,
		MCP:    env.exec,
	}, env.snap.SwarmID)

	for _, tc := range []struct {
		name   string
		method string
		hdrs   map[string]string
		want   int
		sub    string
	}{
		{"head_unauth", http.MethodHead, nil, http.StatusUnauthorized, ""},
		{"head_operator", http.MethodHead, map[string]string{"X-Sidecar-Token": env.tok}, http.StatusOK, ""},
		{"head_exec", http.MethodHead, map[string]string{execauth.HeaderExecToken: env.execTok}, http.StatusForbidden, "exec token scope forbids this endpoint"},
		{"head_fari_task", http.MethodHead, map[string]string{execauth.HeaderExecToken: env.taskTok}, http.StatusForbidden, "remote task permits only nex_fari"},
		{"post_swarm", http.MethodPost, map[string]string{"X-Sidecar-Token": env.tok}, http.StatusMethodNotAllowed, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := doReq(h, tc.method, "/api/swarms/"+env.snap.SwarmID, tc.hdrs, nil)
			assertSecurityHeaders(t, rec.Header())
			if rec.Code != tc.want {
				t.Fatalf("status=%d want %d body=%s", rec.Code, tc.want, rec.Body.String())
			}
			if tc.sub != "" && !strings.Contains(rec.Body.String(), tc.sub) {
				t.Fatalf("body=%q missing %q", rec.Body.String(), tc.sub)
			}
		})
	}

	// Operator GET receives routing only when operator; exec GET omits routing.
	opRec := doReq(h, http.MethodGet, "/api/swarms/"+env.snap.SwarmID, map[string]string{"X-Sidecar-Token": env.tok}, nil)
	execRec := doReq(h, http.MethodGet, "/api/swarms/"+env.snap.SwarmID, map[string]string{execauth.HeaderExecToken: env.execTok}, nil)
	var opMap, execMap map[string]any
	if err := json.Unmarshal(opRec.Body.Bytes(), &opMap); err != nil {
		t.Fatalf("unmarshal operator GET: %v", err)
	}
	if err := json.Unmarshal(execRec.Body.Bytes(), &execMap); err != nil {
		t.Fatalf("unmarshal exec GET: %v", err)
	}
	if _, has := execMap["routing"]; has {
		t.Fatal("scoped exec GET must omit operator-only routing field")
	}

	// Canceled request contexts leave swarm state unchanged and return matching JSON payloads on both routes.
	roBefore, _ := env.mgr.GetSwarmReadOnly(env.snap.SwarmID)
	bbBefore := env.mgr.CountBlackboard(env.snap.SwarmID, true)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	getReq := httptest.NewRequest(http.MethodGet, "/api/swarms/"+env.snap.SwarmID, nil).WithContext(ctx)
	getReq.Header.Set("X-Sidecar-Token", env.tok)
	getRec := httptest.NewRecorder()
	h.ServeHTTP(getRec, getReq)
	assertSecurityHeaders(t, getRec.Header())
	if getRec.Code != http.StatusOK || !strings.Contains(getRec.Body.String(), env.snap.SwarmID) {
		t.Fatalf("canceled GET status=%d body=%s", getRec.Code, getRec.Body.String())
	}

	req := httptest.NewRequest(http.MethodPost, "/api/mcp/call", bytes.NewReader([]byte(`{"name":"nex_swarm_status","arguments":{"swarm_id":"`+env.snap.SwarmID+`"}}`))).WithContext(ctx)
	req.Header.Set("X-Sidecar-Token", env.tok)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	assertSecurityHeaders(t, rec.Header())
	var res mcp.CallResult
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatalf("unmarshal canceled POST: %v", err)
	}
	if rec.Code != http.StatusOK || sidecarapi.FirstMCPText(res) == "" {
		t.Fatalf("canceled POST status=%d body=%s", rec.Code, rec.Body.String())
	}
	roAfter, _ := env.mgr.GetSwarmReadOnly(env.snap.SwarmID)
	if roAfter.BoardSeq != roBefore.BoardSeq || env.mgr.CountBlackboard(env.snap.SwarmID, true) != bbBefore {
		t.Fatalf("canceled requests mutated swarm state: seq %d->%d bb %d->%d", roBefore.BoardSeq, roAfter.BoardSeq, bbBefore, env.mgr.CountBlackboard(env.snap.SwarmID, true))
	}
}
