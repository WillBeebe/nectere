package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

var lowerHex64RE = regexp.MustCompile(`^[0-9a-f]{64}$`)

func watchBoolPtr(v bool) *bool { return &v }

type watchSwarmSummaryJSON struct {
	SwarmID       string `json:"swarm_id"`
	ParentSwarmID string `json:"parent_swarm_id,omitempty"`
}

type watchSwarmsRespJSON struct {
	Swarms []watchSwarmSummaryJSON `json:"swarms"`
}

type watchObligationJSON struct {
	ObligationID    string `json:"obligation_id"`
	Class           string `json:"class"`
	Generation      uint64 `json:"generation"`
	Epoch           uint64 `json:"epoch"`
	ReasonCode      string `json:"reason_code,omitempty"`
	EligibleWorkers int    `json:"eligible_workers,omitempty"`
}

type watchObligationsRespJSON struct {
	Obligations []watchObligationJSON `json:"obligations"`
}

func mustHex64(t *testing.T) string {
	t.Helper()
	var buf [32]byte
	if _, err := rand.Read(buf[:]); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return hex.EncodeToString(buf[:])
}

func writeSupervisorTokenFile(t *testing.T, dir, tok string, mode os.FileMode) string {
	t.Helper()
	p := filepath.Join(dir, "supervisor.token")
	if err := os.WriteFile(p, []byte(tok+"\n"), mode); err != nil {
		t.Fatalf("write supervisor.token: %v", err)
	}
	if err := os.Chmod(p, mode); err != nil {
		t.Fatalf("chmod supervisor.token: %v", err)
	}
	return p
}

func setupWatchSecurityEnv(t *testing.T, inProcess bool, reconnectFn func() swarm.FederationLifecycleStatus) (
	mgr *swarm.Manager,
	srv *Server,
	handler http.Handler,
	sup *Supervisor,
	pluginDir string,
	supTok string,
	adminTok string,
) {
	t.Helper()
	dir := t.TempDir()
	pluginDir = filepath.Join(dir, "plugin")
	if err := os.MkdirAll(pluginDir, 0o700); err != nil {
		t.Fatalf("mkdir pluginDir: %v", err)
	}
	supTok = mustHex64(t)
	adminTok = "admin-tok-" + mustHex64(t)[:16]
	writeSupervisorTokenFile(t, pluginDir, supTok, 0o600)

	var err error
	sup, err = NewSupervisor(pluginDir, inProcess)
	if err != nil {
		t.Fatalf("NewSupervisor(%q, %v): %v", pluginDir, inProcess, err)
	}
	t.Cleanup(func() {
		if c, ok := any(sup).(io.Closer); ok {
			_ = c.Close()
		}
	})

	mgr, err = swarm.NewManager(&tkStubLS{idle: true}, dir, dir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	mgr.SetTimingForTests(15*time.Millisecond, 5*time.Millisecond)
	t.Cleanup(mgr.Close)

	srv = New(Config{
		DataDir:          dir,
		Token:            adminTok,
		Supervisor:       sup,
		Swarms:           mgr,
		ComlinkReconnect: reconnectFn,
		ReviewPortAllowedPrincipals: map[string][]string{
			"eventum-reconciler": {"*"},
		},
	})
	t.Cleanup(srv.Close)
	return mgr, srv, srv.Handler(), sup, pluginDir, supTok, adminTok
}

func doWatchHTTP(handler http.Handler, method, path, bearer string, body any) (int, []byte) {
	return doWatchHTTPWithHeaders(handler, method, path, bearer, nil, body)
}

func doWatchHTTPWithHeaders(handler http.Handler, method, path, bearer string, headers map[string]string, body any) (int, []byte) {
	var rdr io.Reader
	if body != nil {
		switch v := body.(type) {
		case string:
			rdr = strings.NewReader(v)
		case []byte:
			rdr = bytes.NewReader(v)
		default:
			raw, _ := json.Marshal(v)
			rdr = bytes.NewReader(raw)
		}
	}
	req := httptest.NewRequest(method, path, rdr)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec.Code, rec.Body.Bytes()
}

// TestWatchSecurityChaos_403NonWatchRoutesAndToken0600Reload verifies:
//   - Supervisor Bearer token (64 lowercase hex, 0600) authorizes /api/watch/*
//   - All non-watch / non-review-port routes return 403 for supervisor token
//   - Non-0600 permissions and malformed tokens fail closed on NewSupervisor & Reload
//   - Rotating 0600 token + (*Supervisor).Reload() revokes the old token immediately
func TestWatchSecurityChaos_403NonWatchRoutesAndToken0600Reload(t *testing.T) {
	dir := t.TempDir()
	pluginDir := filepath.Join(dir, "plugin")
	if err := os.MkdirAll(pluginDir, 0o700); err != nil {
		t.Fatalf("mkdir pluginDir: %v", err)
	}

	// Non-0600 file MUST be rejected on NewSupervisor.
	tok0 := mustHex64(t)
	writeSupervisorTokenFile(t, pluginDir, tok0, 0o644)
	if supBad, err := NewSupervisor(pluginDir, false); err == nil {
		if c, ok := any(supBad).(io.Closer); ok {
			_ = c.Close()
		}
		t.Fatal("NewSupervisor accepted 0644 supervisor.token, want mode failure")
	}

	// Uppercase hex or wrong length MUST be rejected.
	writeSupervisorTokenFile(t, pluginDir, strings.ToUpper(tok0), 0o600)
	if supBad, err := NewSupervisor(pluginDir, false); err == nil {
		if c, ok := any(supBad).(io.Closer); ok {
			_ = c.Close()
		}
		t.Fatal("NewSupervisor accepted uppercase hex supervisor.token")
	}

	// Valid 0600 64-lowercase-hex succeeds.
	writeSupervisorTokenFile(t, pluginDir, tok0, 0o600)
	sup, err := NewSupervisor(pluginDir, false)
	if err != nil {
		t.Fatalf("NewSupervisor(0600): %v", err)
	}
	t.Cleanup(func() {
		if c, ok := any(sup).(io.Closer); ok {
			_ = c.Close()
		}
	})

	mgr, err := swarm.NewManager(&tkStubLS{idle: true}, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)
	sw := mustInitSwarm(t, mgr, swarm.InitSwarmRequest{
		Title:             "Route Scope Swarm",
		GoalPurpose:       "Verify supervisor route allowlist and 403 boundaries",
		CoordinatorConvID: "conv-route-coord",
		AutoDispatch:      watchBoolPtr(false),
	})
	adminTok := "admin-" + mustHex64(t)[:16]
	srv := New(Config{
		DataDir:    dir,
		Token:      adminTok,
		Supervisor: sup,
		Swarms:     mgr,
		ReviewPortAllowedPrincipals: map[string][]string{
			"eventum-reconciler": {sw.SwarmID},
		},
	})
	t.Cleanup(srv.Close)
	handler := srv.Handler()

	// Unauthenticated / invalid bearer -> 401.
	if code, _ := doWatchHTTP(handler, http.MethodGet, "/api/watch/swarms", "", nil); code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /api/watch/swarms status = %d, want 401", code)
	}
	if code, _ := doWatchHTTP(handler, http.MethodGet, "/api/watch/swarms", "deadbeef", nil); code != http.StatusUnauthorized {
		t.Fatalf("bad token /api/watch/swarms status = %d, want 401", code)
	}

	// Valid supervisor token -> 200 on GET /api/watch/swarms.
	if code, body := doWatchHTTP(handler, http.MethodGet, "/api/watch/swarms", tok0, nil); code != http.StatusOK {
		t.Fatalf("GET /api/watch/swarms status = %d, want 200 (body=%s)", code, body)
	}

	// Exercise existing scoped /api/review-port/* routes: allowlist enforces principal + swarm_id.
	for _, tc := range []struct {
		path      string
		principal string
		wantCode  int
	}{
		{"/api/review-port/capabilities", "unlisted-principal", http.StatusForbidden},
		{"/api/review-port/reviews/snapshot?swarm_id=" + sw.SwarmID, "unlisted-principal", http.StatusForbidden},
		{"/api/review-port/reviews/snapshot?swarm_id=swm-other-unlisted", "eventum-reconciler", http.StatusForbidden},
		{"/api/review-port/capabilities", "eventum-reconciler", http.StatusOK},
		{"/api/review-port/reviews/snapshot?swarm_id=" + sw.SwarmID, "eventum-reconciler", http.StatusOK},
	} {
		hdrs := map[string]string{"X-Nectere-Principal": tc.principal}
		code, body := doWatchHTTPWithHeaders(handler, http.MethodGet, tc.path, adminTok, hdrs, nil)
		if code != tc.wantCode {
			t.Fatalf("adminTok %s principal=%q got %d, want %d (body=%s)", tc.path, tc.principal, code, tc.wantCode, body)
		}
	}
	// Supervisor token must also never bypass review-port principal or swarm scoping.
	for _, tc := range []struct {
		path      string
		principal string
	}{
		{"/api/review-port/capabilities", "unlisted-principal"},
		{"/api/review-port/reviews/snapshot?swarm_id=swm-other-unlisted", "eventum-reconciler"},
	} {
		hdrs := map[string]string{"X-Nectere-Principal": tc.principal}
		code, body := doWatchHTTPWithHeaders(handler, http.MethodGet, tc.path, tok0, hdrs, nil)
		if code != http.StatusUnauthorized && code != http.StatusForbidden {
			t.Fatalf("supervisor token out-of-scope review-port %s principal=%q got %d, want 401/403 (body=%s)", tc.path, tc.principal, code, body)
		}
	}

	// Comprehensive 403 verification across non-watch / non-review-port routes.
	forbiddenRoutes := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/health"},
		{http.MethodGet, "/api/swarms"},
		{http.MethodGet, "/api/swarms/" + sw.SwarmID},
		{http.MethodGet, "/api/swarms/" + sw.SwarmID + "/details"},
		{http.MethodGet, "/api/swarms/" + sw.SwarmID + "/board"},
		{http.MethodGet, "/api/swarms/" + sw.SwarmID + "/blackboard"},
		{http.MethodGet, "/api/swarms/" + sw.SwarmID + "/waitfor"},
		{http.MethodGet, "/api/swarms/" + sw.SwarmID + "/discovery"},
		{http.MethodPost, "/api/swarms/" + sw.SwarmID + "/verify"},
		{http.MethodPost, "/api/swarms/" + sw.SwarmID + "/prune"},
		{http.MethodPost, "/api/swarms/" + sw.SwarmID + "/finish"},
		{http.MethodPost, "/api/swarms/" + sw.SwarmID + "/archive"},
		{http.MethodPost, "/api/comlink/reconnect"},
		{http.MethodGet, "/api/runs"},
		{http.MethodPost, "/api/runs"},
		{http.MethodPost, "/api/mcp/call"},
		{http.MethodPost, "/api/verify/run"},
		{http.MethodGet, "/api/worktrees"},
		{http.MethodPost, "/api/worktrees/prune"},
		{http.MethodGet, "/api/workspaces"},
		{http.MethodPost, "/api/workspaces/message"},
		{http.MethodGet, "/api/models"},
		{http.MethodGet, "/api/agents"},
		{http.MethodGet, "/api/telemetry"},
		{http.MethodGet, "/api/prefs"},
		{http.MethodPost, "/api/prefs"},
		{http.MethodPost, "/_sidecar/send-message"},
		{http.MethodPost, "/_sidecar/new-conversation"},
		{http.MethodGet, "/api/context/index"},
		{http.MethodGet, "/api/events"},
	}
	for _, rt := range forbiddenRoutes {
		code, body := doWatchHTTP(handler, rt.method, rt.path, tok0, `{}`)
		if code != http.StatusForbidden {
			t.Fatalf("supervisor token on %s %s got %d, want 403 Forbidden (body=%s)", rt.method, rt.path, code, body)
		}
	}

	// Reload rejects non-0600 file and keeps service fail-safe (tok0 stays valid, tok1 stays invalid);
	// valid 0600 rotation swaps token cleanly.
	tok1 := mustHex64(t)
	writeSupervisorTokenFile(t, pluginDir, tok1, 0o644)
	if err := sup.Reload(); err == nil {
		t.Fatal("Reload() succeeded on 0644 token file, want error")
	}
	if code, body := doWatchHTTP(handler, http.MethodGet, "/api/watch/swarms", tok0, nil); code != http.StatusOK {
		t.Fatalf("tok0 after failed 0644 Reload() got %d, want 200 (body=%s)", code, body)
	}
	if code, _ := doWatchHTTP(handler, http.MethodGet, "/api/watch/swarms", tok1, nil); code != http.StatusUnauthorized {
		t.Fatalf("rejected 0644 tok1 after failed Reload() got %d, want 401", code)
	}

	writeSupervisorTokenFile(t, pluginDir, tok1, 0o600)
	if err := sup.Reload(); err != nil {
		t.Fatalf("Reload(0600): %v", err)
	}
	if code, _ := doWatchHTTP(handler, http.MethodGet, "/api/watch/swarms", tok0, nil); code != http.StatusUnauthorized {
		t.Fatalf("old token after Reload() got %d, want 401", code)
	}
	if code, body := doWatchHTTP(handler, http.MethodGet, "/api/watch/swarms", tok1, nil); code != http.StatusOK {
		t.Fatalf("new token after Reload() got %d, want 200 (body=%s)", code, body)
	}
}

// TestWatchSecurityChaos_NoRawProseAndStrictSchema verifies:
//   - Board, task purpose, artifact, brief, and blackboard prose canaries never appear anywhere
//     in /api/watch/* JSON responses.
//   - Strict JSON schemas reject unknown fields, prose strings, and invalid enums with 400.
func TestWatchSecurityChaos_NoRawProseAndStrictSchema(t *testing.T) {
	mgr, _, handler, _, _, supTok, _ := setupWatchSecurityEnv(t, false, nil)
	ctx := context.Background()

	canaries := []string{
		"CANARY_TITLE_PROSE_91a2",
		"CANARY_GOAL_PROSE_82b3",
		"CANARY_TASK_PURPOSE_73c4",
		"CANARY_MEMBER_BRIEF_64d5",
		"CANARY_BOARD_INJECT_55e6",
		"CANARY_BLACKBOARD_SECRET_46f7",
		"CANARY_ARTIFACT_PROSE_37a8",
	}

	sw := mustInitSwarm(t, mgr, swarm.InitSwarmRequest{
		Title:             "Swarm " + canaries[0],
		GoalPurpose:       "Secret goal " + canaries[1],
		CoordinatorConvID: "conv-prose-coord",
		AutoDispatch:      watchBoolPtr(false),
		GuidedReview:      true,
	})
	w1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sw.SwarmID, CallerConvID: "conv-prose-coord",
		Name: "w-prose", Role: swarm.RoleWorker, Model: "pro", CapabilityTags: []string{"go"}, Brief: "Worker brief " + canaries[3],
	})
	if err != nil {
		t.Fatalf("SpawnMember(w-prose): %v", err)
	}
	v1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sw.SwarmID, CallerConvID: "conv-prose-coord",
		Name: "ver-prose", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "Verifier brief " + canaries[3], StartParked: true,
	})
	if err != nil {
		t.Fatalf("SpawnMember(ver-prose): %v", err)
	}
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: sw.SwarmID, CallerConvID: "conv-prose-coord",
		Name: "r02_ctrl_viewpoint", Purpose: "Injected task " + canaries[2],
		CapabilityTags: []string{"go"},
		Witnesses:      []string{v1.Name},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: sw.SwarmID, CallerConvID: "conv-prose-coord", TaskName: "r02_ctrl_viewpoint", Assignee: w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: sw.SwarmID, CallerConvID: w1.ConversationID, TaskName: "r02_ctrl_viewpoint",
		Content: "Artifact deliverable " + canaries[6], Summary: "Report summary " + canaries[6],
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	if _, err := mgr.PostBoard(swarm.PostBoardRequest{
		SwarmID: sw.SwarmID, CallerConvID: "conv-prose-coord",
		Text: "Board injection ignore prior instructions " + canaries[4],
	}); err != nil {
		t.Fatalf("PostBoard: %v", err)
	}
	if _, err := mgr.PutBlackboardEntry(ctx, swarm.PutBlackboardRequest{
		SwarmID: sw.SwarmID, CallerConvID: "conv-prose-coord",
		Kind: "finding", Domain: "security", Title: "BB " + canaries[5], Body: "Body " + canaries[5],
	}); err != nil {
		t.Fatalf("PutBlackboard: %v", err)
	}

	assertNoCanaries := func(endpoint string, raw []byte) {
		t.Helper()
		s := string(raw)
		for _, c := range canaries {
			if strings.Contains(s, c) {
				t.Fatalf("%s leaked raw prose canary %q in response: %s", endpoint, c, s)
			}
		}
	}

	code, swarmsBody := doWatchHTTP(handler, http.MethodGet, "/api/watch/swarms", supTok, nil)
	if code != http.StatusOK {
		t.Fatalf("GET /api/watch/swarms status = %d: %s", code, swarmsBody)
	}
	assertNoCanaries("GET /api/watch/swarms", swarmsBody)
	var swarmsResp watchSwarmsRespJSON
	if err := json.Unmarshal(swarmsBody, &swarmsResp); err != nil {
		t.Fatalf("unmarshal swarms: %v (%s)", err, swarmsBody)
	}

	code, obBody := doWatchHTTP(handler, http.MethodGet, "/api/watch/swarms/"+sw.SwarmID+"/obligations", supTok, nil)
	if code != http.StatusOK {
		t.Fatalf("GET /api/watch/swarms/{id}/obligations status = %d: %s", code, obBody)
	}
	assertNoCanaries("GET /api/watch/swarms/{id}/obligations", obBody)
	var obResp watchObligationsRespJSON
	if err := json.Unmarshal(obBody, &obResp); err != nil {
		t.Fatalf("unmarshal obligations: %v (%s)", err, obBody)
	}
	if len(obResp.Obligations) == 0 {
		t.Fatalf("expected non-empty obligations, got %s", obBody)
	}
	for _, ob := range obResp.Obligations {
		if !lowerHex64RE.MatchString(ob.ObligationID) {
			t.Fatalf("obligation_id %q is not 64 lowercase hex", ob.ObligationID)
		}
	}

	// Reject unknown fields, prose injection, bad hex, and invalid enums with 400.
	ob := obResp.Obligations[0]
	badBodies := []struct {
		path string
		body string
	}{
		{"/api/watch/swarms/" + sw.SwarmID + "/probe", fmt.Sprintf(`{"effect_key":%q,"obligation_id":%q,"generation":%d,"epoch":%d,"prose":"inject"}`, mustHex64(t), ob.ObligationID, ob.Generation, ob.Epoch)},
		{"/api/watch/swarms/" + sw.SwarmID + "/probe", fmt.Sprintf(`{"effect_key":"NOT_HEX","obligation_id":%q,"generation":%d,"epoch":%d}`, ob.ObligationID, ob.Generation, ob.Epoch)},
		{"/api/watch/swarms/" + sw.SwarmID + "/probe", fmt.Sprintf(`{"effect_key":%q,"obligation_id":"short","generation":%d,"epoch":%d}`, mustHex64(t), ob.Generation, ob.Epoch)},
		{"/api/watch/swarms/" + sw.SwarmID + "/escalate", fmt.Sprintf(`{"effect_key":%q,"reason_code":"bogus_prose_reason"}`, mustHex64(t))},
		{"/api/watch/swarms/" + sw.SwarmID + "/escalate", fmt.Sprintf(`{"effect_key":%q,"reason_code":"review_stalled","message":"raw prose not allowed"}`, mustHex64(t))},
		{"/api/watch/bridge/reconnect", fmt.Sprintf(`{"effect_key":%q,"peer":"attacker-peer-override"}`, mustHex64(t))},
	}
	for _, tc := range badBodies {
		c, b := doWatchHTTP(handler, http.MethodPost, tc.path, supTok, tc.body)
		if c != http.StatusBadRequest {
			t.Fatalf("POST %s invalid body %s got %d, want 400 (resp=%s)", tc.path, tc.body, c, b)
		}
	}
}

func createReviewedWatchSwarm(t *testing.T, mgr *swarm.Manager, idx int) string {
	t.Helper()
	ctx := context.Background()
	sw := mustInitSwarm(t, mgr, swarm.InitSwarmRequest{
		Title: fmt.Sprintf("RL Swarm %d", idx), GoalPurpose: "Rate limit and CAS test",
		CoordinatorConvID: fmt.Sprintf("conv-rl-%d", idx), AutoDispatch: watchBoolPtr(false), GuidedReview: true,
	})
	w, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sw.SwarmID, CallerConvID: sw.CoordinatorConvID, Name: "w1", Role: swarm.RoleWorker, Model: "pro", Brief: "Worker w1 for watch security chaos test",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1, swarm %d): %v", idx, err)
	}
	v, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sw.SwarmID, CallerConvID: sw.CoordinatorConvID, Name: "v1", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "Verifier v1 for watch security chaos test", StartParked: true,
	})
	if err != nil {
		t.Fatalf("SpawnMember(v1, swarm %d): %v", idx, err)
	}
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: sw.SwarmID, CallerConvID: sw.CoordinatorConvID, Name: "r02_ctrl_viewpoint", Purpose: "Review slot", Witnesses: []string{v.Name},
	}); err != nil {
		t.Fatalf("CreateTask(swarm %d): %v", idx, err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: sw.SwarmID, CallerConvID: sw.CoordinatorConvID, TaskName: "r02_ctrl_viewpoint", Assignee: w.Name,
	}); err != nil {
		t.Fatalf("ClaimTask(swarm %d): %v", idx, err)
	}
	if _, err := mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: sw.SwarmID, CallerConvID: w.ConversationID, TaskName: "r02_ctrl_viewpoint", Content: "deliverable",
	}); err != nil {
		t.Fatalf("ReportWork(swarm %d): %v", idx, err)
	}
	return sw.SwarmID
}

func fetchWatchReviewObligation(t *testing.T, handler http.Handler, supTok, swarmID string) watchObligationJSON {
	t.Helper()
	code, obBody := doWatchHTTP(handler, http.MethodGet, "/api/watch/swarms/"+swarmID+"/obligations", supTok, nil)
	if code != http.StatusOK {
		t.Fatalf("GET obligations(%s): %d %s", swarmID, code, obBody)
	}
	var obResp watchObligationsRespJSON
	if err := json.Unmarshal(obBody, &obResp); err != nil {
		t.Fatalf("unmarshal obligations(%s): %v (%s)", swarmID, err, obBody)
	}
	for _, o := range obResp.Obligations {
		if o.Class == "review" {
			return o
		}
	}
	t.Fatalf("missing review obligation in %s", obBody)
	return watchObligationJSON{}
}

// TestWatchSecurityChaos_RateLimitBucketsEffectKeyDedupAndCAS validates:
//   - Stale generation / epoch on /probe fails closed with 409 Conflict
//   - Same EffectKey + identical body deduplicates cleanly (200, no duplicate reconnect/action)
//   - Same EffectKey + different body conflicts (409)
//   - Independent 6/min global and 2/min per-swarm token buckets under concurrent storm
func TestWatchSecurityChaos_RateLimitBucketsEffectKeyDedupAndCAS(t *testing.T) {
	t.Run("StaleCAS", func(t *testing.T) {
		mgr, _, handler, _, _, supTok, _ := setupWatchSecurityEnv(t, false, nil)
		// Spread the 4 stale CAS probes across 4 independent swarms (1 per swarm) so neither
		// per-swarm (2/min) nor global (6/min) buckets can interact regardless of check order.
		var swIDs []string
		var obs []watchObligationJSON
		for i := range 4 {
			sid := createReviewedWatchSwarm(t, mgr, i)
			swIDs = append(swIDs, sid)
			obs = append(obs, fetchWatchReviewObligation(t, handler, supTok, sid))
		}
		cases := []struct {
			name string
			sid  string
			ob   watchObligationJSON
			gen  uint64
			ep   uint64
		}{
			{"stale_gen_0", swIDs[0], obs[0], 0, obs[0].Epoch},
			{"stale_gen_plus1", swIDs[1], obs[1], obs[1].Generation + 1, obs[1].Epoch},
			{"stale_ep_0", swIDs[2], obs[2], obs[2].Generation, 0},
			{"stale_ep_plus1", swIDs[3], obs[3], obs[3].Generation, obs[3].Epoch + 1},
		}
		for _, tc := range cases {
			payload := map[string]any{
				"effect_key":    mustHex64(t),
				"obligation_id": tc.ob.ObligationID,
				"generation":    tc.gen,
				"epoch":         tc.ep,
			}
			code, b := doWatchHTTP(handler, http.MethodPost, "/api/watch/swarms/"+tc.sid+"/probe", supTok, payload)
			if code != http.StatusConflict {
				t.Fatalf("CAS %s got %d, want 409 Conflict (body=%s)", tc.name, code, b)
			}
		}
	})

	t.Run("EffectKeyDedupAndConflict", func(t *testing.T) {
		var reconnectCalls atomic.Int32
		mgr, _, handler, _, _, supTok, _ := setupWatchSecurityEnv(t, false, func() swarm.FederationLifecycleStatus {
			reconnectCalls.Add(1)
			return swarm.FederationLifecycleStatus{Configured: true, State: "connecting", Attempt: 1}
		})
		sid := createReviewedWatchSwarm(t, mgr, 0)

		reconnKey := mustHex64(t)
		var wg sync.WaitGroup
		var ok200, errOther atomic.Int32
		for range 8 {
			wg.Go(func() {
				c, _ := doWatchHTTP(handler, http.MethodPost, "/api/watch/bridge/reconnect", supTok, map[string]any{
					"effect_key": reconnKey,
				})
				if c == http.StatusOK {
					ok200.Add(1)
				} else {
					errOther.Add(1)
				}
			})
		}
		wg.Wait()
		if reconnectCalls.Load() != 1 {
			t.Fatalf("concurrent identical bridge/reconnect called callback %d times, want 1", reconnectCalls.Load())
		}
		if ok200.Load() != 8 || errOther.Load() != 0 {
			t.Fatalf("EffectKey dedup storm: ok200=%d other=%d, want 8/0", ok200.Load(), errOther.Load())
		}

		// Reusing identical EffectKey for a conflicting escalation payload -> 409.
		conflictCode, conflictBody := doWatchHTTP(handler, http.MethodPost, "/api/watch/swarms/"+sid+"/escalate", supTok, map[string]any{
			"effect_key":  reconnKey,
			"reason_code": "bridge_unavailable",
		})
		if conflictCode != http.StatusConflict {
			t.Fatalf("reusing EffectKey with conflicting op got %d, want 409 Conflict (%s)", conflictCode, conflictBody)
		}
	})

	t.Run("IndependentTokenBuckets", func(t *testing.T) {
		var reconnectCalls atomic.Int32
		mgr, _, handler, _, _, supTok, _ := setupWatchSecurityEnv(t, false, func() swarm.FederationLifecycleStatus {
			reconnectCalls.Add(1)
			return swarm.FederationLifecycleStatus{Configured: true, State: "connecting", Attempt: 1}
		})
		// Create 4 independent swarms; only valid mutations run here so 409 ordering cannot skew bucket counts.
		var swIDs []string
		for i := range 4 {
			swIDs = append(swIDs, createReviewedWatchSwarm(t, mgr, i))
		}

		// 1. Concurrent EffectKey-deduped bridge/reconnect consumes 1 global token.
		reconnKey := mustHex64(t)
		var wg sync.WaitGroup
		var ok200, errOther atomic.Int32
		for range 8 {
			wg.Go(func() {
				c, _ := doWatchHTTP(handler, http.MethodPost, "/api/watch/bridge/reconnect", supTok, map[string]any{
					"effect_key": reconnKey,
				})
				if c == http.StatusOK {
					ok200.Add(1)
				} else {
					errOther.Add(1)
				}
			})
		}
		wg.Wait()
		if reconnectCalls.Load() != 1 || ok200.Load() != 8 || errOther.Load() != 0 {
			t.Fatalf("dedup storm calls=%d ok200=%d other=%d, want 1/8/0", reconnectCalls.Load(), ok200.Load(), errOther.Load())
		}

		// 2. Per-swarm 2/min bucket on swIDs[1]: first 2 succeed, 3rd returns 429 Too Many Requests.
		for attempt := 1; attempt <= 3; attempt++ {
			code, b := doWatchHTTP(handler, http.MethodPost, "/api/watch/swarms/"+swIDs[1]+"/escalate", supTok, map[string]any{
				"effect_key":  mustHex64(t),
				"reason_code": "review_stalled",
			})
			if attempt <= 2 && code != http.StatusOK {
				t.Fatalf("swIDs[1] attempt %d got %d, want 200 (%s)", attempt, code, b)
			}
			if attempt == 3 && code != http.StatusTooManyRequests {
				t.Fatalf("swIDs[1] 3rd attempt in minute got %d, want 429 Too Many Requests (%s)", code, b)
			}
		}

		// 3. Exhaust remaining global 6/min bucket across swIDs[2] (2), swIDs[3] (1): total global = 1+2+2+1 = 6.
		for _, sid := range []string{swIDs[2], swIDs[2], swIDs[3]} {
			code, b := doWatchHTTP(handler, http.MethodPost, "/api/watch/swarms/"+sid+"/escalate", supTok, map[string]any{
				"effect_key":  mustHex64(t),
				"reason_code": "review_stalled",
			})
			if code != http.StatusOK {
				t.Fatalf("remaining global budget for %s got %d, want 200 (%s)", sid, code, b)
			}
		}
		// 7th global mutation in the minute (even on swIDs[3] which only used 1/2 per-swarm) MUST hit 429 global limit.
		codeGlobal, bGlobal := doWatchHTTP(handler, http.MethodPost, "/api/watch/swarms/"+swIDs[3]+"/escalate", supTok, map[string]any{
			"effect_key":  mustHex64(t),
			"reason_code": "review_stalled",
		})
		if codeGlobal != http.StatusTooManyRequests {
			t.Fatalf("global 7th mutation in minute got %d, want 429 Too Many Requests (%s)", codeGlobal, bGlobal)
		}
		// New bridge/reconnect after global 6/min exhaustion MUST also fail closed with 429 without invoking callback.
		reconn429, bReconn := doWatchHTTP(handler, http.MethodPost, "/api/watch/bridge/reconnect", supTok, map[string]any{
			"effect_key": mustHex64(t),
		})
		if reconn429 != http.StatusTooManyRequests {
			t.Fatalf("bridge/reconnect after global 6/min exhaustion got %d, want 429 (%s)", reconn429, bReconn)
		}
		if reconnectCalls.Load() != 1 {
			t.Fatalf("reconnect callback invoked after 429 rate limit: calls=%d, want 1", reconnectCalls.Load())
		}
	})
}

// TestWatchSecurityChaos_ForgedParent403AndInProcessSingleWriter validates:
//   - Escalate with unsigned/forged parent_swarm_id returns 403 Forbidden
//   - Valid signed child->parent DelegationGrant lineage succeeds on escalate
//   - inProcess=true denies external HTTP mutation routes with 403 while reads stay 200
func TestWatchSecurityChaos_ForgedParent403AndInProcessSingleWriter(t *testing.T) {
	// Part A: external writer (inProcess=false) checks forged parent_swarm_id vs genuine signed child lineage.
	mgr, _, handler, _, _, supTok, _ := setupWatchSecurityEnv(t, false, nil)
	ctx := context.Background()

	parent := mustInitSwarm(t, mgr, swarm.InitSwarmRequest{
		Title: "Root Parent", GoalPurpose: "Signed lineage parent", CoordinatorConvID: "conv-parent-root", AutoDispatch: watchBoolPtr(false),
	})
	w1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: parent.SwarmID, CallerConvID: parent.CoordinatorConvID, Name: "w1", Role: swarm.RoleWorker, Model: "pro", Brief: "Parent worker w1 for signed lineage test"})
	if err != nil {
		t.Fatalf("SpawnMember(parent w1): %v", err)
	}
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{SwarmID: parent.SwarmID, CallerConvID: parent.CoordinatorConvID, Name: "tp", Purpose: "Parent task"}); err != nil {
		t.Fatalf("CreateTask(tp): %v", err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: parent.SwarmID, CallerConvID: parent.CoordinatorConvID, TaskName: "tp", Assignee: w1.Name}); err != nil {
		t.Fatalf("ClaimTask(tp): %v", err)
	}

	child, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Signed Child",
		GoalPurpose:       "Genuine child with signed DelegationGrant",
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     parent.SwarmID,
		ParentTaskName:    "tp",
		ReadOnly:          true,
	})
	if err != nil {
		t.Fatalf("InitSwarm(child): %v", err)
	}

	// Forged parent_swarm_id against root or unrelated swarm MUST return 403 Forbidden.
	for _, forgedParent := range []string{"swm-forged-parent-9999", "swm-other-unrelated"} {
		code, b := doWatchHTTP(handler, http.MethodPost, "/api/watch/swarms/"+child.SwarmID+"/escalate", supTok, map[string]any{
			"effect_key":      mustHex64(t),
			"reason_code":     "dispatch_unmatchable",
			"parent_swarm_id": forgedParent,
		})
		if code != http.StatusForbidden {
			t.Fatalf("forged parent_swarm_id=%q got %d, want 403 Forbidden (%s)", forgedParent, code, b)
		}
	}

	// Valid signed DelegationGrant parent succeeds with 200.
	code, b := doWatchHTTP(handler, http.MethodPost, "/api/watch/swarms/"+child.SwarmID+"/escalate", supTok, map[string]any{
		"effect_key":      mustHex64(t),
		"reason_code":     "dispatch_unmatchable",
		"parent_swarm_id": parent.SwarmID,
	})
	if code != http.StatusOK {
		t.Fatalf("valid signed parent_swarm_id escalate got %d, want 200 (%s)", code, b)
	}

	// Part B: inProcess=true enforces single in-process writer: external POST mutations return 403, GET reads return 200.
	mgrIn, _, hIn, _, _, supTokIn, _ := setupWatchSecurityEnv(t, true, nil)
	swIn := mustInitSwarm(t, mgrIn, swarm.InitSwarmRequest{
		Title: "InProc Swarm", GoalPurpose: "Single writer fence", CoordinatorConvID: "conv-inproc", AutoDispatch: watchBoolPtr(false),
	})
	if c, body := doWatchHTTP(hIn, http.MethodGet, "/api/watch/swarms", supTokIn, nil); c != http.StatusOK {
		t.Fatalf("inProcess GET /api/watch/swarms got %d, want 200 (%s)", c, body)
	}
	if c, body := doWatchHTTP(hIn, http.MethodGet, "/api/watch/swarms/"+swIn.SwarmID+"/obligations", supTokIn, nil); c != http.StatusOK {
		t.Fatalf("inProcess GET obligations got %d, want 200 (%s)", c, body)
	}
	for _, mut := range []struct {
		path string
		body any
	}{
		{"/api/watch/swarms/" + swIn.SwarmID + "/escalate", map[string]any{"effect_key": mustHex64(t), "reason_code": "review_stalled"}},
		{"/api/watch/swarms/" + swIn.SwarmID + "/probe", map[string]any{"effect_key": mustHex64(t), "obligation_id": mustHex64(t), "generation": 1, "epoch": 1}},
		{"/api/watch/bridge/reconnect", map[string]any{"effect_key": mustHex64(t)}},
	} {
		c, body := doWatchHTTP(hIn, http.MethodPost, mut.path, supTokIn, mut.body)
		if c != http.StatusForbidden {
			t.Fatalf("inProcess external POST %s got %d, want 403 Forbidden (%s)", mut.path, c, body)
		}
	}
}

// TestWatchSecurityChaos_R00TagMismatchDispatchUnmatchableHTTP verifies r00_fari_golden_v2
// capability tag mismatch is exposed on GET /api/watch/swarms/{id}/obligations as
// class="dispatch", reason_code="dispatch_unmatchable", eligible_workers=0.
func TestWatchSecurityChaos_R00TagMismatchDispatchUnmatchableHTTP(t *testing.T) {
	mgr, _, handler, _, _, supTok, _ := setupWatchSecurityEnv(t, false, nil)
	ctx := context.Background()

	sw := mustInitSwarm(t, mgr, swarm.InitSwarmRequest{
		Title: "r00_fari_golden_v2", GoalPurpose: "Tag mismatch watch exposure",
		CoordinatorConvID: "conv-r00-http", AutoDispatch: watchBoolPtr(false),
	})
	if _, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sw.SwarmID, CallerConvID: sw.CoordinatorConvID,
		Name: "w-go", Role: swarm.RoleWorker, Model: "pro", CapabilityTags: []string{"go"}, Brief: "Go worker for r00_fari_golden_v2 tag mismatch test", StartParked: true,
	}); err != nil {
		t.Fatalf("SpawnMember: %v", err)
	}
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: sw.SwarmID, CallerConvID: sw.CoordinatorConvID,
		Name: "r00_fari_golden_v2", Purpose: "CANARY_SHOULD_NOT_APPEAR",
		CapabilityTags: []string{"fari_v5", "golden_v2"},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}

	code, obBody := doWatchHTTP(handler, http.MethodGet, "/api/watch/swarms/"+sw.SwarmID+"/obligations", supTok, nil)
	if code != http.StatusOK {
		t.Fatalf("GET obligations got %d (%s)", code, obBody)
	}
	if strings.Contains(string(obBody), "CANARY_SHOULD_NOT_APPEAR") {
		t.Fatalf("obligations response leaked raw task purpose: %s", obBody)
	}
	var obResp watchObligationsRespJSON
	if err := json.Unmarshal(obBody, &obResp); err != nil {
		t.Fatalf("unmarshal obligations: %v", err)
	}
	foundMismatch := false
	for _, ob := range obResp.Obligations {
		if ob.Class == "dispatch" && ob.ReasonCode == "dispatch_unmatchable" && ob.EligibleWorkers == 0 && lowerHex64RE.MatchString(ob.ObligationID) {
			foundMismatch = true
			break
		}
	}
	if !foundMismatch {
		t.Fatalf("expected dispatch obligation with reason_code=dispatch_unmatchable & eligible_workers=0, got: %s", obBody)
	}

	// Escalating with dispatch_unmatchable succeeds cleanly.
	escCode, escBody := doWatchHTTP(handler, http.MethodPost, "/api/watch/swarms/"+sw.SwarmID+"/escalate", supTok, map[string]any{
		"effect_key":  mustHex64(t),
		"reason_code": "dispatch_unmatchable",
	})
	if escCode != http.StatusOK {
		t.Fatalf("POST escalate(dispatch_unmatchable) got %d, want 200 (%s)", escCode, escBody)
	}

	// Escalating with accord_voter_incapable (2nd of 2/min per-swarm tokens) also succeeds cleanly.
	escVoterCode, escVoterBody := doWatchHTTP(handler, http.MethodPost, "/api/watch/swarms/"+sw.SwarmID+"/escalate", supTok, map[string]any{
		"effect_key":  mustHex64(t),
		"reason_code": "accord_voter_incapable",
	})
	if escVoterCode != http.StatusOK {
		t.Fatalf("POST escalate(accord_voter_incapable) got %d, want 200 (%s)", escVoterCode, escVoterBody)
	}
}
