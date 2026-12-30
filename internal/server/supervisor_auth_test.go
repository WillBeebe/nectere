package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/nectere/v2/internal/faribuild"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestSupervisorAuth_FariCheckGeneratedAndDecisions(t *testing.T) {
	fariSrc, err := os.ReadFile("../reviewhttp/supervisor_auth.fari")
	if err != nil {
		t.Fatalf("read supervisor_auth.fari: %v", err)
	}
	genSrc, err := os.ReadFile("../reviewhttp/supervisor_auth_gen.go")
	if err != nil {
		t.Fatalf("read supervisor_auth_gen.go: %v", err)
	}
	if err := faribuild.CheckGenerated("reviewhttp", fariSrc, genSrc); err != nil {
		t.Fatalf("CheckGenerated(supervisor_auth): %v", err)
	}

	res, err := SupervisorRouteGate(SupervisorRouteGateInput{
		IsSupervisorToken: true,
		RouteKind:         "watch_swarms",
		MethodAllowed:     true,
	})
	if err != nil || res.Value != "allow_watch" {
		t.Fatalf("allow_watch failed: res=%+v err=%v", res, err)
	}

	resMutInProc, err := SupervisorRouteGate(SupervisorRouteGateInput{
		IsSupervisorToken: true,
		InProcess:         true,
		RouteKind:         "watch_probe",
		MethodAllowed:     true,
		IsMutation:        true,
	})
	if err != nil || resMutInProc.Value != "forbid_in_process" {
		t.Fatalf("in-process mutation must forbid: res=%+v err=%v", resMutInProc, err)
	}

	guardRes, err := SingleWriterReviewGuard(SingleWriterReviewGuardInput{
		HasSupervisor: true,
		InProcess:     true,
		Principal:     PrincipalEventumdSupervisor,
		IsMutation:    true,
	})
	if err != nil || guardRes.Value != "forbid_in_process" {
		t.Fatalf("single writer guard failed: res=%+v err=%v", guardRes, err)
	}
}

func TestSupervisorAuth_TokenFileSecuritySymlinksCollisionsAndReload(t *testing.T) {
	dir := t.TempDir()
	sup, err := NewSupervisor(dir, false)
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	tokPath := filepath.Join(dir, supervisorTokenFileName)
	info, err := os.Lstat(tokPath)
	if err != nil {
		t.Fatalf("Lstat supervisor.token: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("supervisor.token mode = %04o, want 0600", info.Mode().Perm())
	}
	if !swarm.IsLowerHex64(sup.CurrentToken()) {
		t.Fatalf("supervisor token %q is not 64 lowercase hex", sup.CurrentToken())
	}

	// Valid reload swaps in-memory token cleanly.
	rotated := strings.Repeat("c", 64)
	if err := os.WriteFile(tokPath, []byte(rotated+"\n"), 0o600); err != nil {
		t.Fatalf("write rotated token: %v", err)
	}
	if err := sup.Reload(); err != nil {
		t.Fatalf("Reload(valid): %v", err)
	}
	if sup.CurrentToken() != rotated {
		t.Fatalf("token after Reload = %q, want %q", sup.CurrentToken(), rotated)
	}

	// Loose permissions fail reload WITHOUT clobbering active token.
	if err := os.Chmod(tokPath, 0o644); err != nil {
		t.Fatalf("chmod: %v", err)
	}
	if err := sup.Reload(); err == nil {
		t.Fatal("Reload must fail on 0644 supervisor.token")
	}
	if sup.CurrentToken() != rotated {
		t.Fatal("failed Reload clobbered prior token")
	}
	_ = os.Chmod(tokPath, 0o600)

	// Runtime.json admin collision rejected cleanly.
	rtBytes, _ := json.Marshal(mcp.RuntimeInfo{Token: rotated})
	if err := os.WriteFile(filepath.Join(dir, "runtime.json"), rtBytes, 0o600); err != nil {
		t.Fatalf("write runtime.json: %v", err)
	}
	if err := sup.Reload(); err == nil {
		t.Fatal("Reload must fail on runtime.json admin collision")
	}
	_ = os.Remove(filepath.Join(dir, "runtime.json"))

	// Symlinked supervisor.token fails NewSupervisor and Reload.
	symDir := t.TempDir()
	realTok := filepath.Join(symDir, "real.token")
	_ = os.WriteFile(realTok, []byte(strings.Repeat("d", 64)+"\n"), 0o600)
	if err := os.Symlink(realTok, filepath.Join(symDir, supervisorTokenFileName)); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := NewSupervisor(symDir, false); err == nil {
		t.Fatal("NewSupervisor must reject symlinked supervisor.token")
	}
}

func TestSupervisorAuth_StrictOuterGate_ScopeMethodsAmbiguityAndSingleWriter(t *testing.T) {
	dir := t.TempDir()
	const adminTok = "admin-secret-token-value-1234"
	sup, err := NewSupervisor(dir, false)
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	supTok := sup.CurrentToken()

	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)
	sw := mustInitSwarm(t, mgr, swarm.InitSwarmRequest{
		Title:             "Supervisor Gate Test",
		GoalPurpose:       "Verify outer scope gate before mux",
		CoordinatorConvID: "conv-sup-coord",
		AutoSettle:        true,
	})
	w1, _ := mgr.SpawnMember(t.Context(), swarm.SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-sup-coord", Name: "w1", Role: swarm.RoleWorker, Model: "pro", Brief: "w1"})
	v1, _ := mgr.SpawnMember(t.Context(), swarm.SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-sup-coord", Name: "v1", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "v1", StartParked: true})
	v2, _ := mgr.SpawnMember(t.Context(), swarm.SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-sup-coord", Name: "v2", Role: swarm.RoleVerifier, Model: "pro", Brief: "v2", StartParked: true})
	_, _ = mgr.CreateTask(swarm.CreateTaskRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-sup-coord", Name: "t1", Purpose: "p", Witnesses: []string{v1.Name}})
	_, _ = mgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-sup-coord", TaskName: "t1", Assignee: w1.Name})
	_, _ = mgr.ReportWork(swarm.ReportWorkRequest{SwarmID: sw.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t1", Content: "out"})

	srv := New(Config{
		DataDir:    dir,
		Token:      adminTok,
		Supervisor: sup,
		Swarms:     mgr,
		ComlinkReconnect: func() swarm.FederationLifecycleStatus {
			return swarm.FederationLifecycleStatus{Configured: true, State: "connecting"}
		},
	})
	t.Cleanup(srv.Close)
	h := srv.Handler()

	sendWithChannel := func(channel, tok, method, target, principal string, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, target, bytes.NewReader(body))
		switch channel {
		case "bearer":
			req.Header.Set("Authorization", "Bearer "+tok)
		case "sidecar":
			req.Header.Set("X-Sidecar-Token", tok)
		case "query":
			u := req.URL.Query()
			u.Set("token", tok)
			req.URL.RawQuery = u.Encode()
		}
		if principal != "" {
			req.Header.Set(evnectere.HeaderReviewPrincipal, principal)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. Supervisor token across Bearer, X-Sidecar-Token, query receives 403 on every
	// non-watch / non-review route, public routes, and unsupported methods.
	forbiddenForSup := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/"},
		{http.MethodGet, "/styles.css"},
		{http.MethodGet, "/preload.js"},
		{http.MethodGet, "/logo.svg"},
		{http.MethodGet, "/api/health"},
		{http.MethodGet, "/api/swarms"},
		{http.MethodGet, "/api/swarms/" + sw.SwarmID},
		{http.MethodPost, "/api/comlink/reconnect"},
		{http.MethodPost, "/api/mcp/call"},
		{http.MethodPost, "/api/verify/run"},
		{http.MethodPost, "/api/watch/swarms"},
		{http.MethodDelete, "/api/watch/swarms"},
		{http.MethodPut, "/api/watch/swarms/" + sw.SwarmID + "/obligations"},
		{http.MethodGet, "/api/watch/swarms/" + sw.SwarmID + "/probe"},
		{http.MethodGet, "/api/watch/bridge/reconnect"},
		{http.MethodPost, "/api/review-port/capabilities"},
	}
	for _, ch := range []string{"bearer", "sidecar", "query"} {
		for _, tc := range forbiddenForSup {
			rec := sendWithChannel(ch, supTok, tc.method, tc.path, PrincipalEventumdSupervisor, nil)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("channel=%s %s %s status=%d, want 403 (body=%s)", ch, tc.method, tc.path, rec.Code, rec.Body.String())
			}
		}
		// Allowed read routes work across all 3 channels.
		if rec := sendWithChannel(ch, supTok, http.MethodGet, "/api/watch/swarms", "", nil); rec.Code != http.StatusOK {
			t.Fatalf("channel=%s GET /api/watch/swarms status=%d, want 200 (body=%s)", ch, rec.Code, rec.Body.String())
		}
		if rec := sendWithChannel(ch, supTok, http.MethodGet, "/api/review-port/capabilities", PrincipalEventumdSupervisor, nil); rec.Code != http.StatusOK {
			t.Fatalf("channel=%s GET /api/review-port/capabilities status=%d, want 200 (body=%s)", ch, rec.Code, rec.Body.String())
		}
	}

	// 2. Ambiguous multi-credential requests fail closed BEFORE mux.
	ambigReq1 := httptest.NewRequest(http.MethodGet, "/api/swarms?token="+adminTok, nil)
	ambigReq1.Header.Set("Authorization", "Bearer "+supTok)
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, ambigReq1)
	if rec1.Code != http.StatusForbidden {
		t.Fatalf("ambiguous admin+sup request got %d, want 403", rec1.Code)
	}
	ambigReq2 := httptest.NewRequest(http.MethodGet, "/api/watch/swarms", nil)
	ambigReq2.Header.Set("Authorization", "Bearer "+supTok)
	ambigReq2.Header.Set("X-Sidecar-Token", "wrong-other-tok")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, ambigReq2)
	if rec2.Code != http.StatusForbidden {
		t.Fatalf("ambiguous conflicting sup+wrong got %d, want 403", rec2.Code)
	}

	// 3. Review-port principal scoping with supervisor token: rejects non-eventumd-supervisor.
	if rec := sendWithChannel("bearer", supTok, http.MethodGet, "/api/review-port/capabilities", "eventum-reconciler", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("supervisor token with eventum-reconciler got %d, want 403", rec.Code)
	}
	if rec := sendWithChannel("bearer", supTok, http.MethodGet, "/api/review-port/capabilities", "", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("supervisor token missing principal got %d, want 401", rec.Code)
	}

	// 4. Admin collision: supervisor token equal to Config.Token must NEVER act as admin.
	srvCol := New(Config{DataDir: t.TempDir(), Token: supTok, Supervisor: sup, Swarms: mgr})
	t.Cleanup(srvCol.Close)
	colRec := httptest.NewRecorder()
	colReq := httptest.NewRequest(http.MethodGet, "/api/swarms", nil)
	colReq.Header.Set("Authorization", "Bearer "+supTok)
	srvCol.Handler().ServeHTTP(colRec, colReq)
	if colRec.Code != http.StatusForbidden {
		t.Fatalf("colliding supervisor token on /api/swarms got %d, want 403", colRec.Code)
	}

	// 5. Legacy admin auth preserved cleanly on /api/health and /api/swarms.
	if rec := sendWithChannel("bearer", adminTok, http.MethodGet, "/api/swarms", "", nil); rec.Code != http.StatusOK {
		t.Fatalf("admin GET /api/swarms got %d, want 200", rec.Code)
	}

	// 6. Single-writer guard: inProcess=true blocks external mutations on both watch & review-port!
	dirInProc := t.TempDir()
	supInProc, err := NewSupervisor(dirInProc, true)
	if err != nil {
		t.Fatalf("NewSupervisor(inProcess=true): %v", err)
	}
	srvInProc := New(Config{
		DataDir:    dirInProc,
		Token:      adminTok,
		Supervisor: supInProc,
		Swarms:     mgr,
		ComlinkReconnect: func() swarm.FederationLifecycleStatus {
			return swarm.FederationLifecycleStatus{Configured: true, State: "connected"}
		},
		ReviewPortAllowedPrincipals: map[string][]string{
			"eventum-reconciler":        {"*"},
			PrincipalEventumdSupervisor: {"*"},
		},
	})
	t.Cleanup(srvInProc.Close)

	escPayload := []byte(`{"effect_key":"` + strings.Repeat("1", 64) + `","reason_code":"review_stalled"}`)
	reqMut1 := httptest.NewRequest(http.MethodPost, "/api/watch/swarms/"+sw.SwarmID+"/escalate", bytes.NewReader(escPayload))
	reqMut1.Header.Set("Authorization", "Bearer "+supInProc.CurrentToken())
	mutRec1 := httptest.NewRecorder()
	srvInProc.Handler().ServeHTTP(mutRec1, reqMut1)
	if mutRec1.Code != http.StatusForbidden {
		t.Fatalf("in-process supervisor watch escalate got %d, want 403", mutRec1.Code)
	}

	reqMut2 := httptest.NewRequest(http.MethodPost, "/api/watch/bridge/reconnect", bytes.NewReader([]byte(`{"effect_key":"`+strings.Repeat("2", 64)+`"}`)))
	reqMut2.Header.Set("Authorization", "Bearer "+supInProc.CurrentToken())
	mutRec2 := httptest.NewRecorder()
	srvInProc.Handler().ServeHTTP(mutRec2, reqMut2)
	if mutRec2.Code != http.StatusForbidden {
		t.Fatalf("in-process supervisor watch reconnect got %d, want 403", mutRec2.Code)
	}

	// Build a valid RepairPendingSlotRequest and confirm in-process blocks eventumd-supervisor on POST /api/review-port/repairs.
	_ = mgr.MarkReviewerConfirmedLoss(sw.SwarmID, "t1", v1.Name, "crashed", nex.TransitionReasonConfirmedTerminalLoss)
	snapRP, err := mgr.ReviewPort().SnapshotReviews(t.Context(), evnectere.ReviewScope{SwarmID: sw.SwarmID})
	if err != nil || len(snapRP.Slots) == 0 {
		t.Fatalf("SnapshotReviews: err=%v slots=%d", err, len(snapRP.Slots))
	}
	_ = v2
	rpReq, _ := evnectere.NewRepairPendingSlotRequest(strings.Repeat("3", 64), snapRP.Slots[0].Subject, snapRP.Slots[0].Slot, snapRP.Slots[0].Epoch, snapRP.Slots[0].CurrentAssignment.AssignmentID, "crashed")
	rpBody, _ := json.Marshal(rpReq)
	reqMut3 := httptest.NewRequest(http.MethodPost, "/api/review-port/repairs", bytes.NewReader(rpBody))
	reqMut3.Header.Set("Authorization", "Bearer "+supInProc.CurrentToken())
	reqMut3.Header.Set(evnectere.HeaderReviewPrincipal, PrincipalEventumdSupervisor)
	mutRec3 := httptest.NewRecorder()
	srvInProc.Handler().ServeHTTP(mutRec3, reqMut3)
	if mutRec3.Code != http.StatusForbidden {
		t.Fatalf("in-process supervisor review repair got %d, want 403 (body=%s)", mutRec3.Code, mutRec3.Body.String())
	}
}
