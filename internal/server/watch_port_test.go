package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/nectere/v2/internal/faribuild"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestWatchPort_FariCheckGeneratedAndFenceDecisions(t *testing.T) {
	fariSrc, err := os.ReadFile("watch_port.fari")
	if err != nil {
		t.Fatalf("read watch_port.fari: %v", err)
	}
	genSrc, err := os.ReadFile("watch_port_gen.go")
	if err != nil {
		t.Fatalf("read watch_port_gen.go: %v", err)
	}
	if err := faribuild.CheckGenerated("server", fariSrc, genSrc); err != nil {
		t.Fatalf("CheckGenerated(watch_port): %v", err)
	}

	if res, err := WatchMutationFence(WatchMutationFenceInput{DuplicateMatch: true}); err != nil || res.Value != "replay" {
		t.Fatalf("duplicate match must replay without bucket check: res=%+v err=%v", res, err)
	}
	if res, err := WatchMutationFence(WatchMutationFenceInput{GlobalAvailable: true, SwarmScoped: true, SwarmAvailable: false}); err != nil || res.Value != "rate_limited" {
		t.Fatalf("swarm exhaustion must rate limit: res=%+v err=%v", res, err)
	}
	if res, err := WatchMutationFence(WatchMutationFenceInput{KeyConflict: true, DuplicateMatch: true}); err != nil || res.Value != "conflict" {
		t.Fatalf("conflict must precede replay: res=%+v err=%v", res, err)
	}
}

func TestWatchPort_EndpointsStrictValidationRedactionAndLineage(t *testing.T) {
	dir := t.TempDir()
	sup, err := NewSupervisor(dir, false)
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)

	root := mustInitSwarm(t, mgr, swarm.InitSwarmRequest{
		Title:             "Secret Watch Root Title",
		GoalPurpose:       "Secret Watch Root Goal",
		CoordinatorConvID: "conv-wp-root",
	})
	wRoot, _ := mgr.SpawnMember(t.Context(), swarm.SpawnMemberRequest{
		SwarmID: root.SwarmID, CallerConvID: "conv-wp-root", Name: "w-secret-root", Role: swarm.RoleWorker, Model: "pro", Brief: "b",
	})
	v1, _ := mgr.SpawnMember(t.Context(), swarm.SpawnMemberRequest{
		SwarmID: root.SwarmID, CallerConvID: "conv-wp-root", Name: "v-secret-one", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "v1", StartParked: true,
	})
	_, _ = mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: root.SwarmID, CallerConvID: "conv-wp-root", Name: "t_secret_name", Purpose: "secret task purpose", Witnesses: []string{v1.Name},
	})
	_, _ = mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: root.SwarmID, CallerConvID: "conv-wp-root", TaskName: "t_secret_name", Assignee: wRoot.Name,
	})
	_, _ = mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: root.SwarmID, CallerConvID: wRoot.ConversationID, TaskName: "t_secret_name", Content: "secret artifact payload",
	})

	unrelated := mustInitSwarm(t, mgr, swarm.InitSwarmRequest{
		Title:             "Unrelated Parent",
		GoalPurpose:       "Forged Lineage Check",
		CoordinatorConvID: "conv-wp-unrelated",
	})

	var reconnectCalls atomic.Int32
	srv := New(Config{
		DataDir:    dir,
		Token:      "admin-tok-wp",
		Supervisor: sup,
		Swarms:     mgr,
		ComlinkReconnect: func() swarm.FederationLifecycleStatus {
			reconnectCalls.Add(1)
			return swarm.FederationLifecycleStatus{
				Configured: true,
				State:      "connecting",
				Attempt:    2,
				LastError:  "secret-raw-dial-error",
			}
		},
		ComlinkStatus: func() swarm.FederationLifecycleStatus {
			return swarm.FederationLifecycleStatus{
				Configured: true,
				State:      "reconnecting",
				Attempt:    1,
				LastError:  "secret-raw-status-error",
			}
		},
	})
	t.Cleanup(srv.Close)
	h := srv.Handler()
	supTok := sup.CurrentToken()

	doReq := func(method, path string, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+supTok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. GET /api/watch/swarms is strictly redacted.
	swRec := doReq(http.MethodGet, "/api/watch/swarms", nil)
	if swRec.Code != http.StatusOK {
		t.Fatalf("GET /api/watch/swarms got %d: %s", swRec.Code, swRec.Body.String())
	}
	if strings.Contains(swRec.Body.String(), "Secret Watch Root") || strings.Contains(swRec.Body.String(), "t_secret_name") {
		t.Fatalf("GET /api/watch/swarms leaked secret text: %s", swRec.Body.String())
	}

	// 2. GET /api/watch/swarms/{id}/obligations returns 64-hex obligation IDs, zero leaked secrets.
	obRec := doReq(http.MethodGet, "/api/watch/swarms/"+root.SwarmID+"/obligations", nil)
	if obRec.Code != http.StatusOK {
		t.Fatalf("GET obligations got %d: %s", obRec.Code, obRec.Body.String())
	}
	obBody := obRec.Body.String()
	for _, secret := range []string{"t_secret_name", "w-secret-root", "v-secret-one", "secret task purpose", "secret artifact payload", "secret-raw-status-error"} {
		if strings.Contains(obBody, secret) {
			t.Fatalf("obligations leaked %q in %s", secret, obBody)
		}
	}
	var obSnap swarm.WatchObligationsSnapshot
	if err := json.Unmarshal(obRec.Body.Bytes(), &obSnap); err != nil {
		t.Fatalf("unmarshal obligations: %v", err)
	}
	var revOb swarm.WatchObligation
	for _, ob := range obSnap.Obligations {
		if !swarm.IsLowerHex64(ob.ObligationID) {
			t.Fatalf("bad obligation_id %q", ob.ObligationID)
		}
		if ob.Class == swarm.WatchClassReviewSlot && ob.ProbeEligible {
			revOb = ob
		}
	}
	if revOb.ObligationID == "" {
		t.Fatalf("expected review_slot obligation in %+v", obSnap.Obligations)
	}

	// 3. POST /probe rejects unknown fields (400), stale epoch (409), and executes valid fenced probe (200).
	badProbe := []byte(`{"effect_key":"` + strings.Repeat("a", 64) + `","obligation_id":"` + revOb.ObligationID + `","generation":1,"epoch":1,"extra":true}`)
	if rec := doReq(http.MethodPost, "/api/watch/swarms/"+root.SwarmID+"/probe", badProbe); rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown field probe got %d, want 400", rec.Code)
	}
	for _, fields := range []string{
		`"generation":1`, `"epoch":1`, `"generation":null,"epoch":1`,
		`"generation":1,"epoch":-1`, `"generation":"0","epoch":1`,
	} {
		body := []byte(fmt.Sprintf(`{"effect_key":"%s","obligation_id":"%s",%s}`, strings.Repeat("a", 64), revOb.ObligationID, fields))
		if rec := doReq(http.MethodPost, "/api/watch/swarms/"+root.SwarmID+"/probe", body); rec.Code != http.StatusBadRequest {
			t.Fatalf("malformed probe %s got %d, want 400", fields, rec.Code)
		}
	}
	staleProbe := []byte(fmt.Sprintf(`{"effect_key":"%s","obligation_id":"%s","generation":%d,"epoch":%d}`,
		strings.Repeat("b", 64), revOb.ObligationID, revOb.Generation, revOb.Epoch+5))
	if rec := doReq(http.MethodPost, "/api/watch/swarms/"+root.SwarmID+"/probe", staleProbe); rec.Code != http.StatusConflict {
		t.Fatalf("stale epoch probe got %d, want 409 (body=%s)", rec.Code, rec.Body.String())
	}

	validProbe := []byte(fmt.Sprintf(`{"effect_key":"%s","obligation_id":"%s","generation":%d,"epoch":%d}`,
		strings.Repeat("c", 64), revOb.ObligationID, revOb.Generation, revOb.Epoch))
	probeRec := doReq(http.MethodPost, "/api/watch/swarms/"+root.SwarmID+"/probe", validProbe)
	if probeRec.Code != http.StatusOK {
		t.Fatalf("valid probe got %d, want 200 (body=%s)", probeRec.Code, probeRec.Body.String())
	}
	if strings.Contains(probeRec.Body.String(), "v-secret-one") {
		t.Fatalf("probe response leaked reviewer name: %s", probeRec.Body.String())
	}

	// 4. POST /escalate rejects invalid reason_code (400), bad obligation_id/watcher (400), forged parent_swarm_id (403),
	// and enforces canonicalEffectDigest conflict detection across optional E1 metadata fields.
	badEsc := []byte(`{"effect_key":"` + strings.Repeat("d", 64) + `","reason_code":"free_text_reason"}`)
	if rec := doReq(http.MethodPost, "/api/watch/swarms/"+root.SwarmID+"/escalate", badEsc); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad reason_code got %d, want 400", rec.Code)
	}
	badObEsc := []byte(`{"effect_key":"` + strings.Repeat("d", 64) + `","reason_code":"review_stalled","obligation_id":"not-hex"}`)
	if rec := doReq(http.MethodPost, "/api/watch/swarms/"+root.SwarmID+"/escalate", badObEsc); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad obligation_id got %d, want 400", rec.Code)
	}
	badWatcherEsc := []byte(`{"effect_key":"` + strings.Repeat("d", 64) + `","reason_code":"review_stalled","watcher":"unknown_watcher"}`)
	if rec := doReq(http.MethodPost, "/api/watch/swarms/"+root.SwarmID+"/escalate", badWatcherEsc); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad watcher got %d, want 400", rec.Code)
	}
	forgedEsc := []byte(`{"effect_key":"` + strings.Repeat("d", 64) + `","reason_code":"review_stalled","parent_swarm_id":"` + unrelated.SwarmID + `"}`)
	if rec := doReq(http.MethodPost, "/api/watch/swarms/"+root.SwarmID+"/escalate", forgedEsc); rec.Code != http.StatusForbidden {
		t.Fatalf("forged parent got %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
	effMeta := strings.Repeat("9", 64)
	goodMetaEsc := []byte(fmt.Sprintf(`{"effect_key":"%s","reason_code":"review_stalled","obligation_id":"%s","watcher":"reviewwatch","generation":1,"epoch":1,"attempt":2}`, effMeta, revOb.ObligationID))
	if rec := doReq(http.MethodPost, "/api/watch/swarms/"+unrelated.SwarmID+"/escalate", goodMetaEsc); rec.Code != http.StatusOK {
		t.Fatalf("good metadata escalate got %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	// Identical replay returns 200; differing attempt with same effect_key conflicts (409).
	if rec := doReq(http.MethodPost, "/api/watch/swarms/"+unrelated.SwarmID+"/escalate", goodMetaEsc); rec.Code != http.StatusOK {
		t.Fatalf("replay metadata escalate got %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	diffMetaEsc := []byte(fmt.Sprintf(`{"effect_key":"%s","reason_code":"review_stalled","obligation_id":"%s","watcher":"reviewwatch","generation":1,"epoch":1,"attempt":3}`, effMeta, revOb.ObligationID))
	if rec := doReq(http.MethodPost, "/api/watch/swarms/"+unrelated.SwarmID+"/escalate", diffMetaEsc); rec.Code != http.StatusConflict {
		t.Fatalf("conflicting metadata escalate got %d, want 409 (body=%s)", rec.Code, rec.Body.String())
	}

	// 5. POST /api/watch/bridge/reconnect rejects URL injection (400) and invokes pinned callback without raw error leaks.
	urlReconn := []byte(`{"effect_key":"` + strings.Repeat("e", 64) + `","url":"https://evil.example"}`)
	if rec := doReq(http.MethodPost, "/api/watch/bridge/reconnect", urlReconn); rec.Code != http.StatusBadRequest {
		t.Fatalf("url field on reconnect got %d, want 400", rec.Code)
	}
	goodReconn := []byte(`{"effect_key":"` + strings.Repeat("e", 64) + `"}`)
	reconnRec := doReq(http.MethodPost, "/api/watch/bridge/reconnect", goodReconn)
	if reconnRec.Code != http.StatusOK {
		t.Fatalf("good reconnect got %d, want 200 (body=%s)", reconnRec.Code, reconnRec.Body.String())
	}
	if strings.Contains(reconnRec.Body.String(), "secret-raw-dial-error") {
		t.Fatalf("reconnect response leaked raw LastError: %s", reconnRec.Body.String())
	}
	if reconnectCalls.Load() != 1 {
		t.Fatalf("ComlinkReconnect calls = %d, want 1", reconnectCalls.Load())
	}
	// Replay of same reconnect effect_key also returns HTTP 200 without re-invoking callback.
	reconnReplay := doReq(http.MethodPost, "/api/watch/bridge/reconnect", goodReconn)
	if reconnReplay.Code != http.StatusOK {
		t.Fatalf("reconnect replay got %d, want 200 (body=%s)", reconnReplay.Code, reconnReplay.Body.String())
	}
	if reconnectCalls.Load() != 1 {
		t.Fatalf("ComlinkReconnect calls after replay = %d, want 1", reconnectCalls.Load())
	}
}

func TestWatchPort_RateLimitsAndDurableIdempotencyFence(t *testing.T) {
	dir := t.TempDir()
	sup, err := NewSupervisor(dir, false)
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)

	now := time.Date(2026, 12, 23, 18, 0, 0, 0, time.UTC)
	clk := func() time.Time { return now }

	sw1 := mustInitSwarm(t, mgr, swarm.InitSwarmRequest{Title: "S1", GoalPurpose: "G1", CoordinatorConvID: "c1"})
	sw2 := mustInitSwarm(t, mgr, swarm.InitSwarmRequest{Title: "S2", GoalPurpose: "G2", CoordinatorConvID: "c2"})
	sw3 := mustInitSwarm(t, mgr, swarm.InitSwarmRequest{Title: "S3", GoalPurpose: "G3", CoordinatorConvID: "c3"})
	sw4 := mustInitSwarm(t, mgr, swarm.InitSwarmRequest{Title: "S4", GoalPurpose: "G4", CoordinatorConvID: "c4"})

	// Setup a pending review slot on sw1 for /api/review-port/repairs rate limit verification too!
	w1, _ := mgr.SpawnMember(t.Context(), swarm.SpawnMemberRequest{SwarmID: sw1.SwarmID, CallerConvID: "c1", Name: "w1", Role: swarm.RoleWorker, Model: "pro", Brief: "w1"})
	v1, _ := mgr.SpawnMember(t.Context(), swarm.SpawnMemberRequest{SwarmID: sw1.SwarmID, CallerConvID: "c1", Name: "v1", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "v1", StartParked: true})
	v2, _ := mgr.SpawnMember(t.Context(), swarm.SpawnMemberRequest{SwarmID: sw1.SwarmID, CallerConvID: "c1", Name: "v2", Role: swarm.RoleVerifier, Model: "pro", Brief: "v2", StartParked: true})
	_ = v2
	_, _ = mgr.CreateTask(swarm.CreateTaskRequest{SwarmID: sw1.SwarmID, CallerConvID: "c1", Name: "t1", Purpose: "p1", Witnesses: []string{v1.Name}})
	_, _ = mgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: sw1.SwarmID, CallerConvID: "c1", TaskName: "t1", Assignee: w1.Name})
	_, _ = mgr.ReportWork(swarm.ReportWorkRequest{SwarmID: sw1.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t1", Content: "out"})
	_ = mgr.MarkReviewerConfirmedLoss(sw1.SwarmID, "t1", v1.Name, "killed", nex.TransitionReasonConfirmedTerminalLoss)
	snapRP, _ := mgr.ReviewPort().SnapshotReviews(t.Context(), evnectere.ReviewScope{SwarmID: sw1.SwarmID})

	var reconnectCalls atomic.Int32
	srv := New(Config{
		DataDir:    dir,
		Token:      "admin-tok-rl",
		Supervisor: sup,
		Swarms:     mgr,
		ComlinkReconnect: func() swarm.FederationLifecycleStatus {
			reconnectCalls.Add(1)
			return swarm.FederationLifecycleStatus{Configured: true, State: "connecting"}
		},
	})
	srv.watchEffects = newWatchEffectStore(dir, clk)
	t.Cleanup(srv.Close)

	supTok := sup.CurrentToken()
	postWatch := func(path, effKey, reason string) *httptest.ResponseRecorder {
		body := []byte(`{"effect_key":"` + effKey + `","reason_code":"` + reason + `"}`)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+supTok)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}

	k1 := strings.Repeat("1", 64)
	k2 := strings.Repeat("2", 64)
	k3 := strings.Repeat("3", 64)
	k4 := strings.Repeat("4", 64)
	k5 := strings.Repeat("5", 64)
	k6 := strings.Repeat("6", 64)
	k7 := strings.Repeat("7", 64)

	// Per-swarm limit: 2/min on sw1 (k1 via escalate, k2 via review-port repair, k3 -> 429!).
	if rec := postWatch("/api/watch/swarms/"+sw1.SwarmID+"/escalate", k1, "review_stalled"); rec.Code != http.StatusOK {
		t.Fatalf("sw1 mut 1 got %d: %s", rec.Code, rec.Body.String())
	}
	rpReq, _ := evnectere.NewRepairPendingSlotRequest(k2, snapRP.Slots[0].Subject, snapRP.Slots[0].Slot, snapRP.Slots[0].Epoch, snapRP.Slots[0].CurrentAssignment.AssignmentID, "killed")
	rpBody, _ := json.Marshal(rpReq)
	rpHTTP := httptest.NewRequest(http.MethodPost, "/api/review-port/repairs", bytes.NewReader(rpBody))
	rpHTTP.Header.Set("Authorization", "Bearer "+supTok)
	rpHTTP.Header.Set(evnectere.HeaderReviewPrincipal, PrincipalEventumdSupervisor)
	rpRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rpRec, rpHTTP)
	if rpRec.Code != http.StatusOK {
		t.Fatalf("sw1 repair mut 2 got %d: %s", rpRec.Code, rpRec.Body.String())
	}

	// 3rd mutation on sw1 hits per-swarm 2/min limit -> 429!
	if rec := postWatch("/api/watch/swarms/"+sw1.SwarmID+"/escalate", k3, "dispatch_unmatchable"); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("sw1 mut 3 got %d, want 429 (body=%s)", rec.Code, rec.Body.String())
	}

	// Conflicting effect_key reuse (k1 with different reason_code) returns 409 Conflict!
	if rec := postWatch("/api/watch/swarms/"+sw1.SwarmID+"/escalate", k1, "bridge_unavailable"); rec.Code != http.StatusConflict {
		t.Fatalf("conflicting k1 reuse got %d, want 409 (body=%s)", rec.Code, rec.Body.String())
	}

	// Duplicate k1 replay SUCCEEDS (200) WITHOUT charging sw1 or global buckets even though sw1 is at 0!
	if rec := postWatch("/api/watch/swarms/"+sw1.SwarmID+"/escalate", k1, "review_stalled"); rec.Code != http.StatusOK {
		t.Fatalf("duplicate k1 replay when sw1 exhausted got %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}

	// Global limit is 6/min (currently 2/6 consumed: k1 on sw1 + k2 repair on sw1).
	// Spend 2 on sw2 (4/6) and 2 on sw3 (6/6).
	for i, tc := range []struct {
		swarm string
		key   string
	}{
		{sw2.SwarmID, k3},
		{sw2.SwarmID, k4},
		{sw3.SwarmID, k5},
		{sw3.SwarmID, k6},
	} {
		if rec := postWatch("/api/watch/swarms/"+tc.swarm+"/escalate", tc.key, "review_stalled"); rec.Code != http.StatusOK {
			t.Fatalf("global fill #%d got %d: %s", i, rec.Code, rec.Body.String())
		}
	}

	// 7th global mutation on sw4 returns 429 Too Many Requests!
	if rec := postWatch("/api/watch/swarms/"+sw4.SwarmID+"/escalate", k7, "review_stalled"); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("global limit 7th request got %d, want 429 (body=%s)", rec.Code, rec.Body.String())
	}
	// Bridge reconnect also gated by global bucket -> 429 when global exhausted.
	reconnReq := httptest.NewRequest(http.MethodPost, "/api/watch/bridge/reconnect", bytes.NewReader([]byte(`{"effect_key":"`+k7+`"}`)))
	reconnReq.Header.Set("Authorization", "Bearer "+supTok)
	reconnRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(reconnRec, reconnReq)
	if reconnRec.Code != http.StatusTooManyRequests {
		t.Fatalf("reconnect when global exhausted got %d, want 429", reconnRec.Code)
	}
	if reconnectCalls.Load() != 0 {
		t.Fatalf("rate-limited reconnect invoked callback %d times, want 0", reconnectCalls.Load())
	}

	// Durable EffectKey fence survives Server restart!
	srvRestart := New(Config{
		DataDir:    dir,
		Token:      "admin-tok-rl",
		Supervisor: sup,
		Swarms:     mgr,
	})
	t.Cleanup(srvRestart.Close)
	replayReq := httptest.NewRequest(http.MethodPost, "/api/watch/swarms/"+sw1.SwarmID+"/escalate", bytes.NewReader([]byte(`{"effect_key":"`+k1+`","reason_code":"review_stalled"}`)))
	replayReq.Header.Set("Authorization", "Bearer "+supTok)
	replayRec := httptest.NewRecorder()
	srvRestart.Handler().ServeHTTP(replayRec, replayReq)
	if replayRec.Code != http.StatusOK {
		t.Fatalf("post-restart duplicate k1 replay got %d, want 200 (body=%s)", replayRec.Code, replayRec.Body.String())
	}
	conflictReq := httptest.NewRequest(http.MethodPost, "/api/watch/swarms/"+sw1.SwarmID+"/escalate", bytes.NewReader([]byte(`{"effect_key":"`+k1+`","reason_code":"dispatch_unmatchable"}`)))
	conflictReq.Header.Set("Authorization", "Bearer "+supTok)
	conflictRec := httptest.NewRecorder()
	srvRestart.Handler().ServeHTTP(conflictRec, conflictReq)
	if conflictRec.Code != http.StatusConflict {
		t.Fatalf("post-restart conflicting k1 got %d, want 409 (body=%s)", conflictRec.Code, conflictRec.Body.String())
	}

	// Advance clock by 61s -> buckets refill cleanly!
	now = now.Add(61 * time.Second)
	if rec := postWatch("/api/watch/swarms/"+sw4.SwarmID+"/escalate", k7, "review_stalled"); rec.Code != http.StatusOK {
		t.Fatalf("after 61s refill got %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
}

func TestWatchPort_ProbeErrorReturns503AndAbortsEffectKey(t *testing.T) {
	dir := t.TempDir()
	sup, err := NewSupervisor(dir, false)
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	var killedConv atomic.Value
	killedConv.Store("")
	mockLS := &convMetaMockLS{
		getAll: func(context.Context) (map[string]lsclient.TrajectorySummary, error) {
			cid, _ := killedConv.Load().(string)
			if cid == "" {
				return map[string]lsclient.TrajectorySummary{}, nil
			}
			return map[string]lsclient.TrajectorySummary{
				cid: {CascadeID: cid, Killed: true},
			}, nil
		},
	}
	mgr, err := swarm.NewManager(mockLS, dir, dir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)

	sw := mustInitSwarm(t, mgr, swarm.InitSwarmRequest{Title: "S-ProbeErr", GoalPurpose: "G-ProbeErr", CoordinatorConvID: "c-pe"})
	w1, _ := mgr.SpawnMember(t.Context(), swarm.SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "c-pe", Name: "w-pe-secret", Role: swarm.RoleWorker, Model: "pro", Brief: "w"})
	v1, _ := mgr.SpawnMember(t.Context(), swarm.SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "c-pe", Name: "v-pe-secret", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "v", StartParked: true})
	_, _ = mgr.CreateTask(swarm.CreateTaskRequest{SwarmID: sw.SwarmID, CallerConvID: "c-pe", Name: "t_pe_secret", Purpose: "p", Witnesses: []string{v1.Name}})
	_, _ = mgr.ClaimTask(swarm.ClaimTaskRequest{SwarmID: sw.SwarmID, CallerConvID: "c-pe", TaskName: "t_pe_secret", Assignee: w1.Name})
	_, _ = mgr.ReportWork(swarm.ReportWorkRequest{SwarmID: sw.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_pe_secret", Content: "out"})

	killedConv.Store(v1.ConversationID)

	// Block review_port/confirmed_loss.json so MarkReviewerConfirmedLoss fails inside ProbeSilentReviewSlot.
	lossPath := filepath.Join(dir, "review_port", "confirmed_loss.json")
	_ = os.RemoveAll(lossPath)
	if err := os.MkdirAll(filepath.Join(lossPath, "lock"), 0o700); err != nil {
		t.Fatalf("mkdir blocking confirmed_loss.json: %v", err)
	}

	srv := New(Config{
		DataDir:    dir,
		Token:      "admin-tok-pe",
		Supervisor: sup,
		Swarms:     mgr,
	})
	t.Cleanup(srv.Close)
	h := srv.Handler()
	supTok := sup.CurrentToken()

	obReq := httptest.NewRequest(http.MethodGet, "/api/watch/swarms/"+sw.SwarmID+"/obligations", nil)
	obReq.Header.Set("Authorization", "Bearer "+supTok)
	obRec := httptest.NewRecorder()
	h.ServeHTTP(obRec, obReq)
	if obRec.Code != http.StatusOK {
		t.Fatalf("GET obligations got %d: %s", obRec.Code, obRec.Body.String())
	}
	var obSnap swarm.WatchObligationsSnapshot
	if err := json.Unmarshal(obRec.Body.Bytes(), &obSnap); err != nil {
		t.Fatalf("unmarshal obligations: %v", err)
	}
	var revOb swarm.WatchObligation
	for _, ob := range obSnap.Obligations {
		if ob.Class == swarm.WatchClassReviewSlot && ob.ProbeEligible {
			revOb = ob
			break
		}
	}
	if revOb.ObligationID == "" {
		t.Fatalf("expected probe-eligible review obligation, got %+v", obSnap.Obligations)
	}

	effKey := strings.Repeat("f", 64)
	probeBody := []byte(fmt.Sprintf(`{"effect_key":"%s","obligation_id":"%s","generation":%d,"epoch":%d}`,
		effKey, revOb.ObligationID, revOb.Generation, revOb.Epoch))
	doProbe := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/watch/swarms/"+sw.SwarmID+"/probe", bytes.NewReader(probeBody))
		req.Header.Set("Authorization", "Bearer "+supTok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// 1. Failed MarkReviewerConfirmedLoss MUST return 503 "probe unavailable" (not 200) and abort effect_key.
	failRec := doProbe()
	if failRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("failed probe got %d, want 503 (body=%s)", failRec.Code, failRec.Body.String())
	}
	for _, secret := range []string{"v-pe-secret", "t_pe_secret", "confirmed_loss.json", "directory"} {
		if strings.Contains(failRec.Body.String(), secret) {
			t.Fatalf("503 probe error leaked %q: %s", secret, failRec.Body.String())
		}
	}
	srv.watchEffects.mu.Lock()
	_, stillPresent := srv.watchEffects.records[effKey]
	srv.watchEffects.mu.Unlock()
	if stillPresent {
		t.Fatalf("failed probe did not abort effect_key %s from watchEffects", effKey)
	}

	// 2. Unblock confirmed_loss.json and retry with SAME effect_key -> succeeds cleanly with 200 confirmed_loss.
	if err := os.RemoveAll(lossPath); err != nil {
		t.Fatalf("unblock confirmed_loss.json: %v", err)
	}
	okRec := doProbe()
	if okRec.Code != http.StatusOK {
		t.Fatalf("retried probe after abort got %d, want 200 (body=%s)", okRec.Code, okRec.Body.String())
	}
	var probeRes swarm.WatchProbeResult
	if err := json.Unmarshal(okRec.Body.Bytes(), &probeRes); err != nil {
		t.Fatalf("unmarshal probe result: %v", err)
	}
	if probeRes.Action != "confirmed_loss" {
		t.Fatalf("retried probe action = %q, want confirmed_loss", probeRes.Action)
	}
}

func TestWatchPort_BridgeReconnectRedactsStateAndConcurrentSameKeyReplay(t *testing.T) {
	dir := t.TempDir()
	sup, err := NewSupervisor(dir, false)
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)
	sw := mustInitSwarm(t, mgr, swarm.InitSwarmRequest{Title: "S-Conc", GoalPurpose: "G-Conc", CoordinatorConvID: "c-conc"})

	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	var stateToReturn atomic.Value
	stateToReturn.Store("connecting")

	srv := New(Config{
		DataDir:    dir,
		Token:      "admin-tok-conc",
		Supervisor: sup,
		Swarms:     mgr,
		ComlinkReconnect: func() swarm.FederationLifecycleStatus {
			if calls.Add(1) == 1 {
				close(started)
				<-release
			}
			st, _ := stateToReturn.Load().(string)
			return swarm.FederationLifecycleStatus{
				Configured: true,
				State:      st,
				Attempt:    1,
				LastError:  "secret-raw-reconnect-err",
			}
		},
	})
	t.Cleanup(srv.Close)
	h := srv.Handler()
	supTok := sup.CurrentToken()

	// 1. Eight simultaneous identical POST /api/watch/bridge/reconnect requests with SAME effect_key
	// must all return HTTP 200 and execute ComlinkReconnect exactly ONCE.
	const workers = 8
	effConc := strings.Repeat("1", 64)
	payload := []byte(`{"effect_key":"` + effConc + `"}`)

	type respTuple struct {
		code int
		body string
	}
	results := make([]respTuple, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(idx int) {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPost, "/api/watch/bridge/reconnect", bytes.NewReader(payload))
			req.Header.Set("Authorization", "Bearer "+supTok)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			results[idx] = respTuple{code: rec.Code, body: rec.Body.String()}
		}(i)
	}

	<-started
	// While first request is in-flight, a DIFFERENT op reusing the same effect_key MUST conflict with 409!
	conflictReq := httptest.NewRequest(http.MethodPost, "/api/watch/swarms/"+sw.SwarmID+"/escalate",
		bytes.NewReader([]byte(`{"effect_key":"`+effConc+`","reason_code":"review_stalled"}`)))
	conflictReq.Header.Set("Authorization", "Bearer "+supTok)
	conflictRec := httptest.NewRecorder()
	h.ServeHTTP(conflictRec, conflictReq)
	if conflictRec.Code != http.StatusConflict {
		close(release)
		t.Fatalf("different op reusing in-flight effect_key got %d, want 409", conflictRec.Code)
	}

	close(release)
	wg.Wait()

	if calls.Load() != 1 {
		t.Fatalf("8 concurrent same-key reconnects invoked callback %d times, want 1", calls.Load())
	}
	for i, r := range results {
		if r.code != http.StatusOK {
			t.Fatalf("concurrent reconnect[%d] got %d, want 200 (body=%s)", i, r.code, r.body)
		}
		var dec map[string]any
		if err := json.Unmarshal([]byte(r.body), &dec); err != nil {
			t.Fatalf("unmarshal concurrent reconnect[%d]: %v", i, err)
		}
		if dec["state"] != "reconnecting" {
			t.Fatalf("concurrent reconnect[%d] state = %v, want reconnecting", i, dec["state"])
		}
	}

	// 2. Arbitrary raw st.State MUST be mapped through closed allowlist (never leaked raw).
	stateToReturn.Store("dial tcp https://internal-secret-host:9999 refused")
	effRedacted := strings.Repeat("2", 64)
	redReq := httptest.NewRequest(http.MethodPost, "/api/watch/bridge/reconnect", bytes.NewReader([]byte(`{"effect_key":"`+effRedacted+`"}`)))
	redReq.Header.Set("Authorization", "Bearer "+supTok)
	redRec := httptest.NewRecorder()
	h.ServeHTTP(redRec, redReq)
	if redRec.Code != http.StatusOK {
		t.Fatalf("redacted reconnect got %d, want 200 (body=%s)", redRec.Code, redRec.Body.String())
	}
	if strings.Contains(redRec.Body.String(), "internal-secret-host") {
		t.Fatalf("reconnect leaked raw st.State: %s", redRec.Body.String())
	}
	var redDec map[string]any
	if err := json.Unmarshal(redRec.Body.Bytes(), &redDec); err != nil {
		t.Fatalf("unmarshal redacted reconnect: %v", err)
	}
	if redDec["state"] != "unknown" {
		t.Fatalf("unrecognized st.State mapped to %v, want unknown", redDec["state"])
	}
}

func TestWatchPort_CorruptedAndDurablePendingLedgerFailClosed(t *testing.T) {
	// 1. Corrupted existing watch_effects.json fails closed across mutations without overwriting ledger.
	dirBad := t.TempDir()
	supBad, err := NewSupervisor(dirBad, false)
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	corruptData := []byte(`{"version":1,"records":{corrupted-json`)
	ledgerPath := filepath.Join(dirBad, watchEffectsFileName)
	if err := os.WriteFile(ledgerPath, corruptData, 0o600); err != nil {
		t.Fatalf("write corrupt ledger: %v", err)
	}
	var badCalls atomic.Int32
	srvBad := New(Config{
		DataDir:    dirBad,
		Token:      "admin-tok-corrupt",
		Supervisor: supBad,
		ComlinkReconnect: func() swarm.FederationLifecycleStatus {
			badCalls.Add(1)
			return swarm.FederationLifecycleStatus{Configured: true, State: "connected"}
		},
	})
	t.Cleanup(srvBad.Close)

	req := httptest.NewRequest(http.MethodPost, "/api/watch/bridge/reconnect", bytes.NewReader([]byte(`{"effect_key":"`+strings.Repeat("a", 64)+`"}`)))
	req.Header.Set("Authorization", "Bearer "+supBad.CurrentToken())
	rec := httptest.NewRecorder()
	srvBad.Handler().ServeHTTP(rec, req)
	if rec.Code < 400 {
		t.Fatalf("corrupted ledger admitted mutation with status %d: %s", rec.Code, rec.Body.String())
	}
	if badCalls.Load() != 0 {
		t.Fatalf("corrupted ledger invoked ComlinkReconnect %d times, want 0", badCalls.Load())
	}
	afterRaw, err := os.ReadFile(ledgerPath)
	if err != nil || !bytes.Equal(afterRaw, corruptData) {
		t.Fatalf("corrupted ledger was overwritten or removed: err=%v raw=%q", err, string(afterRaw))
	}

	// 2. Durable Pending=true record on restart (uncertain crash outcome) fails closed with 409 Conflict.
	dirPend := t.TempDir()
	supPend, err := NewSupervisor(dirPend, false)
	if err != nil {
		t.Fatalf("NewSupervisor(pend): %v", err)
	}
	pendKey := strings.Repeat("b", 64)
	pendPayload := []byte(`{"effect_key":"` + pendKey + `"}`)
	canonDig, err := canonicalEffectDigest("watch_reconnect", "", watchReconnectRequest{EffectKey: pendKey})
	if err != nil {
		t.Fatalf("canonicalEffectDigest: %v", err)
	}
	diskBytes, err := json.Marshal(watchEffectStoreDisk{
		Version: 1,
		Records: map[string]*watchEffectRecord{
			pendKey: {
				EffectKey:       pendKey,
				Route:           "watch_reconnect",
				CanonicalDigest: canonDig,
				Pending:         true,
				RecordedAt:      time.Now().UTC(),
			},
		},
	})
	if err != nil {
		t.Fatalf("marshal pending disk: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dirPend, watchEffectsFileName), diskBytes, 0o600); err != nil {
		t.Fatalf("write pending ledger: %v", err)
	}
	var pendCalls atomic.Int32
	srvPend := New(Config{
		DataDir:    dirPend,
		Token:      "admin-tok-pend",
		Supervisor: supPend,
		ComlinkReconnect: func() swarm.FederationLifecycleStatus {
			pendCalls.Add(1)
			return swarm.FederationLifecycleStatus{Configured: true, State: "connected"}
		},
	})
	t.Cleanup(srvPend.Close)

	pendReq := httptest.NewRequest(http.MethodPost, "/api/watch/bridge/reconnect", bytes.NewReader(pendPayload))
	pendReq.Header.Set("Authorization", "Bearer "+supPend.CurrentToken())
	pendRec := httptest.NewRecorder()
	srvPend.Handler().ServeHTTP(pendRec, pendReq)
	if pendRec.Code != http.StatusConflict {
		t.Fatalf("durable pending uncertain record got %d, want 409 (body=%s)", pendRec.Code, pendRec.Body.String())
	}
	if pendCalls.Load() != 0 {
		t.Fatalf("durable pending record invoked ComlinkReconnect %d times, want 0", pendCalls.Load())
	}
}
