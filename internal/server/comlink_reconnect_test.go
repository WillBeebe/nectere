package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestComlinkReconnect_AuthMethodAndResponses(t *testing.T) {
	const adminTok = "admin-reconnect-tok"
	const hmacKey = "comlink-reconnect-execauth-secret-0123456789"

	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("execauth.NewIssuer: %v", err)
	}

	var calls atomic.Int32
	var nextStatus atomic.Value
	nextStatus.Store(swarm.FederationLifecycleStatus{
		Configured:  true,
		State:       "connecting",
		Attempt:     1,
		LastError:   "prev timeout",
		NextRetryAt: "2026-12-15T04:12:00Z",
	})

	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = adminTok
		c.HMACKey = hmacKey
		c.ComlinkReconnect = func() swarm.FederationLifecycleStatus {
			calls.Add(1)
			return nextStatus.Load().(swarm.FederationLifecycleStatus)
		}
	})
	h.Swarms.SetExecAuthIssuer(iss)

	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Reconnect ExecAuth Scope",
		GoalPurpose:       "Verify exec token cannot trigger bridge reconnect",
		CoordinatorConvID: "conv-reconn-coord",
	})
	tryV(h.Swarms.SpawnMembersMixed(context.Background(), swarm.SpawnMembersMixedRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-reconn-coord",
		Members:      []swarm.SpawnMemberRequest{{Name: "w1", Role: swarm.RoleWorker, Model: "flash-next", Brief: "Worker", StartParked: true}},
	}))(t, "SpawnMembersMixed")
	curSnap, ok := h.Swarms.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatalf("GetSwarm(%s) failed", snap.SwarmID)
	}
	execTok := mintExecTokenForTestMember(t, iss, curSnap, "w1")

	// Missing and invalid tokens are rejected with 401.
	for _, tok := range []string{"", "wrong-token"} {
		rec := h.doRec(http.MethodPost, "/api/comlink/reconnect", nil, tok)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("token=%q got status %d, want 401 (body=%s)", tok, rec.Code, rec.Body.String())
		}
	}

	// Non-POST methods are rejected with 405 (both via mux and direct handler guard).
	if rec := h.doRec(http.MethodGet, "/api/comlink/reconnect", nil, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET got status %d, want 401", rec.Code)
	}
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete} {
		rec := h.doRec(method, "/api/comlink/reconnect", nil)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s got status %d, want 405 (body=%s)", method, rec.Code, rec.Body.String())
		}
	}
	directRec := httptest.NewRecorder()
	h.Srv.handleComlinkReconnect(directRec, httptest.NewRequest(http.MethodGet, "/api/comlink/reconnect", nil))
	if directRec.Code != http.StatusMethodNotAllowed || directRec.Header().Get("Allow") != http.MethodPost {
		t.Fatalf("direct GET got code=%d allow=%q, want 405 / POST", directRec.Code, directRec.Header().Get("Allow"))
	}

	// Exec-agent token is valid on GET /api/health, yet forbidden (403) on POST /api/comlink/reconnect.
	healthReq := httptest.NewRequest(http.MethodGet, "/api/health", nil)
	healthReq.Header.Set("Authorization", "Bearer "+execTok)
	healthRec := httptest.NewRecorder()
	h.Handler.ServeHTTP(healthRec, healthReq)
	if healthRec.Code != http.StatusOK {
		t.Fatalf("exec token GET /api/health got %d, want 200 (body=%s)", healthRec.Code, healthRec.Body.String())
	}
	for _, hdr := range [][2]string{
		{"Authorization", "Bearer " + execTok},
		{execauth.HeaderExecToken, execTok},
	} {
		req := httptest.NewRequest(http.MethodPost, "/api/comlink/reconnect", nil)
		req.Header.Set(hdr[0], hdr[1])
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("exec header %s got %d, want 403 (body=%s)", hdr[0], rec.Code, rec.Body.String())
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("rejected requests invoked ComlinkReconnect %d times", calls.Load())
	}

	// Configured callback returns 202 {triggered:true, status:st}.
	rec := h.doRec(http.MethodPost, "/api/comlink/reconnect", nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("configured POST got %d, want 202 (body=%s)", rec.Code, rec.Body.String())
	}
	var accepted struct {
		Triggered bool                            `json:"triggered"`
		Status    swarm.FederationLifecycleStatus `json:"status"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &accepted); err != nil {
		t.Fatalf("decode 202 body: %v", err)
	}
	if !accepted.Triggered || !accepted.Status.Configured || accepted.Status.State != "connecting" ||
		accepted.Status.Attempt != 1 || accepted.Status.LastError != "prev timeout" || accepted.Status.NextRetryAt != "2026-12-15T04:12:00Z" {
		t.Fatalf("unexpected 202 payload: %+v", accepted)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected 1 callback call, got %d", calls.Load())
	}

	// Callback returning !Configured yields 200 {triggered:false, state:"unconfigured"}.
	nextStatus.Store(swarm.FederationLifecycleStatus{Configured: false, State: "idle"})
	rec = h.doRec(http.MethodPost, "/api/comlink/reconnect", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("unconfigured callback got %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var unconf struct {
		Triggered bool   `json:"triggered"`
		State     string `json:"state"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &unconf); err != nil {
		t.Fatalf("decode 200 body: %v", err)
	}
	if unconf.Triggered || unconf.State != "unconfigured" {
		t.Fatalf("unexpected 200 payload: %+v", unconf)
	}

	// Nil callback yields 200 {triggered:false, state:"unconfigured"}.
	hNil := newServerTestHarness(t, false, func(c *Config) { c.Token = adminTok })
	recNil := hNil.doRec(http.MethodPost, "/api/comlink/reconnect", nil)
	if recNil.Code != http.StatusOK {
		t.Fatalf("nil callback got %d, want 200 (body=%s)", recNil.Code, recNil.Body.String())
	}
	if err := json.Unmarshal(recNil.Body.Bytes(), &unconf); err != nil {
		t.Fatalf("decode nil 200 body: %v", err)
	}
	if unconf.Triggered || unconf.State != "unconfigured" {
		t.Fatalf("unexpected nil 200 payload: %+v", unconf)
	}
}

func TestHealth_ComlinkLifecycleStatus(t *testing.T) {
	// Without ComlinkStatus, additive keys are omitted.
	hNil := newServerTestHarness(t, false)
	rec := hNil.doRec(http.MethodGet, "/api/health", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("health without ComlinkStatus got %d", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode health: %v", err)
	}
	if _, ok := body["federation_configured"]; ok {
		t.Fatalf("unexpected federation_configured when ComlinkStatus is nil: %v", body)
	}
	if _, ok := body["comlink_bridge_state"]; ok {
		t.Fatalf("unexpected comlink_bridge_state when ComlinkStatus is nil: %v", body)
	}

	// With ComlinkStatus, both additive keys are returned accurately.
	var cur atomic.Value
	cur.Store(swarm.FederationLifecycleStatus{Configured: false, State: "unconfigured"})
	h := newServerTestHarness(t, false, func(c *Config) {
		c.ComlinkStatus = func() swarm.FederationLifecycleStatus {
			return cur.Load().(swarm.FederationLifecycleStatus)
		}
	})
	rec = h.doRec(http.MethodGet, "/api/health", nil)
	body = nil
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode health: %v", err)
	}
	if body["federation_configured"] != false || body["comlink_bridge_state"] != "unconfigured" {
		t.Fatalf("unexpected unconfigured health fields: %v", body)
	}

	cur.Store(swarm.FederationLifecycleStatus{Configured: true, State: "reconnecting", Attempt: 2, LastError: "eof"})
	rec = h.doRec(http.MethodGet, "/api/health", nil)
	body = nil
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode health: %v", err)
	}
	if body["federation_configured"] != true || body["comlink_bridge_state"] != "reconnecting" {
		t.Fatalf("unexpected reconnecting health fields: %v", body)
	}
}
