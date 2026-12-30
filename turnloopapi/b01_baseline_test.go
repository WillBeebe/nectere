package turnloopapi_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	evcontract "github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
)

func TestB01_ReviewHostLoopbackOracleParity(t *testing.T) {
	ctx := t.Context()

	var nilHost *turnloopapi.ReviewHost
	if _, _, err := nilHost.NewHTTPHandler("tok", nil); err == nil {
		t.Fatalf("nil ReviewHost.NewHTTPHandler must fail")
	}

	host, err := turnloopapi.OpenReviewHost(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sw, err := host.InitLocalSwarm(ctx, "B01 ReviewHost Oracle", "Freeze loopback ReviewHost parity")
	if err != nil {
		_ = host.Close()
		t.Fatal(err)
	}
	slot, err := host.CreateRepairableSlot(ctx, sw.SwarmID, "task-rp-b01", "deliverable-b01", "worker_exited")
	if err != nil {
		_ = host.Close()
		t.Fatal(err)
	}

	const tok = "tok-b01-loopback"
	const principal = "ada-adapter"
	const otherSwarmPrincipal = "other-swarm-adapter"

	// Empty allowlist handler fails closed (403) even with valid bearer token.
	emptyHandler, closeEmpty, err := host.NewHTTPHandler(tok, nil)
	if err != nil {
		_ = host.Close()
		t.Fatal(err)
	}
	emptySrv := httptest.NewServer(emptyHandler)
	reqEmpty, _ := http.NewRequestWithContext(ctx, http.MethodGet, emptySrv.URL+"/api/review-port/capabilities", nil)
	reqEmpty.Header.Set("Authorization", "Bearer "+tok)
	reqEmpty.Header.Set(evnectere.HeaderReviewPrincipal, principal)
	respEmpty, err := emptySrv.Client().Do(reqEmpty)
	if err != nil {
		emptySrv.Close()
		closeEmpty()
		_ = host.Close()
		t.Fatal(err)
	}
	respEmpty.Body.Close()
	emptySrv.Close()
	closeEmpty()
	if respEmpty.StatusCode != http.StatusForbidden {
		_ = host.Close()
		t.Fatalf("empty allowlist status=%d, want 403", respEmpty.StatusCode)
	}

	handler, closeSrv, err := host.NewHTTPHandler(tok, map[string][]string{
		principal:           {sw.SwarmID},
		otherSwarmPrincipal: {"swm-other-scope"},
	})
	if err != nil {
		_ = host.Close()
		t.Fatal(err)
	}
	ts := httptest.NewServer(handler)
	t.Cleanup(func() {
		ts.Close()
		closeSrv()
		_ = host.Close()
	})

	// 1. Missing bearer -> 401 with typed JSON and security headers matching daemon.
	req401, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/review-port/capabilities", nil)
	resp401, err := ts.Client().Do(req401)
	if err != nil {
		t.Fatal(err)
	}
	var err401 map[string]any
	_ = json.NewDecoder(resp401.Body).Decode(&err401)
	resp401.Body.Close()
	if resp401.StatusCode != http.StatusUnauthorized ||
		resp401.Header.Get("Cache-Control") != "no-store" ||
		resp401.Header.Get("Content-Type") != "application/json" ||
		resp401.Header.Get("Referrer-Policy") != "no-referrer" ||
		resp401.Header.Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("401 status=%d headers=%+v", resp401.StatusCode, resp401.Header)
	}
	if err401["kind"] != string(evcontract.ErrKindDenied) || err401["reason"] != string(evcontract.ReasonUnauthorized) {
		t.Fatalf("401 error payload mismatch: %+v", err401)
	}

	// 2. All 5 review routes match daemon shape on identical synthetic inputs.
	cli, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL: ts.URL, BearerToken: tok, CallerPrincipal: principal, HTTPClient: ts.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	caps, err := cli.ReviewCapabilities(ctx)
	if err != nil || !caps.CanObserve() || !caps.CanRepair() || !caps.RequiresAuth || caps.ShadowModeOnly {
		t.Fatalf("caps=%+v err=%v", caps, err)
	}
	scope := evnectere.ReviewScope{SwarmID: sw.SwarmID}
	snap, err := cli.SnapshotReviews(ctx, scope)
	if err != nil || len(snap.Slots) != 2 || !snap.Redacted {
		t.Fatalf("snapshot=%+v err=%v", snap, err)
	}
	obs, err := cli.ObserveReviews(ctx, scope, "")
	if err != nil || len(obs.Events) < 2 {
		t.Fatalf("observe events=%d err=%v", len(obs.Events), err)
	}

	// Both unknown principal and listed principal scoped to a different swarm MUST fail
	// closed with typed 403 and zero slot epoch mutation before valid replay.
	repReq, err := evnectere.NewRepairPendingSlotRequest(
		"eff-b01-loopback-1", slot.Subject, slot.Slot, slot.Epoch, slot.CurrentAssignment.AssignmentID, "worker_exited",
	)
	if err != nil {
		t.Fatal(err)
	}
	repReq.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
	repBody, _ := json.Marshal(repReq)
	for _, tc := range []struct {
		name       string
		principal  string
		wantReason evcontract.ReasonCode
	}{
		{"unknown_principal", "unlisted-caller", evcontract.ReasonUnauthorized},
		{"scope_mismatch_other_swarm_principal", otherSwarmPrincipal, evcontract.ReasonAudienceMismatch},
	} {
		forbidReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/api/review-port/repairs", bytes.NewReader(repBody))
		forbidReq.Header.Set("Authorization", "Bearer "+tok)
		forbidReq.Header.Set(evnectere.HeaderReviewPrincipal, tc.principal)
		forbidReq.Header.Set("Content-Type", "application/json")
		forbidResp, err := ts.Client().Do(forbidReq)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		var errBody map[string]any
		decodeErr := json.NewDecoder(forbidResp.Body).Decode(&errBody)
		forbidResp.Body.Close()
		if forbidResp.StatusCode != http.StatusForbidden {
			t.Fatalf("%s repair status=%d, want 403", tc.name, forbidResp.StatusCode)
		}
		if forbidResp.Header.Get("Cache-Control") != "no-store" ||
			forbidResp.Header.Get("Referrer-Policy") != "no-referrer" ||
			forbidResp.Header.Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("%s headers mismatch: %+v", tc.name, forbidResp.Header)
		}
		if decodeErr != nil || errBody["kind"] != string(evcontract.ErrKindDenied) || errBody["reason"] != string(tc.wantReason) {
			t.Fatalf("%s typed error mismatch: err=%v body=%+v (want reason=%s)", tc.name, decodeErr, errBody, tc.wantReason)
		}
		snapBefore, err := cli.SnapshotReviews(ctx, scope)
		if err != nil {
			t.Fatal(err)
		}
		for _, sl := range snapBefore.Slots {
			if sl.Slot == slot.Slot && (sl.Epoch != 1 || sl.CurrentAssignment == nil || sl.CurrentAssignment.Reviewer.MemberName != sw.LostWitness) {
				t.Fatalf("%s refused repair mutated slot: %+v", tc.name, sl)
			}
		}
	}

	// Concurrent same-key replay applies exactly once (epoch 1 -> 2, ReplacementWitness).
	var wg sync.WaitGroup
	results := make([]evnectere.RepairPendingSlotResult, 2)
	errs := make([]error, 2)
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = cli.RepairPendingSlot(ctx, repReq)
		}(i)
	}
	wg.Wait()
	for i := range 2 {
		if errs[i] != nil {
			t.Fatalf("concurrent repair[%d] err=%v", i, errs[i])
		}
		if results[i].Outcome != evnectere.RepairApplied || results[i].ReviewerID != sw.ReplacementWitness || results[i].Epoch != 2 {
			t.Fatalf("concurrent repair[%d]=%+v, want applied/%s/epoch=2", i, results[i], sw.ReplacementWitness)
		}
	}

	canon, err := repReq.CanonicalDigest()
	if err != nil {
		t.Fatal(err)
	}
	look, err := cli.LookupRepair(ctx, scope, "eff-b01-loopback-1", canon)
	if err != nil || !look.Found || look.Result == nil || look.Result.Epoch != 2 {
		t.Fatalf("lookup=%+v err=%v", look, err)
	}
	if _, err := cli.LookupRepair(ctx, scope, "eff-b01-loopback-1", "deadbeef"); evcontract.ErrorKindOf(err) != evcontract.ErrKindConflict {
		t.Fatalf("mismatch err=%v, want ErrKindConflict", err)
	}

	// R02 isolates ReviewHost.NewHTTPHandler onto a dedicated review-only mux:
	// unrelated daemon/admin routes must not be exposed even when authenticated.
	for _, extraPath := range []string{"/api/voice-demo/config", "/api/swarms", "/api/watch/swarms", "/voice", "/"} {
		extraReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+extraPath, nil)
		extraReq.Header.Set("Authorization", "Bearer "+tok)
		extraResp, err := ts.Client().Do(extraReq)
		if err != nil {
			t.Fatalf("GET %s: %v", extraPath, err)
		}
		extraResp.Body.Close()
		if extraResp.StatusCode != http.StatusNotFound {
			t.Fatalf("GET %s returned %d, want 404 on review-only handler", extraPath, extraResp.StatusCode)
		}
		if extraResp.Header.Get("X-Content-Type-Options") != "nosniff" || extraResp.Header.Get("Referrer-Policy") != "no-referrer" {
			t.Fatalf("GET %s missing security headers: %+v", extraPath, extraResp.Header)
		}
	}

	// Closed ReviewHost refuses new HTTP handlers.
	if err := host.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := host.NewHTTPHandler(tok, map[string][]string{principal: {sw.SwarmID}}); err == nil {
		t.Fatalf("closed ReviewHost.NewHTTPHandler must fail")
	}
}
