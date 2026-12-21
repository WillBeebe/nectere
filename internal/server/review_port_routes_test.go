package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestReviewPortRoutes_AuthAndTypedProtocol(t *testing.T) {
	dataDir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	ctx := context.Background()
	sw, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "ReviewPort HTTP Test",
		GoalPurpose:       "Verify authenticated local Watch & Repair Port HTTP endpoints",
		CoordinatorConvID: "conv-coord-rp",
		AutoSettle:        true,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	w1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-rp", Name: "w1", Role: swarm.RoleWorker, Model: "pro", Brief: "worker w1"})
	if err != nil {
		t.Fatalf("spawn w1: %v", err)
	}
	vA, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-rp", Name: "ver-a", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "verifier A", StartParked: true})
	if err != nil {
		t.Fatalf("spawn ver-a: %v", err)
	}
	vB, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-rp", Name: "ver-b", Role: swarm.RoleVerifier, Model: "pro", Brief: "verifier B", StartParked: true})
	if err != nil {
		t.Fatalf("spawn ver-b: %v", err)
	}
	vC, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-rp", Name: "ver-c", Role: swarm.RoleVerifier, Model: "pro", Brief: "verifier C", StartParked: true})
	if err != nil {
		t.Fatalf("spawn ver-c: %v", err)
	}
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: sw.SwarmID, CallerConvID: "conv-coord-rp", Name: "t_http", Purpose: "HTTP review port test",
		Witnesses: []string{vA.Name, vB.Name},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: sw.SwarmID, CallerConvID: "conv-coord-rp", TaskName: "t_http", Assignee: w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: sw.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_http", Content: "deliverable for HTTP port test",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}

	const primaryTok = "tok-primary-secret"
	const prevTok = "tok-previous-secret"
	srv := New(Config{
		DataDir:                dataDir,
		Token:                  primaryTok,
		PreviousToken:          prevTok,
		PreviousTokenExpiresAt: time.Now().Add(5 * time.Minute),
		Swarms:                 mgr,
		ReviewPortAllowedPrincipals: map[string][]string{
			"eventum-reconciler": {sw.SwarmID},
		},
	})
	defer srv.Close()

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Missing bearer token -> 401.
	resp, err := http.Get(ts.URL + "/api/review-port/capabilities")
	if err != nil {
		t.Fatalf("GET capabilities without auth: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("missing auth status = %d, want 401", resp.StatusCode)
	}

	// 2. Wrong bearer token -> Denied.
	badClient, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL:         ts.URL,
		BearerToken:     "wrong-token",
		CallerPrincipal: "eventum-reconciler",
		HTTPClient:      ts.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPReviewClient(bad): %v", err)
	}
	if _, err := badClient.ReviewCapabilities(ctx); contract.ErrorKindOf(err) != contract.ErrKindDenied {
		t.Fatalf("wrong token err = %v (kind=%s), want ErrKindDenied", err, contract.ErrorKindOf(err))
	}

	// 3. Unallowlisted principal -> Denied (403).
	unallowedClient, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL:         ts.URL,
		BearerToken:     primaryTok,
		CallerPrincipal: "rogue-principal",
		HTTPClient:      ts.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPReviewClient(unallowed): %v", err)
	}
	if _, err := unallowedClient.SnapshotReviews(ctx, evnectere.ReviewScope{SwarmID: sw.SwarmID}); contract.ErrorKindOf(err) != contract.ErrKindDenied {
		t.Fatalf("unallowlisted principal err = %v (kind=%s), want ErrKindDenied", err, contract.ErrorKindOf(err))
	}

	// 4. Token rotation: valid PreviousToken works cleanly.
	prevClient, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL:         ts.URL,
		BearerToken:     prevTok,
		CallerPrincipal: "eventum-reconciler",
		HTTPClient:      ts.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPReviewClient(prev): %v", err)
	}
	caps, err := prevClient.ReviewCapabilities(ctx)
	if err != nil {
		t.Fatalf("ReviewCapabilities with rotated previous token: %v", err)
	}
	if !caps.CanObserve() || !caps.CanRepair() || !caps.RequiresAuth || caps.ShadowModeOnly {
		t.Fatalf("unexpected ReviewPortCapabilities: %+v", caps)
	}

	// 5. Primary authenticated client: Snapshot, Observe, Repair, Lookup, and Conflict rejection.
	client, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL:         ts.URL,
		BearerToken:     primaryTok,
		CallerPrincipal: "eventum-reconciler",
		HTTPClient:      ts.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPReviewClient(primary): %v", err)
	}
	scope := evnectere.ReviewScope{SwarmID: sw.SwarmID}
	snap, err := client.SnapshotReviews(ctx, scope)
	if err != nil {
		t.Fatalf("SnapshotReviews: %v", err)
	}
	if len(snap.Slots) != 2 || !snap.Redacted {
		t.Fatalf("expected 2 redacted slots, got %d (redacted=%v)", len(snap.Slots), snap.Redacted)
	}
	obs, err := client.ObserveReviews(ctx, scope, "")
	if err != nil {
		t.Fatalf("ObserveReviews: %v", err)
	}
	if len(obs.Events) < 2 {
		t.Fatalf("expected >=2 initial slot_opened events, got %d", len(obs.Events))
	}

	// Confirm ver-b lost, then execute conditional repair over HTTP.
	if err := mgr.MarkReviewerConfirmedLoss(sw.SwarmID, "t_http", vB.Name, "process_crashed", nex.TransitionReasonConfirmedTerminalLoss); err != nil {
		t.Fatalf("MarkReviewerConfirmedLoss: %v", err)
	}
	var slotB evnectere.ReviewSlotProjection
	for _, sl := range snap.Slots {
		if sl.CurrentAssignment != nil && sl.CurrentAssignment.Reviewer.MemberName == vB.Name {
			slotB = sl
		}
	}
	req, err := evnectere.NewRepairPendingSlotRequest("eff-http-1", slotB.Subject, slotB.Slot, slotB.Epoch, slotB.CurrentAssignment.AssignmentID, "process_crashed")
	if err != nil {
		t.Fatalf("NewRepairPendingSlotRequest: %v", err)
	}
	req.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
	repairRes, err := client.RepairPendingSlot(ctx, req)
	if err != nil {
		t.Fatalf("RepairPendingSlot: %v", err)
	}
	if repairRes.Outcome != evnectere.RepairApplied || repairRes.ReviewerID != vC.Name || repairRes.Epoch != 2 {
		t.Fatalf("unexpected repair result: %+v", repairRes)
	}

	// Lookup with matching canonical digest succeeds.
	canonDig, err := req.CanonicalDigest()
	if err != nil {
		t.Fatalf("CanonicalDigest: %v", err)
	}
	lookup, err := client.LookupRepair(ctx, scope, "eff-http-1", canonDig)
	if err != nil || !lookup.Found || lookup.Result == nil || lookup.Result.Outcome != evnectere.RepairApplied {
		t.Fatalf("LookupRepair failed: res=%+v err=%v", lookup, err)
	}

	// Conflict rejection on canonical digest mismatch (both LookupRepair and RepairPendingSlot).
	if _, err := client.LookupRepair(ctx, scope, "eff-http-1", "deadbeef"); contract.ErrorKindOf(err) != contract.ErrKindConflict {
		t.Fatalf("LookupRepair canonical mismatch err = %v (kind=%s), want ErrKindConflict", err, contract.ErrorKindOf(err))
	}
	conflictReq := req
	conflictReq.ReasonRef = "different_reason_causing_digest_mismatch"
	if _, err := client.RepairPendingSlot(ctx, conflictReq); contract.ErrorKindOf(err) != contract.ErrKindConflict {
		t.Fatalf("RepairPendingSlot canonical mismatch err = %v (kind=%s), want ErrKindConflict", err, contract.ErrorKindOf(err))
	}
}

func TestReviewPortRoutes_EmptyAllowlistFailsClosedAndUnlistedPrincipalRejected(t *testing.T) {
	dataDir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	ctx := context.Background()
	sw, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "ReviewPort Fail-Closed Allowlist Test",
		GoalPurpose:       "Verify empty allowlist fails closed and unlisted principals are rejected",
		CoordinatorConvID: "conv-coord-rp-fc",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	const tok = "tok-review-port-fc"

	// 1. Live server with empty/nil ReviewPortAllowedPrincipals MUST fail closed with HTTP 403
	// even when presenting a valid bearer token and any X-Nectere-Principal header.
	srvEmpty := New(Config{
		DataDir: dataDir,
		Token:   tok,
		Swarms:  mgr,
	})
	defer srvEmpty.Close()
	tsEmpty := httptest.NewServer(srvEmpty.Handler())
	defer tsEmpty.Close()

	for _, tc := range []struct {
		path      string
		principal string
	}{
		{"/api/review-port/capabilities", "eventum-reconciler"},
		{"/api/review-port/reviews?swarm_id=" + sw.SwarmID, "arbitrary-principal"},
		{"/api/review-port/reviews/snapshot?swarm_id=" + sw.SwarmID, "local-operator"},
	} {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, tsEmpty.URL+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set(evnectere.HeaderReviewPrincipal, tc.principal)
		resp, err := tsEmpty.Client().Do(req)
		if err != nil {
			t.Fatalf("request %s: %v", tc.path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("empty allowlist %s principal=%q status = %d, want 403", tc.path, tc.principal, resp.StatusCode)
		}
	}

	// 2. Live server with explicit allowlist rejects arbitrary/unlisted X-Nectere-Principal with HTTP 403.
	srvAllowed := New(Config{
		DataDir: dataDir,
		Token:   tok,
		Swarms:  mgr,
		ReviewPortAllowedPrincipals: map[string][]string{
			"eventum-reconciler": {sw.SwarmID},
		},
	})
	defer srvAllowed.Close()
	tsAllowed := httptest.NewServer(srvAllowed.Handler())
	defer tsAllowed.Close()

	for _, tc := range []struct {
		path      string
		principal string
		wantCode  int
	}{
		{"/api/review-port/capabilities", "unlisted-principal", http.StatusForbidden},
		{"/api/review-port/reviews/snapshot?swarm_id=" + sw.SwarmID, "unlisted-principal", http.StatusForbidden},
		{"/api/review-port/reviews/snapshot?swarm_id=swm-other", "eventum-reconciler", http.StatusForbidden},
		{"/api/review-port/capabilities", "eventum-reconciler", http.StatusOK},
	} {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, tsAllowed.URL+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set(evnectere.HeaderReviewPrincipal, tc.principal)
		resp, err := tsAllowed.Client().Do(req)
		if err != nil {
			t.Fatalf("request %s: %v", tc.path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.wantCode {
			t.Fatalf("allowlist %s principal=%q status = %d, want %d", tc.path, tc.principal, resp.StatusCode, tc.wantCode)
		}
	}
}
