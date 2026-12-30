package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestB01_DaemonVoiceAutoDefaultAndRouteSet(t *testing.T) {
	// Unlike CLI (which defaults to legacy), daemon AdaClient defaults to "auto"
	// and switches to ada-conversation when NECTERE_VOICE_CONVERSATION_URL is set.
	t.Run("daemon_auto_default_with_conversation_url", func(t *testing.T) {
		t.Setenv("NECTERE_VOICE_CONVERSATION_URL", "")
		hLegacy := newServerTestHarness(t, true)
		if got := hLegacy.Srv.ensureVoiceAda().AdapterMode(); got != voicegraph.AdapterModeLegacy {
			t.Fatalf("empty env AdapterMode=%q, want legacy", got)
		}

		t.Setenv("NECTERE_VOICE_CONVERSATION_URL", "http://127.0.0.1:18090")
		t.Setenv("NECTERE_VOICE_CONVERSATION_TOKEN", "tok-daemon-synthetic")
		hAuto := newServerTestHarness(t, true)
		if got := hAuto.Srv.ensureVoiceAda().AdapterMode(); got != voicegraph.AdapterModeAdaConversation {
			t.Fatalf("configured URL AdapterMode=%q, want ada-conversation", got)
		}
	})

	// Freeze exact voice HTTP route set, headers, status classes, and preview ID relationships.
	t.Run("voice_routes_headers_and_continuation_relationships", func(t *testing.T) {
		h := newServerTestHarness(t, true)

		// Static UI routes return 200 with security headers.
		for _, path := range []string{"/voice", "/voice.js", "/assets/fari/voice-hud.v2.json"} {
			rec := h.doRec(http.MethodGet, path, nil)
			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s = %d, want 200", path, rec.Code)
			}
			if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
				t.Fatalf("GET %s X-Content-Type-Options=%q, want nosniff", path, got)
			}
			if got := rec.Header().Get("Referrer-Policy"); got != "no-referrer" {
				t.Fatalf("GET %s Referrer-Policy=%q, want no-referrer", path, got)
			}
		}

		// Config route requires auth and returns expected JSON keys with no-store.
		unauthReq := httptest.NewRequest(http.MethodGet, "/api/voice-demo/config", nil)
		unauthRec := httptest.NewRecorder()
		h.Handler.ServeHTTP(unauthRec, unauthReq)
		if unauthRec.Code != http.StatusUnauthorized {
			t.Fatalf("unauth GET /api/voice-demo/config = %d, want 401", unauthRec.Code)
		}

		cfgRec := h.doRec(http.MethodGet, "/api/voice-demo/config", nil)
		if cfgRec.Code != http.StatusOK {
			t.Fatalf("GET /api/voice-demo/config = %d, want 200", cfgRec.Code)
		}
		if cc := cfgRec.Header().Get("Cache-Control"); cc != "no-store" {
			t.Fatalf("config Cache-Control=%q, want no-store", cc)
		}
		var cfgBody map[string]any
		if err := json.Unmarshal(cfgRec.Body.Bytes(), &cfgBody); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"ada_base_url", "stt_base_url", "local_stt", "ada_audio_model", "ada_has_key", "swarms"} {
			if _, ok := cfgBody[key]; !ok {
				t.Fatalf("GET /api/voice-demo/config missing key %q: %+v", key, cfgBody)
			}
		}

		// Seed demo swarm and exercise voice-frame state machine.
		var seedResp struct {
			Swarm *swarm.SwarmSnapshot `json:"swarm"`
		}
		if code := h.recJSON(t, http.MethodPost, "/api/voice-demo/seed", nil, &seedResp); code != http.StatusOK {
			t.Fatalf("POST /api/voice-demo/seed = %d, want 200", code)
		}
		swID := seedResp.Swarm.SwarmID

		// Missing and unknown kind return 400.
		for _, body := range []map[string]any{
			{"transcript": "hold auth tests"},
			{"kind": "bogus", "transcript": "hold auth tests"},
		} {
			rec := h.doRec(http.MethodPost, "/api/swarms/"+swID+"/voice-frame", body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("invalid kind %+v: status=%d, want 400", body, rec.Code)
			}
		}

		// Open preview -> revise preview -> standalone say blocked (409) -> stale end blocked (409) -> valid end (200) -> replay (409).
		var p1 voiceFrameResp
		if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swID+"/voice-frame", map[string]any{
			"kind": "part", "transcript": "hold api build", "source": "path_a_daemon",
		}, &p1); code != http.StatusOK {
			t.Fatalf("part1 status=%d, want 200", code)
		}
		if p1.Applied || !p1.Frame.Pending || p1.Frame.Kind != "part" || p1.Frame.StreamGeneration == "" || p1.Frame.DraftID == "" {
			t.Fatalf("unexpected part1: %+v", p1)
		}

		var p2 voiceFrameResp
		if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swID+"/voice-frame", map[string]any{
			"kind":              "part",
			"transcript":        "hold auth tests",
			"source":            "path_a_daemon",
			"stream_generation": p1.Frame.StreamGeneration,
			"draft_id":          p1.Frame.DraftID,
		}, &p2); code != http.StatusOK {
			t.Fatalf("part2 status=%d, want 200", code)
		}
		if p2.Applied || !p2.Frame.Pending || p2.Frame.StreamGeneration != p1.Frame.StreamGeneration || p2.Frame.DraftID == p1.Frame.DraftID {
			t.Fatalf("preview ID relationship broken: p1=(%q,%q) p2=(%q,%q)",
				p1.Frame.StreamGeneration, p1.Frame.DraftID, p2.Frame.StreamGeneration, p2.Frame.DraftID)
		}

		// Standalone say while draft pending -> 409, zero hold changes.
		if rec := h.doRec(http.MethodPost, "/api/swarms/"+swID+"/voice-frame", map[string]any{
			"kind": "say", "transcript": "hold auth tests",
		}); rec.Code != http.StatusConflict {
			t.Fatalf("say while pending = %d, want 409", rec.Code)
		}
		// Stale end referencing p1 draft_id -> 409, zero hold changes.
		if rec := h.doRec(http.MethodPost, "/api/swarms/"+swID+"/voice-frame", map[string]any{
			"kind":              "end",
			"transcript":        "hold auth tests",
			"stream_generation": p1.Frame.StreamGeneration,
			"draft_id":          p1.Frame.DraftID,
		}); rec.Code != http.StatusConflict {
			t.Fatalf("stale end = %d, want 409", rec.Code)
		}
		snapMid, _ := h.Swarms.GetSwarmReadOnly(swID)
		if snapMid.Tasks["auth_tests"].Status == swarm.TaskStatusWaitingHold {
			t.Fatalf("refused voice frames mutated auth_tests")
		}

		// Commit with latest continuation p2 -> 200, applied=true.
		var fin voiceFrameResp
		if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+swID+"/voice-frame", map[string]any{
			"kind":              "end",
			"transcript":        "hold auth tests",
			"source":            "path_a_daemon",
			"stream_generation": p2.Frame.StreamGeneration,
			"draft_id":          p2.Frame.DraftID,
		}, &fin); code != http.StatusOK {
			t.Fatalf("end status=%d, want 200", code)
		}
		if !fin.Applied || fin.Action != "task_held" || fin.Frame.Pending || fin.Frame.Kind != "end" {
			t.Fatalf("unexpected final voice response: %+v", fin)
		}

		// Replaying consumed continuation -> 409.
		if rec := h.doRec(http.MethodPost, "/api/swarms/"+swID+"/voice-frame", map[string]any{
			"kind":              "end",
			"transcript":        "hold auth tests",
			"stream_generation": p2.Frame.StreamGeneration,
			"draft_id":          p2.Frame.DraftID,
		}); rec.Code != http.StatusConflict {
			t.Fatalf("replay end = %d, want 409", rec.Code)
		}

		// Confirm voice-audio empty body fails closed with 400 and dag/batch route is mounted.
		if rec := h.doRec(http.MethodPost, "/api/swarms/"+swID+"/voice-audio?kind=say", []byte{}); rec.Code != http.StatusBadRequest {
			t.Fatalf("empty voice-audio = %d, want 400", rec.Code)
		}
		if rec := h.doRec(http.MethodPost, "/api/swarms/"+swID+"/dag/batch", map[string]any{"ops": []any{}, "dry_run": true}); rec.Code != http.StatusBadRequest && rec.Code != http.StatusOK {
			t.Fatalf("dag/batch unexpected status = %d", rec.Code)
		}
	})
}

func TestB01_ReviewPortDaemonParityAndRefusals(t *testing.T) {
	ctx := t.Context()

	// 1. Nil manager fails closed with 503 + typed JSON + no-store + security headers.
	srvNil := New(Config{DataDir: t.TempDir(), Token: "tok-rp-nil"})
	defer srvNil.Close()
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/review-port/capabilities"},
		{http.MethodGet, "/api/review-port/reviews?swarm_id=swm-x"},
		{http.MethodGet, "/api/review-port/reviews/snapshot?swarm_id=swm-x"},
		{http.MethodPost, "/api/review-port/repairs"},
		{http.MethodGet, "/api/review-port/repairs/eff-x?swarm_id=swm-x"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		rec := httptest.NewRecorder()
		srvNil.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("nil manager %s %s = %d, want 503", tc.method, tc.path, rec.Code)
		}
		if rec.Header().Get("Cache-Control") != "no-store" || rec.Header().Get("Content-Type") != "application/json" ||
			rec.Header().Get("Referrer-Policy") != "no-referrer" || rec.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("nil manager headers mismatch on %s: %+v", tc.path, rec.Header())
		}
		var errBody map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &errBody); err != nil {
			t.Fatal(err)
		}
		if errBody["kind"] != string(contract.ErrKindTransient) || errBody["reason"] != string(contract.ReasonDispatchUnknown) {
			t.Fatalf("nil manager error body mismatch: %+v", errBody)
		}
	}

	// 2. Real manager fixture matching TurnLoopAPI synthetic inputs across all 5 routes.
	dataDir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	sw, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title: "B01 ReviewPort Oracle", GoalPurpose: "Freeze daemon review-port responses",
		CoordinatorConvID: "conv-coord-b01", AutoSettle: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	w1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-b01", Name: "w1", Role: swarm.RoleWorker, Model: "pro", Brief: "worker"})
	if err != nil {
		t.Fatal(err)
	}
	vA, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-b01", Name: "ver-a", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "primary", StartParked: true})
	if err != nil {
		t.Fatal(err)
	}
	vB, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-b01", Name: "ver-b", Role: swarm.RoleVerifier, Model: "pro", Brief: "lost", StartParked: true})
	if err != nil {
		t.Fatal(err)
	}
	vC, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: sw.SwarmID, CallerConvID: "conv-coord-b01", Name: "ver-c", Role: swarm.RoleVerifier, Model: "pro", Brief: "replacement", StartParked: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: sw.SwarmID, CallerConvID: "conv-coord-b01", Name: "task-rp-b01", Purpose: "oracle task",
		Witnesses: []string{vA.Name, vB.Name},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: sw.SwarmID, CallerConvID: "conv-coord-b01", TaskName: "task-rp-b01", Assignee: w1.Name,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: sw.SwarmID, CallerConvID: w1.ConversationID, TaskName: "task-rp-b01", Content: "deliverable-b01",
	}); err != nil {
		t.Fatal(err)
	}
	if err := mgr.MarkReviewerConfirmedLoss(sw.SwarmID, "task-rp-b01", vB.Name, "worker_exited", nex.TransitionReasonConfirmedTerminalLoss); err != nil {
		t.Fatal(err)
	}

	const primaryTok = "tok-b01-primary"
	const prevTok = "tok-b01-previous"
	const principal = "ada-adapter"
	const otherSwarmPrincipal = "other-swarm-adapter"
	srv := New(Config{
		DataDir:                dataDir,
		Token:                  primaryTok,
		PreviousToken:          prevTok,
		PreviousTokenExpiresAt: time.Now().Add(5 * time.Minute),
		Swarms:                 mgr,
		ReviewPortAllowedPrincipals: map[string][]string{
			principal:           {sw.SwarmID},
			otherSwarmPrincipal: {"swm-other-scope"},
		},
	})
	defer srv.Close()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Auth failure yields typed 401 with zero mutations.
	req401, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/review-port/capabilities", nil)
	resp401, err := ts.Client().Do(req401)
	if err != nil {
		t.Fatal(err)
	}
	defer resp401.Body.Close()
	if resp401.StatusCode != http.StatusUnauthorized || resp401.Header.Get("Cache-Control") != "no-store" ||
		resp401.Header.Get("Referrer-Policy") != "no-referrer" {
		t.Fatalf("401 status=%d headers=%+v", resp401.StatusCode, resp401.Header)
	}

	// Token rotation normalized on valid PreviousToken.
	prevCli, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL: ts.URL, BearerToken: prevTok, CallerPrincipal: principal, HTTPClient: ts.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	caps, err := prevCli.ReviewCapabilities(ctx)
	if err != nil || !caps.CanObserve() || !caps.CanRepair() || !caps.RequiresAuth || caps.ShadowModeOnly {
		t.Fatalf("rotated caps=%+v err=%v", caps, err)
	}

	// All 5 routes exercised via primary client, including concurrent same-key replay.
	cli, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL: ts.URL, BearerToken: primaryTok, CallerPrincipal: principal, HTTPClient: ts.Client(),
	})
	if err != nil {
		t.Fatal(err)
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

	var lostSlot evnectere.ReviewSlotProjection
	for _, sl := range snap.Slots {
		if sl.CurrentAssignment != nil && sl.CurrentAssignment.Reviewer.MemberName == vB.Name {
			lostSlot = sl
		}
	}
	repReq, err := evnectere.NewRepairPendingSlotRequest(
		"eff-b01-daemon-1", lostSlot.Subject, lostSlot.Slot, lostSlot.Epoch, lostSlot.CurrentAssignment.AssignmentID, "worker_exited",
	)
	if err != nil {
		t.Fatal(err)
	}
	repReq.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
	repBody, err := json.Marshal(repReq)
	if err != nil {
		t.Fatal(err)
	}

	// Both unknown principal and listed principal scoped to a different swarm MUST fail
	// closed with typed 403 and zero slot epoch mutation before valid replay.
	for _, tc := range []struct {
		name       string
		principal  string
		wantReason contract.ReasonCode
	}{
		{"unknown_principal", "unlisted-caller", contract.ReasonUnauthorized},
		{"scope_mismatch_other_swarm_principal", otherSwarmPrincipal, contract.ReasonAudienceMismatch},
	} {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/api/review-port/repairs", bytes.NewReader(repBody))
		req.Header.Set("Authorization", "Bearer "+primaryTok)
		req.Header.Set(evnectere.HeaderReviewPrincipal, tc.principal)
		req.Header.Set("Content-Type", "application/json")
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		var errBody map[string]any
		decodeErr := json.NewDecoder(resp.Body).Decode(&errBody)
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("%s repair status=%d, want 403", tc.name, resp.StatusCode)
		}
		if resp.Header.Get("Cache-Control") != "no-store" ||
			resp.Header.Get("Referrer-Policy") != "no-referrer" ||
			resp.Header.Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("%s headers mismatch: %+v", tc.name, resp.Header)
		}
		if decodeErr != nil || errBody["kind"] != string(contract.ErrKindDenied) || errBody["reason"] != string(tc.wantReason) {
			t.Fatalf("%s typed error mismatch: err=%v body=%+v (want reason=%s)", tc.name, decodeErr, errBody, tc.wantReason)
		}
		snapBefore, err := cli.SnapshotReviews(ctx, scope)
		if err != nil {
			t.Fatal(err)
		}
		for _, sl := range snapBefore.Slots {
			if sl.Slot == lostSlot.Slot && (sl.Epoch != 1 || sl.CurrentAssignment == nil || sl.CurrentAssignment.Reviewer.MemberName != vB.Name) {
				t.Fatalf("%s refused repair mutated slot: %+v", tc.name, sl)
			}
		}
	}

	// Concurrent same-key replay produces exactly one epoch advance (1 -> 2) to vC.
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
		if results[i].Outcome != evnectere.RepairApplied || results[i].ReviewerID != vC.Name || results[i].Epoch != 2 {
			t.Fatalf("concurrent repair[%d]=%+v, want applied/%s/epoch=2", i, results[i], vC.Name)
		}
	}
	canon, err := repReq.CanonicalDigest()
	if err != nil {
		t.Fatal(err)
	}
	look, err := cli.LookupRepair(ctx, scope, "eff-b01-daemon-1", canon)
	if err != nil || !look.Found || look.Result == nil || look.Result.Epoch != 2 {
		t.Fatalf("lookup=%+v err=%v", look, err)
	}
}
