package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/meshbalance"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func seedInboxHandoff(t *testing.T, mgr *swarm.Manager, swarmID, qID, dedupKey, summary string) *memoria.SwarmHandoffRecord {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	rec := memoria.SwarmHandoffRecord{
		Schema:      memoria.HandoffRecordSchema,
		SwarmID:     swarmID,
		Title:       "Handoff " + swarmID,
		GoalPurpose: "Verify inbox API",
		FinalStatus: "completed",
		Revision:    1,
		CreatedAt:   now,
		RecordedAt:  now,
		UnresolvedQuestions: []memoria.HandoffQuestion{
			{
				QuestionID: qID,
				DedupKey:   dedupKey,
				SwarmID:    swarmID,
				Summary:    summary,
				Prompt:     "Choose the rollout mode.",
				Status:     memoria.HandoffQuestionUnresolved,
				CreatedAt:  now,
				UpdatedAt:  now,
			},
		},
		FollowUps: []memoria.HandoffFollowUp{
			{
				FollowUpID:         "fu-weave-" + qID,
				Title:              "Weaved follow-up",
				GoalPurpose:        "Continue once answered",
				DependsOnQuestions: []string{qID},
				AutoChain:          false,
				Classification:     memoria.HandoffFollowUpClassParkWeaving,
				Status:             memoria.HandoffFollowUpStatusParked,
			},
			{
				FollowUpID:     "fu-imm-" + qID,
				Title:          "Immediate follow-up",
				GoalPurpose:    "Ready right away",
				AutoChain:      true,
				Classification: memoria.HandoffFollowUpClassImmediateChain,
				Status:         memoria.HandoffFollowUpStatusReadyToChain,
			},
		},
	}
	out, err := mgr.PublishSwarmHandoff(rec, memoria.PublishHandoffOptions{
		ExpectedNew: true,
		RequestID:   "seed:" + swarmID + ":" + qID,
		Now:         now,
	})
	if err != nil {
		t.Fatalf("PublishSwarmHandoff(%s, %s): %v", swarmID, qID, err)
	}
	return out
}

func doJSONReq(t *testing.T, h *serverTestHarness, method, target string, body any, hdrs map[string]string, tok string) (int, []byte) {
	t.Helper()
	var rdr *bytes.Reader
	if body != nil {
		switch v := body.(type) {
		case string:
			rdr = bytes.NewReader([]byte(v))
		default:
			b, err := json.Marshal(v)
			if err != nil {
				t.Fatalf("marshal body: %v", err)
			}
			rdr = bytes.NewReader(b)
		}
	} else {
		rdr = bytes.NewReader(nil)
	}
	req, err := http.NewRequest(method, target, rdr)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Host = "127.0.0.1:41234"
	if tok != "" {
		req.Header.Set("X-Sidecar-Token", tok)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	rec := h.doRecReq(req)
	return rec.Code, rec.Body.Bytes()
}

func (h *serverTestHarness) doRecReq(req *http.Request) *responseCapture {
	w := &responseCapture{hdr: make(http.Header), code: http.StatusOK}
	h.Handler.ServeHTTP(w, req)
	return w
}

type responseCapture struct {
	hdr  http.Header
	Body bytes.Buffer
	code int
	Code int
}

func (r *responseCapture) Header() http.Header { return r.hdr }
func (r *responseCapture) WriteHeader(code int) {
	r.code = code
	r.Code = code
}
func (r *responseCapture) Write(p []byte) (int, error) {
	if r.Code == 0 {
		r.Code = http.StatusOK
	}
	return r.Body.Write(p)
}

func TestQuestionInboxAPI_AuthOriginAndExecScope(t *testing.T) {
	const adminTok = "inbox-admin-token-32-bytes-long!"
	const hmacKey = "inbox-hmac-key-32-bytes-minimum!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = adminTok
		c.HMACKey = hmacKey
	})
	h.Swarms.SetExecAuthIssuer(iss)

	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Inbox Auth",
		GoalPurpose:       "Verify auth guards",
		CoordinatorConvID: "conv-coord-auth",
	})
	tryV(h.Swarms.SpawnMembersMixed(context.Background(), swarm.SpawnMembersMixedRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-auth",
		Members:      []swarm.SpawnMemberRequest{{Name: "w1", Role: swarm.RoleWorker, Model: "auto", Brief: "worker", StartParked: true}},
	}))(t, "SpawnMembersMixed")
	curSnap, _ := h.Swarms.GetSwarm(snap.SwarmID)
	execTok := mintExecTokenForTestMember(t, iss, curSnap, "w1")
	workerConv := curSnap.Members["w1"].ConversationID

	rec := seedInboxHandoff(t, h.Swarms, snap.SwarmID, "q-auth", "dk-auth", "Approve rollout?")
	rev := rec.UnresolvedQuestions[0].Revision

	// Unauthenticated -> 401 across all 6 endpoints.
	for _, ep := range [][2]string{
		{"GET", "/api/inbox/questions"},
		{"GET", "/api/inbox/questions/q-auth"},
		{"POST", "/api/inbox/questions/q-auth/answer"},
		{"GET", "/api/continuity/handoffs"},
		{"POST", "/api/swarms/" + snap.SwarmID + "/wait-for"},
		{"GET", "/api/mesh/saturation"},
	} {
		code, _ := doJSONReq(t, h, ep[0], ep[1], nil, nil, "")
		if code != http.StatusUnauthorized {
			t.Fatalf("unauth %s %s = %d, want 401", ep[0], ep[1], code)
		}
	}

	// Exec token -> 403 across all 6 endpoints.
	execHdr := map[string]string{execauth.HeaderExecToken: execTok}
	for _, ep := range [][2]string{
		{"GET", "/api/inbox/questions"},
		{"GET", "/api/inbox/questions/q-auth"},
		{"POST", "/api/inbox/questions/q-auth/answer"},
		{"GET", "/api/continuity/handoffs"},
		{"POST", "/api/swarms/" + snap.SwarmID + "/wait-for"},
		{"GET", "/api/mesh/saturation"},
	} {
		code, _ := doJSONReq(t, h, ep[0], ep[1], map[string]any{}, execHdr, "")
		if code != http.StatusForbidden {
			t.Fatalf("exec token %s %s = %d, want 403", ep[0], ep[1], code)
		}
	}

	// Non-loopback Origin and cross-site Sec-Fetch-Site -> 403.
	code, _ := doJSONReq(t, h, "POST", "/api/inbox/questions/q-auth/answer", map[string]any{
		"swarm_id": snap.SwarmID, "expected_revision": rev, "answer": "yes",
	}, map[string]string{"Origin": "https://evil.example"}, adminTok)
	if code != http.StatusForbidden {
		t.Fatalf("evil origin answer = %d, want 403", code)
	}
	code, _ = doJSONReq(t, h, "POST", "/api/swarms/"+snap.SwarmID+"/wait-for", map[string]any{
		"wait_for_swarm_ids": []string{"swm-up"},
	}, map[string]string{"Sec-Fetch-Site": "cross-site"}, adminTok)
	if code != http.StatusForbidden {
		t.Fatalf("cross-site wait-for = %d, want 403", code)
	}

	// Forged conv header -> 401.
	code, _ = doJSONReq(t, h, "POST", "/api/inbox/questions/q-auth/answer", map[string]any{
		"swarm_id": snap.SwarmID, "expected_revision": rev, "answer": "yes",
	}, map[string]string{HeaderConvID: "conv-coord-auth", HeaderConvSig: "forged"}, adminTok)
	if code != http.StatusUnauthorized {
		t.Fatalf("forged conv header = %d, want 401", code)
	}

	// Valid worker signed conv header -> 403 on answer and wait-for.
	wSig := activeconv.SignCaller(hmacKey, workerConv, 0, "mcp_conv_header")
	code, _ = doJSONReq(t, h, "POST", "/api/inbox/questions/q-auth/answer", map[string]any{
		"swarm_id": snap.SwarmID, "expected_revision": rev, "answer": "yes",
	}, map[string]string{HeaderConvID: workerConv, HeaderConvSig: wSig}, adminTok)
	if code != http.StatusForbidden {
		t.Fatalf("worker conv header answer = %d, want 403", code)
	}
	code, _ = doJSONReq(t, h, "POST", "/api/swarms/"+snap.SwarmID+"/wait-for", map[string]any{
		"wait_for_swarm_ids": []string{"swm-up"},
	}, map[string]string{HeaderConvID: workerConv, HeaderConvSig: wSig}, adminTok)
	if code != http.StatusForbidden {
		t.Fatalf("worker conv header wait-for = %d, want 403", code)
	}

	// Valid coordinator signed conv header overrides spoofed answered_by.
	cSig := activeconv.SignCaller(hmacKey, "conv-coord-auth", 0, "mcp_conv_header")
	code, raw := doJSONReq(t, h, "POST", "/api/inbox/questions/q-auth/answer", map[string]any{
		"swarm_id": snap.SwarmID, "expected_revision": rev, "answer": "ship it", "answered_by": "spoofed-user", "skip_weave": true,
	}, map[string]string{HeaderConvID: "conv-coord-auth", HeaderConvSig: cSig, "Origin": "http://127.0.0.1:41234"}, adminTok)
	if code != http.StatusOK {
		t.Fatalf("coord conv header answer = %d: %s", code, raw)
	}
	var res swarm.AnswerQuestionAndWeaveResult
	if err := json.Unmarshal(raw, &res); err != nil {
		t.Fatalf("unmarshal answer result: %v", err)
	}
	if res.Question.AnsweredBy != "conv-coord-auth" {
		t.Fatalf("answered_by = %q, want verified conv-coord-auth", res.Question.AnsweredBy)
	}

	// Partial/standalone X-Nectere-Member* headers without X-Nectere-Conv-ID fail closed (401).
	for _, hdr := range []map[string]string{
		{"X-Nectere-Member": "w1"},
		{"X-Nectere-Swarm-ID": snap.SwarmID},
		{"X-Nectere-Member-Sig": "sig"},
	} {
		code, _ = doJSONReq(t, h, "POST", "/api/inbox/questions/q-auth/answer", map[string]any{
			"swarm_id": snap.SwarmID, "expected_revision": rev, "answer": "yes",
		}, hdr, adminTok)
		if code != http.StatusUnauthorized {
			t.Fatalf("member header %v on answer = %d, want 401", hdr, code)
		}
		code, _ = doJSONReq(t, h, "POST", "/api/swarms/"+snap.SwarmID+"/wait-for", map[string]any{
			"wait_for_swarm_ids": []string{"swm-up"},
		}, hdr, adminTok)
		if code != http.StatusUnauthorized {
			t.Fatalf("member header %v on wait-for = %d, want 401", hdr, code)
		}
	}
}

func TestQuestionInboxAPI_MatchAllDedupKeyAndPinningAuth(t *testing.T) {
	const adminTok = "inbox-admin-token-32-bytes-long!"
	const hmacKey = "inbox-hmac-key-32-bytes-minimum!"
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = adminTok
		c.HMACKey = hmacKey
	})
	sA := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Swarm A", GoalPurpose: "GA", CoordinatorConvID: "conv-a"})
	sB := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Swarm B", GoalPurpose: "GB", CoordinatorConvID: "conv-b"})
	recA := seedInboxHandoff(t, h.Swarms, sA.SwarmID, "q-only-a", "dk-shared", "Question A")
	recB := seedInboxHandoff(t, h.Swarms, sB.SwarmID, "q-only-b", "dk-shared", "Question B")
	revA := recA.UnresolvedQuestions[0].Revision
	revB := recB.UnresolvedQuestions[0].Revision

	sigA := activeconv.SignCaller(hmacKey, "conv-a", 0, "mcp_conv_header")
	hdrA := map[string]string{HeaderConvID: "conv-a", HeaderConvSig: sigA}

	// Verified conv-a cannot use match_all_by_dedup_key (with or without swarm_id) to fan out into swarm-b.
	for _, body := range []map[string]any{
		{"swarm_id": sA.SwarmID, "dedup_key": "dk-shared", "match_all_by_dedup_key": true, "expected_revision": revA, "answer": "hijack", "skip_weave": true},
		{"dedup_key": "dk-shared", "match_all_by_dedup_key": true, "expected_revision": revA, "answer": "hijack", "skip_weave": true},
	} {
		code, raw := doJSONReq(t, h, "POST", "/api/inbox/questions/q-only-a/answer", body, hdrA, adminTok)
		if code != http.StatusForbidden {
			t.Fatalf("verified match_all_by_dedup_key (%v) = %d, want 403: %s", body["swarm_id"], code, raw)
		}
	}
	if qA, err := h.Swarms.GetUnifiedQuestion(sA.SwarmID, "q-only-a"); err != nil || qA.Status != swarm.UnifiedQuestionStatusUnresolved {
		t.Fatalf("expected q-only-a to remain unresolved after 403, got q=%+v err=%v", qA, err)
	}
	if qB, err := h.Swarms.GetUnifiedQuestion(sB.SwarmID, "q-only-b"); err != nil || qB.Status != swarm.UnifiedQuestionStatusUnresolved {
		t.Fatalf("expected q-only-b to remain unresolved after 403, got q=%+v err=%v", qB, err)
	}

	// Verified conv-a cannot answer swarm-b's question even when omitting swarm_id.
	code, _ := doJSONReq(t, h, "POST", "/api/inbox/questions/q-only-b/answer", map[string]any{
		"expected_revision": revB, "answer": "hijack-b", "skip_weave": true,
	}, hdrA, adminTok)
	if code != http.StatusForbidden {
		t.Fatalf("conv-a unscoped answer on q-only-b = %d, want 403", code)
	}

	// Verified conv-a single-target answer with omitted swarm_id succeeds, pins swarm-a, and leaves swarm-b untouched.
	code, raw := doJSONReq(t, h, "POST", "/api/inbox/questions/q-only-a/answer", map[string]any{
		"dedup_key": "dk-shared", "expected_revision": revA, "request_id": "pin-req-1", "answer": "only-a", "skip_weave": true,
	}, hdrA, adminTok)
	if code != http.StatusOK {
		t.Fatalf("conv-a unscoped single-target answer = %d: %s", code, raw)
	}
	var ansA swarm.AnswerQuestionAndWeaveResult
	if err := json.Unmarshal(raw, &ansA); err != nil {
		t.Fatalf("unmarshal ansA: %v", err)
	}
	if ansA.Question.SwarmID != sA.SwarmID || ansA.Question.QuestionID != "q-only-a" || ansA.Question.AnsweredBy != "conv-a" {
		t.Fatalf("unexpected pinned answer result: %+v", ansA)
	}
	if qB, err := h.Swarms.GetUnifiedQuestion(sB.SwarmID, "q-only-b"); err != nil || qB.Status != swarm.UnifiedQuestionStatusUnresolved {
		t.Fatalf("expected q-only-b still unresolved after pinned q-only-a answer, got q=%+v err=%v", qB, err)
	}

	// Idempotent replay of the pinned unscoped request succeeds.
	code, raw = doJSONReq(t, h, "POST", "/api/inbox/questions/q-only-a/answer", map[string]any{
		"dedup_key": "dk-shared", "expected_revision": revA, "request_id": "pin-req-1", "answer": "only-a", "skip_weave": true,
	}, hdrA, adminTok)
	if code != http.StatusOK {
		t.Fatalf("pinned replay = %d: %s", code, raw)
	}

	// Unscoped sidecar-token operator can still perform match_all_by_dedup_key fanout.
	sC := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Swarm C", GoalPurpose: "GC", CoordinatorConvID: "conv-c"})
	sD := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Swarm D", GoalPurpose: "GD", CoordinatorConvID: "conv-d"})
	recC := seedInboxHandoff(t, h.Swarms, sC.SwarmID, "q-op-c", "dk-op", "Op C")
	_ = seedInboxHandoff(t, h.Swarms, sD.SwarmID, "q-op-d", "dk-op", "Op D")
	revC := recC.UnresolvedQuestions[0].Revision
	code, raw = doJSONReq(t, h, "POST", "/api/inbox/questions/q-op-c/answer", map[string]any{
		"swarm_id": sC.SwarmID, "dedup_key": "dk-op", "match_all_by_dedup_key": true, "expected_revision": revC, "answer": "fanout", "skip_weave": true,
	}, nil, adminTok)
	if code != http.StatusOK {
		t.Fatalf("operator match_all_by_dedup_key = %d: %s", code, raw)
	}
	for _, tc := range [][2]string{{sC.SwarmID, "q-op-c"}, {sD.SwarmID, "q-op-d"}} {
		q, err := h.Swarms.GetUnifiedQuestion(tc[0], tc[1])
		if err != nil || q.Status != swarm.UnifiedQuestionStatusAnswered || q.Answer != "fanout" || q.AnsweredBy != "operator" {
			t.Fatalf("expected operator fanout answered %s/%s, got q=%+v err=%v", tc[0], tc[1], q, err)
		}
	}
}

func TestQuestionInboxAPI_ListGetAnswerConflictsAndContinuity(t *testing.T) {
	h := newServerTestHarness(t, true)
	s1 := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "S1", GoalPurpose: "G1", CoordinatorConvID: "c1"})
	s2 := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "S2", GoalPurpose: "G2", CoordinatorConvID: "c2"})
	r1 := seedInboxHandoff(t, h.Swarms, s1.SwarmID, "q-shared", "dk-1", "Question one")
	_ = seedInboxHandoff(t, h.Swarms, s2.SwarmID, "q-shared", "dk-2", "Question two")
	rev1 := r1.UnresolvedQuestions[0].Revision

	// Invalid status -> 400.
	code, _ := doJSONReq(t, h, "GET", "/api/inbox/questions?status=bogus", nil, nil, h.Token)
	if code != http.StatusBadRequest {
		t.Fatalf("invalid status = %d, want 400", code)
	}

	// List all unresolved -> 2.
	code, raw := doJSONReq(t, h, "GET", "/api/inbox/questions", nil, nil, h.Token)
	if code != http.StatusOK {
		t.Fatalf("list = %d: %s", code, raw)
	}
	var listResp struct {
		Questions []swarm.UnifiedQuestion `json:"questions"`
		Count     int                     `json:"count"`
	}
	_ = json.Unmarshal(raw, &listResp)
	if listResp.Count != 2 || len(listResp.Questions) != 2 {
		t.Fatalf("list count = %d, want 2", listResp.Count)
	}

	// Ambiguous GET without swarm_id -> 409; scoped -> 200; missing -> 404.
	code, _ = doJSONReq(t, h, "GET", "/api/inbox/questions/q-shared", nil, nil, h.Token)
	if code != http.StatusConflict {
		t.Fatalf("ambiguous get = %d, want 409", code)
	}
	code, raw = doJSONReq(t, h, "GET", "/api/inbox/questions/q-shared?swarm_id="+s1.SwarmID, nil, nil, h.Token)
	if code != http.StatusOK {
		t.Fatalf("scoped get = %d: %s", code, raw)
	}
	code, _ = doJSONReq(t, h, "GET", "/api/inbox/questions/no-such-q", nil, nil, h.Token)
	if code != http.StatusNotFound {
		t.Fatalf("missing get = %d, want 404", code)
	}

	// Answer validation -> 400.
	for _, tc := range []struct {
		name string
		body any
	}{
		{"malformed", "{bad-json"},
		{"missing_rev", map[string]any{"swarm_id": s1.SwarmID, "answer": "yes"}},
		{"empty_answer", map[string]any{"swarm_id": s1.SwarmID, "expected_revision": rev1, "answer": "   "}},
		{"conflicting_rev_alias", map[string]any{"swarm_id": s1.SwarmID, "expected_revision": rev1, "revision": "other", "answer": "yes"}},
		{"dismiss_with_answers", map[string]any{"swarm_id": s1.SwarmID, "expected_revision": rev1, "status": "dismissed", "answers": []memoria.HandoffQuestionAnswer{{QuestionIndex: 0, WriteInResponse: "x"}}}},
	} {
		code, _ = doJSONReq(t, h, "POST", "/api/inbox/questions/q-shared/answer", tc.body, nil, h.Token)
		if code != http.StatusBadRequest {
			t.Fatalf("%s = %d, want 400", tc.name, code)
		}
	}

	// Stale revision -> 409 with current state/revision.
	code, raw = doJSONReq(t, h, "POST", "/api/inbox/questions/q-shared/answer", map[string]any{
		"swarm_id": s1.SwarmID, "expected_revision": "stale-rev", "answer": "yes", "skip_weave": true,
	}, nil, h.Token)
	if code != http.StatusConflict {
		t.Fatalf("stale rev = %d, want 409: %s", code, raw)
	}
	var conflictResp struct {
		Conflict        bool                   `json:"conflict"`
		AlreadyAnswered bool                   `json:"already_answered"`
		CurrentRevision string                 `json:"current_revision"`
		CurrentStatus   string                 `json:"current_status"`
		Current         *swarm.UnifiedQuestion `json:"current"`
	}
	_ = json.Unmarshal(raw, &conflictResp)
	if !conflictResp.Conflict || conflictResp.CurrentRevision != rev1 || conflictResp.Current == nil {
		t.Fatalf("unexpected conflict payload: %s", raw)
	}

	// Answer not found -> 404.
	code, _ = doJSONReq(t, h, "POST", "/api/inbox/questions/missing/answer", map[string]any{
		"swarm_id": s1.SwarmID, "expected_revision": "r1", "answer": "yes", "skip_weave": true,
	}, nil, h.Token)
	if code != http.StatusNotFound {
		t.Fatalf("missing answer = %d, want 404", code)
	}

	// Success + idempotent replay + already-answered 409.
	code, raw = doJSONReq(t, h, "POST", "/api/inbox/questions/q-shared/answer", map[string]any{
		"swarm_id": s1.SwarmID, "revision": rev1, "request_id": "req-1", "answer": "canary", "skip_weave": true,
	}, nil, h.Token)
	if code != http.StatusOK {
		t.Fatalf("answer = %d: %s", code, raw)
	}
	var ansRes swarm.AnswerQuestionAndWeaveResult
	_ = json.Unmarshal(raw, &ansRes)
	if ansRes.Question.Status != swarm.UnifiedQuestionStatusAnswered || ansRes.Question.Answer != "canary" {
		t.Fatalf("unexpected answer result: %+v", ansRes)
	}

	code, raw = doJSONReq(t, h, "POST", "/api/inbox/questions/q-shared/answer", map[string]any{
		"swarm_id": s1.SwarmID, "expected_revision": rev1, "request_id": "req-1", "answer": "canary", "skip_weave": true,
	}, nil, h.Token)
	if code != http.StatusOK {
		t.Fatalf("idempotent replay = %d: %s", code, raw)
	}
	var replayRes swarm.AnswerQuestionAndWeaveResult
	_ = json.Unmarshal(raw, &replayRes)
	if !replayRes.IdempotentReplay {
		t.Fatalf("expected idempotent_replay=true")
	}

	code, raw = doJSONReq(t, h, "POST", "/api/inbox/questions/q-shared/answer", map[string]any{
		"swarm_id": s1.SwarmID, "expected_revision": rev1, "request_id": "req-2", "answer": "bluegreen", "skip_weave": true,
	}, nil, h.Token)
	if code != http.StatusConflict {
		t.Fatalf("already answered = %d, want 409: %s", code, raw)
	}
	conflictResp = struct {
		Conflict        bool                   `json:"conflict"`
		AlreadyAnswered bool                   `json:"already_answered"`
		CurrentRevision string                 `json:"current_revision"`
		CurrentStatus   string                 `json:"current_status"`
		Current         *swarm.UnifiedQuestion `json:"current"`
	}{}
	_ = json.Unmarshal(raw, &conflictResp)
	if !conflictResp.AlreadyAnswered || conflictResp.CurrentStatus != swarm.UnifiedQuestionStatusAnswered {
		t.Fatalf("expected already_answered conflict payload, got %s", raw)
	}

	// Filter status=answered & include_answered.
	code, raw = doJSONReq(t, h, "GET", "/api/inbox/questions?status=answered", nil, nil, h.Token)
	if code != http.StatusOK {
		t.Fatalf("answered list = %d: %s", code, raw)
	}
	_ = json.Unmarshal(raw, &listResp)
	if listResp.Count != 1 || listResp.Questions[0].SwarmID != s1.SwarmID {
		t.Fatalf("expected 1 answered question for s1, got %+v", listResp)
	}

	// Continuity handoffs endpoint.
	code, raw = doJSONReq(t, h, "GET", "/api/continuity/handoffs?swarm_id="+s2.SwarmID, nil, nil, h.Token)
	if code != http.StatusOK {
		t.Fatalf("continuity = %d: %s", code, raw)
	}
	var cont struct {
		Handoffs           []*memoria.SwarmHandoffRecord `json:"handoffs"`
		WaitingSwarms      []*swarm.WaitForSwarmState    `json:"waiting_swarms"`
		ImmediateFollowUps []memoria.SwarmFollowUpView   `json:"immediate_follow_ups"`
		WeavingFollowUps   []memoria.SwarmFollowUpView   `json:"weaving_follow_ups"`
	}
	_ = json.Unmarshal(raw, &cont)
	if len(cont.Handoffs) != 1 || cont.Handoffs[0].SwarmID != s2.SwarmID {
		t.Fatalf("expected 1 handoff for s2, got %d", len(cont.Handoffs))
	}
	if len(cont.ImmediateFollowUps) == 0 || len(cont.WeavingFollowUps) == 0 {
		t.Fatalf("expected follow-ups populated, got imm=%d weave=%d", len(cont.ImmediateFollowUps), len(cont.WeavingFollowUps))
	}
}

func TestQuestionInboxAPI_WaitForAndMeshSaturation(t *testing.T) {
	h := newServerTestHarness(t, true)
	sA := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "A", GoalPurpose: "GA", CoordinatorConvID: "ca"})
	sB := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "B", GoalPurpose: "GB", CoordinatorConvID: "cb"})

	// Empty / blank / self -> 400; missing swarm -> 404.
	for _, body := range []any{
		map[string]any{"wait_for_swarm_ids": []string{}},
		map[string]any{"wait_for_swarm_ids": []string{"  "}},
		map[string]any{"wait_for_swarm_ids": []string{"bad id"}},
		map[string]any{"wait_for_swarm_ids": []string{sA.SwarmID}},
	} {
		code, _ := doJSONReq(t, h, "POST", "/api/swarms/"+sA.SwarmID+"/wait-for", body, nil, h.Token)
		if code != http.StatusBadRequest {
			t.Fatalf("invalid wait-for %v = %d, want 400", body, code)
		}
	}
	code, _ := doJSONReq(t, h, "POST", "/api/swarms/no-such-swarm/wait-for", map[string]any{"wait_for_swarm_ids": []string{sA.SwarmID}}, nil, h.Token)
	if code != http.StatusNotFound {
		t.Fatalf("missing swarm wait-for = %d, want 404", code)
	}

	// Register A waits on B; spoofed body caller_conv_id is ignored.
	code, raw := doJSONReq(t, h, "POST", "/api/swarms/"+sA.SwarmID+"/wait-for", map[string]any{
		"wait_for_swarm_ids": []string{sB.SwarmID},
		"caller_conv_id":     "spoofed-conv",
	}, nil, h.Token)
	if code != http.StatusOK {
		t.Fatalf("wait-for = %d: %s", code, raw)
	}
	var ws swarm.WaitForSwarmState
	_ = json.Unmarshal(raw, &ws)
	if ws.CallerConvID != "ca" {
		t.Fatalf("caller_conv_id = %q, want ca", ws.CallerConvID)
	}

	// Cycle B waits on A -> 409.
	code, _ = doJSONReq(t, h, "POST", "/api/swarms/"+sB.SwarmID+"/wait-for", map[string]any{
		"wait_for_swarm_ids": []string{sA.SwarmID},
	}, nil, h.Token)
	if code != http.StatusConflict {
		t.Fatalf("cycle wait-for = %d, want 409", code)
	}

	// Mesh saturation strictly read-only preview + bounded fanout + accurate conflicts.
	h.Swarms.SetMeshDefaultRepo("nectere")
	sharedEnv := meshbalance.NormalizeEnvelope(meshbalance.DisjointPathEnvelope{
		SwarmID: sA.SwarmID, Repo: "nectere", OwnedPaths: []string{"pkg/shared/x.go"},
	})
	tok, _, rErr := h.Swarms.ReserveMeshEnvelope(context.Background(), sA.SwarmID, "pending-a", "", sharedEnv)
	if rErr != nil || tok == 0 {
		t.Fatalf("ReserveMeshEnvelope: tok=%d err=%v", tok, rErr)
	}
	t.Cleanup(func() { h.Swarms.ReleaseMeshEnvelope(sA.SwarmID, "pending-a", tok) })
	if _, err := h.Swarms.CreateTasksBatch(sB.SwarmID, "cb", []swarm.CreateTaskRequest{
		{Name: "conflict-x", Purpose: "overlaps pending-a", OwnedPaths: []string{"pkg/shared/x.go"}},
		{Name: "free-1", Purpose: "disjoint 1", OwnedPaths: []string{"pkg/b/1.go"}},
		{Name: "free-2", Purpose: "disjoint 2", OwnedPaths: []string{"pkg/b/2.go"}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch B: %v", err)
	}
	code, _ = doJSONReq(t, h, "GET", "/api/mesh/saturation?swarm_id="+sB.SwarmID+"&max_turn1_fanout=0", nil, nil, h.Token)
	if code != http.StatusBadRequest {
		t.Fatalf("invalid fanout = %d, want 400", code)
	}
	beforeSnap, _ := h.Swarms.GetSwarm(sB.SwarmID)
	code, raw = doJSONReq(t, h, "GET", "/api/mesh/saturation?swarm_id="+sB.SwarmID+"&max_turn1_fanout=1", nil, nil, h.Token)
	if code != http.StatusOK {
		t.Fatalf("mesh saturation fanout=1 = %d: %s", code, raw)
	}
	var mesh struct {
		ReadOnly       bool                       `json:"read_only"`
		TotalNodes     int                        `json:"total_nodes"`
		MaxTurn1Fanout int                        `json:"max_turn1_fanout"`
		Turn1Plan      *swarm.MultiSwarmTurn1Plan `json:"turn1_plan"`
	}
	_ = json.Unmarshal(raw, &mesh)
	if !mesh.ReadOnly || mesh.MaxTurn1Fanout != 1 || mesh.Turn1Plan == nil || mesh.Turn1Plan.AssignedCount != 1 {
		t.Fatalf("unexpected fanout=1 mesh response: %s", raw)
	}
	if len(mesh.Turn1Plan.SkippedConflict) != 1 || mesh.Turn1Plan.SkippedConflict[0] != "conflict-x" {
		t.Fatalf("expected conflict-x skipped, got %v", mesh.Turn1Plan.SkippedConflict)
	}
	code, raw = doJSONReq(t, h, "GET", "/api/mesh/saturation?swarm_id="+sB.SwarmID+"&max_turn1_fanout=999", nil, nil, h.Token)
	if code != http.StatusOK {
		t.Fatalf("mesh saturation = %d: %s", code, raw)
	}
	mesh.Turn1Plan = nil
	_ = json.Unmarshal(raw, &mesh)
	if !mesh.ReadOnly || mesh.TotalNodes < 1 || mesh.MaxTurn1Fanout != maxMeshTurn1Fanout || mesh.Turn1Plan == nil || mesh.Turn1Plan.AssignedCount != 2 {
		t.Fatalf("unexpected clamped mesh response: %s", raw)
	}
	if chk, _ := h.Swarms.CheckCrossSwarmPathConflict(context.Background(), sB.SwarmID, meshbalance.DisjointPathEnvelope{
		SwarmID: sB.SwarmID, Repo: "nectere", OwnedPaths: []string{"pkg/shared/x.go"},
	}, ""); !chk.Conflict {
		t.Fatalf("mesh saturation preview dropped pending reservation")
	}
	if apiSrc, err := os.ReadFile("question_inbox_api.go"); err != nil || strings.Contains(string(apiSrc), "PlanMultiSwarmTurn1") {
		t.Fatalf("question_inbox_api.go must call PreviewMultiSwarmTurn1, not PlanMultiSwarmTurn1 (err=%v)", err)
	}
	afterSnap, _ := h.Swarms.GetSwarm(sB.SwarmID)
	if len(beforeSnap.Members) != len(afterSnap.Members) || len(beforeSnap.Tasks) != len(afterSnap.Tasks) || beforeSnap.BoardSeq != afterSnap.BoardSeq {
		t.Fatalf("mesh saturation mutated swarm state")
	}
}

func TestQuestionInboxAssets_CSSHeaderAndSafeDOM(t *testing.T) {
	cssBytes, err := os.ReadFile(filepath.Join("assets", "question_inbox.css"))
	if err != nil {
		t.Fatalf("read question_inbox.css: %v", err)
	}
	cssText := string(cssBytes)
	const wantHeader = "/* Code generated by faricss. Sources: question_inbox.fari. DO NOT EDIT. */"
	if !strings.HasPrefix(cssText, wantHeader) {
		t.Fatalf("question_inbox.css missing exact faricss header")
	}
	if strings.Contains(cssText, "--vscode-") {
		t.Fatalf("question_inbox.css must not reference --vscode-* tokens")
	}
	pxRe := regexp.MustCompile(`font-size\s*:\s*([0-9]+(?:\.[0-9]+)?)px`)
	for _, m := range pxRe.FindAllStringSubmatch(cssText, -1) {
		if v, err := strconv.ParseFloat(m[1], 64); err == nil && v < 12 {
			t.Fatalf("question_inbox.css has sub-12px font-size: %s", m[0])
		}
	}

	h := newServerTestHarness(t, false)
	rec := h.doRec("GET", "/question_inbox.css", nil, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /question_inbox.css = %d, want 200", rec.Code)
	}
	htmlBytes, err := os.ReadFile(filepath.Join("assets", "index.html"))
	if err != nil {
		t.Fatalf("read index.html: %v", err)
	}
	htmlText := string(htmlBytes)
	for _, want := range []string{`href="/question_inbox.css"`, `id="btn-inbox-toggle"`, `id="inbox-open-badge"`, `id="all-swarms-inbox"`} {
		if !strings.Contains(htmlText, want) {
			t.Fatalf("index.html missing %s", want)
		}
	}

	jsBytes, err := os.ReadFile(filepath.Join("assets", "js", "05_question_inbox.js"))
	if err != nil {
		t.Fatalf("read 05_question_inbox.js: %v", err)
	}
	jsText := string(jsBytes)
	for _, forbidden := range []string{"inner" + "HTML", "outer" + "HTML", "insertAdjacent" + "HTML", "document." + "write", "ev" + "al("} {
		if strings.Contains(jsText, forbidden) {
			t.Fatalf("05_question_inbox.js must not contain %s", forbidden)
		}
	}
	if !strings.Contains(jsText, "encodeURIComponent") {
		t.Fatalf("05_question_inbox.js should URI-encode dynamic path/query segments")
	}
}

func TestQuestionInboxUI_JSRuntime(t *testing.T) {
	prelude := `
function makeNode(tag) {
  const attrs = {};
  const ls = {};
  const classes = new Set();
  const node = {
    tagName: String(tag || 'div').toUpperCase(),
    className: '',
    textContent: '',
    value: '',
    type: '',
    checked: false,
    disabled: false,
    selected: false,
    childNodes: [],
    get firstChild() { return this.childNodes[0] || null; },
    classList: {
      add(c) { classes.add(c); },
      remove(c) { classes.delete(c); },
      toggle(c, force) { if (force === undefined) { if (classes.has(c)) classes.delete(c); else classes.add(c); } else if (force) classes.add(c); else classes.delete(c); },
      contains(c) { return classes.has(c); },
    },
    setAttribute(k, v) { attrs[k] = String(v); },
    getAttribute(k) { return attrs[k]; },
    appendChild(ch) { this.childNodes.push(ch); return ch; },
    removeChild(ch) { this.childNodes = this.childNodes.filter((x) => x !== ch); },
    replaceChildren(...items) { this.childNodes = items.slice(); },
    contains(target) { return target === this || this.childNodes.some((c) => c && typeof c.contains === 'function' && c.contains(target)); },
    addEventListener(ev, fn) { (ls[ev] = ls[ev] || []).push(fn); },
    removeEventListener(ev, fn) { if (ls[ev]) ls[ev] = ls[ev].filter((f) => f !== fn); },
    dispatchEvent(ev) { for (const fn of (ls[ev.type] || []).slice()) fn(ev); },
    _ls: ls,
    _classes: classes,
  };
  return node;
}
const __nodes = {
  'btn-inbox-toggle': makeNode('button'),
  'inbox-open-badge': makeNode('span'),
  'all-swarms-inbox': makeNode('section'),
};
__nodes['inbox-open-badge'].classList.add('hidden');
__nodes['all-swarms-inbox'].classList.add('hidden');
const __docLs = {};
const __winLs = {};
let __activeListeners = 0;
globalThis.document = {
  hidden: false,
  readyState: 'complete',
  activeElement: null,
  getElementById(id) { return __nodes[id] || null; },
  createElement(tag) { return makeNode(tag); },
  addEventListener(ev, fn) { __activeListeners += 1; (__docLs[ev] = __docLs[ev] || []).push(fn); },
  removeEventListener(ev, fn) { if (__docLs[ev]) { const b = __docLs[ev].length; __docLs[ev] = __docLs[ev].filter((f) => f !== fn); __activeListeners -= (b - __docLs[ev].length); } },
  dispatchEvent(ev) { for (const fn of (__docLs[ev.type] || []).slice()) fn(ev); },
};
globalThis.window.addEventListener = (ev, fn) => { __activeListeners += 1; (__winLs[ev] = __winLs[ev] || []).push(fn); };
globalThis.window.removeEventListener = (ev, fn) => { if (__winLs[ev]) { const b = __winLs[ev].length; __winLs[ev] = __winLs[ev].filter((f) => f !== fn); __activeListeners -= (b - __winLs[ev].length); } };
globalThis.window.dispatchEvent = (ev) => { for (const fn of (__winLs[ev.type] || []).slice()) fn(ev); };
let __ivSeq = 1;
const __intervals = [];
globalThis.setInterval = (fn, ms) => { const e = { id: __ivSeq++, fn, ms, cleared: false }; __intervals.push(e); return e.id; };
globalThis.clearInterval = (id) => { const e = __intervals.find((x) => x.id === id); if (e) e.cleared = true; };
let __occluded = false;
const __calls = [];
let __rev = 'rev-1';
let __fail409 = true;
globalThis.__nectere = {
  api: {
    isHostOccluded: () => __occluded,
    async fetch(path) {
      __calls.push({ m: 'GET', path });
      if (path.startsWith('/api/inbox/questions')) {
        return { questions: [{ question_id: 'q/1', swarm_id: 'swm-1', status: 'unresolved', revision: __rev, summary: 'Ship release?' }], count: 1 };
      }
      if (path.startsWith('/api/continuity/handoffs')) {
        return { handoffs: [{ swarm_id: 'swm-1', title: 'Demo', final_status: 'completed', revision: 1 }], waiting_swarms: [], immediate_follow_ups: [], weaving_follow_ups: [] };
      }
      if (path.startsWith('/api/mesh/saturation')) {
        return { read_only: true, total_nodes: 1, healthy_nodes: 1, total_active_workers: 1, total_max_workers: 4, total_free_slots: 3, saturated: false, waiting_swarms: [] };
      }
      throw Object.assign(new Error('not found'), { status: 404 });
    },
    async postJson(path, body) {
      __calls.push({ m: 'POST', path, body });
      if (__fail409) {
        __fail409 = false;
        __rev = 'rev-2';
        throw Object.assign(new Error('conflict'), { status: 409 });
      }
      return { question: { question_id: 'q/1', swarm_id: 'swm-1', status: 'answered', revision: 'rev-3' } };
    },
  },
};
`
	body := `
runPromise((async () => {
await Promise.resolve();
await Promise.resolve();
const qi = globalThis.__nectere.questionInbox;
assert(qi && typeof qi.open === 'function', 'questionInbox exported');
qi.open();
for (let i = 0; i < 6; i += 1) await Promise.resolve();
assert(qi.getState().open === true && qi.getState().questionCount === 1, 'opened and loaded 1 question');
assert(__intervals.filter((x) => !x.cleared).length === 1, 'single active poll interval when open');
// Host occlusion stops polling immediately.
__occluded = true;
window.dispatchEvent({ type: 'nectere:host-visibility', detail: { occluded: true } });
assert(__intervals.filter((x) => !x.cleared).length === 0, 'poll interval cleared on occlusion');
// Find form & submit answer: first attempt gets 409 and refreshes to rev-2, second succeeds.
function walk(n, pred, out = []) {
  if (!n) return out;
  if (pred(n)) out.push(n);
  for (const c of (n.childNodes || [])) walk(c, pred, out);
  return out;
}
let ta = walk(__nodes['all-swarms-inbox'], (n) => n.tagName === 'TEXTAREA')[0];
let form = walk(__nodes['all-swarms-inbox'], (n) => n.tagName === 'FORM')[0];
ta.value = 'go ahead';
ta.dispatchEvent({ type: 'input' });
form.dispatchEvent({ type: 'submit', preventDefault() {} });
for (let i = 0; i < 10; i += 1) await Promise.resolve();
const posts = __calls.filter((c) => c.m === 'POST');
assert(posts.length === 1 && posts[0].path === '/api/inbox/questions/q%2F1/answer', 'POST path URI-encoded');
assert(posts[0].body.expected_revision === 'rev-1', 'first POST used rev-1');
// After 409 refresh, textarea keeps draft and submits against rev-2.
ta = walk(__nodes['all-swarms-inbox'], (n) => n.tagName === 'TEXTAREA')[0];
form = walk(__nodes['all-swarms-inbox'], (n) => n.tagName === 'FORM')[0];
assert(ta.value === 'go ahead', 'draft preserved after 409 refresh');
form.dispatchEvent({ type: 'submit', preventDefault() {} });
for (let i = 0; i < 10; i += 1) await Promise.resolve();
const posts2 = __calls.filter((c) => c.m === 'POST');
assert(posts2.length === 2 && posts2[1].body.expected_revision === 'rev-2', 'second POST used refreshed rev-2');
assert(posts2[1].body.request_id !== posts2[0].body.request_id, '409 generated fresh request_id');
// Switch to continuity tab & destroy cleanly.
qi.setTab('continuity');
assert(qi.getState().tab === 'continuity' && qi.getState().handoffCount === 1, 'continuity tab rendered');
qi.destroy();
assert(__activeListeners === 0, 'all document/window listeners removed on destroy, left=' + __activeListeners);
})());
`
	runJSHarness(t, "question_inbox_ui", []string{"assets/js/05_question_inbox.js"}, false, prelude, body)
}
