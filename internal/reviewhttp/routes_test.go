package reviewhttp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/internal/reviewhttp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

type countingReviewPort struct {
	inner evnectere.ReviewPort

	calls            atomic.Int64
	repairCalls      atomic.Int64
	canceledObserved atomic.Int64
	failCanceled     bool

	mu     sync.Mutex
	closed bool
}

func (c *countingReviewPort) checkState(ctx context.Context) error {
	if c.failCanceled && ctx.Err() != nil {
		c.canceledObserved.Add(1)
		return contract.WrapError(contract.ErrKindTransient, contract.ReasonDeadlineExceeded, "request canceled", ctx.Err())
	}
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return contract.NewError(contract.ErrKindTransient, contract.ReasonDispatchUnknown, "review port closed")
	}
	return nil
}

func (c *countingReviewPort) Close() {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
}

func (c *countingReviewPort) ReviewCapabilities(ctx context.Context) (evnectere.ReviewPortCapabilities, error) {
	c.calls.Add(1)
	if err := c.checkState(ctx); err != nil {
		return evnectere.ReviewPortCapabilities{}, err
	}
	return c.inner.ReviewCapabilities(ctx)
}

func (c *countingReviewPort) ObserveReviews(ctx context.Context, scope evnectere.ReviewScope, after evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	c.calls.Add(1)
	if err := c.checkState(ctx); err != nil {
		return evnectere.ObserveReviewsResponse{}, err
	}
	return c.inner.ObserveReviews(ctx, scope, after)
}

func (c *countingReviewPort) SnapshotReviews(ctx context.Context, scope evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	c.calls.Add(1)
	if err := c.checkState(ctx); err != nil {
		return evnectere.ReviewSnapshot{}, err
	}
	return c.inner.SnapshotReviews(ctx, scope)
}

func (c *countingReviewPort) RepairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	c.calls.Add(1)
	if err := c.checkState(ctx); err != nil {
		return evnectere.RepairPendingSlotResult{}, err
	}
	c.repairCalls.Add(1)
	return c.inner.RepairPendingSlot(ctx, req)
}

func (c *countingReviewPort) LookupRepair(ctx context.Context, scope evnectere.ReviewScope, effectKey, expectedDigest string) (evnectere.RepairLookupResult, error) {
	c.calls.Add(1)
	if err := c.checkState(ctx); err != nil {
		return evnectere.RepairLookupResult{}, err
	}
	return c.inner.LookupRepair(ctx, scope, effectKey, expectedDigest)
}

type reviewFixture struct {
	dataDir     string
	mgr         *swarm.Manager
	swarmID     string
	lostWitness string
	replWitness string
	lostSlot    evnectere.ReviewSlotProjection
}

func newReviewFixture(t *testing.T, taskName string) *reviewFixture {
	t.Helper()
	ctx := t.Context()
	dataDir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)

	const coord = "conv-coord-r01"
	sw, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "R01 ReviewHTTP Fixture",
		GoalPurpose:       "Verify extracted review-port routes against real manager",
		CoordinatorConvID: coord,
		AutoSettle:        true,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	w1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sw.SwarmID, CallerConvID: coord, Name: "w1", Role: swarm.RoleWorker, Model: "pro", Brief: "worker",
	})
	if err != nil {
		t.Fatalf("spawn w1: %v", err)
	}
	vA, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sw.SwarmID, CallerConvID: coord, Name: "ver-a", Role: swarm.RoleVerifier, Model: "opus-high", Brief: "primary", StartParked: true,
	})
	if err != nil {
		t.Fatalf("spawn ver-a: %v", err)
	}
	vB, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sw.SwarmID, CallerConvID: coord, Name: "ver-b", Role: swarm.RoleVerifier, Model: "pro", Brief: "lost", StartParked: true,
	})
	if err != nil {
		t.Fatalf("spawn ver-b: %v", err)
	}
	vC, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sw.SwarmID, CallerConvID: coord, Name: "ver-c", Role: swarm.RoleVerifier, Model: "pro", Brief: "replacement", StartParked: true,
	})
	if err != nil {
		t.Fatalf("spawn ver-c: %v", err)
	}
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: sw.SwarmID, CallerConvID: coord, Name: taskName, Purpose: "R01 test task", Witnesses: []string{vA.Name, vB.Name},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: sw.SwarmID, CallerConvID: coord, TaskName: taskName, Assignee: w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: sw.SwarmID, CallerConvID: w1.ConversationID, TaskName: taskName, Content: "deliverable-r01",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	if err := mgr.MarkReviewerConfirmedLoss(sw.SwarmID, taskName, vB.Name, "process_crashed", nex.TransitionReasonConfirmedTerminalLoss); err != nil {
		t.Fatalf("MarkReviewerConfirmedLoss: %v", err)
	}
	snap, err := mgr.ReviewPort().SnapshotReviews(ctx, evnectere.ReviewScope{SwarmID: sw.SwarmID})
	if err != nil {
		t.Fatalf("SnapshotReviews: %v", err)
	}
	var lost evnectere.ReviewSlotProjection
	found := false
	for _, sl := range snap.Slots {
		if sl.Subject.TaskName == taskName && sl.CurrentAssignment != nil && sl.CurrentAssignment.Reviewer.MemberName == vB.Name {
			lost = sl
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("lost slot for %s not found", vB.Name)
	}
	return &reviewFixture{
		dataDir:     dataDir,
		mgr:         mgr,
		swarmID:     sw.SwarmID,
		lostWitness: vB.Name,
		replWitness: vC.Name,
		lostSlot:    lost,
	}
}

func (f *reviewFixture) newRepairRequest(t *testing.T, effectKey string) evnectere.RepairPendingSlotRequest {
	t.Helper()
	req, err := evnectere.NewRepairPendingSlotRequest(
		effectKey,
		f.lostSlot.Subject,
		f.lostSlot.Slot,
		f.lostSlot.Epoch,
		f.lostSlot.CurrentAssignment.AssignmentID,
		"process_crashed",
	)
	if err != nil {
		t.Fatalf("NewRepairPendingSlotRequest: %v", err)
	}
	req.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
	return req
}

func (f *reviewFixture) assertSlotUnchanged(t *testing.T, label string) {
	t.Helper()
	snap, err := f.mgr.ReviewPort().SnapshotReviews(t.Context(), evnectere.ReviewScope{SwarmID: f.swarmID})
	if err != nil {
		t.Fatalf("%s: SnapshotReviews: %v", label, err)
	}
	for _, sl := range snap.Slots {
		if sl.Slot == f.lostSlot.Slot {
			if sl.Epoch != 1 || sl.CurrentAssignment == nil || sl.CurrentAssignment.Reviewer.MemberName != f.lostWitness {
				t.Fatalf("%s: refused request mutated slot: %+v", label, sl)
			}
			return
		}
	}
	t.Fatalf("%s: lost slot %+v disappeared", label, f.lostSlot.Slot)
}

func assertErrorEnvelope(t *testing.T, label string, rec *httptest.ResponseRecorder, wantStatus int, wantKind contract.ErrorKind, wantReason contract.ReasonCode, wantNoStore bool, secrets ...string) {
	t.Helper()
	if rec.Code != wantStatus {
		t.Fatalf("%s: status=%d, want %d (body=%q)", label, rec.Code, wantStatus, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("%s: Content-Type=%q, want application/json", label, got)
	}
	if wantNoStore {
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("%s: Cache-Control=%q, want no-store", label, got)
		}
	}
	raw := rec.Body.String()
	for _, sec := range secrets {
		if sec != "" && strings.Contains(raw, sec) {
			t.Fatalf("%s: response leaked secret token", label)
		}
	}
	var env struct {
		Error  string              `json:"error"`
		Kind   contract.ErrorKind  `json:"kind"`
		Reason contract.ReasonCode `json:"reason"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("%s: decode JSON error: %v (raw=%q)", label, err, raw)
	}
	if env.Kind != wantKind || env.Reason != wantReason {
		t.Fatalf("%s: got (kind=%q, reason=%q), want (kind=%q, reason=%q)", label, env.Kind, env.Reason, wantKind, wantReason)
	}
}

func TestR01_RegisterRoutesIsolationAndValidation(t *testing.T) {
	// Nil mux is a safe no-op.
	reviewhttp.Register(nil, reviewhttp.Config{})

	fx := newReviewFixture(t, "task-r01-unit")
	spy := &countingReviewPort{inner: fx.mgr.ReviewPort(), failCanceled: true}

	const primaryTok = "tok-r01-primary-secret"
	const prevTok = "tok-r01-previous-secret"
	const principal = "ada-adapter"
	const otherPrincipal = "other-swarm-adapter"

	var prevExpired atomic.Bool
	var validateCalls atomic.Int64
	allowMap := map[string][]string{
		principal:      {fx.swarmID},
		otherPrincipal: {"swm-other"},
	}

	mux := http.NewServeMux()
	reviewhttp.Register(mux, reviewhttp.Config{
		Port:              spy,
		BearerToken:       primaryTok,
		AllowedPrincipals: allowMap,
		ValidateToken: func(tok string) bool {
			validateCalls.Add(1)
			if tok == primaryTok {
				return true
			}
			return !prevExpired.Load() && tok == prevTok
		},
	})

	// Duplicate registration on the same mux must panic (exactly the five routes registered once).
	func() {
		defer func() {
			if recover() == nil {
				t.Fatalf("expected duplicate Register on same mux to panic")
			}
		}()
		reviewhttp.Register(mux, reviewhttp.Config{Port: spy, BearerToken: primaryTok})
	}()

	// Exact five patterns match; wrong methods return 405; unrelated routes return 404.
	for _, tc := range []struct {
		method      string
		path        string
		wantPattern string
	}{
		{http.MethodGet, "/api/review-port/capabilities", "GET /api/review-port/capabilities"},
		{http.MethodGet, "/api/review-port/reviews", "GET /api/review-port/reviews"},
		{http.MethodGet, "/api/review-port/reviews/snapshot", "GET /api/review-port/reviews/snapshot"},
		{http.MethodPost, "/api/review-port/repairs", "POST /api/review-port/repairs"},
		{http.MethodGet, "/api/review-port/repairs/eff-1", "GET /api/review-port/repairs/{effect_key}"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		_, pat := mux.Handler(req)
		if pat != tc.wantPattern {
			t.Fatalf("%s %s matched pattern %q, want %q", tc.method, tc.path, pat, tc.wantPattern)
		}
	}

	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/api/review-port/capabilities"},
		{http.MethodDelete, "/api/review-port/reviews"},
		{http.MethodPost, "/api/review-port/reviews/snapshot"},
		{http.MethodGet, "/api/review-port/repairs"},
		{http.MethodPost, "/api/review-port/repairs/eff-1"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Header.Set("Authorization", "Bearer "+primaryTok)
		req.Header.Set(evnectere.HeaderReviewPrincipal, principal)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("wrong method %s %s = %d, want 405", tc.method, tc.path, rec.Code)
		}
	}

	for _, path := range []string{
		"/",
		"/voice",
		"/api/voice-demo/config",
		"/api/swarms",
		"/api/watch/swarms",
		"/api/review-port",
		"/api/review-port/unknown",
		"/api/review-port/repairs/a/b",
	} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer "+primaryTok)
		req.Header.Set(evnectere.HeaderReviewPrincipal, principal)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("unrelated route %s = %d, want 404", path, rec.Code)
		}
	}

	// Missing/malformed Authorization fails with 401 without calling ValidateToken or Port.
	for _, hdr := range []string{"", "   ", "Basic dXNlcjpwYXNz", "Bearer", "Bearer   ", "Token " + primaryTok} {
		req := httptest.NewRequest(http.MethodGet, "/api/review-port/capabilities", nil)
		if hdr != "" {
			req.Header.Set("Authorization", hdr)
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		assertErrorEnvelope(t, "malformed auth "+hdr, rec, http.StatusUnauthorized, contract.ErrKindDenied, contract.ReasonUnauthorized, true, primaryTok, prevTok)
	}
	if validateCalls.Load() != 0 {
		t.Fatalf("ValidateToken called %d times for malformed headers, want 0", validateCalls.Load())
	}

	// Wrong token invokes ValidateToken and rejects without leaking token.
	{
		req := httptest.NewRequest(http.MethodGet, "/api/review-port/capabilities", nil)
		req.Header.Set("Authorization", "Bearer wrong-tok")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		assertErrorEnvelope(t, "wrong token", rec, http.StatusUnauthorized, contract.ErrKindDenied, contract.ReasonUnauthorized, true, primaryTok, prevTok, "wrong-tok")
		if validateCalls.Load() != 1 {
			t.Fatalf("ValidateToken calls=%d, want 1", validateCalls.Load())
		}
	}

	// Missing, unknown, out-of-scope, and swarm-header-mismatch principals fail closed.
	for _, tc := range []struct {
		name       string
		path       string
		principal  string
		swarmHdr   string
		wantStatus int
		wantReason contract.ReasonCode
	}{
		{"missing_principal", "/api/review-port/capabilities", "", "", http.StatusUnauthorized, contract.ReasonUnauthorized},
		{"unknown_principal", "/api/review-port/capabilities", "unlisted", "", http.StatusForbidden, contract.ReasonUnauthorized},
		{"scope_mismatch", "/api/review-port/reviews?swarm_id=swm-wrong", principal, "", http.StatusForbidden, contract.ReasonAudienceMismatch},
		{"swarm_header_mismatch", "/api/review-port/reviews/snapshot?swarm_id=" + fx.swarmID, principal, "swm-wrong", http.StatusForbidden, contract.ReasonAudienceMismatch},
	} {
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		req.Header.Set("Authorization", "Bearer "+primaryTok)
		if tc.principal != "" {
			req.Header.Set(evnectere.HeaderReviewPrincipal, tc.principal)
		}
		if tc.swarmHdr != "" {
			req.Header.Set(evnectere.HeaderReviewSwarmID, tc.swarmHdr)
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		assertErrorEnvelope(t, tc.name, rec, tc.wantStatus, contract.ErrKindDenied, tc.wantReason, false, primaryTok, prevTok)
	}
	if spy.calls.Load() != 0 {
		t.Fatalf("port called %d times during rejected requests, want 0", spy.calls.Load())
	}

	// Previous-token normalization succeeds (case-insensitive scheme + spaces) without mutating caller's request.
	{
		origAuth := "  bearer   " + prevTok + "  "
		req := httptest.NewRequest(http.MethodGet, "/api/review-port/capabilities", nil)
		req.Header.Set("Authorization", origAuth)
		req.Header.Set(evnectere.HeaderReviewPrincipal, principal)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("prev token capabilities status=%d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		if got := req.Header.Get("Authorization"); got != origAuth {
			t.Fatalf("caller request Authorization mutated: got %q, want %q", got, origAuth)
		}
	}

	// Expired previous token fails with 401.
	prevExpired.Store(true)
	{
		req := httptest.NewRequest(http.MethodGet, "/api/review-port/capabilities", nil)
		req.Header.Set("Authorization", "Bearer "+prevTok)
		req.Header.Set(evnectere.HeaderReviewPrincipal, principal)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		assertErrorEnvelope(t, "expired prev token", rec, http.StatusUnauthorized, contract.ErrKindDenied, contract.ReasonUnauthorized, true, primaryTok, prevTok)
	}
	prevExpired.Store(false)

	// Canceled request context propagates on both primary and cloned previous-token paths with zero repair side effects.
	repReq := fx.newRepairRequest(t, "eff-r01-unit-1")
	repBody, err := json.Marshal(repReq)
	if err != nil {
		t.Fatal(err)
	}
	for _, tok := range []string{primaryTok, prevTok} {
		cctx, cancel := context.WithCancel(t.Context())
		cancel()
		req := httptest.NewRequest(http.MethodPost, "/api/review-port/repairs", bytes.NewReader(repBody)).WithContext(cctx)
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set(evnectere.HeaderReviewPrincipal, principal)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		assertErrorEnvelope(t, "canceled context", rec, http.StatusServiceUnavailable, contract.ErrKindTransient, contract.ReasonDeadlineExceeded, false, primaryTok, prevTok)
	}
	if spy.canceledObserved.Load() != 2 || spy.repairCalls.Load() != 0 {
		t.Fatalf("canceledObserved=%d repairCalls=%d, want 2/0", spy.canceledObserved.Load(), spy.repairCalls.Load())
	}
	fx.assertSlotUnchanged(t, "after_canceled")

	// Refused POST (unknown principal + scope mismatch) performs zero repair calls.
	for _, p := range []string{"unlisted", otherPrincipal} {
		req := httptest.NewRequest(http.MethodPost, "/api/review-port/repairs", bytes.NewReader(repBody))
		req.Header.Set("Authorization", "Bearer "+primaryTok)
		req.Header.Set(evnectere.HeaderReviewPrincipal, p)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("refused POST principal=%s status=%d, want 403", p, rec.Code)
		}
	}
	if spy.repairCalls.Load() != 0 {
		t.Fatalf("repairCalls=%d after refused POSTs, want 0", spy.repairCalls.Load())
	}
	fx.assertSlotUnchanged(t, "after_refused_post")

	// Concurrent same-key replay on the unguarded mux (no outer watchEffects fence):
	// exactly one epoch advance (1 -> 2) occurs; winning/post-commit callers get 200
	// RepairApplied and concurrent in-flight losers get typed 503 ("task operation busy")
	// from swarm.Manager's per-task op lock (daemon's outer fence coalesces these to 200,
	// verified in TestR01_BaselineOracleAndDaemonParity).
	const workers = 4
	var wg sync.WaitGroup
	recs := make([]*httptest.ResponseRecorder, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			tok := primaryTok
			if idx%2 == 1 {
				tok = prevTok
			}
			req := httptest.NewRequest(http.MethodPost, "/api/review-port/repairs", bytes.NewReader(repBody))
			req.Header.Set("Authorization", "Bearer "+tok)
			req.Header.Set(evnectere.HeaderReviewPrincipal, principal)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			recs[idx] = rec
		}(i)
	}
	wg.Wait()
	appliedCount := 0
	for i, rec := range recs {
		switch rec.Code {
		case http.StatusOK:
			var res evnectere.RepairPendingSlotResult
			if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
				t.Fatalf("concurrent replay[%d] decode: %v", i, err)
			}
			if res.Outcome != evnectere.RepairApplied || res.ReviewerID != fx.replWitness || res.Epoch != 2 {
				t.Fatalf("concurrent replay[%d] res=%+v, want applied/%s/epoch=2", i, res, fx.replWitness)
			}
			appliedCount++
		case http.StatusServiceUnavailable:
			assertErrorEnvelope(t, "concurrent replay busy", rec, http.StatusServiceUnavailable, contract.ErrKindTransient, contract.ReasonDispatchUnknown, false, primaryTok, prevTok)
			if !strings.Contains(rec.Body.String(), "task operation busy") {
				t.Fatalf("concurrent replay[%d] unexpected 503 body: %s", i, rec.Body.String())
			}
		default:
			t.Fatalf("concurrent replay[%d] unexpected status=%d body=%s", i, rec.Code, rec.Body.String())
		}
	}
	if appliedCount < 1 {
		t.Fatalf("expected at least 1 applied repair across %d concurrent requests", workers)
	}
	// Subsequent replays with both primary and rotated previous tokens return the cached 200 receipt.
	for _, tok := range []string{primaryTok, prevTok} {
		req := httptest.NewRequest(http.MethodPost, "/api/review-port/repairs", bytes.NewReader(repBody))
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set(evnectere.HeaderReviewPrincipal, principal)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("post-commit replay status=%d body=%s", rec.Code, rec.Body.String())
		}
		var res evnectere.RepairPendingSlotResult
		if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
			t.Fatal(err)
		}
		if res.Outcome != evnectere.RepairApplied || res.ReviewerID != fx.replWitness || res.Epoch != 2 {
			t.Fatalf("post-commit replay res=%+v, want applied/%s/epoch=2", res, fx.replWitness)
		}
	}
	// Confirm exactly one epoch advance on the real store.
	snapAfter, err := fx.mgr.ReviewPort().SnapshotReviews(t.Context(), evnectere.ReviewScope{SwarmID: fx.swarmID})
	if err != nil {
		t.Fatal(err)
	}
	for _, sl := range snapAfter.Slots {
		if sl.Slot == fx.lostSlot.Slot && (sl.Epoch != 2 || sl.CurrentAssignment == nil || sl.CurrentAssignment.Reviewer.MemberName != fx.replWitness) {
			t.Fatalf("slot after concurrent replay = %+v, want epoch=2 reviewer=%s", sl, fx.replWitness)
		}
	}

	// Closed port fails closed with 503.
	spy.Close()
	{
		req := httptest.NewRequest(http.MethodGet, "/api/review-port/capabilities", nil)
		req.Header.Set("Authorization", "Bearer "+primaryTok)
		req.Header.Set(evnectere.HeaderReviewPrincipal, principal)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		assertErrorEnvelope(t, "closed port", rec, http.StatusServiceUnavailable, contract.ErrKindTransient, contract.ReasonDispatchUnknown, false, primaryTok, prevTok)
	}
}

func TestR01_RegisterFailClosedDefaultsAndWriteError(t *testing.T) {
	fx := newReviewFixture(t, "task-r01-defaults")

	t.Run("nil_port_returns_503_before_auth", func(t *testing.T) {
		var validateCalled atomic.Bool
		mux := http.NewServeMux()
		reviewhttp.Register(mux, reviewhttp.Config{
			Port:        nil,
			BearerToken: "tok",
			ValidateToken: func(string) bool {
				validateCalled.Store(true)
				return true
			},
		})
		for _, tc := range []struct{ method, path string }{
			{http.MethodGet, "/api/review-port/capabilities"},
			{http.MethodGet, "/api/review-port/reviews"},
			{http.MethodGet, "/api/review-port/reviews/snapshot"},
			{http.MethodPost, "/api/review-port/repairs"},
			{http.MethodGet, "/api/review-port/repairs/eff-1"},
		} {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			assertErrorEnvelope(t, tc.method+" "+tc.path, rec, http.StatusServiceUnavailable, contract.ErrKindTransient, contract.ReasonDispatchUnknown, true)
		}
		if validateCalled.Load() {
			t.Fatalf("ValidateToken must not be called when Port is nil")
		}
	})

	t.Run("nil_validate_token_fails_closed", func(t *testing.T) {
		mux := http.NewServeMux()
		reviewhttp.Register(mux, reviewhttp.Config{
			Port:              fx.mgr.ReviewPort(),
			BearerToken:       "tok",
			AllowedPrincipals: map[string][]string{"p": {fx.swarmID}},
			ValidateToken:     nil,
		})
		req := httptest.NewRequest(http.MethodGet, "/api/review-port/capabilities", nil)
		req.Header.Set("Authorization", "Bearer tok")
		req.Header.Set(evnectere.HeaderReviewPrincipal, "p")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		assertErrorEnvelope(t, "nil ValidateToken", rec, http.StatusUnauthorized, contract.ErrKindDenied, contract.ReasonUnauthorized, true)
	})

	t.Run("empty_primary_token_never_normalizes", func(t *testing.T) {
		mux := http.NewServeMux()
		reviewhttp.Register(mux, reviewhttp.Config{
			Port:              fx.mgr.ReviewPort(),
			BearerToken:       "",
			AllowedPrincipals: map[string][]string{"p": {fx.swarmID}},
			ValidateToken:     func(tok string) bool { return tok == "prev-only" },
		})
		req := httptest.NewRequest(http.MethodGet, "/api/review-port/capabilities", nil)
		req.Header.Set("Authorization", "Bearer prev-only")
		req.Header.Set(evnectere.HeaderReviewPrincipal, "p")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		assertErrorEnvelope(t, "empty primary token", rec, http.StatusUnauthorized, contract.ErrKindDenied, contract.ReasonUnauthorized, false)
	})

	t.Run("empty_and_nil_allowlist_fail_closed_403", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			allow map[string][]string
		}{
			{"nil", nil},
			{"empty", map[string][]string{}},
		} {
			mux := http.NewServeMux()
			reviewhttp.Register(mux, reviewhttp.Config{
				Port:              fx.mgr.ReviewPort(),
				BearerToken:       "tok",
				AllowedPrincipals: tc.allow,
				ValidateToken:     func(tok string) bool { return tok == "tok" },
			})
			// Even without X-Nectere-Principal, empty allowlist returns 403 before Eventum runs.
			req := httptest.NewRequest(http.MethodGet, "/api/review-port/capabilities", nil)
			req.Header.Set("Authorization", "Bearer tok")
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			assertErrorEnvelope(t, tc.name, rec, http.StatusForbidden, contract.ErrKindDenied, contract.ReasonUnauthorized, true)
		}
	})

	t.Run("cleared_allowlist_fails_closed_at_request_time", func(t *testing.T) {
		spy := &countingReviewPort{inner: fx.mgr.ReviewPort()}
		allow := map[string][]string{"p": {fx.swarmID}}
		mux := http.NewServeMux()
		reviewhttp.Register(mux, reviewhttp.Config{
			Port:              spy,
			BearerToken:       "tok",
			AllowedPrincipals: allow,
			ValidateToken:     func(tok string) bool { return tok == "tok" },
		})
		clear(allow)
		req := httptest.NewRequest(http.MethodGet, "/api/review-port/capabilities", nil)
		req.Header.Set("Authorization", "Bearer tok")
		req.Header.Set(evnectere.HeaderReviewPrincipal, "p")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		assertErrorEnvelope(t, "cleared allowlist", rec, http.StatusForbidden, contract.ErrKindDenied, contract.ReasonUnauthorized, true)
		if !strings.Contains(rec.Body.String(), "review port principal allowlist not configured") {
			t.Fatalf("cleared allowlist unexpected body: %q", rec.Body.String())
		}
		if spy.calls.Load() != 0 {
			t.Fatalf("port called %d times after clearing allowlist, want 0", spy.calls.Load())
		}
	})

	t.Run("write_error_headers_and_shape", func(t *testing.T) {
		rec := httptest.NewRecorder()
		reviewhttp.WriteError(rec, http.StatusConflict, contract.WrapError(contract.ErrKindConflict, contract.ReasonReceiptMismatch, "digest mismatch", errors.New("boom")))
		assertErrorEnvelope(t, "WriteError", rec, http.StatusConflict, contract.ErrKindConflict, contract.ReasonReceiptMismatch, true)
	})
}
