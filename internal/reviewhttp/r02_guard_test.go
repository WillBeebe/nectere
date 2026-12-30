package reviewhttp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/internal/faribuild"
	"github.com/WillBeebe/nectere/v2/internal/reviewhttp"
	"github.com/WillBeebe/nectere/v2/internal/server"
)

type stubSupervisorPolicy struct {
	inProcess bool
}

func (s stubSupervisorPolicy) InProcess() bool { return s.inProcess }

type stubRepairPort struct {
	evnectere.ReviewPort
	mu      sync.Mutex
	calls   atomic.Int64
	blocked bool
	started chan struct{}
	release chan struct{}
}

func (p *stubRepairPort) RepairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	p.calls.Add(1)
	if p.started != nil {
		select {
		case p.started <- struct{}{}:
		default:
		}
	}
	if p.release != nil {
		select {
		case <-p.release:
		case <-ctx.Done():
			return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown}, ctx.Err()
		}
	}
	p.mu.Lock()
	blk := p.blocked
	p.mu.Unlock()
	if blk {
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairBlocked, BlockedReason: "paused"}, nil
	}
	return evnectere.RepairPendingSlotResult{
		EffectKey:  req.EffectKey,
		Outcome:    evnectere.RepairApplied,
		SlotStatus: evnectere.SlotPending,
		Epoch:      req.ExpectedEpoch + 1,
		ReviewerID: "ver-c",
	}, nil
}

func TestR02_FariPoliciesMatchGenerated(t *testing.T) {
	for _, base := range []string{"watch_port", "supervisor_auth"} {
		src, err := os.ReadFile(base + ".fari")
		if err != nil {
			t.Fatalf("read %s.fari: %v", base, err)
		}
		gen, err := os.ReadFile(base + "_gen.go")
		if err != nil {
			t.Fatalf("read %s_gen.go: %v", base, err)
		}
		if err := faribuild.CheckGenerated("reviewhttp", src, gen); err != nil {
			t.Fatalf("CheckGenerated(%s): %v", base, err)
		}
	}
}

func TestR02_NewHandlerDaemonParityAndGuards(t *testing.T) {
	const primaryTok = "tok-r02-primary"
	const prevTok = "tok-r02-prev"
	const principal = "ada-adapter"
	const otherPrincipal = "other-swarm"

	t.Run("validate_token_window", func(t *testing.T) {
		future := time.Now().Add(time.Minute)
		past := time.Now().Add(-time.Second)
		if reviewhttp.ValidateToken("", "", "", future) {
			t.Fatal("empty primary must fail closed")
		}
		if reviewhttp.ValidateToken(prevTok, "", prevTok, future) {
			t.Fatal("empty primary with previous must fail closed")
		}
		if !reviewhttp.ValidateToken(primaryTok, primaryTok, prevTok, time.Time{}) {
			t.Fatal("primary must pass")
		}
		if reviewhttp.ValidateToken(prevTok, primaryTok, prevTok, time.Time{}) {
			t.Fatal("zero expiry previous must fail")
		}
		if reviewhttp.ValidateToken(prevTok, primaryTok, prevTok, past) {
			t.Fatal("expired previous must fail")
		}
		if !reviewhttp.ValidateToken(prevTok, primaryTok, prevTok, future) {
			t.Fatal("unexpired previous must pass")
		}
		if reviewhttp.ValidateToken("wrong", primaryTok, prevTok, future) {
			t.Fatal("wrong token must fail")
		}
	})

	t.Run("parity_with_server_handler", func(t *testing.T) {
		fx := newReviewFixture(t, "task-r02-parity")
		expires := time.Now().Add(5 * time.Minute)
		allowed := map[string][]string{
			principal:      {fx.swarmID},
			otherPrincipal: {"swm-other"},
		}
		srv := server.New(server.Config{
			DataDir:                     t.TempDir(),
			Token:                       primaryTok,
			PreviousToken:               prevTok,
			PreviousTokenExpiresAt:      expires,
			Swarms:                      fx.mgr,
			ReviewPortAllowedPrincipals: allowed,
		})
		t.Cleanup(srv.Close)

		rh, closeRH := reviewhttp.NewHandler(reviewhttp.HandlerConfig{
			Port:              fx.mgr.ReviewPort(),
			BearerToken:       primaryTok,
			AllowedPrincipals: allowed,
			ValidateToken: func(got string) bool {
				return reviewhttp.ValidateToken(got, primaryTok, prevTok, expires)
			},
			Effects: reviewhttp.NewEffectStore(t.TempDir(), nil),
		})
		t.Cleanup(closeRH)

		for _, tc := range []struct {
			name, method, path, authz, caller, swarmHdr string
			body                                        []byte
		}{
			{"caps_unauth", http.MethodGet, "/api/review-port/capabilities", "", principal, "", nil},
			{"caps_primary", http.MethodGet, "/api/review-port/capabilities", "Bearer " + primaryTok, principal, "", nil},
			{"caps_prev", http.MethodGet, "/api/review-port/capabilities", "Bearer " + prevTok, principal, "", nil},
			{"reviews_primary", http.MethodGet, "/api/review-port/reviews?swarm_id=" + fx.swarmID, "Bearer " + primaryTok, principal, "", nil},
			{"snapshot_primary", http.MethodGet, "/api/review-port/reviews/snapshot?swarm_id=" + fx.swarmID, "Bearer " + primaryTok, principal, "", nil},
			{"lookup_missing", http.MethodGet, "/api/review-port/repairs/eff-none?swarm_id=" + fx.swarmID, "Bearer " + primaryTok, principal, "", nil},
			{"post_unauth", http.MethodPost, "/api/review-port/repairs", "", principal, "", []byte(`{}`)},
			{"post_no_principal", http.MethodPost, "/api/review-port/repairs", "Bearer " + primaryTok, "", "", []byte(`{}`)},
			{"post_unknown_principal", http.MethodPost, "/api/review-port/repairs", "Bearer " + primaryTok, "unknown", "", []byte(`{}`)},
			{"post_bad_json", http.MethodPost, "/api/review-port/repairs", "Bearer " + primaryTok, principal, "", []byte(`{"bad":1}`)},
			{"post_dup_key", http.MethodPost, "/api/review-port/repairs", "Bearer " + primaryTok, principal, "", []byte(`{"effect_key":"a","effect_key":"b"}`)},
			{"post_hdr_scope_mismatch", http.MethodPost, "/api/review-port/repairs", "Bearer " + primaryTok, otherPrincipal, fx.swarmID, []byte(`{}`)},
			{"wrong_method_caps", http.MethodPost, "/api/review-port/capabilities", "Bearer " + primaryTok, principal, "", nil},
		} {
			want := runReq(srv.Handler(), tc.method, tc.path, tc.authz, tc.caller, tc.swarmHdr, tc.body)
			got := runReq(rh, tc.method, tc.path, tc.authz, tc.caller, tc.swarmHdr, tc.body)
			normTS := tc.name == "snapshot_primary"
			assertResponsesIdentical(t, tc.name, got, want, normTS)
		}

		// Nil port returns identical 503 across NewHandler and Server.Handler.
		srvNil := server.New(server.Config{DataDir: t.TempDir(), Token: primaryTok, ReviewPortAllowedPrincipals: allowed})
		t.Cleanup(srvNil.Close)
		rhNil, closeNil := reviewhttp.NewHandler(reviewhttp.HandlerConfig{
			Port:              nil,
			BearerToken:       primaryTok,
			AllowedPrincipals: allowed,
			ValidateToken:     func(got string) bool { return reviewhttp.ValidateToken(got, primaryTok, "", time.Time{}) },
			Effects:           reviewhttp.NewEffectStore(t.TempDir(), nil),
		})
		t.Cleanup(closeNil)
		for _, tc := range []struct{ method, path string }{
			{http.MethodGet, "/api/review-port/capabilities"},
			{http.MethodPost, "/api/review-port/repairs"},
		} {
			assertResponsesIdentical(t, "nil_"+tc.method,
				runReq(rhNil, tc.method, tc.path, "Bearer "+primaryTok, principal, "", nil),
				runReq(srvNil.Handler(), tc.method, tc.path, "Bearer "+primaryTok, principal, "", nil),
				false,
			)
		}
	})

	t.Run("single_writer_guard_both_modes", func(t *testing.T) {
		fx := newReviewFixture(t, "task-r02-sw")
		repBody, _ := json.Marshal(fx.newRepairRequest(t, "eff-sw-1"))
		allow := map[string][]string{
			server.PrincipalEventumdSupervisor: {fx.swarmID},
			"eventum-reconciler":               {fx.swarmID},
		}
		for _, tc := range []struct {
			name        string
			inProcess   bool
			blockedUser string
			allowedUser string
		}{
			{"in_process_blocks_supervisor", true, server.PrincipalEventumdSupervisor, "eventum-reconciler"},
			{"external_blocks_reconciler", false, "eventum-reconciler", server.PrincipalEventumdSupervisor},
		} {
			t.Run(tc.name, func(t *testing.T) {
				stub := &stubRepairPort{ReviewPort: fx.mgr.ReviewPort()}
				h, closeH := reviewhttp.NewHandler(reviewhttp.HandlerConfig{
					Port:              stub,
					BearerToken:       primaryTok,
					AllowedPrincipals: allow,
					ValidateToken:     func(got string) bool { return got == primaryTok },
					Effects:           reviewhttp.NewEffectStore("", nil),
					Supervisor:        stubSupervisorPolicy{inProcess: tc.inProcess},
				})
				defer closeH()

				recBlocked := runReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+primaryTok, tc.blockedUser, "", repBody)
				assertErrorEnvelope(t, "blocked", recBlocked, http.StatusForbidden, contract.ErrKindDenied, contract.ReasonUnauthorized, true)
				if stub.calls.Load() != 0 {
					t.Fatalf("blocked single-writer invoked port %d times, want 0", stub.calls.Load())
				}

				recOK := runReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+primaryTok, tc.allowedUser, "", repBody)
				if recOK.Code != http.StatusOK || stub.calls.Load() != 1 {
					t.Fatalf("allowed single-writer status=%d calls=%d, want 200/1 (body=%s)", recOK.Code, stub.calls.Load(), recOK.Body.String())
				}
			})
		}
	})

	t.Run("blocked_outcome_aborts_pending_and_nil_effects_fails_closed", func(t *testing.T) {
		fx := newReviewFixture(t, "task-r02-blk")
		repBody, _ := json.Marshal(fx.newRepairRequest(t, "eff-blk-1"))
		allow := map[string][]string{principal: {fx.swarmID}}

		stub := &stubRepairPort{ReviewPort: fx.mgr.ReviewPort(), blocked: true}
		eff := reviewhttp.NewEffectStore(t.TempDir(), nil)
		h, closeH := reviewhttp.NewHandler(reviewhttp.HandlerConfig{
			Port:              stub,
			BearerToken:       primaryTok,
			AllowedPrincipals: allow,
			ValidateToken:     func(got string) bool { return got == primaryTok },
			Effects:           eff,
		})
		defer closeH()

		rec1 := runReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+primaryTok, principal, "", repBody)
		if rec1.Code != http.StatusOK {
			t.Fatalf("blocked response status=%d, want 200", rec1.Code)
		}
		if eff.HasRecord("rp:eff-blk-1") {
			t.Fatal("RepairBlocked must abort pending record")
		}
		stub.mu.Lock()
		stub.blocked = false
		stub.mu.Unlock()
		rec2 := runReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+primaryTok, principal, "", repBody)
		if rec2.Code != http.StatusOK || stub.calls.Load() != 2 {
			t.Fatalf("retry after blocked status=%d calls=%d, want 200/2", rec2.Code, stub.calls.Load())
		}
		if !eff.HasRecord("rp:eff-blk-1") {
			t.Fatal("applied repair must commit record")
		}

		// nil Effects fails closed with 500 without calling port.
		stubNil := &stubRepairPort{ReviewPort: fx.mgr.ReviewPort()}
		hNil, closeNil := reviewhttp.NewHandler(reviewhttp.HandlerConfig{
			Port:              stubNil,
			BearerToken:       primaryTok,
			AllowedPrincipals: allow,
			ValidateToken:     func(got string) bool { return got == primaryTok },
			Effects:           nil,
		})
		defer closeNil()
		recNil := runReq(hNil, http.MethodPost, "/api/review-port/repairs", "Bearer "+primaryTok, principal, "", repBody)
		assertErrorEnvelope(t, "nil effects", recNil, http.StatusInternalServerError, contract.ErrKindTransient, contract.ReasonDispatchUnknown, true)
		if stubNil.calls.Load() != 0 {
			t.Fatalf("nil effects called port %d times, want 0", stubNil.calls.Load())
		}
	})

	t.Run("global_rate_limit_and_inflight_waiter_cancel", func(t *testing.T) {
		fx := newReviewFixture(t, "task-r02-glob")
		fixedNow := time.Date(2026, 12, 29, 21, 0, 0, 0, time.UTC)
		stub := &stubRepairPort{ReviewPort: fx.mgr.ReviewPort()}
		h, closeH := reviewhttp.NewHandler(reviewhttp.HandlerConfig{
			Port:              stub,
			BearerToken:       primaryTok,
			AllowedPrincipals: map[string][]string{principal: {"*"}},
			ValidateToken:     func(got string) bool { return got == primaryTok },
			Effects:           reviewhttp.NewEffectStore("", func() time.Time { return fixedNow }),
		})
		defer closeH()

		// 6 admitted across 3 distinct swarms (2 each), 7th hits global 6/min limit (429).
		for i := range 7 {
			req := fx.newRepairRequest(t, "eff-glob-"+string(rune('a'+i)))
			swID := "swm-glob-" + string(rune('1'+(i/2)))
			req.Scope.SwarmID = swID
			req.Subject.SwarmID = swID
			body, _ := json.Marshal(req)
			rec := runReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+primaryTok, principal, "", body)
			if i < 6 && rec.Code != http.StatusOK {
				t.Fatalf("req[%d] status=%d, want 200 (body=%s)", i, rec.Code, rec.Body.String())
			}
			if i == 6 {
				assertErrorEnvelope(t, "global 429", rec, http.StatusTooManyRequests, contract.ErrKindTransient, contract.ReasonDispatchUnknown, true)
			}
		}

		// Canceled waiter on matching in-flight effect_key unblocks with 500 while winner still commits once.
		started := make(chan struct{}, 1)
		release := make(chan struct{})
		slow := &stubRepairPort{ReviewPort: fx.mgr.ReviewPort(), started: started, release: release}
		hSlow, closeSlow := reviewhttp.NewHandler(reviewhttp.HandlerConfig{
			Port:              slow,
			BearerToken:       primaryTok,
			AllowedPrincipals: map[string][]string{principal: {fx.swarmID}},
			ValidateToken:     func(got string) bool { return got == primaryTok },
			Effects:           reviewhttp.NewEffectStore("", nil),
		})
		defer closeSlow()
		body, _ := json.Marshal(fx.newRepairRequest(t, "eff-wait-1"))

		winnerRec := httptest.NewRecorder()
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := httptest.NewRequest(http.MethodPost, "/api/review-port/repairs", bytes.NewReader(body))
			r.Header.Set("Authorization", "Bearer "+primaryTok)
			r.Header.Set(evnectere.HeaderReviewPrincipal, principal)
			hSlow.ServeHTTP(winnerRec, r)
		}()
		<-started

		cctx, cancel := context.WithCancel(t.Context())
		cancel()
		waiterReq := httptest.NewRequest(http.MethodPost, "/api/review-port/repairs", bytes.NewReader(body)).WithContext(cctx)
		waiterReq.Header.Set("Authorization", "Bearer "+primaryTok)
		waiterReq.Header.Set(evnectere.HeaderReviewPrincipal, principal)
		waiterRec := httptest.NewRecorder()
		hSlow.ServeHTTP(waiterRec, waiterReq)
		assertErrorEnvelope(t, "canceled waiter", waiterRec, http.StatusInternalServerError, contract.ErrKindTransient, contract.ReasonDispatchUnknown, true)

		close(release)
		wg.Wait()
		if winnerRec.Code != http.StatusOK || slow.calls.Load() != 1 {
			t.Fatalf("winner status=%d calls=%d, want 200/1", winnerRec.Code, slow.calls.Load())
		}
	})
}
