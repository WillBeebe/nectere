package reviewhttp_test

import (
	"bytes"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/internal/reviewhttp"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// registerBaselineReviewPortRoutes is a verbatim oracle copy of pre-R01
// internal/server/review_port_routes.go (dfd9724848dc39fd77a125429ec9c103826d7848).
func registerBaselineReviewPortRoutes(mux *http.ServeMux, mgr *swarm.Manager, primaryToken string, allowed map[string][]string, isTokenValid func(string) bool) {
	if mux == nil {
		return
	}
	var portHandler http.Handler
	if mgr != nil {
		portHandler = evnectere.NewReviewPortHandler(mgr.ReviewPort(), evnectere.ReviewHTTPAuth{
			BearerToken:       primaryToken,
			AllowedPrincipals: allowed,
		})
	}
	writeErr := func(w http.ResponseWriter, status int, err error) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error":  err.Error(),
			"kind":   contract.ErrorKindOf(err),
			"reason": contract.ReasonOf(err),
		})
	}
	serve := func(w http.ResponseWriter, r *http.Request) {
		if portHandler == nil || mgr == nil {
			writeErr(w, http.StatusServiceUnavailable, contract.NewError(contract.ErrKindTransient, contract.ReasonDispatchUnknown, "swarm manager unavailable"))
			return
		}
		authz := strings.TrimSpace(r.Header.Get("Authorization"))
		kind, token, ok := strings.Cut(authz, " ")
		if !ok || !strings.EqualFold(kind, "Bearer") || !isTokenValid(strings.TrimSpace(token)) {
			writeErr(w, http.StatusUnauthorized, contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, "invalid or missing bearer token"))
			return
		}
		if len(allowed) == 0 {
			writeErr(w, http.StatusForbidden, contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, "review port principal allowlist not configured"))
			return
		}
		req := r
		if strings.TrimSpace(token) != primaryToken && primaryToken != "" {
			cloned := r.Clone(r.Context())
			cloned.Header = r.Header.Clone()
			cloned.Header.Set("Authorization", "Bearer "+primaryToken)
			req = cloned
		}
		portHandler.ServeHTTP(w, req)
	}
	mux.HandleFunc("GET /api/review-port/capabilities", serve)
	mux.HandleFunc("GET /api/review-port/reviews", serve)
	mux.HandleFunc("GET /api/review-port/reviews/snapshot", serve)
	mux.HandleFunc("POST /api/review-port/repairs", serve)
	mux.HandleFunc("GET /api/review-port/repairs/{effect_key}", serve)
}

func wrapServerSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}

func runReq(h http.Handler, method, target, authz, principal, swarmHdr string, body []byte) *httptest.ResponseRecorder {
	var r *http.Request
	if body != nil {
		r = httptest.NewRequest(method, target, bytes.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
	} else {
		r = httptest.NewRequest(method, target, nil)
	}
	if authz != "" {
		r.Header.Set("Authorization", authz)
	}
	if principal != "" {
		r.Header.Set(evnectere.HeaderReviewPrincipal, principal)
	}
	if swarmHdr != "" {
		r.Header.Set(evnectere.HeaderReviewSwarmID, swarmHdr)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec
}

func assertResponsesIdentical(t *testing.T, label string, got, want *httptest.ResponseRecorder, normalizeCapturedAt bool) {
	t.Helper()
	if got.Code != want.Code {
		t.Fatalf("%s: status got=%d want=%d (gotBody=%q wantBody=%q)", label, got.Code, want.Code, got.Body.String(), want.Body.String())
	}
	if !maps.EqualFunc(got.Header(), want.Header(), slices.Equal) {
		t.Fatalf("%s: headers got=%v want=%v", label, got.Header(), want.Header())
	}
	gotBytes := got.Body.Bytes()
	wantBytes := want.Body.Bytes()
	if normalizeCapturedAt && got.Code == http.StatusOK {
		gotBytes = stripCapturedAt(t, label+"/got", gotBytes)
		wantBytes = stripCapturedAt(t, label+"/want", wantBytes)
	}
	if !bytes.Equal(gotBytes, wantBytes) {
		t.Fatalf("%s: body got=%q want=%q", label, string(gotBytes), string(wantBytes))
	}
}

func stripCapturedAt(t *testing.T, label string, raw []byte) []byte {
	t.Helper()
	var obj map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&obj); err != nil {
		t.Fatalf("%s: decode JSON: %v", label, err)
	}
	ts, ok := obj["captured_at"].(string)
	if !ok || ts == "" {
		t.Fatalf("%s: missing captured_at string in snapshot", label)
	}
	if _, err := time.Parse(time.RFC3339Nano, ts); err != nil {
		t.Fatalf("%s: invalid captured_at %q: %v", label, ts, err)
	}
	delete(obj, "captured_at")
	out, err := json.Marshal(obj)
	if err != nil {
		t.Fatalf("%s: marshal normalized JSON: %v", label, err)
	}
	return out
}

func TestR01_BaselineOracleAndDaemonParity(t *testing.T) {
	const primaryTok = "tok-parity-primary"
	const prevTok = "tok-parity-previous"
	const principal = "ada-adapter"
	const otherPrincipal = "other-swarm-adapter"
	expires := time.Now().Add(5 * time.Minute)
	validate := func(tok string) bool {
		return tok == primaryTok || (tok == prevTok && time.Now().Before(expires))
	}

	// 1. Nil manager: baseline, extracted mux, and full daemon (with outer security headers) match across all 5 routes.
	t.Run("nil_manager_parity", func(t *testing.T) {
		baseMux := http.NewServeMux()
		registerBaselineReviewPortRoutes(baseMux, nil, primaryTok, map[string][]string{principal: {"*"}}, validate)

		extMux := http.NewServeMux()
		reviewhttp.Register(extMux, reviewhttp.Config{
			Port:              nil,
			BearerToken:       primaryTok,
			AllowedPrincipals: map[string][]string{principal: {"*"}},
			ValidateToken:     validate,
		})

		srv := server.New(server.Config{
			DataDir:                     t.TempDir(),
			Token:                       primaryTok,
			PreviousToken:               prevTok,
			PreviousTokenExpiresAt:      expires,
			ReviewPortAllowedPrincipals: map[string][]string{principal: {"*"}},
		})
		t.Cleanup(srv.Close)

		for _, tc := range []struct{ method, path string }{
			{http.MethodGet, "/api/review-port/capabilities"},
			{http.MethodGet, "/api/review-port/reviews?swarm_id=swm-x"},
			{http.MethodGet, "/api/review-port/reviews/snapshot?swarm_id=swm-x"},
			{http.MethodPost, "/api/review-port/repairs"},
			{http.MethodGet, "/api/review-port/repairs/eff-x?swarm_id=swm-x"},
		} {
			for _, authz := range []string{"", "Bearer " + primaryTok, "Bearer " + prevTok} {
				baseRec := runReq(baseMux, tc.method, tc.path, authz, principal, "", nil)
				extRec := runReq(extMux, tc.method, tc.path, authz, principal, "", nil)
				assertResponsesIdentical(t, "unwrapped "+tc.method+" "+tc.path, extRec, baseRec, false)

				daemonRec := runReq(srv.Handler(), tc.method, tc.path, authz, principal, "", nil)
				wantDaemon := runReq(wrapServerSecurityHeaders(baseMux), tc.method, tc.path, authz, principal, "", nil)
				assertResponsesIdentical(t, "daemon "+tc.method+" "+tc.path, daemonRec, wantDaemon, false)
			}
		}
	})

	// 2. Empty allowlist: baseline, extracted mux, and full daemon match across all 5 routes.
	t.Run("empty_allowlist_parity", func(t *testing.T) {
		fx := newReviewFixture(t, "task-parity-empty")
		baseMux := http.NewServeMux()
		registerBaselineReviewPortRoutes(baseMux, fx.mgr, primaryTok, nil, validate)

		extMux := http.NewServeMux()
		reviewhttp.Register(extMux, reviewhttp.Config{
			Port:          fx.mgr.ReviewPort(),
			BearerToken:   primaryTok,
			ValidateToken: validate,
		})

		srv := server.New(server.Config{
			DataDir:                fx.dataDir,
			Token:                  primaryTok,
			PreviousToken:          prevTok,
			PreviousTokenExpiresAt: expires,
			Swarms:                 fx.mgr,
		})
		t.Cleanup(srv.Close)

		for _, tc := range []struct{ method, path string }{
			{http.MethodGet, "/api/review-port/capabilities"},
			{http.MethodGet, "/api/review-port/reviews?swarm_id=" + fx.swarmID},
			{http.MethodGet, "/api/review-port/reviews/snapshot?swarm_id=" + fx.swarmID},
			{http.MethodPost, "/api/review-port/repairs"},
			{http.MethodGet, "/api/review-port/repairs/eff-x?swarm_id=" + fx.swarmID},
		} {
			for _, authz := range []string{"Bearer " + primaryTok, "Bearer " + prevTok} {
				baseRec := runReq(baseMux, tc.method, tc.path, authz, principal, "", nil)
				extRec := runReq(extMux, tc.method, tc.path, authz, principal, "", nil)
				assertResponsesIdentical(t, "unwrapped "+tc.method+" "+tc.path, extRec, baseRec, false)

				daemonRec := runReq(srv.Handler(), tc.method, tc.path, authz, principal, "", nil)
				wantDaemon := runReq(wrapServerSecurityHeaders(baseMux), tc.method, tc.path, authz, principal, "", nil)
				assertResponsesIdentical(t, "daemon "+tc.method+" "+tc.path, daemonRec, wantDaemon, false)
			}
		}

		// Sequential clear-after-register before the first request must match baseline
		// typed no-store 403 because server.Config and evnectere.ReviewHTTPAuth share
		// the caller's map reference and check len(allowed) == 0 at request time.
		t.Run("clear_after_register_before_first_request", func(t *testing.T) {
			baseAllow := map[string][]string{principal: {fx.swarmID}}
			extAllow := map[string][]string{principal: {fx.swarmID}}
			daemonAllow := map[string][]string{principal: {fx.swarmID}}

			baseMuxClear := http.NewServeMux()
			registerBaselineReviewPortRoutes(baseMuxClear, fx.mgr, primaryTok, baseAllow, validate)

			extMuxClear := http.NewServeMux()
			reviewhttp.Register(extMuxClear, reviewhttp.Config{
				Port:              fx.mgr.ReviewPort(),
				BearerToken:       primaryTok,
				AllowedPrincipals: extAllow,
				ValidateToken:     validate,
			})

			srvClear := server.New(server.Config{
				DataDir:                     fx.dataDir,
				Token:                       primaryTok,
				PreviousToken:               prevTok,
				PreviousTokenExpiresAt:      expires,
				Swarms:                      fx.mgr,
				ReviewPortAllowedPrincipals: daemonAllow,
			})
			t.Cleanup(srvClear.Close)

			clear(baseAllow)
			clear(extAllow)
			clear(daemonAllow)

			for _, tc := range []struct{ method, path string }{
				{http.MethodGet, "/api/review-port/capabilities"},
				{http.MethodGet, "/api/review-port/reviews?swarm_id=" + fx.swarmID},
				{http.MethodGet, "/api/review-port/reviews/snapshot?swarm_id=" + fx.swarmID},
				{http.MethodPost, "/api/review-port/repairs"},
				{http.MethodGet, "/api/review-port/repairs/eff-x?swarm_id=" + fx.swarmID},
			} {
				for _, authz := range []string{"Bearer " + primaryTok, "Bearer " + prevTok} {
					baseRec := runReq(baseMuxClear, tc.method, tc.path, authz, principal, "", nil)
					assertErrorEnvelope(t, "baseline "+tc.method+" "+tc.path, baseRec, http.StatusForbidden, contract.ErrKindDenied, contract.ReasonUnauthorized, true)
					if !strings.Contains(baseRec.Body.String(), "review port principal allowlist not configured") {
						t.Fatalf("baseline unexpected body: %q", baseRec.Body.String())
					}

					extRec := runReq(extMuxClear, tc.method, tc.path, authz, principal, "", nil)
					assertResponsesIdentical(t, "unwrapped "+tc.method+" "+tc.path, extRec, baseRec, false)

					daemonRec := runReq(srvClear.Handler(), tc.method, tc.path, authz, principal, "", nil)
					wantDaemon := runReq(wrapServerSecurityHeaders(baseMuxClear), tc.method, tc.path, authz, principal, "", nil)
					assertResponsesIdentical(t, "daemon "+tc.method+" "+tc.path, daemonRec, wantDaemon, false)
				}
			}
		})

		t.Run("revoke_and_clear_after_serving_200", func(t *testing.T) {
			baseAllow := map[string][]string{principal: {fx.swarmID}, otherPrincipal: {"swm-other"}}
			extAllow := map[string][]string{principal: {fx.swarmID}, otherPrincipal: {"swm-other"}}
			daemonAllow := map[string][]string{principal: {fx.swarmID}, otherPrincipal: {"swm-other"}}

			baseMuxLive := http.NewServeMux()
			registerBaselineReviewPortRoutes(baseMuxLive, fx.mgr, primaryTok, baseAllow, validate)

			extMuxLive := http.NewServeMux()
			reviewhttp.Register(extMuxLive, reviewhttp.Config{
				Port:              fx.mgr.ReviewPort(),
				BearerToken:       primaryTok,
				AllowedPrincipals: extAllow,
				ValidateToken:     validate,
			})

			srvLive := server.New(server.Config{
				DataDir:                     fx.dataDir,
				Token:                       primaryTok,
				Swarms:                      fx.mgr,
				ReviewPortAllowedPrincipals: daemonAllow,
			})
			t.Cleanup(srvLive.Close)

			assertAllMatch := func(label, caller string, wantCode int) {
				t.Helper()
				b := runReq(baseMuxLive, http.MethodGet, "/api/review-port/capabilities", "Bearer "+primaryTok, caller, "", nil)
				if b.Code != wantCode {
					t.Fatalf("%s baseline status=%d, want %d", label, b.Code, wantCode)
				}
				e := runReq(extMuxLive, http.MethodGet, "/api/review-port/capabilities", "Bearer "+primaryTok, caller, "", nil)
				assertResponsesIdentical(t, label+"/unwrapped", e, b, false)
				d := runReq(srvLive.Handler(), http.MethodGet, "/api/review-port/capabilities", "Bearer "+primaryTok, caller, "", nil)
				wd := runReq(wrapServerSecurityHeaders(baseMuxLive), http.MethodGet, "/api/review-port/capabilities", "Bearer "+primaryTok, caller, "", nil)
				assertResponsesIdentical(t, label+"/daemon", d, wd, false)
			}

			assertAllMatch("initial", principal, http.StatusOK)

			delete(baseAllow, principal)
			delete(extAllow, principal)
			delete(daemonAllow, principal)
			assertAllMatch("after_delete", principal, http.StatusForbidden)
			assertAllMatch("after_delete_other", otherPrincipal, http.StatusOK)

			clear(baseAllow)
			clear(extAllow)
			clear(daemonAllow)
			assertAllMatch("after_clear", otherPrincipal, http.StatusForbidden)
		})
	})

	// 3. Configured allowlist: GET matrix + invalid-auth POST + wrong-method match byte-for-byte
	// across baseline oracle, extracted mux, and full daemon; POST mutation matches across isolated fixtures.
	t.Run("configured_allowlist_matrix_and_post_parity", func(t *testing.T) {
		fx := newReviewFixture(t, "task-parity-live")
		allowed := map[string][]string{
			principal:      {fx.swarmID},
			otherPrincipal: {"swm-other"},
		}
		baseMux := http.NewServeMux()
		registerBaselineReviewPortRoutes(baseMux, fx.mgr, primaryTok, allowed, validate)

		extMux := http.NewServeMux()
		reviewhttp.Register(extMux, reviewhttp.Config{
			Port:              fx.mgr.ReviewPort(),
			BearerToken:       primaryTok,
			AllowedPrincipals: allowed,
			ValidateToken:     validate,
		})

		srv := server.New(server.Config{
			DataDir:                     fx.dataDir,
			Token:                       primaryTok,
			PreviousToken:               prevTok,
			PreviousTokenExpiresAt:      expires,
			Swarms:                      fx.mgr,
			ReviewPortAllowedPrincipals: allowed,
		})
		t.Cleanup(srv.Close)

		cases := []struct {
			name             string
			method           string
			path             string
			authz            string
			principal        string
			swarmHdr         string
			body             []byte
			daemonWantStatus int // non-zero when Server's GET / catch-all (server.go:556) overrides bare-mux 405
		}{
			{"caps_no_auth", http.MethodGet, "/api/review-port/capabilities", "", principal, "", nil, 0},
			{"caps_wrong_tok", http.MethodGet, "/api/review-port/capabilities", "Bearer bad", principal, "", nil, 0},
			{"caps_basic", http.MethodGet, "/api/review-port/capabilities", "Basic eDp5", principal, "", nil, 0},
			{"caps_no_principal", http.MethodGet, "/api/review-port/capabilities", "Bearer " + primaryTok, "", "", nil, 0},
			{"caps_unknown_principal", http.MethodGet, "/api/review-port/capabilities", "Bearer " + primaryTok, "unknown", "", nil, 0},
			{"caps_primary", http.MethodGet, "/api/review-port/capabilities", "Bearer " + primaryTok, principal, "", nil, 0},
			{"caps_prev_lower_spaces", http.MethodGet, "/api/review-port/capabilities", "bearer  " + prevTok + " ", principal, "", nil, 0},
			{"reviews_primary", http.MethodGet, "/api/review-port/reviews?swarm_id=" + fx.swarmID, "Bearer " + primaryTok, principal, "", nil, 0},
			{"reviews_prev", http.MethodGet, "/api/review-port/reviews?swarm_id=" + fx.swarmID, "Bearer " + prevTok, principal, "", nil, 0},
			{"reviews_scope_mismatch", http.MethodGet, "/api/review-port/reviews?swarm_id=" + fx.swarmID, "Bearer " + primaryTok, otherPrincipal, "", nil, 0},
			{"snapshot_primary", http.MethodGet, "/api/review-port/reviews/snapshot?swarm_id=" + fx.swarmID, "Bearer " + primaryTok, principal, "", nil, 0},
			{"snapshot_prev", http.MethodGet, "/api/review-port/reviews/snapshot?swarm_id=" + fx.swarmID, "Bearer " + prevTok, principal, "", nil, 0},
			{"snapshot_hdr_mismatch", http.MethodGet, "/api/review-port/reviews/snapshot?swarm_id=" + fx.swarmID, "Bearer " + primaryTok, principal, "swm-other", nil, 0},
			{"lookup_not_found", http.MethodGet, "/api/review-port/repairs/eff-missing?swarm_id=" + fx.swarmID, "Bearer " + primaryTok, principal, "", nil, 0},
			{"lookup_not_found_prev", http.MethodGet, "/api/review-port/repairs/eff-missing?swarm_id=" + fx.swarmID, "Bearer " + prevTok, principal, "", nil, 0},
			{"lookup_scope_mismatch", http.MethodGet, "/api/review-port/repairs/eff-missing?swarm_id=" + fx.swarmID, "Bearer " + primaryTok, otherPrincipal, "", nil, 0},
			{"post_no_auth", http.MethodPost, "/api/review-port/repairs", "", principal, "", []byte(`{}`), 0},
			{"post_wrong_tok", http.MethodPost, "/api/review-port/repairs", "Bearer bad", principal, "", []byte(`{}`), 0},
			{"wrong_method_caps", http.MethodPost, "/api/review-port/capabilities", "Bearer " + primaryTok, principal, "", nil, 0},
			{"wrong_method_repairs", http.MethodGet, "/api/review-port/repairs", "Bearer " + primaryTok, principal, "", nil, http.StatusNotFound},
			{"wrong_method_lookup", http.MethodPost, "/api/review-port/repairs/eff-1", "Bearer " + primaryTok, principal, "", nil, 0},
		}
		for _, tc := range cases {
			normTS := strings.HasPrefix(tc.path, "/api/review-port/reviews/snapshot")
			baseRec := runReq(baseMux, tc.method, tc.path, tc.authz, tc.principal, tc.swarmHdr, tc.body)
			extRec := runReq(extMux, tc.method, tc.path, tc.authz, tc.principal, tc.swarmHdr, tc.body)
			assertResponsesIdentical(t, "unwrapped/"+tc.name, extRec, baseRec, normTS)

			daemonRec := runReq(srv.Handler(), tc.method, tc.path, tc.authz, tc.principal, tc.swarmHdr, tc.body)
			if tc.daemonWantStatus != 0 {
				if daemonRec.Code != tc.daemonWantStatus {
					t.Fatalf("daemon/%s: status got=%d want=%d", tc.name, daemonRec.Code, tc.daemonWantStatus)
				}
				continue
			}
			wantDaemon := runReq(wrapServerSecurityHeaders(baseMux), tc.method, tc.path, tc.authz, tc.principal, tc.swarmHdr, tc.body)
			assertResponsesIdentical(t, "daemon/"+tc.name, daemonRec, wantDaemon, normTS)
		}

		// Valid POST repair: compare unwrapped extracted mux vs unwrapped baseline oracle on identical separate fixtures.
		fxBase := newReviewFixture(t, "task-parity-post")
		fxExt := newReviewFixture(t, "task-parity-post")
		basePostMux := http.NewServeMux()
		registerBaselineReviewPortRoutes(basePostMux, fxBase.mgr, primaryTok, map[string][]string{principal: {fxBase.swarmID}}, validate)
		extPostMux := http.NewServeMux()
		reviewhttp.Register(extPostMux, reviewhttp.Config{
			Port:              fxExt.mgr.ReviewPort(),
			BearerToken:       primaryTok,
			AllowedPrincipals: map[string][]string{principal: {fxExt.swarmID}},
			ValidateToken:     validate,
		})
		baseReq := fxBase.newRepairRequest(t, "eff-post-parity")
		extReq := fxExt.newRepairRequest(t, "eff-post-parity")
		baseBody, _ := json.Marshal(baseReq)
		extBody, _ := json.Marshal(extReq)

		recBase := runReq(basePostMux, http.MethodPost, "/api/review-port/repairs", "Bearer "+prevTok, principal, "", baseBody)
		recExt := runReq(extPostMux, http.MethodPost, "/api/review-port/repairs", "Bearer "+prevTok, principal, "", extBody)
		if recBase.Code != http.StatusOK || recExt.Code != http.StatusOK {
			t.Fatalf("post parity status base=%d ext=%d", recBase.Code, recExt.Code)
		}
		if !maps.EqualFunc(recExt.Header(), recBase.Header(), slices.Equal) {
			t.Fatalf("post parity headers got=%v want=%v", recExt.Header(), recBase.Header())
		}
		var resBase, resExt evnectere.RepairPendingSlotResult
		if err := json.Unmarshal(recBase.Body.Bytes(), &resBase); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(recExt.Body.Bytes(), &resExt); err != nil {
			t.Fatal(err)
		}
		if resExt.Outcome != resBase.Outcome || resExt.ReviewerID != resBase.ReviewerID || resExt.Epoch != resBase.Epoch {
			t.Fatalf("post parity result got=%+v want=%+v", resExt, resBase)
		}

		// Lookup after repair + digest mismatch conflict on both.
		baseDig, _ := baseReq.CanonicalDigest()
		extDig, _ := extReq.CanonicalDigest()
		lookBase := runReq(basePostMux, http.MethodGet, "/api/review-port/repairs/eff-post-parity?swarm_id="+fxBase.swarmID+"&expected_digest="+baseDig, "Bearer "+primaryTok, principal, "", nil)
		lookExt := runReq(extPostMux, http.MethodGet, "/api/review-port/repairs/eff-post-parity?swarm_id="+fxExt.swarmID+"&expected_digest="+extDig, "Bearer "+primaryTok, principal, "", nil)
		if lookBase.Code != http.StatusOK || lookExt.Code != http.StatusOK {
			t.Fatalf("lookup parity status base=%d ext=%d", lookBase.Code, lookExt.Code)
		}
		confBase := runReq(basePostMux, http.MethodGet, "/api/review-port/repairs/eff-post-parity?swarm_id="+fxBase.swarmID+"&expected_digest=deadbeef", "Bearer "+primaryTok, principal, "", nil)
		confExt := runReq(extPostMux, http.MethodGet, "/api/review-port/repairs/eff-post-parity?swarm_id="+fxExt.swarmID+"&expected_digest=deadbeef", "Bearer "+primaryTok, principal, "", nil)
		assertErrorEnvelope(t, "lookup conflict base", confBase, http.StatusConflict, contract.ErrKindConflict, contract.ReasonReceiptMismatch, false)
		assertErrorEnvelope(t, "lookup conflict ext", confExt, http.StatusConflict, contract.ErrKindConflict, contract.ReasonReceiptMismatch, false)
	})

	// 4. Full daemon keeps its outer gate: single-writer block, fence conflict, per-swarm rate limit (429),
	// concurrent same-key replay, rotated previous token expiry, and idempotent Close that preserves caller's manager.
	t.Run("daemon_outer_gate_fence_budget_and_close", func(t *testing.T) {
		fx := newReviewFixture(t, "task-parity-gate")
		sup, err := server.NewSupervisor(fx.dataDir, true)
		if err != nil {
			t.Fatalf("NewSupervisor: %v", err)
		}
		allowed := map[string][]string{
			principal:                          {fx.swarmID},
			otherPrincipal:                     {"swm-other"},
			server.PrincipalEventumdSupervisor: {fx.swarmID},
		}
		srv := server.New(server.Config{
			DataDir:                     fx.dataDir,
			Token:                       primaryTok,
			PreviousToken:               prevTok,
			PreviousTokenExpiresAt:      time.Now().Add(-1 * time.Second), // expired
			Supervisor:                  sup,
			Swarms:                      fx.mgr,
			ReviewPortAllowedPrincipals: allowed,
		})
		h := srv.Handler()

		// Expired previous token rejected on daemon (401 + no-store + security headers).
		expRec := runReq(h, http.MethodGet, "/api/review-port/capabilities", "Bearer "+prevTok, principal, "", nil)
		assertErrorEnvelope(t, "daemon expired prev", expRec, http.StatusUnauthorized, contract.ErrKindDenied, contract.ReasonUnauthorized, true, primaryTok, prevTok)
		if expRec.Header().Get("X-Content-Type-Options") != "nosniff" || expRec.Header().Get("Referrer-Policy") != "no-referrer" {
			t.Fatalf("daemon expired prev missing security headers: %v", expRec.Header())
		}

		// Supervisor token remains scoped: allowed on capabilities, forbidden on wrong principal, blocked on mutation while inProcess=true.
		supCaps := runReq(h, http.MethodGet, "/api/review-port/capabilities", "Bearer "+sup.CurrentToken(), server.PrincipalEventumdSupervisor, "", nil)
		if supCaps.Code != http.StatusOK {
			t.Fatalf("supervisor capabilities=%d, want 200 (body=%s)", supCaps.Code, supCaps.Body.String())
		}
		supBad := runReq(h, http.MethodGet, "/api/review-port/capabilities", "Bearer "+sup.CurrentToken(), principal, "", nil)
		assertErrorEnvelope(t, "supervisor wrong principal", supBad, http.StatusForbidden, contract.ErrKindDenied, contract.ReasonUnauthorized, true)

		repReq := fx.newRepairRequest(t, "eff-gate-1")
		repBody, _ := json.Marshal(repReq)
		supMut := runReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+sup.CurrentToken(), server.PrincipalEventumdSupervisor, "", repBody)
		assertErrorEnvelope(t, "supervisor in-process mutation", supMut, http.StatusForbidden, contract.ErrKindDenied, contract.ReasonUnauthorized, true)
		if supMut.Header().Get("X-Content-Type-Options") != "nosniff" || supMut.Header().Get("Referrer-Policy") != "no-referrer" {
			t.Fatalf("supervisor mut missing security headers: %v", supMut.Header())
		}
		fx.assertSlotUnchanged(t, "after_supervisor_in_process_refusal")

		// Unknown principal and scope mismatch on daemon POST fail closed with 403 + no-store + security headers + zero mutation.
		for _, tc := range []struct {
			name   string
			caller string
			reason contract.ReasonCode
		}{
			{"unknown", "unlisted", contract.ReasonUnauthorized},
			{"scope_mismatch", otherPrincipal, contract.ReasonAudienceMismatch},
		} {
			rec := runReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+primaryTok, tc.caller, "", repBody)
			assertErrorEnvelope(t, "daemon post "+tc.name, rec, http.StatusForbidden, contract.ErrKindDenied, tc.reason, true)
			if rec.Header().Get("X-Content-Type-Options") != "nosniff" || rec.Header().Get("Referrer-Policy") != "no-referrer" {
				t.Fatalf("daemon post %s missing security headers: %v", tc.name, rec.Header())
			}
			fx.assertSlotUnchanged(t, "after_daemon_post_"+tc.name)
		}

		// Concurrent same-key replay on daemon (4 goroutines) applies once (epoch 1 -> 2).
		const workers = 4
		var wg sync.WaitGroup
		recs := make([]*httptest.ResponseRecorder, workers)
		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				recs[idx] = runReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+primaryTok, principal, "", repBody)
			}(i)
		}
		wg.Wait()
		for i, rec := range recs {
			if rec.Code != http.StatusOK {
				t.Fatalf("daemon replay[%d] status=%d body=%s", i, rec.Code, rec.Body.String())
			}
			var res evnectere.RepairPendingSlotResult
			if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
				t.Fatal(err)
			}
			if res.Outcome != evnectere.RepairApplied || res.ReviewerID != fx.replWitness || res.Epoch != 2 {
				t.Fatalf("daemon replay[%d] = %+v, want applied/%s/epoch=2", i, res, fx.replWitness)
			}
		}

		// Same effect_key with different canonical digest hits outer fence 409 conflict.
		conflictReq := repReq
		conflictReq.ReasonRef = "altered_reason"
		conflictBody, _ := json.Marshal(conflictReq)
		confRec := runReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+primaryTok, principal, "", conflictBody)
		assertErrorEnvelope(t, "daemon fence conflict", confRec, http.StatusConflict, contract.ErrKindConflict, contract.ReasonReceiptMismatch, true)

		// Per-swarm rate limit (2/min): 2nd distinct key consumes remaining token, 3rd returns 429.
		req2 := fx.newRepairRequest(t, "eff-gate-2")
		body2, _ := json.Marshal(req2)
		rec2 := runReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+primaryTok, principal, "", body2)
		if rec2.Code == http.StatusTooManyRequests {
			t.Fatalf("2nd distinct key unexpectedly rate-limited (body=%s)", rec2.Body.String())
		}
		req3 := fx.newRepairRequest(t, "eff-gate-3")
		body3, _ := json.Marshal(req3)
		rec3 := runReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+primaryTok, principal, "", body3)
		assertErrorEnvelope(t, "daemon rate limit", rec3, http.StatusTooManyRequests, contract.ErrKindTransient, contract.ReasonDispatchUnknown, true)

		// Idempotent Close does not close the caller's swarm.Manager.
		srv.Close()
		srv.Close()
		if _, err := fx.mgr.ReviewPort().ReviewCapabilities(t.Context()); err != nil {
			t.Fatalf("srv.Close closed caller's swarm.Manager: %v", err)
		}
	})
}
