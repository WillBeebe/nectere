package turnloopapi_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	evcontract "github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
)

func TestR02_ReviewHostGuardLifecycleAndIsolation(t *testing.T) {
	ctx := t.Context()
	const tok = "tok-r02-host"
	const principal = "ada-adapter"

	doReq := func(h http.Handler, method, target, authz, caller string, body []byte) *httptest.ResponseRecorder {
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
		if caller != "" {
			r.Header.Set(evnectere.HeaderReviewPrincipal, caller)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		return rec
	}

	t.Run("routes_fence_budget_strict_json_live_clear_and_restart", func(t *testing.T) {
		dir := t.TempDir()
		host, err := turnloopapi.OpenReviewHost(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = host.Close() }()

		sw, err := host.InitLocalSwarm(ctx, "R02 Host", "Verify guarded review-only handler")
		if err != nil {
			t.Fatal(err)
		}
		slot, err := host.CreateRepairableSlot(ctx, sw.SwarmID, "task-r02", "deliv", "worker_exited")
		if err != nil {
			t.Fatal(err)
		}

		allow := map[string][]string{principal: {sw.SwarmID}}
		h, closeH, err := host.NewHTTPHandler(tok, allow)
		if err != nil {
			t.Fatal(err)
		}
		defer closeH()

		// Unrelated routes (including watch and MCP) return 404 with security headers.
		for _, tc := range []struct{ method, path string }{
			{http.MethodGet, "/api/voice-demo/config"},
			{http.MethodGet, "/api/swarms"},
			{http.MethodGet, "/api/watch/swarms"},
			{http.MethodPost, "/api/mcp/call"},
			{http.MethodGet, "/voice"},
			{http.MethodGet, "/"},
		} {
			rec := doReq(h, tc.method, tc.path, "Bearer "+tok, principal, nil)
			if rec.Code != http.StatusNotFound {
				t.Fatalf("%s %s = %d, want 404", tc.method, tc.path, rec.Code)
			}
			if rec.Header().Get("X-Content-Type-Options") != "nosniff" || rec.Header().Get("Referrer-Policy") != "no-referrer" {
				t.Fatalf("%s %s missing security headers: %v", tc.method, tc.path, rec.Header())
			}
		}

		// Wrong methods on the 5 routes return 405 on the dedicated review-only mux.
		for _, tc := range []struct{ method, path string }{
			{http.MethodPost, "/api/review-port/capabilities"},
			{http.MethodGet, "/api/review-port/repairs"},
			{http.MethodPost, "/api/review-port/repairs/eff-1"},
		} {
			rec := doReq(h, tc.method, tc.path, "Bearer "+tok, principal, nil)
			if rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("wrong method %s %s = %d, want 405", tc.method, tc.path, rec.Code)
			}
		}

		// Strict JSON decoding rejects empty, unknown field, duplicate key, and trailing data with 400.
		for _, raw := range [][]byte{
			{},
			[]byte(`{"unknown_field":1}`),
			[]byte(`{"effect_key":"a","effect_key":"b"}`),
			[]byte(`{} {}`),
		} {
			rec := doReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+tok, principal, raw)
			if rec.Code != http.StatusBadRequest || rec.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("strict json %q status=%d cc=%q, want 400 no-store", string(raw), rec.Code, rec.Header().Get("Cache-Control"))
			}
		}

		// Empty bearer token fails closed with 401.
		emptyTokH, closeEmptyTok, err := host.NewHTTPHandler("", allow)
		if err != nil {
			t.Fatal(err)
		}
		defer closeEmptyTok()
		if rec := doReq(emptyTokH, http.MethodGet, "/api/review-port/capabilities", "Bearer anything", principal, nil); rec.Code != http.StatusUnauthorized {
			t.Fatalf("empty bearer token handler status=%d, want 401", rec.Code)
		}

		// 4-way concurrent same-key replay coalesces to 200 via shared EffectStore fence (1 epoch advance).
		repReq, err := evnectere.NewRepairPendingSlotRequest(
			"eff-r02-1", slot.Subject, slot.Slot, slot.Epoch, slot.CurrentAssignment.AssignmentID, "worker_exited",
		)
		if err != nil {
			t.Fatal(err)
		}
		repReq.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
		repBody, err := json.Marshal(repReq)
		if err != nil {
			t.Fatal(err)
		}

		const workers = 4
		var wg sync.WaitGroup
		recs := make([]*httptest.ResponseRecorder, workers)
		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				recs[idx] = doReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+tok, principal, repBody)
			}(i)
		}
		wg.Wait()
		for i, rec := range recs {
			if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("concurrent replay[%d] status=%d cc=%q body=%s", i, rec.Code, rec.Header().Get("Cache-Control"), rec.Body.String())
			}
			var res evnectere.RepairPendingSlotResult
			if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
				t.Fatal(err)
			}
			if res.Outcome != evnectere.RepairApplied || res.ReviewerID != sw.ReplacementWitness || res.Epoch != 2 {
				t.Fatalf("concurrent replay[%d] = %+v, want applied/%s/epoch=2", i, res, sw.ReplacementWitness)
			}
		}

		// Same effect_key with different digest -> 409 conflict.
		confReq := repReq
		confReq.ReasonRef = "altered"
		confBody, _ := json.Marshal(confReq)
		if rec := doReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+tok, principal, confBody); rec.Code != http.StatusConflict {
			t.Fatalf("fence conflict status=%d, want 409 (body=%s)", rec.Code, rec.Body.String())
		}

		// Per-swarm 2/min rate limit: 2nd distinct key admitted, 3rd returns 429.
		req2, _ := evnectere.NewRepairPendingSlotRequest("eff-r02-2", slot.Subject, slot.Slot, slot.Epoch, slot.CurrentAssignment.AssignmentID, "worker_exited")
		req2.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
		body2, _ := json.Marshal(req2)
		if rec := doReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+tok, principal, body2); rec.Code == http.StatusTooManyRequests {
			t.Fatalf("2nd distinct key unexpectedly 429: %s", rec.Body.String())
		}
		req3, _ := evnectere.NewRepairPendingSlotRequest("eff-r02-3", slot.Subject, slot.Slot, slot.Epoch, slot.CurrentAssignment.AssignmentID, "worker_exited")
		req3.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
		body3, _ := json.Marshal(req3)
		if rec := doReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+tok, principal, body3); rec.Code != http.StatusTooManyRequests {
			t.Fatalf("3rd distinct key status=%d, want 429 (body=%s)", rec.Code, rec.Body.String())
		}

		// Verify watch_effects.json persisted in host dataDir and survives ReviewHost restart.
		if _, err := os.Stat(filepath.Join(dir, "watch_effects.json")); err != nil {
			t.Fatalf("expected durable watch_effects.json in dataDir: %v", err)
		}

		// Synchronous clear of caller's allowlist fails closed on both GET and POST (403 no-store).
		clear(allow)
		for _, tc := range []struct {
			method, path string
			body         []byte
		}{
			{http.MethodGet, "/api/review-port/capabilities", nil},
			{http.MethodPost, "/api/review-port/repairs", repBody},
		} {
			rec := doReq(h, tc.method, tc.path, "Bearer "+tok, principal, tc.body)
			if rec.Code != http.StatusForbidden || rec.Header().Get("Cache-Control") != "no-store" ||
				!strings.Contains(rec.Body.String(), "review port principal allowlist not configured") {
				t.Fatalf("cleared allowlist %s %s status=%d cc=%q body=%s", tc.method, tc.path, rec.Code, rec.Header().Get("Cache-Control"), rec.Body.String())
			}
		}

		closeH()
		if err := host.Close(); err != nil {
			t.Fatal(err)
		}
		host2, err := turnloopapi.OpenReviewHost(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = host2.Close() }()
		h2, closeH2, err := host2.NewHTTPHandler(tok, map[string][]string{principal: {sw.SwarmID}})
		if err != nil {
			t.Fatal(err)
		}
		defer closeH2()
		// Replay after restart hits durable fence and returns 200 applied epoch=2 without re-mutating.
		replayRec := doReq(h2, http.MethodPost, "/api/review-port/repairs", "Bearer "+tok, principal, repBody)
		if replayRec.Code != http.StatusOK {
			t.Fatalf("post-restart replay status=%d body=%s", replayRec.Code, replayRec.Body.String())
		}
		var replayRes evnectere.RepairPendingSlotResult
		if err := json.Unmarshal(replayRec.Body.Bytes(), &replayRes); err != nil || replayRes.Epoch != 2 || replayRes.Outcome != evnectere.RepairApplied {
			t.Fatalf("post-restart replay res=%+v err=%v", replayRes, err)
		}
	})

	t.Run("idempotent_close_and_manager_isolation", func(t *testing.T) {
		host, err := turnloopapi.OpenReviewHost(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		sw, err := host.InitLocalSwarm(ctx, "R02 Close", "Verify idempotent close isolation")
		if err != nil {
			_ = host.Close()
			t.Fatal(err)
		}
		allow := map[string][]string{principal: {sw.SwarmID}}
		h1, close1, err := host.NewHTTPHandler(tok, allow)
		if err != nil {
			_ = host.Close()
			t.Fatal(err)
		}
		h2, close2, err := host.NewHTTPHandler(tok, allow)
		if err != nil {
			close1()
			_ = host.Close()
			t.Fatal(err)
		}

		// Close handler 1 twice (idempotent); h1 fails closed with 503, while h2 and host.ReviewPort() remain healthy.
		close1()
		close1()
		rec1 := doReq(h1, http.MethodGet, "/api/review-port/capabilities", "Bearer "+tok, principal, nil)
		if rec1.Code != http.StatusServiceUnavailable || rec1.Header().Get("Cache-Control") != "no-store" ||
			rec1.Header().Get("X-Content-Type-Options") != "nosniff" || rec1.Header().Get("Referrer-Policy") != "no-referrer" {
			t.Fatalf("closed h1 status=%d headers=%v body=%s", rec1.Code, rec1.Header(), rec1.Body.String())
		}
		var env struct {
			Kind   evcontract.ErrorKind  `json:"kind"`
			Reason evcontract.ReasonCode `json:"reason"`
		}
		if err := json.Unmarshal(rec1.Body.Bytes(), &env); err != nil || env.Kind != evcontract.ErrKindTransient || env.Reason != evcontract.ReasonDispatchUnknown {
			t.Fatalf("closed h1 envelope=%+v err=%v", env, err)
		}
		if rec2 := doReq(h2, http.MethodGet, "/api/review-port/capabilities", "Bearer "+tok, principal, nil); rec2.Code != http.StatusOK {
			t.Fatalf("h2 after close1 status=%d, want 200", rec2.Code)
		}
		if _, err := host.ReviewPort().ReviewCapabilities(ctx); err != nil {
			t.Fatalf("host.ReviewPort() failed after close1: %v", err)
		}

		// Closing host twice is idempotent and closes h2; calling close2 afterwards stays safe.
		if err := host.Close(); err != nil {
			t.Fatal(err)
		}
		if err := host.Close(); err != nil {
			t.Fatal(err)
		}
		close2()
		if rec2 := doReq(h2, http.MethodGet, "/api/review-port/capabilities", "Bearer "+tok, principal, nil); rec2.Code != http.StatusServiceUnavailable {
			t.Fatalf("h2 after host.Close status=%d, want 503", rec2.Code)
		}
		if _, _, err := host.NewHTTPHandler(tok, allow); err == nil {
			t.Fatalf("NewHTTPHandler after host.Close must fail")
		}
	})

	t.Run("corrupted_and_pending_ledger_fail_closed", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			seedLedger func(canonDig string) []byte
			wantStatus int
		}{
			{
				name: "corrupt_json",
				seedLedger: func(string) []byte {
					return []byte(`{"version":1,"records":{corrupt`)
				},
				wantStatus: http.StatusInternalServerError,
			},
			{
				name: "durable_pending",
				seedLedger: func(canonDig string) []byte {
					b, _ := json.Marshal(map[string]any{
						"version": 1,
						"records": map[string]any{
							"rp:eff-pend-1": map[string]any{
								"effect_key":       "rp:eff-pend-1",
								"route":            "review_repair",
								"canonical_digest": canonDig,
								"pending":          true,
							},
						},
					})
					return b
				},
				wantStatus: http.StatusConflict,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				host, err := turnloopapi.OpenReviewHost(dir)
				if err != nil {
					t.Fatal(err)
				}
				sw, err := host.InitLocalSwarm(ctx, "R02 "+tc.name, "Verify fail-closed ledger")
				if err != nil {
					_ = host.Close()
					t.Fatal(err)
				}
				slot, err := host.CreateRepairableSlot(ctx, sw.SwarmID, "task-"+tc.name, "d", "worker_exited")
				if err != nil {
					_ = host.Close()
					t.Fatal(err)
				}
				repReq, err := evnectere.NewRepairPendingSlotRequest("eff-pend-1", slot.Subject, slot.Slot, slot.Epoch, slot.CurrentAssignment.AssignmentID, "worker_exited")
				if err != nil {
					_ = host.Close()
					t.Fatal(err)
				}
				repReq.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
				repReq.Scope.CallerPrincipal = principal
				repReq.RequestedBy = principal
				canonDig, err := repReq.CanonicalDigest()
				if err != nil {
					_ = host.Close()
					t.Fatal(err)
				}
				ledgerPath := filepath.Join(dir, "watch_effects.json")
				seed := tc.seedLedger(canonDig)
				if err := os.WriteFile(ledgerPath, seed, 0o600); err != nil {
					_ = host.Close()
					t.Fatal(err)
				}
				h, closeH, err := host.NewHTTPHandler(tok, map[string][]string{principal: {sw.SwarmID}})
				if err != nil {
					_ = host.Close()
					t.Fatal(err)
				}
				defer func() {
					closeH()
					_ = host.Close()
				}()

				repBody, _ := json.Marshal(repReq)
				rec := doReq(h, http.MethodPost, "/api/review-port/repairs", "Bearer "+tok, principal, repBody)
				if rec.Code != tc.wantStatus {
					t.Fatalf("%s status=%d, want %d (body=%s)", tc.name, rec.Code, tc.wantStatus, rec.Body.String())
				}
				// Verify slot remained untouched at epoch 1 and ledger was not overwritten.
				snap, err := host.ReviewPort().SnapshotReviews(ctx, evnectere.ReviewScope{SwarmID: sw.SwarmID})
				if err != nil {
					t.Fatal(err)
				}
				for _, sl := range snap.Slots {
					if sl.Slot == slot.Slot && sl.Epoch != 1 {
						t.Fatalf("%s mutated slot epoch to %d", tc.name, sl.Epoch)
					}
				}
				if tc.name == "corrupt_json" {
					after, err := os.ReadFile(ledgerPath)
					if err != nil || !bytes.Equal(after, seed) {
						t.Fatalf("corrupt ledger overwritten: err=%v after=%q", err, string(after))
					}
				}
			})
		}
	})

	t.Run("sibling_handlers_share_effect_store_and_keep_auth_close_independent", func(t *testing.T) {
		const (
			tokA           = "tok-r02-sibling-a"
			tokB           = "tok-r02-sibling-b"
			principalOnlyA = "ada-adapter-only-a"
			key1           = "eff-sib-k1"
			key2           = "eff-sib-k2"
			key3           = "eff-sib-k3"
			key4           = "eff-sib-k4"
		)
		dir := t.TempDir()
		host, err := turnloopapi.OpenReviewHost(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = host.Close() }()

		sw, err := host.InitLocalSwarm(ctx, "R02 Sibling", "Verify shared EffectStore across sibling handlers")
		if err != nil {
			t.Fatal(err)
		}
		slot1, err := host.CreateRepairableSlot(ctx, sw.SwarmID, "task-sib-1", "deliv-1", "worker_exited")
		if err != nil {
			t.Fatal(err)
		}
		slot2, err := host.CreateRepairableSlot(ctx, sw.SwarmID, "task-sib-2", "deliv-2", "worker_exited")
		if err != nil {
			t.Fatal(err)
		}

		// Create sibling handlers A and B before any repairs with distinct tokens and allowlists.
		allowA := map[string][]string{
			principal:      {sw.SwarmID},
			principalOnlyA: {sw.SwarmID},
		}
		allowB := map[string][]string{
			principal: {sw.SwarmID},
		}
		hA, closeA, err := host.NewHTTPHandler(tokA, allowA)
		if err != nil {
			t.Fatal(err)
		}
		defer closeA()
		hB, closeB, err := host.NewHTTPHandler(tokB, allowB)
		if err != nil {
			t.Fatal(err)
		}
		defer closeB()

		// Auth tokens and allowlists remain strictly independent per handler.
		if rec := doReq(hB, http.MethodGet, "/api/review-port/capabilities", "Bearer "+tokA, principal, nil); rec.Code != http.StatusUnauthorized {
			t.Fatalf("tokA on hB status=%d, want 401", rec.Code)
		}
		if rec := doReq(hA, http.MethodGet, "/api/review-port/capabilities", "Bearer "+tokB, principal, nil); rec.Code != http.StatusUnauthorized {
			t.Fatalf("tokB on hA status=%d, want 401", rec.Code)
		}
		if rec := doReq(hA, http.MethodGet, "/api/review-port/capabilities", "Bearer "+tokA, principalOnlyA, nil); rec.Code != http.StatusOK {
			t.Fatalf("principalOnlyA on hA status=%d, want 200", rec.Code)
		}
		if rec := doReq(hB, http.MethodGet, "/api/review-port/capabilities", "Bearer "+tokB, principalOnlyA, nil); rec.Code != http.StatusForbidden {
			t.Fatalf("principalOnlyA on hB status=%d, want 403", rec.Code)
		}

		makeRepairBody := func(key string, sl evnectere.ReviewSlotProjection, reasonRef string) []byte {
			t.Helper()
			req, err := evnectere.NewRepairPendingSlotRequest(key, sl.Subject, sl.Slot, sl.Epoch, sl.CurrentAssignment.AssignmentID, reasonRef)
			if err != nil {
				t.Fatal(err)
			}
			req.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
			b, err := json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			return b
		}
		body1 := makeRepairBody(key1, slot1, "worker_exited")
		body2 := makeRepairBody(key2, slot2, "worker_exited")
		body1Conflict := makeRepairBody(key1, slot1, "altered-reason")
		body2Conflict := makeRepairBody(key2, slot2, "altered-reason")
		body3 := makeRepairBody(key3, slot1, "worker_exited")
		body4 := makeRepairBody(key4, slot2, "worker_exited")

		assertApplied := func(label string, rec *httptest.ResponseRecorder) {
			t.Helper()
			if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("%s status=%d cc=%q body=%s", label, rec.Code, rec.Header().Get("Cache-Control"), rec.Body.String())
			}
			var res evnectere.RepairPendingSlotResult
			if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
				t.Fatalf("%s unmarshal: %v", label, err)
			}
			if res.Outcome != evnectere.RepairApplied || res.ReviewerID != sw.ReplacementWitness || res.Epoch != 2 {
				t.Fatalf("%s = %+v, want applied/%s/epoch=2", label, res, sw.ReplacementWitness)
			}
		}

		// Commit K1 via A, then K2 via B (sequentially).
		assertApplied("K1 via hA", doReq(hA, http.MethodPost, "/api/review-port/repairs", "Bearer "+tokA, principal, body1))
		assertApplied("K2 via hB", doReq(hB, http.MethodPost, "/api/review-port/repairs", "Bearer "+tokB, principal, body2))

		// Shared per-swarm 2/min budget rejects a 3rd/4th distinct key on either sibling handler.
		if rec := doReq(hA, http.MethodPost, "/api/review-port/repairs", "Bearer "+tokA, principal, body3); rec.Code != http.StatusTooManyRequests || rec.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("K3 via hA status=%d cc=%q body=%s, want 429 no-store", rec.Code, rec.Header().Get("Cache-Control"), rec.Body.String())
		}
		if rec := doReq(hB, http.MethodPost, "/api/review-port/repairs", "Bearer "+tokB, principal, body4); rec.Code != http.StatusTooManyRequests || rec.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("K4 via hB status=%d cc=%q body=%s, want 429 no-store", rec.Code, rec.Header().Get("Cache-Control"), rec.Body.String())
		}

		// Cross-handler replay still succeeds after budget exhaustion, and altered digests return 409.
		assertApplied("replay K1 via hB", doReq(hB, http.MethodPost, "/api/review-port/repairs", "Bearer "+tokB, principal, body1))
		assertApplied("replay K2 via hA", doReq(hA, http.MethodPost, "/api/review-port/repairs", "Bearer "+tokA, principal, body2))
		if rec := doReq(hB, http.MethodPost, "/api/review-port/repairs", "Bearer "+tokB, principal, body1Conflict); rec.Code != http.StatusConflict {
			t.Fatalf("conflict K1 via hB status=%d, want 409 (body=%s)", rec.Code, rec.Body.String())
		}
		if rec := doReq(hA, http.MethodPost, "/api/review-port/repairs", "Bearer "+tokA, principal, body2Conflict); rec.Code != http.StatusConflict {
			t.Fatalf("conflict K2 via hA status=%d, want 409 (body=%s)", rec.Code, rec.Body.String())
		}

		// Clearing allowA and closing hA twice leaves hB and host.ReviewPort() operational.
		clear(allowA)
		if rec := doReq(hB, http.MethodGet, "/api/review-port/capabilities", "Bearer "+tokB, principal, nil); rec.Code != http.StatusOK {
			t.Fatalf("hB after clear(allowA) status=%d, want 200", rec.Code)
		}
		closeA()
		closeA()
		if rec := doReq(hA, http.MethodGet, "/api/review-port/capabilities", "Bearer "+tokA, principal, nil); rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("hA after closeA status=%d, want 503", rec.Code)
		}
		assertApplied("replay K1 via hB after closeA", doReq(hB, http.MethodPost, "/api/review-port/repairs", "Bearer "+tokB, principal, body1))

		// Verify watch_effects.json retains both K1 and K2 (and neither rate-limited key) after close & reopen.
		closeB()
		if err := host.Close(); err != nil {
			t.Fatal(err)
		}
		rawLedger, err := os.ReadFile(filepath.Join(dir, "watch_effects.json"))
		if err != nil {
			t.Fatalf("read watch_effects.json: %v", err)
		}
		var disk struct {
			Version int `json:"version"`
			Records map[string]struct {
				Pending bool `json:"pending"`
				Status  int  `json:"status"`
			} `json:"records"`
		}
		if err := json.Unmarshal(rawLedger, &disk); err != nil {
			t.Fatalf("unmarshal watch_effects.json: %v", err)
		}
		for _, k := range []string{"rp:" + key1, "rp:" + key2} {
			rec, ok := disk.Records[k]
			if !ok || rec.Pending || rec.Status != http.StatusOK {
				t.Fatalf("ledger missing or uncommitted key %q: ok=%v rec=%+v keys=%v", k, ok, rec, disk.Records)
			}
		}
		for _, k := range []string{"rp:" + key3, "rp:" + key4} {
			if _, ok := disk.Records[k]; ok {
				t.Fatalf("rate-limited key %q must not appear in ledger", k)
			}
		}

		host2, err := turnloopapi.OpenReviewHost(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = host2.Close() }()
		hC, closeC, err := host2.NewHTTPHandler(tok, map[string][]string{principal: {sw.SwarmID}})
		if err != nil {
			t.Fatal(err)
		}
		defer closeC()
		assertApplied("post-reopen K1", doReq(hC, http.MethodPost, "/api/review-port/repairs", "Bearer "+tok, principal, body1))
		assertApplied("post-reopen K2", doReq(hC, http.MethodPost, "/api/review-port/repairs", "Bearer "+tok, principal, body2))
		if rec := doReq(hC, http.MethodPost, "/api/review-port/repairs", "Bearer "+tok, principal, body1Conflict); rec.Code != http.StatusConflict {
			t.Fatalf("post-reopen conflict K1 status=%d, want 409 (body=%s)", rec.Code, rec.Body.String())
		}
		if rec := doReq(hC, http.MethodPost, "/api/review-port/repairs", "Bearer "+tok, principal, body2Conflict); rec.Code != http.StatusConflict {
			t.Fatalf("post-reopen conflict K2 status=%d, want 409 (body=%s)", rec.Code, rec.Body.String())
		}
	})

	t.Run("sibling_handlers_concurrent_same_key_replay", func(t *testing.T) {
		const (
			tokA = "tok-r02-conc-a"
			tokB = "tok-r02-conc-b"
		)
		dir := t.TempDir()
		host, err := turnloopapi.OpenReviewHost(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = host.Close() }()

		sw, err := host.InitLocalSwarm(ctx, "R02 Sibling Conc", "Verify concurrent replay coalescing across sibling handlers")
		if err != nil {
			t.Fatal(err)
		}
		slot, err := host.CreateRepairableSlot(ctx, sw.SwarmID, "task-conc-1", "deliv-c1", "worker_exited")
		if err != nil {
			t.Fatal(err)
		}
		slot2, err := host.CreateRepairableSlot(ctx, sw.SwarmID, "task-conc-2", "deliv-c2", "worker_exited")
		if err != nil {
			t.Fatal(err)
		}

		// Create sibling handlers A and B concurrently to exercise single EffectStore initialization under h.mu.
		var (
			hA, hB         http.Handler
			closeA, closeB func()
			errA, errB     error
			initStart      = make(chan struct{})
			initWG         sync.WaitGroup
		)
		initWG.Add(2)
		go func() {
			defer initWG.Done()
			<-initStart
			hA, closeA, errA = host.NewHTTPHandler(tokA, map[string][]string{principal: {sw.SwarmID}})
		}()
		go func() {
			defer initWG.Done()
			<-initStart
			hB, closeB, errB = host.NewHTTPHandler(tokB, map[string][]string{principal: {sw.SwarmID}})
		}()
		close(initStart)
		initWG.Wait()
		if errA != nil || errB != nil {
			t.Fatalf("concurrent NewHTTPHandler errors: errA=%v errB=%v", errA, errB)
		}
		defer closeA()
		defer closeB()

		repReq, err := evnectere.NewRepairPendingSlotRequest("eff-sib-conc-1", slot.Subject, slot.Slot, slot.Epoch, slot.CurrentAssignment.AssignmentID, "worker_exited")
		if err != nil {
			t.Fatal(err)
		}
		repReq.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
		repBody, err := json.Marshal(repReq)
		if err != nil {
			t.Fatal(err)
		}

		const workers = 8
		recs := make([]*httptest.ResponseRecorder, workers)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				if idx%2 == 0 {
					recs[idx] = doReq(hA, http.MethodPost, "/api/review-port/repairs", "Bearer "+tokA, principal, repBody)
				} else {
					recs[idx] = doReq(hB, http.MethodPost, "/api/review-port/repairs", "Bearer "+tokB, principal, repBody)
				}
			}(i)
		}
		close(start)
		wg.Wait()

		for i, rec := range recs {
			if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("concurrent sibling replay[%d] status=%d cc=%q body=%s", i, rec.Code, rec.Header().Get("Cache-Control"), rec.Body.String())
			}
			var res evnectere.RepairPendingSlotResult
			if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
				t.Fatalf("concurrent sibling replay[%d] unmarshal: %v", i, err)
			}
			if res.Outcome != evnectere.RepairApplied || res.ReviewerID != sw.ReplacementWitness || res.Epoch != 2 {
				t.Fatalf("concurrent sibling replay[%d] = %+v, want applied/%s/epoch=2", i, res, sw.ReplacementWitness)
			}
		}

		// Coalesced replay consumed only 1 of the 2 per-swarm tokens: a 2nd key on hB succeeds, 3rd on hA returns 429.
		req2, _ := evnectere.NewRepairPendingSlotRequest("eff-sib-conc-2", slot2.Subject, slot2.Slot, slot2.Epoch, slot2.CurrentAssignment.AssignmentID, "worker_exited")
		req2.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
		body2, _ := json.Marshal(req2)
		if rec := doReq(hB, http.MethodPost, "/api/review-port/repairs", "Bearer "+tokB, principal, body2); rec.Code != http.StatusOK {
			t.Fatalf("2nd distinct key via hB after coalesced replay status=%d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		req3, _ := evnectere.NewRepairPendingSlotRequest("eff-sib-conc-3", slot.Subject, slot.Slot, slot.Epoch, slot.CurrentAssignment.AssignmentID, "worker_exited")
		req3.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
		body3, _ := json.Marshal(req3)
		if rec := doReq(hA, http.MethodPost, "/api/review-port/repairs", "Bearer "+tokA, principal, body3); rec.Code != http.StatusTooManyRequests {
			t.Fatalf("3rd distinct key via hA after coalesced replay status=%d, want 429 (body=%s)", rec.Code, rec.Body.String())
		}
	})
}
