package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/impact"
)

func newLocalImpactReq(method, target, token string) *http.Request {
	req := httptest.NewRequest(method, target, nil)
	req.RemoteAddr = "127.0.0.1:4242"
	req.Host = "127.0.0.1:8080"
	if token != "" {
		req.Header.Set("X-Sidecar-Token", token)
	}
	return req
}

func assertNoImpactLeaks(t *testing.T, body, token string) {
	t.Helper()
	for _, needle := range []string{token, ".db", "sqlite", "/tmp/", "/home/", "runtime."} {
		if needle != "" && strings.Contains(body, needle) {
			t.Fatalf("response leaked internal token or path %q in %q", needle, body)
		}
	}
}

func TestMemoriaImpact_UnwiredClearedAndNilServer503(t *testing.T) {
	const token = "impact-secret-token"
	srv := New(Config{Token: token, DataDir: t.TempDir()})
	defer srv.Close()
	handler := srv.Handler()

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, newLocalImpactReq(http.MethodGet, "/api/memoria/impact", token))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("unwired status = %d, want 503: %s", rec.Code, rec.Body.String())
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", cc)
	}
	assertNoImpactLeaks(t, rec.Body.String(), token)
	var errResp map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil || errResp["error"] != "memoria impact unavailable" {
		t.Fatalf("unexpected 503 body: %q (%v)", rec.Body.String(), err)
	}

	imp := impact.New(time.Unix(1700000000, 0).UTC())
	srv.SetImpactRecorder(imp)

	recOK := httptest.NewRecorder()
	handler.ServeHTTP(recOK, newLocalImpactReq(http.MethodGet, "/api/memoria/impact", token))
	if recOK.Code != http.StatusOK {
		t.Fatalf("wired status = %d, want 200: %s", recOK.Code, recOK.Body.String())
	}

	srv.SetImpactRecorder(nil)
	recCleared := httptest.NewRecorder()
	handler.ServeHTTP(recCleared, newLocalImpactReq(http.MethodGet, "/api/memoria/impact", token))
	if recCleared.Code != http.StatusServiceUnavailable {
		t.Fatalf("cleared status = %d, want 503: %s", recCleared.Code, recCleared.Body.String())
	}

	var nilSrv *Server
	recNilGet := httptest.NewRecorder()
	nilSrv.handleMemoriaImpact(recNilGet, newLocalImpactReq(http.MethodGet, "/api/memoria/impact", token))
	if recNilGet.Code != http.StatusServiceUnavailable {
		t.Fatalf("nil server GET status = %d, want 503", recNilGet.Code)
	}

	recNilHead := httptest.NewRecorder()
	nilSrv.handleMemoriaImpact(recNilHead, newLocalImpactReq(http.MethodHead, "/api/memoria/impact", token))
	if recNilHead.Code != http.StatusServiceUnavailable || recNilHead.Body.Len() != 0 {
		t.Fatalf("nil server HEAD = (%d, %q), want (503, empty)", recNilHead.Code, recNilHead.Body.String())
	}
}

func TestMemoriaImpact_LocalAuthMatrix(t *testing.T) {
	const token = "impact-auth-token"
	srv := New(Config{Token: token, DataDir: t.TempDir()})
	defer srv.Close()
	imp := impact.New(time.Unix(1700000000, 0).UTC())
	srv.setImpactRecorderWithClock(imp, func() time.Time { return time.Unix(1700000010, 0).UTC() })
	handler := srv.Handler()

	cases := []struct {
		name   string
		setup  func() *http.Request
		status int
	}{
		{
			name:   "missing token",
			setup:  func() *http.Request { return newLocalImpactReq(http.MethodGet, "/api/memoria/impact", "") },
			status: http.StatusUnauthorized,
		},
		{
			name:   "wrong token",
			setup:  func() *http.Request { return newLocalImpactReq(http.MethodGet, "/api/memoria/impact", "wrong") },
			status: http.StatusUnauthorized,
		},
		{
			name:   "query token rejected",
			setup:  func() *http.Request { return newLocalImpactReq(http.MethodGet, "/api/memoria/impact?token="+token, "") },
			status: http.StatusUnauthorized,
		},
		{
			name: "bearer token rejected",
			setup: func() *http.Request {
				req := newLocalImpactReq(http.MethodGet, "/api/memoria/impact", "")
				req.Header.Set("Authorization", "Bearer "+token)
				return req
			},
			status: http.StatusUnauthorized,
		},
		{
			name: "duplicate token header rejected",
			setup: func() *http.Request {
				req := newLocalImpactReq(http.MethodGet, "/api/memoria/impact", token)
				req.Header.Add("X-Sidecar-Token", token)
				return req
			},
			status: http.StatusUnauthorized,
		},
		{
			name: "member header forbidden",
			setup: func() *http.Request {
				req := newLocalImpactReq(http.MethodGet, "/api/memoria/impact", token)
				req.Header.Set("X-Nectere-Member", "worker-1")
				return req
			},
			status: http.StatusForbidden,
		},
		{
			name: "non-loopback remote addr forbidden",
			setup: func() *http.Request {
				req := newLocalImpactReq(http.MethodGet, "/api/memoria/impact", token)
				req.RemoteAddr = "198.51.100.10:4242"
				return req
			},
			status: http.StatusForbidden,
		},
		{
			name: "cross-site fetch forbidden",
			setup: func() *http.Request {
				req := newLocalImpactReq(http.MethodGet, "/api/memoria/impact", token)
				req.Header.Set("Sec-Fetch-Site", "cross-site")
				return req
			},
			status: http.StatusForbidden,
		},
		{
			name: "evil origin forbidden",
			setup: func() *http.Request {
				req := newLocalImpactReq(http.MethodGet, "/api/memoria/impact", token)
				req.Header.Set("Origin", "https://evil.example")
				return req
			},
			status: http.StatusForbidden,
		},
		{
			name: "mismatched loopback port origin forbidden",
			setup: func() *http.Request {
				req := newLocalImpactReq(http.MethodGet, "/api/memoria/impact", token)
				req.Header.Set("Origin", "http://127.0.0.1:9999")
				return req
			},
			status: http.StatusForbidden,
		},
		{
			name: "matching loopback IPv4 origin allowed",
			setup: func() *http.Request {
				req := newLocalImpactReq(http.MethodGet, "/api/memoria/impact", token)
				req.Header.Set("Origin", "http://127.0.0.1:8080")
				return req
			},
			status: http.StatusOK,
		},
		{
			name: "matching loopback IPv6 allowed",
			setup: func() *http.Request {
				req := newLocalImpactReq(http.MethodGet, "/api/memoria/impact", token)
				req.RemoteAddr = "[::1]:4242"
				req.Host = "[::1]:8080"
				req.Header.Set("Origin", "http://[::1]:8080")
				return req
			},
			status: http.StatusOK,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, tc.setup())
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.status, rec.Body.String())
			}
			assertNoImpactLeaks(t, rec.Body.String(), token)
		})
	}
}

func TestMemoriaImpact_MethodsHeadAndQueryRejection(t *testing.T) {
	const token = "impact-methods-token"
	srv := New(Config{Token: token, DataDir: t.TempDir()})
	defer srv.Close()
	imp := impact.New(time.Unix(1700000000, 0).UTC())
	srv.setImpactRecorderWithClock(imp, func() time.Time { return time.Unix(1700000060, 0).UTC() })
	handler := srv.Handler()

	for _, q := range []string{"/api/memoria/impact?since=24h", "/api/memoria/impact?foo=1", "/api/memoria/impact?"} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, newLocalImpactReq(http.MethodGet, q, token))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("GET %s status = %d, want 400: %s", q, rec.Code, rec.Body.String())
		}
		if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
			t.Fatalf("GET %s Cache-Control = %q, want no-store", q, cc)
		}
	}

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, newLocalImpactReq(method, "/api/memoria/impact", token))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("mux %s status = %d, want 405", method, rec.Code)
		}
		recDirect := httptest.NewRecorder()
		srv.handleMemoriaImpact(recDirect, newLocalImpactReq(method, "/api/memoria/impact", token))
		if recDirect.Code != http.StatusMethodNotAllowed || recDirect.Header().Get("Allow") != "GET, HEAD" {
			t.Fatalf("direct %s = (%d, Allow=%q), want (405, GET, HEAD)", method, recDirect.Code, recDirect.Header().Get("Allow"))
		}
	}

	recGet := httptest.NewRecorder()
	handler.ServeHTTP(recGet, newLocalImpactReq(http.MethodGet, "/api/memoria/impact", token))
	if recGet.Code != http.StatusOK {
		t.Fatalf("GET status = %d, want 200", recGet.Code)
	}
	recHead := httptest.NewRecorder()
	handler.ServeHTTP(recHead, newLocalImpactReq(http.MethodHead, "/api/memoria/impact", token))
	if recHead.Code != http.StatusOK {
		t.Fatalf("HEAD status = %d, want 200", recHead.Code)
	}
	if recHead.Body.Len() != 0 {
		t.Fatalf("HEAD returned non-empty body: %q", recHead.Body.String())
	}
	if cc := recHead.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("HEAD Cache-Control = %q, want no-store", cc)
	}
	if cl := recHead.Header().Get("Content-Length"); cl != recGet.Header().Get("Content-Length") {
		t.Fatalf("HEAD Content-Length = %q, GET = %q", cl, recGet.Header().Get("Content-Length"))
	}
}

func TestMemoriaImpact_EmptyPopulatedIncompleteAndReadOnly(t *testing.T) {
	const token = "impact-payload-token"
	start := time.Unix(1700000000, 0).UTC()
	now := time.Unix(1700000120, 0).UTC()

	srv := New(Config{Token: token, DataDir: t.TempDir()})
	defer srv.Close()
	imp := impact.New(start)
	srv.setImpactRecorderWithClock(imp, func() time.Time { return now })
	handler := srv.Handler()

	// Empty snapshot keeps changed_share explicitly null (not 0) and lists all 4 surfaces.
	recEmpty := httptest.NewRecorder()
	handler.ServeHTTP(recEmpty, newLocalImpactReq(http.MethodGet, "/api/memoria/impact", token))
	if recEmpty.Code != http.StatusOK {
		t.Fatalf("empty GET status = %d: %s", recEmpty.Code, recEmpty.Body.String())
	}
	var emptyReport impact.Report
	if err := json.Unmarshal(recEmpty.Body.Bytes(), &emptyReport); err != nil {
		t.Fatalf("unmarshal empty report: %v", err)
	}
	if emptyReport.Schema != impact.Schema || emptyReport.Coverage != impact.CoverageCurrentProcess || !emptyReport.Complete {
		t.Fatalf("unexpected metadata: %+v", emptyReport)
	}
	if len(emptyReport.Surfaces) != 4 {
		t.Fatalf("surface count = %d, want 4", len(emptyReport.Surfaces))
	}
	wantOrder := []string{"dispatch", "duration", "start_taper", "partner"}
	for i, s := range emptyReport.Surfaces {
		if s.Surface != wantOrder[i] {
			t.Fatalf("surface[%d] = %q, want %q", i, s.Surface, wantOrder[i])
		}
		if s.ChangedShare != nil {
			t.Fatalf("empty surface %s changed_share = %v, want nil", s.Surface, *s.ChangedShare)
		}
	}

	// Populate events across surfaces, plus an invalid enum to trigger diagnostics/incomplete.
	imp.Record(impact.SurfaceDispatch, impact.DispositionChanged, impact.ReasonDifferent)
	imp.Record(impact.SurfaceDispatch, impact.DispositionSame, impact.ReasonNoEffect)
	imp.Record(impact.SurfaceDispatch, impact.DispositionUnknown, impact.ReasonUnavailable)
	imp.Record(impact.SurfaceDuration, impact.DispositionAbstained, impact.ReasonMissingPin)
	imp.Record(impact.SurfaceStartTaper, impact.DispositionSkipped, impact.ReasonOff)
	imp.Record(impact.SurfacePartner, impact.DispositionGuarded, impact.ReasonGuard)
	imp.Record(impact.Surface(99), impact.DispositionChanged, impact.ReasonDifferent)

	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, newLocalImpactReq(http.MethodGet, "/api/memoria/impact", token))
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, newLocalImpactReq(http.MethodGet, "/api/memoria/impact", token))
	if !bytes.Equal(rec1.Body.Bytes(), rec2.Body.Bytes()) {
		t.Fatalf("repeated GET mutated snapshot:\n1=%s\n2=%s", rec1.Body.String(), rec2.Body.String())
	}

	var pop impact.Report
	if err := json.Unmarshal(rec1.Body.Bytes(), &pop); err != nil {
		t.Fatalf("unmarshal populated report: %v", err)
	}
	if pop.Complete || pop.Diagnostics == nil || pop.Diagnostics.InvalidEnums != 1 {
		t.Fatalf("expected incomplete diagnostics InvalidEnums=1, got complete=%v diag=%+v", pop.Complete, pop.Diagnostics)
	}
	d := pop.Surfaces[0]
	if d.Changed != 1 || d.Same != 1 || d.Unknown != 1 || d.Evaluated != 3 || d.ChangedShare == nil || *d.ChangedShare != 0.5 {
		t.Fatalf("unexpected dispatch surface: %+v", d)
	}
}

func TestMemoriaImpact_NoRemoteRouteRegistered(t *testing.T) {
	raw, err := os.ReadFile("server.go")
	if err != nil {
		t.Fatal(err)
	}
	src := string(raw)
	if strings.Contains(src, "/remote/api/memoria/impact") {
		t.Fatal("server.go must never expose /remote/api/memoria/impact")
	}
	if strings.Count(src, `"GET /api/memoria/impact"`) != 1 {
		t.Fatalf("expected exactly 1 registration of GET /api/memoria/impact in server.go, got %d", strings.Count(src, `"GET /api/memoria/impact"`))
	}
}
