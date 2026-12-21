package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	m "github.com/WillBeebe/nectere/v2/internal/metricmemory/frame"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

type testMetricsHistoryPayload struct {
	m.Report
	MCPErrorRate *float64          `json:"mcp_error_rate"`
	P95          map[string]string `json:"p95_buckets"`
	Source       string            `json:"source"`
	RootSource   string            `json:"root_source"`
	Health       testMetricsHealth `json:"health"`
}

type testMetricsHealth struct {
	Readable     bool   `json:"readable"`
	Stopped      bool   `json:"stopped"`
	LastCommitMS int64  `json:"last_commit_ms,omitempty"`
	AgeMS        int64  `json:"age_ms"`
	Bytes        int64  `json:"bytes"`
	Failures     uint64 `json:"write_failures"`
	Conflicts    uint64 `json:"conflicts"`
	Deferred     uint64 `json:"deferred"`
}

func newLocalMetricsReq(method, target, token string) *http.Request {
	req := httptest.NewRequest(method, target, nil)
	req.RemoteAddr = "127.0.0.1:12345"
	if token != "" {
		req.Header.Set("X-Sidecar-Token", token)
	}
	return req
}

func TestMetricsHistory_UnavailableWhenUnsetNilOrError(t *testing.T) {
	var nilSrv *Server
	nilSrv.SetMetricsHistory(func(context.Context, time.Duration) (any, error) { return nil, nil })

	h := newServerTestHarness(t, true, func(c *Config) { c.LS = &tkStubLS{idle: true} })

	// 1. Unset -> 503
	rec := httptest.NewRecorder()
	h.Handler.ServeHTTP(rec, newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("unset metrics history status = %d, want 503 body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "metrics history unavailable") {
		t.Fatalf("unset body = %q, want metrics history unavailable", rec.Body.String())
	}

	// 2. Callback returns internal error -> 503 without leaking internal paths/details
	h.Srv.SetMetricsHistory(func(context.Context, time.Duration) (any, error) {
		return nil, errors.New("sqlite busy at /var/private/secret/metrics.sqlite")
	})
	rec = httptest.NewRecorder()
	h.Handler.ServeHTTP(rec, newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("error status = %d, want 503", rec.Code)
	}
	assertNoPIILeaks(t, rec.Body.String(), "/var/private/secret/metrics.sqlite", "sqlite busy")

	// 3. Callback returns explicit read failure sentinel -> 503 with safe message
	h.Srv.SetMetricsHistory(func(context.Context, time.Duration) (any, error) {
		return nil, errors.New("metrics history read failed")
	})
	rec = httptest.NewRecorder()
	h.Handler.ServeHTTP(rec, newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "metrics history read failed") {
		t.Fatalf("read failed status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 4. Callback returns (nil, nil) -> 503
	h.Srv.SetMetricsHistory(func(context.Context, time.Duration) (any, error) {
		return nil, nil
	})
	rec = httptest.NewRecorder()
	h.Handler.ServeHTTP(rec, newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("nil result status = %d, want 503", rec.Code)
	}

	// 5. Reset via SetMetricsHistory(nil) fails closed again
	rate := 3.0 / 145.0
	h.Srv.SetMetricsHistory(func(context.Context, time.Duration) (any, error) {
		return testMetricsHistoryPayload{
			Report: m.Report{
				Values: m.Values{
					Counters:   map[string]uint64{"mcp_calls": 145, "mcp_errors": 3},
					Gauges:     map[string]uint64{"cog_inflight": 1},
					Histograms: map[string][9]uint64{"mcp_latency": {100, 30, 10, 4, 1, 0, 0, 0, 0}},
				},
				Roots: 2, Tasks: 8, Accepted: 7, Gaps: 1, IncompleteBoots: 1,
				Elapsed: [4]uint64{4, 2, 1, 0}, Rework: [4]uint64{5, 1, 1, 0},
				StartMS: 1700000000000, EndMS: 1700086400000, CoveredMS: 86400000,
			},
			MCPErrorRate: &rate,
			P95:          map[string]string{"mcp_latency": "(100ms,500ms]"},
			Source:       "daemon_all",
			RootSource:   "live_completed_roots",
			Health:       testMetricsHealth{Readable: true, Stopped: false, LastCommitMS: 1700086399000, AgeMS: 1000, Bytes: 8192, Conflicts: 1, Deferred: 2},
		}, nil
	})
	rec = httptest.NewRecorder()
	h.Handler.ServeHTTP(rec, newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token))
	if rec.Code != http.StatusOK {
		t.Fatalf("populated status = %d, want 200 body=%s", rec.Code, rec.Body.String())
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", cc)
	}
	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal 200 JSON: %v", err)
	}
	for _, key := range []string{
		"values", "roots", "tasks", "accepted", "gaps", "incomplete_boots",
		"elapsed", "rework", "start_ms", "end_ms", "covered_ms",
		"mcp_error_rate", "p95_buckets", "source", "root_source", "health",
	} {
		if _, ok := got[key]; !ok {
			t.Fatalf("missing top-level snake_case key %q in %s", key, rec.Body.String())
		}
	}

	h.Srv.SetMetricsHistory(nil)
	rec = httptest.NewRecorder()
	h.Handler.ServeHTTP(rec, newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("cleared callback status = %d, want 503", rec.Code)
	}
}

func TestMetricsHistory_LocalAuthAndNoRemoteRoute(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) { c.LS = &tkStubLS{idle: true} })
	var calls atomic.Int64
	h.Srv.SetMetricsHistory(func(context.Context, time.Duration) (any, error) {
		calls.Add(1)
		return testMetricsHistoryPayload{Source: "daemon_all", RootSource: "live_completed_roots"}, nil
	})

	// Check server.go does not expose /api/memoria/metrics under any /remote route.
	serverSrc, err := os.ReadFile("server.go")
	if err != nil {
		t.Fatalf("read server.go: %v", err)
	}
	if strings.Contains(string(serverSrc), "/remote/api/memoria/metrics") || strings.Contains(string(serverSrc), "/remote/memoria/metrics") {
		t.Fatalf("server.go must not register a remote memoria metrics route")
	}

	cases := []struct {
		name  string
		build func() *http.Request
		want  int
	}{
		{
			name: "missing_token",
			build: func() *http.Request {
				return newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", "")
			},
			want: http.StatusUnauthorized,
		},
		{
			name: "wrong_sidecar_token",
			build: func() *http.Request {
				return newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", "wrong-token")
			},
			want: http.StatusUnauthorized,
		},
		{
			name: "query_token_rejected",
			build: func() *http.Request {
				r := newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics?token="+h.Token, "")
				return r
			},
			want: http.StatusUnauthorized,
		},
		{
			name: "bearer_only_rejected",
			build: func() *http.Request {
				r := newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", "")
				r.Header.Set("Authorization", "Bearer "+h.Token)
				return r
			},
			want: http.StatusUnauthorized,
		},
		{
			name: "bearer_plus_sidecar_rejected",
			build: func() *http.Request {
				r := newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token)
				r.Header.Set("Authorization", "Bearer "+h.Token)
				return r
			},
			want: http.StatusUnauthorized,
		},
		{
			name: "duplicate_sidecar_header_rejected",
			build: func() *http.Request {
				r := newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token)
				r.Header.Add("X-Sidecar-Token", h.Token)
				return r
			},
			want: http.StatusUnauthorized,
		},
		{
			name: "exec_header_rejected",
			build: func() *http.Request {
				r := newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token)
				r.Header.Set("X-Nectere-Exec-Token", "exec-secret")
				return r
			},
			want: http.StatusUnauthorized,
		},
		{
			name: "member_header_forbidden",
			build: func() *http.Request {
				r := newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token)
				r.Header.Set("X-Nectere-Member", "worker-1")
				return r
			},
			want: http.StatusForbidden,
		},
		{
			name: "conv_header_forbidden",
			build: func() *http.Request {
				r := newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token)
				r.Header.Set(HeaderConvID, "conv-123")
				return r
			},
			want: http.StatusForbidden,
		},
		{
			name: "non_loopback_remote_addr_forbidden",
			build: func() *http.Request {
				r := newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token)
				r.RemoteAddr = "10.20.30.40:5555"
				return r
			},
			want: http.StatusForbidden,
		},
		{
			name: "invalid_remote_addr_forbidden",
			build: func() *http.Request {
				r := newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token)
				r.RemoteAddr = "unix-or-bad"
				return r
			},
			want: http.StatusForbidden,
		},
		{
			name: "cross_site_fetch_forbidden",
			build: func() *http.Request {
				r := newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token)
				r.Header.Set("Sec-Fetch-Site", "cross-site")
				return r
			},
			want: http.StatusForbidden,
		},
		{
			name: "non_matching_origin_forbidden",
			build: func() *http.Request {
				r := newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token)
				r.Host = "127.0.0.1:8080"
				r.Header.Set("Origin", "https://evil.example")
				return r
			},
			want: http.StatusForbidden,
		},
		{
			name: "matching_loopback_origin_allowed",
			build: func() *http.Request {
				r := newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token)
				r.Host = "127.0.0.1:8080"
				r.Header.Set("Origin", "http://127.0.0.1:8080")
				return r
			},
			want: http.StatusOK,
		},
		{
			name: "ipv6_loopback_allowed",
			build: func() *http.Request {
				r := newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics", h.Token)
				r.RemoteAddr = "[::1]:54321"
				return r
			},
			want: http.StatusOK,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			h.Handler.ServeHTTP(rec, tc.build())
			if rec.Code != tc.want {
				t.Fatalf("%s: status = %d, want %d; body=%s", tc.name, rec.Code, tc.want, rec.Body.String())
			}
		})
	}

	if got := calls.Load(); got != 2 {
		t.Fatalf("callback invoked %d times, want 2 (only authorized loopback requests)", got)
	}
}

func TestMetricsHistory_TimeBoundsAndValidation(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) { c.LS = &tkStubLS{idle: true} })
	var gotSince time.Duration
	var calls atomic.Int64
	h.Srv.SetMetricsHistory(func(_ context.Context, since time.Duration) (any, error) {
		calls.Add(1)
		gotSince = since
		return testMetricsHistoryPayload{Source: "daemon_all", RootSource: "live_completed_roots"}, nil
	})

	validCases := []struct {
		query string
		want  time.Duration
	}{
		{"", 24 * time.Hour},
		{"?since=1ns", time.Nanosecond},
		{"?since=90m", 90 * time.Minute},
		{"?since=7d", 7 * 24 * time.Hour},
		{"?since=30d", 30 * 24 * time.Hour},
		{"?since=720h", 720 * time.Hour},
	}
	for _, tc := range validCases {
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics"+tc.query, h.Token))
		if rec.Code != http.StatusOK || gotSince != tc.want {
			t.Fatalf("query %q: status=%d since=%v (want %v) body=%s", tc.query, rec.Code, gotSince, tc.want, rec.Body.String())
		}
	}

	callsBeforeInvalid := calls.Load()
	invalidQueries := []string{
		"?since=",
		"?since=0",
		"?since=0d",
		"?since=-1h",
		"?since=-1d",
		"?since=%2B7d",
		"?since=31d",
		"?since=721h",
		"?since=1.5d",
		"?since=bogus",
		"?since=%2024h",
		"?since=1h&since=2h",
		"?since=1h&extra=1",
		"?unknown=1",
	}
	for _, q := range invalidQueries {
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics"+q, h.Token))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("invalid query %q: status = %d, want 400 body=%s", q, rec.Code, rec.Body.String())
		}
	}
	if calls.Load() != callsBeforeInvalid {
		t.Fatalf("invalid query invoked callback unexpectedly: before=%d after=%d", callsBeforeInvalid, calls.Load())
	}
}

func TestMetricsHistory_MethodRestrictionAndNoMutation(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) { c.LS = &tkStubLS{idle: true} })
	var calls atomic.Int64
	h.Srv.SetMetricsHistory(func(context.Context, time.Duration) (any, error) {
		calls.Add(1)
		return testMetricsHistoryPayload{Source: "daemon_all", RootSource: "live_completed_roots"}, nil
	})

	before := telemetry.Default().Snapshot()
	before.CollectedAt = time.Time{}

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		rec := httptest.NewRecorder()
		h.Handler.ServeHTTP(rec, newLocalMetricsReq(method, "/api/memoria/metrics", h.Token))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s /api/memoria/metrics: status = %d, want 405", method, rec.Code)
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("non-GET methods invoked callback %d times, want 0", calls.Load())
	}

	// Authorized GET also must not mutate live telemetry counters.
	rec := httptest.NewRecorder()
	h.Handler.ServeHTTP(rec, newLocalMetricsReq(http.MethodGet, "/api/memoria/metrics?since=24h", h.Token))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET status = %d, want 200", rec.Code)
	}
	headRec := httptest.NewRecorder()
	h.Handler.ServeHTTP(headRec, newLocalMetricsReq(http.MethodHead, "/api/memoria/metrics?since=24h", h.Token))
	if headRec.Code != http.StatusOK || headRec.Body.Len() != 0 {
		t.Fatalf("HEAD status=%d bodyLen=%d, want 200 with empty body", headRec.Code, headRec.Body.Len())
	}

	after := telemetry.Default().Snapshot()
	after.CollectedAt = time.Time{}
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("live telemetry snapshot mutated during metrics history queries:\nbefore=%+v\nafter=%+v", before, after)
	}
}
