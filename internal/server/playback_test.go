package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestPlaybackRuns(t *testing.T) {
	const summary = `"run_id":"run-1","pipeline_name":"Release","status":"completed",
		"created_at":"2026-01-01T10:00:00Z","finished_at":"2026-01-01T10:01:00Z"`
	const node = `"id":"build","name":"Build","agent":"worker","status":"completed",
		"started_at":"2026-01-01T10:00:30Z","finished_at":"2026-01-01T10:01:00Z",
		"previous":[{"status":"failed","finished_at":"2026-01-01T10:00:15Z"}]`
	const snapshot = `{` + summary + `,
		"inputs":{"source":"private input"},"workspace_uris":["file:///private"],
		"pipeline":{"nodes":[{"id":"build","prompt":"private prompt"}]},
		"layers":[["build"]],
		"nodes":{"build":{` + node + `,"output":"private output","conversation_id":"private ID"}}
	}`
	h := newServerTestHarness(t, false, func(c *Config) {
		mustWriteTestFile(t, filepath.Join(c.DataDir, "runs", "run-1.json"), []byte(snapshot))
		c.Manager = newEngineMgr(t, c.LS, c.DataDir)
	})
	ts := mustLiveServer(t, h.Handler)

	// Compare the complete public payload so additional fields cannot leak
	// from the stored execution state unnoticed.
	for _, tc := range []struct{ path, want string }{
		{"/api/playback/runs", `{"runs":[{` + summary + `}]}`},
		{"/api/playback/runs/run-1", `{"run":{` + summary + `,"nodes":[{` + node + `}]}}`},
	} {
		assertUnauth(t, h, ts.URL, http.MethodGet, tc.path, nil)
		body := liveCheck(t, h, ts.URL, http.MethodGet, tc.path, nil, http.StatusOK)
		var got, want any
		srvMust(t, json.Unmarshal(body, &got))
		srvMust(t, json.Unmarshal([]byte(tc.want), &want))
		if !reflect.DeepEqual(got, want) {
			t.Errorf("GET %s got %s, want %s", tc.path, body, tc.want)
		}
	}
	liveCheck(t, h, ts.URL, http.MethodGet, "/api/playback/runs/missing", nil, http.StatusNotFound)
}

func TestPlaybackWithoutManager(t *testing.T) {
	h := newServerTestHarness(t, false)
	ts := mustLiveServer(t, h.Handler)
	for _, path := range []string{"/api/playback/runs", "/api/playback/runs/run-1"} {
		liveCheck(t, h, ts.URL, http.MethodGet, path, nil, http.StatusServiceUnavailable)
	}
}

func TestPlaybackCompressedAndETag(t *testing.T) {
	pad := strings.Repeat("ReleasePipeline-", 90)
	snapshot := `{"run_id":"run-gz","pipeline_name":"` + pad + `","status":"completed","created_at":"2026-01-01T10:00:00Z","finished_at":"2026-01-01T10:01:00Z","nodes":{}}`
	h := newServerTestHarness(t, false, func(c *Config) {
		mustWriteTestFile(t, filepath.Join(c.DataDir, "runs", "run-gz.json"), []byte(snapshot))
		c.Manager = newEngineMgr(t, c.LS, c.DataDir)
	})

	req := httptest.NewRequest(http.MethodGet, "/api/playback/runs/run-gz", nil)
	req.Header.Set("X-Sidecar-Token", h.Token)
	req.Header.Set("Accept-Encoding", "gzip")
	rec := httptest.NewRecorder()
	h.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Encoding") != "gzip" || rec.Header().Get("ETag") == "" {
		t.Fatalf("expected gzip + ETag, got code=%d enc=%q etag=%q", rec.Code, rec.Header().Get("Content-Encoding"), rec.Header().Get("ETag"))
	}
	etag := rec.Header().Get("ETag")

	req304 := httptest.NewRequest(http.MethodGet, "/api/playback/runs/run-gz", nil)
	req304.Header.Set("X-Sidecar-Token", h.Token)
	req304.Header.Set("If-None-Match", etag)
	rec304 := httptest.NewRecorder()
	h.Handler.ServeHTTP(rec304, req304)
	if rec304.Code != http.StatusNotModified {
		t.Fatalf("expected 304, got %d", rec304.Code)
	}

	reqPlain := httptest.NewRequest(http.MethodGet, "/api/playback/runs/run-gz", nil)
	reqPlain.Header.Set("X-Sidecar-Token", h.Token)
	recPlain := httptest.NewRecorder()
	h.Handler.ServeHTTP(recPlain, reqPlain)
	if recPlain.Code != http.StatusOK || recPlain.Header().Get("Content-Encoding") != "" {
		t.Fatalf("expected plain JSON without Accept-Encoding, got code=%d enc=%q", recPlain.Code, recPlain.Header().Get("Content-Encoding"))
	}
	if !reflect.DeepEqual(gunzipBytes(t, rec.Body.Bytes()), recPlain.Body.Bytes()) {
		t.Fatal("gzip and plain playback bodies differ")
	}
}
