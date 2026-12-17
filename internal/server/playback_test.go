package server

import (
	"encoding/json"
	"net/http"
	"path/filepath"
	"reflect"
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
