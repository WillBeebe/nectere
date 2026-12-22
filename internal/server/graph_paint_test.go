package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

func TestGraphPaintTelemetry(t *testing.T) {
	s := &Server{}
	for _, tc := range []struct {
		body   string
		status int
	}{
		{`{"kind":"provisional","origin":"selection","milliseconds":12.5}`, 204},
		{`{"kind":"authoritative","origin":"selection","milliseconds":-1}`, 400},
		{`{"kind":"authoritative","origin":"selection"}`, 400},
		{`{"kind":"authoritative","origin":"selection","milliseconds":null}`, 400},
		{`{"kind":"authoritative","origin":"selection","milliseconds":0}`, 204},
		{`{"kind":"authoritative","origin":"navigation","milliseconds":20}`, 204},
	} {
		r := httptest.NewRecorder()
		s.handleGraphPaint(r, httptest.NewRequest("POST", "/", strings.NewReader(tc.body)))
		if r.Code != tc.status {
			t.Fatalf("%s: got %d, want %d", tc.body, r.Code, tc.status)
		}
	}
	r := httptest.NewRecorder()
	s.handleGraphPaint(r, httptest.NewRequest("GET", "/", nil))
	if !strings.Contains(r.Body.String(), `"selection.provisional":{"count":1,"total_ms":12.5`) || !strings.Contains(r.Body.String(), `"navigation.authoritative":{"count":1`) || !strings.Contains(r.Body.String(), `"selection.authoritative":{"count":1,"total_ms":0`) {
		t.Fatal(r.Body.String())
	}
	var payload map[string]any
	if err := json.Unmarshal(r.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode GET /api/telemetry/graph-paint: %v", err)
	}
	for _, k := range []string{"unit", "measurement", "lifecycle", "metrics", "prompt_to_graph"} {
		if _, ok := payload[k]; !ok {
			t.Fatalf("missing key %q in GET response: %s", k, r.Body.String())
		}
	}
}

func TestGraphPaintFreshLaunchAck(t *testing.T) {
	h := newServerTestHarness(t, true)
	before := telemetry.Default().GraphLaunch.Snapshot()
	t0 := time.Now().Add(-30 * time.Millisecond)
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		GoalPurpose:       "graph ack",
		CoordinatorConvID: "graph-ack-coordinator",
		PromptSubmittedAt: t0,
		FastStart:         true,
	})
	for _, kind := range []string{"provisional", "provisional", "authoritative"} {
		body := map[string]any{"swarm_id": snap.SwarmID, "kind": kind, "origin": "navigation", "milliseconds": 12}
		if rec := h.doRec(http.MethodPost, "/api/telemetry/graph-paint", body); rec.Code != http.StatusNoContent {
			t.Fatalf("POST(%s): %d %s", kind, rec.Code, rec.Body.String())
		}
	}
	elapsed := time.Since(t0)
	after := telemetry.Default().GraphLaunch.Snapshot()
	if after.First.Count-before.First.Count != 1 || after.Provisional.Count-before.Provisional.Count != 1 || after.Authoritative.Count-before.Authoritative.Count != 1 {
		t.Fatalf("before %+v after %+v", before, after)
	}
	if after.PromptToInit.Count-before.PromptToInit.Count != 1 || after.PromptToFirstAck.Count-before.PromptToFirstAck.Count != 1 || after.FastStartHits-before.FastStartHits != 1 {
		t.Fatalf("prompt_to_graph deltas mismatch: before=%+v after=%+v", before, after)
	}
	if elapsed < time.Second && after.PromptUnder1s-before.PromptUnder1s != 1 {
		t.Fatalf("prompt_under_1s delta mismatch (elapsed=%v): before=%+v after=%+v", elapsed, before, after)
	}

	var got struct {
		Unit          string                        `json:"unit"`
		Metrics       map[string]graphPaintMetric   `json:"metrics"`
		PromptToGraph telemetry.GraphLaunchSnapshot `json:"prompt_to_graph"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/graph-paint", nil, &got); code != http.StatusOK {
		t.Fatalf("GET /api/telemetry/graph-paint code=%d", code)
	}
	if got.Unit != "ms" || got.Metrics["navigation.provisional"].Count != 2 || got.Metrics["navigation.authoritative"].Count != 1 {
		t.Fatalf("unexpected existing GET fields: %+v", got)
	}
	if got.PromptToGraph.PromptToInit.Count != after.PromptToInit.Count || got.PromptToGraph.PromptToFirstAck.Count != after.PromptToFirstAck.Count || got.PromptToGraph.FastStartHits != after.FastStartHits {
		t.Fatalf("GET prompt_to_graph=%+v want=%+v", got.PromptToGraph, after)
	}
}
