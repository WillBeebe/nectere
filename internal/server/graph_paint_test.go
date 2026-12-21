package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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
}

func TestGraphPaintFreshLaunchAck(t *testing.T) {
	h := newServerTestHarness(t, true)
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{GoalPurpose: "graph ack", CoordinatorConvID: "graph-ack-coordinator"})
	before := telemetry.Default().GraphLaunch.Snapshot()
	body := map[string]any{"swarm_id": snap.SwarmID, "kind": "provisional", "origin": "navigation", "milliseconds": 12}
	for range 2 {
		if rec := h.doRec(http.MethodPost, "/api/telemetry/graph-paint", body); rec.Code != http.StatusNoContent {
			t.Fatalf("POST: %d %s", rec.Code, rec.Body.String())
		}
	}
	after := telemetry.Default().GraphLaunch.Snapshot()
	if after.First.Count-before.First.Count != 1 || after.Provisional.Count-before.Provisional.Count != 1 {
		t.Fatalf("before %+v after %+v", before, after)
	}
}
