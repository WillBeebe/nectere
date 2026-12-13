package server

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestStore_UIScaleDefaultNormalizationAndSubscription(t *testing.T) {
	body := `
const N = window.__nectere;
const { createStore, actions, bindLegacyStateFacade } = N;
const s = createStore();

assert(s.getState().prefs.uiScale === 'auto', 'default prefs.uiScale must be auto, got ' + s.getState().prefs.uiScale);

const events = [];
const unsub = s.subscribe(
  (st) => st.prefs.uiScale,
  (next, prev) => { events.push({ next, prev }); }
);

for (const [raw, want] of [
  ['125%', '125'],
  ['125', '125'],
  [' 150% ', '150'],
  ['100', '100'],
  ['100%', '100'],
  ['AUTO', 'auto'],
  ['200', 'auto'],
  ['bogus', 'auto'],
  ['auto%', 'auto'],
  ['', 'auto'],
]) {
  s.dispatch(actions.prefsUpdated({ ui_scale: raw }));
  assert(s.getState().prefs.uiScale === want, 'prefsUpdated(' + JSON.stringify(raw) + ') = ' + s.getState().prefs.uiScale + ', want ' + want);
}

assert(events.length === 4, 'expected 4 normalized uiScale subscriber transitions, got ' + JSON.stringify(events));
assert(events[0].prev === 'auto' && events[0].next === '125', 'transition 0 auto->125');
assert(events[1].prev === '125' && events[1].next === '150', 'transition 1 125->150');
assert(events[2].prev === '150' && events[2].next === '100', 'transition 2 150->100');
assert(events[3].prev === '100' && events[3].next === 'auto', 'transition 3 100->auto');

s.dispatch(actions.prefsUpdated({ model_icon_pack: 'physics', graph_orientation: 'LR' }));
const prevPrefs = Object.freeze(s.getState().prefs);
s.dispatch(actions.prefsUpdated({ uiScale: '125%' }));
const nextPrefs = s.getState().prefs;
assert(nextPrefs !== prevPrefs, 'PREFS_UPDATED produces new prefs ref');
assert(nextPrefs.uiScale === '125', 'PREFS_UPDATED sets uiScale=125');
assert(nextPrefs.modelIconPack === 'physics' && nextPrefs.graphOrientation === 'LR', 'PREFS_UPDATED preserves sibling prefs');

const countBeforeSibling = events.length;
s.dispatch(actions.prefsUpdated({ progress_style: 'studio' }));
assert(s.getState().prefs.uiScale === '125', 'sibling prefsUpdated preserves uiScale=125');
assert(events.length === countBeforeSibling, 'sibling prefsUpdated does not fire uiScale subscriber');

s.dispatch(actions.prefsSseEvent({ ui_scale: '150%' }));
assert(s.getState().prefs.uiScale === '150', 'SSE 150% normalized to 150');
const facade = bindLegacyStateFacade(s);
facade.uiPrefs.uiScale = '100%';
assert(s.getState().prefs.uiScale === '100', 'legacy facade uiPrefs.uiScale=100% normalized to 100');
assert(events[events.length - 1].next === '100', 'subscriber notified on legacy facade update');

unsub();
s.dispatch(actions.prefsUpdated({ ui_scale: '125' }));
assert(events[events.length - 1].next === '100', 'unsubscribed listener receives no more notifications');
`
	runJSHarness(t, "store_uiscale", []string{"assets/js/00_store.js"}, false, "", body)
}

func TestServerMCP_ValidationErrorHintsAndUIScalePatch(t *testing.T) {
	t.Setenv(mcp.EnvUIScale, "")
	const tok = "vh-srv-tok"
	exec := &mcp.Executor{LS: &tkStubLS{}}
	h := newServerTestHarness(t, true, func(c *Config) { c.Token = tok; c.MCP = exec })
	ts := mustLiveServer(t, h.Handler)

	// 1. Create a v3 swarm with worker + verifier and report a task.
	initRes := callSignedMCPHTTP(t, h, ts.URL, "conv-vh-coord", 1, "nex_swarm_init", map[string]any{
		"title":            "Server Validation Hints",
		"goal_purpose":     "Verify HTTP MCP validation_error hints and ui_scale patch",
		"protocol_version": 3,
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init failed: %+v", initRes)
	}
	swMap, _ := initRes.StructuredContent.(map[string]any)
	sid, _ := swMap["swarm_id"].(string)
	if sid == "" {
		t.Fatalf("missing swarm_id in init response: %#v", initRes.StructuredContent)
	}
	if res := callSignedMCPHTTP(t, h, ts.URL, "conv-vh-coord", 2, "nex_worker_spawn", map[string]any{
		"swarm_id": sid, "name": "w1", "role": "worker", "brief": "Worker 1",
	}); res.IsError {
		t.Fatalf("spawn w1 failed: %+v", res)
	}
	if res := callSignedMCPHTTP(t, h, ts.URL, "conv-vh-coord", 3, "nex_worker_spawn", map[string]any{
		"swarm_id": sid, "name": "v1", "role": "verifier", "brief": "Verifier 1",
	}); res.IsError {
		t.Fatalf("spawn v1 failed: %+v", res)
	}
	snap, ok := h.Swarms.GetSwarm(sid)
	if !ok || snap.Members["w1"] == nil || snap.Members["v1"] == nil {
		t.Fatalf("GetSwarm(%s) missing members: ok=%v", sid, ok)
	}
	w1Conv := snap.Members["w1"].ConversationID
	v1Conv := snap.Members["v1"].ConversationID

	for _, step := range []struct {
		conv string
		seq  int
		tool string
		args map[string]any
	}{
		{"conv-vh-coord", 4, "nex_task_create", map[string]any{
			"swarm_id": sid,
			"tasks":    []map[string]any{{"name": "t_vh", "purpose": "Validation check", "witnesses": []string{"v1"}}},
		}},
		{w1Conv, 1, "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t_vh"}},
		{w1Conv, 2, "nex_work_report", map[string]any{"swarm_id": sid, "task_name": "t_vh", "content": "deliverable", "summary": "ready"}},
	} {
		if res := callSignedMCPHTTP(t, h, ts.URL, step.conv, step.seq, step.tool, step.args); res.IsError {
			t.Fatalf("%s failed: %+v", step.tool, res)
		}
	}

	// 2. Oversized v3 witness assessment surfaces structured validation_error and remediation hint over /api/mcp/call.
	badRev := callSignedMCPHTTP(t, h, ts.URL, v1Conv, 1, "nex_witness_review", map[string]any{
		"swarm_id":        sid,
		"task_name":       "t_vh",
		"dissent":         false,
		"review_severity": "advisory",
		"review_score":    0.9,
		"assessment":      strings.Repeat("a", 20000),
	})
	if !badRev.IsError {
		t.Fatalf("expected error for oversized assessment, got %+v", badRev)
	}
	scMap, ok := badRev.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("expected map StructuredContent, got %T", badRev.StructuredContent)
	}
	ve, ok := scMap["validation_error"].(map[string]any)
	if !ok || ve["field"] == "" || ve["hint"] == "" {
		t.Fatalf("expected structured validation_error with field & hint, got %#v", scMap)
	}
	if len(badRev.Content) == 0 || !strings.Contains(badRev.Content[0].Text, "Remediation hint: ") {
		t.Fatalf("expected Remediation hint in text, got %+v", badRev.Content)
	}

	// 3. Inline set_ui_prefs.ui_scale normalizes & persists valid presets and rejects invalid values.
	okPatch := callSignedMCPHTTP(t, h, ts.URL, "conv-vh-coord", 5, "nex_swarm_status", map[string]any{
		"swarm_id":     sid,
		"set_ui_prefs": map[string]any{"ui_scale": "125%"},
	})
	if okPatch.IsError {
		t.Fatalf("valid ui_scale patch failed: %+v", okPatch)
	}
	if disk := mcp.LoadUIPrefs(h.DataDir); disk.UIScale != mcp.UIScale125 {
		t.Fatalf("persisted ui_scale = %q, want %q", disk.UIScale, mcp.UIScale125)
	}
	badPatch := callSignedMCPHTTP(t, h, ts.URL, "conv-vh-coord", 6, "nex_swarm_status", map[string]any{
		"swarm_id":     sid,
		"set_ui_prefs": map[string]any{"ui_scale": "200%"},
	})
	if !badPatch.IsError || len(badPatch.Content) == 0 || !strings.Contains(badPatch.Content[0].Text, "must be auto, 100, 125, or 150") {
		t.Fatalf("expected invalid ui_scale error with hint, got %+v", badPatch)
	}
	_ = swarm.ProtocolVersionV3
}
