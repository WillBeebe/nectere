package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
)

// mockStructuralCaps/Meta/Transcript mirror internal/harness types structurally
// without importing internal/harness, verifying cross-package reflection.
type mockStructuralCaps struct {
	SupportsAuxPane           bool
	SupportsProactiveQuota    bool
	SupportsStreamableHTTPMCP bool
	SupportsThreadFork        bool
	SupportsTranscriptRead    bool
	CrossFamilyNative         bool
	ModelProfile              string
}

type mockStructuralMeta struct {
	Name         string
	DisplayName  string
	Endpoint     string
	Connected    bool
	Capabilities mockStructuralCaps
}

type mockStructuralTranscriptItem struct {
	ID        string
	Role      string
	Kind      string
	Text      string
	ToolName  string
	Status    string
	Timestamp string
}

type mockStructuralTranscript struct {
	ConversationID string
	Driver         string
	Title          string
	Status         string
	UpdatedAt      string
	Items          []mockStructuralTranscriptItem
}

type mockCodexDriverLS struct {
	stubLS
	meta        mockStructuralMeta
	transcripts map[string]*mockStructuralTranscript
	txErr       error
}

func (m *mockCodexDriverLS) DriverMeta() mockStructuralMeta {
	return m.meta
}

func (m *mockCodexDriverLS) GetTranscript(_ context.Context, convID string) (*mockStructuralTranscript, error) {
	if m.txErr != nil {
		return nil, m.txErr
	}
	if tr, ok := m.transcripts[convID]; ok {
		return tr, nil
	}
	return nil, errors.New("thread not found: " + convID)
}

func TestDriverAndTranscriptRoutes_FallbackAntigravity(t *testing.T) {
	trajErr := false
	ls := &convMetaMockLS{
		getTraj: func(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
			if trajErr {
				return nil, errors.New("not found")
			}
			return &lsclient.TrajectorySnapshot{
				CascadeID: cid,
				Status:    "CASCADE_RUN_STATUS_WAITING",
				LastReply: "Patched mcp_http.go cleanly.",
				LastError: "transient retry warning",
				WaitingSteps: []lsclient.WaitingStep{
					{
						StepIndex: 4,
						Kind:      "ask_question",
						Questions: []lsclient.AskQuestionEntry{{Question: "Proceed with deploy?"}},
					},
				},
			}, nil
		},
		getAll: func(context.Context) (map[string]lsclient.TrajectorySummary, error) {
			return map[string]lsclient.TrajectorySummary{
				"conv-sum-only": {
					CascadeID: "conv-sum-only",
					Status:    "CASCADE_RUN_STATUS_IDLE",
					WaitingSteps: []lsclient.WaitingStep{
						{StepIndex: 2, Kind: "permission", PermissionSpec: map[string]any{"tool": "bash"}},
					},
				},
			}, nil
		},
	}

	h := newMCPTestServer(t, true, func(c *Config) {
		c.LS = ls
		c.Token = "tok-driver-fb"
	})
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Transcript Fallback Swarm",
		GoalPurpose:       "Verify Antigravity fallback transcript route",
		CoordinatorConvID: "conv-fb-coord",
	})
	ts := mustLiveServer(t, h.Handler)

	assertUnauth(t, h, ts.URL, http.MethodGet, "/api/driver", nil)
	assertUnauth(t, h, ts.URL, http.MethodGet, "/api/transcripts/conv-fb-coord", nil)

	var dm driverMeta
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/driver", nil, &dm)
	if dm.Name != activeconv.AntigravityHostID || dm.DisplayName != "Antigravity" || dm.Capabilities.ModelProfile != activeconv.AntigravityHostID || !dm.Connected || !dm.Capabilities.SupportsAuxPane || !dm.Capabilities.SupportsStreamableHTTPMCP {
		t.Fatalf("unexpected fallback driver meta: %+v", dm)
	}

	var tr transcriptPayload
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/transcripts/conv-fb-coord", nil, &tr)
	if tr.ConversationID != "conv-fb-coord" || tr.Driver != activeconv.AntigravityHostID || !strings.Contains(tr.Title, "@coordinator") || len(tr.Items) != 3 {
		t.Fatalf("unexpected fallback transcript: %+v", tr)
	}
	if tr.Items[0].Status != "waiting" || tr.Items[1].Text != "Patched mcp_http.go cleanly." || tr.Items[2].Role != "system" {
		t.Fatalf("unexpected fallback items: %+v", tr.Items)
	}

	// ?limit=1 returns only the tail item; invalid limit returns 400.
	var limited transcriptPayload
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/transcripts/conv-fb-coord?limit=1", nil, &limited)
	if len(limited.Items) != 1 || limited.Items[0].ID != "last-error" {
		t.Fatalf("limited transcript mismatch: %+v", limited.Items)
	}
	liveCheck(t, h, ts.URL, http.MethodGet, "/api/transcripts/conv-fb-coord?limit=bad", nil, http.StatusBadRequest)

	// Summary fallback when GetCascadeTrajectory fails for conv-sum-only.
	trajErr = true
	var sumTr transcriptPayload
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/transcripts/conv-sum-only", nil, &sumTr)
	if sumTr.Status != "CASCADE_RUN_STATUS_IDLE" || len(sumTr.Items) != 1 || sumTr.Items[0].Kind != "permission" {
		t.Fatalf("summary fallback transcript mismatch: %+v", sumTr)
	}
	liveCheck(t, h, ts.URL, http.MethodGet, "/api/transcripts/conv-missing", nil, http.StatusNotFound)

	// Nil LS returns offline antigravity driver and 503 on transcript fetch.
	nilSrv := New(Config{PluginRoot: h.PluginRoot, DataDir: h.DataDir, Token: h.Token, LS: nil})
	defer nilSrv.Close()
	nilSrv.RegisterDriverAndMCPRoutes(nilSrv.mux)
	nilTS := mustLiveServer(t, nilSrv.Handler())
	var offMeta driverMeta
	mustLiveOK(t, h, nilTS.URL, http.MethodGet, "/api/driver", nil, &offMeta)
	if offMeta.Name != activeconv.AntigravityHostID || offMeta.Connected {
		t.Fatalf("expected offline antigravity meta, got %+v", offMeta)
	}
	liveCheck(t, h, nilTS.URL, http.MethodGet, "/api/transcripts/conv-1", nil, http.StatusServiceUnavailable)
	_ = snap
}

func TestDriverAndTranscriptRoutes_StructuralDriverProvider(t *testing.T) {
	drv := &mockCodexDriverLS{
		meta: mockStructuralMeta{
			Name:        "codex",
			DisplayName: "OpenAI Codex (app-server)",
			Endpoint:    "stdio://codex app-server",
			Connected:   true,
			Capabilities: mockStructuralCaps{
				SupportsAuxPane:           false,
				SupportsProactiveQuota:    false,
				SupportsStreamableHTTPMCP: true,
				SupportsThreadFork:        true,
				SupportsTranscriptRead:    true,
				CrossFamilyNative:         false,
				ModelProfile:              "codex",
			},
		},
		transcripts: map[string]*mockStructuralTranscript{
			"thr-codex-1": {
				ConversationID: "thr-codex-1",
				Driver:         "codex",
				Title:          "Worker Codex Thread",
				Status:         "running",
				UpdatedAt:      "2026-12-12T02:40:00Z",
				Items: []mockStructuralTranscriptItem{
					{ID: "i1", Role: "user", Kind: "userMessage", Text: "Implement Streamable HTTP"},
					{ID: "i2", Role: "tool", Kind: "mcpToolCall", ToolName: "nex_work_report", Status: "completed", Text: "reported"},
					{ID: "i3", Role: "assistant", Kind: "agentMessage", Text: "All checks green."},
				},
			},
		},
	}

	h := newMCPTestServer(t, false, func(c *Config) {
		c.LS = drv
		c.Token = "tok-codex-drv"
	})
	ts := mustLiveServer(t, h.Handler)

	var gotMeta driverMeta
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/driver", nil, &gotMeta)
	if gotMeta.Name != "codex" || !gotMeta.Connected || gotMeta.Capabilities.SupportsAuxPane ||
		!gotMeta.Capabilities.SupportsStreamableHTTPMCP || !gotMeta.Capabilities.SupportsTranscriptRead ||
		gotMeta.Capabilities.ModelProfile != "codex" {
		t.Fatalf("codex driver meta mismatch: %+v", gotMeta)
	}

	var gotTr transcriptPayload
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/transcripts/thr-codex-1", nil, &gotTr)
	if gotTr.Driver != "codex" || gotTr.Title != "Worker Codex Thread" || len(gotTr.Items) != 3 ||
		gotTr.Items[1].ToolName != "nex_work_report" || gotTr.Items[2].Text != "All checks green." {
		t.Fatalf("codex transcript mismatch: %+v", gotTr)
	}

	// Tail limit on structural transcript.
	var tailTr transcriptPayload
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/transcripts/thr-codex-1?limit=2", nil, &tailTr)
	if len(tailTr.Items) != 2 || tailTr.Items[0].ID != "i2" {
		t.Fatalf("tail transcript mismatch: %+v", tailTr.Items)
	}

	// Unknown thread maps to 404.
	liveCheck(t, h, ts.URL, http.MethodGet, "/api/transcripts/thr-unknown", nil, http.StatusNotFound)

	// Verify exact JSON field names match harness.Meta / harness.Transcript contract.
	rawMeta, _ := json.Marshal(gotMeta)
	assertContainsAll(t, "driver json", string(rawMeta), `"supports_aux_pane":false`, `"supports_streamable_http_mcp":true`, `"supports_transcript_read":true`, `"model_profile":"codex"`)
}

func TestTranscriptViewerJS_StandaloneBrowserAndAntigravityHost(t *testing.T) {
	prelude := jsDOMShim + `
const domById = {};
const appendedStyles = [];
const appendedDialogs = [];
const clipboardWrites = [];
const toastCalls = [];
const hostToggleCalls = [];
let nextTimerId = 1;
const clearedTimers = [];

function makeRichEl(tagName, id) {
  const el = makeEl(id || '', '');
  el.tagName = String(tagName || 'DIV').toUpperCase();
  el.children = [];
  el.scrollHeight = 100;
  el.scrollTop = 0;
  el.clientHeight = 100;
  el.open = false;
  let html = '';
  const childById = {};
  const indexKnownIds = (markup) => {
    const re = /id="([^"]+)"/g;
    let m;
    while ((m = re.exec(markup)) !== null) {
      if (!domById[m[1]]) {
        const sub = makeRichEl('DIV', m[1]);
        domById[m[1]] = sub;
        childById[m[1]] = sub;
      }
    }
  };
  Object.defineProperty(el, 'innerHTML', {
    get: () => html,
    set: (v) => {
      html = String(v || '');
      indexKnownIds(html);
    },
  });
  el.appendChild = (child) => {
    el.children.push(child);
    if (child.id) domById[child.id] = child;
    if (el.tagName === 'HEAD') appendedStyles.push(child);
    if (el.tagName === 'BODY') appendedDialogs.push(child);
    return child;
  };
  el.showModal = () => { el.open = true; el.setAttribute('open', 'open'); };
  el.close = () => { el.open = false; el.removeAttribute('open'); };
  el.querySelector = (sel) => {
    if (sel && sel.startsWith('#')) return domById[sel.slice(1)] || childById[sel.slice(1)] || null;
    return null;
  };
  return el;
}

const headEl = makeRichEl('HEAD', '__head');
const bodyEl = makeRichEl('BODY', '__body');
globalThis.document = {
  hidden: false,
  head: headEl,
  body: bodyEl,
  getElementById: (id) => domById[id] || null,
  createElement: (tag) => makeRichEl(tag, ''),
  querySelectorAll: () => [],
  addEventListener: () => {},
};
globalThis.setInterval = (fn, ms) => { return nextTimerId++; };
globalThis.clearInterval = (id) => { clearedTimers.push(id); };
Object.defineProperty(globalThis, 'navigator', {
  configurable: true,
  value: { clipboard: { writeText: async (txt) => { clipboardWrites.push(txt); } } },
});
globalThis.window.location = { search: '?token=tok-browser-1&swarm=swm-1', pathname: '/' };
globalThis.fetch = (url, opts) => {
  const u = String(url);
  assert(opts?.headers?.['X-Sidecar-Token'] === 'tok-browser-1', 'fetch attaches X-Sidecar-Token from ?token=');
  if (u === '/api/driver') {
    return Promise.resolve({
      ok: true, status: 200,
      json: async () => ({ name: 'codex', display_name: 'OpenAI Codex', connected: true, capabilities: { supports_aux_pane: false } }),
    });
  }
  if (u.startsWith('/api/transcripts/')) {
    return Promise.resolve({
      ok: true, status: 200,
      json: async () => ({
        conversation_id: 'thr-codex-9',
        driver: 'codex',
        title: 'Worker <script>alert(1)</script> /home/user/repo/a.go',
        status: 'running',
        updated_at: '2026-12-12T02:45:00Z',
        items: [
          { id: '1', role: 'user', kind: 'userMessage', text: 'Check /home/user/repo/secret.go' },
          { id: '2', role: 'tool', kind: 'mcpToolCall', tool_name: 'nex_work_report', status: 'completed', text: '<b>ok</b>' },
        ],
      }),
    });
  }
  return Promise.resolve({ ok: true, status: 200, json: async () => ({}) });
};
`
	body := `
const N = window.__nectere;
N.ui = { showToast: (msg, opts) => toastCalls.push({ msg, opts }) };

// 1. Standalone browser mode (no window.sidecar.ui.toggleConversation): opens transcript viewer modal.
N.api.openConversation('thr-codex-9');

runPromise((async () => {
  for (let i = 0; i < 40 && !domById['tx-viewer-body']?.innerHTML?.includes('nex_work_report'); i += 1) {
    await Promise.resolve();
  }

  const dlg = domById['nectere-transcript-dialog'];
  assert(dlg && dlg.open === true, 'standalone openConversation opened transcript dialog');
  assert(appendedStyles.length === 1 && !/font-size\s*:\s*(?:[0-9]|1[01])(?:\.\d+)?px/i.test(appendedStyles[0].textContent), 'injected styles respect >=12px font size');
  assert(domById['tx-viewer-title'].textContent.includes('<script>alert(1)</script>') === true, 'textContent safely stores title (got: ' + domById['tx-viewer-title'].textContent + ', body: ' + domById['tx-viewer-body'].innerHTML + ')');
  assert(domById['tx-viewer-pills'].innerHTML.includes('OpenAI Codex') && domById['tx-viewer-pills'].innerHTML.includes('running'), 'pills render the driver display name and status');
  const bodyMarkup = domById['tx-viewer-body'].innerHTML;
  assert(bodyMarkup.includes('nex_work_report'), 'transcript body renders tool_name');
  assert(!bodyMarkup.includes('<b>ok</b>') && bodyMarkup.includes('&lt;b&gt;ok&lt;/b&gt;'), 'transcript body HTML-escapes item text');
  assert(!bodyMarkup.includes('/home/user/repo/secret.go') && bodyMarkup.includes('secret.go'), 'transcript body redacts local home path');

  // Copy button writes formatted transcript to clipboard.
  domById['btn-tx-copy'].dispatchClick();
  await Promise.resolve();
  assert(clipboardWrites.length === 1 && clipboardWrites[0].includes('nex_work_report'), 'copy writes transcript to clipboard');

  // Close button dismisses dialog and clears polling interval.
  domById['btn-tx-close'].dispatchClick();
  assert(dlg.open === false && clearedTimers.length >= 1, 'closing transcript viewer clears timer');

  // 2. Inside Antigravity host (window.sidecar.ui.toggleConversation present): delegates natively unless forceViewer=true.
  window.sidecar = { ui: { toggleConversation: (cid, opts) => hostToggleCalls.push({ cid, opts }) } };
  N.api.openConversation('conv-antigravity-1');
  assert(hostToggleCalls.length === 1 && hostToggleCalls[0].cid === 'conv-antigravity-1' && dlg.open === false, 'Antigravity host delegates to toggleConversation');

  N.api.openConversation('thr-codex-9', { forceViewer: true });
  for (let i = 0; i < 8; i += 1) await Promise.resolve();
  assert(dlg.open === true, 'forceViewer=true opens transcript viewer even with window.sidecar');
  N.api.closeTranscriptViewer();
  assert(dlg.open === false, 'closeTranscriptViewer closes dialog');
})());
`
	runJSHarness(t, "transcript_viewer_ui",
		[]string{"assets/js/01_format.js", "assets/js/02_api.js"},
		true, prelude, body)
}
