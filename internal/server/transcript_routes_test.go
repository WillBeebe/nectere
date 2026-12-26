package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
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
	tailCalls   int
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

func (m *mockCodexDriverLS) GetTranscriptTail(ctx context.Context, convID string, limit int) (*mockStructuralTranscript, error) {
	m.tailCalls++
	tr, err := m.GetTranscript(ctx, convID)
	if err != nil || tr == nil {
		return tr, err
	}
	cp := *tr
	if limit > 0 && len(tr.Items) > limit {
		cp.Items = append([]mockStructuralTranscriptItem(nil), tr.Items[len(tr.Items)-limit:]...)
	}
	return &cp, nil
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

	// Tail limit preserves GetTranscriptTail invocation (default limit=200 on first call, limit=2 on second).
	var tailTr transcriptPayload
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/transcripts/thr-codex-1?limit=2", nil, &tailTr)
	if len(tailTr.Items) != 2 || tailTr.Items[0].ID != "i2" || drv.tailCalls != 2 {
		t.Fatalf("tail transcript mismatch: items=%+v tailCalls=%d", tailTr.Items, drv.tailCalls)
	}

	// Unknown thread maps to 404.
	liveCheck(t, h, ts.URL, http.MethodGet, "/api/transcripts/thr-unknown", nil, http.StatusNotFound)

	// Verify exact JSON field names match harness.Meta / harness.Transcript contract.
	rawMeta, _ := json.Marshal(gotMeta)
	assertContainsAll(t, "driver json", string(rawMeta), `"supports_aux_pane":false`, `"supports_streamable_http_mcp":true`, `"supports_transcript_read":true`, `"model_profile":"codex"`)
}

func TestTranscriptRoute_ArchivedMemberFallback(t *testing.T) {
	drv := &mockCodexDriverLS{
		meta: mockStructuralMeta{
			Name:      "cursor",
			Connected: true,
			Capabilities: mockStructuralCaps{
				SupportsAuxPane:        false,
				SupportsTranscriptRead: true,
				CrossFamilyNative:      true,
				ModelProfile:           "cursor",
			},
		},
		transcripts: map[string]*mockStructuralTranscript{},
	}
	appRoot := t.TempDir()
	h := newMCPTestServer(t, true, func(c *Config) {
		c.DataDir = filepath.Join(appRoot, "sidecar_data")
		c.LS = drv
		c.Token = "tok-arch-fb"
	})
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Archived Transcript Swarm",
		GoalPurpose:       "Verify archived transcript fallback after KillMember",
		CoordinatorConvID: "conv-arch-coord",
	})
	mem := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-arch-coord",
		Name:         "w-arch",
		Role:         swarm.RoleWorker,
		Brief:        "Work then get killed",
	})
	rawJSONL := strings.Join([]string{
		`{"step":1,"type":"CORTEX_STEP_TYPE_USER_INPUT","timestamp":"2026-12-12T03:00:00Z","userInput":{"items":[{"text":"implement cursor card"}]}}`,
		`{"type":"function_call","call_id":"call_1","name":"nex_work_report","status":"completed","output":"done"}`,
		`{"role":"assistant","message":{"content":[{"type":"text","text":"cursor archived reply"}]}}`,
	}, "\n") + "\n"
	mustWriteTestFile(t, filepath.Join(appRoot, "brain", mem.ConversationID, ".system_generated", "logs", "transcript.jsonl"), []byte(rawJSONL))
	kRes, err := h.Swarms.KillMember(context.Background(), snap.SwarmID, "conv-arch-coord", "w-arch", false)
	if err != nil {
		t.Fatalf("KillMember: %v", err)
	}
	if kRes.ArchivedTranscript == "" {
		t.Fatalf("expected non-empty ArchivedTranscript path after KillMember")
	}

	ts := mustLiveServer(t, h.Handler)
	var gotTr transcriptPayload
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/transcripts/"+mem.ConversationID, nil, &gotTr)
	if gotTr.ConversationID != mem.ConversationID || gotTr.Driver != "cursor" || gotTr.Status != "archived" ||
		!strings.Contains(gotTr.Title, "@w-arch") || len(gotTr.Items) != 3 {
		t.Fatalf("archived transcript mismatch: %+v", gotTr)
	}
	if gotTr.Items[0].Role != "user" || gotTr.Items[0].Text != "implement cursor card" ||
		gotTr.Items[1].ToolName != "nex_work_report" ||
		gotTr.Items[2].Role != "assistant" || gotTr.Items[2].Text != "cursor archived reply" {
		t.Fatalf("archived transcript parsed items mismatch: %+v", gotTr.Items)
	}

	var tailTr transcriptPayload
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/transcripts/"+mem.ConversationID+"?limit=1", nil, &tailTr)
	if len(tailTr.Items) != 1 || tailTr.Items[0].Text != "cursor archived reply" {
		t.Fatalf("archived transcript limit=1 mismatch: %+v", tailTr.Items)
	}

	// Verify fallback also works when LS is nil (archived exists -> 200; missing -> 503).
	nilSrv := New(Config{PluginRoot: h.PluginRoot, DataDir: h.DataDir, Token: h.Token, LS: nil, Swarms: h.Swarms})
	defer nilSrv.Close()
	nilSrv.RegisterDriverAndMCPRoutes(nilSrv.mux)
	nilTS := mustLiveServer(t, nilSrv.Handler())
	var offTr transcriptPayload
	mustLiveOK(t, h, nilTS.URL, http.MethodGet, "/api/transcripts/"+mem.ConversationID, nil, &offTr)
	if offTr.Status != "archived" || len(offTr.Items) != 3 {
		t.Fatalf("nil-LS archived fallback mismatch: %+v", offTr)
	}
	liveCheck(t, h, nilTS.URL, http.MethodGet, "/api/transcripts/conv-never-archived", nil, http.StatusServiceUnavailable)
}

func TestTranscriptRoute_DefaultMaxLimitsCompressionAndETag(t *testing.T) {
	items := make([]mockStructuralTranscriptItem, 2100)
	for i := range items {
		items[i] = mockStructuralTranscriptItem{
			ID:   "item-" + string(rune('a'+(i%26))),
			Role: "assistant",
			Kind: "agentMessage",
			Text: strings.Repeat("transcript-line-payload-", 4),
		}
	}
	drv := &mockCodexDriverLS{
		meta: mockStructuralMeta{
			Name:      "codex",
			Connected: true,
			Capabilities: mockStructuralCaps{
				SupportsTranscriptRead: true,
			},
		},
		transcripts: map[string]*mockStructuralTranscript{
			"thr-big": {
				ConversationID: "thr-big",
				Driver:         "codex",
				Title:          "Big Thread",
				Status:         "running",
				Items:          items,
			},
		},
	}
	h := newMCPTestServer(t, false, func(c *Config) {
		c.LS = drv
		c.Token = "tok-tx-limits"
	})
	ts := mustLiveServer(t, h.Handler)

	// Default limit = 200, plus ETag + X-Uncompressed-Bytes + Cache-Control private revalidate.
	req, err := http.NewRequest(http.MethodGet, ts.URL+"/api/transcripts/thr-big", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Sidecar-Token", h.Token)
	req.Header.Set("Accept-Encoding", "gzip")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d, want 200", resp.StatusCode)
	}
	if resp.Header.Get("ETag") == "" || resp.Header.Get("X-Uncompressed-Bytes") == "" {
		t.Fatalf("missing ETag=%q or X-Uncompressed-Bytes=%q", resp.Header.Get("ETag"), resp.Header.Get("X-Uncompressed-Bytes"))
	}
	if resp.Header.Get("Cache-Control") != "private, max-age=0, must-revalidate" {
		t.Fatalf("Cache-Control=%q, want private, max-age=0, must-revalidate", resp.Header.Get("Cache-Control"))
	}
	var defTr transcriptPayload
	if err := json.NewDecoder(resp.Body).Decode(&defTr); err != nil {
		// Response may be gzipped by server when Accept-Encoding was explicitly set.
		t.Logf("direct decode note: %v", err)
	}
	// Verify default 200 items via plain request.
	var defPlain transcriptPayload
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/transcripts/thr-big", nil, &defPlain)
	if len(defPlain.Items) != defaultTranscriptLimit {
		t.Fatalf("default limit items=%d, want %d", len(defPlain.Items), defaultTranscriptLimit)
	}

	// Max limit clamped to 2000.
	var maxPlain transcriptPayload
	mustLiveOK(t, h, ts.URL, http.MethodGet, "/api/transcripts/thr-big?limit=5000", nil, &maxPlain)
	if len(maxPlain.Items) != maxTranscriptLimit {
		t.Fatalf("max limit items=%d, want %d", len(maxPlain.Items), maxTranscriptLimit)
	}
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

globalThis.Headers ??= class HeadersMock {
  constructor(init) { this._m = new Map(Object.entries(init || {}).map(([k, v]) => [k.toLowerCase(), String(v)])); }
  has(k) { return this._m.has(String(k).toLowerCase()); }
  get(k) { const v = this._m.get(String(k).toLowerCase()); return v === undefined ? null : v; }
  set(k, v) { this._m.set(String(k).toLowerCase(), String(v)); }
};
const openedUrls = [];
const headEl = makeRichEl('HEAD', '__head');
const bodyEl = makeRichEl('BODY', '__body');
globalThis.document = {
  readyState: 'complete',
  title: '',
  hidden: false,
  documentElement: makeRichEl('HTML', '__html'),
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
globalThis.window.parent = globalThis.window;
globalThis.window.addEventListener = () => {};
globalThis.window.open = (u, t, f) => { openedUrls.push({ u, t, f }); return {}; };
globalThis.window.location = { search: '?token=tok-browser-1&swarm=swm-1', pathname: '/' };
let mockDriverResp = { name: 'cursor', display_name: 'Cursor', connected: true, capabilities: { supports_aux_pane: false } };
globalThis.fetch = (url, opts) => {
  const u = String(url);
  assert(opts?.headers?.get?.('X-Sidecar-Token') === 'tok-browser-1' || opts?.headers?.['X-Sidecar-Token'] === 'tok-browser-1', 'fetch attaches X-Sidecar-Token from ?token=');
  if (u === '/api/driver') {
    return Promise.resolve({
      ok: true, status: 200,
      json: async () => mockDriverResp,
    });
  }
  if (u.startsWith('/api/transcripts/')) {
    return Promise.resolve({
      ok: true, status: 200,
      json: async () => ({
        conversation_id: 'thr-codex-9',
        driver: mockDriverResp.name,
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

runPromise((async () => {
  // 0. preload.js in standalone browser sets window.sidecar.isHosted === false and omits sidecar.ui/auth.
  assert(window.sidecar && window.sidecar.isHosted === false, 'standalone preload.js exposes isHosted=false');
  assert(window.sidecar.ui === undefined && window.sidecar.auth === undefined, 'standalone preload.js omits ui and auth helpers');
  const wsUris = await window.sidecar.getWorkspaceUris();
  assert(Array.isArray(wsUris) && wsUris.length === 0, 'standalone getWorkspaceUris resolves [] immediately');

  const hasHostedGuard = typeof N.api.isSidecarHosted === 'function';
  if (hasHostedGuard) {
    assert(N.api.isSidecarHosted() === false, 'isSidecarHosted() false when isHosted=false');
  } else {
    // Compatibility until 02_api.js ports isSidecarHosted() on its sibling branch.
    delete window.sidecar;
  }

  // 1. Standalone browser mode: opens transcript viewer modal instead of posting toggleConversation.
  N.api.openConversation('thr-codex-9');
  for (let i = 0; i < 40 && !domById['tx-viewer-body']?.innerHTML?.includes('nex_work_report'); i += 1) {
    await Promise.resolve();
  }

  const dlg = domById['nectere-transcript-dialog'];
  assert(dlg && dlg.open === true, 'standalone openConversation opened transcript dialog');
  assert(appendedStyles.length === 0, 'ensureTranscriptViewerStyles() is a no-op; transcript styles live in compiled styles.css');
  assert(domById['tx-viewer-title'].textContent.includes('<script>alert(1)</script>') === true, 'textContent safely stores title (got: ' + domById['tx-viewer-title'].textContent + ', body: ' + domById['tx-viewer-body'].innerHTML + ')');
  assert(domById['tx-viewer-pills'].innerHTML.toLowerCase().includes('cursor') && domById['tx-viewer-pills'].innerHTML.includes('running'), 'pills render driver and status');
  const bodyMarkup = domById['tx-viewer-body'].innerHTML;
  assert(bodyMarkup.includes('nex_work_report'), 'transcript body renders tool_name');
  assert(!bodyMarkup.includes('<b>ok</b>') && bodyMarkup.includes('&lt;b&gt;ok&lt;/b&gt;'), 'transcript body HTML-escapes item text');
  assert(!bodyMarkup.includes('/home/user/repo/secret.go') && bodyMarkup.includes('secret.go'), 'transcript body redacts local home path');

  if (hasHostedGuard) {
    // setTabTitle updates document.title in standalone browser.
    N.api.setTabTitle('Nectere · 1/2 active');
    assert(document.title === 'Nectere · 1/2 active', 'setTabTitle sets document.title');

    // openWorkspaceFile opens cursor://file/ for cursor driver and vscode://file/ for codex driver.
    assert(N.api.openWorkspaceFile('/Users/example/repo/a.go') === true, 'cursor openWorkspaceFile returns true');
    assert(openedUrls.at(-1)?.u === 'cursor://file//Users/example/repo/a.go', 'cursor deep link mismatch: ' + openedUrls.at(-1)?.u);
    mockDriverResp = { name: 'codex', display_name: 'OpenAI Codex', connected: true, capabilities: { supports_aux_pane: false } };
    await N.api.getDriver({ force: true });
    assert(N.api.openWorkspaceFile('file:///Users/example/repo/b.go') === true, 'codex openWorkspaceFile returns true');
    assert(openedUrls.at(-1)?.u === 'vscode://file//Users/example/repo/b.go', 'vscode deep link mismatch: ' + openedUrls.at(-1)?.u);

    // handoffToChat degrades to clipboard copy + toast in standalone browser.
    clipboardWrites.length = 0;
    toastCalls.length = 0;
    await N.api.handoffToChat({ prompt: 'Diagnose cursor task' });
    assert(clipboardWrites.length === 1 && clipboardWrites[0] === 'Diagnose cursor task', 'handoffToChat copied prompt to clipboard');
    assert(toastCalls.some((t) => t.opts?.variant === 'ok' && t.msg.includes('clipboard')), 'handoffToChat showed clipboard toast');

    // requestCredentialRefresh shows reload toast instead of posting to parent.
    toastCalls.length = 0;
    N.api.requestCredentialRefresh();
    assert(toastCalls.some((t) => t.opts?.variant === 'warn' && t.msg.includes('Reload')), 'standalone requestCredentialRefresh shows warn toast');
  }

  // Copy button writes formatted transcript to clipboard.
  clipboardWrites.length = 0;
  domById['btn-tx-copy'].dispatchClick();
  await Promise.resolve();
  assert(clipboardWrites.length === 1 && clipboardWrites[0].includes('nex_work_report'), 'copy writes transcript to clipboard');

  // Close button dismisses dialog and clears polling interval.
  domById['btn-tx-close'].dispatchClick();
  assert(dlg.open === false && clearedTimers.length >= 1, 'closing transcript viewer clears timer');

  if (hasHostedGuard) {
    // 2. Hosted iframe with supports_aux_pane=false still blocks toggleConversation and reaches openTranscriptViewer.
    window.sidecar = { isHosted: true, fetch: window.sidecar.fetch, ui: { toggleConversation: (cid, opts) => hostToggleCalls.push({ cid, opts }) } };
    N.api.openConversation('thr-codex-9');
    assert(hostToggleCalls.length === 0 && dlg.open === true, 'supports_aux_pane=false blocks toggleConversation even when isHosted=true');
    N.api.closeTranscriptViewer();

    // 3. Inside Antigravity host (isHosted=true AND supports_aux_pane=true): delegates natively unless forceViewer=true.
    mockDriverResp = { name: 'antigravity', display_name: 'Antigravity', connected: true, capabilities: { supports_aux_pane: true } };
    await N.api.getDriver({ force: true });
    N.api.openConversation('conv-antigravity-1');
    assert(hostToggleCalls.length === 1 && hostToggleCalls[0].cid === 'conv-antigravity-1' && dlg.open === false, 'Antigravity host delegates to toggleConversation');
  } else {
    // 2. Inside Antigravity host (window.sidecar.ui.toggleConversation present): delegates natively unless forceViewer=true.
    window.sidecar = { ui: { toggleConversation: (cid, opts) => hostToggleCalls.push({ cid, opts }) } };
    N.api.openConversation('conv-antigravity-1');
    assert(hostToggleCalls.length === 1 && hostToggleCalls[0].cid === 'conv-antigravity-1' && dlg.open === false, 'Antigravity host delegates to toggleConversation');
  }

  N.api.openConversation('thr-codex-9', { forceViewer: true });
  for (let i = 0; i < 8; i += 1) await Promise.resolve();
  assert(dlg.open === true, 'forceViewer=true opens transcript viewer even with window.sidecar');
  N.api.closeTranscriptViewer();
  assert(dlg.open === false, 'closeTranscriptViewer closes dialog');
})());
`
	runJSHarness(t, "transcript_viewer_ui",
		appJSFixtureAssets("assets/preload.js", "format", "api"),
		true, prelude, body)
	cssRaw, err := embeddedAssets.ReadFile("assets/styles.css")
	if err != nil {
		t.Fatalf("read embedded styles.css: %v", err)
	}
	cssText := string(cssRaw)
	for _, wantSel := range []string{".modal-dialog.tx-dialog", ".tx-dialog .tx-body", ".tx-dialog .tx-item"} {
		if !strings.Contains(cssText, wantSel) {
			t.Errorf("compiled styles.css missing transcript selector %q", wantSel)
		}
	}
}

func TestTranscriptPreloadHostedDetection(t *testing.T) {
	prelude := jsDOMShim + `
globalThis.document = {
  readyState: 'complete',
  documentElement: makeEl('__html', ''),
  body: makeEl('__body', ''),
  addEventListener: () => {},
};
globalThis.window.parent = { postMessage: () => {} };
globalThis.window.addEventListener = () => {};
globalThis.window.location = { search: '?token=tok-hosted-1&conversationId=conv-hosted-1', pathname: '/' };
`
	body := `
assert(window.sidecar && window.sidecar.isHosted === true, 'hosted iframe with conversationId sets isHosted=true');
assert(window.sidecar.conversationId === 'conv-hosted-1', 'hosted preload preserves conversationId');
assert(typeof window.sidecar.ui?.toggleConversation === 'function', 'hosted preload attaches ui helpers');
`
	runJSHarness(t, "preload_hosted_detection",
		[]string{"assets/preload.js"},
		true, prelude, body)
}
