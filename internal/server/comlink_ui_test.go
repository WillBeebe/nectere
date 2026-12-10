package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/engine"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
)

type comlinkUIStubFederation struct {
	status swarm.FederationStatusSnapshot
	peers  []swarm.FederationPeerInfo
	lastQ  swarm.FederationPeerQuery
}

func (s *comlinkUIStubFederation) RegisterRemoteMember(context.Context, string, *swarm.MemberRecord) (string, error) {
	return "", nil
}

func (s *comlinkUIStubFederation) DispatchRemoteTask(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, []string) error {
	return nil
}

func (s *comlinkUIStubFederation) DispatchRemoteReview(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, string, []byte) error {
	return nil
}

func (s *comlinkUIStubFederation) CloseRemoteMember(context.Context, string, *swarm.MemberRecord) error {
	return nil
}

func (s *comlinkUIStubFederation) FederationStatus() swarm.FederationStatusSnapshot {
	return s.status
}

func (s *comlinkUIStubFederation) ListFederationPeersForSwarm(_ context.Context, req swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	s.lastQ = req
	out := make([]swarm.FederationPeerInfo, 0, len(s.peers))
	for _, p := range s.peers {
		if !req.IncludeOffline && !p.Online {
			continue
		}
		out = append(out, p)
	}
	return out, nil
}

func TestComlinkUI_EmbeddedAssetContracts(t *testing.T) {
	dataDir := t.TempDir()
	mgr, err := engine.NewManager(stubLS{}, dataDir)
	if err != nil {
		t.Fatal(err)
	}
	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    dataDir,
		Token:      "tok-comlink-ui",
		LS:         stubLS{},
		Manager:    mgr,
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	fetchAsset := func(path string) string {
		t.Helper()
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatalf("GET %s failed: %v", path, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status=%d", path, resp.StatusCode)
		}
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}

	indexHTML := fetchAsset("/")
	appJS := fetchAsset("/app.js")
	stylesCSS := fetchAsset("/styles.css")
	preloadJS := fetchAsset("/preload.js")

	// 1. HTML landmark IDs for subtle topbar mesh badge, #freshness-popover mesh section, and credential CTA.
	for _, want := range []string{
		`id="freshness-btn"`,
		`id="freshness-mesh-badge"`,
		`id="freshness-popover"`,
		`id="freshness-mesh-section"`,
		`id="freshness-mesh-summary"`,
		`id="freshness-mesh-alert"`,
		`id="freshness-mesh-peers"`,
		`id="btn-popover-refresh-creds"`,
		`id="connection-banner"`,
		`id="btn-refresh-creds"`,
	} {
		if !strings.Contains(indexHTML, want) {
			t.Errorf("index.html missing %q", want)
		}
	}

	// 2. JS wiring for POST /api/mcp/call nex_federation_peers, field extraction, degraded detection, and requestCredentialRefresh.
	for _, want := range []string{
		"/api/mcp/call",
		"nex_federation_peers",
		"include_offline",
		"structuredContent",
		"refreshFederationPeers",
		"renderFederationMesh",
		"computeFederationSummary",
		"syncConnectionBanner",
		"isCredentialErrorText",
		"isPeerDegraded",
		"isPeerAuthError",
		"supports_git_ref_remote",
		"dual_lane_enabled",
		"dual_lane_active",
		"rtt_ms",
		"free_slots",
		"max_local_workers",
		"peer_short_id",
		"host_label",
		"profile_name",
		"role_hint",
		"btn-popover-refresh-creds",
		"btn-refresh-creds",
		"requestCredentialRefresh",
	} {
		if !strings.Contains(appJS, want) {
			t.Errorf("app.js missing %q", want)
		}
	}
	if !strings.Contains(preloadJS, "request-credential-refresh") {
		t.Errorf("preload.js missing host bridge postMessage request-credential-refresh")
	}

	// 3. CSS mesh classes, strict >= 12px font-size floor, and ONLY Sidecar root theme tokens (zero --vscode-*).
	for _, want := range []string{
		".mesh-badge",
		"#freshness-popover.has-mesh",
		".mesh-section",
		".mesh-summary",
		".mesh-summary-head",
		".mesh-summary-caps",
		".mesh-alert",
		".mesh-peers-list",
		".mesh-peer-row",
		".mesh-peer-top",
		".mesh-peer-label",
		".mesh-peer-id",
		".mesh-peer-state",
		".mesh-peer-meta",
	} {
		if !strings.Contains(stylesCSS, want) {
			t.Errorf("styles.css missing %q", want)
		}
	}
	if strings.Contains(stylesCSS, "--vscode-") {
		t.Errorf("styles.css must not reference legacy --vscode-* tokens")
	}
	fontRe := regexp.MustCompile(`font-size:\s*([0-9]+(?:\.[0-9]+)?)px`)
	for _, m := range fontRe.FindAllStringSubmatch(stylesCSS, -1) {
		sz, err := strconv.ParseFloat(m[1], 64)
		if err == nil && sz < 12.0 {
			t.Errorf("styles.css has sub-12px font-size: %s", m[0])
		}
	}

	// Verify all external var(--...) references in styles.css are strictly from the standard Sidecar root tokens.
	defRe := regexp.MustCompile(`(--[a-zA-Z0-9_-]+)\s*:`)
	definedVars := make(map[string]bool)
	for _, m := range defRe.FindAllStringSubmatch(stylesCSS, -1) {
		definedVars[m[1]] = true
	}
	allowedHostTokens := map[string]bool{
		"--background":             true,
		"--content":                true,
		"--card":                   true,
		"--card-border":            true,
		"--secondary":              true,
		"--muted":                  true,
		"--foreground":             true,
		"--secondary-foreground":   true,
		"--muted-foreground":       true,
		"--placeholder":            true,
		"--primary":                true,
		"--primary-foreground":     true,
		"--accent":                 true,
		"--accent-foreground":      true,
		"--border":                 true,
		"--destructive":            true,
		"--destructive-foreground": true,
	}
	useRe := regexp.MustCompile(`var\(\s*(--[a-zA-Z0-9_-]+)`)
	for _, m := range useRe.FindAllStringSubmatch(stylesCSS, -1) {
		tok := m[1]
		if !definedVars[tok] && !allowedHostTokens[tok] {
			t.Errorf("styles.css references non-standard external CSS token %q", tok)
		}
	}
}

func TestComlinkUI_FederationPeersMCPEndpoint(t *testing.T) {
	const tok = "comlink-mcp-tok"

	callMCPPeers := func(t *testing.T, tsURL string) (int, []byte) {
		t.Helper()
		body, _ := json.Marshal(map[string]any{
			"name":      "nex_federation_peers",
			"arguments": map[string]any{"include_offline": true},
		})
		req, _ := http.NewRequest(http.MethodPost, tsURL+"/api/mcp/call", bytes.NewReader(body))
		req.Header.Set("X-Sidecar-Token", tok)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST /api/mcp/call failed: %v", err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, raw
	}

	// 1. Standalone server without MCP returns 503 cleanly.
	standaloneSrv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      tok,
		LS:         stubLS{},
	})
	tsStandalone := httptest.NewServer(standaloneSrv.Handler())
	defer tsStandalone.Close()
	if code, _ := callMCPPeers(t, tsStandalone.URL); code != http.StatusServiceUnavailable {
		t.Fatalf("standalone POST /api/mcp/call got %d, want 503", code)
	}

	// 2. Server with Swarms+MCP but unconfigured Comlink returns configured=false cleanly.
	dataDir := t.TempDir()
	swarmMgr, err := swarm.NewManager(stubLS{}, dataDir, dataDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer swarmMgr.Close()

	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    dataDir,
		Token:      tok,
		LS:         stubLS{},
		Swarms:     swarmMgr,
		MCP:        &mcp.Executor{Swarms: swarmMgr, LS: stubLS{}, Token: tok},
	})
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	code, raw := callMCPPeers(t, ts.URL)
	if code != http.StatusOK {
		t.Fatalf("unconfigured POST /api/mcp/call got %d: %s", code, raw)
	}
	var res struct {
		IsError           bool                          `json:"isError"`
		StructuredContent swarm.FederationPeersSnapshot `json:"structuredContent"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		t.Fatal(err)
	}
	if res.IsError || res.StructuredContent.Configured || res.StructuredContent.Count != 0 {
		t.Fatalf("expected unconfigured snapshot with zero peers, got %+v", res)
	}

	// 3. Configured Comlink returns live + offline/degraded peer telemetry for the popover & CTA.
	stub := &comlinkUIStubFederation{
		status: swarm.FederationStatusSnapshot{
			Configured:         true,
			SelfNumber:         "mother00self000011112222",
			HostLabel:          "hq-workstation",
			DualLaneEnabled:    true,
			OutcomesNegotiated: true,
			MaxCalls:           128,
		},
		peers: []swarm.FederationPeerInfo{
			{
				PeerNumber:           "mother00alpha00011112222",
				PeerShortID:          "mother00alpha000",
				State:                "online",
				Online:               true,
				ProtoVersion:         2,
				HelloVerified:        true,
				DualLaneActive:       true,
				Eligible:             true,
				RoleHint:             "verifier_farm",
				FreeSlots:            12,
				MaxLocalWorkers:      16,
				RTTMs:                14,
				SupportsGitRefRemote: true,
				ProfileName:          "gpu-farm-west",
				ProfileVerified:      true,
			},
			{
				PeerNumber:       "mother00beta000011112222",
				PeerShortID:      "mother00beta0000",
				State:            "reconnecting",
				Online:           false,
				ProtoVersion:     2,
				HelloVerified:    false,
				Eligible:         false,
				IneligibleReason: "circuit_reconnecting",
				RoleHint:         "worker",
				FreeSlots:        0,
				MaxLocalWorkers:  8,
				RTTMs:            85,
				ProfileName:      "laptop-edge",
			},
		},
	}
	swarmMgr.SetFederationDispatcher(stub)

	code, raw = callMCPPeers(t, ts.URL)
	if code != http.StatusOK {
		t.Fatalf("configured POST /api/mcp/call got %d: %s", code, raw)
	}
	res = struct {
		IsError           bool                          `json:"isError"`
		StructuredContent swarm.FederationPeersSnapshot `json:"structuredContent"`
	}{}
	if err := json.Unmarshal(raw, &res); err != nil {
		t.Fatal(err)
	}
	snap := res.StructuredContent
	if res.IsError || !snap.Configured || snap.HostLabel != "hq-workstation" || !snap.DualLaneEnabled || !snap.OutcomesNegotiated {
		t.Fatalf("unexpected configured federation snapshot: %+v", res)
	}
	if !stub.lastQ.IncludeOffline {
		t.Fatalf("expected include_offline=true to propagate to FederationPeerDirectory")
	}
	if snap.Count != 2 || snap.EligibleCount != 1 || len(snap.Peers) != 2 {
		t.Fatalf("expected 2 peers (1 eligible), got count=%d eligible=%d len=%d", snap.Count, snap.EligibleCount, len(snap.Peers))
	}
	if snap.Peers[0].ProfileName != "gpu-farm-west" || !snap.Peers[0].SupportsGitRefRemote || snap.Peers[0].RTTMs != 14 || snap.Peers[0].FreeSlots != 12 {
		t.Fatalf("unexpected peer[0] telemetry: %+v", snap.Peers[0])
	}
	if snap.Peers[1].Online || snap.Peers[1].State != "reconnecting" || snap.Peers[1].IneligibleReason != "circuit_reconnecting" {
		t.Fatalf("unexpected peer[1] degraded state: %+v", snap.Peers[1])
	}
}

func TestComlinkUI_JSRuntimeBehavior(t *testing.T) {
	jsBin, jsName := findJSRuntime()
	if jsBin == "" {
		t.Skip("no local JS runtime (node or gjs) found on PATH")
	}

	readAsset := func(name string) []byte {
		t.Helper()
		b, err := fs.ReadFile(embeddedAssets, name)
		if err != nil {
			t.Fatalf("read embedded %s: %v", name, err)
		}
		return b
	}

	mod01 := readAsset("assets/js/01_format.js")
	mod02 := readAsset("assets/js/02_api.js")
	mod03 := readAsset("assets/js/03_ui.js")
	mod07 := readAsset("assets/js/07_boot.js")

	var script bytes.Buffer
	script.WriteString(`
globalThis.window = globalThis;
function assert(cond, msg) { if (!cond) { throw new Error('ASSERTION FAILED: ' + msg); } }
if (typeof globalThis.setTimeout !== 'function') {
  globalThis.setTimeout = function() { return 1; };
  globalThis.clearTimeout = function() {};
}
if (typeof globalThis.setInterval !== 'function') {
  globalThis.setInterval = function() { return 1; };
  globalThis.clearInterval = function() {};
}
if (typeof globalThis.requestAnimationFrame !== 'function') {
  globalThis.requestAnimationFrame = function(fn) { fn(); return 1; };
}
if (typeof globalThis.URLSearchParams !== 'function') {
  globalThis.URLSearchParams = function(raw) {
    this._map = {};
    const s = String(raw || '').replace(/^\?/, '');
    if (s) {
      s.split('&').forEach((kv) => {
        const idx = kv.indexOf('=');
        const k = idx >= 0 ? kv.slice(0, idx) : kv;
        const v = idx >= 0 ? kv.slice(idx + 1) : '';
        if (k) this._map[decodeURIComponent(k)] = decodeURIComponent(v);
      });
    }
  };
  globalThis.URLSearchParams.prototype.get = function(k) { return Object.prototype.hasOwnProperty.call(this._map, k) ? this._map[k] : null; };
  globalThis.URLSearchParams.prototype.set = function(k, v) { this._map[k] = String(v); };
  globalThis.URLSearchParams.prototype.toString = function() {
    return Object.keys(this._map).map((k) => encodeURIComponent(k) + '=' + encodeURIComponent(this._map[k])).join('&');
  };
}

function makeClassList(initial) {
  const set = new Set(String(initial || '').split(/\s+/).filter(Boolean));
  return {
    add: (...cls) => cls.forEach((c) => set.add(c)),
    remove: (...cls) => cls.forEach((c) => set.delete(c)),
    toggle: (c, force) => {
      if (force === undefined) {
        if (set.has(c)) { set.delete(c); return false; }
        set.add(c); return true;
      }
      if (force) set.add(c); else set.delete(c);
      return Boolean(force);
    },
    contains: (c) => set.has(c),
    toString: () => Array.from(set).join(' '),
  };
}

function makeEl(id, cls) {
  const listeners = {};
  const attrs = {};
  const el = {
    id,
    dataset: {},
    style: {},
    innerHTML: '',
    textContent: '',
    title: '',
    listeners,
    addEventListener: (ev, fn) => {
      if (!listeners[ev]) listeners[ev] = [];
      listeners[ev].push(fn);
    },
    dispatchClick: () => {
      (listeners.click || []).forEach((fn) => fn({ stopPropagation: () => {}, target: el }));
    },
    setAttribute: (k, v) => { attrs[k] = String(v); },
    getAttribute: (k) => attrs[k] || null,
    removeAttribute: (k) => { delete attrs[k]; },
    getBoundingClientRect: () => ({ left: 10, right: 200, top: 10, bottom: 100 }),
    closest: () => null,
    querySelectorAll: () => [],
  };
  let _className = cls || '';
  el.classList = makeClassList(_className);
  Object.defineProperty(el, 'className', {
    get: () => el.classList.toString(),
    set: (v) => { el.classList = makeClassList(v); },
  });
  return el;
}

const domIds = {
  'freshness-btn': makeEl('freshness-btn', 'freshness-btn'),
  'freshness-dot': makeEl('freshness-dot', 'status-dot muted'),
  'freshness-label': makeEl('freshness-label', 'freshness-label tnum'),
  'freshness-mesh-badge': makeEl('freshness-mesh-badge', 'mesh-badge tnum hidden'),
  'freshness-popover': makeEl('freshness-popover', 'popover hidden'),
  'freshness-popover-body': makeEl('freshness-popover-body', 'popover-body muted-text'),
  'freshness-mesh-section': makeEl('freshness-mesh-section', 'mesh-section hidden'),
  'freshness-mesh-summary': makeEl('freshness-mesh-summary', 'mesh-summary'),
  'freshness-mesh-alert': makeEl('freshness-mesh-alert', 'mesh-alert hidden'),
  'freshness-mesh-peers': makeEl('freshness-mesh-peers', 'mesh-peers-list'),
  'btn-popover-refresh-creds': makeEl('btn-popover-refresh-creds', 'btn-primary btn-sm hidden'),
  'btn-manual-sync': makeEl('btn-manual-sync', 'btn-ghost btn-sm'),
  'connection-banner': makeEl('connection-banner', 'inline-banner err hidden'),
  'connection-banner-text': makeEl('connection-banner-text', ''),
  'btn-refresh-creds': makeEl('btn-refresh-creds', 'btn-primary btn-sm hidden'),
  'btn-retry-connection': makeEl('btn-retry-connection', 'btn-secondary btn-sm'),
};

globalThis.document = {
  hidden: false,
  getElementById: (id) => domIds[id] || null,
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: () => {},
  createElement: () => makeEl('dyn', ''),
};
globalThis.location = { search: '', pathname: '/' };
globalThis.addEventListener = () => {};
globalThis.innerWidth = 420;
globalThis.fetch = () => Promise.resolve({
  ok: true,
  status: 200,
  headers: { get: () => '' },
  json: () => Promise.resolve({ ls_connected: true, model_count: 0, active_swarms: 0, active_runs: 0, models: [] }),
});
let credRefreshCalls = 0;
globalThis.sidecar = {
  auth: {
    requestCredentialRefresh: () => { credRefreshCalls += 1; },
  },
};
`)
	script.Write(mod01)
	script.WriteByte('\n')
	script.Write(mod02)
	script.WriteByte('\n')
	script.Write(mod03)
	script.WriteByte('\n')
	script.WriteString(`
// Stub N.swarm and N.dag before loading 07_boot.js.
window.__nectere.swarm = {
  bindEvents: () => {},
  refresh: () => Promise.resolve(),
  refreshUsage: () => {},
  refreshPeers: () => {},
  renderSwitcherList: () => {},
  renderMembers: () => {},
  updateTabTitle: () => {},
  reflow: () => {},
  closeInspector: () => false,
  closeDetails: () => {},
};
window.__nectere.dag = {
  bindEvents: () => {},
  loadPipelines: () => {},
  loadRuns: () => {},
  pollActiveRun: () => {},
  updateTabTitle: () => {},
  reflow: () => {},
  closeInspector: () => {},
};
`)
	script.Write(mod07)
	script.WriteByte('\n')
	script.WriteString(`
const N = window.__nectere;
N.state.lastSyncAt = Date.now();
N.state.streamMode = 'sse';

// Override N.api.fetch to test all live Comlink states cleanly (sync Promise microtasks).
let nextFetchHandler = null;
N.api.fetch = (path, opts) => nextFetchHandler(path, opts);

function runPromise(p) {
  let done = false;
  let err = null;
  p.then(() => { done = true; }, (e) => { err = e; done = true; });
  if (typeof imports !== 'undefined' && imports.gi && imports.gi.GLib) {
    const ctx = imports.gi.GLib.MainContext.default();
    while (!done) ctx.iteration(true);
  }
  if (err) throw err;
}

// Scenario 1: Standalone 503 on /api/mcp/call -> graceful hide, zero banner errors.
nextFetchHandler = (path) => {
  if (path === '/api/mcp/call') {
    const e = new Error('MCP executor unavailable');
    e.status = 503;
    return Promise.reject(e);
  }
  return Promise.resolve({ ls_connected: true, model_count: 2, active_swarms: 0, active_runs: 0 });
};
runPromise(N.refreshFederationPeers(true));
assert(domIds['freshness-mesh-badge'].classList.contains('hidden'), 'standalone 503 hides mesh badge');
assert(domIds['freshness-mesh-section'].classList.contains('hidden'), 'standalone 503 hides mesh section');
assert(domIds['connection-banner'].classList.contains('hidden'), 'standalone 503 keeps banner hidden');
assert(domIds['btn-popover-refresh-creds'].classList.contains('hidden'), 'standalone 503 hides popover cred button');

// Scenario 2: Unconfigured Comlink -> hidden cleanly.
nextFetchHandler = (path) => Promise.resolve({
  isError: false,
  structuredContent: { configured: false, count: 0, eligible_count: 0, peers: [] },
});
runPromise(N.refreshFederationPeers(true));
assert(domIds['freshness-mesh-badge'].classList.contains('hidden'), 'unconfigured hides mesh badge');
assert(domIds['freshness-mesh-section'].classList.contains('hidden'), 'unconfigured hides mesh section');
assert(domIds['connection-banner'].classList.contains('hidden'), 'unconfigured keeps banner hidden');

// Scenario 3: Configured healthy mesh (2/2 online, git_ref + dual_lane + RTT + slots).
let lastMcpBody = null;
nextFetchHandler = (path, opts) => {
  if (path === '/api/mcp/call') {
    lastMcpBody = JSON.parse(opts.body);
    return Promise.resolve({
      isError: false,
      structuredContent: {
        configured: true,
        self_number: 'mother00self000011112222',
        host_label: 'hq-workstation',
        dual_lane_enabled: true,
        outcomes_negotiated: true,
        count: 2,
        eligible_count: 2,
        peers: [
          {
            peer_number: 'mother00alpha00011112222',
            peer_short_id: 'mother00alpha000',
            profile_name: 'gpu-farm-west',
            online: true,
            state: 'online',
            hello_verified: true,
            role_hint: 'verifier_farm',
            free_slots: 12,
            max_local_workers: 16,
            rtt_ms: 14,
            supports_git_ref_remote: true,
            dual_lane_active: true,
          },
          {
            peer_number: 'mother00beta000011112222',
            peer_short_id: 'mother00beta0000',
            profile_name: 'worker-east',
            online: true,
            state: 'online',
            hello_verified: true,
            role_hint: 'worker',
            free_slots: 6,
            max_local_workers: 8,
            rtt_ms: 28,
            supports_git_ref_remote: false,
            dual_lane_active: false,
          },
        ],
      },
    });
  }
  return Promise.resolve({});
};
runPromise(N.refreshFederationPeers(true));
assert(lastMcpBody && lastMcpBody.name === 'nex_federation_peers', 'queried nex_federation_peers');
assert(lastMcpBody.arguments && lastMcpBody.arguments.include_offline === true, 'passed include_offline=true');
assert(!domIds['freshness-mesh-badge'].classList.contains('hidden'), 'healthy mesh shows badge');
assert(domIds['freshness-mesh-badge'].textContent === 'Mesh 2/2', 'badge shows Mesh 2/2, got ' + domIds['freshness-mesh-badge'].textContent);
assert(domIds['freshness-mesh-badge'].classList.contains('is-ok'), 'healthy badge has is-ok');
assert(!domIds['freshness-mesh-section'].classList.contains('hidden'), 'healthy mesh shows popover section');
assert(domIds['freshness-mesh-summary'].innerHTML.includes('2/2'), 'summary shows 2/2 online');
assert(domIds['freshness-mesh-summary'].innerHTML.includes('git_ref'), 'summary shows git_ref');
assert(domIds['freshness-mesh-summary'].innerHTML.includes('dual_lane'), 'summary shows dual_lane');
assert(domIds['freshness-mesh-peers'].innerHTML.includes('gpu-farm-west'), 'peers list shows host label');
assert(domIds['freshness-mesh-peers'].innerHTML.includes('mother00alpha000'), 'peers list shows short ID');
assert(domIds['freshness-mesh-peers'].innerHTML.includes('12/16 slots'), 'peers list shows free/max slots');
assert(domIds['freshness-mesh-peers'].innerHTML.includes('14ms RTT'), 'peers list shows RTT ms');
assert(domIds['btn-popover-refresh-creds'].classList.contains('hidden'), 'healthy mesh hides popover cred CTA');
assert(domIds['connection-banner'].classList.contains('hidden'), 'healthy mesh hides connection banner');

// Scenario 4: Degraded mesh (1/2 online + auth/circuit issue) -> proactive Refresh credentials CTA!
nextFetchHandler = () => Promise.resolve({
  isError: false,
  structuredContent: {
    configured: true,
    host_label: 'hq-workstation',
    dual_lane_enabled: true,
    count: 2,
    eligible_count: 1,
    peers: [
      {
        peer_number: 'mother00alpha00011112222',
        peer_short_id: 'mother00alpha000',
        profile_name: 'gpu-farm-west',
        online: true,
        state: 'online',
        hello_verified: true,
        free_slots: 12,
        max_local_workers: 16,
        rtt_ms: 14,
        supports_git_ref_remote: true,
      },
      {
        peer_number: 'mother00beta000011112222',
        peer_short_id: 'mother00beta0000',
        profile_name: 'laptop-edge',
        online: false,
        state: 'reconnecting',
        hello_verified: false,
        ineligible_reason: 'gcert_expired',
        free_slots: 0,
        max_local_workers: 8,
        rtt_ms: 85,
      },
    ],
  },
});
runPromise(N.refreshFederationPeers(true));
assert(domIds['freshness-mesh-badge'].textContent === 'Mesh 1/2', 'degraded badge shows Mesh 1/2');
assert(domIds['freshness-mesh-badge'].classList.contains('is-err'), 'auth error badge shows is-err');
assert(!domIds['btn-popover-refresh-creds'].classList.contains('hidden'), 'degraded mesh surfaces popover Refresh credentials CTA');
assert(!domIds['connection-banner'].classList.contains('hidden'), 'degraded mesh reveals connection banner');
assert(!domIds['btn-refresh-creds'].classList.contains('hidden'), 'degraded mesh reveals banner Refresh credentials CTA');

// Clicking either CTA invokes window.sidecar.auth.requestCredentialRefresh().
domIds['btn-popover-refresh-creds'].dispatchClick();
domIds['btn-refresh-creds'].dispatchClick();
assert(credRefreshCalls === 2, 'expected 2 requestCredentialRefresh calls, got ' + credRefreshCalls);

// Scenario 5: Offline peer without explicit auth keyword -> warn badge/banner + proactive Refresh credentials CTA.
nextFetchHandler = () => Promise.resolve({
  isError: false,
  structuredContent: {
    configured: true,
    host_label: 'hq-workstation',
    dual_lane_enabled: false,
    count: 2,
    eligible_count: 1,
    peers: [
      {
        peer_number: 'mother00alpha00011112222',
        peer_short_id: 'mother00alpha000',
        profile_name: 'gpu-farm-west',
        online: true,
        state: 'online',
        hello_verified: true,
        free_slots: 12,
        max_local_workers: 16,
        rtt_ms: 14,
      },
      {
        peer_number: 'mother00gamma00011112222',
        peer_short_id: 'mother00gamma000',
        profile_name: 'desk-linux',
        online: false,
        state: 'offline',
        ineligible_reason: 'no_circuit',
        free_slots: 0,
        max_local_workers: 8,
      },
    ],
  },
});
runPromise(N.refreshFederationPeers(true));
assert(domIds['freshness-mesh-badge'].textContent === 'Mesh 1/2', 'offline peer badge shows Mesh 1/2');
assert(domIds['freshness-mesh-badge'].classList.contains('is-warn'), 'offline peer badge shows is-warn');
assert(domIds['connection-banner'].classList.contains('warn'), 'offline peer reveals warn banner');
assert(!domIds['connection-banner'].classList.contains('hidden'), 'offline peer banner visible');
assert(!domIds['btn-popover-refresh-creds'].classList.contains('hidden'), 'offline peer shows popover Refresh credentials CTA');
assert(!domIds['btn-refresh-creds'].classList.contains('hidden'), 'offline peer shows banner Refresh credentials CTA');
`)

	tmpDir := t.TempDir()
	testPath := filepath.Join(tmpDir, "comlink_ui_runtime_test.js")
	if err := os.WriteFile(testPath, script.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(jsBin, testPath)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%s comlink UI JS runtime test failed: %v\n%s", jsName, err, string(out))
	}
}
