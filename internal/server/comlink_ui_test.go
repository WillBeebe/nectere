package server

import (
	"context"
	"net/http"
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
func (s *comlinkUIStubFederation) FederationStatus() swarm.FederationStatusSnapshot { return s.status }
func (s *comlinkUIStubFederation) ListFederationPeersForSwarm(_ context.Context, req swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	s.lastQ = req
	out := make([]swarm.FederationPeerInfo, 0, len(s.peers))
	for _, p := range s.peers {
		if req.IncludeOffline || p.Online {
			out = append(out, p)
		}
	}
	return out, nil
}

func TestComlinkUI_EmbeddedAssetContracts(t *testing.T) {
	h := newServerTestHarness(t, false, func(c *Config) {
		c.Token = "tok-comlink-ui"
		mgr, err := engine.NewManager(c.LS, c.DataDir)
		if err != nil {
			t.Fatal(err)
		}
		c.Manager = mgr
	})
	ts := mustLiveServer(t, h.Handler)

	var stylesCSS string
	for _, tc := range []struct {
		label, path string
		wants       []string
	}{
		{"index.html", "/", []string{`id="app-topbar"`, `id="freshness-anchor"`, `id="freshness-btn"`, `id="freshness-mesh-badge"`, `id="freshness-popover"`, `id="freshness-mesh-section"`, `id="freshness-mesh-summary"`, `id="freshness-mesh-alert"`, `id="freshness-mesh-peers"`, `id="btn-popover-refresh-creds"`, `id="connection-banner"`, `id="btn-refresh-creds"`, `id="swarm-hero-actions"`, `id="swarm-switcher-bar"`, `id="sw-inspector-head"`, `id="sw-detail-status-pill"`, `id="sw-detail-hmetrics"`}},
		{"app.js", "/app.js", []string{"/api/mcp/call", "nex_federation_peers", "include_offline", "structuredContent", "refreshFederationPeers", "renderFederationMesh", "computeFederationSummary", "syncConnectionBanner", "isCredentialErrorText", "isPeerDegraded", "isPeerAuthError", "supports_git_ref_remote", "dual_lane_enabled", "dual_lane_active", "rtt_ms", "free_slots", "max_local_workers", "peer_short_id", "host_label", "profile_name", "role_hint", "btn-popover-refresh-creds", "btn-refresh-creds", "requestCredentialRefresh"}},
		{"preload.js", "/preload.js", []string{"request-credential-refresh"}},
		{"styles.css", "/styles.css", []string{".mesh-badge", ".freshness-btn .mesh-badge", "#freshness-popover.has-mesh", ".mesh-section", ".mesh-summary", ".mesh-summary-head", ".mesh-summary-caps", ".mesh-alert", ".mesh-peers-list", ".mesh-peer-row", ".mesh-peer-top", ".mesh-peer-label", ".mesh-peer-id", ".mesh-peer-state", ".mesh-peer-meta", ".switcher-triage-bar", ".filter-chip", ".switcher-card-top", ".run-picker-item.is-err", ".stripe-card", ".h-metrics", ".el-badge", ".board-step-bar.is-mini", ".dock-prog-bar", ".dock-prog-seg", ".dock-prog-rail", ".dock-prog-ball", ".dock-task-accent"}},
	} {
		txt := fetchLiveText(t, ts.URL, tc.path)
		assertContainsAll(t, tc.label, txt, tc.wants...)
		if tc.path == "/styles.css" {
			stylesCSS = txt
		}
	}
	if strings.Contains(stylesCSS, "--vscode-") {
		t.Errorf("styles.css must not reference legacy --vscode-* tokens")
	}
	for _, m := range regexp.MustCompile(`font-size:\s*([0-9]+(?:\.[0-9]+)?)px`).FindAllStringSubmatch(stylesCSS, -1) {
		if sz, err := strconv.ParseFloat(m[1], 64); err == nil && sz < 12.0 {
			t.Errorf("styles.css has sub-12px font-size: %s", m[0])
		}
	}
	defined := map[string]bool{}
	for _, m := range regexp.MustCompile(`(--[a-zA-Z0-9_-]+)\s*:`).FindAllStringSubmatch(stylesCSS, -1) {
		defined[m[1]] = true
	}
	allowedHostTokens := map[string]bool{}
	for _, tok := range strings.Fields("--background --content --card --card-border --secondary --muted --foreground --secondary-foreground --muted-foreground --placeholder --primary --primary-foreground --accent --accent-foreground --border --destructive --destructive-foreground") {
		allowedHostTokens[tok] = true
	}
	for _, m := range regexp.MustCompile(`var\(\s*(--[a-zA-Z0-9_-]+)`).FindAllStringSubmatch(stylesCSS, -1) {
		if !defined[m[1]] && !allowedHostTokens[m[1]] {
			t.Errorf("styles.css references non-standard external CSS token %q", m[1])
		}
	}
}

func TestComlinkUI_FederationPeersMCPEndpoint(t *testing.T) {
	const tok = "comlink-mcp-tok"
	mcpBody := map[string]any{"name": "nex_federation_peers", "arguments": map[string]any{"include_offline": true}}
	hStandalone := newServerTestHarness(t, false, func(c *Config) { c.Token = tok })
	tsStandalone := mustLiveServer(t, hStandalone.Handler)
	if code, _, _ := hStandalone.doLive(t, tsStandalone.URL, http.MethodPost, "/api/mcp/call", mcpBody); code != http.StatusServiceUnavailable {
		t.Fatalf("standalone POST /api/mcp/call got %d, want 503", code)
	}

	h := newServerTestHarness(t, true, func(c *Config) { c.Token = tok; c.MCP = &mcp.Executor{LS: &tkStubLS{}, Token: tok} })
	ts := mustLiveServer(t, h.Handler)
	type mcpPeersResp struct {
		IsError           bool                          `json:"isError"`
		StructuredContent swarm.FederationPeersSnapshot `json:"structuredContent"`
	}
	callPeers := func() mcpPeersResp {
		t.Helper()
		var res mcpPeersResp
		if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/mcp/call", mcpBody, &res); code != http.StatusOK {
			t.Fatalf("POST /api/mcp/call got %d", code)
		}
		return res
	}
	if res := callPeers(); res.IsError || res.StructuredContent.Configured || res.StructuredContent.Count != 0 {
		t.Fatalf("expected unconfigured snapshot, got %+v", res)
	}

	stub := &comlinkUIStubFederation{
		status: swarm.FederationStatusSnapshot{Configured: true, SelfNumber: "mother00self000011112222", HostLabel: "hq-workstation", DualLaneEnabled: true, OutcomesNegotiated: true, MaxCalls: 128},
		peers: []swarm.FederationPeerInfo{
			{PeerNumber: "mother00alpha00011112222", PeerShortID: "mother00alpha000", State: "online", Online: true, ProtoVersion: 2, HelloVerified: true, DualLaneActive: true, Eligible: true, RoleHint: "verifier_farm", FreeSlots: 12, MaxLocalWorkers: 16, RTTMs: 14, SupportsGitRefRemote: true, ProfileName: "gpu-farm-west", ProfileVerified: true},
			{PeerNumber: "mother00beta000011112222", PeerShortID: "mother00beta0000", State: "reconnecting", ProtoVersion: 2, IneligibleReason: "circuit_reconnecting", RoleHint: "worker", MaxLocalWorkers: 8, RTTMs: 85, ProfileName: "laptop-edge"},
		},
	}
	h.Swarms.SetFederationDispatcher(stub)

	res := callPeers()
	snap := res.StructuredContent
	if res.IsError || !snap.Configured || snap.HostLabel != "hq-workstation" || !snap.DualLaneEnabled || !snap.OutcomesNegotiated ||
		!stub.lastQ.IncludeOffline || snap.Count != 2 || snap.EligibleCount != 1 || len(snap.Peers) != 2 ||
		snap.Peers[0].ProfileName != "gpu-farm-west" || !snap.Peers[0].SupportsGitRefRemote || snap.Peers[0].RTTMs != 14 || snap.Peers[0].FreeSlots != 12 ||
		snap.Peers[1].Online || snap.Peers[1].State != "reconnecting" || snap.Peers[1].IneligibleReason != "circuit_reconnecting" {
		t.Fatalf("unexpected configured federation response: lastQ=%+v res=%+v", stub.lastQ, res)
	}
}

func TestComlinkUI_JSRuntimeBehavior(t *testing.T) {
	prelude := jsDOMShim + `
// The boot module owns recurring UI timers; this harness drives refreshes.
globalThis.setTimeout = () => 1; globalThis.clearTimeout = () => {};
globalThis.setInterval = () => 1; globalThis.clearInterval = () => {};
globalThis.BroadcastChannel = undefined;
const domIds = {};
for (const [id, cls] of [
  ['freshness-btn', 'freshness-btn'], ['freshness-dot', 'status-dot muted'], ['freshness-label', 'freshness-label tnum'],
  ['freshness-mesh-badge', 'mesh-badge tnum hidden'], ['freshness-popover', 'popover hidden'],
  ['freshness-popover-body', 'popover-body muted-text'], ['freshness-mesh-section', 'mesh-section hidden'],
  ['freshness-mesh-summary', 'mesh-summary'], ['freshness-mesh-alert', 'mesh-alert hidden'],
  ['freshness-mesh-peers', 'mesh-peers-list'], ['btn-popover-refresh-creds', 'btn-primary btn-sm hidden'],
  ['btn-manual-sync', 'btn-ghost btn-sm'], ['connection-banner', 'inline-banner err hidden'],
  ['connection-banner-text', ''], ['btn-refresh-creds', 'btn-primary btn-sm hidden'], ['btn-retry-connection', 'btn-secondary btn-sm'],
]) domIds[id] = makeEl(id, cls);
globalThis.document = { hidden: false, getElementById: (id) => domIds[id] || null, querySelector: () => null, querySelectorAll: () => [], addEventListener: () => {}, createElement: () => makeEl('dyn', '') };
globalThis.location = { search: '', pathname: '/' }; globalThis.addEventListener = () => {}; globalThis.innerWidth = 420;
globalThis.fetch = () => Promise.resolve({ ok: true, status: 200, headers: { get: () => '' }, json: () => Promise.resolve({ ls_connected: true, model_count: 0, active_swarms: 0, active_runs: 0, models: [] }) });
let credRefreshCalls = 0;
globalThis.sidecar = { auth: { requestCredentialRefresh: () => { credRefreshCalls += 1; } } };
`
	swarmDagStubs := `
window.__nectere.swarm = { bindEvents: () => {}, refresh: () => Promise.resolve(), refreshUsage: () => {}, refreshPeers: () => {}, renderSwitcherList: () => {}, renderMembers: () => {}, updateTabTitle: () => {}, reflow: () => {}, closeInspector: () => false, closeDetails: () => {} };
`
	body := `
runPromise((async () => {
// Let bootstrap requests finish before replacing the API and asserting cases.
await new Promise((resolve) => {
  if (typeof setImmediate === 'function') setImmediate(resolve);
  else imports.gi.GLib.idle_add(imports.gi.GLib.PRIORITY_DEFAULT_IDLE, () => { resolve(); return false; });
});
const N = window.__nectere; N.state.lastSyncAt = Date.now(); N.state.streamMode = 'sse';
domIds['freshness-popover'].classList.remove('hidden');
let nextFetchHandler = null; N.api.fetch = (path, opts) => nextFetchHandler(path, opts);
const mkAlpha = () => ({ peer_number: 'mother00alpha00011112222', peer_short_id: 'mother00alpha000', profile_name: 'gpu-farm-west', online: true, state: 'online', hello_verified: true, free_slots: 12, max_local_workers: 16, rtt_ms: 14 });
const mkMesh = (peers, dual, elig) => Promise.resolve({ isError: false, structuredContent: { configured: true, self_number: 'mother00self000011112222', host_label: 'hq-workstation', dual_lane_enabled: dual, outcomes_negotiated: true, count: peers.length, eligible_count: elig, peers } });
const assertHidden = (why, ...ids) => ids.forEach((id) => assert(domIds[id].classList.contains('hidden'), why + ' hides ' + id));
const assertShown = (why, ...ids) => ids.forEach((id) => assert(!domIds[id].classList.contains('hidden'), why + ' shows ' + id));

nextFetchHandler = (path) => path === '/api/mcp/call' ? Promise.reject(Object.assign(new Error('MCP unavailable'), { status: 503 })) : Promise.resolve({ ls_connected: true, model_count: 2, active_swarms: 0, active_runs: 0 });
await N.refreshFederationPeers(true);
assertHidden('standalone 503', 'freshness-mesh-badge', 'freshness-mesh-section', 'connection-banner', 'btn-popover-refresh-creds');

nextFetchHandler = () => Promise.resolve({ isError: false, structuredContent: { configured: false, count: 0, eligible_count: 0, peers: [] } });
await N.refreshFederationPeers(true);
assertHidden('unconfigured', 'freshness-mesh-badge', 'freshness-mesh-section', 'connection-banner');

let lastMcpBody = null;
nextFetchHandler = (path, opts) => path === '/api/mcp/call'
  ? (lastMcpBody = JSON.parse(opts.body), mkMesh([{ ...mkAlpha(), role_hint: 'verifier_farm', supports_git_ref_remote: true, dual_lane_active: true }, { peer_number: 'mother00beta000011112222', peer_short_id: 'mother00beta0000', profile_name: 'worker-east', online: true, state: 'online', hello_verified: true, role_hint: 'worker', free_slots: 6, max_local_workers: 8, rtt_ms: 28 }], true, 2))
  : Promise.resolve({});
await N.refreshFederationPeers(true);
assert(lastMcpBody?.name === 'nex_federation_peers' && lastMcpBody?.arguments?.include_offline === true, 'queried nex_federation_peers');
assertShown('healthy', 'freshness-mesh-badge', 'freshness-mesh-section');
assert(domIds['freshness-mesh-badge'].textContent === 'Mesh 2/2' && domIds['freshness-mesh-badge'].classList.contains('is-ok'), 'healthy badge');
for (const s of ['2/2', '18/24 remote free (6 busy)', 'git_ref', 'dual_lane', 'mesh-policy-seg', 'data-pref-mesh-policy="auto_resource"']) assert(domIds['freshness-mesh-summary'].innerHTML.includes(s), 'summary ' + s);
for (const s of ['gpu-farm-west', 'mother00alpha000', '12/16 free · 4 busy', '14ms RTT', 'mesh-slot-crown', 'mesh-card-edge', 'mesh-heat-wash', 'is-crown-card']) assert(domIds['freshness-mesh-peers'].innerHTML.includes(s), 'peers ' + s);
N.ui.setProgressStyle('equalizer', { persist: false });
N.ui.renderFederationMesh();
assert(domIds['freshness-mesh-peers'].innerHTML.includes('data-progress-style="equalizer"') && domIds['freshness-mesh-peers'].innerHTML.includes('ms-eq-1'), 'mesh crown syncs with progress style');
N.ui.setProgressStyle('breakout', { persist: false });
assertHidden('healthy', 'btn-popover-refresh-creds', 'connection-banner');

nextFetchHandler = () => mkMesh([{ ...mkAlpha(), supports_git_ref_remote: true }, { peer_number: 'mother00beta000011112222', peer_short_id: 'mother00beta0000', profile_name: 'laptop-edge', online: false, state: 'reconnecting', hello_verified: false, ineligible_reason: 'auth_expired', free_slots: 0, max_local_workers: 8, rtt_ms: 85 }], true, 1);
await N.refreshFederationPeers(true);
assert(domIds['freshness-mesh-badge'].textContent === 'Mesh 1/2' && domIds['freshness-mesh-badge'].classList.contains('is-err'), 'degraded badge');
assertShown('degraded', 'btn-popover-refresh-creds', 'connection-banner', 'btn-refresh-creds');
domIds['btn-popover-refresh-creds'].dispatchClick(); domIds['btn-refresh-creds'].dispatchClick();
assert(credRefreshCalls === 2, '2 refresh calls');

nextFetchHandler = () => mkMesh([mkAlpha(), { peer_number: 'mother00gamma00011112222', peer_short_id: 'mother00gamma000', profile_name: 'desk-linux', online: false, state: 'offline', ineligible_reason: 'no_circuit', free_slots: 0, max_local_workers: 8 }], false, 1);
await N.refreshFederationPeers(true);
assert(domIds['freshness-mesh-badge'].textContent === 'Mesh 1/2' && domIds['freshness-mesh-badge'].classList.contains('is-warn') && domIds['connection-banner'].classList.contains('warn'), 'offline warn');
assertShown('offline', 'connection-banner');
assertHidden('offline hides cred refresh', 'btn-popover-refresh-creds', 'btn-refresh-creds');
assert(domIds['connection-banner-text'].textContent.includes('Check that remote peers are running and reachable.'), 'generic offline hint');
assert(domIds['freshness-mesh-alert'].textContent.includes('Check that remote peers are running and reachable.'), 'generic popover hint');
assert(!/fido2|\bssh\b/i.test(domIds['connection-banner-text'].textContent + ' ' + domIds['freshness-mesh-alert'].textContent), 'no transport-specific cred hint in default UI');

N.state.health = { ls_connected: true, mesh_degraded_hint: 'Check custom VPN session.' };
N.ui.renderFederationMesh();
N.ui.syncConnectionBanner();
assert(domIds['connection-banner-text'].textContent.includes('Check custom VPN session.'), 'overlay banner hint');
assert(domIds['freshness-mesh-alert'].textContent.includes('Check custom VPN session.'), 'overlay popover hint');

// Bridge lifecycle states: connecting, reconnecting, unavailable, and credential error in last_error.
N.state.health = { ls_connected: true };
const summary = () => (N.ui.computeFederationSummary || N._uiInternals.computeFederationSummary)();

nextFetchHandler = () => Promise.resolve({ isError: false, structuredContent: { configured: true, bridge_state: 'connecting', count: 0, eligible_count: 0, peers: [] } });
await N.refreshFederationPeers(true);
assertShown('connecting', 'freshness-mesh-badge', 'freshness-mesh-section');
assert(domIds['freshness-mesh-badge'].textContent.toLowerCase().includes('connecting') && domIds['freshness-mesh-badge'].classList.contains('is-warn'), 'connecting badge: ' + domIds['freshness-mesh-badge'].textContent);
assert(!domIds['freshness-mesh-peers'].innerHTML.toLowerCase().includes('unconfigured') && !domIds['freshness-mesh-peers'].innerHTML.includes('No federation peers configured'), 'connecting does not say unconfigured: ' + domIds['freshness-mesh-peers'].innerHTML);
assert(summary().needsCredRefresh === false, 'connecting without error does not request cred refresh');
assertHidden('connecting hides cred refresh and banner', 'btn-popover-refresh-creds', 'connection-banner');

nextFetchHandler = () => Promise.resolve({ isError: false, structuredContent: { configured: true, bridge_state: 'reconnecting', reconnect_attempt: 3, last_error: 'dial timeout', next_retry_at: '2026-12-15T04:20:00Z', count: 0, eligible_count: 0, peers: [] } });
await N.refreshFederationPeers(true);
assertShown('reconnecting', 'freshness-mesh-badge', 'freshness-mesh-section', 'connection-banner');
assert(domIds['freshness-mesh-badge'].textContent.includes('reconnecting') && domIds['freshness-mesh-badge'].classList.contains('is-warn'), 'reconnecting badge');
assert(domIds['connection-banner'].classList.contains('warn') && domIds['connection-banner-text'].textContent.includes('attempt 3') && domIds['connection-banner-text'].textContent.includes('dial timeout'), 'reconnecting banner: ' + domIds['connection-banner-text'].textContent);
assert(summary().needsCredRefresh === false, 'non-auth reconnecting does not request cred refresh');
assertHidden('reconnecting non-auth hides cred refresh', 'btn-popover-refresh-creds', 'btn-refresh-creds');

nextFetchHandler = () => Promise.resolve({ isError: false, structuredContent: { configured: true, bridge_state: 'unavailable', last_error: 'connection refused', count: 0, eligible_count: 0, peers: [] } });
await N.refreshFederationPeers(true);
assertShown('unavailable', 'freshness-mesh-badge', 'freshness-mesh-section', 'connection-banner');
assert(domIds['freshness-mesh-badge'].textContent.includes('unavailable') && domIds['freshness-mesh-badge'].classList.contains('is-err'), 'unavailable badge');
assert(domIds['connection-banner'].classList.contains('err') && domIds['connection-banner-text'].textContent.includes('connection refused'), 'unavailable banner: ' + domIds['connection-banner-text'].textContent);
assert(summary().needsCredRefresh === false, 'non-auth unavailable does not request cred refresh');

nextFetchHandler = () => Promise.resolve({ isError: false, structuredContent: { configured: true, bridge_state: 'unavailable', last_error: 'auth_err: cert expired at file:///projects/example/key.pem', count: 0, eligible_count: 0, peers: [] } });
await N.refreshFederationPeers(true);
assert(summary().needsCredRefresh === true, 'credential error in last_error sets needsCredRefresh');
assertShown('auth last_error shows cred refresh', 'btn-popover-refresh-creds', 'btn-refresh-creds', 'connection-banner');
assert(!domIds['connection-banner-text'].textContent.includes('file:///projects/example'), 'last_error paths redacted in banner');

nextFetchHandler = () => Promise.resolve({ isError: false, structuredContent: { configured: false, count: 0, eligible_count: 0, peers: [] } });
await N.refreshFederationPeers(true);
assertHidden('unconfigured after lifecycle', 'freshness-mesh-badge', 'freshness-mesh-section', 'connection-banner');
})());
`
	runJSHarness(t, "comlink_ui_runtime_test",
		appJSFixtureAssets("format", "api", "ui", "js:"+swarmDagStubs, "boot"),
		false, prelude, body)
}

func TestPeersDropdownP1_ThreeTabGlassHub_JSRuntime(t *testing.T) {
	prelude := jsDOMShim + `
const domIds = {};
const makeTreeEl = (id, cls) => {
  const el = makeEl(id, cls);
  el.children = [];
  const origSetHtml = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(el), 'innerHTML') || null;
  el.removeChild = (c) => {
    const i = el.children.indexOf(c);
    if (i >= 0) el.children.splice(i, 1);
    if (c && c.parentNode === el) c.parentNode = null;
    el.firstChild = el.firstElementChild = el.children[0] || null;
    return c;
  };
  el.appendChild = (c) => {
    if (c && c.parentNode && c.parentNode !== el && c.parentNode.removeChild) c.parentNode.removeChild(c);
    if (c) { c.parentNode = el; if (c.id) domIds[c.id] = c; if (!el.children.includes(c)) el.children.push(c); }
    el.firstChild = el.firstElementChild = el.children[0] || null;
    return c;
  };
  el.insertBefore = (c, ref) => {
    if (ref !== null && ref !== undefined && ref.parentNode !== el) {
      throw new Error("Failed to execute 'insertBefore' on 'Node': The node before which the new node is to be inserted is not a child of this node.");
    }
    if (c && c.parentNode && c.parentNode !== el && c.parentNode.removeChild) c.parentNode.removeChild(c);
    if (c) { c.parentNode = el; if (c.id) domIds[c.id] = c; }
    const oldIdx = el.children.indexOf(c);
    if (oldIdx >= 0) el.children.splice(oldIdx, 1);
    const idx = ref ? el.children.indexOf(ref) : -1;
    if (idx >= 0) el.children.splice(idx, 0, c);
    else el.children.push(c);
    el.firstChild = el.firstElementChild = el.children[0] || null;
    return c;
  };
  el.querySelectorAll = () => [];
  el.querySelector = () => null;
  if (id) domIds[id] = el;
  return el;
};
for (const [id, cls] of [
  ['tab-swarm', 'tab-panel active'], ['subtab-overview', 'subtab-panel active'],
  ['app-topbar', 'topbar'], ['freshness-anchor', 'popover-anchor'],
  ['swarm-hero-header', ''], ['swarm-hero-actions', 'header-actions'],
  ['btn-swarm-peek-coord', 'btn-ghost btn-sm'], ['sw-summary-peers', 'summary-stat hidden'],
  ['peers-drawer-dot', 'status-dot ok'], ['peers-drawer-repo', 'peers-hub-repo'],
  ['peers-drawer-meta', 'muted-text mono peers-drawer-meta'], ['peers-drawer-status', 'pill pill-ok'],
  ['peers-tab-peers', 'peers-tab-btn active'], ['peers-tab-bus', 'peers-tab-btn'], ['peers-tab-send', 'peers-tab-btn'],
  ['peers-overlap-banner', 'peers-ov-banner hidden'], ['peers-drawer-body', 'peers-drawer-body'],
  ['peers-composer-form', 'peers-composer hidden'], ['peers-msg-to', 'peers-select'],
  ['peers-msg-intent', 'peers-select'], ['peers-msg-paths', 'peers-input'],
  ['peers-msg-text', 'peers-input'], ['btn-peers-msg-send', 'btn-primary btn-sm'],
  ['btn-refresh-swarm-peers', 'btn-ghost btn-icon'], ['btn-close-swarm-peers', 'btn-ghost btn-icon'],
]) makeTreeEl(id, cls);
domIds['app-topbar'].appendChild(domIds['freshness-anchor']);
domIds['swarm-hero-actions'].appendChild(domIds['btn-swarm-peek-coord']);
domIds['peers-tab-peers'].dataset.peersTab = 'peers';
domIds['peers-tab-bus'].dataset.peersTab = 'bus';
domIds['peers-tab-send'].dataset.peersTab = 'send';
globalThis.document = {
  hidden: false, hasFocus: () => true, activeElement: null,
  getElementById: (id) => domIds[id] || null,
  querySelector: (sel) => (sel === '#swarm-hero-header .header-actions' ? domIds['swarm-hero-actions'] : null),
  querySelectorAll: () => [],
  addEventListener: () => {},
  createElement: (tag) => makeTreeEl('', ''),
};
globalThis.location = { search: '', pathname: '/' };
globalThis.addEventListener = () => {};
`
	body := `
const N = window.__nectere;
const store = N.store;
N.ui.bindStoreSubscriptions?.();
N.swarm.bindStoreSubscriptions?.();
N.api.listWorkspaces = () => Promise.resolve({ workspaces: [] });
N.api.getWorkspaceEvents = () => Promise.resolve({ events: [], head_seq: 0 });
N.graph = {
  createGraphController: () => ({ update: () => {}, resize: () => {}, focusNode: () => {}, setSelectedKey: () => {}, getOrientation: () => 'TD' }),
  computeTaskRecoveryLineage: () => ({ supersededBy: new Map(), bypassedBy: new Map() }),
  extractTaskDeps: () => [],
};

const wsKey = '/workspace/repos/nectere';
store.dispatch(N.actions.swarmDetailLoaded({
  swarm_id: 'swm-self', title: 'Self Swarm', status: 'active', board_seq: 5, workspace_dir: wsKey,
  tasks: { t1: { name: 't1', status: 'active' } }, members: { coordinator: { name: 'coordinator', state: 'working' } },
  accords: {}, attention: [],
}, [], { activate: true }));
store.dispatch(N.actions.workspacesLoaded([{
  ws_key: wsKey, branch: 'main', version: 1, bus_seq: 408, dirty_unmerged: false,
  swarms: [
    { swarm_id: 'swm-self', title: 'Self Swarm', status: 'active', branch: 'main', active_tasks: 1, active_members: 1 },
    { swarm_id: 'swm-fleet', title: 'Fleet Supervisor', status: 'active', branch: 'main', active_tasks: 6, active_members: 14, leases: [{ path: 'internal/swarm/sup.go', mode: 'write' }] },
  ],
  solos: [{ session_id: 'conv:2b887837', conv_id: '2b887837', label: 'liveness-fixes-wt', branch: 'main', joined_explicit: true, soft_claims: { 'internal/swarm/watchdog.go': { path: 'internal/swarm/watchdog.go' } } }],
  remotes: [{ session_id: 'mesh-probe', host_label: 'peer-hub', branch: 'main', kind: 'peer', write_paths: ['internal/comlinkbridge/federation.go'] }],
}], { fetchedAt: Date.now() }));
store.dispatch(N.actions.workspaceEventsLoaded(wsKey, [
  { seq: 408, kind: 'message', intent: 'handoff', from_label: 'liveness-fixes-wt', body: 'Race-verified and staged.' },
  { seq: 409, kind: 'overlap_notice', from_label: 'swm-fleet', body: 'Shared edit', paths: ['internal/swarm/watchdog.go'] },
], 409, { replace: true }));

// Open Peers dropdown via button click (mounted inside popover anchor)
const btn = domIds['btn-swarm-peers'];
assert(btn && btn.parentNode && btn.parentNode.id === 'swarm-peers-anchor', 'peers button mounted inside #swarm-peers-anchor');
btn.dispatchClick();
const drawer = domIds['swarm-peers-drawer'];
assert(drawer && !drawer.classList.contains('hidden'), 'peers dropdown opened');
assert(drawer.classList.contains('peers-popover') && drawer.parentNode.id === 'swarm-peers-anchor', 'peers dropdown anchored as floating popover');
assert(domIds['peers-drawer-repo'].textContent === 'repos/nectere' && domIds['peers-drawer-meta'].textContent === 'main', 'repo & branch rendered in P1 header');
assert(domIds['peers-tab-peers'].textContent === 'Peers (3)' && domIds['peers-tab-bus'].textContent === 'Bus (2)', 'tab counts reflect 3 peers and 2 bus events');
assert(!domIds['peers-overlap-banner'].classList.contains('hidden') && domIds['peers-overlap-banner'].innerHTML.includes('watchdog.go'), 'overlap banner surfaced');

const peersHtml = domIds['peers-drawer-body'].innerHTML;
assert(peersHtml.includes('peer-card is-swarm') && peersHtml.includes('peer-card is-solo') && peersHtml.includes('peer-card is-remote'), 'Concept-19 colored left-edge peer cards rendered');
assert(peersHtml.includes('peer-card-edge') && peersHtml.includes('Fleet Supervisor') && peersHtml.includes('liveness-fixes-wt'), 'peer cards contain titles and edge accents');
assert(!peersHtml.includes('path-chips'), 'simplified P1 peers dropdown omits raw path-chips noise');
assert(!domIds['peers-drawer-body'].classList.contains('hidden') && domIds['peers-composer-form'].classList.contains('hidden'), 'Peers tab shows body and hides composer');

// Switch to Bus tab via delegated click on drawer
const clickTab = (tab) => {
  const target = { closest: (sel) => (sel === '[data-peers-tab]' ? { dataset: { peersTab: tab } } : null) };
  (drawer.listeners?.click || []).forEach((fn) => fn({ target, stopPropagation: () => {} }));
};
clickTab('bus');
assert(domIds['peers-drawer-body'].innerHTML.includes('Race-verified and staged.') && domIds['peers-composer-form'].classList.contains('hidden'), 'Bus tab renders feed and keeps composer hidden');

// Switch to Message tab
clickTab('send');
assert(domIds['peers-drawer-body'].classList.contains('hidden') && !domIds['peers-composer-form'].classList.contains('hidden'), 'Message tab shows composer and hides list body');

// closeAllPopovers closes the Peers dropdown cleanly
N.ui.closeAllPopovers();
assert(drawer.classList.contains('hidden'), 'closeAllPopovers closes peers dropdown');

// Regression: moving #freshness-anchor into #swarm-hero-actions when #btn-swarm-peers is nested inside #swarm-peers-anchor
// must insert before #swarm-peers-anchor instead of calling insertBefore with a non-child ref (#btn-swarm-peers).
store.dispatch(N.actions.swarmsLoaded([{ swarm_id: 'swm-self', title: 'Self Swarm', status: 'active' }]));
assert(domIds['freshness-anchor'].parentNode === domIds['swarm-hero-actions'], 'freshness-anchor moved to swarm-hero-actions even when btn-swarm-peers already exists inside swarm-peers-anchor');
assert(domIds['swarm-hero-actions'].children.indexOf(domIds['freshness-anchor']) < domIds['swarm-hero-actions'].children.indexOf(domIds['swarm-peers-anchor']), 'freshness-anchor placed before swarm-peers-anchor');

// Regression: empty -> active transition with existing #swarm-peers-anchor preserves valid DOM order without NotFoundError.
store.dispatch(N.actions.activeSwarmCleared());
assert(domIds['freshness-anchor'].parentNode === domIds['app-topbar'], 'freshness-anchor returns to app-topbar when swarm clears');
store.dispatch(N.actions.swarmDetailLoaded({
  swarm_id: 'swm-self', title: 'Self Swarm', status: 'active', board_seq: 5, workspace_dir: wsKey,
  tasks: { t1: { name: 't1', status: 'active' } }, members: { coordinator: { name: 'coordinator', state: 'working' } },
  accords: {}, attention: [],
}, [], { activate: true }));
assert(domIds['freshness-anchor'].parentNode === domIds['swarm-hero-actions'], 'freshness-anchor returns cleanly to swarm-hero-actions on reload');
assert(domIds['btn-swarm-peers'].parentNode && domIds['btn-swarm-peers'].parentNode.id === 'swarm-peers-anchor', 'btn-swarm-peers stays nested in swarm-peers-anchor');
`
	runJSHarness(t, "peers_dropdown_p1_runtime",
		appJSFamilyModules("store", "format", "api", "ui", "swarm"),
		false, prelude, body)
}
