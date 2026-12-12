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
for (const s of ['2/2', 'git_ref', 'dual_lane']) assert(domIds['freshness-mesh-summary'].innerHTML.includes(s), 'summary ' + s);
for (const s of ['gpu-farm-west', 'mother00alpha000', '12/16 slots', '14ms RTT']) assert(domIds['freshness-mesh-peers'].innerHTML.includes(s), 'peers ' + s);
assertHidden('healthy', 'btn-popover-refresh-creds', 'connection-banner');

nextFetchHandler = () => mkMesh([{ ...mkAlpha(), supports_git_ref_remote: true }, { peer_number: 'mother00beta000011112222', peer_short_id: 'mother00beta0000', profile_name: 'laptop-edge', online: false, state: 'reconnecting', hello_verified: false, ineligible_reason: 'gcert_expired', free_slots: 0, max_local_workers: 8, rtt_ms: 85 }], true, 1);
await N.refreshFederationPeers(true);
assert(domIds['freshness-mesh-badge'].textContent === 'Mesh 1/2' && domIds['freshness-mesh-badge'].classList.contains('is-err'), 'degraded badge');
assertShown('degraded', 'btn-popover-refresh-creds', 'connection-banner', 'btn-refresh-creds');
domIds['btn-popover-refresh-creds'].dispatchClick(); domIds['btn-refresh-creds'].dispatchClick();
assert(credRefreshCalls === 2, '2 refresh calls');

nextFetchHandler = () => mkMesh([mkAlpha(), { peer_number: 'mother00gamma00011112222', peer_short_id: 'mother00gamma000', profile_name: 'desk-linux', online: false, state: 'offline', ineligible_reason: 'no_circuit', free_slots: 0, max_local_workers: 8 }], false, 1);
await N.refreshFederationPeers(true);
assert(domIds['freshness-mesh-badge'].textContent === 'Mesh 1/2' && domIds['freshness-mesh-badge'].classList.contains('is-warn') && domIds['connection-banner'].classList.contains('warn'), 'offline warn');
assertShown('offline', 'connection-banner', 'btn-popover-refresh-creds', 'btn-refresh-creds');
})());
`
	runJSHarness(t, "comlink_ui_runtime_test",
		[]string{"assets/js/01_format.js", "assets/js/02_api.js", "assets/js/03_ui.js", "js:" + swarmDagStubs, "assets/js/07_boot.js"},
		false, prelude, body)
}
