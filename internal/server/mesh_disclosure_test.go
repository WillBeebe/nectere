package server

import (
	"context"
	"io/fs"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

// Outcome-first plan section 5: local work must not pay for federation.
// These tests pin lazy mesh discovery in the dashboard boot module, the
// explicit peers-drawer path, and honest mesh-card disclosure.

// meshBootPrelude mirrors the comlink UI runtime harness but records every
// request so a test can prove that no federation query was issued.
const meshBootPrelude = `
globalThis.setTimeout = () => 1; globalThis.clearTimeout = () => {};
globalThis.setInterval = () => 1; globalThis.clearInterval = () => {};
globalThis.BroadcastChannel = undefined;
const domIds = {};
for (const [id, cls] of [
  ['freshness-btn', 'freshness-btn'], ['freshness-dot', 'status-dot muted'], ['freshness-label', 'freshness-label tnum'],
  ['freshness-mesh-badge', 'mesh-badge tnum hidden'], ['freshness-popover', 'popover hidden'],
  ['freshness-popover-body', 'popover-body muted-text'], ['freshness-mesh-section', 'mesh-section hidden'],
  ['freshness-mesh-summary', 'mesh-summary'],
  ['freshness-mesh-peers', 'mesh-peers-list'], ['btn-popover-refresh-creds', 'btn-primary btn-sm hidden'],
  ['btn-manual-sync', 'btn-ghost btn-sm'], ['connection-banner', 'inline-banner err hidden'],
  ['connection-banner-text', ''], ['btn-refresh-creds', 'btn-primary btn-sm hidden'], ['btn-retry-connection', 'btn-secondary btn-sm'],
]) domIds[id] = makeEl(id, cls);
globalThis.document = { hidden: false, getElementById: (id) => domIds[id] || null, querySelector: () => null, querySelectorAll: () => [], addEventListener: () => {}, createElement: () => makeEl('dyn', '') };
globalThis.location = { search: '', pathname: '/' }; globalThis.addEventListener = () => {}; globalThis.innerWidth = 420;
const storage = {};
globalThis.localStorage = {
  getItem: (k) => (Object.prototype.hasOwnProperty.call(storage, k) ? storage[k] : null),
  setItem: (k, v) => { storage[k] = String(v); }, removeItem: (k) => { delete storage[k]; },
};
if (globalThis.__seedMeshHint) storage['nectere.meshConfigured'] = '1';
const reqLog = [];
const healthBody = { ls_connected: true, model_count: 0, active_swarms: 0, active_runs: 0, models: [] };
globalThis.fetch = (url) => {
  reqLog.push(String(url));
  return Promise.resolve({ ok: true, status: 200, headers: { get: () => '' }, json: () => Promise.resolve(healthBody) });
};
globalThis.sidecar = { auth: { requestCredentialRefresh: () => {} } };
const settle = async (n = 8) => {
  for (let i = 0; i < n; i++) {
    await new Promise((resolve) => {
      if (typeof setImmediate === 'function') setImmediate(resolve);
      else imports.gi.GLib.idle_add(imports.gi.GLib.PRIORITY_DEFAULT_IDLE, () => { resolve(); return false; });
    });
  }
};
`

const meshSwarmStubs = `
window.__nectere.swarm = { bindEvents: () => {}, refresh: () => Promise.resolve(), refreshUsage: () => {}, refreshPeers: () => {}, renderSwitcherList: () => {}, renderMembers: () => {}, updateTabTitle: () => {}, reflow: () => {}, closeInspector: () => false, closeDetails: () => {} };
`

func TestMeshDisclosure_LazyDiscoveryNoFederationOnLocalHealth(t *testing.T) {
	body := `
runPromise((async () => {
await settle();
const N = window.__nectere;
const fedCalls = () => reqLog.filter((u) => u.includes('/api/mcp/call')).length;
const healthCalls = () => reqLog.filter((u) => u.includes('/api/health')).length;
assert(healthCalls() >= 1, 'boot fetched local health');
assert(fedCalls() === 0, 'boot made no federation request: ' + JSON.stringify(reqLog));
assert(N.meshDiscoveryReason() === '', 'no mesh signal on a local-only daemon');

// Ordinary local health refreshes (forced, unforced, sync on focus) stay local.
let mcpBodies = [];
let meshReply = () => Promise.resolve({ isError: false, structuredContent: { configured: false, count: 0, eligible_count: 0, peers: [] } });
N.api.fetch = (path, opts) => {
  reqLog.push(path);
  if (path === '/api/mcp/call') { mcpBodies.push(JSON.parse(opts.body)); return meshReply(); }
  return Promise.resolve(healthBody);
};
for (let i = 0; i < 3; i++) { await N.refreshHealth(true); await N.refreshHealth(false); }
await settle();
assert(fedCalls() === 0, 'local health refresh issued no federation request');
assert(N.getMeshDiscoveryStats().skipped >= 3 && N.getMeshDiscoveryStats().queries === 0, 'skips recorded without queries');
assertHiddenMesh('local only');

// Explicit open (clicking freshness-btn to open freshness-popover) always loads peer details.
domIds['freshness-btn'].dispatchClick();
await settle();
assert(fedCalls() === 1 && mcpBodies[0].name === 'nex_federation_peers' && mcpBodies[0].arguments.include_offline === true, 'explicit popover open queried nex_federation_peers');
// Closing the popover does not re-query.
domIds['freshness-btn'].dispatchClick();
await settle();
assert(fedCalls() === 1, 'closing popover does not query federation');
// Unconfigured answer keeps later local refreshes quiet.
await N.refreshHealth(true); await settle();
assert(fedCalls() === 1, 'unconfigured result does not start background polling');

// First-check credential rejection (before any configured snapshot) surfaces cleanly rather than being swallowed.
meshReply = () => Promise.reject(Object.assign(new Error('HTTP 401 unauthorized token expired'), { status: 401 }));
await N.refreshHealth(true, { mesh: 'explicit' }); await settle();
assert(fedCalls() === 2, 'explicit open issued second federation call');
assert(N.meshDiscoveryReason() === 'error', 'first-check credential error keeps mesh error signal');
assert(domIds['connection-banner'].classList.contains('hidden') && !domIds['btn-popover-refresh-creds'].classList.contains('hidden'), 'first-check credential error keeps banner hidden and offers popover refresh action');
assertHiddenMesh('unconfigured first-check 401');

// Recover to unconfigured before testing manual sync and retry buttons.
meshReply = () => Promise.resolve({ isError: false, structuredContent: { configured: false, count: 0, eligible_count: 0, peers: [] } });
await N.refreshFederationPeers(true); await settle();
assert(N.meshDiscoveryReason() === '', 'recovered to unconfigured clears error signal');
const beforeButtons = fedCalls();

// Manual sync and retry buttons are explicit requests.
domIds['btn-manual-sync'].dispatchClick(); await settle();
assert(fedCalls() === beforeButtons + 1, 'manual sync loads mesh explicitly');
domIds['btn-retry-connection'].dispatchClick(); await settle();
assert(fedCalls() === beforeButtons + 2, 'retry loads mesh explicitly');

// Configured remote: once discovered it stays discoverable on background refresh.
const peers = [
  { peer_number: 'mother00alpha00011112222', peer_short_id: 'mother00alpha000', profile_name: 'linux-build', online: true, state: 'online', hello_verified: true, eligible: true, free_slots: 6, max_local_workers: 8 },
  { peer_number: 'mother00beta000011112222', peer_short_id: 'mother00beta0000', profile_name: 'agent-east', online: false, state: 'offline', ineligible_reason: 'no_circuit', free_slots: 0, max_local_workers: 8 },
];
meshReply = () => Promise.resolve({ isError: false, structuredContent: { configured: true, host_label: 'hq', count: 2, eligible_count: 1, peers } });
await N.refreshFederationPeers(true); await settle();
assert(N.meshDiscoveryReason() === 'configured', 'configured snapshot is a discovery signal');
assert(storage['nectere.meshConfigured'] === '1', 'configured hint persisted for the next boot');
assert(!domIds['freshness-mesh-badge'].classList.contains('hidden') && domIds['freshness-mesh-badge'].textContent === 'Mesh 1/2', 'configured remote badge visible');
assert(domIds['connection-banner'].classList.contains('hidden'), 'offline remote peer does not surface in banner');
const before = fedCalls();
await N.refreshHealth(true); await settle();
assert(fedCalls() === before + 1, 'configured mesh refreshes with health');

// Error case remains discoverable and keeps being rechecked.
meshReply = () => Promise.resolve({ isError: true, content: [{ text: 'comlink circuit auth_err: token expired' }] });
await N.refreshFederationPeers(true); await settle();
assert(N.meshDiscoveryReason() === 'configured' || N.meshDiscoveryReason() === 'error', 'error keeps mesh signal');
assert(domIds['connection-banner'].classList.contains('hidden'), 'mesh error does not surface in banner');
assert(!domIds['btn-popover-refresh-creds'].classList.contains('hidden'), 'popover credential refresh offered');
const beforeErr = fedCalls();
await N.refreshHealth(true); await settle();
assert(fedCalls() === beforeErr + 1, 'error state rechecked on refresh');

// A daemon that later reports unconfigured clears signal and hint.
meshReply = () => Promise.resolve({ isError: false, structuredContent: { configured: false, count: 0, eligible_count: 0, peers: [] } });
await N.refreshFederationPeers(true); await settle();
assert(N.meshDiscoveryReason() === '' && !('nectere.meshConfigured' in storage), 'unconfigured clears signal and hint');
assertHiddenMesh('unconfigured again');
const quiet = fedCalls();
await N.refreshHealth(true); await settle();
assert(fedCalls() === quiet, 'back to zero federation requests');

// Placement that requires the mesh is a cheap signal; configured defaults are preserved.
N.ui.setMeshPlacementPolicy('mesh_only', { persist: false });
assert(N.meshDiscoveryReason() === 'placement', 'mesh_only placement signal');
await N.refreshHealth(true); await settle();
assert(fedCalls() === quiet + 1, 'mesh-dependent placement queries peers');
N.ui.setMeshPlacementPolicy('auto_resource', { persist: false });
assert(N.meshDiscoveryReason() === '', 'auto_resource is local by default');

// Existing remote work affected: active swarm with a Comlink member.
N.state.activeSwarm = { swarm_id: 'swm-r', status: 'active', members: { w1: { name: 'w1', transport: 'comlink', comlink_peer: 'mother00alpha000' } } };
assert(N.meshDiscoveryReason() === 'remote_work', 'remote member signal');
const beforeRemote = fedCalls();
await N.refreshHealth(true); await settle();
assert(fedCalls() === beforeRemote + 1, 'remote work queries peers');
N.state.activeSwarm = { swarm_id: 'swm-l', status: 'active', members: { w1: { name: 'w1', transport: 'local' } } };
assert(N.meshDiscoveryReason() === '', 'local members add no signal');
})());

function assertHiddenMesh(why) {
  for (const id of ['freshness-mesh-badge', 'freshness-mesh-section']) assert(domIds[id].classList.contains('hidden'), why + ' hides ' + id);
}
`
	runJSHarness(t, "mesh_lazy_discovery_runtime",
		appJSFixtureAssets("format", "api", "ui", "js:"+meshSwarmStubs, "boot"),
		false, jsDOMShim+meshBootPrelude, body)
}

func TestMeshDisclosure_PersistedHintDiscoversConfiguredRemoteAtBoot(t *testing.T) {
	body := `
runPromise((async () => {
await settle();
const N = window.__nectere;
const fed = reqLog.filter((u) => u.includes('/api/mcp/call')).length;
assert(fed === 1, 'persisted configured hint loads mesh once at boot: ' + JSON.stringify(reqLog));
assert(N.getMeshDiscoveryStats().knownHint === false || N.meshDiscoveryReason() !== '', 'hint state consistent');
})());
`
	runJSHarness(t, "mesh_hint_boot_runtime",
		appJSFixtureAssets("format", "api", "ui", "js:"+meshSwarmStubs, "boot"),
		false, "globalThis.__seedMeshHint = true;\n"+jsDOMShim+meshBootPrelude, body)
}

func TestMeshDisclosure_StoreModeBootIsLazy(t *testing.T) {
	body := `
runPromise((async () => {
await settle();
const N = window.__nectere;
assert(N.store && typeof N.store.getState === 'function', 'store mode active');
const fedCalls = () => reqLog.filter((u) => u.includes('/api/mcp/call')).length;
assert(fedCalls() === 0, 'store-mode boot made no federation request: ' + JSON.stringify(reqLog));
let mcp = 0;
N.api.fetch = (path) => {
  reqLog.push(path);
  if (path === '/api/mcp/call') { mcp += 1; return Promise.resolve({ isError: false, structuredContent: { configured: false, count: 0, eligible_count: 0, peers: [] } }); }
  return Promise.resolve(healthBody);
};
for (let i = 0; i < 3; i++) await N.refreshHealth(true);
N.store.dispatch(N.actions.healthLoaded({ ls_connected: true, model_count: 1 }));
await settle();
assert(mcp === 0, 'store-mode local refresh issued no federation request');
// Placement becoming mesh-dependent reacts through the store subscription.
N.store.dispatch(N.actions.prefsUpdated({ meshPlacementPolicy: 'prefer_mesh' }, {}));
await settle();
assert(N.meshDiscoveryReason() === 'placement' && mcp === 1, 'prefer_mesh placement triggers one peer query (got ' + mcp + ')');
await N.refreshHealth(true, { mesh: 'explicit' }); await settle();
assert(mcp === 2, 'explicit open still queries in store mode');
})());
`
	runJSHarness(t, "mesh_store_lazy_runtime",
		appJSFixtureAssets("store", "format", "api", "ui", "js:"+meshSwarmStubs, "boot"),
		false, jsDOMShim+meshBootPrelude, body)
}

func TestMeshDisclosure_PeersDrawerExplicitMeshPath(t *testing.T) {
	prelude := jsDOMShim + `
const domIds = {};
const makeTreeEl = (id, cls) => {
  const el = makeEl(id, cls);
  el.children = [];
  el.removeChild = (c) => { const i = el.children.indexOf(c); if (i >= 0) el.children.splice(i, 1); if (c) c.parentNode = null; el.firstChild = el.children[0] || null; return c; };
  el.appendChild = (c) => { if (c) { c.parentNode = el; if (c.id) domIds[c.id] = c; if (!el.children.includes(c)) el.children.push(c); } el.firstChild = el.children[0] || null; return c; };
  el.insertBefore = (c, ref) => { if (c) { c.parentNode = el; if (c.id) domIds[c.id] = c; } const idx = ref ? el.children.indexOf(ref) : -1; if (idx >= 0) el.children.splice(idx, 0, c); else el.children.push(c); el.firstChild = el.children[0] || null; return c; };
  el.querySelectorAll = () => []; el.querySelector = () => null;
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
globalThis.document = {
  hidden: false, hasFocus: () => true, activeElement: null,
  getElementById: (id) => domIds[id] || null,
  querySelector: (sel) => (sel === '#swarm-hero-header .header-actions' ? domIds['swarm-hero-actions'] : null),
  querySelectorAll: () => [], addEventListener: () => {}, createElement: () => makeTreeEl('', ''),
};
globalThis.location = { search: '', pathname: '/' };
globalThis.addEventListener = () => {};
const settle = async (n = 6) => { for (let i = 0; i < n; i++) await new Promise((r) => (typeof setImmediate === 'function' ? setImmediate(r) : imports.gi.GLib.idle_add(imports.gi.GLib.PRIORITY_DEFAULT_IDLE, () => { r(); return false; }))); };
`
	body := `
runPromise((async () => {
const N = window.__nectere;
const store = N.store;
N.ui.bindStoreSubscriptions?.();
N.swarm.bindStoreSubscriptions?.();
let remotes = [];
const wsKey = '/workspace/repos/nectere';
const report = () => ({ ws_key: wsKey, branch: 'main', version: 1, bus_seq: 0, dirty_unmerged: false,
  swarms: [{ swarm_id: 'swm-self', title: 'Self', status: 'active', branch: 'main' }], solos: [], remotes });
N.api.listWorkspaces = () => Promise.resolve({ workspaces: [report()] });
N.api.getWorkspaceEvents = () => Promise.resolve({ events: [], head_seq: 0 });
N.graph = { createGraphController: () => ({ update: () => {}, resize: () => {}, focusNode: () => {}, setSelectedKey: () => {}, getOrientation: () => 'TD' }),
  computeTaskRecoveryLineage: () => ({ supersededBy: new Map(), bypassedBy: new Map() }), extractTaskDeps: () => [] };
let fedCalls = [];
N.refreshFederationPeers = (force) => { fedCalls.push(Boolean(force)); return Promise.resolve(); };
store.dispatch(N.actions.swarmDetailLoaded({ swarm_id: 'swm-self', title: 'Self', status: 'active', board_seq: 1, workspace_dir: wsKey,
  tasks: {}, members: { coordinator: { name: 'coordinator', state: 'working' } }, accords: {}, attention: [] }, [], { activate: true }));
store.dispatch(N.actions.workspacesLoaded([report()], { fetchedAt: Date.now() }));

// Rendering and background refreshes never query federation.
N.swarm.refreshPeers?.(false);
await settle();
assert(fedCalls.length === 0, 'background peers refresh makes no federation request');

domIds['btn-swarm-peers'].dispatchClick();
await settle();
assert(fedCalls.length === 0, 'opening drawer without remote sessions does not query federation');
let html = domIds['peers-drawer-body'].innerHTML;
assert(html.includes('data-peers-mesh') && html.includes('Comlink mesh not checked') && html.includes('data-peer-load-mesh'), 'drawer offers explicit mesh load: ' + html);

// Before any mesh load, health reporting federation_configured:false hides the unchecked row reactively;
// clearing health back to unknown restores the explicit load prompt consistently.
store.dispatch(N.actions.healthLoaded({ ls_connected: true, federation_configured: false }));
html = domIds['peers-drawer-body'].innerHTML;
assert(!html.includes('data-peers-mesh'), 'health federation_configured:false hides initial unchecked mesh row reactively: ' + html);
store.dispatch(N.actions.healthLoaded(null));
html = domIds['peers-drawer-body'].innerHTML;
assert(html.includes('data-peers-mesh') && html.includes('Comlink mesh not checked') && html.includes('data-peer-load-mesh'), 'unknown health restores explicit mesh load: ' + html);

// Explicit load action.
const clickLoad = () => (domIds['peers-drawer-body'].listeners.click || []).forEach((fn) => fn({
  target: { closest: (sel) => (sel === '[data-peer-load-mesh]' ? { dataset: { peerLoadMesh: '1' } } : null) }, stopPropagation: () => {} }));
clickLoad(); await settle();
assert(fedCalls.length === 1 && fedCalls[0] === true, 'explicit load queries federation with force');

// Error remains discoverable with a retry action (reactive store update without manual rerender).
store.dispatch(N.actions.meshError('comlink circuit_reconnecting file:///projects/example/private/secret', { snap: { configured: true, count: 0, eligible_count: 0, peers: [] }, updatedAt: Date.now() }));
html = domIds['peers-drawer-body'].innerHTML;
assert(html.includes('Comlink mesh error') && html.includes('Retry') && html.includes('is-err'), 'error surfaced reactively with retry: ' + html);
assert(!html.includes('file:///projects/example/private'), 'error text redacts local paths');

// Configured remote summary: partial eligibility uses warn tone; full eligibility uses ok tone.
store.dispatch(N.actions.meshLoaded({ configured: true, count: 2, eligible_count: 1, peers: [{}, {}] }, '', Date.now()));
html = domIds['peers-drawer-body'].innerHTML;
assert(html.includes('Comlink mesh: 1/2 eligible') && html.includes('Refresh mesh') && html.includes('is-warn'), 'partial configured summary rendered reactively with warn tone: ' + html);
store.dispatch(N.actions.meshLoaded({ configured: true, count: 2, eligible_count: 2, peers: [{}, {}] }, '', Date.now() + 1));
html = domIds['peers-drawer-body'].innerHTML;
assert(html.includes('Comlink mesh: 2/2 eligible') && html.includes('is-ok'), 'healthy configured summary rendered reactively with ok tone: ' + html);

// Bridge lifecycle states render clearly and reactively (including same-timestamp transitions).
const sameTs = Date.now() + 10;
store.dispatch(N.actions.meshLoaded({ configured: true, bridge_state: 'connecting', count: 0, eligible_count: 0, peers: [] }, '', sameTs));
html = domIds['peers-drawer-body'].innerHTML;
assert(html.includes('connecting') && html.includes('is-warn') && !html.includes('not configured'), 'connecting state rendered in peers drawer: ' + html);

store.dispatch(N.actions.meshLoaded({ configured: true, bridge_state: 'reconnecting', reconnect_attempt: 2, last_error: 'dial failed file:///projects/example/secret', next_retry_at: '2026-12-15T04:15:00Z', count: 0, eligible_count: 0, peers: [] }, '', sameTs));
html = domIds['peers-drawer-body'].innerHTML;
assert(html.includes('reconnecting') && html.includes('attempt 2') && html.includes('2026-12-15T04:15:00Z') && html.includes('is-warn'), 'reconnecting state rendered reactively: ' + html);
assert(!html.includes('file:///projects/example/secret'), 'reconnecting last_error redacts local paths: ' + html);

store.dispatch(N.actions.meshLoaded({ configured: true, bridge_state: 'unavailable', last_error: 'relay refused', count: 0, eligible_count: 0, peers: [] }, '', sameTs));
html = domIds['peers-drawer-body'].innerHTML;
assert(html.includes('unavailable') && html.includes('relay refused') && html.includes('is-err') && !html.includes('not configured'), 'unavailable state rendered reactively: ' + html);

// Unconfigured daemon hides the mesh row reactively.
store.dispatch(N.actions.meshLoaded({ configured: false, count: 0, eligible_count: 0, peers: [] }, '', sameTs + 1));
html = domIds['peers-drawer-body'].innerHTML;
assert(!html.includes('data-peers-mesh'), 'unconfigured hides mesh row reactively: ' + html);

// On an unchecked store (null snapshot), health reporting federation_configured:false hides the mesh row reactively.
store.dispatch(N.actions.meshLoaded(null, '', 0));
html = domIds['peers-drawer-body'].innerHTML;
assert(html.includes('data-peers-mesh'), 'null snapshot with unknown health renders mesh row before health check: ' + html);
store.dispatch(N.actions.healthLoaded({ ls_connected: true, federation_configured: false }));
html = domIds['peers-drawer-body'].innerHTML;
assert(!html.includes('data-peers-mesh'), 'health federation_configured:false hides unchecked mesh row reactively: ' + html);

// Remote Comlink sessions on an explicit refresh affect existing remote work.
remotes = [{ session_id: 'mesh-probe', host_label: 'peer-hub', branch: 'main', kind: 'peer' }];
fedCalls = [];
await window.__meshC.refreshWorkspacePeers(true);
await settle();
assert(fedCalls.length === 1 && fedCalls[0] === false, 'explicit refresh with remote sessions loads mesh (throttled): ' + JSON.stringify(fedCalls));
fedCalls = [];
await window.__meshC.refreshWorkspacePeers(false);
await settle();
assert(fedCalls.length === 0, 'non-forced refresh with remotes stays quiet');
})());
`
	runJSHarness(t, "mesh_peers_drawer_runtime",
		appJSFixtureAssets("store", "format", "api", "ui", "assets/js/05_swarm.js", "assets/js/05_swarm_chrome.js", "assets/js/05_swarm_overview.js", "assets/js/05_swarm_panels.js", "assets/js/05_swarm_peers.js", "js:window.__meshC = window.__nectere._swarmInternals;", "assets/js/05_swarm_events.js"),
		false, prelude, body)
}

func TestMeshDisclosure_BootSourceHasNoUnconditionalFederationCall(t *testing.T) {
	data, err := fs.ReadFile(embeddedAssets, "assets/js/07_boot.js")
	if err != nil {
		t.Fatal(err)
	}
	src := string(data)
	start := strings.Index(src, "async function refreshHealth(")
	end := strings.Index(src, "async function loadModels(")
	if start < 0 || end <= start {
		t.Fatal("refreshHealth not found in 07_boot.js")
	}
	fn := src[start:end]
	if regexp.MustCompile(`\n\s*void refreshFederationPeers\(force\);`).MatchString(fn) {
		t.Fatal("refreshHealth must not unconditionally call refreshFederationPeers(force)")
	}
	for _, want := range []string{"maybeRefreshFederationPeers(force)", "opts.mesh === 'explicit'"} {
		if !strings.Contains(fn, want) {
			t.Errorf("refreshHealth missing %q", want)
		}
	}
	for _, want := range []string{"refreshHealth(true, { mesh: 'explicit' })", "syncNow(true, { mesh: 'explicit' })", "'nectere.meshConfigured'"} {
		if !strings.Contains(src, want) {
			t.Errorf("07_boot.js missing %q", want)
		}
	}
}

func runMeshCardJS(t *testing.T, body string) {
	t.Helper()
	jsBin, _ := findJSRuntime()
	if jsBin == "" {
		t.Skip("no local JS runtime (node or gjs) found on PATH")
	}
	res, err := mcp.ReadMCPAppResource(mcp.MCPAppMeshCardURI)
	if err != nil {
		t.Fatalf("ReadMCPAppResource(mesh-card): %v", err)
	}
	s, e := strings.LastIndex(res.Text, "<script>"), strings.LastIndex(res.Text, "</script>")
	if s < 0 || e <= s {
		t.Fatal("mesh-card.html missing inline script")
	}
	cardJS := res.Text[s+len("<script>") : e]
	script := `
const assert = (c, m) => { if (!c) throw new Error("ASSERT: " + m); };
globalThis.window = globalThis;
const posted = [];
window.parent = { postMessage: (msg) => posted.push(msg) };
window.ResizeObserver = undefined;
globalThis.setTimeout = () => 1; globalThis.clearTimeout = () => {};
globalThis.setInterval = () => 1; globalThis.clearInterval = () => {};
globalThis.requestAnimationFrame = (fn) => { fn(); return 1; };
const mkEl = (id) => {
  const ls = {};
  return { id, value: "auto_resource", textContent: "", innerHTML: "", hidden: false, disabled: false, style: {},
    setAttribute: () => {}, getAttribute: () => null, addEventListener: (ev, fn) => { (ls[ev] = ls[ev] || []).push(fn); },
    getBoundingClientRect: () => ({ height: 320 }) };
};
const elMap = { content: mkEl("content"), "mesh-policy-select": mkEl("mesh-policy-select"), "mesh-policy-pill": mkEl("mesh-policy-pill"), app: mkEl("app") };
globalThis.document = {
  documentElement: { style: {}, clientWidth: 640, getBoundingClientRect: () => ({ height: 320 }) },
  body: { scrollHeight: 320 }, head: { appendChild: () => {} },
  getElementById: (id) => elMap[id] || null, createElement: () => mkEl("dyn"),
};
let msgHandler = null;
window.addEventListener = (ev, fn) => { if (ev === "message") msgHandler = fn; };
` + cardJS + "\n" + body
	path := filepath.Join(t.TempDir(), "mesh_card_disclosure.js")
	mustWriteTestFile(t, path, []byte(script))
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(ctx, jsBin, path).CombinedOutput(); err != nil {
		t.Fatalf("mesh-card disclosure script failed: %v\n%s", err, out)
	}
}

func TestMeshDisclosure_MeshCardSeparatesSignatureAuthorizationFreshnessAndKind(t *testing.T) {
	runMeshCardJS(t, `
const now = Date.now();
const ago = (ms) => new Date(now - ms).toISOString();
msgHandler({ source: window.parent, data: { jsonrpc: "2.0", method: "ui/notifications/tool-result", params: { structuredContent: {
  configured: true, count: 7, eligible_count: 1, host_label: "hq",
  peers: [
    { peer_number: "peer0000aaaa000000000001", host_label: "linux-build", online: true, state: "online", eligible: true, hello_verified: true,
      profile_name: "linux-build", profile_verified: true, available_tools: ["go", "git"], cpu_cores: 16, capacity_updated_at: ago(10000), free_slots: 4, max_local_workers: 4 },
    { peer_number: "peer0000bbbb000000000002", host_label: "signed-not-allowed", online: true, state: "online", eligible: false, hello_verified: true,
      ineligible_reason: "not_allowlisted", profile_name: "signed-not-allowed", profile_verified: true, capacity_updated_at: ago(5000), free_slots: 2, max_local_workers: 2 },
    { peer_number: "peer0000cccc000000000003", host_label: "agent-mac", online: true, state: "online", eligible: false, hello_verified: true,
      ineligible_reason: "stale_capacity", host_kinds: ["claude"], profile_name: "agent-mac", profile_self_described: true, capacity_updated_at: ago(10 * 60 * 1000), free_slots: 1, max_local_workers: 2 },
    { peer_number: "peer0000dddd000000000004", host_label: "dir-only", online: false, state: "directory", eligible: false, hello_verified: false,
      capacity_updated_at: "0001-01-01T00:00:00Z", free_slots: 0 },
    { peer_number: "peer0000eeee000000000005", host_label: "codex-box", online: true, state: "online", eligible: false, hello_verified: true,
      ineligible_reason: "auth_unhealthy", host_kinds: ["codex"], cpu_cores: 8, capacity_updated_at: ago(2000), free_slots: 3, max_local_workers: 4 },
    { peer_number: "peer0000ffff000000000006", host_label: "outbound-blocked", online: true, state: "online", eligible: false, hello_verified: true,
      ineligible_reason: "unallowlisted_worker", profile_name: "outbound-blocked", profile_verified: true, capacity_updated_at: ago(3000), free_slots: 2, max_local_workers: 2 },
    { peer_number: "peer00001111000000000007", host_label: "model-advertiser", online: true, state: "online", eligible: false, hello_verified: true,
      models: ["gemini-pro"], capacity_updated_at: ago(4000), free_slots: 1, max_local_workers: 2 }
  ] } } } });
const html = elMap.content.innerHTML;
const rows = html.split('<article class="stripe-card').slice(1);
const row = (label) => { const r = rows.find((x) => x.includes('>' + label + '<')); assert(r, "row " + label + " missing in " + html); return r; };
const has = (r, s, why) => assert(r.includes(s), why + " (want " + s + ") in " + r);
const lacks = (r, s, why) => assert(!r.includes(s), why + " (unexpected " + s + ") in " + r);

const a = row("linux-build");
has(a, 'data-desc="signed"', "signed description shown");
has(a, "description signed", "signed description label");
has(a, 'data-authz="authorized"', "authorization shown separately");
has(a, "authorized for placement", "authorization label");
has(a, 'data-fresh="fresh"', "fresh capacity");
has(a, 'data-kind="compute"', "compute capability known");
has(a, "compute: go, git", "compute tools listed");
lacks(a, 'data-kind="agent"', "compute peer is not presented as an agent host");

const b = row("signed-not-allowed");
has(b, 'data-desc="signed"', "signature still disclosed");
has(b, 'data-authz="denied"', "signature does not imply authorization");
has(b, "not authorized: not_allowlisted", "denial reason");
lacks(b, "authorized for placement", "never claims authorization when denied");

const c = row("agent-mac");
has(c, 'data-desc="self_described"', "self-described description");
lacks(c, "description signed", "self-described is not signed");
has(c, 'data-fresh="stale"', "stale capacity disclosed");
has(c, "stale \u00b7 10m old", "stale age shown");
has(c, 'data-kind="agent"', "agent host kind known");
has(c, "agent: claude (advertised)", "agent host advertised, not verified");
has(c, 'data-authz="authenticated"', "handshake verified but not authorized for placement");
lacks(c, 'data-kind="compute"', "agent host without telemetry is not presented as compute");

const d = row("dir-only");
has(d, 'data-fresh="unknown"', "Go zero time is unknown, not fresh");
has(d, "directory only \u00b7 freshness unknown", "directory-only disclosure");
has(d, 'data-kind="unknown"', "unknown capability is stated as unknown");
has(d, 'data-authz="unknown"', "offline peer authorization unknown");
lacks(d, "data-desc=", "no description claim without a profile");

const e = row("codex-box");
has(e, 'data-kind="compute"', "compute telemetry present");
has(e, 'data-kind="agent"', "agent host present");
has(e, "agent: codex \u00b7 auth_unhealthy", "agent model auth issue attributed to agent capability");
has(e, 'data-authz="authenticated"', "model auth issue is not a placement authorization denial");
has(e, 'data-fresh="fresh"', "fresh report");

const f = row("outbound-blocked");
has(f, 'data-desc="signed"', "outbound-blocked signed description disclosed");
has(f, 'data-authz="denied"', "unallowlisted_worker is an authorization denial");
has(f, "not authorized: unallowlisted_worker", "unallowlisted_worker denial label");
lacks(f, "authorized for placement", "never claims placement authorization for unallowlisted_worker");

const g = row("model-advertiser");
has(g, 'data-kind="agent"', "peer advertising models shows agent kind");
has(g, "agent (advertised)", "models-only peer marked advertised, not verified");
lacks(g, 'data-kind="compute"', "models-only peer without host telemetry is not presented as compute");

assert(!html.includes('>verified<'), "no ambiguous bare verified pill: " + html);
assert(html.includes("data-fresh-summary") && html.includes("5 fresh") && html.includes("1 stale"), "header fresh vs stale summary: " + html);
assert(html.includes("1/7 eligible (6 online)"), "existing eligibility summary preserved");
assert(html.includes("Reason: not_allowlisted") && html.includes("Reason: stale_capacity") && html.includes("Reason: unallowlisted_worker"), "existing reasons preserved");
`)
}

func TestMeshDisclosure_MeshCardBridgeLifecycleStates(t *testing.T) {
	runMeshCardJS(t, `
let nextTimerId = 1;
const activeTimers = new Set();
globalThis.setInterval = () => { const id = nextTimerId++; activeTimers.add(id); return id; };
globalThis.clearInterval = (id) => { activeTimers.delete(id); };
const send = (sc) => {
  msgHandler({ source: window.parent, data: { jsonrpc: "2.0", method: "ui/notifications/tool-result", params: { structuredContent: sc } } });
  return elMap.content.innerHTML;
};

const origAppRect = elMap.app.getBoundingClientRect;
elMap.app.getBoundingClientRect = () => ({ height: 44 });
const postedBeforeUnconfigured = posted.length;
let html = send({ configured: false, count: 0, eligible_count: 0, peers: [] });
assert(html.includes("unconfigured") && html.includes("Comlink federation is not configured on this daemon (0 peers)."), "unconfigured copy preserved: " + html);
for (const forbidden of ["<svg", "step-bar", "mesh-policy-select", "mesh-open-board", "mesh-live-refresh"]) {
  assert(!html.includes(forbidden), "unconfigured card must omit " + forbidden + ": " + html);
}
const sizeMsgs = posted.slice(postedBeforeUnconfigured).filter((m) => m && m.method === "ui/notifications/size-changed");
const lastSize = sizeMsgs[sizeMsgs.length - 1];
assert(lastSize && lastSize.params && lastSize.params.height > 0 && lastSize.params.height < 150,
  "unconfigured card reports compact size-changed height (0 < h < 150): " + JSON.stringify(sizeMsgs));
assert(activeTimers.size === 0, "unconfigured does not auto-refresh");
elMap.app.getBoundingClientRect = origAppRect;

html = send({ configured: true, bridge_state: "connecting", count: 0, eligible_count: 0, peers: [] });
assert(html.includes("connecting") && html.includes("pill-info") && !html.includes("unconfigured"), "connecting state rendered: " + html);
assert(activeTimers.size === 1, "connecting enables auto-refresh");

html = send({ configured: true, bridge_state: "reconnecting", reconnect_attempt: 3, last_error: "eof", next_retry_at: "2026-12-15T04:15:00Z", count: 0, eligible_count: 0, peers: [] });
assert(html.includes("reconnecting") && html.includes("attempt 3") && html.includes("eof") && html.includes("2026-12-15T04:15:00Z") && html.includes("pill-warn") && !html.includes("unconfigured"), "reconnecting state rendered: " + html);
assert(activeTimers.size === 1, "reconnecting keeps auto-refresh");

html = send({ configured: true, bridge_state: "unavailable", last_error: "tls handshake failed", count: 0, eligible_count: 0, peers: [] });
assert(html.includes("unavailable") && html.includes("tls handshake failed") && html.includes("pill-err") && !html.includes("unconfigured"), "unavailable state rendered: " + html);
assert(html.includes('data-active="false"'), "unavailable marks live button inactive: " + html);
assert(activeTimers.size === 0, "unavailable stops auto-refresh");

html = send({ configured: true, bridge_state: "reconnecting", reconnect_attempt: 4, last_error: "reset", count: 1, eligible_count: 1, peers: [
  { peer_number: "peer0000aaaa000000000001", host_label: "linux-build", online: true, state: "online", eligible: true, hello_verified: true, free_slots: 2, max_local_workers: 4 }
] });
assert(html.includes("alert-box") && html.includes("attempt 4") && html.includes("linux-build"), "reconnecting with peers renders alert and peer list: " + html);
assert(activeTimers.size === 1, "reconnecting with peers enables auto-refresh");
`)
}
