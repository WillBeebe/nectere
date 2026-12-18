package server

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/mcp"
)

func TestMeshPopover_FreeBusyLocalAndRemoteLabels_JSRuntime(t *testing.T) {
	prelude := jsDOMShim + `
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
globalThis.location = { search: '', pathname: '/' }; globalThis.addEventListener = () => {}; globalThis.innerWidth = 1280;
globalThis.fetch = () => Promise.resolve({ ok: true, status: 200, headers: { get: () => '' }, json: () => Promise.resolve({ ls_connected: true, model_count: 0, active_swarms: 0, active_runs: 0, models: [] }) });
globalThis.sidecar = { auth: { requestCredentialRefresh: () => {} } };
`
	swarmStubs := `
window.__nectere.swarm = { bindEvents: () => {}, refresh: () => Promise.resolve(), refreshUsage: () => {}, refreshPeers: () => {}, renderSwitcherList: () => {}, renderMembers: () => {}, updateTabTitle: () => {}, reflow: () => {}, closeInspector: () => false, closeDetails: () => {} };
`
	body := `
runPromise((async () => {
await new Promise((resolve) => {
  if (typeof setImmediate === 'function') setImmediate(resolve);
  else imports.gi.GLib.idle_add(imports.gi.GLib.PRIORITY_DEFAULT_IDLE, () => { resolve(); return false; });
});
const N = window.__nectere;
N.state.lastSyncAt = Date.now();
N.state.streamMode = 'sse';
N.api.fetch = (path) => path === '/api/mcp/call'
  ? Promise.resolve({
      isError: false,
      structuredContent: {
        configured: true,
        self_number: 'peer0001self000011112222',
        host_label: 'hq-workstation',
        dual_lane_enabled: true,
        outcomes_negotiated: true,
        local_active_workers: 15,
        local_max_workers: 16,
        local_free_slots: 1,
        count: 2,
        eligible_count: 2,
        peers: [
          { peer_number: 'peer0001alpha00011112222', peer_short_id: 'peer0001alpha000', profile_name: 'gpu-farm-west', online: true, state: 'online', hello_verified: true, role_hint: 'verifier_farm', supports_git_ref_remote: true, dual_lane_active: true, free_slots: 12, max_local_workers: 16, rtt_ms: 14 },
          { peer_number: 'peer0001beta000011112222', peer_short_id: 'peer0001beta0000', profile_name: 'worker-east', online: true, state: 'online', hello_verified: true, role_hint: 'worker', free_slots: 6, max_local_workers: 8, rtt_ms: 28 },
        ],
      },
    })
  : Promise.resolve({});

domIds['freshness-popover'].classList.remove('hidden');
await N.refreshFederationPeers(true);
const sumHTML = domIds['freshness-mesh-summary'].innerHTML;
const peersHTML = domIds['freshness-mesh-peers'].innerHTML;
for (const s of ['2/2', '18/24 remote free (6 busy)', 'local 1/16 free (15 busy)', 'git_ref', 'dual_lane']) {
  assert(sumHTML.includes(s), 'mesh summary missing ' + s + ': ' + sumHTML);
}
for (const s of ['gpu-farm-west', 'peer0001alpha000', '12/16 free · 4 busy', '14ms RTT', '6/8 free · 2 busy']) {
  assert(peersHTML.includes(s), 'mesh peers missing ' + s + ': ' + peersHTML);
}
})());
`
	runJSHarness(t, "mesh_labels_browser_runtime",
		appJSFixtureAssets("format", "api", "ui", "js:"+swarmStubs, "boot"),
		false, prelude, body)
}

func TestOptionC_EmbeddedUIContracts(t *testing.T) {
	t.Setenv(mcp.EnvModelIcons, "")
	h := newServerTestHarness(t, false, func(c *Config) { c.LS, c.Token, c.Manager = &stubLS{}, "tok", newEngineMgr(t, &stubLS{}, c.DataDir) })
	ts := mustLiveServer(t, h.Handler)

	indexHTML, stylesCSS := fetchLiveText(t, ts.URL, "/"), fetchLiveText(t, ts.URL, "/styles.css")
	assertContainsAll(t, "index.html", indexHTML,
		`aria-label="Display scale"`,
		`data-pref-ui-scale="auto"`,
		`data-pref-ui-scale="100"`,
		`data-pref-ui-scale="125"`,
		`data-pref-ui-scale="150"`,
	)
	importRepl := []string{": ", ":", ", ", ",", " { ", "{", " {", "{", "{ ", "{", "; }", "}", " }", "}"}
	normCSS := func(s string) string {
		for i := 0; i+1 < len(importRepl); i += 2 {
			for strings.Contains(s, importRepl[i]) {
				s = strings.ReplaceAll(s, importRepl[i], importRepl[i+1])
			}
		}
		return s
	}
	normStyles := normCSS(stylesCSS)
	assertContainsAll(t, "styles.css", normStyles,
		normCSS("--ui-scale: 1"),
		normCSS("@media (min-width: 1100px)"),
		normCSS("--ui-scale: clamp(1, calc(1 + (100vw - 1080px) / 4048px), 1.42)"),
		normCSS(`html[data-ui-scale="100"] { --ui-scale: 1; }`),
		normCSS(`html[data-ui-scale="125"] { --ui-scale: 1.25; }`),
		normCSS(`html[data-ui-scale="150"] { --ui-scale: 1.5; }`),
		normCSS(`@media (max-width: 520px) { :root, html[data-ui-scale] { --ui-scale: 1; } }`),
	)
}

func TestOptionC_DisplayScaleAndFluidChrome_Runtime(t *testing.T) {
	prelude := jsDOMShim + `
const lsMap = new Map();
globalThis.localStorage = { getItem: (k) => (lsMap.has(k) ? lsMap.get(k) : null), setItem: (k, v) => lsMap.set(k, String(v)), removeItem: (k) => lsMap.delete(k) };
globalThis.location = { search: '', href: 'http://127.0.0.1:46599/', pathname: '/' };
globalThis.window.__ANTIGRAVITY_SIDECAR_SEARCH__ = '';
globalThis.addEventListener = () => {};
const docAttrs = {};
const scaleButtons = ['auto', '100', '125', '150'].map((val) => {
  const b = makeEl('', 'seg-btn' + (val === 'auto' ? ' active' : ''));
  b.dataset.prefUiScale = val;
  b.setAttribute('data-pref-ui-scale', val);
  b.setAttribute('aria-pressed', val === 'auto' ? 'true' : 'false');
  return b;
});
const byIdMap = {};
const getOrMake = (id) => {
  if (!byIdMap[id]) {
    const el = makeEl(id, '');
    el.style.setProperty = (k, v) => { el.style[k] = v; };
    el.value = '100';
    byIdMap[id] = el;
  }
  return byIdMap[id];
};
globalThis.document = {
  hidden: false,
  documentElement: {
    style: { setProperty: () => {} },
    setAttribute: (k, v) => { docAttrs[k] = String(v); },
    getAttribute: (k) => docAttrs[k] ?? null,
    removeAttribute: (k) => { delete docAttrs[k]; },
  },
  body: getOrMake('body'),
  getElementById: (id) => getOrMake(id),
  querySelector: () => null,
  querySelectorAll: (sel) => (sel === '[data-pref-ui-scale]' ? scaleButtons : []),
  addEventListener: () => {},
  createElement: (tag) => makeEl('', tag),
};
`
	body := `
const N = window.__nectere;
const saved = [];
let prefsChangedCalls = 0;
N.api.savePrefs = (patch) => { saved.push(patch); return Promise.resolve(Object.assign({ ui_scale: 'auto' }, patch)); };
N.swarm = { onPrefsChanged: () => { prefsChangedCalls += 1; } };

N.ui.bindStoreSubscriptions();
N.ui.bindPrefsControls();
N.ui.syncUIScaleButtons(N.ui.getUIScale());
N.ui.applyPlasmaBrightnessDOM(125);
assert(docAttrs['data-plasma-boost'] === '1', 'custom brightness sets the boost flag');
N.ui.applyPlasmaBrightnessDOM(null);
assert(!('data-plasma-boost' in docAttrs), 'resetting brightness removes the boost flag');

assert(docAttrs['data-ui-scale'] === 'auto', 'initial data-ui-scale must be auto, got ' + docAttrs['data-ui-scale']);
assert(scaleButtons[0].classList.contains('active') && scaleButtons[0].getAttribute('aria-pressed') === 'true', 'Auto button active initially');

scaleButtons[2].dispatchClick();
runPromise(Promise.resolve());
assert(N.ui.getUIScale() === '125', 'clicking 125 button updates getUIScale() to 125');
assert(N.store.getState().prefs.uiScale === '125', 'store prefs.uiScale updated to 125');
assert(docAttrs['data-ui-scale'] === '125', 'documentElement data-ui-scale updated to 125');
assert(lsMap.get('nectere.uiScale') === '125', 'localStorage nectere.uiScale updated to 125');
assert(scaleButtons[2].classList.contains('active') && scaleButtons[2].getAttribute('aria-pressed') === 'true', '125 button active');
assert(!scaleButtons[0].classList.contains('active') && scaleButtons[0].getAttribute('aria-pressed') === 'false', 'Auto button deactivated');
assert(saved.length === 1 && saved[0].ui_scale === '125', 'savePrefs called with ui_scale=125');
assert(prefsChangedCalls >= 1, 'N.swarm.onPrefsChanged invoked on scale switch');

const savedBeforeSSE = saved.length;
N.store.dispatch(N.actions.prefsSseEvent({ ui_scale: '150%' }));
assert(N.ui.getUIScale() === '150', 'SSE 150% reconciled to 150');
assert(docAttrs['data-ui-scale'] === '150', 'DOM updated to 150 on SSE');
assert(scaleButtons[3].classList.contains('active') && scaleButtons[3].getAttribute('aria-pressed') === 'true', '150 button active on SSE');
assert(saved.length === savedBeforeSSE, 'SSE prefs update must not re-POST savePrefs');
`
	runJSHarness(t, "option_c_display_scale_runtime",
		appJSFamilyModules("store", "format", "api", "ui"),
		true, prelude, body)
}

const graphDOMShim = jsDOMShim + `
const lsMap = new Map();
globalThis.localStorage = { getItem: (k) => (lsMap.has(k) ? lsMap.get(k) : null), setItem: (k, v) => lsMap.set(k, String(v)), removeItem: (k) => lsMap.delete(k) };
globalThis.location = { search: '', href: 'http://127.0.0.1:46599/', pathname: '/' };
globalThis.window.__ANTIGRAVITY_SIDECAR_SEARCH__ = '';
globalThis.addEventListener = () => {};
globalThis.CSS = { escape: (x) => String(x) };
globalThis.innerWidth = 2560;
const docAttrs = {};
const byIdMap = {};

function makeSvgNode(tag) {
  const attrs = {}, ls = {}, children = [];
  let textVal = '';
  const el = {
    tagName: String(tag || 'div').toUpperCase(),
    dataset: {},
    style: { setProperty: (k, v) => { el.style[k] = v; } },
    children,
    parentNode: null,
    parentElement: null,
    scrollLeft: 0,
    scrollTop: 0,
    clientWidth: 0,
    clientHeight: 0,
    classList: makeClassList(''),
    listeners: ls,
    setAttribute(k, v) {
      attrs[k] = String(v);
      if (k === 'class') el.classList = makeClassList(v);
      if (k.startsWith('data-')) {
        const camel = k.slice(5).replace(/-([a-z])/g, (_, c) => c.toUpperCase());
        el.dataset[camel] = String(v);
      }
    },
    getAttribute: (k) => (Object.prototype.hasOwnProperty.call(attrs, k) ? attrs[k] : null),
    removeAttribute: (k) => { delete attrs[k]; },
    addEventListener: (ev, fn) => { (ls[ev] = ls[ev] || []).push(fn); },
    removeEventListener: () => {},
    dispatchEvent(ev) {
      for (const fn of (ls[ev.type] || [])) fn(ev);
    },
    appendChild(c) {
      if (!c) return c;
      children.push(c);
      c.parentNode = c.parentElement = el;
      return c;
    },
    insertBefore(c) { return el.appendChild(c); },
    removeChild(c) {
      const i = children.indexOf(c);
      if (i >= 0) children.splice(i, 1);
      return c;
    },
    focus() {},
    scrollIntoView() {},
    getBoundingClientRect() {
      if (el === svgEl) {
        const mt = parseFloat(el.style.marginTop || '0') || 0;
        const vpTop = vpEl ? vpEl.getBoundingClientRect().top : 0;
        return { left: 0, top: vpTop + mt, width: Number(attrs.width || 0), height: Number(attrs.height || 0), right: Number(attrs.width || 0), bottom: vpTop + mt + Number(attrs.height || 0) };
      }
      return { left: 0, top: 0, width: el.clientWidth || 100, height: el.clientHeight || 40, right: el.clientWidth || 100, bottom: el.clientHeight || 40 };
    },
    querySelector(sel) { return el.querySelectorAll(sel)[0] || null; },
    querySelectorAll(sel) {
      const out = [];
      const attrM = sel.match(/^\[([^\]=]+)(?:="([^"]*)")?\]$/);
      const clsM = sel.match(/^\.([a-zA-Z0-9_-]+)$/);
      const walk = (node) => {
        for (const c of (node.children || [])) {
          let hit = false;
          if (attrM) {
            const val = c.getAttribute(attrM[1]);
            hit = attrM[2] !== undefined ? val === attrM[2] : val !== null;
          } else if (clsM) {
            hit = c.classList && c.classList.contains(clsM[1]);
          }
          if (hit) out.push(c);
          walk(c);
        }
      };
      walk(el);
      return out;
    },
    closest() { return null; },
  };
  Object.defineProperty(el, 'className', { get: () => el.classList.toString(), set: (v) => { el.classList = makeClassList(v); } });
  Object.defineProperty(el, 'textContent', { get: () => textVal, set: (v) => { textVal = String(v ?? ''); } });
  Object.defineProperty(el, 'innerHTML', {
    get: () => el._rawHTML || '',
    set: (v) => { el._rawHTML = String(v ?? ''); if (v === '') children.length = 0; },
  });
  return el;
}

const surfaceEl = makeSvgNode('div');
const vpEl = makeSvgNode('div');
const svgEl = makeSvgNode('svg');
const emptyEl = makeSvgNode('div');
const controlsEl = makeSvgNode('div');
surfaceEl.appendChild(vpEl);
vpEl.appendChild(svgEl);

function setSurfaceDims(w, h) {
  surfaceEl.clientWidth = vpEl.clientWidth = w;
  surfaceEl.clientHeight = vpEl.clientHeight = h;
  surfaceEl.getBoundingClientRect = () => ({ left: 0, top: 0, width: w, height: h, right: w, bottom: h });
  vpEl.getBoundingClientRect = () => ({ left: 0, top: 0, width: w, height: h, right: w, bottom: h });
}
setSurfaceDims(2560, 1200);

globalThis.getComputedStyle = (el) => ({ paddingTop: el === vpEl ? '52px' : '0px' });
globalThis.document = {
  hidden: false,
  documentElement: {
    style: { setProperty: () => {} },
    setAttribute: (k, v) => { docAttrs[k] = String(v); },
    getAttribute: (k) => docAttrs[k] ?? null,
    removeAttribute: (k) => { delete docAttrs[k]; },
  },
  body: makeSvgNode('body'),
  head: makeSvgNode('head'),
  getElementById: (id) => (byIdMap[id] ||= makeSvgNode('div')),
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: () => {},
  createElement: (tag) => makeSvgNode(tag),
  createElementNS: (_ns, tag) => makeSvgNode(tag),
};
`

func TestOptionC_GraphScalingAndTDLR_JSRuntimeBehavior(t *testing.T) {
	body := `
const N = window.__nectere;
const { optionCScaleMetrics, denseCardMetrics, computeLayout, createGraphController } = N.graph;

// 1. Mobile <=520px untouched at 1.00x (t=0, maxAutoK=1.0, wideInfo=false, 84px dense card, >=12px fonts).
const mMobile = optionCScaleMetrics(390, 620, 'auto');
assert(mMobile.t === 0 && mMobile.maxAutoK === 1.0 && mMobile.wideInfo === false, '390px mobile locked at 1.0x: ' + JSON.stringify(mMobile));
assert(mMobile.cardWMin === 212 && mMobile.cardWMax === 256 && mMobile.cardH === 84, '390px dense card dimensions preserved');
const dmMobile = denseCardMetrics({ h: mMobile.cardH, wideInfo: mMobile.wideInfo });
assert(dmMobile.titleFont === 13.5 && dmMobile.metaFont === 12 && dmMobile.iconSize === 28, '390px dense card typography & icon preserved');

// 2. Desktop 2560px & Ultrawide 3440px scale up cleanly with maxAutoK clamped.
const m2560 = optionCScaleMetrics(2560, 1100, 'auto');
assert(m2560.t > 0.8 && m2560.wideInfo === true && m2560.maxAutoK > 1.35 && m2560.maxAutoK <= 1.50, '2560px Option C scale: ' + JSON.stringify(m2560));
const m3440 = optionCScaleMetrics(3440, 1200, 'auto');
assert(m3440.t === 1 && m3440.cardWMin === 256 && m3440.cardWMax === 320 && m3440.cardH === 102 && m3440.maxAutoK === 1.50, '3440px Option C max metrics: ' + JSON.stringify(m3440));
const dmWide = denseCardMetrics({ h: m3440.cardH, wideInfo: m3440.wideInfo });
assert(dmWide.titleFont === 14.5 && dmWide.metaFont === 12.5 && dmWide.iconSize === 32, '3440px dense card scales typography & 32px gyro icon');

// 3. Flat parallel 1-layer swarm lays out horizontally left-to-right in LR mode (never stacked vertically).
const flatNodes = ['t1', 't2', 't3', 't4'].map((id) => ({
  key: 'task:' + id, kind: 'task', id, label: 'Task ' + id, status: 'active', bucket: 'active', shape: 'rect', dense: true,
}));
const flatLayLR = computeLayout(flatNodes, [], 1400, 'LR', 900, 'auto');
const flatBoxes = flatNodes.map((n) => flatLayLR.pos.get(n.key));
assert(flatBoxes.every(Boolean), 'all flat parallel nodes placed in LR');
assert(flatBoxes.every((b) => b.y === flatBoxes[0].y), 'flat 1-layer LR shares single horizontal row Y, got ' + JSON.stringify(flatBoxes.map((b) => b.y)));
for (let i = 1; i < flatBoxes.length; i++) {
  assert(flatBoxes[i].x > flatBoxes[i - 1].x, 'flat 1-layer LR X strictly increases left-to-right');
}

// 4. Live createGraphController: 2-node autoFitK clamping, 390px=1.0x, optical vertical centering, manual zoom preservation, and TD/LR reset.
N.api.savePrefs = () => Promise.resolve({});
N.ui.bindStoreSubscriptions();
N.ui.setUIScale('auto', { persist: false });
N.ui.setGraphOrientation('TD', { persist: false });

const ctrl = createGraphController({
  svg: svgEl, viewport: vpEl, emptyEl, controlsEl, legendEl: null, prefix: 'optc',
});
N.swarm = { onPrefsChanged: () => ctrl.reflow({ clearManualOrientation: true }) };

const twoNodeModel = {
  graphId: 'swm-two',
  nodes: [
    { key: 'task:a', kind: 'task', id: 'a', label: 'Alpha Task', rawName: 't1_alpha', status: 'accepted', bucket: 'ok', shape: 'rect', dense: true, sub: '@w1', hostFull: 'node-dev-1.example.internal', hostTag: 'dev-1' },
    { key: 'task:b', kind: 'task', id: 'b', label: 'Beta Task', rawName: 't2_beta', status: 'active', bucket: 'active', shape: 'rect', dense: true, sub: '@w2', hostFull: 'node-dev-2.example.internal', hostTag: 'dev-2' },
  ],
  edges: [{ key: 'e1', from: 'task:a', to: 'task:b', kind: 'handoff', label: '' }],
};

setSurfaceDims(2560, 1200);
ctrl.update(twoNodeModel);
const k2560 = ctrl.getAutoFitK();
const maxK2560 = ctrl.getScaleMetrics().maxAutoK;
assert(k2560 > 1.0 && k2560 <= maxK2560 + 0.001, '2560px 2-node autoFitK clamped to (1.0, maxAutoK=' + maxK2560 + '], got ' + k2560);
assert(ctrl.getZoom() === k2560, 'initial zoom matches autoFitK');
const mtTall = parseInt(svgEl.style.marginTop || '0', 10);
assert(mtTall > 0, 'optical vertical centering sets positive marginTop on tall 1200px viewport, got ' + svgEl.style.marginTop);

for (const txt of svgEl.querySelectorAll('.node-title')) {
  const fs = parseFloat(txt.style.fontSize || '14');
  assert(fs >= 12, 'dense node title font >= 12px, got ' + fs);
}

setSurfaceDims(2560, 220);
ctrl.resize();
assert(svgEl.style.marginTop === '0px', 'short viewport resets marginTop to 0px, got ' + svgEl.style.marginTop);

setSurfaceDims(390, 620);
ctrl.resize();
assert(ctrl.getAutoFitK() === 1.0 && ctrl.getZoom() === 1.0, '390px mobile locks zoom & autoFitK at 1.0, got k=' + ctrl.getZoom() + ' auto=' + ctrl.getAutoFitK());

setSurfaceDims(2560, 1100);
ctrl.resize();
vpEl.dispatchEvent({ type: 'wheel', ctrlKey: true, deltaY: -120, clientX: 500, clientY: 300, preventDefault() {} });
assert(ctrl.isUserControlled() === true, 'Ctrl+Wheel sets userControlled=true');
const manualZoom = ctrl.getZoom();
assert(manualZoom > ctrl.getAutoFitK(), 'Ctrl+Wheel zoomed in above autoFitK');
ctrl.update({ ...twoNodeModel, nodes: twoNodeModel.nodes.map((n) => ({ ...n })) });
setSurfaceDims(2500, 1000);
ctrl.resize();
assert(ctrl.isUserControlled() === true && Math.abs(ctrl.getZoom() - manualZoom) < 0.001, 'manual zoom preserved across update & resize, got ' + ctrl.getZoom() + ' vs ' + manualZoom);

vpEl.scrollLeft = 140;
vpEl.scrollTop = 90;
ctrl.setOrientation('LR');
assert(ctrl.getOrientation() === 'LR', 'orientation toggled to LR');
assert(ctrl.isUserControlled() === false, 'TD->LR toggle resets userControlled');
assert(ctrl.getZoom() === ctrl.getAutoFitK(), 'TD->LR toggle restores autoFitK');
assert(vpEl.scrollLeft === 0 && vpEl.scrollTop === 0, 'TD->LR toggle resets scroll to (0,0)');

ctrl.update({ graphId: 'swm-flat', nodes: flatNodes, edges: [] });
const gNodes = svgEl.querySelectorAll('[data-node-key]');
assert(gNodes.length === 4, 'flat parallel swarm rendered 4 SVG nodes');
const renderedCoords = gNodes.map((g) => {
  const m = String(g.getAttribute('transform') || '').match(/translate\(\s*([^,\s]+)[,\s]+([^)]+)\)/);
  return m ? { x: parseFloat(m[1]), y: parseFloat(m[2]) } : null;
});
assert(renderedCoords.every(Boolean), 'all 4 rendered nodes have translate coords');
assert(renderedCoords.every((c) => c.y === renderedCoords[0].y), 'rendered 1-layer flat swarm in LR shares horizontal row Y: ' + JSON.stringify(renderedCoords));
for (let i = 1; i < renderedCoords.length; i++) {
  assert(renderedCoords[i].x > renderedCoords[i - 1].x, 'rendered 1-layer flat swarm in LR increases X left-to-right');
}
`
	runJSHarness(t, "option_c_graph_and_tdlr_runtime",
		appJSFamilyModules("store", "format", "api", "ui", "graph"),
		true, graphDOMShim, body)
}
