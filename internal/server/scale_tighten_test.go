package server

import (
	"slices"
	"testing"
)

func TestScaleTighten_BuildFallbackWorkspaceGraphMapFix(t *testing.T) {
	prelude := jsDOMShim + `
const domIds = {};
function makeDomNode(id, cls, tag) {
  const listeners = {};
  const attrs = {};
  const el = {
    id,
    tagName: String(tag || 'DIV').toUpperCase(),
    dataset: {},
    style: { setProperty() {}, removeProperty() {} },
    innerHTML: '',
    textContent: '',
    children: [],
    listeners,
    setAttribute(k, v) { attrs[k] = String(v); },
    getAttribute(k) { return Object.prototype.hasOwnProperty.call(attrs, k) ? attrs[k] : null; },
    removeAttribute(k) { delete attrs[k]; },
    addEventListener(ev, fn) { (listeners[ev] = listeners[ev] || []).push(fn); },
    removeEventListener() {},
    appendChild(child) { el.children.push(child); return child; },
    querySelectorAll() { return []; },
    querySelector() { return null; },
    closest() { return null; },
    getBoundingClientRect() { return { left: 0, top: 0, width: 960, height: 480 }; },
  };
  el.classList = makeClassList(cls || '');
  Object.defineProperty(el, 'className', { get: () => el.classList.toString(), set: (v) => { el.classList = makeClassList(v); } });
  if (id) domIds[id] = el;
  return el;
}
for (const [id, cls, tag] of [
  ['tab-swarm', 'tab-panel active', 'div'],
  ['subtab-overview', 'subtab-panel active', 'div'],
  ['workspace-graph-box', 'ws-graph-viewport', 'div'],
  ['swarm-graph-box', 'swarm-graph-box', 'div'],
  ['swarm-graph-empty', 'empty-state hidden', 'div'],
  ['swarm-svg', '', 'svg'],
]) makeDomNode(id, cls, tag);

globalThis.document = {
  hidden: false,
  documentElement: makeDomNode('html', '', 'html'),
  body: makeDomNode('body', '', 'body'),
  getElementById: (id) => domIds[id] || null,
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: () => {},
  removeEventListener: () => {},
  createElement: (tag) => makeDomNode('', '', tag),
  createElementNS: (_ns, tag) => makeDomNode('', '', tag),
};
globalThis.location = { search: '', pathname: '/' };
globalThis.addEventListener = () => {};
globalThis.fetch = () => Promise.resolve({
  ok: true, status: 200,
  headers: { get: () => 'application/json' },
  json: () => Promise.resolve({}),
});
`

	body := `
const N = window.__nectere;
assert(typeof N.graph?.extractTaskDeps === 'function', 'real extractTaskDeps must be loaded');

// Force refreshWorkspaceGraph to execute buildFallbackWorkspaceGraph(curView).
N.api.getWorkspaceGraph = async () => null;

const activeSwarm = {
  swarm_id: 'swm-map-fix',
  title: 'Fallback Map Test',
  goal_purpose: 'Verify taskById Map lookup',
  status: 'active',
  workspace_uris: ['file:///workspace/repos/nectere'],
  task_order: ['t1_seed', 't2_dep_upper', 't3_dep_lower'],
  tasks: {
    t1_seed: {
      task_id: 'tid-001',
      name: 't1_seed',
      status: 'accepted',
      generation: 1,
      owned_paths: ['a.go'],
    },
    t2_dep_upper: {
      task_id: 'tid-002',
      name: 't2_dep_upper',
      status: 'active',
      generation: 1,
      pinned_deps: [{ TaskID: 'tid-001', Outcome: 'completed' }],
    },
    t3_dep_lower: {
      task_id: 'tid-003',
      name: 't3_dep_lower',
      status: 'waiting_deps',
      generation: 1,
      pinned_deps: [{ task_id: 'tid-002', outcome: 'completed' }],
    },
  },
  members: {
    w1: { name: 'w1', state: 'working' },
  },
};

N.store.dispatch(N.actions.swarmsLoaded([
  { swarm_id: 'swm-map-fix', title: 'Fallback Map Test', status: 'active', workspace_dir: '/workspace/repos/nectere' },
]));
N.store.dispatch(N.actions.swarmDetailLoaded(activeSwarm, [], { board: [], head_seq: 1 }));

runPromise((async () => {
  const graph = await N.swarm.refreshWorkspaceGraph(true);
  assert(graph && Array.isArray(graph.swarms) && graph.swarms.length === 1, 'expected 1 fallback swarm');
  const sw = graph.swarms[0];
  assert(sw.nodes.length === 3, 'expected 3 nodes, got ' + sw.nodes.length);

  const byName = new Map(sw.nodes.map((n) => [n.name, n]));
  const n2 = byName.get('t2_dep_upper');
  const n3 = byName.get('t3_dep_lower');
  assert(n2 && n2.depends_on.length === 1, 't2_dep_upper should resolve TaskID via Map');
  assert(n2.depends_on[0] && n2.depends_on[0].name === 't1_seed', 'expected t1_seed dep, got ' + JSON.stringify(n2.depends_on));
  assert(n3 && n3.depends_on.length === 1 && n3.depends_on[0].name === 't2_dep_upper', 'expected t2_dep_upper dep via lowercase task_id');

  // Verify buildFallbackWorkspaceGraph edges extracted dep names cleanly.
  assert(sw.edges.some((e) => e.from && e.from.name === 't1_seed' && e.to === 't2_dep_upper')
    || sw.edges.some((e) => e.from === 't1_seed' && e.to === 't2_dep_upper'),
    'expected edge from t1_seed to t2_dep_upper, got ' + JSON.stringify(sw.edges));
})());
`

	var assets []string
	for _, fam := range []string{"store", "format", "api", "ui", "graph", "swarm", "workspace_graph"} {
		assets = append(assets, appJSFamilyModules(fam)...)
	}
	runJSHarness(t, "scale_tighten_fallback_map", assets, false, prelude, body)
}

func TestScaleTighten_WorkspaceGraphSingleBuildAndClear(t *testing.T) {
	prelude := jsDOMShim + `
let nextTimerId = 1;
let nextRafId = 1;
const activeTimers = new Set();
const cancelledTimers = [];
const cancelledRafs = [];
const rafQueue = [];
globalThis.setTimeout = () => { const id = nextTimerId++; activeTimers.add(id); return id; };
globalThis.clearTimeout = (id) => { if (id) { activeTimers.delete(id); cancelledTimers.push(id); } };
globalThis.requestAnimationFrame = (fn) => { const id = nextRafId++; rafQueue.push({ id, fn }); return id; };
globalThis.cancelAnimationFrame = (id) => { if (id) cancelledRafs.push(id); };

let nsCreateCount = 0;
function makeWsEl(tag) {
  const attrs = {};
  const listeners = {};
  const el = {
    tagName: String(tag || 'DIV').toUpperCase(),
    dataset: {},
    style: {},
    textContent: '',
    innerHTML: '',
    children: [],
    parentNode: null,
    listeners,
    removedListeners: [],
    setAttribute(k, v) {
      attrs[k] = String(v);
      if (k === 'class') el.classList = makeClassList(v);
    },
    getAttribute(k) { return Object.prototype.hasOwnProperty.call(attrs, k) ? attrs[k] : null; },
    removeAttribute(k) { delete attrs[k]; },
    addEventListener(ev, fn) { (listeners[ev] = listeners[ev] || []).push(fn); },
    removeEventListener(ev, fn) {
      el.removedListeners.push(ev);
      if (listeners[ev]) listeners[ev] = listeners[ev].filter((f) => f !== fn);
    },
    appendChild(c) { c.parentNode = el; el.children.push(c); return c; },
    removeChild(c) {
      const i = el.children.indexOf(c);
      if (i >= 0) el.children.splice(i, 1);
      c.parentNode = null;
      return c;
    },
    closest() { return null; },
    querySelectorAll() { return []; },
    querySelector() { return null; },
    getBoundingClientRect() { return { left: 0, top: 0, width: 960, height: 520 }; },
  };
  el.classList = makeClassList('');
  Object.defineProperty(el, 'firstChild', { get: () => el.children[0] || null });
  Object.defineProperty(el, 'className', { get: () => el.classList.toString(), set: (v) => { el.classList = makeClassList(v); } });
  return el;
}

const container = makeWsEl('div');
globalThis.document = {
  hidden: false,
  documentElement: makeWsEl('html'),
  body: makeWsEl('body'),
  getElementById: (id) => (id === 'workspace-graph-box' ? container : null),
  querySelector: () => null,
  querySelectorAll: () => [],
  createElement: (tag) => makeWsEl(tag),
  createElementNS: (_ns, tag) => { nsCreateCount += 1; return makeWsEl(tag); },
};
globalThis.ResizeObserver = class {
  constructor() { this.disconnected = false; }
  observe() {}
  disconnect() { this.disconnected = true; }
};
`

	body := `
const N = window.__nectere;
const data = {
  ws_key: '/repo/nectere',
  repo_name: 'nectere',
  branch: 'main',
  swarms: [
    {
      swarm_id: 'swm-a',
      title: 'Swarm Alpha',
      status: 'active',
      active_agents: 2,
      total_agents: 3,
      done_tasks: 1,
      total_tasks: 2,
      effective_pct: 50,
      element_key: 'pro-next',
      nodes: [
        { name: 't1', label: 'Init', status: 'accepted', wave: 0, depends_on: [] },
        { name: 't2', label: 'Build', status: 'active', wave: 1, depends_on: ['t1'] },
      ],
      edges: [{ from: 't1', to: 't2' }],
    },
    {
      swarm_id: 'swm-b',
      parent_swarm_id: 'swm-a',
      title: 'Swarm Beta',
      status: 'active',
      active_agents: 1,
      total_agents: 1,
      done_tasks: 0,
      total_tasks: 1,
      effective_pct: 0,
      element_key: 'flash-next',
      nodes: [{ name: 'b1', label: 'Verify', status: 'pending', wave: 0, depends_on: [] }],
      edges: [],
    },
  ],
  links: [{ from: 'swm-a', to: 'swm-b', kind: 'lineage', label: 'child' }],
  solos: [],
  remotes: [],
  overlaps: [],
};

// 1) Initial build.
const m1 = N.wsGraph.render(container, data, { layout: 'portals', focusId: 'swm-a' });
assert(m1 && m1.svgEl, 'first render must build svgEl');
const svg1 = m1.svgEl;
const nsAfterFirst = nsCreateCount;
assert(nsAfterFirst > 0, 'expected SVG nodes created on initial build');
const boundListenerCount = Object.values(container.listeners).reduce((n, arr) => n + arr.length, 0);
assert(boundListenerCount === 8, 'expected 8 viewport listeners bound, got ' + boundListenerCount);

// 2) Focus-only re-render must reuse svgEl without creating any new SVG DOM nodes.
const m2 = N.wsGraph.render(container, data, { layout: 'portals', focusId: 'swm-b', preserveView: true });
assert(m2 === m1, 'expected same mount returned on focus-only update');
assert(m2.svgEl === svg1, 'expected single-build svgEl reuse on focus-only update');
assert(nsCreateCount === nsAfterFirst, 'expected zero SVG elements created on focus-only update, delta=' + (nsCreateCount - nsAfterFirst));
assert(m2.appliedFocusId === 'swm-b', 'expected appliedFocusId patched to swm-b');
const portalB = m2.focusRefs.portalRefs.find((r) => r.swarmId === 'swm-b');
const portalA = m2.focusRefs.portalRefs.find((r) => r.swarmId === 'swm-a');
assert(portalB.portalEl.classList.contains('is-focused'), 'swm-b portal should be focused in place');
assert(!portalA.portalEl.classList.contains('is-focused'), 'swm-a portal should lose focus in place');

// Trigger wheel interaction so wheelInteractingTimer + transformRaf are active before clear().
const wheelFn = container.listeners.wheel[0];
wheelFn({ deltaY: 120, clientX: 200, clientY: 200, preventDefault() {} });
assert(container.getAttribute('data-interacting') === '1', 'wheel should set data-interacting=1');

// 3) clear() must remove children, detach listeners, cancel timers/rAF, and reset mount fields.
N.wsGraph.clear(container);
assert(container.children.length === 0, 'clear() must remove all child nodes');
assert(container.getAttribute('data-interacting') === null, 'clear() must remove data-interacting');
assert(!container.classList.contains('is-panning'), 'clear() must remove is-panning');
assert(m1.svgEl === null && m1.worldEl === null && m1.model === null && m1.focusRefs === null, 'clear() must null mount references');
assert(m1.sceneSig === '' && m1.appliedFocusId === '', 'clear() must reset sceneSig and appliedFocusId');
assert(container.removedListeners.length === 8, 'clear() must remove all 8 viewport listeners, removed=' + container.removedListeners.length);
assert(cancelledRafs.length >= 1 && cancelledTimers.length >= 1, 'clear() must cancel pending rAF and wheel timer');

// 4) Subsequent render creates a brand new mount and SVG.
const m3 = N.wsGraph.render(container, data, { layout: 'portals' });
assert(m3 !== m1 && m3.svgEl && m3.svgEl !== svg1, 'post-clear render must allocate a fresh mount and svgEl');
`

	assets := append(appJSFamilyModules("format"), appJSFamilyModules("workspace_graph")...)
	runJSHarness(t, "scale_tighten_ws_graph_single_build_clear", assets, false, prelude, body)
}

func TestScaleTighten_CloseTranscriptViewerClearsDOMAndData(t *testing.T) {
	prelude := jsDOMShim + `
const byId = {};
const toasts = [];
let nextIntervalId = 1;
const clearedIntervals = [];
let abortCount = 0;

globalThis.setInterval = () => nextIntervalId++;
globalThis.clearInterval = (id) => { clearedIntervals.push(id); };
globalThis.AbortController = class {
  constructor() {
    const ls = {};
    this.signal = {
      aborted: false,
      addEventListener: (ev, fn) => { (ls[ev] = ls[ev] || []).push(fn); },
      removeEventListener: (ev, fn) => { if (ls[ev]) ls[ev] = ls[ev].filter((f) => f !== fn); },
    };
    this._ls = ls;
  }
  abort() {
    this.signal.aborted = true;
    abortCount += 1;
    for (const fn of (this._ls.abort || [])) fn();
  }
};

function makeTxEl(tag) {
  const attrs = {};
  const listeners = {};
  let idVal = '';
  let htmlVal = '';
  const el = {
    tagName: String(tag || 'DIV').toUpperCase(),
    dataset: {},
    style: { setProperty() {}, removeProperty() {} },
    textContent: '',
    scrollHeight: 0,
    scrollTop: 0,
    clientHeight: 0,
    children: [],
    open: false,
    listeners,
    showModal() { el.open = true; attrs.open = ''; },
    close() { el.open = false; delete attrs.open; },
    setAttribute(k, v) {
      attrs[k] = String(v);
      if (k === 'id') el.id = String(v);
    },
    getAttribute(k) { return Object.prototype.hasOwnProperty.call(attrs, k) ? attrs[k] : null; },
    removeAttribute(k) {
      delete attrs[k];
      if (k === 'open') el.open = false;
    },
    addEventListener(ev, fn) { (listeners[ev] = listeners[ev] || []).push(fn); },
    appendChild(child) { el.children.push(child); return child; },
    click() { (listeners.click || []).forEach((fn) => fn({ target: el, preventDefault() {}, stopPropagation() {} })); },
  };
  el.classList = makeClassList('');
  Object.defineProperty(el, 'id', {
    get: () => idVal,
    set: (v) => { idVal = String(v || ''); if (idVal) byId[idVal] = el; },
  });
  Object.defineProperty(el, 'className', { get: () => el.classList.toString(), set: (v) => { el.classList = makeClassList(v); } });
  Object.defineProperty(el, 'innerHTML', {
    get: () => htmlVal,
    set: (v) => {
      htmlVal = String(v || '');
      // Register static transcript shell IDs created by ensureTranscriptDialog.
      for (const knownId of ['tx-viewer-title', 'tx-viewer-pills', 'tx-viewer-sub', 'btn-tx-autorefresh', 'btn-tx-refresh', 'btn-tx-copy', 'btn-tx-close', 'tx-viewer-body']) {
        if (htmlVal.includes('id="' + knownId + '"') && !byId[knownId]) {
          const child = makeTxEl('div');
          child.id = knownId;
        }
      }
    },
  });
  return el;
}

const docHead = makeTxEl('head');
const docBody = makeTxEl('body');
globalThis.document = {
  hidden: false,
  head: docHead,
  body: docBody,
  documentElement: makeTxEl('html'),
  getElementById: (id) => byId[id] || null,
  createElement: (tag) => makeTxEl(tag),
  querySelectorAll: () => [],
  addEventListener: () => {},
};
globalThis.location = { search: '', pathname: '/' };
Object.defineProperty(globalThis, 'navigator', {
  configurable: true,
  value: { clipboard: { writeText: () => Promise.resolve() } },
});

let failTranscript = false;
globalThis.fetch = (url) => {
  const u = String(url || '');
  if (u.startsWith('/api/transcripts/')) {
    if (failTranscript) {
      return Promise.resolve({
        ok: false, status: 500, statusText: 'Err',
        headers: { get: () => 'application/json' },
        json: () => Promise.resolve({ error: 'tx boom' }),
        text: () => Promise.resolve('tx boom'),
      });
    }
    return Promise.resolve({
      ok: true, status: 200,
      headers: { get: () => 'application/json' },
      json: () => Promise.resolve({
        conversation_id: 'conv-tx-1',
        title: 'Debug Session',
        driver: 'codex',
        status: 'running',
        items: [{ role: 'assistant', kind: 'text', text: 'hello world', timestamp: '2026-12-16T00:00:00Z' }],
      }),
    });
  }
  return Promise.resolve({
    ok: true, status: 200,
    headers: { get: () => 'application/json' },
    json: () => Promise.resolve({ driver: 'codex' }),
  });
};
`

	body := `
const N = window.__nectere;
N.ui = { showToast: (msg) => toasts.push(msg) };

runPromise((async () => {
  assert(N.api.openTranscriptViewer('conv-tx-1') === true, 'openTranscriptViewer should succeed');
  const txBody = document.getElementById('tx-viewer-body');
  for (let i = 0; i < 40 && !txBody?.innerHTML?.includes('hello world'); i += 1) {
    await Promise.resolve();
  }

  const dlg = document.getElementById('nectere-transcript-dialog');
  const copyBtn = document.getElementById('btn-tx-copy');
  assert(dlg && dlg.open === true, 'dialog must be open after openTranscriptViewer');
  assert(txBody && txBody.innerHTML.includes('hello world'), 'tx-viewer-body must render transcript items');

  // Clicking copy while open uses txState.data -> produces toast.
  copyBtn.click();
  await Promise.resolve();
  assert(toasts.length === 1 && toasts[0].includes('copied'), 'copy while open should succeed, toasts=' + JSON.stringify(toasts));

  // Close transcript viewer -> must stop polling, clear body DOM, clear txState.data & txState.error, close dialog.
  N.api.closeTranscriptViewer();
  assert(clearedIntervals.length >= 1, 'closeTranscriptViewer must stop pollTimer via clearInterval');
  assert(txBody.innerHTML === '', 'closeTranscriptViewer must clear #tx-viewer-body innerHTML');
  assert(dlg.open === false && dlg.getAttribute('open') === null, 'closeTranscriptViewer must close dialog');

  // Clicking copy after close must be a no-op because txState.data was cleared to null.
  copyBtn.click();
  await Promise.resolve();
  assert(toasts.length === 1, 'txState.data must be null after closeTranscriptViewer (copy should be a no-op)');

  // Also verify txState.error is cleared on close (trigger error state, close, re-open without error).
  failTranscript = true;
  N.api.openTranscriptViewer('conv-tx-1');
  for (let i = 0; i < 40 && !txBody?.innerHTML?.includes('tx-err'); i += 1) {
    await Promise.resolve();
  }
  assert(txBody.innerHTML.includes('tx-err'), 'expected error banner rendered before close');
  N.api.closeTranscriptViewer();
  assert(txBody.innerHTML === '', 'closeTranscriptViewer must clear error DOM');
})());
`

	assets := append(slices.Clone(appJSFamilyModules("store")), append(appJSFamilyModules("format"), appJSFamilyModules("api")...)...)
	runJSHarness(t, "scale_tighten_close_tx_viewer", assets, false, prelude, body)
}

func TestScaleTighten_LRUMapGetNonMutatingHits(t *testing.T) {
	prelude := jsDOMShim + `
globalThis.document = { hidden: false, documentElement: makeEl('html'), getElementById: () => null, querySelectorAll: () => [], addEventListener: () => {} };
globalThis.location = { search: '', pathname: '/' };
globalThis.fetch = () => Promise.resolve({ ok: true, status: 200, headers: { get: () => 'application/json' }, json: () => Promise.resolve({}) });
`

	body := `
const N = window.__nectere;
const cache = N.state.swarmUsageCache;
assert(cache instanceof Map && typeof cache.touch === 'function', 'swarmUsageCache must be StoreBackedMap with touch()');

// Seed 3 entries -> order becomes ['s1', 's2', 's3'], MRU is 's3'.
N.api.lruSetUsage(cache, 's1', { data: { total_tokens: 10 }, ts: 1 });
N.api.lruSetUsage(cache, 's2', { data: { total_tokens: 20 }, ts: 2 });
N.api.lruSetUsage(cache, 's3', { data: { total_tokens: 30 }, ts: 3 });

const origDispatch = N.store.dispatch;
const dispatched = [];
N.store.dispatch = (action) => {
  dispatched.push(action.type);
  return origDispatch(action);
};

// 1) MRU hit ('s3') must NOT dispatch any store action or mutate state references.
const stateBeforeMru = N.store.getState();
const hitMru = N.api.lruGetUsage(cache, 's3');
assert(hitMru && hitMru.data.total_tokens === 30, 'expected cached s3 entry');
assert(dispatched.length === 0, 'MRU hit must trigger 0 store dispatches, got ' + JSON.stringify(dispatched));
assert(N.store.getState() === stateBeforeMru, 'MRU hit must keep store state reference identical');

// 2) Non-MRU hit ('s1') must dispatch only USAGE_CACHE_TOUCH (never delete+set) and preserve byId object identity.
const byIdBeforeTouch = N.store.getState().usageBySwarm.byId;
const hitOlder = N.api.lruGetUsage(cache, 's1');
assert(hitOlder && hitOlder.data.total_tokens === 10, 'expected cached s1 entry');
const touchType = N.actions.usageCacheTouch('s1').type;
assert(dispatched.length === 1 && dispatched[0] === touchType,
  'non-MRU hit must dispatch exactly ' + touchType + ', got ' + JSON.stringify(dispatched));
assert(N.store.getState().usageBySwarm.byId === byIdBeforeTouch,
  'USAGE_CACHE_TOUCH must not mutate usageBySwarm.byId reference');
assert(JSON.stringify(N.store.getState().usageBySwarm.order) === JSON.stringify(['s2', 's3', 's1']),
  'order should move s1 to MRU tail, got ' + JSON.stringify(N.store.getState().usageBySwarm.order));

// 3) Missing key returns null and triggers 0 dispatches.
dispatched.length = 0;
assert(N.api.lruGetUsage(cache, 'missing') === null, 'missing key must return null');
assert(dispatched.length === 0, 'cache miss must trigger 0 dispatches');
assert(cache.touch('missing') === false, 'touch() on missing key must return false');

// 4) Clear ETag cache resets internal byte accounting cleanly.
N.api.clearEtagCache();
`

	assets := append(slices.Clone(appJSFamilyModules("store")), append(appJSFamilyModules("format"), appJSFamilyModules("api")...)...)
	runJSHarness(t, "scale_tighten_lru_map_get", assets, false, prelude, body)
}

func TestScaleTighten_BackdropAndGyroOcclusionBackoff(t *testing.T) {
	prelude := jsDOMShim + `
let fakeNow = 1000;
let nextTimerId = 1;
let nextRafId = 1;
const timers = new Map();
const rafQueue = [];
const winListeners = {};
const docListeners = {};
const ioCallbacks = [];

globalThis.performance = { now: () => fakeNow };
globalThis.setTimeout = (fn, ms) => {
  const id = nextTimerId++;
  timers.set(id, { id, fn, delay: Number(ms || 0), runAt: fakeNow + Math.max(0, Number(ms || 0)) });
  return id;
};
globalThis.clearTimeout = (id) => { timers.delete(id); };
globalThis.requestAnimationFrame = (fn) => {
  const id = nextRafId++;
  rafQueue.push({ id, fn });
  return id;
};
globalThis.cancelAnimationFrame = (id) => {
  const idx = rafQueue.findIndex((x) => x.id === id);
  if (idx >= 0) rafQueue.splice(idx, 1);
};
function advanceClock(ms) {
  const target = fakeNow + ms;
  while (true) {
    let nextTimer = null;
    for (const t of timers.values()) {
      if (t.runAt <= target && (!nextTimer || t.runAt < nextTimer.runAt || (t.runAt === nextTimer.runAt && t.id < nextTimer.id))) {
        nextTimer = t;
      }
    }
    if (!nextTimer) break;
    timers.delete(nextTimer.id);
    fakeNow = Math.max(fakeNow, nextTimer.runAt);
    nextTimer.fn();
  }
  fakeNow = target;
}
function flushNextRaf() {
  const item = rafQueue.shift();
  if (item) item.fn(fakeNow);
  return Boolean(item);
}

globalThis.matchMedia = () => ({ matches: false });
globalThis.localStorage = { getItem: () => null, setItem: () => {} };
globalThis.location = { search: '', pathname: '/' };
const fakeParent = { postMessage: () => {} };
globalThis.parent = fakeParent;
globalThis.top = fakeParent;
globalThis.addEventListener = (ev, fn) => { (winListeners[ev] = winListeners[ev] || []).push(fn); };
globalThis.removeEventListener = (ev, fn) => {
  if (winListeners[ev]) winListeners[ev] = winListeners[ev].filter((f) => f !== fn);
};
globalThis.dispatchEvent = (ev) => {
  const t = ev?.type;
  for (const fn of [...(winListeners[t] || [])]) fn(ev);
};
function emitWin(type, ev) {
  for (const fn of [...(winListeners[type] || [])]) fn({ type, ...(ev || {}) });
}
function emitDoc(type, ev) {
  for (const fn of [...(docListeners[type] || [])]) fn({ type, ...(ev || {}) });
}

globalThis.IntersectionObserver = class {
  constructor(cb) { this.cb = cb; ioCallbacks.push(cb); }
  observe() {}
  unobserve() {}
  disconnect() {}
};
const roCallbacks = [];
globalThis.ResizeObserver = class {
  constructor(cb) { this.cb = cb; roCallbacks.push(cb); }
  observe() {}
  disconnect() {}
};
globalThis.MutationObserver = class {
  observe() {}
  disconnect() {}
};
globalThis.getComputedStyle = () => ({ getPropertyValue: () => '#38bdf8' });

let glDraws = 0;
let glLostCount = 0;
function makeMockGL() {
  return {
    VERTEX_SHADER: 1, FRAGMENT_SHADER: 2, COMPILE_STATUS: 3, LINK_STATUS: 4,
    ARRAY_BUFFER: 5, STATIC_DRAW: 6, FLOAT: 7, TEXTURE0: 8, TEXTURE_2D: 9,
    UNPACK_ALIGNMENT: 10, TEXTURE_MIN_FILTER: 11, TEXTURE_MAG_FILTER: 12,
    NEAREST: 13, TEXTURE_WRAP_S: 14, TEXTURE_WRAP_T: 15, CLAMP_TO_EDGE: 16,
    RGBA: 17, UNSIGNED_BYTE: 18, TRIANGLE_STRIP: 19,
    createShader: () => ({}), shaderSource: () => {}, compileShader: () => {},
    getShaderParameter: () => true, deleteShader: () => {},
    createProgram: () => ({}), attachShader: () => {}, linkProgram: () => {},
    getProgramParameter: () => true, deleteProgram: () => {},
    createBuffer: () => ({}), bindBuffer: () => {}, bufferData: () => {}, deleteBuffer: () => {},
    getAttribLocation: () => 0, enableVertexAttribArray: () => {}, vertexAttribPointer: () => {},
    createTexture: () => ({}), activeTexture: () => {}, bindTexture: () => {},
    pixelStorei: () => {}, texParameteri: () => {}, texImage2D: () => {}, deleteTexture: () => {},
    getUniformLocation: (_, name) => name, viewport: () => {}, useProgram: () => {},
    uniform1i: () => {}, uniform1f: () => {}, uniform2f: () => {}, uniform3f: () => {},
    uniform4f: () => {}, uniform4fv: () => {},
    drawArrays: () => { glDraws += 1; },
    getExtension: () => ({ loseContext: () => { glLostCount += 1; } }),
  };
}

let gyro2dDraws = 0;
function makeMockEl(tag) {
  const attrs = {};
  const listeners = {};
  const el = {
    tagName: String(tag || 'DIV').toUpperCase(),
    style: { setProperty() {} },
    dataset: {},
    className: '',
    isConnected: true,
    width: 0, height: 0,
    clientWidth: 1280, clientHeight: 720,
    children: [],
    parentElement: null,
    listeners,
    setAttribute(k, v) { attrs[k] = String(v); },
    removeAttribute(k) { delete attrs[k]; },
    getAttribute(k) { return Object.prototype.hasOwnProperty.call(attrs, k) ? attrs[k] : null; },
    addEventListener(ev, fn) { (listeners[ev] = listeners[ev] || []).push(fn); },
    removeEventListener() {},
    insertBefore(child) { el.children.unshift(child); return child; },
    appendChild(child) { el.children.push(child); return child; },
    remove() { el.isConnected = false; },
    closest: () => null,
    querySelectorAll: () => [],
    getBoundingClientRect() { return { left: 0, top: 0, width: el.clientWidth, height: el.clientHeight }; },
    getContext(kind) {
      if (kind === 'webgl') return makeMockGL();
      if (kind === '2d') {
        return {
          setTransform() {}, clearRect() { gyro2dDraws += 1; }, fillRect() {}, beginPath() {}, moveTo() {}, lineTo() {},
          arc() {}, fill() {}, stroke() {}, save() {}, restore() {}, roundRect() {}, arcTo() {}, closePath() {},
          drawImage() {},
          createRadialGradient: () => ({ addColorStop() {} }),
          createLinearGradient: () => ({ addColorStop() {} }),
        };
      }
      return null;
    },
  };
  el.classList = { contains: () => false, toggle: () => {}, add: () => {}, remove: () => {} };
  return el;
}

const htmlEl = makeMockEl('html');
const bodyEl = makeMockEl('body');
const byId = {};
globalThis.document = {
  hidden: false,
  readyState: 'complete',
  documentElement: htmlEl,
  body: bodyEl,
  getElementById: (id) => byId[id] || null,
  createElement: (tag) => makeMockEl(tag),
  createElementNS: (_ns, tag) => makeMockEl(tag),
  querySelectorAll: () => [],
  addEventListener: (ev, fn) => { (docListeners[ev] = docListeners[ev] || []).push(fn); },
  removeEventListener: () => {},
};
`

	body := `
const N = window.__nectere;
const surface = makeMockEl('div');
const viewport = makeMockEl('div');
viewport.parentElement = surface;
const svg = makeMockEl('svg');
N.graph.createGraphController({ svg, viewport, prefix: 'occ' });
const lg = N.livingGrid;
assert(lg && typeof lg.getPerfStats === 'function', 'livingGrid must initialize');

// Register a connected visible gyro canvas.
const gyroCv = makeMockEl('canvas');
const ok = N.gyro.registerCanvas(gyroCv, 'pro-next', 24, 1, { inViewport: true });
assert(ok === true, 'gyro canvas registration must succeed');

// 1) Backoff: drawing 1 backdrop tick + 1 gyro tick schedules next ticks via setTimeout (>0ms), not immediate rAF.
assert(rafQueue.length >= 2, 'expected initial backdrop and gyro rAF scheduled');
while (rafQueue.length) flushNextRaf();
assert(glDraws >= 1 && gyro2dDraws >= 1, 'expected initial backdrop GL draw and gyro 2D draw');
assert(rafQueue.length === 0, 'steady tick must use setTimeout backoff rather than immediate rAF');
const timerDelays = Array.from(timers.values()).map((t) => t.delay);
assert(timerDelays.some((d) => d > 0), 'expected positive setTimeout backoff delays, got ' + JSON.stringify(timerDelays));

// Advance 90ms so both backoff timers re-arm rAF and verify second draw happens.
advanceClock(90);
while (rafQueue.length) flushNextRaf();
assert(glDraws >= 2 && gyro2dDraws >= 2, 'backoff timers should advance draws after interval');

// 2) Spoofed non-parent aux-visibility message must be ignored.
emitWin('message', { source: {}, data: { type: 'aux-visibility', payload: { occluded: true } } });
assert(N.visibility.isPaused() === false, 'non-parent aux-visibility must be ignored');
assert(htmlEl.getAttribute('data-host-occluded') === null, 'non-parent message must not set data-host-occluded');

// 3) Parent aux-visibility occlusion pauses immediately (0ms), cancels timers/rAF, and releases backing after 2000ms.
emitWin('message', { source: fakeParent, data: { type: 'aux-visibility', payload: { occluded: true } } });
assert(htmlEl.getAttribute('data-host-occluded') === '1', 'parent occlusion must set data-host-occluded=1');
assert(htmlEl.getAttribute('data-ui-paused') === '1', 'parent occlusion must set data-ui-paused=1');
assert(N.visibility.isPaused() === true && N.visibility.isHostOccluded() === true, 'visibility API must reflect host occlusion');
const drawsAtOcclude = glDraws;
const gyroAtOcclude = gyro2dDraws;
advanceClock(1000);
while (rafQueue.length) flushNextRaf();
assert(glDraws === drawsAtOcclude && gyro2dDraws === gyroAtOcclude, 'no draws may occur while occluded');
assert(lg.getPerfStats().backingW > 0, 'backing store kept during 2000ms grace before release');
advanceClock(1100);
assert(lg.getPerfStats().backingW === 0 && lg.getPerfStats().backingH === 0, 'backing store must release after 2000ms occlusion');
assert(surface.children[0]?.style?.display === 'none', 'released backdrop canvas must be hidden (display:none) to avoid white/broken WebGL placeholder');

// 4) Un-occluding restores backing store and resumes backdrop + gyro.
emitWin('message', { source: fakeParent, data: { type: 'aux-visibility', payload: { visible: true } } });
assert(htmlEl.getAttribute('data-host-occluded') === null, 'visible=true must clear data-host-occluded');
assert(htmlEl.getAttribute('data-ui-paused') === null, 'visible=true must clear data-ui-paused');
assert(N.visibility.isPaused() === false, 'visible=true must unpause');
assert(lg.getPerfStats().backingW > 0 && surface.children[0]?.style?.display !== 'none', 'backing store must reallocate and unhide on resume');
while (rafQueue.length) flushNextRaf();
assert(glDraws > drawsAtOcclude && gyro2dDraws > gyroAtOcclude, 'draws must resume after un-occlude');

// 5) Window blur uses 2000ms grace; focus cancels early; full blur stops animation while keeping visible canvases frozen (no blanking/context loss), and subsequent occlusion still releases.
emitWin('blur');
advanceClock(1000);
assert(N.visibility.isPaused() === false, 'blur must not pause before 2000ms grace');
emitWin('focus');
advanceClock(1500);
assert(N.visibility.isPaused() === false, 'focus must cancel pending blur pause timer');

emitWin('blur');
advanceClock(2100);
assert(N.visibility.isBlurred() === true && N.visibility.isPaused() === true, 'blur must pause after 2000ms');
const drawsAtBlur = glDraws;
const gyroAtBlur = gyro2dDraws;
const lostAtBlur = glLostCount;
advanceClock(3000);
while (rafQueue.length) flushNextRaf();
assert(glDraws === drawsAtBlur && gyro2dDraws === gyroAtBlur, 'no animation draws may occur while blurred');
assert(glLostCount === lostAtBlur, 'visible blur must not call WEBGL_lose_context');
assert(lg.getPerfStats().backingW > 0 && surface.children[0]?.style?.display !== 'none', 'visible blurred backdrop must stay painted and frozen instead of releasing/blanking');
assert(gyroCv.width > 0 && gyroCv.height > 0, 'visible blurred gyro badge must stay painted instead of disappearing');
// ResizeObserver while blurred must keep frozen canvas intact (1 static redraw if size changed, no loseContext, no animation loop).
surface.clientWidth = 960;
surface.clientHeight = 640;
for (const cb of roCallbacks) cb();
assert(glLostCount === lostAtBlur && lg.getPerfStats().backingW > 0 && surface.children[0]?.style?.display !== 'none', 'resize while blurred must not release/hide backdrop');
assert(glDraws === drawsAtBlur + 1, 'resize while blurred must redraw one static frame for new size');
assert(rafQueue.length === 0, 'resize while blurred must not restart animation loop');
// Transitioning from blurred -> occluded must still notify subscribers and release backing store + hide canvas.
emitWin('message', { source: fakeParent, data: { type: 'aux-visibility', payload: { occluded: true } } });
advanceClock(2100);
assert(lg.getPerfStats().backingW === 0 && surface.children[0]?.style?.display === 'none', 'occluding a blurred pane must release backing store and hide canvas');
assert(glLostCount === lostAtBlur + 1, 'occluding a blurred pane must call WEBGL_lose_context');
assert(gyroCv.width === 0 && gyroCv.height === 0, 'occluding a blurred pane must release gyro buffers');
emitWin('message', { source: fakeParent, data: { type: 'aux-visibility', payload: { visible: true } } });
assert(N.visibility.isPaused() === false && lg.getPerfStats().backingW > 0 && surface.children[0]?.style?.display !== 'none', 'un-occluding must immediately resume and reallocate');
while (rafQueue.length) flushNextRaf();
assert(glDraws > drawsAtBlur + 1 && gyro2dDraws > gyroAtBlur, 'draws must resume after un-occluding from blurred+occluded');

// Blur -> focus directly resumes animation seamlessly without reallocating.
emitWin('blur');
advanceClock(2100);
const drawsBeforeFocus = glDraws;
const gyroBeforeFocus = gyro2dDraws;
emitWin('focus');
assert(N.visibility.isPaused() === false && lg.getPerfStats().backingW > 0, 'focus must immediately resume');
while (rafQueue.length) flushNextRaf();
assert(glDraws > drawsBeforeFocus && gyro2dDraws > gyroBeforeFocus, 'focus must resume animation draws');

// 6) Gyro stops completely when zero canvases are visible (visCount === 0).
N.gyro.registerCanvas(gyroCv, 'pro-next', 24, 1, { inViewport: false });
advanceClock(90);
while (rafQueue.length) flushNextRaf();
const gyroStoppedAt = gyro2dDraws;
advanceClock(200);
assert(gyro2dDraws === gyroStoppedAt, 'gyro must stop drawing when zero canvases are visible');

lg.destroy();
`

	assets := append([]string{"assets/preload.js"}, append(appJSFamilyModules("format"), appJSFamilyModules("graph")...)...)
	runJSHarness(t, "scale_tighten_backdrop_gyro_occlusion_backoff", assets, false, prelude, body)
}
