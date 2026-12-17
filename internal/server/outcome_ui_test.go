package server

import "testing"

func TestOutcomeDashboardDisclosure(t *testing.T) {
	runJSHarness(t, "outcome", []string{"assets/js/05_swarm_outcome.js"}, false, `
 const els = {};
 const qs = id => els[id] ||= {
    showModal(){this.open=true}, close(){this.open=false},
    classList:{toggle(k,b){this[k]=b;}}, dataset:{}, hidden:true,
    setAttribute(k,v){this[k]=v}, getAttribute(k){return this[k]}, contains(){return false}, focus(){},
    querySelector(q){return q==='[data-patch]' ? qs('patch') : null}
 };
 const esc = x => String(x).replaceAll('<','&lt;').replaceAll('>','&gt;');
 const calls = [];
 const document = globalThis.document = {activeElement:null};
 const C = {hasStore:()=>false,S:{},renderSwarmOverview:()=>render()};
 const N = window.__nectere={fmt:{qs,esc},_swarmInternals:C,api:{async fetch(url){
   calls.push(url);
   return {task:"t", generation:2, report_ref:"signed",ref:"p",offset:0,next_offset:null,content:"+ <script>"};
 }}};
 `, `
 const data = {swarm:{swarm_id:'s'}, outcome:{
   version:1,view_token:"rev",summary:'Accepted <locally>',work:'completed',verification:'reported',acceptance:'accepted',
   deliveries:[{target:'package',state:'unknown'}], actions:['inspect_changes'],subject:{task:"t",generation:2,report_ref:"signed"},
   evidence:[{kind:'task_handoff',state:'verified'},{kind:'patch',ref:'p'},{kind:'execution',state:'recorded',scope:'recorded input',exit_code:0}]}};
 N.outcome.attach(data);
 function render(){return N.outcome.render(data.swarm,{},'swarm')}
 runPromise((async()=>{
  render();
  assert(N._outcomeLoaded === true, 'outcome module sets N._outcomeLoaded');
  const dialog = qs('sw-outcome');
  assert(!dialog.open && !qs('sw-workspace-split').classList.hidden, 'graph starts visible');
  const body = qs('sw-outcome-body');
  assert(!body.innerHTML, 'closed dialog skips building #sw-outcome-body');
  assert(calls.length===0,'no implicit data reads');
  const toggle=qs('sw-outcome-toggle');
  toggle.onclick();
  assert(dialog.open && !qs('sw-workspace-split').classList.hidden, 'progress opens over graph');
  const raw = body.innerHTML;
  assert(raw.includes('Accepted &lt;locally&gt;') && raw.includes('unknown') && raw.includes('exit 0'),'scope and escaping');
  const target = {isConnected:true,dataset:{work:'patch'},closest(){return this}};
  await body.onclick({target});
  assert(calls[0].includes('/outcome/patch?') && calls[0].includes('report_ref=signed') && qs('patch').textContent==='+ <script>','trusted patch read as text');
  render();
  assert(dialog.open, 'refresh keeps the open dialog');
  dialog.close();
  data.swarm.outcome={...data.outcome,view_token:'rev2',summary:'Changed',actions:[]};
  render();
  assert(!dialog.open && body.innerHTML === '', 'closed dialog clears #sw-outcome-body');
  toggle.onclick();
  assert(dialog.open && body.innerHTML.includes('Changed') && !body.innerHTML.includes('data-work="patch"'),'fresh evidence required');
  N.outcome.onOutcomeClosed();
  assert(body.innerHTML === '' && qs('sw-outcome-routing').innerHTML === '' && qs('sw-outcome-routing').onclick === null, 'onOutcomeClosed clears body, routing, and onclick');
  dialog.close();
  // Cap deliveries/evidence at 50 + Show more.
  data.swarm.outcome={...data.outcome,view_token:'rev3',
    deliveries:Array.from({length:62},(_,i)=>({target:'pkg-'+i,state:'observed'})),
    evidence:Array.from({length:55},(_,i)=>({kind:'execution',state:'recorded',scope:'step-'+i,exit_code:0}))};
  render();
  toggle.onclick();
  assert(body.innerHTML.includes('pkg-49') && !body.innerHTML.includes('pkg-50') && body.innerHTML.includes('data-work="more-deliveries"'), 'deliveries capped at 50');
  assert(body.innerHTML.includes('step-49') && !body.innerHTML.includes('step-50') && body.innerHTML.includes('data-work="more-evidence"'), 'evidence capped at 50');
  await body.onclick({target:{isConnected:true,dataset:{work:'more-deliveries'},closest(){return this}}});
  assert(body.innerHTML.includes('pkg-61'), 'Show more expands deliveries');
  dialog.close();
  N.outcome.render(data.swarm,{pendingDeepLinkTask:'t'},'swarm');
  assert(toggle.classList.hidden && !dialog.open,'task links retain details');
  N.outcome.render(data.swarm,{},'workspace');
  assert(toggle.classList.hidden,'workspace mode remains available');
  N.outcome.render({swarm_id:'legacy'},{},'swarm');
  assert(toggle.classList.hidden,'legacy view fallback');
 })());
 `)
}

func TestSwarmCoreAndUIRegressions_Gen3(t *testing.T) {
	// 1. 03_ui.js: #swarm-switcher-popover renders AFTER unhiding; evicted toasts clearTimeout.
	uiPrelude := jsDOMShim + `
const __uiEls = {};
const __mkUiEl = (id, cls = '') => {
  if (__uiEls[id]) return __uiEls[id];
  const el = makeEl(id, cls);
  el.children = [];
  el.parentNode = null;
  el.style = { setProperty() {}, removeProperty() {} };
  el.listeners = {};
  el.addEventListener = (ev, fn) => { (el.listeners[ev] = el.listeners[ev] || []).push(fn); };
  el.dispatchClick = () => { for (const fn of (el.listeners.click || [])) fn({ stopPropagation() {}, target: el }); };
  el.appendChild = (c) => { c.parentNode = el; el.children.push(c); return c; };
  el.removeChild = (c) => { const i = el.children.indexOf(c); if (i >= 0) el.children.splice(i, 1); c.parentNode = null; return c; };
  el.getBoundingClientRect = () => ({ left: 0, right: 100, width: 100, top: 0, bottom: 40 });
  Object.defineProperty(el, 'firstElementChild', { get() { return this.children[0] || null; } });
  __uiEls[id] = el;
  return el;
};
__mkUiEl('toast-region', 'toast-region');
__mkUiEl('btn-swarm-switcher', 'btn');
__mkUiEl('swarm-switcher-popover', 'popover hidden');
__mkUiEl('swarm-switcher-list', 'switcher-list');
__mkUiEl('freshness-btn', 'btn');
__mkUiEl('freshness-popover', 'popover hidden');
__mkUiEl('btn-swarm-more', 'btn');
__mkUiEl('swarm-more-menu', 'popover hidden');
__mkUiEl('btn-sw-tokens', 'btn');
__mkUiEl('sw-tokens-popover', 'popover hidden');
let __dynSeq = 0;
globalThis.document = {
  hidden: false,
  documentElement: __mkUiEl('__html', ''),
  getElementById: (id) => __uiEls[id] || null,
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: () => {},
  createElement: (tag) => __mkUiEl('dyn-' + tag + '-' + (++__dynSeq), ''),
};
globalThis.window.location = { search: '', href: 'http://127.0.0.1:46599/', pathname: '/' };
globalThis.window.addEventListener = () => {};
globalThis.requestAnimationFrame = (fn) => { fn(); return 1; };
globalThis.innerWidth = 800;
globalThis.getComputedStyle = () => ({ getPropertyValue: () => '' });
globalThis.matchMedia = () => ({ matches: false, addEventListener() {} });
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
let __tidSeq = 0;
const __createdTimers = [];
const __clearedTimers = [];
globalThis.setTimeout = (fn, ms) => { const id = ++__tidSeq; __createdTimers.push({ id, ms }); return id; };
globalThis.clearTimeout = (id) => { __clearedTimers.push(id); };
`
	uiBody := `
const N = window.__nectere;
const pop = document.getElementById('swarm-switcher-popover');
const list = document.getElementById('swarm-switcher-list');
const renderCalls = [];
N.swarm = {
  renderSwitcherList() {
    const hidden = pop.classList.contains('hidden');
    renderCalls.push(hidden);
    if (hidden) { list.innerHTML = ''; return; }
    list.innerHTML = '<div class="run-picker-item">sw-1</div>';
  },
  clearSwitcherDom() { list.innerHTML = ''; },
};
N.ui.bindPopovers((panelId) => {
  if (panelId === 'swarm-switcher-popover') N.swarm.renderSwitcherList();
});
document.getElementById('btn-swarm-switcher').dispatchClick();
assert(!pop.classList.contains('hidden'), 'switcher popover opened');
assert(renderCalls.length >= 2 && renderCalls[0] === true && renderCalls[renderCalls.length - 1] === false,
  'renderSwitcherList called again after removing .hidden: ' + JSON.stringify(renderCalls));
assert(list.innerHTML.includes('sw-1'), 'switcher list is populated after open (not blank)');
document.getElementById('btn-swarm-switcher').dispatchClick();
assert(pop.classList.contains('hidden') && list.innerHTML === '', 'closing switcher popover clears list DOM');

// Toast eviction clears dismiss timers for evicted oldest toasts.
const region = document.getElementById('toast-region');
for (let i = 0; i < 7; i += 1) N.ui.showToast('msg-' + i, { durationMs: 4000 });
assert(region.children.length === 5, 'toast count capped at 5, got ' + region.children.length);
assert(__clearedTimers.includes(__createdTimers[0].id) && __clearedTimers.includes(__createdTimers[1].id),
  'evicted oldest toast timers cleared: created=' + JSON.stringify(__createdTimers.map((t) => t.id)) + ' cleared=' + JSON.stringify(__clearedTimers));
`
	runJSHarness(t, "t4a_ui_switcher_and_toast", appJSFixtureAssets("format", "api", "ui"), false, uiPrelude, uiBody)

	// 2. 05_swarm.js + 05_swarm_chrome.js + 05_swarm_overview.js + 05_swarm_events.js (lazy /app-core.js subset without panels/peers/outcome).
	corePrelude := jsDOMShim + `
const __els = {};
const __mk = (id, cls = '') => {
  if (__els[id]) return __els[id];
  const el = makeEl(id, cls);
  el.children = [];
  el.parentNode = null;
  el.style = { setProperty() {}, removeProperty() {} };
  el.value = '';
  el.open = false;
  el.listeners = {};
  el.addEventListener = (ev, fn) => { (el.listeners[ev] = el.listeners[ev] || []).push(fn); };
  el.removeEventListener = () => {};
  el.querySelector = () => null;
  el.querySelectorAll = () => [];
  el.appendChild = (c) => { c.parentNode = el; el.children.push(c); return c; };
  el.insertBefore = (c) => { c.parentNode = el; el.children.unshift(c); return c; };
  el.removeChild = (c) => { const i = el.children.indexOf(c); if (i >= 0) el.children.splice(i, 1); c.parentNode = null; return c; };
  el.remove = () => { if (el.parentNode) el.parentNode.removeChild(el); };
  el.focus = () => {};
  el.contains = () => false;
  el.closest = () => null;
  Object.defineProperty(el, 'firstChild', { get() { return this.children[0] || null; } });
  __els[id] = el;
  return el;
};
__mk('tab-swarm', 'active');
__mk('subtab-overview', 'active');
__mk('subtab-board', 'hidden');
__mk('plan-detail', '');
__mk('swarm-switcher-popover', 'popover hidden');
__mk('swarm-switcher-list', '');
__mk('swarm-details-drawer', 'hidden');
__mk('sw-inspector-panel', 'hidden');
__mk('sw-tokens-popover', 'popover hidden');
__mk('btn-sw-tokens', 'hidden');
__mk('swarm-graph-box', '');
__mk('swarm-svg', '');
__mk('swarm-graph-empty', 'hidden');
__mk('workspace-graph-box', 'hidden');
__mk('proofs-list', '');
__mk('proof-json-0', '');
globalThis.document = {
  hidden: false,
  documentElement: __mk('__html', ''),
  getElementById: (id) => __mk(id, ''),
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: () => {},
  createElement: (tag) => __mk('dyn-' + tag + '-' + Math.random(), ''),
};
globalThis.window.location = { search: '', href: 'http://127.0.0.1:46599/', pathname: '/' };
globalThis.window.addEventListener = () => {};
globalThis.requestAnimationFrame = (fn) => { fn(); return 1; };
globalThis.cancelAnimationFrame = () => {};
globalThis.fetch = async () => ({ ok: true, status: 200, headers: { get: () => '' }, json: async () => ({}) });
`
	coreBody := `
runPromise((async () => {
  const N = window.__nectere;
  N.store = N.createStore();
  N.bindLegacyStateFacade(N, N.store);
  N.ui = {
    closeAllPopovers() {}, updateFreshnessUI() {}, showToast() {}, announceMilestone() {},
    setOutage() {}, getProgressStyle: () => 'breakout', getModelIconPack: () => 'elements',
    getGraphOrientation: () => 'TD', getUIScale: () => 'auto',
  };
  N.graph = {
    createGraphController: () => ({
      update() {}, resize() {}, reflow() {}, clearLayers() {}, releaseTransient() {},
      setSelectedKey() {}, focusNode() {}, clearManualOrientation() {},
    }),
    extractTaskDeps: () => [],
  };
  N.api.currentConvId = () => 'conv-1';
  N.api.setTabTitle = () => {};
  N.api.getSwarmTree = async () => ({ tree: null });
  N.api.getSwarmUsage = async () => ({ total: {} });
  N.api.fetchUsageCached = async () => null;
  N.api.getSwarmBlackboard = async () => ({ entries: [] });

  const C = N._swarmInternals;
  assert(typeof C.resolveActiveWorkspaceReport === 'function', 'lazy panel/peer stubs initialized on C');
  assert(typeof N.swarm.onOverlayClosed === 'function', 'N.swarm.onOverlayClosed preserved');

  // Verify onOverlayClosed delegates to C.onOverlayClosed dynamically (post-load /app-panels.js).
  let overlayClosedId = '';
  C.onOverlayClosed = (id) => { overlayClosedId = id; };
  N.swarm.onOverlayClosed('plan-detail');
  assert(overlayClosedId === 'plan-detail', 'N.swarm.onOverlayClosed delegates dynamically to C.onOverlayClosed');

  // Verify [data-proof-toggle] passes { forPreview: true } to ensureProofRawJson.
  const proofCalls = [];
  C.ensureProofRawJson = async (idx, opts) => { proofCalls.push({ idx, opts }); return 'preview-only'; };
  N.swarm.bindEvents();
  const proofsList = document.getElementById('proofs-list');
  const toggleBtn = { dataset: { proofToggle: '0' }, closest: (sel) => (sel === '[data-proof-toggle]' ? toggleBtn : null) };
  for (const fn of (proofsList.listeners.click || [])) await fn({ target: toggleBtn, stopPropagation() {}, preventDefault() {} });
  assert(proofCalls.length === 1 && proofCalls[0].idx === 0 && proofCalls[0].opts?.forPreview === true,
    'proof toggle passes { forPreview: true }: ' + JSON.stringify(proofCalls));

  // Verify refreshSwarmView runs cleanly without /app-panels.js and withholds conv since_seq until chatSwarmId is known.
  const reqs = [];
  const mkSw = (seq, title = 'S') => ({ swarm_id: 'sw-1', title, status: 'active', board_seq: seq, tasks: {}, members: {}, accords: {} });
  N.store.dispatch(N.actions.swarmsLoaded([mkSw(5)]));
  N.store.dispatch(N.actions.swarmSelected('sw-1', { preserveAutoFollow: true }));
  N.store.dispatch(N.actions.swarmDetailLoaded(mkSw(5), [], { blackboardCount: 2, orphanHints: [{ task_name: 'stale' }] }));
  N.store.dispatch(N.actions.workspacesLoaded([{ ws_key: '/repo', version: 1, swarms: [], solos: [], remotes: [] }]));

  let mode = 'initial-conv';
  N.api.fetch = async (url) => {
    reqs.push(url);
    if (url === '/api/swarms') return { swarms: [mkSw(5)] };
    if (url.startsWith('/api/conversations/conv-1/swarm')) {
      if (mode === 'initial-conv') return { swarm: mkSw(5), ready_tasks: ['t1'], blackboard_count: 2 };
      if (mode === 'conv-304') return { _notModified: true, data: { swarm: mkSw(5), ready_tasks: ['t1'], blackboard_count: 2 } };
    }
    if (url.startsWith('/api/swarms/sw-1?view=ui&since_seq=5')) {
      return { delta: true, swarm_id: 'sw-1', from_seq: 3, board_seq: 6, patch: { title: 'BAD' }, orphan_hints: [{ task_name: 'bad-hint' }] };
    }
    if (url === '/api/swarms/sw-1?view=ui') {
      return { swarm: mkSw(6, 'FULL-6'), ready_tasks: ['t1'], blackboard_count: 2, orphan_hints: [{ task_name: 'h6' }] };
    }
    if (url.startsWith('/api/swarms/sw-1?view=ui&since_seq=6')) {
      return { delta: true, swarm_id: 'sw-1', from_seq: 6, board_seq: 7, patch: { title: 'DELTA-7' }, ready_tasks: null, orphan_hints: null };
    }
    return {};
  };

  await N.swarm.refresh({ priority: 'high' });
  const initConvReq = reqs.find((u) => u.startsWith('/api/conversations/conv-1/swarm'));
  assert(initConvReq === '/api/conversations/conv-1/swarm?view=ui', 'conv since_seq withheld when chatSwarmId unknown, got ' + initConvReq);
  assert(N.store.getState().selection.chatSwarmId === 'sw-1', 'chatSwarmId populated');

  // 304 with truthy cached data must short-circuit without dispatching CHAT_SWARM_RESOLVED or fetching /api/swarms/sw-1.
  let convDispatches = 0;
  const origDispatch = N.store.dispatch;
  N.store.dispatch = (act) => {
    if (act?.type === 'CHAT_SWARM_RESOLVED' || act?.type === 'SWARM_DETAIL_LOADED') convDispatches += 1;
    return origDispatch(act);
  };
  reqs.length = 0;
  mode = 'conv-304';
  await N.swarm.refresh({ priority: 'high', fastSwitch: true });
  N.store.dispatch = origDispatch;
  assert(reqs.some((u) => u === '/api/conversations/conv-1/swarm?view=ui&since_seq=5'), 'conv 304 sent since_seq once chatSwarmId matched');
  assert(!reqs.some((u) => u.startsWith('/api/swarms/sw-1')), 'conv 304 did not fall through to /api/swarms/sw-1');
  assert(convDispatches === 0, 'conv 304 with truthy cached data short-circuited without redundant dispatch, got ' + convDispatches);

  // Detached detail delta with mismatched from_seq (3 !== 5) must reject and fall back to full ?view=ui.
  N.api.currentConvId = () => '';
  origDispatch(N.actions.autoFollowConvSet(false));
  reqs.length = 0;
  await N.swarm.refresh({ priority: 'high', fastSwitch: true });
  assert(reqs.includes('/api/swarms/sw-1?view=ui&since_seq=5') && reqs.includes('/api/swarms/sw-1?view=ui'),
    'from_seq mismatch fell back to full ?view=ui: ' + JSON.stringify(reqs));
  assert(N.store.getState().active.swarm.board_seq === 6 && N.store.getState().active.swarm.title === 'FULL-6',
    'full fallback applied rev 6');

  // Matching delta (from_seq=6 -> 7) with explicit null ready_tasks/orphan_hints applies cleanly and clears stale hints.
  reqs.length = 0;
  await N.swarm.refresh({ priority: 'high', fastSwitch: true });
  assert(reqs.includes('/api/swarms/sw-1?view=ui&since_seq=6') && !reqs.includes('/api/swarms/sw-1?view=ui'),
    'matching delta avoided full refetch: ' + JSON.stringify(reqs));
  assert(N.store.getState().active.swarm.board_seq === 7 && N.store.getState().active.swarm.title === 'DELTA-7',
    'matching delta updated swarm to rev 7');
  assert(N.store.getState().active.readyTasks.length === 0 && N.store.getState().active.orphanHints.length === 0,
    'explicit null ready_tasks/orphan_hints cleared stale arrays');

  // Legacy (!hasStore()) applyDelta also rejects mismatched from_seq and falls back to full ?view=ui.
  N.store = null;
  Object.defineProperty(N, 'state', {
    configurable: true,
    writable: true,
    value: {
      swarms: [mkSw(5)], swarmsLoaded: true, selectedSwarmId: 'sw-1', activeSwarm: mkSw(5), activeSwarmReady: ['t1'],
      activeOrphanHints: [{ task_name: 'keep' }], autoFollowConv: false, lastSyncAt: Date.now(),
      expandedMembers: new Set(), expandedProofs: new Set(), expandedBlackboard: new Set(),
      collapsedTreeNodes: new Set(), foldedDoneExpanded: new Set(), subSwarmExpanded: new Map(),
      childSwarmCache: new Map(), swarmUsageCache: new Map(), wsWorkspaces: [], wsEvents: [],
      models: [], workspaceUris: [], attentionDrafts: {}, consecutiveErrors: 0,
    },
  });
  reqs.length = 0;
  await N.swarm.refresh({ priority: 'high', fastSwitch: true });
  assert(reqs.includes('/api/swarms/sw-1?view=ui&since_seq=5') && reqs.includes('/api/swarms/sw-1?view=ui'),
    'legacy !hasStore() from_seq mismatch fell back to full ?view=ui: ' + JSON.stringify(reqs));
  assert(N.state.activeSwarm.board_seq === 6 && N.state.activeSwarm.title === 'FULL-6',
    'legacy !hasStore() applied full fallback');
})());
`
	runJSHarness(t, "t4a_app_core_delta_and_lazy_stubs",
		appJSFixtureAssets("store", "format", "api", "assets/js/05_swarm.js", "assets/js/05_swarm_chrome.js", "assets/js/05_swarm_overview.js", "assets/js/05_swarm_events.js"),
		false, corePrelude, coreBody)
}
