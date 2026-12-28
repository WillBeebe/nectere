package server

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/tasksteps"
)

func TestFariTaskStepsStyles(t *testing.T) {
	runJSHarness(t, t.Name(), []string{"assets/js/03_fari_surface.js", "assets/js/05_task_steps.js"}, false, fariSurfaceDOMHarness+`globalThis.__nectere = {_swarmInternals:{}};`, `const plan = `+tasksteps.PlanJSON()+`;
runPromise((async () => {
  const N = window.__nectere, styles = ['breakout','studio','pulse','equalizer','hatch','charge'];
  let body = JSON.stringify(plan), item = null, style = 'hatch', refreshes = 0;
  Object.defineProperty(globalThis, 'crypto', {configurable:true,value:{subtle:{digest:async () => new Uint8Array(32).fill(0xab).buffer}}});
  globalThis.fetch = async () => ({ok:true,arrayBuffer:async () => new TextEncoder().encode(body).buffer});
  const sw = {swarm_id:'sw1', tasks:{alpha:{name:'alpha',generation:1},beta:{name:'beta',generation:2}}};
  const bar = document.createElement('div'); bar.style.removeProperty = () => {};
  let currentRows = () => [
    {task:sw.tasks.alpha, bucket:'running', label:'Alpha', selected:item?.id==='alpha'},
    {task:sw.tasks.beta, bucket:'pending', label:'Beta', selected:item?.id==='beta'},
    {task:null, bucket:'ok', label:'Passive', selected:false},
  ];
  const C = N._swarmInternals; Object.assign(C, {
    view:() => ({activeSwarm:sw, selectedSwarmItem:item}), isRemoteSwarm:() => false,
    hasStore:() => false, domKeyCache:new WeakMap(), computeEffectiveProgress:() => ({}),
    renderSwarmStepBar:() => {refreshes++; C.fariSteps.render(bar,sw,style,50,currentRows());},
    stepSegClassForBucket:b => ({running:'is-work',pending:'is-wait',ok:'is-ok'})[b],
    applyStepSelection:next => {item=next; C.fariSteps.render(bar,sw,style,50,currentRows());},
  });
  const sha = 'ab'.repeat(32), wait = async predicate => {
    for (let i=0; i<30 && !predicate(); i++) await Promise.resolve();
    assert(predicate(), 'asynchronous plan load');
  };
  C.fariSteps.configure({mode:'steps', steps_sha256:sha});
  await wait(() => C.fariSteps.mounted()); flush();
  const buttons = () => bar.querySelectorAll('button');
  const first = buttons()[0]; first.click(); flush();
  assert(item?.id === 'alpha' && first.getAttribute('aria-pressed') === 'true', 'initial selection');
  for (const next of styles) {
    style = next;
    assert(C.fariSteps.render(bar,sw,style,50,currentRows()), 'surface owns ' + style); flush();
    assert(bar.children[1].getAttribute('class').split(' ').includes('style-' + style), 'correct theme for ' + style);
    assert(buttons()[0] === first && first.getAttribute('aria-pressed') === 'true' && item.id === 'alpha', 'stable selection for ' + style);
  }
  const before = C.fariSteps.status().transitions;
  sw.tasks.alpha.generation = 2;
  first.click();
  assert(C.fariSteps.status().transitions === before && item.id === 'alpha', 'stale generation rejected');
  C.fariSteps.render(bar,sw,style,50,currentRows()); flush();
  first.click(); flush();
  assert(item === null && C.fariSteps.status().transitions === before+1, 'new generation accepted');
  assert(!C.fariSteps.render(bar,sw,'unknown',50,currentRows()) && !C.fariSteps.mounted(), 'unknown style fallback');
  first.click(); assert(item === null, 'detached stale click');
  assert(C.fariSteps.render(bar,sw,'charge',50,currentRows()), 'remount valid style'); flush();
  C.fariSteps.configure(null);
  assert(!C.fariSteps.mounted(), 'configure null detaches');
  C.fariSteps.configure({mode:'compare', steps_sha256:sha});
  await wait(() => C.fariSteps.status().comparisons > 0);
  for (const next of styles) {
    style = next;
    assert(!C.fariSteps.render(bar,sw,style,50,currentRows()), 'comparison leaves fallback owner');
    assert(C.fariSteps.status().mismatches === 0, 'comparison classes, bindings and theme ' + style);
  }
  C.fariSteps.configure(null);
  const altered = clone(plan); altered.tables.theme.Hatch = 'style-studio';
  body = JSON.stringify(altered); style = 'hatch';
  C.fariSteps.configure({mode:'compare',steps_sha256:sha});
  await wait(() => C.fariSteps.status().comparisons > 0);
  assert(C.fariSteps.status().mismatches > 0, 'comparison detects wrong theme');
	C.fariSteps.configure({mode:'steps',steps_sha256:'00'.repeat(32)});
	await wait(() => C.fariSteps.status().failed);
	assert(!C.fariSteps.mounted() && refreshes > 0, 'digest mismatch falls back');
	C.fariSteps.configure(null);
	body = JSON.stringify({...plan,abi:'incompatible'});
	C.fariSteps.configure({mode:'steps',steps_sha256:sha});
	await wait(() => C.fariSteps.status().failed);
	assert(!C.fariSteps.mounted(), 'incompatible ABI falls back');
	C.fariSteps.configure(null);
})());`)
}

func TestFariTaskSteps_DecoratorMutationObserverAndSweep_JSRuntime(t *testing.T) {
	runJSHarness(t, t.Name(), append(appJSFamilyModules("format", "api", "ui", "swarm"), "assets/js/03_fari_surface.js", "assets/js/05_task_steps.js"), true, fariSurfaceDOMHarness+`
const lsStore = new Map();
globalThis.localStorage = { getItem: k => (lsStore.has(k) ? lsStore.get(k) : null), setItem: (k, v) => lsStore.set(k, String(v)), removeItem: k => lsStore.delete(k) };
const __observers = [];
globalThis.MutationObserver = class {
  constructor(cb) { this.cb = cb; this.target = null; this.disconnected = false; __observers.push(this); }
  observe(target) { this.target = target; this.disconnected = false; }
  disconnect() { this.disconnected = true; this.target = null; }
  takeRecords() { return []; }
};
const fireMutations = () => {
  for (const o of __observers) {
    if (!o.disconnected && o.target) o.cb([{ target: o.target }]);
  }
};
const attachDOMMethods = (el) => {
  const props = new Map();
  el.style = {
    setProperty: (k, v) => props.set(k, String(v)),
    getPropertyValue: (k) => props.get(k) || '',
    removeProperty: (k) => props.delete(k),
  };
  const origSetAttr = el.setAttribute;
  el.setAttribute = (k, v) => {
    origSetAttr(k, v);
    if (k === 'class') el.className = String(v ?? '');
  };
  if (!el.childNodes) Object.defineProperty(el, 'childNodes', { configurable: true, get: () => el.children });
  if (!el.removeEventListener) el.removeEventListener = (type, fn) => { el.listeners[type] = (el.listeners[type] || []).filter(f => f !== fn); };
  if (!el.replaceChildren) el.replaceChildren = () => { while (el.firstChild) el.removeChild(el.firstChild); };
  const origInsert = el.insertBefore;
  el.insertBefore = (n, ref) => {
    if (n && n.parentNode) n.parentNode.removeChild(n);
    return origInsert(n, ref);
  };
  return el;
};
const origCreateEl = document.createElement;
document.createElement = (tag) => attachDOMMethods(origCreateEl(tag));
for (const [id, cls] of [
  ['tab-swarm', 'tab-panel active'],
  ['subtab-overview', 'subtab-panel active'],
  ['swarm-hero-header', 'topic-header'],
  ['sw-summary-text', 'summary-text'],
  ['sw-step-bar', 'board-step-bar hidden'],
  ['swarm-switcher-list', 'runs-list'],
]) attachDOMMethods(makeScaleEl('div', id, cls));
`, `
const plan = `+tasksteps.PlanJSON()+`;
runPromise((async () => {
  const N = window.__nectere, C = N._swarmInternals;
  N.graph = {
    createGraphController: () => ({ update: () => {}, resize: () => {}, focusNode: () => {}, setSelectedKey: () => {}, getOrientation: () => 'TD' }),
    computeTaskRecoveryLineage: () => ({ supersededBy: new Map(), bypassedBy: new Map() }),
    extractTaskDeps: () => [],
  };
  Object.defineProperty(globalThis, 'crypto', {configurable:true,value:{subtle:{digest:async () => new Uint8Array(32).fill(0xcd).buffer}}});
  globalThis.fetch = async () => ({ok:true,arrayBuffer:async () => new TextEncoder().encode(JSON.stringify(plan)).buffer});
  const sha = 'cd'.repeat(32);
  const wait = async pred => { for (let i=0; i<30 && !pred(); i++) await Promise.resolve(); assert(pred(), 'async plan load'); };

  const swDone = {
    swarm_id: 'sw-done-init', status: 'completed',
    task_order: ['d1', 'd2'],
    tasks: { d1: { name: 'd1', status: 'accepted' }, d2: { name: 'd2', status: 'accepted' } },
    members: {}, accords: {}, attention: [],
  };
  N.state = { activeSwarm: swDone, swarms: [swDone], selectedSwarmId: swDone.swarm_id, selectedSwarmItem: null };
  C.fariSteps.configure({ mode: 'steps', steps_sha256: sha });
  await wait(() => C.fariSteps.mounted());
  flush(); fireMutations();
  const bar = byIdMap['sw-step-bar'];
  assert(C.fariSteps.mounted(), 'fariSteps mounted');
  assert(!bar.classList.contains('is-sweeping') && !bar.getAttribute('data-swept-swarm'), 'initial completed load never triggers sweep');

  const swRun = {
    swarm_id: 'sw-live-run', status: 'active',
    task_order: ['t1', 't2', 't3'],
    tasks: {
      t1: { name: 't1', status: 'accepted', assignee: 'w1', generation: 1 },
      t2: { name: 't2', status: 'active', assignee: 'w2', generation: 1 },
      t3: { name: 't3', status: 'unclaimed', generation: 1 },
    },
    members: { w1: { name: 'w1', role: 'worker', state: 'waiting' }, w2: { name: 'w2', role: 'worker', state: 'working' } },
    accords: {}, attention: [],
  };
  N.state.activeSwarm = swRun;
  N.state.selectedSwarmId = swRun.swarm_id;
  for (const [skin, wantCls] of [
    ['breakout', '.ps-ball'],
    ['studio', '.ps-wave'],
    ['pulse', '.ps-heartbeat'],
    ['equalizer', '.ps-eq-bar'],
    ['hatch', '.ps-stripes'],
    ['charge', '.ps-cell'],
  ]) {
    N.ui.setProgressStyle(skin, { persist: false });
    N.swarm.renderBoardHeaderBar(swRun);
    flush(); fireMutations();
    const segs = bar.querySelectorAll('.board-step-seg');
    assert(segs.length === 3, 'fari renders 3 segments for ' + skin);
    assert(segs[1].querySelectorAll(wantCls).length > 0, skin + ' decorates running segment via MutationObserver');
    assert(Array.from(segs).every(s => s.querySelectorAll('.board-step-seg').length === 0), skin + ' children never carry .board-step-seg');
    if (skin === 'equalizer') {
      assert(segs[1].querySelectorAll('.ps-eq-bar').length === 23, '3-task equalizer uses 23 columns');
    }
    if (skin === 'charge') {
      assert(segs[1].querySelectorAll('.ps-cell').length === 9, '3-task charge caps at 9 cells');
    }
  }

  // Idempotency: selecting segment does not replace decoration DOM nodes on unchanged style+tone
  N.ui.setProgressStyle('breakout', { persist: false });
  N.swarm.renderBoardHeaderBar(swRun);
  flush(); fireMutations();
  const runningSeg = bar.querySelectorAll('.board-step-seg')[1];
  const origBall = runningSeg.children[0];
  assert(origBall && origBall.classList.contains('ps-ball'), 'breakout ball present');
  runningSeg.click();
  flush(); fireMutations();
  assert(bar.querySelectorAll('.board-step-seg')[1].children[0] === origBall, 'selecting segment keeps same decoration DOM node without restarting animation');

  // Density: >24 adds .crowded and scales down columns/cells; 25 tasks uses cap=5, 49 uses cap=3
  const bigTasks = {}, bigOrder = [];
  for (let i = 1; i <= 25; i += 1) {
    const nm = 'bt_' + i;
    bigOrder.push(nm);
    bigTasks[nm] = { name: nm, status: i === 1 ? 'active' : 'accepted', generation: 1 };
  }
  const swBig = { swarm_id: 'sw-big', status: 'active', task_order: bigOrder, tasks: bigTasks, members: {}, accords: {}, attention: [] };
  N.state.activeSwarm = swBig;
  N.ui.setProgressStyle('equalizer', { persist: false });
  N.swarm.renderBoardHeaderBar(swBig);
  flush(); fireMutations();
  const fariInner = bar.querySelector('.board-step-bar');
  assert(fariInner.classList.contains('crowded'), '>24 tasks adds .crowded on Fari board-step-bar');
  assert(bar.querySelectorAll('.board-step-seg')[0].querySelectorAll('.ps-eq-bar').length === 5, '25-task Fari equalizer uses 5 bars');

  // Live active -> complete transition fires one-shot sweep on Fari header, never replays on redraw/pref change
  N.ui.setProgressStyle('studio', { persist: false });
  N.state.activeSwarm = swRun;
  N.swarm.renderBoardHeaderBar(swRun);
  flush(); fireMutations();
  assert(!bar.classList.contains('is-sweeping'), 'active swarm does not sweep');
  swRun.tasks.t2.status = 'accepted';
  swRun.tasks.t3.status = 'accepted';
  swRun.status = 'completed';
  N.swarm.renderBoardHeaderBar(swRun);
  flush(); fireMutations();
  assert(bar.classList.contains('is-sweeping') && bar.getAttribute('data-swept-swarm') === 'sw-live-run', 'live active->complete sweeps once');
  bar.classList.remove('is-sweeping');
  N.ui.setProgressStyle('hatch', { persist: false });
  N.swarm.renderBoardHeaderBar(swRun);
  flush(); fireMutations();
  assert(!bar.classList.contains('is-sweeping'), 'pref change after sweep never replays');

  // Paused honors no-sweep on active -> complete
  const docEl = { attrs: { 'data-ui-paused': '1' }, getAttribute(k) { return this.attrs[k] || null; } };
  globalThis.document.documentElement = docEl;
  const swPaused = {
    swarm_id: 'sw-paused-fin', status: 'active',
    task_order: ['p1'], tasks: { p1: { name: 'p1', status: 'active', generation: 1 } },
    members: {}, accords: {}, attention: [],
  };
  N.state.activeSwarm = swPaused;
  N.swarm.renderBoardHeaderBar(swPaused);
  flush(); fireMutations();
  swPaused.tasks.p1.status = 'accepted';
  swPaused.status = 'completed';
  N.swarm.renderBoardHeaderBar(swPaused);
  flush(); fireMutations();
  assert(!bar.classList.contains('is-sweeping'), 'paused UI suppresses completion sweep');
  delete docEl.attrs['data-ui-paused'];

  // Reduced motion honors no-sweep on active -> complete
  globalThis.matchMedia = () => ({ matches: true });
  const swRM = {
    swarm_id: 'sw-rm-fin', status: 'active',
    task_order: ['r1'], tasks: { r1: { name: 'r1', status: 'active', generation: 1 } },
    members: {}, accords: {}, attention: [],
  };
  N.state.activeSwarm = swRM;
  N.swarm.renderBoardHeaderBar(swRM);
  flush(); fireMutations();
  swRM.tasks.r1.status = 'accepted';
  swRM.status = 'completed';
  N.swarm.renderBoardHeaderBar(swRM);
  flush(); fireMutations();
  assert(!bar.classList.contains('is-sweeping'), 'prefers-reduced-motion suppresses completion sweep');

  // Stage 5: C.fariSteps.segmentFor(taskName) & taskForSegment(seg) (including grouped >64 tasks and silent misses).
  const gTasks = {}, gOrder = [];
  for (let i = 1; i <= 128; i += 1) {
    const nm = 'gt_' + i;
    gOrder.push(nm);
    gTasks[nm] = { name: nm, status: i === 2 ? 'active' : 'accepted', generation: 1 };
  }
  const swGrouped = { swarm_id: 'sw-grouped', status: 'active', task_order: gOrder, tasks: gTasks, members: {}, accords: {}, attention: [] };
  N.state.activeSwarm = swGrouped;
  N.swarm.renderBoardHeaderBar(swGrouped);
  flush(); fireMutations();
  const segs128 = bar.querySelectorAll('.board-step-seg');
  assert(segs128.length === 64, '128-task Fari step bar groups to 64 segments');
  const firstSeg = C.fariSteps.segmentFor('gt_1');
  const secondSeg = C.fariSteps.segmentFor('gt_2');
  assert(firstSeg === segs128[0] && secondSeg === segs128[0], 'segmentFor resolves grouped tasks to their shared group segment');
  assert(C.fariSteps.taskForSegment(segs128[0]) === 'gt_2', 'taskForSegment resolves grouped segment to its active representative task');
  assert(C.fariSteps.segmentFor('nonexistent_task') === null, 'segmentFor fails silently on missing task');
  assert(C.fariSteps.taskForSegment(null) === '', 'taskForSegment fails silently on null element');

  C.fariSteps.configure(null);
})());`)
}
