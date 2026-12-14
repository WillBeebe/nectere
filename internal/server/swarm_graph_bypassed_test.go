package server

import (
	"io/fs"
	"regexp"
	"strings"
	"testing"
)

// Regression coverage for the board crash on explicitly bypassed tasks (#378).
//
// computeTaskRecoveryLineage records a status="bypassed" task with
// recoveryTask=null (and supersededTask=null when only a gate, or nothing, is
// named). The graph, list and inspector renderers used to dereference
// byp.recoveryTask.name for any bypassed task, so a single explicit bypass
// threw a TypeError and blanked the whole overview.

// TestSwarmGraphBypassed_LineageNamesAreReadNullSafely pins the invariant the
// fix relies on: 05_swarm.js only reaches into a bypass lineage entry through
// optional chaining, so a null recoveryTask / supersededTask cannot throw.
func TestSwarmGraphBypassed_LineageNamesAreReadNullSafely(t *testing.T) {
	var combined strings.Builder
	for _, mod := range appJSFamilyModules("swarm") {
		raw, err := fs.ReadFile(embeddedAssets, mod)
		if err != nil {
			t.Fatalf("read embedded %s: %v", mod, err)
		}
		combined.Write(raw)
		combined.WriteByte('\n')
	}
	src := combined.String()

	if m := regexp.MustCompile(`\bbyp\.[A-Za-z_$]`).FindAllString(src, -1); len(m) > 0 {
		t.Errorf("swarm JS modules dereference byp without optional chaining %d time(s), e.g. %q", len(m), m[0])
	}
	// Every lineage-field mention in code (comments excluded) must be the
	// guarded byp?.<field>?.name read.
	code := regexp.MustCompile(`(?m)^\s*//.*$`).ReplaceAllString(src, "")
	all := regexp.MustCompile(`\b(?:recoveryTask|supersededTask)\b`).FindAllString(code, -1)
	safe := regexp.MustCompile(`\bbyp\?\.(?:recoveryTask|supersededTask)\?\.name\b`).FindAllString(code, -1)
	if len(all) == 0 {
		t.Fatal("swarm JS modules no longer read recoveryTask/supersededTask; update this regression check")
	}
	if len(all) != len(safe) {
		t.Errorf("swarm JS modules have %d recoveryTask/supersededTask reads but only %d are byp?.<field>?.name", len(all), len(safe))
	}
}

// TestSwarmGraphBypassed_ExplicitBypassRendersWithoutRecovery_JSRuntime drives
// the real lineage computation (04_graph.js) through the graph, list and
// inspector renderers for explicit bypasses with recoveryTask=null, and checks
// that bypasses which do have a recovery lane still render it.
func TestSwarmGraphBypassed_ExplicitBypassRendersWithoutRecovery_JSRuntime(t *testing.T) {
	prelude := jsDOMShim + `
const lsStore = new Map();
globalThis.localStorage = { getItem: (k) => (lsStore.has(k) ? lsStore.get(k) : null), setItem: (k, v) => lsStore.set(k, String(v)), removeItem: (k) => lsStore.delete(k) };
globalThis.location = { search: '', href: 'http://127.0.0.1:46599/', pathname: '/' };
globalThis.addEventListener = () => {};
globalThis.innerWidth = 1100;
const makeBoardEl = (id, cls) => {
  const el = makeEl(id, cls);
  el.children = [];
  el.parentNode = null;
  const sync = () => { el.firstChild = el.firstElementChild = el.children[0] || null; };
  sync();
  el.removeChild = (c) => {
    const i = el.children.indexOf(c);
    if (i >= 0) el.children.splice(i, 1);
    if (c && c.parentNode === el) c.parentNode = null;
    sync();
    return c;
  };
  el.appendChild = (c) => {
    if (c && !el.children.includes(c)) el.children.push(c);
    if (c) c.parentNode = el;
    sync();
    return c;
  };
  el.insertBefore = (c, ref) => {
    const idx = ref ? el.children.indexOf(ref) : -1;
    if (idx >= 0) el.children.splice(idx, 0, c);
    else el.children.push(c);
    if (c) c.parentNode = el;
    sync();
    return c;
  };
  el.querySelector = () => null;
  return el;
};
const domIds = {};
const getOrMake = (id) => (domIds[id] ||= makeBoardEl(id, ''));
for (const [id, cls] of [
  ['tab-swarm', 'tab-panel active'], ['subtab-overview', 'subtab-panel active'],
  ['sw-ov-list-view', 'flat-list hidden'], ['sw-ov-graph-view', 'graph-surface'],
  ['sw-inspector-panel', 'inspector-surface hidden'], ['sw-inspector-head', 'inspector-head'],
  ['sw-detail-title', 'inspector-title'], ['sw-detail-status-pill', 'pill hidden'],
  ['sw-detail-hmetrics', 'h-metrics tnum hidden'], ['sw-detail-body', 'inspector-body'],
]) domIds[id] = makeBoardEl(id, cls);
globalThis.document = {
  hidden: false, hasFocus: () => true, activeElement: null,
  getElementById: (id) => getOrMake(id),
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: () => {},
  createElement: (tag) => makeBoardEl(tag, ''),
};
`
	body := `
const N = window.__nectere;
const noop = () => {};
let lastGraphPayload = null;
N.state = {
  models: [], workspaceUris: [], swarmsLoaded: true, swarms: [], selectedSwarmId: 'swm-byp',
  chatSwarmId: null, autoFollowConv: false, overviewMode: 'graph', selectedSwarmItem: null,
  activeSwarm: null, activeSwarmReady: [], activeEffectiveStats: null, activeOrphanHints: [],
  switcherFilter: 'all', swarmUsage: null, swarmUsageCache: new Map(),
};
N.ui = {
  getProgressStyle: () => 'breakout', getModelIconPack: () => 'elements', getGraphOrientation: () => 'TD',
  setOutage: noop, showToast: noop, syncSheetBodyPadding: noop, closeAllPopovers: noop,
};
// Keep the real computeTaskRecoveryLineage / extractTaskDeps from 04_graph.js: the
// crash only reproduces with the lineage entries it builds. Only the SVG controller is stubbed.
assert(typeof N.graph?.computeTaskRecoveryLineage === 'function', 'real computeTaskRecoveryLineage is loaded');
N.graph.createGraphController = () => ({
  update: (payload) => { lastGraphPayload = payload; },
  resize: noop, focusNode: noop, setSelectedKey: noop, getOrientation: () => 'TD',
});

const sw = {
  swarm_id: 'swm-byp', title: 'Bypass Regression', status: 'active',
  task_order: ['t_old', 't_new', 't_down', 't_skip', 't_byp_task', 't_byp_gate', 't_byp_bare', 't_byp_rec', 't_live'],
  tasks: {
    // t_old is incomplete and recovered by the accepted t_new lane.
    t_old: { name: 't_old', status: 'incomplete', assignee: 'w1', task_id: 'tid-old' },
    t_new: { name: 't_new', status: 'accepted', assignee: 'w2', pending_deps: [{ task_name: 't_old', outcome: 'incomplete' }] },
    // Derived bypass: still waiting on the superseded lane (recoveryTask=t_new, supersededTask=t_old).
    t_down: { name: 't_down', status: 'waiting_deps', pending_deps: [{ task_name: 't_old', outcome: 'accepted' }] },
    t_skip: { name: 't_skip', status: 'skipped', resolution_reason: 'redundant' },
    // Explicit bypasses: recoveryTask=null. Only t_byp_task has a supersededTask.
    t_byp_task: { name: 't_byp_task', status: 'bypassed', bypassed_by_task: 't_skip' },
    t_byp_gate: { name: 't_byp_gate', status: 'bypassed', bypassed_by_gate: 'gate_rel' },
    t_byp_bare: { name: 't_byp_bare', status: 'bypassed' },
    // Explicit bypass naming a task that has a recovery lane: recoveryTask is backfilled to t_new.
    t_byp_rec: { name: 't_byp_rec', status: 'bypassed', bypassed_by_task: 't_old' },
    t_live: { name: 't_live', status: 'active', assignee: 'w2' },
  },
  members: {
    w1: { name: 'w1', role: 'worker', state: 'waiting', conversation_id: 'conv-w1' },
    w2: { name: 'w2', role: 'worker', state: 'working', conversation_id: 'conv-w2' },
  },
  accord_order: ['gate_rel'],
  accords: { gate_rel: { gate_id: 'gate_rel', phase: 'decided', voters: ['v1'], options: [{ id: 'go', title: 'Go' }] } },
  attention: [],
};
N.state.activeSwarm = sw;

// 0. The scenario really produces the lineage shapes that used to crash the renderers.
const lin = N.graph.computeTaskRecoveryLineage(sw);
const NO_RECOVERY = ['t_byp_task', 't_byp_gate', 't_byp_bare'];
const WITH_RECOVERY = ['t_byp_rec', 't_down'];
for (const k of NO_RECOVERY) {
  const info = lin.bypassedBy.get(k);
  assert(info && info.explicit === true && info.recoveryTask === null, k + ' is an explicit bypass with recoveryTask=null');
  assert(N.swarm.effectiveTaskBucket(sw.tasks[k], false, lin) === 'bypassed', k + ' bucket is bypassed');
}
assert(lin.bypassedBy.get('t_byp_task').supersededTask?.name === 't_skip', 't_byp_task supersededTask is t_skip');
assert(lin.bypassedBy.get('t_byp_gate').supersededTask === null, 't_byp_gate has supersededTask=null');
assert(lin.bypassedBy.get('t_byp_bare').supersededTask === null, 't_byp_bare has supersededTask=null');
for (const k of WITH_RECOVERY) {
  const info = lin.bypassedBy.get(k);
  assert(info?.recoveryTask?.name === 't_new' && info?.supersededTask?.name === 't_old', k + ' is bypassed via t_old with recovery t_new');
}

// 1. Graph view: used to throw "byp.recoveryTask is null" and blank the board.
N.swarm.renderSubTab('overview');
assert(lastGraphPayload && Array.isArray(lastGraphPayload.nodes), 'graph view rendered a payload');
const byId = Object.fromEntries(lastGraphPayload.nodes.filter((n) => n.kind === 'task').map((n) => [n.id, n]));
assert(Object.keys(byId).length === sw.task_order.length, 'graph renders every task node, got ' + Object.keys(byId).join(','));
for (const k of NO_RECOVERY) {
  assert(byId[k].bucket === 'bypassed' && byId[k].isGhost === true, k + ' graph node is a bypassed ghost');
  assert(!byId[k].tooltip.includes('Replaced by live recovery lane'), k + ' graph tooltip must not claim a recovery lane: ' + byId[k].tooltip);
}
assert(byId.t_byp_task.subtitle === 'Bypassed · t_skip', 't_byp_task graph subtitle, got: ' + byId.t_byp_task.subtitle);
assert(byId.t_byp_task.tooltip.includes('Bypassed by t_skip; not blocking progress.'), 't_byp_task graph tooltip: ' + byId.t_byp_task.tooltip);
assert(byId.t_byp_gate.subtitle === 'Bypassed · gate_rel', 't_byp_gate graph subtitle, got: ' + byId.t_byp_gate.subtitle);
assert(byId.t_byp_gate.tooltip.includes('Bypassed by Accord gate_rel; not blocking progress.'), 't_byp_gate graph tooltip: ' + byId.t_byp_gate.tooltip);
assert(byId.t_byp_bare.subtitle === 'Bypassed', 't_byp_bare graph subtitle, got: ' + byId.t_byp_bare.subtitle);
assert(!byId.t_byp_bare.tooltip.includes('Bypassed by'), 't_byp_bare graph tooltip names no bypass source: ' + byId.t_byp_bare.tooltip);
for (const k of WITH_RECOVERY) {
  assert(byId[k].bucket === 'bypassed' && byId[k].subtitle === 'Bypassed · t_old', k + ' graph subtitle, got: ' + byId[k].subtitle);
  assert(byId[k].tooltip.includes('Replaced by live recovery lane via t_new (supersedes t_old).'), k + ' graph tooltip keeps the recovery lane: ' + byId[k].tooltip);
}

// 2. List view: used to throw on the row tooltip and subtitle.
N.state.overviewMode = 'list';
N.swarm.renderSubTab('overview');
const listHtml = domIds['sw-ov-list-view'].innerHTML;
for (const k of sw.task_order) assert(listHtml.includes('data-pick-id="' + k + '"'), 'list renders a row for ' + k);
assert(listHtml.includes('Bypassed by t_skip'), 'list row names the bypassing task');
assert(listHtml.includes('Bypassed by Accord gate_rel'), 'list row names the bypassing Accord');
assert(listHtml.split('Replaced via t_new').length - 1 === WITH_RECOVERY.length, 'only bypasses with a recovery lane render "Replaced via t_new"');
assert(listHtml.split('Bypassed — replaced by live recovery lane via t_new').length - 1 === WITH_RECOVERY.length, 'only bypasses with a recovery lane get the recovery pill tooltip');
assert(!listHtml.includes('undefined') && !listHtml.includes('Replaced via <'), 'list renders no empty recovery names');

// 3. Inspector: explicit bypasses fall through to the plain "Bypassed" callout.
const bodyEl = domIds['sw-detail-body'];
const inspect = (id) => {
  bodyEl.innerHTML = '';
  N.state.selectedSwarmItem = { kind: 'task', id };
  N.swarm.renderDetailInspector();
  assert(domIds['sw-detail-status-pill'].textContent === 'Bypassed', id + ' inspector status pill is Bypassed, got: ' + domIds['sw-detail-status-pill'].textContent);
  assert(bodyEl.innerHTML.includes('inspector-callout info-bypassed'), id + ' inspector renders the bypassed callout');
  return bodyEl.innerHTML;
};
for (const k of NO_RECOVERY) {
  const html = inspect(k);
  assert(html.includes('Not blocking progress.'), k + ' inspector callout says not blocking progress');
  assert(!html.includes('replaced by live lane via') && !html.includes('Replaced via'), k + ' inspector must not claim a recovery lane');
  assert(!html.includes('undefined'), k + ' inspector renders no undefined names');
}
const taskHtml = inspect('t_byp_task');
assert(taskHtml.includes('Bypassed by ') && taskHtml.includes('data-jump-task="t_skip"'), 't_byp_task inspector links the bypassing task');
const gateHtml = inspect('t_byp_gate');
assert(gateHtml.includes('data-jump-accord="gate_rel"') && !gateHtml.includes('data-jump-task='), 't_byp_gate inspector links only the bypassing Accord');
const bareHtml = inspect('t_byp_bare');
assert(bareHtml.includes('Bypassed. Not blocking progress.'), 't_byp_bare inspector renders the bare bypassed callout');
assert(!bareHtml.includes('data-jump-task=') && !bareHtml.includes('data-jump-accord='), 't_byp_bare inspector has no jump targets');
for (const k of WITH_RECOVERY) {
  const html = inspect(k);
  assert(html.includes('Bypassed — replaced by live lane via <strong>') && html.includes('</strong> (supersedes t_old).'), k + ' inspector keeps the recovery callout');
  assert(html.includes('data-jump-task="t_new"'), k + ' inspector jumps to the recovery task');
  assert(html.includes('Replaced via') && html.includes('t_new (supersedes t_old)'), k + ' inspector keeps the "Replaced via" row');
}
`
	runJSHarness(t, "swarm_graph_bypassed",
		appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"),
		true, prelude, body)
}
