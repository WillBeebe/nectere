package server

import "testing"

func TestSwarmSwitcherAndHero_HonestWorkingAndLiveAgentCounts_JSRuntime(t *testing.T) {
	prelude := jsDOMShim + `
const makeBoardEl = (id, cls) => {
  const el = makeEl(id, cls);
  el.children = [];
  el.appendChild = (c) => {
    if (c) c.parentNode = el;
    el.children.push(c);
    el.firstChild = el.firstElementChild = el.children[0] || null;
    return c;
  };
  el.insertBefore = (c, ref) => {
    if (ref !== null && ref !== undefined && ref.parentNode !== el) {
      throw new Error("Failed to execute 'insertBefore' on 'Node': The node before which the new node is to be inserted is not a child of this node.");
    }
    if (c) c.parentNode = el;
    const idx = ref ? el.children.indexOf(ref) : -1;
    if (idx >= 0) el.children.splice(idx, 0, c);
    else el.children.push(c);
    el.firstChild = el.firstElementChild = el.children[0] || null;
    return c;
  };
  return el;
};
const domIds = {};
const getOrMake = (id) => (domIds[id] ||= makeBoardEl(id, ''));
for (const [id, cls] of [
  ['tab-swarm', 'tab-panel active'], ['subtab-overview', 'subtab-panel active'],
  ['swarm-switcher-bar', 'switcher-triage-bar'], ['swarm-switcher-list', 'runs-list'],
  ['sw-summary-text', ''], ['sw-summary-elapsed', ''], ['sw-summary-agents', 'summary-stat hidden'],
  ['sw-summary-peers', 'summary-stat hidden'], ['sw-step-bar', 'board-step-bar'],
]) domIds[id] = makeBoardEl(id, cls);
globalThis.document = {
  hidden: false, hasFocus: () => true, activeElement: null,
  getElementById: (id) => getOrMake(id),
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: () => {},
  createElement: (tag) => makeBoardEl(tag, ''),
};
globalThis.location = { search: '', pathname: '/' };
globalThis.addEventListener = () => {};
`
	body := `
const N = window.__nectere;
const store = N.store;
N.graph = {
  createGraphController: () => ({ update: () => {}, resize: () => {}, focusNode: () => {}, setSelectedKey: () => {}, getOrientation: () => 'TD' }),
  computeTaskRecoveryLineage: () => ({ supersededBy: new Map(), bypassedBy: new Map() }),
  extractTaskDeps: () => [],
};

// 1. Exact reproduction of 4 active swarms with 127 killed ghosts (173 cumulative roster, 46 live, 16 working)
store.dispatch(N.actions.swarmsLoaded([
  { swarm_id: 'swm-mem', title: 'Nexum & Nectere Memory Profiling Plan', status: 'active', task_count: 114, accepted_tasks: 45, active_tasks: 32, member_count: 144, active_members: 21, working_members: 15 },
  { swarm_id: 'swm-optc', title: 'Option C Fluid Scaling', status: 'active', task_count: 4, accepted_tasks: 3, active_tasks: 1, member_count: 6, active_members: 6, working_members: 0 },
  { swarm_id: 'swm-cursor', title: 'Cursor Provider Plan', status: 'active', task_count: 5, accepted_tasks: 4, active_tasks: 0, member_count: 13, active_members: 10, working_members: 0 },
  { swarm_id: 'swm-isv', title: 'Cyber ISV Tracker', status: 'active', task_count: 6, accepted_tasks: 5, active_tasks: 0, member_count: 10, active_members: 9, working_members: 1 },
  { swarm_id: 'swm-done', title: 'Completed Deck', status: 'completed', task_count: 11, accepted_tasks: 11, active_tasks: 0, member_count: 12, active_members: 12, working_members: 0 },
]));
N.swarm.renderSwitcherList();

const bar1 = domIds['swarm-switcher-bar'].innerHTML;
const list1 = domIds['swarm-switcher-list'].innerHTML;
assert(bar1.includes('16 running'), 'top bar shows 16 running instead of 173 active: ' + bar1);
assert(!bar1.includes('173 active'), 'top bar must not show 173 active including killed ghosts: ' + bar1);
assert(bar1.includes('16 running · 30 parked · 127 killed'), 'top bar tooltip breaks down running/parked/killed: ' + bar1);
assert(list1.includes('16/46 running'), 'Active divider shows 16/46 running instead of 173 agents: ' + list1);
assert(!list1.includes('173 agents'), 'Active divider must not sum killed ghosts into 173 agents: ' + list1);
assert(list1.includes('15/21 running'), 'memory profiling card shows 15/21 running: ' + list1);
assert(!list1.includes('144 agents'), 'memory profiling card must not show 144 agents: ' + list1);
assert(list1.includes('0/6 running') && list1.includes('0/10 running') && list1.includes('1/9 running'), 'other active cards show working/live running: ' + list1);
assert(list1.includes('12 agents'), 'completed swarm keeps cumulative 12 agents label: ' + list1);

// 2. Pre-working_members fallback (only active_members + member_count): still excludes all 127 killed ghosts
store.dispatch(N.actions.swarmsLoaded([
  { swarm_id: 'swm-mem', title: 'Memory Profiling', status: 'active', task_count: 114, accepted_tasks: 45, member_count: 144, active_members: 21 },
  { swarm_id: 'swm-optc', title: 'Option C', status: 'active', task_count: 4, accepted_tasks: 3, member_count: 6, active_members: 6 },
]));
N.swarm.renderSwitcherList();
const bar2 = domIds['swarm-switcher-bar'].innerHTML;
const list2 = domIds['swarm-switcher-list'].innerHTML;
assert(bar2.includes('>27 live<') && !bar2.includes('150 active') && bar2.includes('123 killed'), 'fallback uses non-killed active_members (27 live): ' + bar2);
assert(list2.includes('21 live') && !list2.includes('144 agents'), 'fallback card shows 21 live: ' + list2);

// 3. SWARM_DETAIL_LOADED syncs working_members + active_members from sw.members, and hero header shows working/live running
store.dispatch(N.actions.swarmDetailLoaded({
  swarm_id: 'swm-mem', title: 'Memory Profiling', status: 'active', board_seq: 10,
  created_at: '2026-12-12T05:14:00Z',
  tasks: { t1: { name: 't1', status: 'active', assignee: 'w1' } },
  members: {
    coordinator: { name: 'coordinator', role: 'coordinator', state: 'working' },
    w1: { name: 'w1', role: 'worker', state: 'working' },
    v1: { name: 'v1', role: 'verifier', state: 'waiting' },
    k1: { name: 'k1', role: 'worker', state: 'killed' },
    k2: { name: 'k2', role: 'worker', state: 'killed' },
  },
  accords: {}, attention: [],
}, [], { activate: true }));
const syncedSum = store.getState().swarms.summaryById['swm-mem'];
assert(syncedSum.member_count === 5 && syncedSum.active_members === 3 && syncedSum.working_members === 2, 'store synced member_count=5, active_members=3, working_members=2: ' + JSON.stringify(syncedSum));
assert(domIds['sw-summary-agents'].textContent === '2/3 running', 'hero header shows 2/3 running (excluding killed ghosts), got: ' + domIds['sw-summary-agents'].textContent);
assert(domIds['sw-summary-agents'].title.includes('2 running · 1 parked · 2 killed'), 'hero header tooltip includes breakdown: ' + domIds['sw-summary-agents'].title);
`
	runJSHarness(t, "slot_labels_runtime_test",
		[]string{"assets/js/00_store.js", "assets/js/01_format.js", "assets/js/02_api.js", "assets/js/03_ui.js", "assets/js/05_swarm.js"},
		false, prelude, body)
}
