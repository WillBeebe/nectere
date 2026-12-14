package server

import (
	"io/fs"
	"strings"
	"testing"
)

func TestStore_ExportsZeroDepsAndShallowEqual(t *testing.T) {
	storeMods := appJSFamilyModules("store")
	if len(storeMods) == 0 {
		t.Fatal("store family must not be empty")
	}
	for _, mod := range storeMods {
		raw, err := fs.ReadFile(embeddedAssets, mod)
		if err != nil {
			t.Fatalf("read embedded %s: %v", mod, err)
		}
		src := string(raw)
		if strings.TrimSpace(src) == "" {
			t.Fatalf("%s must not be empty", mod)
		}
		for _, forbidden := range []string{"require(", "module.exports", "import ", "export "} {
			if strings.Contains(src, forbidden) {
				t.Fatalf("%s must have zero external module syntax %q", mod, forbidden)
			}
		}
	}

	body := `
const N = window.__nectere;
assert(N && typeof N === 'object', 'window.__nectere missing');
for (const key of ['store', 'actions', 'selectors', 'createStore', 'shallowEqual', 'bindLegacyStateFacade']) {
  assert(N[key] !== undefined && N[key] !== null, 'missing window.__nectere.' + key);
}
assert(typeof N.store.getState === 'function', 'store.getState missing');
assert(typeof N.store.dispatch === 'function', 'store.dispatch missing');
assert(typeof N.store.subscribe === 'function', 'store.subscribe missing');
assert(typeof N.createStore === 'function', 'createStore must be a function');
assert(typeof N.shallowEqual === 'function', 'shallowEqual must be a function');
assert(typeof N.bindLegacyStateFacade === 'function', 'bindLegacyStateFacade must be a function');

const { shallowEqual } = N;
assert(shallowEqual(1, 1) === true, 'primitive equal');
assert(shallowEqual(NaN, NaN) === true, 'NaN Object.is equal');
assert(shallowEqual(+0, -0) === false, '+0 vs -0 Object.is not equal');
assert(shallowEqual(null, {}) === false, 'null vs object');
assert(shallowEqual([1, 2, 3], [1, 2, 3]) === true, 'equal arrays');
assert(shallowEqual([1, 2], [1, 2, 3]) === false, 'different length arrays');
const nested = { x: 1 };
assert(shallowEqual({ a: 1, b: nested }, { a: 1, b: nested }) === true, 'equal plain objects');
assert(shallowEqual({ a: 1, b: { x: 1 } }, { a: 1, b: { x: 1 } }) === false, 'different nested refs');
assert(shallowEqual({ a: 1 }, { a: 1, b: undefined }) === false, 'different key counts');
assert(shallowEqual(new Set(['a', 'b']), new Set(['b', 'a'])) === true, 'equal Sets');
assert(shallowEqual(new Set(['a']), new Set(['b'])) === false, 'unequal Sets');
assert(shallowEqual(new Map([['k', 1]]), new Map([['k', 1]])) === true, 'equal Maps');
assert(shallowEqual(new Map([['k', 1]]), new Map([['k', 2]])) === false, 'unequal Maps');
`
	runJSHarness(t, "store_exports_and_shallow_equal", appJSFamilyModules("store"), false, "", body)
}

func TestStore_AllSliceReducersImmutableAndUsageBounded(t *testing.T) {
	body := `
const { createStore, actions, selectors } = window.__nectere;
const SLICES = [
  'swarms', 'selection', 'active', 'boardBySwarm', 'blackboardBySwarm',
  'usageBySwarm', 'proofsBySwarm', 'treeByRoot', 'workspace', 'mesh',
  'health', 'prefs', 'ui',
];

function deepFreeze(val) {
  if (!val || typeof val !== 'object' || Object.isFrozen(val)) return val;
  Object.freeze(val);
  for (const k of Object.keys(val)) deepFreeze(val[k]);
  return val;
}

const s = createStore();
const init = s.getState();
for (const k of SLICES) {
  assert(init[k] && typeof init[k] === 'object', 'missing initial slice: ' + k);
}

function step(action, expectedChangedSlices) {
  const prev = deepFreeze(s.getState());
  s.dispatch(action);
  const next = s.getState();
  assert(next !== prev, 'root state reference must change for ' + action.type);
  const expectedSet = new Set(expectedChangedSlices);
  for (const slice of SLICES) {
    if (expectedSet.has(slice)) {
      assert(next[slice] !== prev[slice], action.type + ' must produce new reference for slice ' + slice);
    } else {
      assert(next[slice] === prev[slice], action.type + ' must preserve reference for unaffected slice ' + slice);
    }
  }
  return next;
}

step(actions.swarmsLoaded([{ swarm_id: 'sw-1', title: 'Alpha', status: 'active', member_count: 2, blackboard_count: 3 }]), ['swarms']);
step(actions.swarmSelected('sw-1'), ['selection', 'ui']);
step(actions.swarmDetailLoaded({ swarm_id: 'sw-1', title: 'Alpha', status: 'active', board_seq: 4, members: { coordinator: {}, w1: {} } }, ['t1']), ['swarms', 'active']);
step(actions.boardLoaded('sw-1', [{ seq: 1, kind: 'chat', text: 'hello' }, { seq: 2, kind: 'commitment', text: 'done' }], 2), ['boardBySwarm']);
step(actions.boardDeltaAppended('sw-1', [{ seq: 2, kind: 'commitment', text: 'done' }, { seq: 3, kind: 'chat', text: 'delta' }], 3), ['boardBySwarm']);
assert(s.getState().boardBySwarm['sw-1'].entries.length === 3, 'boardDeltaAppended deduplicates by seq');
assert(s.getState().boardBySwarm['sw-1'].headSeq === 3, 'boardDeltaAppended updates headSeq');

step(actions.blackboardLoaded('sw-1', [{ id: 'bb-1', swarm_id: 'sw-1', seq: 1, kind: 'contract', title: 'API' }]), ['blackboardBySwarm']);
step(actions.blackboardSseEvent({ swarm_id: 'sw-1', blackboard_count: 7 }), ['swarms', 'blackboardBySwarm']);
assert(s.getState().swarms.summaryById['sw-1'].blackboard_count === 7, 'SSE updates summary blackboard_count');

step(actions.usageLoaded('sw-1', { total: { input_tokens: 100 } }), ['usageBySwarm']);
step(actions.proofsLoaded('sw-1', { all_verified: true, total_checked: 1, items: [] }), ['proofsBySwarm']);
step(actions.treeLoaded('sw-1', { summary: { swarm_id: 'sw-1' }, children: [] }, { key: 'k1', fetchedAt: 1000 }), ['treeByRoot']);
step(actions.workspaceUrisSet(['/repo/a']), ['workspace']);
step(actions.meshLoaded({ configured: true, count: 2, eligible_count: 2, peers: [] }, '', 1234), ['mesh']);
step(actions.healthLoaded({ ls_connected: true, model_count: 5 }), ['health']);
step(actions.prefsUpdated({ model_icon_pack: 'physics', mesh_placement_policy: 'prefer_mesh', graph_orientation: 'LR', progress_style: 'pulse', graph_bg_theme: 'neon', plasma_brightness: 165 }), ['prefs']);
assert(s.getState().prefs.modelIconPack === 'physics', 'snake_case model_icon_pack normalized');
assert(s.getState().prefs.meshPlacementPolicy === 'prefer_mesh', 'snake_case mesh_placement_policy normalized');
assert(s.getState().prefs.graphOrientation === 'LR', 'snake_case graph_orientation normalized');
assert(s.getState().prefs.progressStyle === 'pulse', 'snake_case progress_style normalized');
assert(s.getState().prefs.graphBgTheme === 'neon', 'snake_case graph_bg_theme normalized');
assert(s.getState().prefs.plasmaBrightness === 165, 'snake_case plasma_brightness normalized');

step(actions.prefsSseEvent({ mesh_placement_policy: '', plasma_brightness: '45%' }), ['prefs']);
assert(s.getState().prefs.meshPlacementPolicy === '', 'empty mesh_placement_policy allowed');
assert(s.getState().prefs.plasmaBrightness === 45, 'SSE plasma_brightness percentage normalized');
assert(selectors.selectEffectiveMeshPlacementPolicy(s.getState()) === 'auto_resource', 'empty policy falls back to auto_resource');

step(actions.uiUpdated({ overviewMode: 'list' }), ['ui']);

// Unknown / no-op action returns exact same root state reference
const beforeNoop = s.getState();
s.dispatch({ type: 'UNKNOWN_NOOP_ACTION' });
assert(s.getState() === beforeNoop, 'unknown action preserves root state reference');

// Verify usageBySwarm LRU cap <= 64
const sUsage = createStore();
for (let i = 1; i <= 80; i += 1) {
  const sid = 'u-' + String(i).padStart(2, '0');
  sUsage.dispatch(actions.usageLoaded(sid, { total: { input_tokens: i * 10 } }, { at: i }));
}
const uSlice = sUsage.getState().usageBySwarm;
assert(uSlice.order.length === 64, 'usageBySwarm.order capped at 64, got ' + uSlice.order.length);
assert(Object.keys(uSlice.byId).length === 64, 'usageBySwarm.byId capped at 64');
assert(!uSlice.byId['u-01'] && !uSlice.byId['u-16'], 'oldest 16 swarms evicted');
assert(Boolean(uSlice.byId['u-17']) && Boolean(uSlice.byId['u-80']), 'newest 64 retained');

// Touch u-17 (currently oldest), then insert u-81 -> u-18 evicted, u-17 preserved
sUsage.dispatch(actions.usageCacheTouch('u-17'));
sUsage.dispatch(actions.usageLoaded('u-81', { total: { input_tokens: 810 } }));
assert(sUsage.getState().usageBySwarm.order.length === 64, 'usageBySwarm stays capped at 64');
assert(Boolean(sUsage.getState().usageBySwarm.byId['u-17']), 'touched u-17 preserved');
assert(!sUsage.getState().usageBySwarm.byId['u-18'], 'u-18 evicted after u-17 touch');
`
	runJSHarness(t, "store_immutable_reducers_and_usage_bound", appJSFamilyModules("store"), false, "", body)
}

func TestStore_SubscribeShallowEqualReentrantAndUnsubscribe(t *testing.T) {
	body := `
const { createStore, actions, selectors } = window.__nectere;
const s = createStore();

// 1. shallowEqual prevents spurious calls when selector returns equivalent fresh objects
let countCalls = 0;
let lastCounts = null;
const unsubCounts = s.subscribe(
  (st) => {
    const c = selectors.selectSubtabCounts(st);
    return { board: c.board, members: c.members, blackboard: c.blackboard };
  },
  (next, prev) => {
    countCalls += 1;
    lastCounts = { next, prev };
  }
);

s.dispatch(actions.uiUpdated({ overviewMode: 'list' }));
assert(countCalls === 0, 'unrelated ui change must not fire subtab counts listener');

s.dispatch(actions.swarmSelected('sw-re'));
assert(countCalls === 0, 'zero->zero count change must not fire listener');

s.dispatch(actions.swarmsLoaded([{ swarm_id: 'sw-re', member_count: 3, blackboard_count: 2, board_seq: 5 }]));
assert(countCalls === 1, 'summary load fires subtab counts listener once');
assert(lastCounts.next.board === 5 && lastCounts.next.members === 3 && lastCounts.next.blackboard === 2, 'counts payload matches');

// Custom eq override (Object.is always fires on fresh object)
let strictCalls = 0;
const unsubStrict = s.subscribe(
  (st) => ({ mode: st.ui.overviewMode }),
  () => { strictCalls += 1; },
  Object.is
);
s.dispatch(actions.healthLoaded({ ls_connected: true }));
assert(strictCalls === 1, 'custom Object.is comparator fires on fresh wrapper object');
unsubStrict();

// 2. Re-entrant dispatch inside listener: no lost updates & immediate getState() consistency
const logA = [];
const logB = [];
const logC = [];
let unsubSib = null;
let sibCalls = 0;

const unsubA = s.subscribe(
  (st) => st.selection.selectedSwarmId,
  (sid) => {
    logA.push(sid);
    if (sid === 'sw-chain-1') {
      s.dispatch(actions.boardLoaded('sw-chain-1', [{ seq: 1, text: 'from-listener-A' }], 1));
      assert(s.getState().boardBySwarm['sw-chain-1'].headSeq === 1, 'getState reflects re-entrant dispatch immediately');
      if (unsubSib) unsubSib();
    }
  }
);

const unsubB = s.subscribe(
  (st) => st.boardBySwarm['sw-chain-1']?.headSeq || 0,
  (seq) => {
    logB.push(seq);
    if (seq === 1) {
      s.dispatch(actions.blackboardSseEvent({ swarm_id: 'sw-chain-1', count: 9 }));
    }
  }
);

const unsubC = s.subscribe(
  (st) => selectors.selectSubtabCounts(st),
  (c) => { logC.push(c); }
);

unsubSib = s.subscribe(
  (st) => st.selection.selectedSwarmId,
  () => { sibCalls += 1; }
);

s.dispatch(actions.swarmSelected('sw-chain-1'));
assert(logA.length === 1 && logA[0] === 'sw-chain-1', 'listener A saw sw-chain-1');
assert(sibCalls === 0, 'sibling unsubscribed mid-flush was not invoked');
assert(logB.length === 1 && logB[0] === 1, 'listener B saw board headSeq=1 from re-entrant dispatch');
assert(logC.some((c) => c.board === 1 && c.blackboard === 9), 'listener C saw both board=1 and blackboard=9 from 2-hop re-entrant dispatch: ' + JSON.stringify(logC));

// Unsubscribe stops future updates cleanly and is idempotent
unsubCounts();
unsubCounts();
unsubA();
unsubB();
unsubC();
const prevCalls = countCalls;
s.dispatch(actions.swarmSelected('sw-other'));
s.dispatch(actions.boardLoaded('sw-other', [{ seq: 1 }], 10));
assert(countCalls === prevCalls, 'unsubscribed listener received no further notifications');
assert(logA.length === 1 && logB.length === 1, 'unsubscribed re-entrant listeners stopped');

// 3. Guard against dispatching from inside a reducer
const badStore = createStore(undefined, (st, act) => {
  if (act.type === 'BAD') badStore.dispatch({ type: 'INNER' });
  return st;
});
let reducerErr = null;
try {
  badStore.dispatch({ type: 'BAD' });
} catch (err) {
  reducerErr = err;
}
assert(reducerErr && /Reducers may not dispatch/i.test(reducerErr.message), 'dispatch inside reducer rejected');

// 4. Guard against infinite re-entrant loops
const loopStore = createStore();
const unsubLoop = loopStore.subscribe(
  (st) => st.ui.overviewScope,
  (scope) => {
    loopStore.dispatch(actions.uiUpdated({ overviewScope: scope + 'x' }));
  }
);
let loopErr = null;
try {
  loopStore.dispatch(actions.uiUpdated({ overviewScope: 'start' }));
} catch (err) {
  loopErr = err;
}
unsubLoop();
assert(loopErr && /Infinite re-entrant/i.test(loopErr.message), 'infinite re-entrant loop detected');
loopStore.dispatch(actions.uiUpdated({ overviewScope: 'recovered' }));
assert(loopStore.getState().ui.overviewScope === 'recovered', 'store remains healthy after loop guard error');
`
	runJSHarness(t, "store_subscribe_reentrant_unsubscribe", appJSFamilyModules("store"), false, "", body)
}

func TestStore_SelectSubtabCountsPriority(t *testing.T) {
	body := `
const { createStore, actions, selectors } = window.__nectere;
const { selectSubtabCounts } = selectors;
const s = createStore();

// 0. Nothing selected -> { board: 0, members: 0, proofs: 0, blackboard: 0 }
assert(JSON.stringify(selectSubtabCounts(s.getState())) === '{"board":0,"members":0,"proofs":0,"blackboard":0}', 'empty counts');

// 1. Summary fallback: summaryById[sid].blackboard_count
s.dispatch(actions.swarmsLoaded([{
  swarm_id: 'sw-p', status: 'active', board_seq: 7, member_count: 4, blackboard_count: 6,
}]));
s.dispatch(actions.swarmSelected('sw-p'));
let c = selectSubtabCounts(s.getState());
assert(c.board === 7 && c.members === 4 && c.blackboard === 6, 'priority 3: summaryById.blackboard_count');
assert(selectSubtabCounts(s.getState()) === c, 'selectSubtabCounts memoized reference stability');

// 2. Unloaded blackboardBySwarm[sid].count overrides summaryById[sid].blackboard_count
s.dispatch(actions.blackboardSseEvent({ swarm_id: 'sw-p', count: 11 }));
c = selectSubtabCounts(s.getState());
assert(c.blackboard === 11, 'priority 2: blackboardBySwarm.count overrides summaryById.blackboard_count, got ' + c.blackboard);

// 2b. Unloaded SSE event with entry + blackboard_count keeps count=12 without partial entries override
s.dispatch(actions.blackboardSseEvent({ swarm_id: 'sw-p', blackboard_count: 12, entry: { id: 'bb-sse', swarm_id: 'sw-p' } }));
c = selectSubtabCounts(s.getState());
assert(c.blackboard === 12 && s.getState().blackboardBySwarm['sw-p'].entries.length === 0, 'unloaded SSE preserves count=12 over partial entry');

// 3. Loaded blackboardBySwarm[sid].entries.length overrides blackboardBySwarm[sid].count and summaryById
s.dispatch(actions.blackboardLoaded('sw-p', [
  { id: 'bb-1', swarm_id: 'sw-p' },
  { id: 'bb-2', swarm_id: 'sw-p' },
  { id: 'bb-3', swarm_id: 'sw-p' },
], { count: 11 }));
c = selectSubtabCounts(s.getState());
assert(c.blackboard === 3, 'priority 1: loaded entries.length overrides count and summary, got ' + c.blackboard);

// 3b. Loaded SSE event with entry appends to loaded entries and updates count
s.dispatch(actions.blackboardSseEvent({ swarm_id: 'sw-p', blackboard_count: 4, entry: { id: 'bb-4', swarm_id: 'sw-p' } }));
c = selectSubtabCounts(s.getState());
assert(c.blackboard === 4, 'loaded SSE appends entry and updates count to 4, got ' + c.blackboard);

// 4. Loaded empty blackboardBySwarm[sid].entries.length === 0 overrides stale count/summary
s.dispatch(actions.blackboardLoaded('sw-p', []));
// Simulate stale summary + sse count while loaded entries is []
const manual = {
  ...s.getState(),
  swarms: {
    ...s.getState().swarms,
    summaryById: { 'sw-p': { swarm_id: 'sw-p', board_seq: 7, member_count: 4, blackboard_count: 9 } },
  },
  blackboardBySwarm: {
    'sw-p': { ...s.getState().blackboardBySwarm['sw-p'], loaded: true, entries: [], count: 5 },
  },
};
c = selectSubtabCounts(manual);
assert(c.blackboard === 0, 'loaded empty blackboard returns 0 instead of stale count/summary, got ' + c.blackboard);

// 5. Active swarm detail + board delta update board, members, and proofs counts
s.dispatch(actions.swarmDetailLoaded({
  swarm_id: 'sw-p', status: 'active', board_seq: 12,
  nexum_goal_id: 'goal-p', nexum_plan_head: 'head-p',
  members: { coordinator: {}, w1: {}, v1: {} },
  task_order: ['t1', 't2', 't3'],
  tasks: {
    t1: { name: 't1', status: 'accepted', result: { head: 'h1', outcome: 'accepted' } },
    t2: { name: 't2', status: 'skipped', lifecycle_receipt: { task_id: 't2', to_status: 'skipped' } },
    t3: { name: 't3', status: 'in_progress' },
  },
  accord_order: ['g1', 'g2'],
  accords: {
    g1: { gate_id: 'g1', phase: 'resolved' },
    g2: { gate_id: 'g2', phase: 'open' },
  },
}));
s.dispatch(actions.boardDeltaAppended('sw-p', [{ seq: 15, text: 'latest' }], 15));
c = selectSubtabCounts(s.getState());
assert(c.board === 15 && c.members === 3 && c.proofs === 4, 'board, members, and pre-verify proofs (1 result + 1 lifecycle + 1 accord + 1 goal_plan = 4), got ' + JSON.stringify(c));

// 5b. Verified PROOFS_LOADED report overrides snapshot estimate authoritatively
s.dispatch(actions.proofsLoaded('sw-p', { all_verified: true, total_checked: 6, items: [{}, {}, {}, {}, {}, {}] }));
c = selectSubtabCounts(s.getState());
assert(c.proofs === 6, 'PROOFS_LOADED total_checked overrides snapshot proofs count, got ' + c.proofs);

// 6. Terminal swarm detail blackboard_count survives subsequent list poll returning 0
s.dispatch(actions.swarmsLoaded([{
  swarm_id: 'sw-term', status: 'completed', board_seq: 2, member_count: 1, blackboard_count: 0,
}]));
s.dispatch(actions.swarmSelected('sw-term'));
s.dispatch(actions.swarmDetailLoaded({
  swarm_id: 'sw-term', status: 'completed', board_seq: 2, members: { coordinator: {} },
}, [], { blackboard_count: 5 }));
assert(selectSubtabCounts(s.getState()).blackboard === 5, 'detail blackboard_count populates terminal swarm');
s.dispatch(actions.swarmsLoaded([{
  swarm_id: 'sw-term', status: 'completed', board_seq: 2, member_count: 1, blackboard_count: 0,
}]));
assert(selectSubtabCounts(s.getState()).blackboard === 5, 'list poll with 0 preserves terminal swarm blackboard_count');
`
	runJSHarness(t, "store_select_subtab_counts", appJSFamilyModules("store"), false, "", body)
}

func TestStore_SwarmSwitchCachingAndZeroLeakage(t *testing.T) {
	body := `
const { createStore, actions, selectors, bindLegacyStateFacade } = window.__nectere;
const s = createStore();
const legacy = bindLegacyStateFacade(s);

const swarmA = {
  swarm_id: 'swm-A', title: 'Swarm A', status: 'active', board_seq: 2,
  members: { coordinator: {}, wA: {} }, tasks: { tA: { name: 'tA', status: 'active' } },
};
const swarmB = {
  swarm_id: 'swm-B', title: 'Swarm B', status: 'active', board_seq: 1,
  members: { coordinator: {}, wB1: {}, wB2: {} }, tasks: { tB: { name: 'tB', status: 'accepted' } },
};

s.dispatch(actions.swarmsLoaded([
  { swarm_id: 'swm-A', title: 'Swarm A', status: 'active', board_seq: 2, member_count: 2, blackboard_count: 2 },
  { swarm_id: 'swm-B', title: 'Swarm B', status: 'active', board_seq: 1, member_count: 3, blackboard_count: 1 },
]));

// Populate Swarm A completely
s.dispatch(actions.swarmSelected('swm-A'));
s.dispatch(actions.swarmDetailLoaded(swarmA, ['tA']));
s.dispatch(actions.boardLoaded('swm-A', [
  { seq: 1, kind: 'chat', text: 'A-msg-1', channel: 'core' },
  { seq: 2, kind: 'commitment', text: 'A-msg-2' },
], 2));
s.dispatch(actions.boardFilterChanged('swm-A', { channel: 'core' }));
s.dispatch(actions.blackboardLoaded('swm-A', [
  { id: 'bb-A1', swarm_id: 'swm-A', kind: 'contract', title: 'Contract A' },
  { id: 'bb-A2', swarm_id: 'swm-A', kind: 'finding', title: 'Finding A' },
]));
s.dispatch(actions.usageLoaded('swm-A', { total: { input_tokens: 1111 } }, { key: 'swm-A:active:tree' }));
s.dispatch(actions.proofsLoaded('swm-A', { all_verified: true, total_checked: 1, items: [] }));

assert(selectors.selectActiveBoard(s.getState()).entries.length === 2, 'Swarm A board loaded');
assert(selectors.selectActiveBlackboard(s.getState()).entries.length === 2, 'Swarm A blackboard loaded');
assert(selectors.selectActiveUsage(s.getState()).total.input_tokens === 1111, 'Swarm A usage loaded');

// Switch A -> B: zero leakage from Swarm A before B is loaded!
s.dispatch(actions.swarmSelected('swm-B'));
assert(selectors.selectSelectedSwarmId(s.getState()) === 'swm-B', 'selectedSwarmId is swm-B');
assert(selectors.selectActiveSwarm(s.getState()) === null, 'activeSwarm cleared before B loads (no A leak)');
assert(selectors.selectActiveBoard(s.getState()).entries.length === 0, 'boardEntries empty on B');
assert(selectors.selectActiveBoard(s.getState()).channel === '', 'boardChannel empty on B');
assert(selectors.selectActiveBlackboard(s.getState()).entries.length === 0, 'bbEntries empty on B');
assert(selectors.selectActiveBlackboard(s.getState()).loaded === false, 'bb loaded=false on B');
assert(selectors.selectActiveUsage(s.getState()) === null, 'usage null on B before B loads');
assert(selectors.selectActiveProofs(s.getState()).report === null, 'proofReport null on B');
assert(legacy.boardEntries.length === 0 && legacy.bbEntries.length === 0 && legacy.swarmUsage === null, 'legacy facade has zero A leakage');

const countsBInit = selectors.selectSubtabCounts(s.getState());
assert(countsBInit.board === 1 && countsBInit.members === 3 && countsBInit.blackboard === 1, 'B uses B summary counts');

// Load Swarm B's own cached slices
s.dispatch(actions.swarmDetailLoaded(swarmB, []));
s.dispatch(actions.boardLoaded('swm-B', [{ seq: 1, kind: 'chat', text: 'B-only' }], 1));
s.dispatch(actions.blackboardLoaded('swm-B', [{ id: 'bb-B1', swarm_id: 'swm-B', kind: 'hazard', title: 'Hazard B' }]));
s.dispatch(actions.usageLoaded('swm-B', { total: { input_tokens: 2222 } }));

// Switch B -> A: Swarm A's cached board, blackboard, usage, proofs, and activeSwarm restore immediately!
s.dispatch(actions.swarmSelected('swm-A'));
assert(selectors.selectActiveSwarm(s.getState()).swarm_id === 'swm-A', 'Swarm A activeSwarm restored');
const boardA = selectors.selectActiveBoard(s.getState());
assert(boardA.entries.length === 2 && boardA.entries[0].text === 'A-msg-1' && boardA.channel === 'core', 'Swarm A board + channel restored');
const bbA = selectors.selectActiveBlackboard(s.getState());
assert(bbA.entries.length === 2 && bbA.entries[0].id === 'bb-A1', 'Swarm A blackboard restored');
assert(selectors.selectActiveUsage(s.getState()).total.input_tokens === 1111, 'Swarm A usage restored');
assert(selectors.selectActiveProofs(s.getState()).report.all_verified === true, 'Swarm A proofReport restored');
assert(legacy.boardEntries.length === 2 && legacy.bbEntries.length === 2 && legacy.swarmUsage.total.input_tokens === 1111, 'legacy facade restored A');
const countsA = selectors.selectSubtabCounts(s.getState());
assert(countsA.board === 2 && countsA.members === 2 && countsA.blackboard === 2, 'Swarm A counts restored');
`
	runJSHarness(t, "store_swarm_switch_caching", appJSFamilyModules("store"), false, "", body)
}

func TestStore_LegacyStateFacade(t *testing.T) {
	body := `
const N = window.__nectere;
const { createStore, bindLegacyStateFacade, selectors } = N;

// 1. Default window.__nectere.state exists and dispatches into N.store
assert(N.state && typeof N.state === 'object', 'default N.state bound');
let selNotifications = 0;
const unsub = N.store.subscribe((st) => st.selection.selectedSwarmId, () => { selNotifications += 1; });
N.state.selectedSwarmId = 'swm-legacy-1';
assert(N.store.getState().selection.selectedSwarmId === 'swm-legacy-1', 'N.state.selectedSwarmId updates store');
assert(selNotifications === 1, 'setting N.state.selectedSwarmId notifies store subscribers');
unsub();

// 2. Isolated store + facade tests all legacy getters/setters, Sets, Maps, and Proxies
const iso = createStore();
const S = bindLegacyStateFacade(iso);

S.selectedSwarmId = 'sw-f1';
S.activeSwarm = { swarm_id: 'sw-f1', title: 'Facade', status: 'active', board_seq: 3, members: { coordinator: {} } };
assert(iso.getState().active.swarm.swarm_id === 'sw-f1', 'activeSwarm facade setter');

S.boardSwarmId = 'sw-f1';
S.boardEntries = [{ seq: 1, text: 'hello' }];
S.boardHeadSeq = 3;
S.boardChannel = 'design';
S.boardKind = 'commitment';
assert(S.boardEntries.length === 1 && S.boardHeadSeq === 3 && S.boardChannel === 'design' && S.boardKind === 'commitment', 'board facade roundtrip');

S.bbSwarmId = 'sw-f1';
S.bbEntries = [{ id: 'bb-1', swarm_id: 'sw-f1', title: 'Contract' }];
S.bbKind = 'contract';
S.bbIncludeAncestors = true;
assert(S.bbEntries.length === 1 && S.bbKind === 'contract' && S.bbIncludeAncestors === true, 'blackboard facade roundtrip');

// Set facades
assert(S.expandedMembers instanceof Set, 'expandedMembers instanceof Set');
S.expandedMembers.add('w1');
assert(S.expandedMembers.has('w1') && iso.getState().ui.expandedMembers.includes('w1'), 'expandedMembers add');
S.expandedMembers.delete('w1');
assert(!S.expandedMembers.has('w1'), 'expandedMembers delete');

assert(S.expandedProofs instanceof Set, 'expandedProofs instanceof Set');
S.expandedProofs.add(0);
S.expandedProofs.add(2);
assert(Array.from(S.expandedProofs).join(',') === '0,2', 'expandedProofs preserves numeric indices');

assert(S.expandedBlackboard instanceof Set && S.collapsedTreeNodes instanceof Set && S.foldedDoneExpanded instanceof Set, 'all Set facades are instanceof Set');
S.expandedBlackboard.add('sw-f1:bb-1');
assert(iso.getState().blackboardBySwarm['sw-f1'].expandedIds.includes('sw-f1:bb-1'), 'expandedBlackboard syncs with blackboardBySwarm');

// Map facades (including LRU bound via swarmUsageCache)
assert(S.swarmUsageCache instanceof Map, 'swarmUsageCache instanceof Map');
for (let i = 0; i < 70; i += 1) {
  S.swarmUsageCache.set('sw-' + i, { key: 'sw-' + i, watermark: '', data: { total: { input_tokens: i } }, at: i });
}
assert(S.swarmUsageCache.size === 64, 'swarmUsageCache Map enforces 64 cap via store');
assert(S.swarmUsageCache.has('sw-69') && !S.swarmUsageCache.has('sw-0'), 'swarmUsageCache LRU evicted oldest');

assert(S.subSwarmExpanded instanceof Map && S.childSwarmCache instanceof Map && S.lastBranchExpanded instanceof Map, 'all Map facades are instanceof Map');
S.subSwarmExpanded.set('child-1', true);
assert(S.subSwarmExpanded.get('child-1') === true && iso.getState().ui.subSwarmExpanded['child-1'] === true, 'subSwarmExpanded Map syncs');

// Proxies: uiPrefs & attentionDrafts
S.uiPrefs.modelIconPack = 'text';
S.uiPrefs.progressStyle = 'equalizer';
assert(iso.getState().prefs.modelIconPack === 'text' && iso.getState().prefs.progressStyle === 'equalizer', 'uiPrefs proxy syncs prefs');

S.attentionDrafts['ev-1'] = { step: 0, error: '', answers: [] };
assert(Boolean(iso.getState().ui.attentionDrafts['ev-1']), 'attentionDrafts set via proxy');
delete S.attentionDrafts['ev-1'];
assert(!iso.getState().ui.attentionDrafts['ev-1'], 'attentionDrafts delete via proxy');

// Hydrate via N.state = {...} on namespace target
const ns = {};
bindLegacyStateFacade(ns, iso);
ns.state = {
  streamMode: 'sse',
  consecutiveErrors: 2,
  federationMesh: { configured: true, count: 1, eligible_count: 1, peers: [] },
  models: [{ label: 'Gemini Flash Next' }],
  swarmUsage: { total: { input_tokens: 999 } },
};
assert(ns.state.streamMode === 'sse' && iso.getState().health.streamMode === 'sse', 'hydrate streamMode');
assert(ns.state.consecutiveErrors === 2 && iso.getState().health.consecutiveErrors === 2, 'hydrate consecutiveErrors');
assert(ns.state.federationMesh.count === 1 && ns.state.models.length === 1, 'hydrate mesh & models');
assert(ns.state.swarmUsage.total.input_tokens === 999, 'hydrate swarmUsage');
`
	runJSHarness(t, "store_legacy_facade", appJSFamilyModules("store"), false, "", body)
}
