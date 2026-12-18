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

// Verify usageBySwarm LRU cap <= 16
const sUsage = createStore();
for (let i = 1; i <= 24; i += 1) {
  const sid = 'u-' + String(i).padStart(2, '0');
  sUsage.dispatch(actions.usageLoaded(sid, { total: { input_tokens: i * 10 } }, { at: i }));
}
const uSlice = sUsage.getState().usageBySwarm;
assert(uSlice.order.length === 16, 'usageBySwarm.order capped at 16, got ' + uSlice.order.length);
assert(Object.keys(uSlice.byId).length === 16, 'usageBySwarm.byId capped at 16');
assert(!uSlice.byId['u-01'] && !uSlice.byId['u-08'], 'oldest 8 swarms evicted');
assert(Boolean(uSlice.byId['u-09']) && Boolean(uSlice.byId['u-24']), 'newest 16 retained');

// Touch u-09 (currently oldest), then insert u-25 -> u-10 evicted, u-09 preserved
sUsage.dispatch(actions.usageCacheTouch('u-09'));
sUsage.dispatch(actions.usageLoaded('u-25', { total: { input_tokens: 250 } }));
assert(sUsage.getState().usageBySwarm.order.length === 16, 'usageBySwarm stays capped at 16');
assert(Boolean(sUsage.getState().usageBySwarm.byId['u-09']), 'touched u-09 preserved');
assert(!sUsage.getState().usageBySwarm.byId['u-10'], 'u-10 evicted after u-09 touch');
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
for (let i = 0; i < 24; i += 1) {
  S.swarmUsageCache.set('sw-' + i, { key: 'sw-' + i, watermark: '', data: { total: { input_tokens: i } }, at: i });
}
assert(S.swarmUsageCache.size === 16, 'swarmUsageCache Map enforces 16 cap via store');
assert(S.swarmUsageCache.has('sw-23') && !S.swarmUsageCache.has('sw-0'), 'swarmUsageCache LRU evicted oldest');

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

func TestStore_DeltaColdPruneByteCapsAndRetentionGuards(t *testing.T) {
	body := `
const N = window.__nectere;
const { createStore, actions, selectors, bindLegacyStateFacade } = N;
const s = createStore();
const legacy = bindLegacyStateFacade(s);

// 1. Subscribe never retains/passes prevSubState (4th arg undefined) and clears on unsubscribe.
let got4thArg = 'unset';
const unsub4 = s.subscribe(
  (st) => st.ui.overviewMode,
  (_next, _prev, _curState, prevState) => { got4thArg = prevState; }
);
s.dispatch(actions.uiUpdated({ overviewMode: 'list' }));
assert(got4thArg === undefined, '4th subscriber arg must be undefined (no lastState pinning)');
unsub4();

// 2. Single-dispatch batch clear on StoreBackedMap and StoreBackedSet.
legacy.childSwarmCache.set('c1', { swarm: { swarm_id: 'c1' } });
legacy.childSwarmCache.set('c2', { swarm: { swarm_id: 'c2' } });
legacy.subSwarmExpanded.set('c1', true);
legacy.subSwarmExpanded.set('c2', true);
legacy.lastBranchExpanded.set('c1', true);
legacy.lastBranchExpanded.set('c2', true);
legacy.expandedMembers.add('w1');
legacy.expandedMembers.add('w2');

let dispatches = 0;
const origDispatch = s.dispatch;
s.dispatch = (a) => { dispatches += 1; return origDispatch(a); };
legacy.childSwarmCache.clear();
legacy.childSwarmCache.clear(); // empty no-op
legacy.subSwarmExpanded.clear();
legacy.lastBranchExpanded.clear();
legacy.expandedMembers.clear();
legacy.expandedMembers.clear(); // empty no-op
s.dispatch = origDispatch;
assert(dispatches === 4, '4 batch clears must dispatch exactly 4 times total, got ' + dispatches);
assert(legacy.childSwarmCache.size === 0 && legacy.subSwarmExpanded.size === 0 && legacy.lastBranchExpanded.size === 0 && legacy.expandedMembers.size === 0, 'all cleared');

// 3. SWARM_DELTA_APPLIED merges patch, tasks/members/accords upserts & deletes, stats, readyTasks, blackboard_count.
s.dispatch(actions.swarmsLoaded([{ swarm_id: 'sw-d', title: 'Delta v1', status: 'active', board_seq: 5, member_count: 2, blackboard_count: 1 }]));
s.dispatch(actions.swarmSelected('sw-d'));
s.dispatch(actions.swarmDetailLoaded({
  swarm_id: 'sw-d', title: 'Delta v1', status: 'active', board_seq: 5, updated_at: '2026-12-17T00:00:00Z',
  task_order: ['t1', 't2'],
  tasks: { t1: { name: 't1', status: 'active' }, t2: { name: 't2', status: 'pending' } },
  members: { coordinator: { name: 'coordinator', state: 'working' }, w1: { name: 'w1', state: 'working' } },
  accord_order: ['g1'],
  accords: { g1: { gate_id: 'g1', phase: 'open' } },
}, ['t2']));

// Stale from_seq delta must be ignored.
s.dispatch(actions.swarmDeltaApplied('sw-d', { delta: true, swarm_id: 'sw-d', from_seq: 4, board_seq: 6, patch: { title: 'Stale' } }));
assert(s.getState().active.swarm.title === 'Delta v1' && s.getState().active.swarm.board_seq === 5, 'mismatched from_seq delta ignored');

// Matching delta merges cleanly.
s.dispatch(actions.swarmDeltaApplied('sw-d', {
  delta: true,
  swarm_id: 'sw-d',
  from_seq: 5,
  board_seq: 6,
  updated_at: '2026-12-17T00:00:05Z',
  patch: { title: 'Delta v2' },
  tasks_upsert: { t1: { name: 't1', status: 'accepted' }, t3: { name: 't3', status: 'pending' } },
  tasks_delete: ['t2'],
  members_upsert: { w2: { name: 'w2', state: 'working' } },
  members_delete: ['w1'],
  accords_upsert: { g1: { gate_id: 'g1', phase: 'resolved' }, g2: { gate_id: 'g2', phase: 'open' } },
  accords_delete: [],
  ready_tasks: ['t3'],
  effective_stats: { total_tasks: 2, accepted: 1 },
  orphan_hints: [{ task_name: 't3' }],
  blackboard_count: 9,
}));
const swAfterDelta = s.getState().active.swarm;
assert(swAfterDelta.title === 'Delta v2' && swAfterDelta.board_seq === 6, 'delta updated title & board_seq');
assert(swAfterDelta.tasks.t1.status === 'accepted' && !swAfterDelta.tasks.t2 && swAfterDelta.tasks.t3.status === 'pending', 'delta upserted & deleted tasks');
assert(swAfterDelta.task_order.join(',') === 't1,t3', 'delta maintained task_order: ' + swAfterDelta.task_order.join(','));
assert(Boolean(swAfterDelta.members.w2) && !swAfterDelta.members.w1, 'delta upserted & deleted members');
assert(swAfterDelta.accords.g1.phase === 'resolved' && swAfterDelta.accords.g2.phase === 'open', 'delta updated accords');
assert(s.getState().active.readyTasks.join(',') === 't3', 'delta updated readyTasks');
assert(s.getState().active.effectiveStats?.accepted === 1 && s.getState().active.orphanHints.length === 1, 'delta updated stats & orphan hints');
assert(s.getState().blackboardBySwarm['sw-d'].count === 9 && s.getState().swarms.summaryById['sw-d'].blackboard_count === 9, 'delta updated blackboard count');

// Explicit ready_tasks: null / orphan_hints: null clears prior readyTasks & orphanHints (Go nil slice JSON marshaling).
s.dispatch(actions.swarmDeltaApplied('sw-d', {
  delta: true, swarm_id: 'sw-d', from_seq: 6, board_seq: 7,
  ready_tasks: null, orphan_hints: null,
}));
assert(s.getState().active.readyTasks.length === 0 && s.getState().active.orphanHints.length === 0, 'null ready_tasks/orphan_hints clears prior arrays');

// 4. Board hard cap 1200 (no Infinity), trim to 600 on showAll=false or SWARM_SELECTED, clear expandedMembers on SWARM_SELECTED.
const manyBoard = Array.from({ length: 1500 }, (_, i) => ({ seq: i + 1, kind: 'chat', text: 'm-' + (i + 1) }));
s.dispatch(actions.boardFilterChanged('sw-d', { showAll: true }));
s.dispatch(actions.boardLoaded('sw-d', manyBoard, 1500, { keepOlder: true }));
assert(s.getState().boardBySwarm['sw-d'].entries.length === 1200, 'keepOlder hard-capped at 1200, got ' + s.getState().boardBySwarm['sw-d'].entries.length);
assert(s.getState().boardBySwarm['sw-d'].entries[0].seq === 301, 'kept newest 1200 board entries');
s.dispatch(actions.boardFilterChanged('sw-d', { showAll: false }));
assert(s.getState().boardBySwarm['sw-d'].entries.length === 600, 'showAll=false trimmed board back to 600');
assert(s.getState().boardBySwarm['sw-d'].entries[0].seq === 901, 'trimmed to newest 600');

// Re-fill to 1200 with showAll=true and expand a member, then switch swarm -> resets showAll, trims to 600, clears expandedMembers.
s.dispatch(actions.boardFilterChanged('sw-d', { showAll: true }));
s.dispatch(actions.boardLoaded('sw-d', manyBoard, 1500, { keepOlder: true }));
s.dispatch(actions.memberExpandedSet(['coordinator', 'w2']));
s.dispatch(actions.swarmSelected('sw-other'));
assert(s.getState().ui.expandedMembers.length === 0, 'SWARM_SELECTED clears expandedMembers');
assert(s.getState().boardBySwarm['sw-d'].showAll === false && s.getState().boardBySwarm['sw-d'].entries.length === 600, 'SWARM_SELECTED resets showAll and trims board to 600');

// 5. Blackboard entries capped at 300 newest by seq.
const manyBb = Array.from({ length: 420 }, (_, i) => ({ id: 'bb-' + (i + 1), swarm_id: 'sw-other', seq: i + 1, title: 'T' + i }));
s.dispatch(actions.blackboardLoaded('sw-other', manyBb));
assert(s.getState().blackboardBySwarm['sw-other'].entries.length === 300, 'BLACKBOARD_LOADED capped at 300');
assert(s.getState().blackboardBySwarm['sw-other'].entries[0].seq === 121 && s.getState().blackboardBySwarm['sw-other'].entries[299].seq === 420, 'kept newest 300 by seq');
s.dispatch(actions.blackboardSseEvent({ swarm_id: 'sw-other', entry: { id: 'bb-421', swarm_id: 'sw-other', seq: 421, title: 'T421' } }));
assert(s.getState().blackboardBySwarm['sw-other'].entries.length === 300 && s.getState().blackboardBySwarm['sw-other'].entries[299].seq === 421, 'BLACKBOARD_SSE_EVENT maintains 300 cap');

// 6. COLD_CACHES_PRUNED keeps only selected active swarm and clears all cold caches.
s.dispatch(actions.swarmDetailLoaded({ swarm_id: 'sw-other', title: 'Other', status: 'active', board_seq: 1, members: {}, tasks: {} }, ['to1']));
s.dispatch(actions.childSwarmCached('ch-1', { swarm: { swarm_id: 'ch-1' } }));
s.dispatch(actions.proofsLoaded('sw-other', { all_verified: true, items: [] }));
s.dispatch(actions.treeLoaded('sw-other', { summary: { swarm_id: 'sw-other' }, children: [] }));
s.dispatch(actions.usageLoaded('sw-other', { total: { input_tokens: 5 } }));
s.dispatch(actions.workspaceGraphLoaded('ws-1', { ws_key: 'ws-1', swarms: [] }));
s.dispatch(actions.workspaceEventsLoaded('ws-1', [{ seq: 1, text: 'ev' }], 1));
s.dispatch(actions.coldCachesPruned());
const pruned = s.getState();
assert(Object.keys(pruned.active.byId).join(',') === 'sw-other', 'COLD_CACHES_PRUNED kept only selected active swarm');
assert(Object.keys(pruned.swarms.childById).length === 0, 'childById cleared');
assert(Object.keys(pruned.boardBySwarm).length === 0, 'boardBySwarm cleared');
assert(Object.keys(pruned.blackboardBySwarm).length === 0, 'blackboardBySwarm cleared');
assert(Object.keys(pruned.proofsBySwarm).length === 0, 'proofsBySwarm cleared');
assert(Object.keys(pruned.treeByRoot).length === 0, 'treeByRoot cleared');
assert(Object.keys(pruned.usageBySwarm.byId).length === 0 && pruned.usageBySwarm.order.length === 0, 'usageBySwarm cleared');
assert(pruned.workspace.graph === null && pruned.workspace.events.length === 0, 'workspace graph & events cleared');

// 7. Byte-capped LRU eviction on active.byId (4 MiB cap) using N.setApproxBytes WeakMap cache.
const sBytes = createStore();
for (let i = 0; i < 4; i += 1) {
  const sw = { swarm_id: 'big-' + i, board_seq: 1, tasks: {}, members: {} };
  N.setApproxBytes(sw, 2 * 1024 * 1024); // 2 MiB each -> max 2 fit in 4 MiB
  sBytes.dispatch(actions.swarmDetailLoaded(sw, []));
}
assert(Object.keys(sBytes.getState().active.byId).length === 2, 'active.byId evicted to <=4 MiB (2 x 2MiB), got ' + Object.keys(sBytes.getState().active.byId).length);
assert(!sBytes.getState().active.byId['big-0'] && Boolean(sBytes.getState().active.byId['big-3']), 'oldest evicted by byte cap');

// 8. swarmVersionKey hashes long strings while remaining sensitive to tail edits.
const longA = 'A'.repeat(4000) + '1';
const longB = 'A'.repeat(4000) + '2';
const sHash = createStore();
sHash.dispatch(actions.swarmDetailLoaded({ swarm_id: 'sw-h', board_seq: 1, goal_purpose: longA, constraints: longA }, []));
const kA = selectors.selectSwarmVersionKey(sHash.getState());
assert(kA.length < 400, 'swarmVersionKey must hash long goal_purpose/constraints, got len ' + kA.length);
sHash.dispatch(actions.swarmDetailLoaded({ swarm_id: 'sw-h', board_seq: 1, goal_purpose: longB, constraints: longA }, []));
const kB = selectors.selectSwarmVersionKey(sHash.getState());
assert(kA !== kB, 'swarmVersionKey hash must distinguish 1-char edit at tail of 4KB string');

// 9. selectSubtabCounts clears cached inputs when !sid.
sHash.dispatch(actions.swarmSelected(null));
const zeroC = selectors.selectSubtabCounts(sHash.getState());
assert(zeroC.board === 0 && zeroC.members === 0 && zeroC.proofs === 0 && zeroC.blackboard === 0, 'zero counts when !sid');
`
	runJSHarness(t, "store_delta_cold_prune_byte_caps", appJSFamilyModules("store"), false, "", body)
}

func TestStore_SingleDeltaIncrementalBytesOmittedFieldsSecondaryCapsAndUiPrune(t *testing.T) {
	body := `
const N = window.__nectere;
const { createStore, actions, selectors } = N;

// 1. Single applySwarmDelta (no double clone), incremental approxBytesMap (no 4096-node walk),
//    and preserving omitted/undefined outcome, routing, ready_tasks, effective_stats, orphan_hints (Contract #6).
const s = createStore();
let deepNestedWalks = 0;
const tasks = {};
for (let i = 0; i < 16; i += 1) {
  tasks['t-' + i] = { name: 't-' + i, status: 'active' };
}
Object.defineProperty(tasks['t-1'], 'deepProbe', {
  enumerable: true,
  get() { deepNestedWalks += 1; return { payload: 'x' }; },
});
// Positive control: full _estimateObjectBytes walk hits deepProbe.
N._estimateObjectBytes({ tasks });
assert(deepNestedWalks > 0, 'positive control: full walk visits t-1 deepProbe');
const baseMembers = { coordinator: { name: 'coordinator', state: 'working' }, w1: { name: 'w1', state: 'working' } };
const initialSw = {
  swarm_id: 'sw-inc',
  title: 'Initial',
  status: 'active',
  board_seq: 10,
  outcome: { version: 1, view_token: 'vt-keep' },
  routing: { decisions: [{ id: 'r-keep' }] },
  effective_stats: { total_tasks: 64, accepted: 5 },
  orphan_hints: [{ task_name: 't-orphan' }],
  members: baseMembers,
  task_order: Object.keys(tasks),
  tasks,
  accord_order: [],
  accords: {},
};
N.setApproxBytes(initialSw, 200000);

s.dispatch(actions.swarmsLoaded([{ swarm_id: 'sw-inc', title: 'Initial', status: 'active', board_seq: 10, member_count: 2 }]));
s.dispatch(actions.swarmSelected('sw-inc'));
s.dispatch(actions.swarmDetailLoaded(initialSw, ['t-0'], {
  effectiveStats: initialSw.effective_stats,
  orphanHints: initialSw.orphan_hints,
}));
deepNestedWalks = 0;

// Spy on _estimateObjectBytes by verifying an untouched nested task property is never walked on delta,
// and verifying incremental approxBytes grows/shrinks accurately.
const bigPayload = 'Z'.repeat(2000); // ~4016 bytes UTF-16
s.dispatch(actions.swarmDeltaApplied('sw-inc', {
  delta: true,
  swarm_id: 'sw-inc',
  from_seq: 10,
  board_seq: 11,
  patch: { title: 'Updated' },
  tasks_upsert: { 't-0': { name: 't-0', status: 'accepted', report_summary: bigPayload } },
  members_upsert: { w2: { name: 'w2', state: 'idle' } },
  members_delete: ['w1'],
  // Explicitly omit/undefined all 5 Contract #6 fields:
  outcome: undefined,
  routing: undefined,
  ready_tasks: undefined,
  effective_stats: undefined,
  orphan_hints: undefined,
}));
assert(deepNestedWalks === 0, 'SWARM_DELTA_APPLIED must not walk untouched tasks via estimateObjectBytes, walks=' + deepNestedWalks);
const st1 = s.getState();
const sw1 = st1.active.swarm;
const bytesAfterUp = N.getApproxBytes(sw1);
assert(bytesAfterUp > 203000 && bytesAfterUp < 220000, 'incremental approxBytes reflected delta growth: ' + bytesAfterUp);
assert(sw1.outcome?.view_token === 'vt-keep', 'omitted/undefined outcome preserved');
assert(sw1.routing?.decisions?.[0]?.id === 'r-keep', 'omitted/undefined routing preserved');
assert(st1.active.readyTasks.join(',') === 't-0', 'omitted/undefined ready_tasks preserved');
assert(st1.active.effectiveStats?.accepted === 5 && sw1.effective_stats?.accepted === 5, 'omitted/undefined effective_stats preserved');
assert(st1.active.orphanHints.length === 1 && sw1.orphan_hints?.length === 1, 'omitted/undefined orphan_hints preserved');
assert(st1.swarms.summaryById['sw-inc'].member_count === 2 && st1.swarms.summaryById['sw-inc'].working_members === 1,
  'swarmsReducer computed member summary delta without double applySwarmDelta: ' + JSON.stringify(st1.swarms.summaryById['sw-inc']));

// Board-only delta (board_seq=11 -> 12) must not re-scan members or re-sort tasksMap in selectors.
let memberPropGets = 0;
const spyMembers = { ...sw1.members };
Object.defineProperty(spyMembers, 'w_probe', {
  enumerable: true,
  get() { memberPropGets += 1; return { name: 'w_probe', state: 'working' }; },
});
const tasksRef = sw1.tasks;
const swProbe = { ...sw1, board_seq: 12, members: spyMembers, tasks: tasksRef };
s.dispatch(actions.swarmDetailLoaded(swProbe, ['t-0']));
selectors.selectSwarmMembersSig(s.getState());
selectors.selectSwarmChromeSig(s.getState());
selectors.selectSwarmOverviewSig(s.getState());
selectors.selectSortedMemberNames(s.getState());
memberPropGets = 0;
// Unrelated dispatches + board_seq-only delta must not re-scan unchanged sw.members!
s.dispatch(actions.healthLoaded({ ls_connected: true, model_count: 9 }));
s.dispatch(actions.usageLoaded('sw-inc', { total: { input_tokens: 42 } }));
s.dispatch(actions.uiUpdated({ memberFilterText: 'abc', boardFilterText: 'xyz' }));
s.dispatch(actions.swarmDeltaApplied('sw-inc', { delta: true, swarm_id: 'sw-inc', from_seq: 12, board_seq: 13 }));
assert(s.getState().active.swarm.tasks === tasksRef && s.getState().active.swarm.members === spyMembers,
  'board-only delta kept tasks and members references intact');
selectors.selectSwarmMembersSig(s.getState());
selectors.selectSwarmChromeSig(s.getState());
selectors.selectSwarmOverviewSig(s.getState());
selectors.selectSortedMemberNames(s.getState());
assert(memberPropGets === 0, 'unrelated/board-only dispatches must not re-scan members, gets=' + memberPropGets);

// 2. usageBySwarm (1 MiB) and treeByRoot (1 MiB) byte caps + single oversized secondary entry guard
//    while keeping active selected swarm usable!
const sCaps = createStore();
const u1 = { total: { input_tokens: 1 } };
N.setApproxBytes(u1, 600 * 1024);
sCaps.dispatch(actions.usageLoaded('u1', u1));
const u2 = { total: { input_tokens: 2 } };
N.setApproxBytes(u2, 600 * 1024);
sCaps.dispatch(actions.usageLoaded('u2', u2)); // 1.2 MiB > 1 MiB -> evicts u1
assert(!sCaps.getState().usageBySwarm.byId['u1'] && Boolean(sCaps.getState().usageBySwarm.byId['u2']),
  'usageBySwarm 1 MiB byte cap evicted u1');

const uHuge = { total: { input_tokens: 999 } };
N.setApproxBytes(uHuge, 2 * 1024 * 1024); // > 1 MiB single entry -> rejected!
sCaps.dispatch(actions.usageLoaded('u-huge', uHuge));
assert(!sCaps.getState().usageBySwarm.byId['u-huge'] && Boolean(sCaps.getState().usageBySwarm.byId['u2']),
  'usageBySwarm rejects single >1 MiB oversized entry without evicting u2');

const t1 = { summary: { swarm_id: 'r1' }, children: [] };
N.setApproxBytes(t1, 600 * 1024);
sCaps.dispatch(actions.treeLoaded('r1', t1));
const t2 = { summary: { swarm_id: 'r2' }, children: [] };
N.setApproxBytes(t2, 600 * 1024);
sCaps.dispatch(actions.treeLoaded('r2', t2));
assert(!sCaps.getState().treeByRoot['r1'] && Boolean(sCaps.getState().treeByRoot['r2']),
  'treeByRoot 1 MiB byte cap evicted r1');

const tHuge = { summary: { swarm_id: 'r-huge' }, children: [] };
N.setApproxBytes(tHuge, 2 * 1024 * 1024);
sCaps.dispatch(actions.treeLoaded('r-huge', tHuge));
assert(!sCaps.getState().treeByRoot['r-huge'] && Boolean(sCaps.getState().treeByRoot['r2']),
  'treeByRoot rejects single >1 MiB oversized entry without evicting r2');

// Child secondary cache rejects single >4 MiB entry, while active selected swarm (>4 MiB) stays usable.
const bigChild = { swarm: { swarm_id: 'ch-huge' } };
N.setApproxBytes(bigChild.swarm, 5 * 1024 * 1024);
sCaps.dispatch(actions.childSwarmCached('ch-huge', bigChild));
assert(!sCaps.getState().swarms.childById['ch-huge'], 'childById rejects >4 MiB oversized secondary entry');

const hugeActive = { swarm_id: 'sw-huge-active', status: 'active', board_seq: 1, members: {}, tasks: {} };
N.setApproxBytes(hugeActive, 5 * 1024 * 1024);
sCaps.dispatch(actions.swarmSelected('sw-huge-active'));
sCaps.dispatch(actions.swarmDetailLoaded(hugeActive, []));
assert(sCaps.getState().active.swarm?.swarm_id === 'sw-huge-active' && Boolean(sCaps.getState().active.byId['sw-huge-active']),
  'active selected swarm remains usable even >4 MiB');

// 3. Prune ui.attentionDrafts, ui.collapsedTreeNodes, ui.foldedDoneExpanded on swarm removal and cold prune.
const sUi = createStore();
sUi.dispatch(actions.swarmsLoaded([{ swarm_id: 'sw-keep' }, { swarm_id: 'sw-gone' }]));
sUi.dispatch(actions.swarmSelected('sw-keep'));
sUi.dispatch(actions.attentionDraftSet(JSON.stringify(['sw-keep', 'a1', '1']), { step: 0, answers: [] }));
sUi.dispatch(actions.attentionDraftSet(JSON.stringify(['sw-gone', 'a2', '1']), { step: 0, answers: [] }));
sUi.dispatch(actions.treeNodeCollapsedSet(['sw-keep', 'sw-gone']));
sUi.dispatch(actions.foldedDoneSet(['sw-keep:t1', 'sw-gone:t2', 'topTask']));
// Swarm removal via SWARMS_LOADED removes sw-gone UI state while preserving sw-keep.
sUi.dispatch(actions.swarmsLoaded([{ swarm_id: 'sw-keep' }]));
let uiSt = sUi.getState().ui;
assert(Boolean(uiSt.attentionDrafts[JSON.stringify(['sw-keep', 'a1', '1'])]) && !uiSt.attentionDrafts[JSON.stringify(['sw-gone', 'a2', '1'])],
  'SWARMS_LOADED pruned removed swarm attentionDrafts');
assert(uiSt.collapsedTreeNodes.join(',') === 'sw-keep', 'SWARMS_LOADED pruned removed swarm collapsedTreeNodes');
assert(uiSt.foldedDoneExpanded.join(',') === 'sw-keep:t1,topTask', 'SWARMS_LOADED pruned removed swarm foldedDoneExpanded');

// Add cold swarm sw-other while sw-keep is selected, then coldCachesPruned keeps only sw-keep.
sUi.dispatch(actions.swarmsLoaded([{ swarm_id: 'sw-keep' }, { swarm_id: 'sw-other' }]));
sUi.dispatch(actions.attentionDraftSet(JSON.stringify(['sw-other', 'a3', '1']), { step: 0, answers: [] }));
sUi.dispatch(actions.treeNodeCollapsedSet(['sw-keep', 'sw-other']));
sUi.dispatch(actions.foldedDoneSet(['sw-keep:t1', 'sw-other:t2']));
sUi.dispatch(actions.coldCachesPruned());
uiSt = sUi.getState().ui;
assert(!uiSt.attentionDrafts[JSON.stringify(['sw-other', 'a3', '1'])] && Boolean(uiSt.attentionDrafts[JSON.stringify(['sw-keep', 'a1', '1'])]),
  'COLD_CACHES_PRUNED pruned non-selected attentionDrafts');
assert(uiSt.collapsedTreeNodes.join(',') === 'sw-keep', 'COLD_CACHES_PRUNED pruned non-selected collapsedTreeNodes');
assert(uiSt.foldedDoneExpanded.join(',') === 'sw-keep:t1', 'COLD_CACHES_PRUNED pruned non-selected foldedDoneExpanded');
`
	runJSHarness(t, "store_single_delta_caps_and_ui_prune", appJSFamilyModules("store"), false, "", body)
}
