package server

import (
	"testing"
)

const storeScaleTestPrelude = jsDOMShim + `
if (typeof globalThis.AbortController !== 'function') {
  globalThis.AbortController = function AbortController() {
    const listeners = [];
    const signal = {
      aborted: false,
      addEventListener(ev, fn) { if (ev === 'abort' && typeof fn === 'function') listeners.push(fn); },
      removeEventListener(ev, fn) {
        if (ev !== 'abort') return;
        const idx = listeners.indexOf(fn);
        if (idx >= 0) listeners.splice(idx, 1);
      },
    };
    this.signal = signal;
    this.abort = () => {
      if (signal.aborted) return;
      signal.aborted = true;
      for (const fn of listeners.slice()) fn();
    };
  };
}
const __visListeners = [];
const __domEls = {};
const __makeFakeEl = (id) => {
  if (__domEls[id]) return __domEls[id];
  const el = makeEl(id, id === 'tab-swarm' || id === 'subtab-overview' ? 'active' : 'hidden');
  el.children = [];
  el.parentNode = null;
  el.value = '';
  el.disabled = false;
  el.hidden = false;
  el.open = false;
  el.scrollTop = 0;
  el.scrollHeight = 0;
  el.clientHeight = 100;
  el.focus = () => {};
  el.contains = () => false;
  el.querySelector = () => null;
  el.appendChild = (c) => { el.children.push(c); return c; };
  el.removeChild = (c) => c;
  el.insertBefore = (c) => { el.children.push(c); return c; };
  __domEls[id] = el;
  return el;
};
globalThis.document = {
  hidden: false,
  hasFocus: () => true,
  activeElement: null,
  getElementById: (id) => __makeFakeEl(id),
  querySelector: () => null,
  querySelectorAll: () => [],
  addEventListener: (ev, fn) => { if (ev === 'visibilitychange' && typeof fn === 'function') __visListeners.push(fn); },
  createElement: (tag) => __makeFakeEl('dyn-' + tag),
  __emitVisibility(hiddenVal) {
    this.hidden = Boolean(hiddenVal);
    for (const fn of __visListeners.slice()) fn();
  },
};
globalThis.window.location = { search: '', href: 'http://127.0.0.1:46599/', pathname: '/' };
globalThis.window.addEventListener = () => {};
`

func TestStoreScale_ETag304AndLRUEviction(t *testing.T) {
	body := `
runPromise((async () => {
  const N = window.__nectere;
  const reqLog = [];
  let serverEtag = '"v1"';
  let serverSeq = 1;
  let jsonParseCalls = 0;
  const urlEtags = new Map();

  globalThis.fetch = async (url, opts = {}) => {
    const u = String(url);
    const headers = opts.headers || {};
    const inm = headers['If-None-Match'] || headers['if-none-match'] || '';
    reqLog.push({ url: u, inm });

    if (u.startsWith('/api/lru/')) {
      const curTag = urlEtags.get(u) || ('"tag-' + u + '"');
      urlEtags.set(u, curTag);
      if (inm && inm === curTag) {
        return {
          ok: false, status: 304,
          headers: { get: (k) => (k.toLowerCase() === 'etag' ? curTag : '') },
          json: async () => { throw new Error('must not parse JSON on 304'); },
        };
      }
      return {
        ok: true, status: 200,
        headers: { get: (k) => (k.toLowerCase() === 'etag' ? curTag : 'application/json') },
        json: async () => ({ url: u, fresh: true }),
      };
    }

    if (inm && inm === serverEtag) {
      return {
        ok: false, status: 304,
        headers: { get: (k) => (k.toLowerCase() === 'etag' ? serverEtag : '') },
        json: async () => { jsonParseCalls += 1; throw new Error('must not call json() on 304'); },
      };
    }
    return {
      ok: true, status: 200,
      headers: { get: (k) => (k.toLowerCase() === 'etag' ? serverEtag : 'application/json') },
      json: async () => { jsonParseCalls += 1; return { swarm: { swarm_id: 's1', board_seq: serverSeq } }; },
    };
  };

  // 1. First opt-in fetch gets 200 + caches ETag; second gets 304 without throwing or re-parsing.
  const r1 = await N.api.fetch('/api/swarms/s1?view=ui', { etag: true });
  assert(r1.swarm.board_seq === 1 && !r1._notModified, 'initial 200 returns payload');
  assert(reqLog[0].inm === '', 'first call omits If-None-Match');
  assert(jsonParseCalls === 1, 'initial 200 parsed JSON once');

  const r2 = await N.api.fetch('/api/swarms/s1?view=ui', { etag: true });
  assert(reqLog[1].inm === '"v1"', 'second call sends If-None-Match');
  assert(r2._notModified === true && r2.data?.swarm?.board_seq === 1, '304 returns { _notModified: true, data: cached }');
  assert(jsonParseCalls === 1, '304 did not re-parse JSON');

  // 2. Non-etag request does not send If-None-Match even when URL is in cache.
  const rNoEtag = await N.api.fetch('/api/swarms/s1?view=ui');
  assert(reqLog[2].inm === '' && !rNoEtag._notModified, 'non-etag call bypasses If-None-Match');

  // 3. ETag mismatch after server update returns fresh 200 and updates cache.
  serverEtag = '"v2"';
  serverSeq = 2;
  const r3 = await N.api.fetch('/api/swarms/s1?view=ui', { etag: true });
  assert(reqLog[3].inm === '"v1"' && !r3._notModified && r3.swarm.board_seq === 2, 'updated ETag returns 200');
  const r4 = await N.api.fetch('/api/swarms/s1?view=ui', { etag: true });
  assert(reqLog[4].inm === '"v2"' && r4._notModified === true && r4.data.swarm.board_seq === 2, 'new ETag cached for 304');

  // 4. Bounded 64-entry LRU eviction check.
  N.api.clearEtagCache();
  for (let i = 0; i < 64; i += 1) {
    await N.api.fetch('/api/lru/item-' + i, { etag: true });
  }
  // Touch item-0 so item-1 becomes the least-recently-used entry.
  const touch0 = await N.api.fetch('/api/lru/item-0', { etag: true });
  assert(touch0._notModified === true, 'item-0 still cached before 65th insert');
  // Insert 65th unique URL -> evicts item-1.
  await N.api.fetch('/api/lru/item-64', { etag: true });

  reqLog.length = 0;
  const hit0 = await N.api.fetch('/api/lru/item-0', { etag: true });
  assert(hit0._notModified === true && reqLog[0].inm !== '', 'touched item-0 retained in 64-entry LRU');
  const miss1 = await N.api.fetch('/api/lru/item-1', { etag: true });
  assert(!miss1._notModified && reqLog[1].inm === '', 'LRU item-1 evicted after >64 entries');
})());
`
	runJSHarness(t, "store_scale_etag_lru", appJSFixtureAssets("format", "api"), false, storeScaleTestPrelude, body)
}

func TestStoreScale_DetailHelpersCacheInvalidationAndErrors(t *testing.T) {
	body := `
runPromise((async () => {
  const N = window.__nectere;
  let taskFetches = 0;
  let memberFetches = 0;
  const fetchUrls = [];
  let releaseInFlight = null;

  N.store.dispatch(N.actions.swarmSelected('sw-det'));
  N.store.dispatch(N.actions.swarmDetailLoaded({ swarm_id: 'sw-det', status: 'active', board_seq: 1, members: {}, tasks: {} }, []));

  globalThis.fetch = async (url) => {
    const u = String(url);
    fetchUrls.push(u);
    if (u === '/api/swarms/sw-det/tasks/t-missing') {
      return { ok: false, status: 404, headers: { get: () => 'application/json' }, json: async () => ({ error: 'not found' }) };
    }
    if (u === '/api/swarms/sw-det/members/m-boom') {
      throw new Error('network down');
    }
    if (u === '/api/swarms/sw-det/tasks/t-inflight' && !releaseInFlight) {
      taskFetches += 1;
      const capturedSeq = N.store.getState().active.swarm.board_seq;
      return new Promise((resolve) => {
        releaseInFlight = () => resolve({
          ok: true, status: 200,
          headers: { get: () => 'application/json' },
          json: async () => ({ task: { name: 't-inflight', status: 'active', seq: capturedSeq, fetchNum: taskFetches } }),
        });
      });
    }
    if (u.includes('/tasks/')) {
      taskFetches += 1;
      const tName = decodeURIComponent(u.split('/tasks/')[1]);
      return {
        ok: true, status: 200,
        headers: { get: () => 'application/json' },
        json: async () => ({ task: { name: tName, status: 'accepted', seq: N.store.getState().active.swarm.board_seq, fetchNum: taskFetches } }),
      };
    }
    if (u.includes('/members/')) {
      memberFetches += 1;
      const mName = decodeURIComponent(u.split('/members/')[1]);
      return {
        ok: true, status: 200,
        headers: { get: () => 'application/json' },
        json: async () => ({ member: { name: mName, brief: 'full-brief-' + memberFetches } }),
      };
    }
    return { ok: true, status: 200, headers: { get: () => 'application/json' }, json: async () => ({}) };
  };

  // 1. Task & member detail caching at board_seq=1.
  const t1a = await N.api.fetchSwarmTaskDetail('sw-det', 't1');
  const t1b = await N.api.fetchSwarmTaskDetail('sw-det', 't1');
  assert(t1a && t1a.name === 't1' && t1b === t1a && taskFetches === 1, 'task detail cached on repeat read');

  const m1a = await N.api.fetchSwarmMemberDetail('sw-det', 'w1');
  const m1b = await N.api.fetchSwarmMemberDetail('sw-det', 'w1');
  assert(m1a && m1a.brief === 'full-brief-1' && m1b === m1a && memberFetches === 1, 'member detail cached on repeat read');

  // 2. Advancing board_seq invalidates cached task & member detail.
  N.store.dispatch(N.actions.swarmDetailLoaded({ swarm_id: 'sw-det', status: 'active', board_seq: 2, members: {}, tasks: {} }, []));
  const t1c = await N.api.fetchSwarmTaskDetail('sw-det', 't1');
  const m1c = await N.api.fetchSwarmMemberDetail('sw-det', 'w1');
  assert(taskFetches === 2 && t1c.seq === 2, 'task detail invalidated when board_seq advanced');
  assert(memberFetches === 2 && m1c.brief === 'full-brief-2', 'member detail invalidated when board_seq advanced');

  // 2b. Stale in-flight response must NOT poison detailCache when board_seq advances mid-flight.
  const inFlightP = N.api.fetchSwarmTaskDetail('sw-det', 't-inflight');
  for (let i = 0; i < 10 && !releaseInFlight; i += 1) await Promise.resolve();
  assert(Boolean(releaseInFlight), 'in-flight task detail request started at board_seq=2');
  N.store.dispatch(N.actions.swarmDetailLoaded({ swarm_id: 'sw-det', status: 'active', board_seq: 3, members: {}, tasks: {} }, []));
  releaseInFlight();
  const staleRes = await inFlightP;
  assert(staleRes && staleRes.seq === 2, 'in-flight caller still resolves safely');
  const freshAfterAdvance = await N.api.fetchSwarmTaskDetail('sw-det', 't-inflight');
  assert(freshAfterAdvance && freshAfterAdvance.seq === 3 && taskFetches === 4, 'post-advance call re-fetches instead of reading stale in-flight cache (seq=' + freshAfterAdvance?.seq + ', fetches=' + taskFetches + ')');

  // 3. Graceful null on 404, network error, or blank args.
  assert(await N.api.fetchSwarmTaskDetail('sw-det', 't-missing') === null, '404 returns null');
  assert(await N.api.fetchSwarmMemberDetail('sw-det', 'm-boom') === null, 'network error returns null');
  assert(await N.api.fetchSwarmTaskDetail('', 't1') === null, 'empty swarmId returns null');

  // 4. Bounded 32-entry LRU eviction.
  taskFetches = 0;
  for (let i = 0; i < 32; i += 1) {
    await N.api.fetchSwarmTaskDetail('sw-det', 'lru-' + i);
  }
  assert(taskFetches === 32, '32 unique tasks fetched once');
  // Touch lru-0 so lru-1 becomes oldest.
  await N.api.fetchSwarmTaskDetail('sw-det', 'lru-0');
  assert(taskFetches === 32, 'lru-0 hits cache');
  // Fetch 33rd item (lru-32) -> evicts lru-1.
  await N.api.fetchSwarmTaskDetail('sw-det', 'lru-32');
  assert(taskFetches === 33, 'lru-32 fetched');
  await N.api.fetchSwarmTaskDetail('sw-det', 'lru-0');
  assert(taskFetches === 33, 'touched lru-0 still cached');
  await N.api.fetchSwarmTaskDetail('sw-det', 'lru-1');
  assert(taskFetches === 34, 'lru-1 evicted by 32-entry LRU');
})());
`
	runJSHarness(t, "store_scale_detail_helpers", appJSFixtureAssets("store", "format", "api"), false, storeScaleTestPrelude, body)
}

func swarmScaleAssets() []string {
	return appJSFixtureAssets(
		"store", "format", "api", "ui", "graph",
		"assets/js/05_swarm.js",
		"assets/js/05_swarm_chrome.js",
		"assets/js/05_swarm_outcome.js",
		"assets/js/05_example_plan.js",
		"assets/js/05_swarm_overview.js",
		"assets/js/05_swarm_panels.js",
		"assets/js/05_swarm_peers.js",
		"js:window.__testSwarmC = window.__nectere._swarmInternals;",
		"assets/js/05_swarm_events.js",
	)
}

func TestStoreScale_SwarmRefresh304AbortDetailPreserveAndBoardCap(t *testing.T) {
	body := `
runPromise((async () => {
  const N = window.__nectere;
  const C = window.__testSwarmC;
  let renderCount = 0;
  Object.assign(C, {
    bindSwarmStoreSubscriptions: () => {},
    renderSwarm: () => { renderCount += 1; },
    renderSwarmBreadcrumb: () => {},
    renderSwarmHeaderV3Badges: () => {},
    renderSwarmBlackboard: () => {},
    renderSwarmSwitcherList: () => {},
    renderSwarmMembers: () => {},
    refreshWorkspacePeers: () => {},
  });
  N.ui = {
    setOutage: () => {}, updateFreshnessUI: () => {}, announceMilestone: () => {},
    setAuthExpired: () => {}, showToast: () => {}, closeAllPopovers: () => {},
    requestCredentialRefresh: () => {},
  };
  N.outcome = { attach: () => {}, bindStart: () => {} };
  N.graph = {
    createGraphController: () => ({ update: () => {}, resize: () => {}, focusNode: () => {}, setSelectedKey: () => {} }),
    computeTaskRecoveryLineage: () => ({ supersededBy: new Map(), bypassedBy: new Map() }),
    extractTaskDeps: () => [],
  };

  let swEtag = '"etag-a1"';
  let swSeq = 1;
  let swTaskUpd = '2026-12-15T10:00:00Z';
  let swTaskGen = 1;
  let swTaskHold = '';
  let swMemLastActive = '2026-12-15T10:00:00Z';
  let swMemCompleted = 0;
  let swUseCompact = false;
  let boardBatch = Array.from({ length: 200 }, (_, i) => ({ seq: i + 1, kind: 'chat', text: 'msg-' + (i + 1) }));
  const seenUrls = [];
  let slowSwarmAbortSeen = false;
  let slowSwarmFetchStarted = false;
  let holdSlowResolve = null;

  globalThis.fetch = (url, opts = {}) => {
    const u = String(url);
    seenUrls.push(u);
    const headers = opts.headers || {};
    const inm = headers['If-None-Match'] || headers['if-none-match'] || '';

    if (u === '/api/swarms') {
      if (inm && inm === '"list-' + swEtag + '"') {
        return Promise.resolve({
          ok: false, status: 304,
          headers: { get: (k) => (k.toLowerCase() === 'etag' ? '"list-' + swEtag + '"' : '') },
          json: async () => { throw new Error('304 list must not parse JSON'); },
        });
      }
      return Promise.resolve({
        ok: true, status: 200,
        headers: { get: (k) => (k.toLowerCase() === 'etag' ? '"list-' + swEtag + '"' : 'application/json') },
        json: async () => ({ swarms: [
          { swarm_id: 'sw-a', title: 'Swarm A', status: 'active', board_seq: swSeq },
          { swarm_id: 'sw-b', title: 'Swarm B', status: 'active', board_seq: 1 },
        ] }),
      });
    }
    if (u === '/api/swarms/sw-slow?view=ui') {
      slowSwarmFetchStarted = true;
      return new Promise((resolve, reject) => {
        holdSlowResolve = resolve;
        opts.signal?.addEventListener('abort', () => {
          slowSwarmAbortSeen = true;
          reject(Object.assign(new Error('Aborted'), { name: 'AbortError' }));
        });
      });
    }
    if (u === '/api/swarms/sw-b?view=ui') {
      return Promise.resolve({
        ok: true, status: 200,
        headers: { get: (k) => (k.toLowerCase() === 'etag' ? '"etag-b1"' : 'application/json') },
        json: async () => ({
          swarm: {
            swarm_id: 'sw-b', title: 'Swarm B', status: 'active', board_seq: 1,
            task_order: ['tb1'], tasks: { tb1: { name: 'tb1', status: 'active', updated_at: '2026-12-15T10:00:00Z', generation: 1 } },
            members: { w1: { name: 'w1', state: 'working' } }, accords: {}, attention: [],
          },
          ready_tasks: ['tb1'], blackboard_count: 0,
        }),
      });
    }
    if (u === '/api/swarms/sw-a?view=ui') {
      if (inm && inm === swEtag) {
        return Promise.resolve({
          ok: false, status: 304,
          headers: { get: (k) => (k.toLowerCase() === 'etag' ? swEtag : '') },
          json: async () => { throw new Error('304 must not parse JSON'); },
        });
      }
      const taskObj = swUseCompact
        ? {
          name: 't1', status: 'active', updated_at: swTaskUpd, generation: swTaskGen,
          ...(swTaskHold ? { hold_reason: swTaskHold } : {}),
          detail_omitted: true, report_summary: 'short...',
          reviews: [{ witness: 'v1', dissent: false, assessment_omitted: true }],
        }
        : {
          name: 't1', status: 'active', updated_at: swTaskUpd, generation: swTaskGen,
          detail_omitted: false, report_summary: 'FULL_REPORT_BODY',
          artifacts: { output: { digest: 'sha256:abc' } },
          reviews: [{ witness: 'v1', dissent: false, assessment: 'FULL_ASSESSMENT' }],
        };
      const memObj = swUseCompact
        ? { name: 'w1', state: 'working', last_active_at: swMemLastActive, tasks_completed: swMemCompleted,
            brief_omitted: true, subscriptions_omitted: true, pin_decision_omitted: true }
        : { name: 'w1', state: 'working', last_active_at: swMemLastActive, tasks_completed: swMemCompleted,
            brief: 'FULL_BRIEF', subscriptions: ['contracts'], pin_decision: { rule: 'classify.automatic' } };
      return Promise.resolve({
        ok: true, status: 200,
        headers: { get: (k) => (k.toLowerCase() === 'etag' ? swEtag : 'application/json') },
        json: async () => ({
          swarm: {
            swarm_id: 'sw-a', title: 'Swarm A', status: 'active', board_seq: swSeq,
            task_order: ['t1'], tasks: { t1: taskObj },
            members: { w1: memObj }, accords: {}, attention: [],
          },
          ready_tasks: ['t1'], blackboard_count: 0,
        }),
      });
    }
    if (u.includes('/board')) {
      return Promise.resolve({
        ok: true, status: 200,
        headers: { get: () => 'application/json' },
        json: async () => ({ entries: boardBatch, head_seq: boardBatch[boardBatch.length - 1]?.seq || swSeq }),
      });
    }
    return Promise.resolve({ ok: true, status: 200, headers: { get: () => 'application/json' }, json: async () => ({ entries: [] }) });
  };

  // 1. Initial load uses ?view=ui and board tail=true&limit=200.
  N.store.dispatch(N.actions.swarmSelected('sw-a'));
  await N.swarm.refresh({ priority: 'high' });
  await new Promise((r) => setTimeout(r, 10));
  assert(seenUrls.includes('/api/swarms/sw-a?view=ui'), 'refresh fetches ?view=ui');
  assert(seenUrls.some((u) => u.includes('/api/swarms/sw-a/board?tail=true&limit=200')), 'initial board fetch uses tail=true&limit=200');
  assert(N.store.getState().active.swarm.tasks.t1.report_summary === 'FULL_REPORT_BODY', 'initial full detail loaded');

  // 2. 304 Not Modified skips store dispatch and renderSwarm.
  let dispatchesOn304 = 0;
  const origDispatch = N.store.dispatch;
  N.store.dispatch = (act) => { dispatchesOn304 += 1; return origDispatch(act); };
  renderCount = 0;
  await N.swarm.refresh({ priority: 'high' });
  N.store.dispatch = origDispatch;
  assert(dispatchesOn304 === 0, '304 Not Modified skips store dispatch, got ' + dispatchesOn304);
  assert(renderCount === 0, '304 Not Modified skips re-render, got ' + renderCount);

  // 3. Preserve inspected task & expanded member detail across ?view=ui refresh when versions match,
  //    keeping fresh non-omitted fields from compactTask/compactMem (not reverse-overwriting).
  N.store.dispatch(N.actions.itemSelected({ kind: 'task', id: 't1' }));
  N.store.dispatch(N.actions.memberExpandedSet(['w1']));
  swEtag = '"etag-a2"';
  swSeq = 2;
  swTaskHold = 'waiting_review';
  swUseCompact = true;
  await N.swarm.refresh({ priority: 'high' });
  let activeSw = N.store.getState().active.swarm;
  assert(activeSw.tasks.t1.report_summary === 'FULL_REPORT_BODY' && !activeSw.tasks.t1.detail_omitted, 'preserved inspected task full detail when updated_at/generation matched');
  assert(activeSw.tasks.t1.hold_reason === 'waiting_review', 'compactTask fresh fields win over older cached fields');
  assert(activeSw.tasks.t1.reviews?.[0]?.assessment === 'FULL_ASSESSMENT' && !activeSw.tasks.t1.reviews?.[0]?.assessment_omitted, 'preserved full review assessment');
  assert(activeSw.members.w1.brief === 'FULL_BRIEF' && !activeSw.members.w1.brief_omitted, 'preserved expanded member full detail via real MemberRecord fields');
  assert(activeSw.members.w1.pin_decision?.rule === 'classify.automatic' && !activeSw.members.w1.pin_decision_omitted,
    'preserved expanded member pin decision across compact refresh');

  // 4. Drop stale inspected cache when task generation or member last_active_at/tasks_completed changes.
  swEtag = '"etag-a3"';
  swSeq = 3;
  swTaskGen = 2;
  swMemLastActive = '2026-12-15T10:05:00Z';
  swMemCompleted = 1;
  await N.swarm.refresh({ priority: 'high' });
  activeSw = N.store.getState().active.swarm;
  assert(activeSw.tasks.t1.detail_omitted === true && activeSw.tasks.t1.report_summary === 'short...', 'dropped stale task cache when generation changed');
  assert(activeSw.members.w1.brief_omitted === true && activeSw.members.w1.brief === undefined, 'dropped stale member cache when last_active_at/tasks_completed changed');
  assert(activeSw.members.w1.pin_decision_omitted && !activeSw.members.w1.pin_decision, 'dropped stale pin decision');

  // 5. Board entries retained cap <= 600.
  swEtag = '"etag-a4"';
  swSeq = 800;
  boardBatch = Array.from({ length: 550 }, (_, i) => ({ seq: 201 + i, kind: 'chat', text: 'delta-' + (201 + i) }));
  await N.swarm.refresh({ priority: 'high' });
  const retained = C.view().boardEntries;
  assert(retained.length === 600, 'boardEntries capped at 600 latest entries, got ' + retained.length);
  assert(retained[0].seq === 151 && retained[599].seq === 750, 'kept latest 600 board entries (151..750)');

  // 6. AbortController cancels in-flight request on superseded swarm switch.
  N.store.dispatch(N.actions.swarmSelected('sw-slow'));
  const slowPromise = N.swarm.refresh({ priority: 'high' });
  for (let i = 0; i < 20 && !slowSwarmFetchStarted; i += 1) await Promise.resolve();
  assert(slowSwarmFetchStarted === true, 'slow swarm fetch started before supersede');
  C.selectSwarm('sw-b');
  await slowPromise;
  await new Promise((r) => setTimeout(r, 15));
  assert(slowSwarmAbortSeen === true, 'superseded swarm switch aborted in-flight fetch');
  assert(N.store.getState().active.swarm?.swarm_id === 'sw-b', 'new swarm sw-b active after supersede');
})());
`
	runJSHarness(t, "store_scale_swarm_refresh_304_abort_cap",
		swarmScaleAssets(),
		false, storeScaleTestPrelude, body)
}

func TestStoreScale_AdaptiveSseCoalescingAndHiddenDeferral(t *testing.T) {
	body := `
runPromise((async () => {
  const N = window.__nectere;
  const C = window.__testSwarmC;
  Object.assign(C, {
    bindSwarmStoreSubscriptions: () => {},
    renderSwarm: () => {},
    renderSwarmBreadcrumb: () => {},
    renderSwarmHeaderV3Badges: () => {},
    renderSwarmBlackboard: () => {},
    renderSwarmSwitcherList: () => {},
    renderSwarmMembers: () => {},
    refreshWorkspacePeers: () => {},
  });
  N.ui = {
    setOutage: () => {}, updateFreshnessUI: () => {}, announceMilestone: () => {},
    setAuthExpired: () => {}, showToast: () => {}, closeAllPopovers: () => {},
    requestCredentialRefresh: () => {},
  };
  N.outcome = { attach: () => {}, bindStart: () => {} };

  const timerDelays = [];
  const pendingTimers = new Map();
  let nextTimerId = 1;
  globalThis.setTimeout = (fn, ms) => {
    const id = nextTimerId++;
    timerDelays.push(Number(ms));
    pendingTimers.set(id, fn);
    return id;
  };
  globalThis.clearTimeout = (id) => {
    pendingTimers.delete(id);
  };
  const flushTimers = async () => {
    const entries = Array.from(pendingTimers.entries());
    pendingTimers.clear();
    for (const [, fn] of entries) fn();
    await Promise.resolve();
    await Promise.resolve();
  };

  let swarmFetches = 0;
  let currentSw = { swarm_id: 'sw-scale', status: 'active', board_seq: 1, members: {}, tasks: {}, task_order: [], accords: {}, attention: [] };
  const makeScaleSwarm = (mCount, tCount, seq) => {
    const members = {};
    for (let i = 0; i < mCount; i += 1) members['m' + i] = { name: 'm' + i, state: 'working' };
    const tasks = {};
    const task_order = [];
    for (let i = 0; i < tCount; i += 1) {
      const tn = 't' + i;
      task_order.push(tn);
      tasks[tn] = { name: tn, status: 'active' };
    }
    return { swarm_id: 'sw-scale', status: 'active', board_seq: seq, members, tasks, task_order, accords: {}, attention: [] };
  };

  globalThis.fetch = async (url) => {
    const u = String(url);
    if (u === '/api/swarms') {
      return { ok: true, status: 200, headers: { get: () => 'application/json' }, json: async () => ({ swarms: [{ swarm_id: 'sw-scale', status: 'active', board_seq: currentSw.board_seq }] }) };
    }
    if (u.startsWith('/api/swarms/sw-scale?view=ui')) {
      swarmFetches += 1;
      return { ok: true, status: 200, headers: { get: () => 'application/json' }, json: async () => ({ swarm: currentSw, ready_tasks: [], blackboard_count: 0 }) };
    }
    return { ok: true, status: 200, headers: { get: () => 'application/json' }, json: async () => ({ entries: [], head_seq: currentSw.board_seq }) };
  };

  // 1. < 100 members+tasks -> 200ms coalescing.
  currentSw = makeScaleSwarm(10, 10, 1);
  N.store.dispatch(N.actions.swarmSelected('sw-scale'));
  N.store.dispatch(N.actions.swarmDetailLoaded(currentSw, []));
  assert(N.swarm.adaptiveRefreshDelayMs(currentSw) === 200, '<100 -> 200ms');

  timerDelays.length = 0;
  swarmFetches = 0;
  const pCoalesced = [];
  for (let i = 0; i < 6; i += 1) pCoalesced.push(N.swarm.refresh({ background: true }));
  assert(timerDelays.length === 1 && timerDelays[0] === 200, '6 background calls coalesced into one 200ms timer: ' + JSON.stringify(timerDelays));
  assert(swarmFetches === 0, 'no fetch before coalesce timer fires');
  await flushTimers();
  await Promise.all(pCoalesced);
  assert(swarmFetches === 1, 'coalesced burst produced 1 fetch, got ' + swarmFetches);

  // 2. 100..500 members+tasks -> 600ms coalescing.
  currentSw = makeScaleSwarm(100, 100, 2);
  N.store.dispatch(N.actions.swarmDetailLoaded(currentSw, []));
  assert(N.swarm.adaptiveRefreshDelayMs(currentSw) === 600, '100-500 -> 600ms');
  timerDelays.length = 0;
  const pMid = N.swarm.refresh({ background: true });
  assert(timerDelays.length === 1 && timerDelays[0] === 600, 'medium swarm schedules 600ms');
  await flushTimers();
  await pMid;

  // 3. > 500 members+tasks (1000+800) -> 1200ms coalescing.
  currentSw = makeScaleSwarm(1000, 800, 3);
  N.store.dispatch(N.actions.swarmDetailLoaded(currentSw, []));
  assert(N.swarm.adaptiveRefreshDelayMs(currentSw) === 1200, '>500 -> 1200ms');
  timerDelays.length = 0;
  const pLarge = N.swarm.refresh({ background: true });
  assert(timerDelays.length === 1 && timerDelays[0] === 1200, '1k+800 swarm schedules 1200ms');
  await flushTimers();
  await pLarge;

  // 4. Hidden-tab deferral & single flush on visibilitychange.
  swarmFetches = 0;
  timerDelays.length = 0;
  document.hidden = true;
  await N.swarm.refresh({ background: true });
  await N.swarm.refresh({ background: true });
  await N.swarm.refresh({ background: true });
  assert(timerDelays.length === 0 && swarmFetches === 0, 'hidden tab defers background refreshes without scheduling or fetching');

  document.__emitVisibility(false);
  for (let i = 0; i < 16; i += 1) await Promise.resolve();
  assert(swarmFetches === 1, 'visibilitychange->visible flushes deferred refresh once, got ' + swarmFetches);
})());
`
	runJSHarness(t, "store_scale_adaptive_sse_hidden_deferral",
		swarmScaleAssets(),
		false, storeScaleTestPrelude, body)
}

func TestStoreScale_1kMembers800TasksMemoizationAndSpeed(t *testing.T) {
	body := `
const { createStore, actions, selectors } = window.__nectere;
const s = createStore();

const makeBigSwarm = (seq, updatedAt, viewToken) => {
  const members = {};
  for (let i = 0; i < 1000; i += 1) {
    const name = 'worker-' + String(i).padStart(4, '0');
    members[name] = {
      name,
      role: i % 10 === 0 ? 'verifier' : 'worker',
      state: i % 3 === 0 ? 'working' : 'waiting',
      model_enum: 'MODEL_GEMINI_FLASH_NEXT',
      model_label: 'Gemini Flash Next',
      bucket_id: 'google-flash-next',
    };
  }
  const task_order = [];
  const tasks = {};
  for (let i = 0; i < 800; i += 1) {
    const name = 'task-' + String(i).padStart(4, '0');
    task_order.push(name);
    tasks[name] = {
      name,
      status: i % 4 === 0 ? 'accepted' : 'active',
      assignee: 'worker-' + String(i % 1000).padStart(4, '0'),
      generation: 1,
      reviews: i % 4 === 0 ? [{ witness: 'worker-0000', dissent: false }] : [],
      // Simulate ?view=ui projection: result omitted, result_hash retained for accepted tasks.
      result: null,
      result_hash: i % 4 === 0 ? 'sha256-res-' + i : '',
    };
  }
  return {
    swarm_id: 'sw-1k',
    title: '1k Performance Swarm',
    status: 'active',
    board_seq: seq,
    updated_at: updatedAt,
    outcome: { view_token: viewToken },
    routing: { decisions: [{ id: 'route-1' }] },
    members,
    task_order,
    tasks,
    accord_order: [],
    accords: {},
    attention: [{ id: 'a1', revision: '1', pending: true, decision_state: 'pending', member_name: 'worker-0001', kind: 'pending_question' }],
  };
};

const summaryList = [];
for (let i = 0; i < 350; i += 1) {
  summaryList.push({
    swarm_id: i === 0 ? 'sw-1k' : 'sw-hist-' + i,
    title: 'Swarm ' + i,
    status: i < 3 ? 'active' : 'completed',
    board_seq: 10,
    member_count: i === 0 ? 1000 : 8,
    blackboard_count: 2,
  });
}

s.dispatch(actions.swarmsLoaded(summaryList));
s.dispatch(actions.swarmSelected('sw-1k'));

const swV1 = makeBigSwarm(10, '2026-12-15T17:00:00Z', 'vt-1');
s.dispatch(actions.swarmDetailLoaded(swV1, ['task-0001']));

// 1. Memoized heavy selectors hit cache across fresh object with identical (swarm_id, board_seq, updated_at, view_token).
const names1 = selectors.selectSortedMemberNames(s.getState());
const counts1 = selectors.selectSubtabCounts(s.getState());
const chrome1 = selectors.selectSwarmChromeSig(s.getState());
const ov1 = selectors.selectSwarmOverviewSig(s.getState());
const memSig1 = selectors.selectSwarmMembersSig(s.getState());
const attn1 = selectors.selectPendingAttention(s.getState());
const sse1 = selectors.selectSseStreamFilterParams(s.getState());
const listSig1 = selectors.selectSwarmListChromeSig(s.getState());

assert(names1.length === 1000, '1000 sorted member names');
assert(counts1.members === 1000 && counts1.proofs === 200, 'subtab counts exact for 1k/800');
assert(attn1.length === 1, 'pending attention selected');

// Fresh swarm clone with same version tuple (swarm_id, board_seq, updated_at, view_token):
const swV1Clone = makeBigSwarm(10, '2026-12-15T17:00:00Z', 'vt-1');
s.dispatch(actions.swarmDetailLoaded(swV1Clone, ['task-0001']));
assert(selectors.selectSortedMemberNames(s.getState()) === names1, 'selectSortedMemberNames memoized across identical version tuple');
assert(selectors.selectSwarmMembersSig(s.getState()) === memSig1, 'selectSwarmMembersSig memoized across identical version tuple');
assert(selectors.selectPendingAttention(s.getState()) === attn1, 'selectPendingAttention memoized across identical version tuple');
assert(selectors.selectSseStreamFilterParams(s.getState()) === sse1, 'selectSseStreamFilterParams memoized across identical version tuple');

// Identical swarmsLoaded call preserves swarms slice reference.
const prevSwarmsSlice = s.getState().swarms;
s.dispatch(actions.swarmsLoaded(prevSwarmsSlice.list.map((x) => ({ ...x }))));
assert(s.getState().swarms === prevSwarmsSlice, 'identical swarmsLoaded preserves slice ref');
assert(selectors.selectSwarmListChromeSig(s.getState()) === listSig1, 'selectSwarmListChromeSig memoized');

// Version tuple change invalidates memoized selectors cleanly.
const swV2 = makeBigSwarm(11, '2026-12-15T17:00:01Z', 'vt-2');
swV2.members['worker-0001'].state = 'killed';
s.dispatch(actions.swarmDetailLoaded(swV2, ['task-0001']));
assert(selectors.selectSwarmChromeSig(s.getState()) !== chrome1, 'chrome sig updates when version tuple changes');
assert(selectors.selectSwarmOverviewSig(s.getState()) !== ov1, 'overview sig updates when version tuple changes');
assert(selectors.selectSwarmMembersSig(s.getState()) !== memSig1, 'members sig updates when version tuple changes');
assert(selectors.selectSubtabCounts(s.getState()).board === 11, 'subtab counts updates when board_seq advances');
assert(selectors.selectSubtabCounts(s.getState()).proofs === 200, 'subtab proofs count handles ?view=ui result_hash');

// Out-of-band attention/routing/title changes with identical (board_seq, updated_at, view_token) MUST invalidate.
const chromeBeforeAttn = selectors.selectSwarmChromeSig(s.getState());
const ovBeforeAttn = selectors.selectSwarmOverviewSig(s.getState());
const memBeforeAttn = selectors.selectSwarmMembersSig(s.getState());
const swAttnResolved = {
  ...swV2,
  title: 'Renamed 1k Swarm',
  routing: { decisions: [{ id: 'route-2' }] },
  attention: [{ id: 'a1', revision: '2', pending: false, decision_state: 'resolved', member_name: 'worker-0001', kind: 'pending_question' }],
};
s.dispatch(actions.swarmDetailLoaded(swAttnResolved, ['task-0001']));
assert(selectors.selectSwarmChromeSig(s.getState()) !== chromeBeforeAttn, 'chrome sig invalidates on attention/title change even with same board_seq');
assert(selectors.selectSwarmOverviewSig(s.getState()) !== ovBeforeAttn, 'overview sig invalidates on attention/routing change even with same board_seq');
assert(selectors.selectSwarmMembersSig(s.getState()) !== memBeforeAttn, 'members sig invalidates on attention pending change even with same board_seq');
assert(selectors.selectPendingAttention(s.getState()).length === 0, 'pending attention updates to 0 on same board_seq');

// 2. Speed benchmark: 200 unrelated dispatches + heavy selector calls on 1,000-member / 800-task swarm.
const t0 = Date.now();
for (let i = 0; i < 200; i += 1) {
  s.dispatch(actions.uiUpdated({ goalExpanded: i % 2 === 0 }));
  s.dispatch(actions.boardDeltaAppended('sw-other', [{ seq: i + 1, text: 'other' }], i + 1));
  const st = s.getState();
  selectors.selectSubtabCounts(st);
  selectors.selectSortedMemberNames(st);
  selectors.selectSwarmChromeSig(st);
  selectors.selectSwarmOverviewSig(st);
  selectors.selectSwarmMembersSig(st);
  selectors.selectSwarmListChromeSig(st);
  selectors.selectSseStreamFilterParams(st);
}
const elapsedMs = Date.now() - t0;
assert(elapsedMs < 2000, '400 dispatches + 1400 heavy selector calls on 1k/800 swarm took ' + elapsedMs + 'ms (expected <2000ms)');
`
	runJSHarness(t, "store_scale_1k_memo_speed", appJSFamilyModules("store"), false, storeScaleTestPrelude, body)
}
