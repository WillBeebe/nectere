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

  // 4. Bounded 16-entry LRU eviction check.
  N.api.clearEtagCache();
  for (let i = 0; i < 16; i += 1) {
    await N.api.fetch('/api/lru/item-' + i, { etag: true });
  }
  // Touch item-0 so item-1 becomes the least-recently-used entry.
  const touch0 = await N.api.fetch('/api/lru/item-0', { etag: true });
  assert(touch0._notModified === true, 'item-0 still cached before 17th insert');
  // Insert 17th unique URL -> evicts item-1.
  await N.api.fetch('/api/lru/item-16', { etag: true });

  reqLog.length = 0;
  const hit0 = await N.api.fetch('/api/lru/item-0', { etag: true });
  assert(hit0._notModified === true && reqLog[0].inm !== '', 'touched item-0 retained in 16-entry LRU');
  const miss1 = await N.api.fetch('/api/lru/item-1', { etag: true });
  assert(!miss1._notModified && reqLog[1].inm === '', 'LRU item-1 evicted after >16 entries');

  // 5. trimCaches clears ETag cache cleanly.
  N.api.trimCaches();
  reqLog.length = 0;
  const afterTrim = await N.api.fetch('/api/lru/item-0', { etag: true });
  assert(!afterTrim._notModified && reqLog[0].inm === '', 'trimCaches evicted cached ETag entries');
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
    if (u.startsWith('/api/swarms/sw-slow?view=ui')) {
      slowSwarmFetchStarted = true;
      return new Promise((resolve, reject) => {
        holdSlowResolve = resolve;
        opts.signal?.addEventListener('abort', () => {
          slowSwarmAbortSeen = true;
          reject(Object.assign(new Error('Aborted'), { name: 'AbortError' }));
        });
      });
    }
    if (u.startsWith('/api/swarms/sw-b?view=ui')) {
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
    if (u.startsWith('/api/swarms/sw-a?view=ui')) {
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

  // 1. Initial load uses ?view=ui and board tail=true&limit=200 (when board panel is reachable).
  document.getElementById('plan-detail').open = true;
  document.getElementById('subtab-board').classList.add('active');
  N.store.dispatch(N.actions.swarmSelected('sw-a'));
  await N.swarm.refresh({ priority: 'high' });
  await new Promise((r) => setTimeout(r, 10));
  assert(seenUrls.some((u) => u.startsWith('/api/swarms/sw-a?view=ui')), 'refresh fetches ?view=ui');
  assert(seenUrls.some((u) => u.includes('/api/swarms/sw-a/board?tail=true&limit=200')), 'initial board fetch uses tail=true&limit=200');
  assert(N.store.getState().active.swarm.tasks.t1.report_summary === 'FULL_REPORT_BODY', 'initial full detail loaded');

  // Prime steady-state ?view=ui&since_seq=1 ETag entry, then verify 304 Not Modified skips store dispatch and renderSwarm.
  await N.swarm.refresh({ priority: 'high' });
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

func TestStoreScale_ByteEstimatorsApiHelpersChunksAndTxCloseRace(t *testing.T) {
	prelude := storeScaleTestPrelude + `
const __appendedScripts = [];
const __htmlEl = makeEl('__html', '');
globalThis.document.documentElement = __htmlEl;
globalThis.document.head = {
  appendChild(el) {
    __appendedScripts.push(el);
    el.parentNode = this;
    return el;
  },
  removeChild(el) { el.parentNode = null; return el; },
};
globalThis.document.body = {
  appendChild(el) { el.parentNode = this; return el; },
  removeChild(el) { el.parentNode = null; return el; },
};
globalThis.document.createElement = (tag) => {
  const el = makeEl('dyn-' + tag + '-' + __appendedScripts.length);
  el.listeners = {};
  el.addEventListener = (ev, fn) => { (el.listeners[ev] = el.listeners[ev] || []).push(fn); };
  el.dispatchEvent = (ev) => { for (const fn of (el.listeners[ev.type] || [])) fn(ev); };
  el.showModal = () => { el.open = true; el.setAttribute('open', 'open'); };
  el.close = () => { el.open = false; el.removeAttribute('open'); el.dispatchEvent({ type: 'close' }); };
  return el;
};
`
	body := `
runPromise((async () => {
  const N = window.__nectere;

  // 1. estimatePayloadBytes: X-Uncompressed-Bytes * 3 > identity Content-Length * 3 > sampled extrapolation.
  const mkHdrs = (obj) => ({ get: (k) => obj[k.toLowerCase()] || '' });
  assert(N.api.estimatePayloadBytes({ a: 1 }, mkHdrs({ 'x-uncompressed-bytes': '1000', 'content-length': '200', 'content-encoding': 'gzip' })) === 3000,
    'prefers X-Uncompressed-Bytes * 3');
  assert(N.api.estimatePayloadBytes({ a: 1 }, mkHdrs({ 'content-length': '500' })) === 1500,
    'uses Content-Length * 3 when identity');
  assert(N.api.estimatePayloadBytes({ a: 1 }, mkHdrs({ 'content-length': '500', 'content-encoding': 'identity' })) === 1500,
    'uses Content-Length * 3 when explicit identity');

  // Compressed Content-Length without X-Uncompressed-Bytes must NOT be trusted; must extrapolate beyond 64 keys.
  const bigMap = {};
  for (let i = 0; i < 400; i += 1) bigMap['k' + i] = 'X'.repeat(500); // ~400 * 1000 = 400KB+
  const estGzip = N.api.estimatePayloadBytes(bigMap, mkHdrs({ 'content-length': '1200', 'content-encoding': 'gzip' }));
  assert(estGzip > 300000, 'sampled extrapolation must scale across all 400 keys (not truncate at 64 or trust gzip Content-Length), got ' + estGzip);

  // WeakMap approxBytes shared between N.api and store.
  const objA = { swarm_id: 'sw-wm' };
  N.api.setApproxBytes(objA, 123456);
  assert(N.api.getApproxBytes(objA) === 123456 && N.getApproxBytes(objA) === 123456, 'shared WeakMap approxBytes');

  // 2. isHostOccluded checks document.hidden, data-host-occluded, and sidecar.isHostOccluded.
  assert(N.api.isHostOccluded() === false, 'initially visible');
  document.documentElement.setAttribute('data-host-occluded', '1');
  assert(N.api.isHostOccluded() === true, 'data-host-occluded=1 sets occluded');
  document.documentElement.removeAttribute('data-host-occluded');
  assert(N.api.isHostOccluded() === false, 'removing data-host-occluded clears occluded');

  // 3. New N.api endpoint helpers & default limit=200 on getTranscript / getSwarmBlackboard.
  const reqs = [];
  let releaseTx = null;
  globalThis.fetch = (url, opts = {}) => {
    const u = String(url);
    reqs.push({ url: u, method: opts.method || 'GET', body: opts.body || '', inm: opts.headers?.['If-None-Match'] || '' });
    if (u.startsWith('/api/swarms/s1/accords/g1')) {
      return Promise.resolve({ ok: true, status: 200, headers: mkHdrs({}), json: async () => ({ accord: { gate_id: 'g1', phase: 'resolved', ballots: [{ voter: 'v1', rationale: 'full' }] } }) });
    }
    if (u.startsWith('/api/swarms/s1/details')) {
      return Promise.resolve({ ok: true, status: 200, headers: mkHdrs({ etag: '"det1"' }), json: async () => ({ seeded_blackboard: [], constitutional_l0: 'L0', steering_directives: [] }) });
    }
    if (u.startsWith('/api/swarms/s1/verify')) {
      return Promise.resolve({ ok: true, status: 200, headers: mkHdrs({}), json: async () => ({ export_json: '{"raw":true}', index: 2 }) });
    }
    if (u.startsWith('/api/swarms/s1/blackboard')) {
      return Promise.resolve({ ok: true, status: 200, headers: mkHdrs({}), json: async () => ({ entries: [] }) });
    }
    if (u.startsWith('/api/transcripts/conv-race')) {
      return new Promise((resolve) => {
        releaseTx = () => resolve({
          ok: true, status: 200,
          headers: mkHdrs({ etag: '"tx1"' }),
          json: async () => ({ conversation_id: 'conv-race', items: [{ role: 'assistant', text: 'SHOULD_NOT_RENDER_AFTER_CLOSE' }] }),
        });
      });
    }
    if (u.startsWith('/api/transcripts/conv-1')) {
      if (opts.headers?.['If-None-Match'] === '"tx-c1"') {
        return Promise.resolve({ ok: false, status: 304, headers: mkHdrs({ etag: '"tx-c1"' }), json: async () => { throw new Error('no json on 304'); } });
      }
      return Promise.resolve({ ok: true, status: 200, headers: mkHdrs({ etag: '"tx-c1"' }), json: async () => ({ conversation_id: 'conv-1', items: [{ role: 'user', text: 'hi' }] }) });
    }
    return Promise.resolve({ ok: true, status: 200, headers: mkHdrs({}), json: async () => ({}) });
  };

  const acc = await N.api.getSwarmAccordDetail('s1', 'g1');
  assert(acc && acc.gate_id === 'g1' && acc.ballots?.[0]?.rationale === 'full', 'getSwarmAccordDetail fetched full accord');
  const det = await N.api.getSwarmDetails('s1');
  assert(det && det.constitutional_l0 === 'L0', 'getSwarmDetails fetched details');
  const rawProof = await N.api.getProofItemRaw('s1', 2, { id: 'p-2' });
  assert(rawProof === '{"raw":true}', 'getProofItemRaw returned single export_json');
  const verifyReq = reqs.find((r) => r.url === '/api/swarms/s1/verify');
  assert(verifyReq && JSON.parse(verifyReq.body).item_index === 2 && JSON.parse(verifyReq.body).item_key === 'p-2', 'getProofItemRaw sent item_index & item_key');

  await N.api.getSwarmBlackboard('s1');
  assert(reqs.some((r) => r.url === '/api/swarms/s1/blackboard?limit=200'), 'getSwarmBlackboard defaults limit=200');

  const tx1 = await N.api.getTranscript('conv-1');
  assert(reqs.some((r) => r.url === '/api/transcripts/conv-1?limit=200'), 'getTranscript defaults limit=200');
  const tx2 = await N.api.getTranscript('conv-1');
  assert(tx2._notModified === true && tx2.data?.conversation_id === 'conv-1', 'getTranscript supports etag:true 304');
  assert(tx1.conversation_id === 'conv-1', 'tx1 returned data');

  // 4. Transcript viewer close race fix: in-flight response resolving after close must NOT repopulate DOM.
  assert(N.api.openTranscriptViewer('conv-race') === true, 'opened race transcript viewer');
  for (let i = 0; i < 10 && !releaseTx; i += 1) await Promise.resolve();
  assert(Boolean(releaseTx), 'in-flight transcript fetch started');
  N.api.closeTranscriptViewer();
  releaseTx();
  for (let i = 0; i < 10; i += 1) await Promise.resolve();
  const txBody = document.getElementById('tx-viewer-body');
  assert(!txBody.innerHTML.includes('SHOULD_NOT_RENDER_AFTER_CLOSE'), 'late transcript response must not render into closed viewer');

  // 5. N.chunks singleflight loader + sentinel short-circuit.
  assert(N.chunks.isLoaded('panels') === false, 'panels initially unloaded in minimal fixture');
  const p1 = N.chunks.load('panels');
  const p2 = N.chunks.load('panels');
  assert(p1 === p2, 'N.chunks.load is singleflight');
  assert(__appendedScripts.length === 1 && __appendedScripts[0].src === '/app-panels.js', 'injected /app-panels.js once');
  __appendedScripts[0].onload();
  assert(await p1 === true && N.chunks.isLoaded('panels') === true, 'panels marked loaded after onload');

  // Error resolves false without throwing and allows retry.
  const pErr = N.chunks.load('example');
  __appendedScripts[1].onerror();
  assert(await pErr === false && N.chunks.isLoaded('example') === false, 'chunk error resolves false');

  // Sentinel short-circuits without injecting script.
  N.wsGraph = { render: () => {} };
  const prevScripts = __appendedScripts.length;
  assert(N.chunks.isLoaded('workspace-graph') === true && await N.chunks.load('workspace-graph') === true, 'sentinel global marks chunk loaded');
  assert(__appendedScripts.length === prevScripts, 'sentinel skips script injection');
})());
`
	runJSHarness(t, "store_scale_estimators_helpers_chunks_txrace", appJSFixtureAssets("store", "format", "api"), false, prelude, body)
}

func TestStoreScale_SharedWorkerAndBroadcastFallback(t *testing.T) {
	// 1. Test shared-worker.js directly with two simulated MessagePorts.
	swPrelude := `
globalThis.self = globalThis;
globalThis.AbortController = function AbortController() {
  this.signal = { aborted: false };
  this.abort = () => { this.signal.aborted = true; };
};
globalThis.TextDecoder = function TextDecoder() {
  this.decode = (v) => String(v || '');
};
const __swFetches = [];
let __sseAbortedCount = 0;
let __releaseGet = null;
globalThis.fetch = (url, opts = {}) => {
  const u = String(url);
  __swFetches.push({ url: u, inm: opts.headers?.['If-None-Match'] || '', tok: opts.headers?.['X-Sidecar-Token'] || '' });
  if (u.startsWith('/api/events')) {
    return Promise.resolve({
      ok: true, status: 200,
      headers: { get: (k) => (k.toLowerCase() === 'content-type' ? 'text/event-stream' : '') },
      body: {
        getReader: () => ({
          read: () => new Promise(() => {}),
          cancel: () => { __sseAbortedCount += 1; return Promise.resolve(); },
        }),
      },
    });
  }
  if (u === '/api/singleflight') {
    return new Promise((resolve) => {
      __releaseGet = () => resolve({
        ok: true, status: 200,
        headers: { get: (k) => ({ etag: '"sf1"', 'x-uncompressed-bytes': '100' }[k.toLowerCase()] || '') },
        json: async () => ({ value: 42 }),
      });
    });
  }
  if (u.startsWith('/api/big/')) {
    return Promise.resolve({
      ok: true, status: 200,
      headers: { get: (k) => ({ etag: '"tag-' + u + '"', 'x-uncompressed-bytes': String(1024 * 1024) }[k.toLowerCase()] || '') }, // 3 MiB est -> only 1 fits in 4 MiB
      json: async () => ({ url: u }),
    });
  }
  return Promise.resolve({ ok: true, status: 200, headers: { get: () => '' }, json: async () => ({}) });
};
`
	swBody := `
runPromise((async () => {
  const sw = self.__nectereSharedWorker;
  assert(sw && typeof sw.onConnect === 'function', 'shared-worker exposes onConnect hook');
  function makePort() {
    const inbox = [];
    const port = {
      inbox,
      closed: false,
      onmessage: null,
      start() {},
      close() { this.closed = true; },
      postMessage(msg) { inbox.push(msg); },
      send(msg) { this.onmessage && this.onmessage({ data: msg }); },
    };
    sw.onConnect({ ports: [port] });
    return port;
  }

  const pA = makePort();
  const pB = makePort();
  pA.send({ type: 'hello', clientId: 'a', token: 'tok-1', subscribe: true, paused: false, filter: { swarmIds: ['sw-1'], ws: '/repo', includeNew: true } });
  pB.send({ type: 'hello', clientId: 'b', token: 'tok-1', subscribe: true, paused: false, filter: { swarmIds: ['sw-2'], ws: '/repo', includeNew: true } });
  await new Promise((r) => setTimeout(r, 240));
  assert(sw.getStats().sseFilterKey.includes('sw-1') && sw.getStats().sseFilterKey.includes('sw-2'),
    'union filter combines both ports: ' + sw.getStats().sseFilterKey);
  const sseReqs = __swFetches.filter((r) => r.url.startsWith('/api/events'));
  assert(sseReqs.some((r) => r.tok === 'tok-1'), 'worker forwards X-Sidecar-Token');

  // >64 IDs falls back to wildcard '*'.
  const ids65 = Array.from({ length: 65 }, (_, i) => 'sw-' + i);
  pA.send({ type: 'subscribe', filter: { swarmIds: ids65, ws: '/repo', includeNew: true }, paused: false, immediate: true });
  await Promise.resolve();
  assert(sw.getStats().sseFilterKey === '*', '>64 swarmIds falls back to wildcard, got ' + sw.getStats().sseFilterKey);

  // Singleflight GET deduplication across two ports.
  pA.send({ type: 'fetch', reqId: 1, url: '/api/singleflight', etag: true });
  pB.send({ type: 'fetch', reqId: 2, url: '/api/singleflight', etag: true });
  assert(__swFetches.filter((r) => r.url === '/api/singleflight').length === 1, 'singleflight deduplicates concurrent GETs');
  __releaseGet();
  for (let i = 0; i < 10; i += 1) await Promise.resolve();
  assert(pA.inbox.some((m) => m.type === 'fetch_result' && m.reqId === 1 && m.data?.value === 42), 'port A got singleflight result');
  assert(pB.inbox.some((m) => m.type === 'fetch_result' && m.reqId === 2 && m.data?.value === 42), 'port B got singleflight result');

  // 4 MiB real-byte-capped LRU eviction (each entry is 3 MiB -> 2nd evicts 1st).
  pA.send({ type: 'fetch', reqId: 3, url: '/api/big/1', etag: true });
  for (let i = 0; i < 6; i += 1) await Promise.resolve();
  pA.send({ type: 'fetch', reqId: 4, url: '/api/big/2', etag: true });
  for (let i = 0; i < 6; i += 1) await Promise.resolve();
  assert(sw.getStats().cacheEntries === 1 && sw.getStats().cacheBytes <= 4 * 1024 * 1024,
    'worker cache respects 4 MiB real byte cap: ' + JSON.stringify(sw.getStats()));

  // Pausing all ports aborts SSE and sheds idle GET cache.
  pA.send({ type: 'pause' });
  pB.send({ type: 'pause' });
  assert(sw.getStats().cacheEntries === 0 && sw.getStats().cacheBytes === 0, 'all ports paused sheds worker cache');
  assert(__sseAbortedCount >= 1, 'all ports paused aborts SSE stream');
})());
`
	runJSHarness(t, "shared_worker_multiplex_and_cache", []string{"assets/shared-worker.js"}, false, swPrelude, swBody)

	// 2. Test 02_api.js BroadcastChannel fallback: pause closes channel, 0 followers skips postMessage, usageBc occluded gate.
	bcPrelude := storeScaleTestPrelude + `
const __bcInstances = [];
const __bcPosts = [];
globalThis.BroadcastChannel = function BroadcastChannel(name) {
  this.name = name;
  this.closed = false;
  this.onmessage = null;
  this.postMessage = (msg) => { __bcPosts.push({ name, msg }); };
  this.close = () => { this.closed = true; };
  __bcInstances.push(this);
};
globalThis.document.documentElement = makeEl('__html', '');
if (typeof globalThis.TextDecoder !== 'function') {
  globalThis.TextDecoder = function TextDecoder() {
    this.decode = (v) => {
      if (typeof v === 'string') return v;
      if (v && typeof v.length === 'number') return String.fromCharCode.apply(null, Array.from(v));
      return '';
    };
  };
}
let __sseEmit = null;
globalThis.fetch = async (url) => {
  if (String(url).startsWith('/api/events')) {
    return {
      ok: true, status: 200,
      headers: { get: (k) => (k.toLowerCase() === 'content-type' ? 'text/event-stream' : '') },
      body: {
        getReader: () => ({
          read: () => new Promise((resolve) => { __sseEmit = resolve; }),
          cancel: () => Promise.resolve(),
        }),
      },
    };
  }
  return { ok: true, status: 200, headers: { get: () => 'application/json' }, json: async () => ({}) };
};
`
	bcBody := `
runPromise((async () => {
  const N = window.__nectere;
  const received = [];
  const stream = N.api.createEventStream({
    onEvent: (ev, p) => received.push({ ev, p }),
    onStatus: () => {},
    getStreamFilter: () => ({ swarmIds: ['sw-1'], ws: '/repo', includeNew: true }),
  });
  stream.start();
  for (let i = 0; i < 20 && !__sseEmit; i += 1) await new Promise((r) => setTimeout(r, 25));
  assert(__bcInstances.length === 1 && __bcInstances[0].closed === false, 'BroadcastChannel opened on start');
  assert(Boolean(__sseEmit), 'leader connected to SSE stream and awaited reader.read()');
  // Solo leader with 0 followers must skip BroadcastChannel postMessage on SSE events!
  __bcPosts.length = 0;
  const emitNow = __sseEmit;
  __sseEmit = null;
  const rawSse = 'event: swarm\ndata: {"swarm_id":"sw-1"}\n\n';
  const sseBytes = new Uint8Array(rawSse.length);
  for (let i = 0; i < rawSse.length; i += 1) sseBytes[i] = rawSse.charCodeAt(i);
  emitNow({ value: sseBytes, done: false });
  for (let i = 0; i < 12; i += 1) await Promise.resolve();
  assert(received.length === 1, 'leader delivered SSE event locally, got ' + received.length);
  assert(__bcPosts.filter((p) => p.msg.type === 'event').length === 0, 'solo leader with 0 followers skipped BC postMessage');

  // With an active follower (hello), leader DOES relay SSE events via BroadcastChannel!
  __bcInstances[0].onmessage({ data: { type: 'hello', from: 'tab-follower-1', ts: Date.now() } });
  __bcPosts.length = 0;
  const emitNow2 = __sseEmit;
  __sseEmit = null;
  assert(Boolean(emitNow2), 'leader awaited next reader.read()');
  emitNow2({ value: sseBytes, done: false });
  for (let i = 0; i < 12; i += 1) await Promise.resolve();
  assert(received.length === 2, 'leader delivered second SSE event locally');
  assert(__bcPosts.filter((p) => p.msg.type === 'event').length === 1, 'leader relays SSE event when follower count > 0');

  // pause() must close BroadcastChannel via toggleChannel(false).
  stream.pause();
  assert(__bcInstances[0].closed === true, 'pause() must close BroadcastChannel');
  stream.stop();

  // usageBc must not open while occluded.
  document.documentElement.setAttribute('data-host-occluded', '1');
  const prevBcLen = __bcInstances.length;
  N.api.onUsageShare(() => {});
  assert(__bcInstances.length === prevBcLen, 'usageBc must not open while host occluded');
})());
`
	runJSHarness(t, "api_broadcast_fallback_pause_and_usage_gate", appJSFixtureAssets("format", "api"), false, bcPrelude, bcBody)
}

func TestStoreScale_SharedWorkerClientBridge(t *testing.T) {
	prelude := storeScaleTestPrelude + `
globalThis.self = globalThis;
globalThis.window.location.protocol = 'http:';
globalThis.document.documentElement = makeEl('__html', '');
let __selfConnectListenerCalls = 0;
globalThis.self.addEventListener = (ev) => {
  if (ev === 'connect') __selfConnectListenerCalls += 1;
};
if (typeof globalThis.TextDecoder !== 'function') {
  globalThis.TextDecoder = function TextDecoder() {
    this.decode = (v) => {
      if (typeof v === 'string') return v;
      if (v && typeof v.length === 'number') return String.fromCharCode.apply(null, Array.from(v));
      return '';
    };
  };
}
function __makePortPair() {
  const clientToWorker = [];
  const workerToClient = [];
  const makeSide = (log, peerRef) => {
    const queue = [];
    const side = {
      closed: false,
      started: false,
      _onmessage: null,
      onmessageerror: null,
      get onmessage() { return this._onmessage; },
      set onmessage(fn) {
        this._onmessage = fn;
        this.started = true;
        this._drain();
      },
      _drain() {
        while (this.started && !this.closed && typeof this._onmessage === 'function' && queue.length) {
          const next = queue.shift();
          this._onmessage({ data: next });
        }
      },
      start() { this.started = true; this._drain(); },
      close() { this.closed = true; },
      postMessage(msg) {
        if (this.closed) throw new Error('port closed');
        const copy = JSON.parse(JSON.stringify(msg));
        log.push(copy);
        const peer = peerRef();
        Promise.resolve().then(() => {
          if (peer.closed) return;
          peer._enqueue(copy);
        });
      },
      _enqueue(msg) {
        queue.push(msg);
        this._drain();
      },
    };
    return side;
  };
  let c, w;
  c = makeSide(clientToWorker, () => w);
  w = makeSide(workerToClient, () => c);
  return { client: c, worker: w, clientToWorker, workerToClient };
}
const __workers = [];
globalThis.SharedWorker = function SharedWorker(url, opts) {
  const pair = __makePortPair();
  this.url = url;
  this.opts = opts;
  this.port = pair.client;
  this.onerror = null;
  this._pair = pair;
  __workers.push(this);
  if (typeof self.onconnect === 'function') {
    self.onconnect({ ports: [pair.worker] });
  }
};
const __bcInstances = [];
globalThis.BroadcastChannel = function BroadcastChannel(name) {
  this.name = name;
  this.closed = false;
  this.onmessage = null;
  this.postMessage = () => {};
  this.close = () => { this.closed = true; };
  __bcInstances.push(this);
};
const __httpLog = [];
let __sw1Ver = 1;
let __task1Fetches = 0;
let __sseEmit = null;
const __mkHdrs = (obj) => ({ get: (k) => obj[k.toLowerCase()] || '' });
globalThis.fetch = async (url, opts = {}) => {
  const u = String(url);
  const inm = opts.headers?.['If-None-Match'] || opts.headers?.['if-none-match'] || '';
  __httpLog.push({ url: u, inm });
  if (u.startsWith('/api/events')) {
    return {
      ok: true, status: 200,
      headers: __mkHdrs({ 'content-type': 'text/event-stream' }),
      body: {
        getReader: () => ({
          read: () => new Promise((resolve) => { __sseEmit = resolve; }),
          cancel: () => Promise.resolve(),
        }),
      },
    };
  }
  if (u === '/api/swarms/sw-1') {
    const curTag = '"v' + __sw1Ver + '"';
    if (inm === curTag) {
      return { ok: false, status: 304, headers: __mkHdrs({ etag: curTag }), json: async () => { throw new Error('no json on 304'); } };
    }
    return {
      ok: true, status: 200,
      headers: __mkHdrs({ etag: curTag, 'x-uncompressed-bytes': '200' }),
      json: async () => ({ swarm: { swarm_id: 'sw-1', board_seq: __sw1Ver, title: 'rev-' + __sw1Ver } }),
    };
  }
  if (u === '/api/swarms/sw-1/tasks/t1') {
    __task1Fetches += 1;
    return {
      ok: true, status: 200,
      headers: __mkHdrs({}),
      json: async () => ({ task: { name: 't1', rev: __task1Fetches } }),
    };
  }
  if (u === '/api/swarms/sw-cold') {
    if (inm === '"vc1"') {
      return { ok: false, status: 304, headers: __mkHdrs({ etag: '"vc1"' }), json: async () => { throw new Error('no json on 304'); } };
    }
    return {
      ok: true, status: 200,
      headers: __mkHdrs({ etag: '"vc1"', 'x-uncompressed-bytes': '120' }),
      json: async () => ({ swarm: { swarm_id: 'sw-cold', board_seq: 1 } }),
    };
  }
  if (u === '/api/swarms/sw-304-empty') {
    return { ok: false, status: 304, headers: __mkHdrs({}), json: async () => { throw new Error('no json on 304'); } };
  }
  if (u === '/api/swarms/sw-fallback') {
    return { ok: true, status: 200, headers: __mkHdrs({ etag: '"fb1"' }), json: async () => ({ ok: true, fallback: true }) };
  }
  return { ok: true, status: 200, headers: __mkHdrs({}), json: async () => ({}) };
};
`
	body := `
runPromise((async () => {
  const N = window.__nectere;
  const sw = self.__nectereSharedWorker;
  const flush = async (n = 8) => { for (let i = 0; i < n; i += 1) await Promise.resolve(); };
  assert(sw && typeof self.onconnect === 'function', 'shared-worker installed onconnect');
  assert(__selfConnectListenerCalls === 0, 'shared-worker must not register duplicate addEventListener(connect)');

  // 1. Initial fetch through SharedWorker caches "v1"; duplicate onConnect on same port is ignored.
  const r1 = await N.api.fetch('/api/swarms/sw-1', { etag: true });
  assert(__workers.length === 1, '02_api.js lazily instantiated SharedWorker');
  const pair = __workers[0]._pair;
  self.onconnect({ ports: [pair.worker] });
  assert(sw.getStats().ports === 1, 'duplicate onConnect on same port is idempotent');
  assert(!r1._notModified && r1.swarm?.board_seq === 1, 'initial fetch returned v1 payload');
  assert(N.api.getApproxBytes(r1) === 600, 'initial fetch recorded X-Uncompressed-Bytes * 3');

  // Matching ETag returns _notModified: true with sameAsClient: true and omits data over MessagePort.
  const r1Again = await N.api.fetch('/api/swarms/sw-1', { etag: true });
  assert(r1Again._notModified === true && r1Again.data === r1, 'matching ETag returns _notModified with cached object');
  const lastMatchMsg = pair.workerToClient.filter((m) => m.type === 'fetch_result').slice(-1)[0];
  assert(lastMatchMsg?.sameAsClient === true && lastMatchMsg.data === undefined, 'sameAsClient skips cloning payload body');

  // Seed detail cache at board_seq 1 to verify stale-client 304 still triggers noteSwarmBoardSeq.
  await N.api.fetchSwarmTaskDetail('sw-1', 't1');
  await N.api.fetchSwarmTaskDetail('sw-1', 't1');
  assert(__task1Fetches === 1, 'detailCache served second task detail read');

  // 2. Stale client ("v1") vs fresh worker ("v2") when server returns 304 for "v2".
  __sw1Ver = 2;
  const otherPair = __makePortPair();
  self.onconnect({ ports: [otherPair.worker] });
  otherPair.client.postMessage({ type: 'fetch', reqId: 99, url: '/api/swarms/sw-1', etag: true });
  await flush(12);
  assert(otherPair.workerToClient.some((m) => m.type === 'fetch_result' && m.reqId === 99 && m.etag === '"v2"'),
    'second port populated worker cache with v2');

  __httpLog.length = 0;
  const r2 = await N.api.fetch('/api/swarms/sw-1', { etag: true });
  assert(__httpLog.length === 1 && __httpLog[0].inm === '"v2"', 'worker revalidated using its own v2 ETag');
  assert(!r2._notModified, 'stale client must NOT receive _notModified when worker returns newer v2 payload');
  assert(r2.swarm?.board_seq === 2 && r2.swarm?.title === 'rev-2', 'stale client received fresh v2 payload');
  assert(N.api.getApproxBytes(r2) === 600, 'fresh v2 payload updated approxBytes');
  await N.api.fetchSwarmTaskDetail('sw-1', 't1');
  assert(__task1Fetches === 2, 'fresh v2 via worker 304 ran noteSwarmBoardSeq and invalidated stale detailCache');

  const r2Again = await N.api.fetch('/api/swarms/sw-1', { etag: true });
  assert(r2Again._notModified === true && r2Again.data === r2, 'subsequent fetch matches updated v2 ETag');

  // 3. Cold client (no local cachedEntry) while worker holds "vc1" and server returns 304.
  otherPair.client.postMessage({ type: 'fetch', reqId: 100, url: '/api/swarms/sw-cold', etag: true });
  await flush(12);
  const rc = await N.api.fetch('/api/swarms/sw-cold', { etag: true });
  assert(!rc._notModified && rc.swarm?.swarm_id === 'sw-cold', 'cold client received payload on worker 304');

  // 4. Worker cache eviction + server 200 matching client ETag "v2" returns sameAsClient without cloning body.
  sw.clearCache();
  const prevResCount = pair.workerToClient.filter((m) => m.type === 'fetch_result').length;
  const r2AfterEvict = await N.api.fetch('/api/swarms/sw-1', { etag: true });
  assert(r2AfterEvict._notModified === true && r2AfterEvict.data === r2, '200 matching client ETag returns _notModified');
  const evictMsg = pair.workerToClient.filter((m) => m.type === 'fetch_result')[prevResCount];
  assert(evictMsg?.sameAsClient === true && evictMsg.data === undefined, '200 matching client ETag omits payload over port');

  // 5. Unexpected 304 without worker cached entry returns data: null (not {}).
  const rEmpty304 = await N.api.fetch('/api/swarms/sw-304-empty', { etag: true });
  assert(rEmpty304._notModified === true && rEmpty304.data === null, 'uncached worker 304 returns null data');

  // 6. Explicit caller If-None-Match bypasses SharedWorker singleflight.
  const workerFetchMsgsBefore = pair.clientToWorker.filter((m) => m.type === 'fetch').length;
  __httpLog.length = 0;
  const rCustom = await N.api.fetch('/api/swarms/sw-1', { etag: true, headers: { 'If-None-Match': '"custom-caller"' } });
  const workerFetchMsgsAfter = pair.clientToWorker.filter((m) => m.type === 'fetch').length;
  assert(workerFetchMsgsAfter === workerFetchMsgsBefore, 'explicit If-None-Match bypassed SharedWorker');
  assert(__httpLog.length === 1 && __httpLog[0].inm === '"custom-caller"', 'explicit If-None-Match sent directly to fetch');
  assert(rCustom.swarm?.board_seq === 2, 'explicit If-None-Match returned response');

  // 7. SSE bridge: occluded start -> visible resume uses SharedWorker, filters events, and falls back to BC on worker error.
  const received = [];
  document.documentElement.setAttribute('data-host-occluded', '1');
  const stream = N.api.createEventStream({
    onEvent: (ev, p) => received.push({ ev, p }),
    onStatus: () => {},
    getStreamFilter: () => ({ swarmIds: ['sw-1'], ws: '/repo', includeNew: false }),
  });
  stream.start();
  await flush(6);
  assert(__bcInstances.length === 0 && !__sseEmit, 'occluded start opens neither BC nor SSE');
  document.documentElement.removeAttribute('data-host-occluded');
  stream.resume();
  await flush(16);
  assert(__bcInstances.length === 0 && Boolean(__sseEmit), 'resume after occluded start connects SSE through SharedWorker');

  const rawSse = 'event: swarm\ndata: {"swarm_id":"sw-other"}\n\nevent: swarm\ndata: {"swarm_id":"sw-1"}\n\n';
  const sseBytes = new Uint8Array(rawSse.length);
  for (let i = 0; i < rawSse.length; i += 1) sseBytes[i] = rawSse.charCodeAt(i);
  const emit = __sseEmit;
  __sseEmit = null;
  emit({ value: sseBytes, done: false });
  await flush(16);
  assert(received.length === 1 && received[0].p.swarm_id === 'sw-1', 'worker delivered only matching SSE event');

  // Post-connect SharedWorker error triggers transparent BroadcastChannel + direct fetch fallback.
  __workers[0].onerror(new Error('worker crashed'));
  await flush(8);
  assert(__bcInstances.length === 1 && __bcInstances[0].closed === false, 'post-connect worker error fell back to BroadcastChannel');
  const fb = await N.api.fetch('/api/swarms/sw-fallback', { etag: true });
  assert(fb.fallback === true, 'after worker error, api() falls back to direct fetch');
  stream.stop();
  otherPair.client.postMessage({ type: 'bye' });
  await flush(4);
})());
`
	runJSHarness(t, "api_shared_worker_client_bridge",
		appJSFixtureAssets("assets/shared-worker.js", "store", "format", "api"),
		false, prelude, body)
}

func TestStoreScale_BootOcclusionDeferredShedAndDialogCleanup(t *testing.T) {
	prelude := storeScaleTestPrelude + `
const __htmlEl = makeEl('__html', '');
globalThis.document.documentElement = __htmlEl;
const __winListeners = {};
globalThis.window.addEventListener = (ev, fn) => { (__winListeners[ev] = __winListeners[ev] || []).push(fn); };
globalThis.window.dispatchEvent = (ev) => { for (const fn of (__winListeners[ev.type] || [])) fn(ev); };
const __timeouts = [];
let __nextTid = 1;
globalThis.setTimeout = (fn, ms) => { const id = __nextTid++; __timeouts.push({ id, fn, ms, cleared: false }); return id; };
globalThis.clearTimeout = (id) => { const t = __timeouts.find((x) => x.id === id); if (t) t.cleared = true; };
const __intervals = [];
globalThis.setInterval = (fn, ms) => { const id = __nextTid++; __intervals.push({ id, fn, ms }); return id; };
globalThis.clearInterval = () => {};
let __rafCalls = 0;
const __rafQueue = [];
globalThis.requestAnimationFrame = (fn) => { __rafCalls += 1; __rafQueue.push(fn); return __rafCalls; };
globalThis.cancelAnimationFrame = () => {};
globalThis.fetch = async () => ({ ok: true, status: 200, headers: { get: () => 'application/json' }, json: async () => ({ ls_connected: true, models: [], swarms: [] }) });
`
	// Install stubs via js: snippet BEFORE 07_boot.js executes.
	bootStub := `js:
(function() {
  const N = window.__nectere;
  window.__bootStats = { coldPrune: 0, outcomeClosed: 0, overlayClosed: [], pauses: 0, resumes: 0, refreshes: 0, reflows: 0, trims: 0 };
  N.ui = {
    bindStoreSubscriptions: () => {}, bindConfirmDialog: () => {}, bindPopovers: () => {},
    bindEscapeHandler: () => {}, bindPrefsControls: () => {}, closeAllPopovers: () => {},
    syncSheetBodyPadding: () => {}, updateFreshnessUI: () => {}, renderFederationMesh: () => {},
    syncConnectionBanner: () => {}, applyUIScaleDOM: () => {}, syncUIScaleButtons: () => {},
    syncGraphBgTextureUI: () => {},
  };
  N.swarm = {
    bindEvents: () => {},
    refresh: () => { window.__bootStats.refreshes += 1; return Promise.resolve(); },
    refreshUsage: () => {}, renderSwitcherList: () => {}, renderMembers: () => {},
    renderSubTab: () => {}, runVerify: () => {}, refreshBlackboard: () => {},
    closeInspector: () => false, closeDetails: () => false,
    reflow: () => { window.__bootStats.reflows += 1; },
    onColdCachePrune: () => { window.__bootStats.coldPrune += 1; },
    onOutcomeClosed: () => { window.__bootStats.outcomeClosed += 1; },
    onOverlayClosed: (id) => { window.__bootStats.overlayClosed.push(id); },
    resetDetailWindows: () => {},
  };
  N.api.createEventStream = () => ({
    start: () => {}, stop: () => {}, nudge: () => {}, setFilter: () => {},
    pause: () => { window.__bootStats.pauses += 1; },
    resume: () => { window.__bootStats.resumes += 1; },
  });
  const origTrim = N.api.trimCaches;
  N.api.trimCaches = () => { window.__bootStats.trims += 1; origTrim(); };
  ['plan-detail', 'sw-outcome'].forEach((id) => {
    const el = document.getElementById(id);
    const ls = {};
    el.addEventListener = (ev, fn) => { (ls[ev] = ls[ev] || []).push(fn); };
    el.dispatchEvent = (ev) => { for (const fn of (ls[ev.type] || [])) fn(ev); };
  });
})();
`
	bootTestBody := `
runPromise((async () => {
  const N = window.__nectere;
  const st = window.__bootStats;

  // Seed store caches so we can verify 15s deferred cold-cache shed.
  N.store.dispatch(N.actions.swarmSelected('sw-active'));
  N.store.dispatch(N.actions.swarmDetailLoaded({ swarm_id: 'sw-active', board_seq: 1, members: {}, tasks: {} }, []));
  N.store.dispatch(N.actions.swarmDetailLoaded({ swarm_id: 'sw-cold', board_seq: 1, members: {}, tasks: {} }, []));
  N.store.dispatch(N.actions.boardLoaded('sw-active', [{ seq: 1, text: 'hi' }], 1));
  N.store.dispatch(N.actions.proofsLoaded('sw-active', { all_verified: true, items: [] }));

  // 1. Trigger host occlusion via data-host-occluded="1" + nectere:host-visibility.
  const timersBeforeOcclude = __timeouts.length;
  document.documentElement.setAttribute('data-host-occluded', '1');
  window.dispatchEvent({ type: 'nectere:host-visibility', detail: { occluded: true } });
  assert(st.pauses === 1, 'host occlusion pauses eventStream');

  // 2. All 3 setInterval loops must no-op while host-occluded.
  const prevRefreshes = st.refreshes;
  for (const iv of __intervals) iv.fn();
  assert(st.refreshes === prevRefreshes, 'setInterval loops must skip refresh while occluded');

  // 3. 15s deferred cold-cache shed fires COLD_CACHES_PRUNED + trimCaches + onColdCachePrune.
  const shedTimer = __timeouts.slice(timersBeforeOcclude).find((t) => !t.cleared && t.ms === 15000);
  assert(Boolean(shedTimer), 'expected 15000ms deferred cold-cache shed timer');
  shedTimer.fn();
  assert(Object.keys(N.store.getState().active.byId).join(',') === 'sw-active', 'cold shed pruned sw-cold');
  assert(Object.keys(N.store.getState().boardBySwarm).length === 0, 'cold shed cleared boardBySwarm');
  assert(st.trims >= 1 && st.coldPrune === 1, 'cold shed invoked trimCaches & onColdCachePrune');

  // 4. Un-occluding cancels any pending shed timer and resumes stream.
  document.documentElement.removeAttribute('data-host-occluded');
  window.dispatchEvent({ type: 'nectere:host-visibility', detail: { occluded: false } });
  assert(st.resumes === 1, 'host visible resumes eventStream');

  // 5. window.resize rAF is deduplicated across burst events.
  __rafCalls = 0;
  __rafQueue.length = 0;
  st.reflows = 0;
  for (let i = 0; i < 5; i += 1) window.dispatchEvent({ type: 'resize' });
  assert(__rafCalls === 1, '5 resize events must coalesce into 1 rAF, got ' + __rafCalls);
  __rafQueue[0]();
  assert(st.reflows === 1, 'coalesced resize rAF ran reflow once');

  // 6. #plan-detail and #sw-outcome close events clear proofs and outcome.
  N.store.dispatch(N.actions.proofsLoaded('sw-active', { all_verified: true, items: [{ id: 'p1' }] }));
  const pd = document.getElementById('plan-detail');
  pd.open = false;
  pd.dispatchEvent({ type: 'close' });
  assert(!N.store.getState().proofsBySwarm['sw-active'], '#plan-detail close cleared proofsBySwarm');
  assert(st.overlayClosed.includes('plan-detail'), '#plan-detail close invoked onOverlayClosed');

  const out = document.getElementById('sw-outcome');
  out.open = false;
  out.dispatchEvent({ type: 'close' });
  assert(st.outcomeClosed === 1, '#sw-outcome close invoked onOutcomeClosed');
})());
`
	runJSHarness(t, "store_scale_boot_occlusion_shed_and_cleanup",
		appJSFixtureAssets("store", "format", "api", bootStub, "assets/js/07_boot.js"),
		false, prelude, bootTestBody)
}
