package server

import "testing"

func TestDecisionCardsUI_FivePlusSixtyAccessibleAndVisibilityBoundaries(t *testing.T) {
	prelude := `
function makeClassList(initial) {
  const set = new Set(String(initial || '').split(/\s+/).filter(Boolean));
  return {
    add: (...c) => c.forEach((x) => set.add(x)),
    remove: (...c) => c.forEach((x) => set.delete(x)),
    toggle: (c, f) => {
      if (f === undefined) { if (set.has(c)) { set.delete(c); return false; } set.add(c); return true; }
      if (f) set.add(c); else set.delete(c);
      return Boolean(f);
    },
    contains: (c) => set.has(c),
    toString: () => Array.from(set).join(' '),
  };
}

function makeFakeNode(tagName, isSvg) {
  const attrs = {};
  const listeners = {};
  let ownText = '';
  const node = {
    tagName: String(tagName || '').toLowerCase(),
    isSvg: Boolean(isSvg),
    children: [],
    parentNode: null,
    ownerDocument: null,
    dataset: {},
    style: {},
    hidden: false,
    listeners,
    addEventListener(ev, fn) { (listeners[ev] = listeners[ev] || []).push(fn); },
    setAttribute(k, v) {
      const sv = String(v);
      attrs[k] = sv;
      if (k === 'id') node.id = sv;
      if (k === 'class') node.classList = makeClassList(sv);
      if (k === 'hidden') node.hidden = true;
    },
    getAttribute(k) { return Object.prototype.hasOwnProperty.call(attrs, k) ? attrs[k] : null; },
    removeAttribute(k) { delete attrs[k]; if (k === 'hidden') node.hidden = false; },
    append(...items) {
      for (const item of items) {
        if (item === null || item === undefined) continue;
        item.parentNode = node;
        node.children.push(item);
      }
    },
    appendChild(item) { node.append(item); return item; },
    removeChild(item) {
      const i = node.children.indexOf(item);
      if (i >= 0) { node.children.splice(i, 1); item.parentNode = null; }
      return item;
    },
    replaceChildren(...items) {
      node.children.forEach((c) => { c.parentNode = null; });
      node.children = [];
      node.append(...items);
    },
    click() {
      const ev = { target: node, stopPropagation() {}, preventDefault() {} };
      (listeners.click || []).slice().forEach((fn) => fn(ev));
      if (typeof node.onclick === 'function') node.onclick(ev);
    },
    dispatchEvent(ev) {
      const type = ev && ev.type ? ev.type : '';
      let cur = node;
      while (cur) {
        (cur.listeners[type] || []).slice().forEach((fn) => fn(ev));
        cur = cur.parentNode;
      }
    },
    focus() { if (node.ownerDocument) node.ownerDocument.activeElement = node; },
  };
  node.classList = makeClassList('');
  Object.defineProperty(node, 'className', {
    get: () => node.classList.toString(),
    set: (v) => { node.classList = makeClassList(v); attrs['class'] = node.className; },
  });
  Object.defineProperty(node, 'firstChild', { get: () => node.children[0] || null });
  Object.defineProperty(node, 'textContent', {
    get: () => ownText + node.children.map((c) => c.textContent).join(' '),
    set: (v) => { ownText = String(v ?? ''); node.children = []; },
  });
  return node;
}

function walkTree(root, pred, out = []) {
  if (!root) return out;
  if (pred(root)) out.push(root);
  for (const ch of (root.children || [])) walkTree(ch, pred, out);
  return out;
}

const fakeDoc = {
  activeElement: null,
  createElement(tag) {
    const n = makeFakeNode(tag, false);
    n.ownerDocument = fakeDoc;
    return n;
  },
  createElementNS(ns, tag) {
    const n = makeFakeNode(tag, ns && ns.includes('svg'));
    n.ownerDocument = fakeDoc;
    return n;
  },
};
globalThis.setTimeout ??= (fn) => { Promise.resolve().then(fn); return 1; };
globalThis.clearTimeout ??= () => {};
globalThis.document = fakeDoc;
`

	body := `
runPromise((async () => {
  const dc = window.__nectere && window.__nectere.decisionCards;
  assert(dc && typeof dc.render === 'function' && typeof dc.create === 'function', 'decisionCards API exported');

  // 1. Render 5+60 fixture and verify counts, 8 checks, chart SVG + accessible summary, read-only badge.
  const box = fakeDoc.createElement('div');
  const p560 = dc.exampleFivePlusSixty();
  const ctrl = dc.render(box, p560);
  const text = box.textContent;
  for (const want of [
    'Turn Decision Cards',
    'READ-ONLY',
    'NO WAKES',
    '5 active',
    '60 additional openings',
    '0 starts pending',
    '24 ready',
    '6 reviews',
    'target 30',
    '35 additional openings remain idle',
    'Pending dispatch receipts',
    '5 blockers',
    'Active / Pending / Draining vs Useful Ready Work',
    'Workforce: act',
    'Graph: keep',
    'Progress: keep',
    'Resources: keep',
    'Models: keep',
    'Verification: act',
    'Cooperation: keep',
    'Completion: keep',
    '0.0 task-s (exact zero)',
  ]) {
    assert(text.includes(want), 'missing 5+60 rendered text: ' + want + '\nGOT: ' + text);
  }

  const svgs = walkTree(box, (n) => n.tagName === 'svg');
  assert(svgs.length === 1 && svgs[0].getAttribute('aria-hidden') === 'true', 'chart svg marked aria-hidden=true');
  assert(walkTree(svgs[0], (n) => n.tagName === 'rect').length >= 1, 'chart has capacity rect bars');
  assert(walkTree(svgs[0], (n) => n.tagName === 'polyline').length === 2, 'chart has ready_work and target polylines');
  const figs = walkTree(box, (n) => n.tagName === 'figcaption');
  assert(figs.length === 1 && figs[0].textContent.includes('24 useful ready work'), 'chart figcaption matches counts');

  // Accessibility: every button has type=button, aria-controls matches detail id, Escape collapses & restores focus.
  const allButtons = walkTree(box, (n) => n.tagName === 'button');
  assert(allButtons.length >= 3, 'expected filter + turn toggle buttons');
  assert(allButtons.every((b) => b.getAttribute('type') === 'button'), 'every button has type=button');
  const toggleBtn = allButtons.find((b) => b.getAttribute('data-decision-id') === 'dec-5p60-1b');
  assert(toggleBtn && toggleBtn.textContent.includes('Turn #147') && toggleBtn.getAttribute('aria-expanded') === 'false', 'toggle starts collapsed with turn ID');
  const detailRegionId = toggleBtn.getAttribute('aria-controls');
  assert(detailRegionId, 'toggle declares aria-controls');
  const preExpandRegion = walkTree(box, (n) => n.getAttribute('id') === detailRegionId)[0];
  assert(preExpandRegion && preExpandRegion.hidden === true, 'detail panel starts hidden');

  // Click toggle -> expands inline card details; press Escape -> collapses and returns focus to new toggle button.
  toggleBtn.click();
  const toggleAfterExpand = walkTree(box, (n) => n.tagName === 'button' && n.getAttribute('data-decision-id') === 'dec-5p60-1b')[0];
  assert(toggleAfterExpand.getAttribute('aria-expanded') === 'true', 'expanded toggle sets aria-expanded=true');
  const expandedPanel = walkTree(box, (n) => n.getAttribute('id') === detailRegionId)[0];
  assert(expandedPanel && !expandedPanel.hidden && expandedPanel.textContent.includes('waiting_dependency'), 'expanded panel reveals blockers and 8-check detail');

  const sectionNode = box.children[0];
  sectionNode.dispatchEvent({ type: 'keydown', key: 'Escape' });
  const toggleAfterEsc = walkTree(box, (n) => n.tagName === 'button' && n.getAttribute('data-decision-id') === 'dec-5p60-1b')[0];
  assert(toggleAfterEsc.getAttribute('aria-expanded') === 'false', 'Escape collapses expanded turn');
  assert(fakeDoc.activeElement === toggleAfterEsc, 'Escape restores focus to card toggle button');
  const liveNode = walkTree(box, (n) => n.getAttribute('role') === 'status')[0];
  assert(liveNode && liveNode.getAttribute('aria-live') === 'polite' && liveNode.textContent.includes('Collapsed turn dec-5p60-1b'), 'polite live region announces collapse');

  // 2. Lazy detail hydration + strict forecast separation + unknown usage + bounded LRU cache (>24).
  const readCalls = [];
  let failPreCommit = false;
  let failPostCommit = false;
  const detailBox = fakeDoc.createElement('div');
  let detailSeqVersion = 147;
  const detailCtrl = dc.create(detailBox, {
    swarmId: 'swarm-detail',
    fetchOverview: async ({ swarmId, sinceSeq }) => {
      readCalls.push({ kind: 'overview', method: 'GET', swarmId, sinceSeq });
      return dc.exampleFivePlusSixty();
    },
    fetchDetail: async (decisionId, swarmId) => {
      readCalls.push({ kind: 'detail', method: 'GET', decisionId, swarmId });
      const base = dc.exampleFivePlusSixty().cards[0];
      const v = detailSeqVersion;
      const isUpdated = v > 147;
      return {
        schema_version: dc.SCHEMA_VERSION,
        read_only: true,
        swarm_cohort: 'cohort-demo',
        revision: v,
        actions_truncated: false,
        detail: {
          seq: v,
          evaluated_at: base.evaluated_at,
          card: { ...base.card, decision_id: decisionId },
          dispositions: base.card.dispositions,
          actions: [{ action_id: 'act-1', kind: 'expand', dimension: 'workforce', authority_mode: 'auto_apply', reason: 'ok', status: isUpdated ? 'applied' : 'pending', summary: 'spawn 19 workers', receipt_ref: isUpdated ? 'rcpt-v' + v : 'rcpt-101' }],
          outcomes: isUpdated ? [
            {
              outcome_id: 'out-real-v' + v,
              status: 'verified_progress',
              policy_version: 'cogitamus-v5',
              workload_class: 'test',
              verified_progress: { accepted_outputs: 3, verified_checkpoints: 2, unlocked_dependencies: 4 },
              observed_usage: { known: true, peak_cpu_milli: 1200, peak_memory_mib: 512 },
              forecast_separated: true,
            },
          ] : [
            {
              outcome_id: 'out-real-1',
              status: 'verified_progress',
              policy_version: 'cogitamus-v5',
              workload_class: 'test',
              verified_progress: { accepted_outputs: 2, verified_checkpoints: 1, unlocked_dependencies: 3 },
              observed_usage: { known: false },
              forecast_separated: true,
            },
            {
              outcome_id: 'forecast-leak-1',
              status: 'verified_progress',
              policy_version: 'cogitamus-v5',
              verified_progress: { accepted_outputs: 99 },
              forecast_separated: false,
            },
            {
              outcome_id: 'forecast-leak-2',
              is_forecast: true,
              forecast_ref: 'pred-99',
              forecast_separated: true,
              verified_progress: { accepted_outputs: 88 },
            },
          ],
          why_not_expanded: '35 openings idle safely',
          rendered_text: 'COGITAMUS Turn 147',
        },
      };
    },
    _testHooks: {
      beforeCommit: () => { if (failPreCommit) throw new Error('pre-visibility abort'); },
      afterCommitBeforeDOM: () => { if (failPostCommit) throw new Error('post-visibility abort'); },
    },
  });

  await detailCtrl.refresh({ full: true });
  detailCtrl.selectTurn('dec-5p60-1b');
  await new Promise((r) => setTimeout(r, 0));
  const dt = detailBox.textContent;
  assert(dt.includes('out-real-1') && dt.includes('Usage unknown') && dt.includes('2 forecast / predicted entries strictly excluded'), 'real observed outcome rendered and predicted ones excluded');
  assert(!dt.includes('forecast-leak-1') && !dt.includes('forecast-leak-2'), 'predicted outcomes never rendered as observations');
  assert(readCalls.every((c) => c.method === 'GET'), 'all widget requests are read-only GET');
  // Re-expanding the same turn at identical card.seq reuses detailCache cleanly (no extra fetch).
  const prevFetchCount = readCalls.length;
  detailCtrl.selectTurn('');
  detailCtrl.selectTurn('dec-5p60-1b');
  assert(readCalls.length === prevFetchCount, 'detailCache avoids redundant fetch at unchanged seq');

  // 2b. When card.seq advances in place (pending actions -> observed outcome), detailCache invalidates BOTH while collapsed and while expanded.
  detailCtrl.selectTurn('');
  detailSeqVersion = 148;
  const upd148 = dc.exampleFivePlusSixty();
  upd148.revision = 148;
  upd148.since_seq = 147;
  upd148.cards[0].seq = 148;
  upd148.cards[0].outcome_summary = 'observed 1 verified progress outcome(s)';
  detailCtrl.stage(upd148);
  detailCtrl.selectTurn('dec-5p60-1b');
  await new Promise((r) => setTimeout(r, 0));
  assert(readCalls.length === prevFetchCount + 1, 'collapsed turn re-fetches updated detail when card.seq advances');
  assert(detailBox.textContent.includes('out-real-v148') && detailBox.textContent.includes('expand · applied'), 'expanded panel reflects refreshed action & outcome at seq 148');

  // While currently expanded, advancing card.seq to 149 immediately invalidates & re-hydrates live DOM.
  detailSeqVersion = 149;
  const upd149 = dc.exampleFivePlusSixty();
  upd149.revision = 149;
  upd149.since_seq = 148;
  upd149.cards[0].seq = 149;
  upd149.cards[0].outcome_summary = 'observed 2 verified progress outcome(s)';
  detailCtrl.stage(upd149);
  await new Promise((r) => setTimeout(r, 0));
  assert(readCalls.length === prevFetchCount + 2, 'live expanded turn immediately re-hydrates when card.seq advances');
  assert(detailBox.textContent.includes('out-real-v149'), 'open panel renders live outcome v149');
  detailSeqVersion = 147;

  // 3. Unknown vs Zero vs Unavailable + Runtime coverage gaps.
  detailCtrl.stage({
    schema_version: dc.SCHEMA_VERSION,
    available: false,
    unavailable_reason: 'turnloop_disabled',
    read_only: true,
    cards: [],
    timeline: [],
    coverage_gaps: [
      { runtime: 'codex', role: 'worker', coverage_gap: true, gap_reason: 'missing_hooks', missing_boundaries: ['pre_tool'], observed_turns: 4, evaluated_all_eight: 0 },
      { runtime: 'antigravity', role: 'coordinator', coverage_gap: false, observed_turns: 4, evaluated_all_eight: 4 },
    ],
  }, { replace: true });
  assert(detailBox.textContent.includes('Native Turn Loop Unavailable') && detailBox.textContent.includes('Unknown') && detailBox.textContent.includes('codex/worker: gap'), 'unavailable state distinct from 0 turns');

  detailCtrl.stage({
    schema_version: dc.SCHEMA_VERSION,
    available: true,
    read_only: true,
    missed_parallelism: { total_missed_task_seconds: null, known_interval_count: 0, unknown_interval_count: 2, unknown_interval_seconds: 9.5, has_unknown_gaps: true },
    cards: [{
      seq: 200,
      decision_id: 'dec-unk-check',
      turn_sequence: 200,
      phase: 'post_turn',
      policy_version: 'cogitamus-v5',
      card: {
        decision_id: 'dec-unk-check',
        turn_sequence: 200,
        phase: 'post_turn',
        policy_version: 'cogitamus-v5',
        workforce: { active: 1, starting: 0, draining: 0, additional_openings: 4, max_member_slots: 5 },
        outcome_summary: 'Resources unknown',
        dispositions: {
          workforce: { dimension: 'workforce', status: 'keep', reason: 'no_change', summary: 'steady' },
          graph: { dimension: 'graph', status: 'keep', reason: 'no_change', summary: 'steady' },
          progress: { dimension: 'progress', status: 'keep', reason: 'ok', summary: 'steady' },
          resources: { dimension: 'resources', status: 'unknown', reason: 'missing_evidence', summary: 'telemetry unknown' },
          models: { dimension: 'models', status: 'keep', reason: 'no_change', summary: 'steady' },
          verification: { dimension: 'verification', status: 'keep', reason: 'no_change', summary: 'steady' },
          cooperation: { dimension: 'cooperation', status: 'keep', reason: 'no_change', summary: 'steady' },
          completion: { dimension: 'completion', status: 'keep', reason: 'no_change', summary: 'steady' },
        },
      },
    }],
  }, { replace: true });
  assert(detailBox.textContent.includes('Unknown (not zero)') && detailBox.textContent.includes('2 unknown gaps') && detailBox.textContent.includes('unknown check'), 'unknown interval and unknown disposition distinguished cleanly');

  // Filter toggle ("Unknown / Blocked") retains only attention turns, then restore All turns.
  const attnBtn = walkTree(detailBox, (n) => n.tagName === 'button' && n.textContent.startsWith('Unknown / Blocked'))[0];
  attnBtn.click();
  assert(walkTree(detailBox, (n) => n.tagName === 'button' && n.getAttribute('aria-pressed') === 'true' && n.textContent.startsWith('Unknown / Blocked')).length === 1, 'filter button aria-pressed updates');
  walkTree(detailBox, (n) => n.tagName === 'button' && n.textContent.startsWith('All turns'))[0].click();

  // 4. Redaction defense-in-depth & forbidden payload rejection.
  const stageClean = detailCtrl.stage({
    schema_version: dc.SCHEMA_VERSION,
    available: true,
    read_only: true,
    cards: [{
      seq: 201,
      decision_id: 'dec-sanitize-me',
      turn_sequence: 201,
      phase: 'post_turn',
      policy_version: 'cogitamus-v5',
      card: {
        decision_id: 'dec-sanitize-me',
        turn_sequence: 201,
        phase: 'post_turn',
        policy_version: 'cogitamus-v5',
        workforce: { active: 2, starting: 0, draining: 0, additional_openings: 1, max_member_slots: 3 },
        outcome_summary: 'user alice@example.com path /home/user/key win C:\\Users\\example\\k swm-20261220-abc123 conv:priv-1 Bearer tok123456789 550e8400-e29b-41d4-a716-446655440000',
        unused_slots_explanation: 'prompt: secret prompt payload',
        dispositions: dc.exampleFivePlusSixty().cards[0].card.dispositions,
      },
    }],
  }, { replace: true });
  assert(stageClean.committed === true, 'dirty string payload sanitized instead of crashing');
  const sanText = detailBox.textContent;
  for (const leak of ['alice@example.com', '/home/user', 'C:\\Users', 'swm-20261220', 'conv:priv-1', 'tok123456789', '550e8400', 'secret prompt']) {
    assert(!sanText.includes(leak), 'client redaction failed to strip: ' + leak);
  }
  const rejNonReadOnly = detailCtrl.stage({ schema_version: dc.SCHEMA_VERSION, read_only: false, cards: [] });
  assert(!rejNonReadOnly.committed && detailCtrl.getState().committed.cards[0].decision_id === 'dec-sanitize-me', 'pre-visibility validation rejects non-read-only payload while preserving committed state');
  const rejPrivateKey = detailCtrl.stage({ schema_version: dc.SCHEMA_VERSION, read_only: true, prompt: 'hidden', cards: [] });
  assert(!rejPrivateKey.committed && detailCtrl.getState().committed.cards[0].decision_id === 'dec-sanitize-me', 'forbidden private key rejected before visibility');

  // 5. Bounded history (>64 cards) + 20-item pagination (Show more / Show fewer).
  const batch70 = [];
  for (let i = 1; i <= 70; i++) {
    const base = dc.exampleFivePlusSixty().cards[0];
    batch70.push({
      seq: i,
      decision_id: 'dec-hist-' + String(i).padStart(3, '0'),
      turn_sequence: i,
      phase: 'post_turn',
      policy_version: 'cogitamus-v5',
      card: { ...base.card, decision_id: 'dec-hist-' + String(i).padStart(3, '0'), turn_sequence: i },
    });
  }
  const resBound = detailCtrl.stage({ schema_version: dc.SCHEMA_VERSION, available: true, read_only: true, revision: 70, cards: batch70 }, { replace: true });
  assert(resBound.committed && detailCtrl.getState().committed.cards.length === 64, 'client bounds history to 64 newest cards');
  assert(detailBox.textContent.includes('6 older turns evicted'), 'eviction banner visible');
  const renderedCards20 = walkTree(detailBox, (n) => n.tagName === 'article');
  assert(renderedCards20.length === 20, 'initial window renders 20 cards, got ' + renderedCards20.length);
  walkTree(detailBox, (n) => n.tagName === 'button' && n.textContent.startsWith('Show more'))[0].click();
  assert(walkTree(detailBox, (n) => n.tagName === 'article').length === 40, 'Show more reveals 40 cards');
  walkTree(detailBox, (n) => n.tagName === 'button' && n.textContent === 'Show fewer')[0].click();
  assert(walkTree(detailBox, (n) => n.tagName === 'article').length === 20, 'Show fewer returns to 20 cards');

  // Expand >24 distinct turns and confirm detailCache remains bounded at MAX_DETAIL_CACHE (24).
  for (let i = 70; i >= 44; i--) {
    detailCtrl.selectTurn('dec-hist-' + String(i).padStart(3, '0'));
    await new Promise((r) => setTimeout(r, 0));
  }
  assert(detailCtrl.getState().detailCacheSize === dc.MAX_DETAIL_CACHE, 'detail LRU bounded at 24, got ' + detailCtrl.getState().detailCacheSize);

  // 6. UI Visibility-Boundary Interruption Tests on BOTH sides:
  // Side A1 (pre-visibility): hook abort leaves prior committed & DOM intact.
  failPreCommit = true;
  const abortedPre = detailCtrl.stage(dc.exampleFivePlusSixty(), { replace: true });
  failPreCommit = false;
  assert(!abortedPre.committed && detailCtrl.getState().committed.revision === 70, 'pre-visibility abort leaves revision 70 untouched');

  // Side A2 (async scope preemption): switching swarm scope mid-refresh drops stale late payload.
  let resolveLateOverview;
  const lateBox = fakeDoc.createElement('div');
  const lateCtrl = dc.create(lateBox, {
    swarmId: 'swarm-a',
    fetchOverview: () => new Promise((r) => { resolveLateOverview = r; }),
  });
  const pendingRefresh = lateCtrl.refresh({ full: true });
  lateCtrl.setScope('swarm-b');
  resolveLateOverview(dc.exampleFivePlusSixty());
  const lateRes = await pendingRefresh;
  assert(!lateRes.committed && lateCtrl.getState().committed === null && lateCtrl.getState().swarmId === 'swarm-b', 'stale pre-visibility scope response dropped cleanly');
  lateCtrl.destroy();

  // Side B (post-visibility): duplicate revision delivery preserves selected card & avoids DOM duplication.
  detailCtrl.stage(dc.exampleFivePlusSixty(), { replace: true });
  detailCtrl.selectTurn('dec-5p60-1b');
  const dupRes = detailCtrl.stage(dc.exampleFivePlusSixty(), { replace: false });
  assert(dupRes.committed && dupRes.duplicate === true, 'duplicate delivery detected');
  assert(detailCtrl.getState().selectedDecisionId === 'dec-5p60-1b', 'selected turn preserved across duplicate delivery');
  assert(walkTree(detailBox, (n) => n.tagName === 'article').length === 1, 'no duplicate cards in DOM after idempotent refresh');

  let threwPost = false;
  failPostCommit = true;
  try { detailCtrl.stage(dc.exampleFivePlusSixty(), { replace: true }); } catch (_) { threwPost = true; }
  failPostCommit = false;
  assert(threwPost || detailCtrl.getState().committed.revision === 147, 'post-visibility hook error caught cleanly with consistent committed state');
  detailCtrl.stage(dc.exampleFivePlusSixty(), { replace: true });
  assert(walkTree(detailBox, (n) => n.tagName === 'article').length === 1, 'post-visibility recovery produces one consistent card');

  // 7. Clean clear on render(box, null) + destroy.
  dc.render(box, null);
  assert(box.children.length === 0, 'render(container, null) clears cleanly');
  detailCtrl.destroy();
})());
`

	runJSHarness(t, "decision-cards-ui", []string{"assets/js/05_decision_cards.js"}, false, prelude, body)
}
