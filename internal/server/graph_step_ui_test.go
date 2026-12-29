package server

import "testing"

func TestSwarmGraphStepCards_JSRuntime(t *testing.T) {
	body := `
const N = window.__nectere;
Object.assign(byIdMap, { 'swarm-svg': svgEl, 'swarm-graph-box': vpEl, 'swarm-graph-empty': emptyEl });
document.getElementById = id => byIdMap[id] || null;
setSurfaceDims(390, 620);
const opened = [];
N.api.openConversation = cid => { if (cid) opened.push(String(cid)); };
// Render live updates synchronously without waiting for the 180ms debounce.
const create = N.graph.createGraphController;
N.graph.createGraphController = opts => {
  const ctrl = create(opts);
  return { ...ctrl, update: payload => ctrl.update(payload, { immediate: true }) };
};
const sw = {
  swarm_id: 'plan', status: 'active', task_order: ['t1_api', 't2_test_api', 't3_wrap'],
  members: {
    builder: { name: 'builder', state: 'working', model_label: 'Claude Opus (High)', conversation_id: 'chat', last_step_summary: 'Editing api.go…' },
    gem: { name: 'gem', state: 'working', model_label: 'Gemini 3.1 Pro (Medium)', conversation_id: 'chat-gem' },
    oai: { name: 'oai', state: 'working', model_label: 'GPT-5 Codex', conversation_id: 'chat-oai' },
    unk: { name: 'unk', state: 'working', model_label: 'Zorblax 42', conversation_id: 'chat-unk' },
  },
  tasks: {
    t1_api: { name: 't1_api', purpose: 'Build the API. Keep v2 clients working.', status: 'active', assignee: 'builder' },
    t2_test_api: { name: 't2_test_api', purpose: 'Read the entire implementation and compatibility notes before starting the tests.', status: 'waiting_deps' },
    t3_wrap: { name: 't3_wrap', purpose: 'Wire orbital provider chits and live step pulse', status: 'active', assignee: 'gem' },
  },
};
N.state = {
  models: [{ label: 'Claude Opus (High)', quota_pct: 82 }],
  swarms: [sw], activeSwarm: sw, selectedSwarmId: 'plan', overviewMode: 'graph',
};
const render = () => N.swarm.renderSubTab('overview');
const step = id => svgEl.querySelector('[data-node-key="task:' + id + '"]');
render();
const card = step('t1_api');
assert(card.querySelector('.node-title').textContent === 'Build the API', 'short work summary keeps the original task key');
assert(card.querySelector('.node-sub').style.display !== 'none' && card.querySelector('.node-sub').textContent === 'Running', 'dense task card shows plain Running state on row 2');
assert(card.querySelector('.node-glyph').style.display === 'none', 'dense task card hides row-2 glyph in favor of row-2 state dot');
assert(card.querySelector('.node-activity-dot') !== null && card.querySelector('.node-activity-dot').getAttribute('fill') === '#c097ff', 'running task shows Aurora violet activity dot');
assert(card.querySelector('.node-activity-halo').classList.contains('is-pulsing'), 'running task pulses activity halo');
assert(card.querySelector('.node-meter-track') !== null && card.querySelector('.node-meter-fill').classList.contains('is-indeterminate'), 'running task shows indeterminate 4px execution meter');
assert(card.querySelector('.node-shelf') !== null && card.querySelector('.node-footer-line').style.display !== 'none', 'dense task card renders permanent darker shelf');
assert(card.querySelector('.node-worker-text').textContent === '@builder' && !card.querySelector('.node-worker-text').classList.contains('is-why'), 'row 3 shows monospace @worker when healthy');
const pill = card.querySelector('.node-model-pill');
assert(pill.children.length > 0 && card.getAttribute('data-has-model-badge') === 'true', 'model artwork is still mounted');
assert(pill.querySelector('.node-provider-chit')?.getAttribute('data-provider') === 'claude', 'Claude orbital corner pip mounted');
assert(pill.querySelector('.node-model-hit') !== null, 'model pill mounts transparent hover hit rect');
assert(card.querySelector('.node-hop').getAttribute('data-hop-conv') === 'chat', 'card still links to the model conversation');
assert(!card.querySelector('.node-sub').textContent.includes('Editing api.go') && !card.querySelector('.node-footer-tok').textContent.includes('Editing api.go'), 'live step chatter moved out of card rows');
assert(card.querySelector('.node-footer-tok').textContent === '' && card.querySelector('.node-footer-meta').textContent === '', 'shelf elapsed stays blank without timestamps and omits duplicated @worker');
assert(card.getAttribute('aria-label').includes('Active · @builder, Claude Opus (High)'), 'accessible state, worker and model');
assert(step('t2_test_api').querySelector('.node-title').textContent === 'Test API', 'long instructions stay in the tooltip');
assert(step('t2_test_api').querySelector('.node-sub').textContent === 'Queued', 'unassigned waiting task shows plain Queued state word');
assert(step('t2_test_api').querySelector('.node-meter-fill').classList.contains('is-empty'), 'queued task keeps execution meter empty');
assert(step('t2_test_api').querySelector('.node-footer-meta').textContent === '', 'no invented assignee or duplicate queued tag');
// Provider resolution: Gemini, OpenAI, and unknown (omits chit).
assert(step('t3_wrap').querySelector('.node-provider-chit')?.getAttribute('data-provider') === 'gemini', 'Gemini orbital corner pip mounted');
assert(N.fmt.resolveModelBadge(sw.members.oai, N.state.models).provider === 'openai', 'OpenAI provider detected');
assert(N.fmt.resolveModelBadge(sw.members.unk, N.state.models).provider === '', 'unknown provider omits chit');
const llamaBadge = N.fmt.resolveModelBadge('Llama 3', N.state.models);
assert(llamaBadge.provider === 'meta' && llamaBadge.kind === 'emblem' && llamaBadge.key === 'llama', 'Llama 3 resolves to meta llama emblem');
const memberGemHtml = N._swarmInternals.memberModelBadgeHtml(sw.members.gem, { allowCanvas: false });
const memberUnkHtml = N._swarmInternals.memberModelBadgeHtml(sw.members.unk, { allowCanvas: false });
assert(memberGemHtml.includes('class="provider-chit" data-provider="gemini"'), 'member badge HTML includes orbital provider pip');
assert(!memberUnkHtml.includes('provider-chit'), 'unknown member badge omits provider pip');
// Narrow width wraps longer task title across 2 <tspan> lines.
setSurfaceDims(220, 620);
N.swarm.renderSubTab('overview');
const wrapLines = step('t3_wrap').querySelectorAll('.node-title-line');
assert(wrapLines.length === 2, 'long concise task title wraps across 2 lines, got ' + wrapLines.length);
setSurfaceDims(390, 620);
render();
// Reported status switches dot to static gold review dot & updates footer activity text; token count belongs in hover tooltip.
sw.tasks.t1_api.status = 'reported';
N.state.swarmUsage = { breakdown: [{ label: '@builder', input_tokens: 123 }] };
render();
assert(step('t1_api').querySelector('.node-sub').textContent === 'In review', 'status updates plain row-2 state word');
assert(step('t1_api').querySelector('.node-meter-fill').classList.contains('is-full'), 'reported task shows full 4px execution meter');
assert(step('t1_api').querySelector('.node-activity-dot').getAttribute('fill') === '#ffcf4b', 'waiting/review task shows gold review dot');
assert(!step('t1_api').querySelector('.node-activity-halo').classList.contains('is-pulsing'), 'waiting/review dot is static');
// Whole-card 250 ms hover & keyboard focus open the two-line model sheet (44 px icon, name+version, effort+tokens, no quota/chat button) and light the chain without dimming.
{
  const origSetTimeout = globalThis.setTimeout;
  const origClearTimeout = globalThis.clearTimeout;
  let fakeNow = 1000, nextTid = 1;
  const timers = new Map();
  globalThis.setTimeout = (fn, ms) => { const id = nextTid++; timers.set(id, { fn, at: fakeNow + (Number(ms) || 0) }); return id; };
  globalThis.clearTimeout = (id) => { timers.delete(id); };
  const advanceClock = (ms) => {
    fakeNow += ms;
    for (const [id, ent] of [...timers.entries()]) {
      if (ent.at <= fakeNow) { timers.delete(id); ent.fn(); }
    }
  };
  const withSelClosest = (el) => ({
    closest(sel) {
      const parts = String(sel).split(',').map(s => s.trim()).filter(Boolean);
      for (let cur = el; cur; cur = cur.parentNode) {
        for (const p of parts) {
          if (p.startsWith('.') && cur.classList?.contains(p.slice(1))) return cur;
          const am = p.match(/^\[([^\]=]+)\]$/);
          if (am && cur.getAttribute?.(am[1]) !== null) return cur;
        }
      }
      return null;
    },
  });
  sw.tasks.t2_test_api.depends_on = ['t1_api'];
  sw.board_seq = (sw.board_seq || 0) + 1;
  N.state.models = [{ label: 'Claude Opus (High)', quota_pct: 82, version: '4.6' }];
  render();
  // Hovering card body waits 250 ms (moving within same card keeps timer intact).
  svgEl.dispatchEvent({ type: 'pointerover', pointerType: 'mouse', target: withSelClosest(step('t1_api').querySelector('.node-title')) });
  assert(svgEl.getAttribute('data-hovering') === null, 'hover never sets data-hovering for dimming');
  advanceClock(200);
  assert(!surfaceEl.querySelector('.graph-model-tooltip') || surfaceEl.querySelector('.graph-model-tooltip').getAttribute('data-open') === 'false', 'sheet stays closed before 250 ms');
  svgEl.dispatchEvent({ type: 'pointerover', pointerType: 'mouse', target: withSelClosest(step('t1_api').querySelector('.node-sub')) });
  advanceClock(60);
  const tipEl = surfaceEl.querySelector('.graph-model-tooltip');
  assert(tipEl && tipEl.getAttribute('data-open') === 'true', '250 ms whole-card hover opens model sheet');
  assert(tipEl.querySelector('.gmt-icon')?.getAttribute('width') === '44' && tipEl.querySelector('.gmt-icon')?.getAttribute('height') === '44', 'sheet renders 44x44 model icon');
  assert(tipEl.querySelector('.gmt-name')?.textContent === 'Claude Opus' && tipEl.querySelector('.gmt-ver')?.textContent === 'v4.6', 'sheet line 1 shows model name and mono version');
  assert(tipEl.querySelector('.gmt-effort-text')?.textContent === 'High' && tipEl.querySelector('.gmt-effort')?.getAttribute('aria-label') === 'Thinking: High' && tipEl.querySelector('.gmt-tokens')?.textContent === N.fmt.formatTokens(123) + ' tok', 'sheet line 2 shows thinking level and mono tokens');
  assert(!tipEl.querySelector('.gmt-chit') && !tipEl.querySelector('.gmt-meta') && !tipEl.querySelector('[data-tip-open-chat]'), 'provider chip, quota row, and chat button removed from sheet');
  assert(step('t2_test_api').classList.contains('is-chain'), 'downstream dependent card gets .is-chain on hover');
  assert(svgEl.querySelector('[data-edge-key="task:t1_api->task:t2_test_api:handoff"]').classList.contains('is-highlighted'), 'chain edge highlighted on hover');
  assert(!step('t3_wrap').classList.contains('is-dimmed'), 'unrelated sibling never gets .is-dimmed');
  // Hover-gap bridge: pointerleave schedules hide; entering sheet keeps it open; leaving sheet closes it + clears chain.
  svgEl.dispatchEvent({ type: 'pointerleave', pointerType: 'mouse' });
  tipEl.dispatchEvent({ type: 'pointerenter' });
  advanceClock(200);
  assert(tipEl.getAttribute('data-open') === 'true' && step('t2_test_api').classList.contains('is-chain'), 'hover-gap bridge keeps sheet & chain open when entering sheet');
  tipEl.dispatchEvent({ type: 'pointerleave' });
  advanceClock(150);
  assert(tipEl.getAttribute('data-open') === 'false' && !step('t2_test_api').classList.contains('is-chain'), 'leaving sheet clears tooltip and chain');
  // Host without version omits .gmt-ver, and focusin/focusout opens and blurs immediately (0 ms).
  N.state.models = [{ label: 'Claude Opus (High)', quota_pct: 82 }];
  sw.board_seq = (sw.board_seq || 0) + 1;
  render();
  svgEl.dispatchEvent({ type: 'focusin', target: withSelClosest(step('t1_api')) });
  assert(tipEl.getAttribute('data-open') === 'true' && !tipEl.querySelector('.gmt-ver'), 'focusin opens sheet immediately and omits absent version');
  assert(step('t2_test_api').classList.contains('is-chain'), 'focusin immediately highlights chain');
  svgEl.dispatchEvent({ type: 'focusout', relatedTarget: null });
  assert(tipEl.getAttribute('data-open') === 'false' && !step('t2_test_api').classList.contains('is-chain'), 'focusout clears sheet and chain');
  // Shift-click opens worker conversation without needing sheet button.
  svgEl.dispatchEvent({ type: 'click', target: withSelClosest(step('t1_api')), detail: 1, clientX: 20, clientY: 20, shiftKey: true, stopPropagation() {} });
  assert(opened.length === 1 && opened[0] === 'chat', 'Shift-click still opens worker conversation');
  // Escape dismisses focused sheet & chain.
  svgEl.dispatchEvent({ type: 'focusin', target: withSelClosest(step('t1_api')) });
  assert(tipEl.getAttribute('data-open') === 'true', 'focusin re-opens sheet');
  svgEl.dispatchEvent({ type: 'keydown', key: 'Escape', target: withSelClosest(step('t1_api')) });
  assert(tipEl.getAttribute('data-open') === 'false' && !step('t2_test_api').classList.contains('is-chain'), 'Escape dismisses sheet and chain');
  // Focus A -> hover disconnected B -> leave -> blur A: completed hover wins and gap leave restores A.
  sw.tasks.t4_other = { name: 't4_other', purpose: 'Compare OpenAI plan', status: 'active', assignee: 'oai', depends_on: ['t3_wrap'] };
  sw.task_order = ['t1_api', 't2_test_api', 't3_wrap', 't4_other'];
  sw.board_seq = (sw.board_seq || 0) + 1;
  render();
  svgEl.dispatchEvent({ type: 'focusin', target: withSelClosest(step('t1_api')) });
  assert(tipEl.getAttribute('data-open') === 'true' && tipEl.getAttribute('data-node-key') === 'task:t1_api', 'focus A opens A sheet');
  assert(step('t2_test_api').classList.contains('is-chain') && !step('t3_wrap').classList.contains('is-chain'), 'focus A lights only A chain');
  svgEl.dispatchEvent({ type: 'pointerover', pointerType: 'mouse', target: withSelClosest(step('t4_other').querySelector('.node-title')) });
  advanceClock(200);
  assert(tipEl.getAttribute('data-node-key') === 'task:t1_api' && step('t2_test_api').classList.contains('is-chain'), 'focused A stays open before B completes 250 ms hover');
  advanceClock(60);
  assert(tipEl.getAttribute('data-open') === 'true' && tipEl.getAttribute('data-node-key') === 'task:t4_other', 'completed hover B switches sheet to B even while A is focused');
  assert(tipEl.querySelector('.gmt-name')?.textContent === 'GPT-5 Codex', 'sheet body updates to hovered card model');
  assert(step('t3_wrap').classList.contains('is-chain') && svgEl.querySelector('[data-edge-key="task:t3_wrap->task:t4_other:handoff"]').classList.contains('is-highlighted'), 'completed hover B lights B chain');
  assert(!step('t2_test_api').classList.contains('is-chain') && !step('t1_api').classList.contains('is-chain'), 'completed hover B clears A chain while active');
  svgEl.dispatchEvent({ type: 'pointerleave', pointerType: 'mouse' });
  advanceClock(200);
  assert(tipEl.getAttribute('data-open') === 'true' && tipEl.getAttribute('data-node-key') === 'task:t1_api', 'leaving B restores focused A sheet after gap timeout');
  assert(step('t2_test_api').classList.contains('is-chain') && !step('t3_wrap').classList.contains('is-chain'), 'leaving B restores focused A chain');
  svgEl.dispatchEvent({ type: 'focusout', relatedTarget: null });
  assert(tipEl.getAttribute('data-open') === 'false' && !step('t2_test_api').classList.contains('is-chain') && !step('t3_wrap').classList.contains('is-chain'), 'blurring A closes sheet and clears all chains');
  // Reverse order: hover B for 250 ms -> leave SVG -> focus A before 180 ms hide timeout -> blur A (B must not win/resurrect).
  svgEl.dispatchEvent({ type: 'pointerover', pointerType: 'mouse', target: withSelClosest(step('t4_other').querySelector('.node-title')) });
  advanceClock(260);
  assert(tipEl.getAttribute('data-open') === 'true' && tipEl.getAttribute('data-node-key') === 'task:t4_other' && step('t3_wrap').classList.contains('is-chain'), 'hover B opens B sheet & chain');
  svgEl.dispatchEvent({ type: 'pointerleave', pointerType: 'mouse' });
  advanceClock(80);
  svgEl.dispatchEvent({ type: 'focusin', target: withSelClosest(step('t1_api')) });
  assert(tipEl.getAttribute('data-open') === 'true' && tipEl.getAttribute('data-node-key') === 'task:t1_api', 'focus A before hover hide timeout switches sheet immediately to A');
  assert(step('t2_test_api').classList.contains('is-chain') && !step('t3_wrap').classList.contains('is-chain'), 'focus A before hover hide timeout lights A chain and clears B chain');
  advanceClock(200);
  assert(tipEl.getAttribute('data-open') === 'true' && tipEl.getAttribute('data-node-key') === 'task:t1_api' && step('t2_test_api').classList.contains('is-chain'), 'focused A remains open after original leave window');
  svgEl.dispatchEvent({ type: 'focusout', relatedTarget: null });
  assert(tipEl.getAttribute('data-open') === 'false' && !step('t2_test_api').classList.contains('is-chain') && !step('t3_wrap').classList.contains('is-chain'), 'blurring A closes sheet and never resurrects stale hover B');
  delete sw.tasks.t4_other;
  sw.task_order = ['t1_api', 't2_test_api', 't3_wrap'];
  sw.tasks.t2_test_api.depends_on = [];
  sw.board_seq = (sw.board_seq || 0) + 1;
  render();
  globalThis.setTimeout = origSetTimeout;
  globalThis.clearTimeout = origClearTimeout;
}
// Active task with pending permission surfaces Needs approval.
sw.tasks.t1_api.status = 'active';
sw.attention = [{ kind: 'pending_permission', pending: true, member_name: 'builder' }];
render();
assert(step('t1_api').querySelector('.node-sub').textContent === 'Needs approval', 'attention shows Needs approval on row 2');
// Stage 2 facts + why-line coverage:
// 1. Remote host pill (comlink only) + shelf elapsed + fixed g2 settled attempt + witness 1/2 shield + generation vote filter.
const bumpRender = () => { sw.board_seq = (sw.board_seq || 0) + 1; render(); };
sw.attention = [];
sw.members.builder.transport = 'comlink';
sw.members.builder.comlink_peer = 'gpu-west-1.internal';
sw.tasks.t1_api.status = 'accepted';
sw.tasks.t1_api.generation = 2;
sw.tasks.t1_api.claimed_at = '2026-12-28T17:00:00Z';
sw.tasks.t1_api.resolved_at = '2026-12-28T17:04:12Z';
sw.tasks.t1_api.required_witnesses = ['v1', 'v2'];
sw.tasks.t1_api.reviews = [
  { reviewer: 'v1', verdict: 'dissent', generation: 1 }, // stale gen 1 vote must be filtered out
  { reviewer: 'v1', verdict: 'approve', generation: 2 },
];
bumpRender();
const revCard = step('t1_api');
assert(revCard.querySelector('.node-sub').textContent === 'Accepted', 'accepted task shows plain Accepted state');
assert(revCard.querySelector('.node-worker-text').textContent === '@builder', 'healthy row 3 shows @worker');
assert(revCard.querySelector('.node-host-text').textContent === '☁ gpu-west-1' && revCard.querySelector('.node-host-pill').style.display !== 'none', 'remote comlink worker shows host pill on row 3');
assert(revCard.querySelector('.node-footer-tok').textContent === '4m12s', 'shelf left shows compact elapsed duration');
assert(revCard.querySelector('.node-retry-text').textContent === 'g2' && revCard.getAttribute('data-bucket') === 'ok', 'settled g2 accepted card renders neutral attempt pill');
assert(!revCard.querySelector('.node-wit-badge').classList.contains('is-dissent') && revCard.querySelector('.node-wit-text').textContent === '1/2', 'stale gen 1 dissent filtered; shield shows 1/2');
// 2. Active dissent / failure hides host pill behind '↳ ' why-line and labels shield Dissent/Failed.
sw.tasks.t1_api.status = 'reported';
sw.tasks.t1_api.reviews = [{ reviewer: 'v1', verdict: 'dissent', generation: 2 }];
bumpRender();
assert(step('t1_api').querySelector('.node-worker-text').textContent === '↳ Witness dissent' && step('t1_api').querySelector('.node-worker-text').classList.contains('is-why'), 'dissent task shows sans ↳ Witness dissent');
assert(step('t1_api').querySelector('.node-host-pill').style.display === 'none', 'why-line hides row-3 host pill');
assert(step('t1_api').querySelector('.node-wit-text').textContent === 'Dissent' && step('t1_api').querySelector('.node-wit-badge').classList.contains('is-dissent'), 'dissent shield reads Dissent');
sw.tasks.t1_api.status = 'rejected';
sw.tasks.t1_api.reviews = [];
sw.tasks.t1_api.resolution_reason = 'panic in /home/user/repo/foo.go\n  on line 9';
bumpRender();
assert(step('t1_api').querySelector('.node-sub').textContent === 'Failed', 'rejected task shows Failed state');
assert(step('t1_api').querySelector('.node-worker-text').textContent.startsWith('↳ panic in ') && !step('t1_api').querySelector('.node-worker-text').textContent.includes('/home/user'), 'failed reason is redacted and flattened on why-line');
assert(step('t1_api').querySelector('.node-wit-text').textContent === 'Failed' && step('t1_api').querySelector('.node-wit-badge').classList.contains('is-failed'), 'failed shield reads Failed');
// 3. Pending dependency why-lines ('Waits on <title>', 'Waits on N tasks', 'Ready to start') and hold_reason.
sw.tasks.t1_api.status = 'active';
sw.tasks.t1_api.superseded_from = 't0_old';
bumpRender();
assert(step('t1_api').querySelector('.node-sub').textContent === 'Recovering' && step('t1_api').getAttribute('data-visual-state') === 'recovering', 'recovering task uses teal recovering visual state');
sw.tasks.t2_test_api.depends_on = ['t1_api'];
bumpRender();
assert(step('t2_test_api').querySelector('.node-worker-text').textContent === '↳ Waits on Build the API', 'single unmet dep explains Waits on <title>');
sw.tasks.t2_test_api.depends_on = ['t1_api', 't3_wrap'];
bumpRender();
assert(step('t2_test_api').querySelector('.node-worker-text').textContent === '↳ Waits on 2 tasks', 'multiple unmet deps explain Waits on N tasks');
sw.tasks.t2_test_api.depends_on = [];
N.state.activeSwarmReady = ['t2_test_api'];
bumpRender();
assert(step('t2_test_api').querySelector('.node-worker-text').textContent === '↳ Ready to start', 'ready unassigned task shows ↳ Ready to start');
N.state.activeSwarmReady = [];
sw.tasks.t2_test_api.status = 'waiting_hold';
sw.tasks.t2_test_api.hold_reason = 'Blocked on CI green';
bumpRender();
assert(step('t2_test_api').querySelector('.node-sub').textContent === 'On hold' && step('t2_test_api').querySelector('.node-worker-text').textContent === '↳ Blocked on CI green', 'held task surfaces hold_reason');
sw.tasks.t2_test_api.detail_omitted = true;
sw.tasks.t2_test_api.hold_reason = '';
bumpRender();
assert(step('t2_test_api').querySelector('.node-worker-text').textContent === '', 'DetailOmitted/missing hold_reason falls back silently');
// 4. Shared-assignee regression: completed/failed A must NOT inherit B's scoped or unscoped attention.
sw.tasks.t1_api.status = 'accepted';
sw.tasks.t1_api.superseded_from = '';
sw.tasks.t1_api.reviews = [{ reviewer: 'v1', verdict: 'approve', generation: 2 }];
sw.tasks.t4_followup = { name: 't4_followup', purpose: 'Deploy canary', status: 'active', assignee: 'builder' };
sw.task_order = ['t1_api', 't2_test_api', 't3_wrap', 't4_followup'];
sw.attention = [{ id: 'q-b', kind: 'pending_question', pending: true, member_name: 'builder', task_name: 't4_followup', summary: 'Deploy to canary?' }];
bumpRender();
assert(step('t1_api').querySelector('.node-sub').textContent === 'Accepted', 'accepted task A stays Accepted when shared assignee asks on B');
assert(step('t1_api').querySelector('.node-worker-text').textContent === '@builder' && !step('t1_api').querySelector('.node-worker-text').classList.contains('is-why'), 'accepted task A keeps @worker instead of B question');
assert(step('t1_api').getAttribute('data-visual-state') !== 'needs_input', 'accepted task A does not get needs_input visual state');
assert(step('t4_followup').querySelector('.node-sub').textContent === 'Needs input' && step('t4_followup').getAttribute('data-visual-state') === 'needs_input', 'active task B gets Needs input');
assert(step('t4_followup').querySelector('.node-worker-text').textContent === '↳ Deploy to canary?', 'active task B shows scoped question summary');
// Scoped attention on B also leaves failed A showing A's own failure reason, and unscoped member fallback targets live B only.
sw.tasks.t1_api.status = 'rejected';
sw.tasks.t1_api.resolution_reason = 'unit test failed';
sw.tasks.t1_api.reviews = [];
bumpRender();
assert(step('t1_api').querySelector('.node-sub').textContent === 'Failed' && step('t1_api').querySelector('.node-worker-text').textContent === '↳ unit test failed', 'failed task A retains own failure reason instead of B question');
sw.tasks.t1_api.status = 'accepted';
sw.tasks.t1_api.resolution_reason = '';
sw.attention = [{ id: 'q-unscoped', kind: 'pending_question', pending: true, member_name: 'builder', summary: 'Confirm rollback plan?' }];
bumpRender();
assert(step('t1_api').querySelector('.node-worker-text').textContent === '@builder' && step('t1_api').getAttribute('data-visual-state') !== 'needs_input', 'unscoped attention skips settled task A');
assert(step('t4_followup').querySelector('.node-worker-text').textContent === '↳ Confirm rollback plan?' && step('t4_followup').getAttribute('data-visual-state') === 'needs_input', 'unscoped attention targets live active task B');
sw.attention = [];
sw.task_order = ['t1_api', 't2_test_api', 't3_wrap'];
delete sw.tasks.t4_followup;
delete sw.members.builder.transport;
delete sw.members.builder.comlink_peer;
N.state.activeSwarmReady = undefined;
sw.tasks = {}; sw.task_order = []; sw.title = 'Plan the launch';
render();
assert(svgEl.querySelector('[data-node-key="goal:plan"]').querySelector('.node-title').textContent === sw.title, 'real goal appears while planning');
const diamond = ['a','b','c','d'].map(key => ({key, dense:true, shape:'rect'}));
const edges = ['ab','ac','bd','cd'].map(([from,to]) => ({key:from+to, from, to}));
const narrow = N.graph.computeLayout(diamond, edges, 358, 'TD', 520).pos;
assert(narrow.get('b').layer === narrow.get('c').layer, 'parallel nodes have one semantic layer');
sw.task_order = diamond.map(n=>n.key);
sw.tasks = Object.fromEntries(diamond.map(({key})=>[key,{
  name:key, purpose:'Step ' + key, status:'active',
  depends_on:edges.filter(e=>e.to===key).map(e=>e.from),
}]));
render();
const paths = svgEl.querySelectorAll('.g-edge').map(el=>el._refs.path.getAttribute('d'));
assert(paths.length === 4 && paths.filter(d=>d.includes(' V ')).length === 2,
  'the two longer edges use side routes around siblings: ' + JSON.stringify(paths));
`
	runJSHarness(t, "graph_step_cards", appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"), false, graphDOMShim, body)
}

func TestSwarmGraphCoordinatorAndOriginLinks_JSRuntime(t *testing.T) {
	body := `
const N = window.__nectere;
const opened = [];
N.api.openConversation = cid => { if (cid) opened.push(String(cid)); };
N.api.isAuxView = true;
N.api.currentConvId = () => 'conv-coord-child';
const mkBtn = id => {
  const cls = new Set(['hidden']);
  const ls = {};
  const el = {
    id, title: '', textContent: '', innerHTML: '', style: {}, dataset: {},
    classList: {
      add: c => cls.add(c), remove: c => cls.delete(c), contains: c => cls.has(c),
      toggle: (c, f) => (f ? cls.add(c) : cls.delete(c)),
    },
    setAttribute() {}, getAttribute() { return null; }, removeAttribute() {},
    addEventListener(ev, fn) { (ls[ev] = ls[ev] || []).push(fn); },
    click() { (ls.click || []).forEach(fn => fn({ target: el, stopPropagation() {} })); },
    querySelectorAll: () => [],
  };
  return el;
};
const coordBtn = mkBtn('btn-swarm-peek-coord');
const originBtn = mkBtn('btn-swarm-peek-origin');
const outcomeDlg = { id: 'sw-outcome', open: false, close() { this.open = false; }, classList: { toggle() {}, add() {}, remove() {}, contains: () => false } };
const detailCls = new Set(['hidden']);
const detailDlg = { id: 'plan-detail', classList: { toggle(c, f) { const on = f === undefined ? !detailCls.has(c) : Boolean(f); if (on) detailCls.add(c); else detailCls.delete(c); }, add(...cs) { cs.forEach(c => detailCls.add(c)); }, remove(...cs) { cs.forEach(c => detailCls.delete(c)); }, contains: c => detailCls.has(c) } };
Object.assign(byIdMap, {
  'swarm-svg': svgEl, 'swarm-graph-box': vpEl, 'swarm-graph-empty': emptyEl,
  'btn-swarm-peek-coord': coordBtn, 'btn-swarm-peek-origin': originBtn,
  'sw-outcome': outcomeDlg, 'plan-detail': detailDlg,
});
document.getElementById = id => byIdMap[id] || null;
document.querySelectorAll ||= () => [];
setSurfaceDims(900, 700);
const create = N.graph.createGraphController;
N.graph.createGraphController = opts => {
  const ctrl = create(opts);
  return { ...ctrl, update: payload => ctrl.update(payload, { immediate: true }) };
};
const render = () => { N.swarm.renderChrome(); N.swarm.renderSubTab('overview'); };
const withClosest = el => ({
  closest(sel) {
    const attrs = String(sel).split(',').map(s => s.trim().match(/^\[([^\]=]+)\]$/)?.[1]).filter(Boolean);
    for (let cur = el; cur; cur = cur.parentNode) {
      if (attrs.some(a => cur.getAttribute?.(a) !== null)) return cur;
    }
    return null;
  },
});
const clickEl = (target, detail = 1) => svgEl.dispatchEvent({
  type: 'click', target: withClosest(target), detail, clientX: 20, clientY: 20, shiftKey: false, stopPropagation() {},
});
const dblClickEl = target => svgEl.dispatchEvent({
  type: 'dblclick', target: withClosest(target), clientX: 20, clientY: 20, stopPropagation() {},
});

// 1. Root swarm renders Coordinator root node feeding only root tasks (no coordinator link on task cards).
const rootSw = {
  swarm_id: 'sw-root', title: 'Ship API', status: 'active',
  coordinator_conversation_id: 'conv-coord-root',
  members: {
    coordinator: { name: 'coordinator', role: 'coordinator', state: 'waiting', model_label: 'Gemini 3.1 Pro' },
    w1: { name: 'w1', role: 'worker', state: 'working', conversation_id: 'conv-w1' },
  },
  task_order: ['t1', 't2'],
  tasks: {
    t1: { name: 't1', purpose: 'Build', status: 'active', assignee: 'w1' },
    t2: { name: 't2', purpose: 'Verify', status: 'waiting_deps', depends_on: ['t1'] },
  },
};
N.state = {
  models: [], swarmsLoaded: true, swarms: [rootSw], activeSwarm: rootSw,
  selectedSwarmId: 'sw-root', overviewMode: 'graph',
};
render();
const coordCard = svgEl.querySelector('[data-node-key="coordinator:sw-root"]');
assert(coordCard, 'root swarm shows coordinator node');
assert(coordCard.getAttribute('data-hop-always') === 'true', 'coordinator hop stays visible');
assert(coordCard.querySelector('.node-hop').getAttribute('data-hop-conv') === 'conv-coord-root', 'coordinator hop targets coordinator conv');
const parseTxX = el => Number(String(el.getAttribute('transform') || '').match(/translate\(\s*([0-9.-]+)/)?.[1] || NaN);
const hopX = parseTxX(coordCard.querySelector('.node-hop'));
const pillX = parseTxX(coordCard.querySelector('.node-model-pill'));
assert(Number.isFinite(hopX) && Number.isFinite(pillX) && pillX < hopX, 'model badge sits left of visible hop button (' + pillX + ' vs ' + hopX + ')');
assert(!svgEl.querySelector('[data-node-key="origin:sw-root"]'), 'root swarm has no duplicate origin node');
assert(!coordBtn.classList.contains('hidden') && originBtn.classList.contains('hidden'), 'root header shows only Coordinator button');
const t1Card = svgEl.querySelector('[data-node-key="task:t1"]');
const t2Card = svgEl.querySelector('[data-node-key="task:t2"]');
assert(t1Card.querySelector('.node-hop').getAttribute('data-hop-conv') === 'conv-w1', 'assigned task still links only to worker');
assert(t2Card.querySelector('.node-hop').getAttribute('data-hop-conv') === '', 'unassigned task has no coordinator link');
const edgeKeys = svgEl.querySelectorAll('.g-edge').map(e => e.getAttribute('data-edge-key'));
assert(edgeKeys.includes('coordinator:sw-root->task:t1:dispatch'), 'coordinator connects to root task');
assert(!edgeKeys.includes('coordinator:sw-root->task:t2:dispatch'), 'coordinator does not connect directly to downstream task');

// Single-click opens coordinator once; detail=2 click and dblclick do not double-toggle.
clickEl(coordCard, 1);
clickEl(coordCard, 2);
dblClickEl(coordCard);
assert(opened.length === 1 && opened[0] === 'conv-coord-root', 'coordinator click opens once, got ' + JSON.stringify(opened));

// 2. Empty active swarm goal node links directly to coordinator conversation on click.
const emptySw = {
  swarm_id: 'sw-empty', title: 'Draft plan', status: 'active',
  coordinator_conversation_id: 'conv-coord-empty', members: {}, task_order: [], tasks: {},
};
N.state.activeSwarm = emptySw;
N.state.selectedSwarmId = 'sw-empty';
render();
const goalCard = svgEl.querySelector('[data-node-key="goal:sw-empty"]');
assert(goalCard && goalCard.getAttribute('data-hop-always') === 'true', 'empty goal card keeps hop visible');
clickEl(goalCard, 1);
assert(opened.length === 2 && opened[1] === 'conv-coord-empty', 'goal click opens coordinator conv');

// 3. Child swarm links to both its coordinator and the root originating conversation (even when aux matches coordConv).
const childSw = {
  swarm_id: 'sw-child', title: 'Subtask', status: 'active',
  coordinator_conversation_id: 'conv-coord-child',
  lineage: { depth: 1, parent_swarm_id: 'sw-root', root_swarm_id: 'sw-root', parent_member: 'w1' },
  members: { coordinator: { name: 'coordinator', role: 'coordinator', state: 'working' } },
  task_order: ['c1'],
  tasks: { c1: { name: 'c1', purpose: 'Substep', status: 'active' } },
};
N.state.swarms = [
  { swarm_id: 'sw-root', title: 'Ship API', status: 'active', coordinator_conversation_id: 'conv-coord-root' },
  { swarm_id: 'sw-child', title: 'Subtask', status: 'active', coordinator_conversation_id: 'conv-coord-child', parent_swarm_id: 'sw-root' },
];
N.state.activeSwarm = childSw;
N.state.selectedSwarmId = 'sw-child';
render();
const originCard = svgEl.querySelector('[data-node-key="origin:sw-root"]');
const childCoordCard = svgEl.querySelector('[data-node-key="coordinator:sw-child"]');
assert(originCard && childCoordCard, 'child swarm renders both origin and coordinator nodes');
assert(originCard.querySelector('.node-hop').getAttribute('data-hop-conv') === 'conv-coord-root', 'origin links to root conv');
assert(childCoordCard.querySelector('.node-sub').textContent === '@w1', 'child coordinator shows delegating member');
const childEdges = svgEl.querySelectorAll('.g-edge').map(e => e.getAttribute('data-edge-key'));
assert(childEdges.includes('origin:sw-root->coordinator:sw-child:origin'), 'origin feeds coordinator');
assert(childEdges.includes('coordinator:sw-child->task:c1:dispatch'), 'child coordinator feeds child root task');
assert(!coordBtn.classList.contains('hidden'), 'Coordinator header button stays visible even in aux matching conv');
assert(!originBtn.classList.contains('hidden'), 'Originating header button visible for child swarm');
clickEl(originCard, 1);
clickEl(childCoordCard, 1);
assert(opened[2] === 'conv-coord-root' && opened[3] === 'conv-coord-child', 'origin and child coordinator clicks open respective convs');

// 4. Cancelled swarm coordinator node stays non-ghost and does not show "queued".
const cancelledSw = {
  swarm_id: 'sw-cancel', title: 'Stopped', status: 'cancelled',
  coordinator_conversation_id: 'conv-cancel', members: {}, task_order: ['x1'],
  tasks: { x1: { name: 'x1', purpose: 'Done', status: 'cancelled' } },
};
N.state.activeSwarm = cancelledSw;
N.state.selectedSwarmId = 'sw-cancel';
render();
const cancelCoord = svgEl.querySelector('[data-node-key="coordinator:sw-cancel"]');
assert(cancelCoord && cancelCoord.getAttribute('data-ghost') === 'false', 'cancelled coordinator stays non-ghost');
assert(cancelCoord.querySelector('.node-footer-meta').textContent === 'Open chat', 'coordinator footer shows Open chat instead of queued');

// 5. Completed swarm with a long settled chain never swallows coordinator into a settled-step cluster.
const doneSw = {
  swarm_id: 'sw-done', title: 'All done', status: 'completed',
  coordinator_conversation_id: 'conv-done', members: {},
  task_order: [], tasks: {},
};
for (let i = 0; i < 12; i++) {
  const name = 't' + i;
  doneSw.task_order.push(name);
  doneSw.tasks[name] = { name, purpose: 'Step ' + i, status: 'accepted', depends_on: i === 0 ? [] : ['t' + (i - 1)] };
}
N.state.activeSwarm = doneSw;
N.state.selectedSwarmId = 'sw-done';
render();
assert(svgEl.querySelector('[data-node-key="coordinator:sw-done"]'), 'coordinator stays unclustered in completed chains');

// 6. Clearing active swarm still closes open sw-outcome dialog and plan-detail right-rail pane (and N.planChat is removed).
assert(N.planChat === undefined, 'planChat module removed');
outcomeDlg.open = true;
detailDlg.classList.remove('hidden');
N.state.activeSwarm = null;
N.state.selectedSwarmId = '';
N.state.swarms = [];
render();
assert(outcomeDlg.open === false && detailDlg.classList.contains('hidden'), 'open dialog and rail pane close when no swarm is selected');
`
	runJSHarness(t, "graph_coord_origin_links", appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"), false, graphDOMShim, body)
}

func TestSwarmGraphStepHoverLinkAndKey_JSRuntime(t *testing.T) {
	body := `
const N = window.__nectere;
const docListeners = {};
document.addEventListener = (ev, fn, cap) => {
  const key = ev + (cap ? ':cap' : '');
  (docListeners[key] = docListeners[key] || []).push(fn);
};
const fireDoc = (ev, capFirst = false) => {
  if (capFirst) {
    for (const fn of (docListeners[ev.type + ':cap'] || [])) fn(ev);
  }
  for (const fn of (docListeners[ev.type] || [])) fn(ev);
};
const containsNode = (root, target) => {
  for (let cur = target; cur; cur = cur.parentNode) {
    if (cur === root) return true;
  }
  return false;
};
const origCreateEl = document.createElement;
const wrapDomEl = (el) => {
  if (!el || el.__s5Wrapped) return el;
  el.__s5Wrapped = true;
  el.contains = (t) => containsNode(el, t);
  el.closest = (sel) => {
    const parts = String(sel).split(',').map(s => s.trim()).filter(Boolean);
    for (let cur = el; cur; cur = cur.parentNode) {
      for (const p of parts) {
        if (p.startsWith('.') && cur.classList?.contains?.(p.slice(1))) return cur;
        const am = p.match(/^\[([^\]=]+)(?:="([^"]*)")?\]$/);
        if (am) {
          const val = cur.getAttribute?.(am[1]);
          if (val !== null && val !== undefined && (am[2] === undefined || val === am[2])) return cur;
        }
      }
    }
    return null;
  };
  el.remove = () => { el.parentNode?.removeChild?.(el); };
  const origAppend = el.appendChild;
  el.appendChild = (c) => {
    wrapDomEl(c);
    return origAppend.call(el, c);
  };
  return el;
};
document.createElement = (tag) => wrapDomEl(origCreateEl(tag));

const origCreateElForBar = document.createElement;
const barAttrs = {}, barListeners = {}, barChildren = [];
const stepBarEl = wrapDomEl({
  tagName: 'DIV',
  id: 'sw-step-bar',
  dataset: {},
  style: { setProperty: (k, v) => { stepBarEl.style[k] = v; } },
  children: barChildren,
  clientWidth: 300,
  classList: makeClassList(''),
  get className() { return stepBarEl.classList.toString(); },
  set className(v) { stepBarEl.classList = makeClassList(v); },
  setAttribute(k, v) { barAttrs[k] = String(v); if (k === 'class') stepBarEl.classList = makeClassList(v); },
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(barAttrs, k) ? barAttrs[k] : null; },
  removeAttribute(k) { delete barAttrs[k]; },
  addEventListener(ev, fn) { (barListeners[ev] = barListeners[ev] || []).push(fn); },
  removeEventListener() {},
  dispatchEvent(ev) { for (const fn of (barListeners[ev.type] || [])) fn(ev); },
  appendChild(c) { barChildren.push(c); c.parentNode = c.parentElement = stepBarEl; return c; },
  removeChild(c) { const i = barChildren.indexOf(c); if (i >= 0) barChildren.splice(i, 1); return c; },
  querySelector(sel) { return stepBarEl.querySelectorAll(sel)[0] || null; },
  querySelectorAll(sel) {
    const cls = sel.startsWith('.') ? sel.slice(1) : '';
    return cls ? barChildren.filter(c => c.classList?.contains?.(cls)) : [];
  },
  get innerHTML() { return stepBarEl._rawHTML || ''; },
  set innerHTML(v) {
    stepBarEl._rawHTML = String(v || '');
    barChildren.length = 0;
    const re = /<(button|span)\b([^>]*)data-step-task="([^"]+)"([^>]*)>/g;
    let idx = 0, m;
    while ((m = re.exec(stepBarEl._rawHTML))) {
      const seg = origCreateElForBar(m[1]);
      seg.className = 'board-step-seg is-work';
      seg.setAttribute('data-step-task', m[3]);
      seg.offsetLeft = idx * 100;
      seg.offsetWidth = 96;
      stepBarEl.appendChild(seg);
      idx++;
    }
    if (idx === 0 && stepBarEl._rawHTML) {
      const seg = origCreateElForBar('span');
      seg.className = 'board-step-seg is-wait';
      stepBarEl.appendChild(seg);
    }
  },
});

const keyPillEl = wrapDomEl(makeSvgNode('div'));
keyPillEl.id = 'sw-ov-key-pill';
keyPillEl.className = 'graph-glass-pill popover-anchor';
let keyFocusCount = 0;
const keyBtn = wrapDomEl(makeSvgNode('button'));
keyBtn.id = 'btn-graph-key';
keyBtn.setAttribute('aria-label', 'How to read a task');
keyBtn.setAttribute('aria-expanded', 'false');
keyBtn.focus = () => { keyFocusCount++; document.activeElement = keyBtn; };
const keyPop = wrapDomEl(makeSvgNode('div'));
keyPop.id = 'graph-key-popover';
keyPop.className = 'popover graph-key-popover hidden';
keyPillEl.appendChild(keyBtn);
keyPillEl.appendChild(keyPop);

Object.assign(byIdMap, {
  'swarm-svg': wrapDomEl(svgEl),
  'swarm-graph-box': wrapDomEl(vpEl),
  'swarm-graph-empty': emptyEl,
  'sw-step-bar': stepBarEl,
  'sw-ov-key-pill': keyPillEl,
  'btn-graph-key': keyBtn,
  'graph-key-popover': keyPop,
});
document.getElementById = (id) => (byIdMap[id] ? wrapDomEl(byIdMap[id]) : null);
setSurfaceDims(900, 700);
const origCreate = N.graph.createGraphController;
let lastCtrl = null;
let focusNodeCalls = 0;
N.graph.createGraphController = (opts) => {
  const ctrl = origCreate(opts);
  const origFocus = ctrl.focusNode;
  lastCtrl = {
    ...ctrl,
    update: payload => ctrl.update(payload, { immediate: true }),
    focusNode: (k) => { focusNodeCalls++; return origFocus(k); },
  };
  return lastCtrl;
};

let applySelCalls = 0;
const origApplySel = N._swarmInternals.applyStepSelection;
N._swarmInternals.applyStepSelection = (res) => { applySelCalls++; return origApplySel?.(res); };

const sw = {
  swarm_id: 'sw-s5', status: 'active',
  coordinator_conversation_id: 'conv-coord',
  members: { w1: { name: 'w1', role: 'worker', state: 'working', model_label: 'Gemini 2.5 Pro (High)' } },
  task_order: ['t1', 't2', 't3'],
  tasks: {
    t1: { name: 't1', purpose: 'Design schema', status: 'active', assignee: 'w1' },
    t2: { name: 't2', purpose: 'Implement server', status: 'reported', assignee: 'w1' },
    t3: { name: 't3', purpose: 'Run checks', status: 'waiting_deps', depends_on: ['t2'] },
  },
};
N.state = { models: [], swarmsLoaded: true, swarms: [sw], activeSwarm: sw, selectedSwarmId: 'sw-s5', overviewMode: 'graph' };
N.ui.bindPopovers();
N.ui.bindEscapeHandler();
N.swarm.bindEvents();
N.swarm.renderBoardHeaderBar(sw);
N.swarm.renderSubTab('overview');

const card = (name) => svgEl.querySelector('[data-node-key="task:' + name + '"]');
assert(card('t1') && card('t2') && stepBarEl.querySelectorAll('.board-step-seg').length === 3, 'setup renders graph cards and step segments');

// 1. Card -> Segment: immediate hover & focus mark placement in %, removed on leave/blur, silent misses.
svgEl.dispatchEvent({ type: 'pointerover', pointerType: 'mouse', target: wrapDomEl(card('t1').querySelector('.node-title')) });
let marks = stepBarEl.querySelectorAll('.step-mark');
assert(marks.length === 1 && !marks[0].classList.contains('board-step-seg'), 'card hover places one .step-mark without .board-step-seg');
assert(marks[0].style.left.endsWith('%') && marks[0].style.width.endsWith('%'), '.step-mark positioned in %: ' + marks[0].style.left + ' ' + marks[0].style.width);
assert(marks[0].style.left === '0.0000%' && marks[0].style.width === '32.0000%', '.step-mark matches t1 segment percentage coords');
svgEl.dispatchEvent({ type: 'pointerleave', pointerType: 'mouse' });
assert(stepBarEl.querySelectorAll('.step-mark').length === 0, 'card pointerleave removes .step-mark');

svgEl.dispatchEvent({ type: 'focusin', target: wrapDomEl(card('t2')) });
marks = stepBarEl.querySelectorAll('.step-mark');
assert(marks.length === 1 && marks[0].style.left === '33.3333%', 'card focusin places .step-mark over t2 segment');
svgEl.dispatchEvent({ type: 'focusout', relatedTarget: null });
assert(stepBarEl.querySelectorAll('.step-mark').length === 0, 'card focusout removes .step-mark');

// Silent misses for virtualized/missing task or non-task card.
N._swarmInternals.markStepSegment('nonexistent_virtualized');
assert(stepBarEl.querySelectorAll('.step-mark').length === 0, 'missing task fails silently without .step-mark');
svgEl.dispatchEvent({ type: 'pointerover', pointerType: 'mouse', target: wrapDomEl(svgEl.querySelector('[data-node-key="coordinator:sw-s5"]')) });
assert(stepBarEl.querySelectorAll('.step-mark').length === 0, 'coordinator hover places no step-mark');
svgEl.dispatchEvent({ type: 'pointerleave', pointerType: 'mouse' });

// 2. Segment -> Card: pointerover/pointerout toggles .is-pointed without applyStepSelection, focusNode, or scroll change.
vpEl.scrollLeft = 42; vpEl.scrollTop = 18;
const segs = stepBarEl.querySelectorAll('.board-step-seg');
stepBarEl.dispatchEvent({ type: 'pointerover', pointerType: 'mouse', target: segs[0] });
assert(card('t1').classList.contains('is-pointed') && !card('t2').classList.contains('is-pointed'), 'segment pointerover toggles .is-pointed on card t1');
assert(applySelCalls === 0 && focusNodeCalls === 0 && vpEl.scrollLeft === 42 && vpEl.scrollTop === 18, 'segment hover causes zero selection or camera movement');
assert(!N.state.selectedSwarmItem, 'selectedSwarmItem stays empty on segment hover');
stepBarEl.dispatchEvent({ type: 'pointerout', pointerType: 'mouse', relatedTarget: segs[1] });
assert(!card('t1').classList.contains('is-pointed') && card('t2').classList.contains('is-pointed'), 'moving to next segment updates .is-pointed to t2');
stepBarEl.dispatchEvent({ type: 'pointerleave', pointerType: 'mouse' });
assert(!card('t1').classList.contains('is-pointed') && !card('t2').classList.contains('is-pointed'), 'segment pointerleave clears .is-pointed');
lastCtrl.setPointedKey('task:virtualized_absent');
assert(applySelCalls === 0 && focusNodeCalls === 0 && vpEl.scrollLeft === 42, 'setPointedKey on missing/virtualized node fails silently');

// 3. Key button & Key popover: open, live sample card via createNodeElement+patchNodeElement, 7 pins, 7 rows, close on Escape/click/outside + restore focus.
keyBtn.dispatchEvent({ type: 'click', stopPropagation() {} });
assert(!keyPop.classList.contains('hidden') && keyBtn.getAttribute('aria-expanded') === 'true', '? button opens graph-key-popover');
const keyTitleEl = keyPop.querySelector('.key-title');
assert(keyTitleEl && keyTitleEl.id === 'graph-key-title' && keyTitleEl.textContent === 'How to read a task', 'popover shows How to read a task heading');
const keySvg = keyPop.querySelector('.key-svg');
const keyCardNode = keySvg?.querySelector('.g-node');
assert(keySvg && keySvg.classList.contains('dag-svg') && keyCardNode && keyCardNode.classList.contains('is-dense'), 'popover renders sample card via createNodeElement + patchNodeElement');
assert(keySvg.querySelector('.node-crown') && keySvg.querySelector('.node-worker-text')?.textContent === '@builder' && keySvg.querySelector('.node-retry-text')?.textContent === 'g2', 'sample card renders crown, worker, and g2 attempt pill');
const crownSegs = keySvg.querySelectorAll('.node-crown-seg');
assert(crownSegs.length === 2 && crownSegs[0].classList.contains('is-ok') && crownSegs[1].classList.contains('is-review'), 'sample crown splits into signed (.is-ok) + pending (.is-review) segments');
assert(keySvg.querySelector('.node-wit-text')?.textContent === '1/2', 'sample shield renders 1/2 reviews signed');
const pins = keyPop.querySelectorAll('.key-pin');
assert(pins.length === 7 && pins[0].style.left === '110px' && pins[0].style.top === '-10px' && pins[6].style.left === '174px' && pins[6].style.top === '124px', 'renders all 7 numbered pins at plan coordinates');
const items = keyPop.querySelector('.key-list')?.children || [];
assert(items.length === 7, 'renders 7-row legend');
const expectRows = [
  ['Crown: ', 'Lifecycle. In review it splits into one segment per reviewer and lights as each one signs.'],
  ['Task and state: ', 'What the task does, then where it stands.'],
  ['Model: ', 'Point at the card for version, thinking level and tokens.'],
  ['Worker and host: ', 'Who has it and where it runs. If nobody has it, the reason.'],
  ['Meter: ', 'Execution progress. It moves without a number when there is no estimate.'],
  ['Elapsed: ', 'Time spent on this attempt.'],
  ['Attempt and reviews: ', 'g2 is the second attempt. The shield counts reviews signed.'],
];
for (let i = 0; i < expectRows.length; i += 1) {
  assert(items[i].querySelector('.key-label')?.textContent === expectRows[i][0] && items[i].querySelector('.key-desc')?.textContent === expectRows[i][1], 'legend row ' + (i + 1) + ' matches Stage 5 copy');
}

// Escape closes and returns focus to ? button.
const beforeEsc = keyFocusCount;
document.activeElement = document.body;
fireDoc({ type: 'keydown', key: 'Escape', defaultPrevented: false, preventDefault() {}, stopImmediatePropagation() {} }, true);
assert(keyPop.classList.contains('hidden') && keyBtn.getAttribute('aria-expanded') === 'false' && keyFocusCount > beforeEsc && document.activeElement === keyBtn, 'Escape closes Key popover and restores focus to ?');

// Re-open and close via close button restores focus to ? button.
keyBtn.dispatchEvent({ type: 'click', stopPropagation() {} });
assert(!keyPop.classList.contains('hidden'), 're-opens on second click');
const beforeCloseBtn = keyFocusCount;
const closeBtnEl = keyPop.querySelector('.btn-icon');
assert(closeBtnEl && closeBtnEl.id === 'btn-graph-key-close', 'close button present with id');
document.activeElement = closeBtnEl;
closeBtnEl.dispatchEvent({ type: 'click', stopPropagation() {} });
assert(keyPop.classList.contains('hidden') && keyBtn.getAttribute('aria-expanded') === 'false' && keyFocusCount > beforeCloseBtn && document.activeElement === keyBtn, 'close button closes Key popover and restores focus to ?');

// Re-open and close via outside click on non-focusable blank background:
// real browser mouse press blurs trigger/popover to document.body before click fires,
// so outside dismissal must restore focus to ? without stealing focus from other inputs.
keyBtn.dispatchEvent({ type: 'click', stopPropagation() {} });
const blankBg = wrapDomEl(origCreateEl('div'));
const beforeBlank = keyFocusCount;
document.activeElement = document.body; // simulates browser mousedown on nonfocusable background
fireDoc({ type: 'click', target: blankBg, composedPath: () => [blankBg] });
assert(keyPop.classList.contains('hidden') && keyBtn.getAttribute('aria-expanded') === 'false', 'outside click on blank background closes Key popover');
assert(keyFocusCount > beforeBlank && document.activeElement === keyBtn, 'outside click on blank background restores focus to ? when activeElement is body');

// Outside click onto another focusable input/control must close Key without stealing focus from that control.
keyBtn.dispatchEvent({ type: 'click', stopPropagation() {} });
assert(!keyPop.classList.contains('hidden'), 're-opens Key popover before input click');
const otherInput = wrapDomEl(origCreateEl('input'));
const beforeOtherClick = keyFocusCount;
document.activeElement = otherInput; // simulates browser focusing the clicked input before click
fireDoc({ type: 'click', target: otherInput, composedPath: () => [otherInput] });
assert(keyPop.classList.contains('hidden') && keyBtn.getAttribute('aria-expanded') === 'false', 'outside click on other input closes Key popover');
assert(keyFocusCount === beforeOtherClick && document.activeElement === otherInput, 'outside click on other input does not steal focus back to ?');
`
	runJSHarness(t, "graph_step_hover_link_and_key", appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"), false, graphDOMShim, body)
}

func TestModelLabels_Stage8ArtworkKeysAndNeutralFallback(t *testing.T) {
	body := `
const N = window.__nectere;
const fmt = N.fmt;

// Artwork-only keys resolve to neutral 'Model' label while keeping their icon key.
for (const [raw, wantKey] of [
  ['octagram', 'octagram'],
  ['star-rose', 'octagram'],
  ['STAR-ROSE', 'octagram'],
  ['rose', 'opus'],
  ['trefoil', 'sonnet'],
  ['oculus', 'haiku'],
  ['lancet', 'lancet'],
  ['h', 'h'],
  ['pro-next', 'pro-next'],
]) {
  const bStr = fmt.resolveModelBadge(raw, [], 'physics');
  assert(bStr.fullLabel === 'Model' && bStr.key === wantKey, raw + ' (str) -> Model + ' + wantKey + ', got ' + JSON.stringify(bStr));
  const bObj = fmt.resolveModelBadge({ model_label: raw }, [], 'physics');
  assert(bObj.fullLabel === 'Model' && bObj.key === wantKey, raw + ' (obj) -> Model + ' + wantKey + ', got ' + JSON.stringify(bObj));
}

// Artwork-only label must NOT hide a supplied meaningful model or version label.
const bRich = fmt.resolveModelBadge({ model_label: 'star-rose', model_requested: 'Custom Synth 5.2', model_version: '5.2' }, [], 'physics');
assert(bRich.fullLabel === 'Custom Synth 5.2' && bRich.version === '5.2' && bRich.key === 'octagram',
  'artwork key must not hide model_requested/version: ' + JSON.stringify(bRich));
const bEnum = fmt.resolveModelBadge({ model_label: 'octagram', model_enum: 'MODEL_CUSTOM_ENGINE_HIGH' }, [], 'physics');
assert(bEnum.fullLabel === 'Custom Engine (High)' && bEnum.key === 'octagram',
  'artwork key must not hide humanized model_enum: ' + JSON.stringify(bEnum));
const bMeta = fmt.resolveModelBadge({ model_label: 'lancet', model_enum: 'MODEL_X' }, [{ model_enum: 'MODEL_X', label: 'Meta Synth 3', icon: 'lancet' }], 'physics');
assert(bMeta.fullLabel === 'Meta Synth 3' && bMeta.key === 'lancet',
  'artwork key must not hide meta.label: ' + JSON.stringify(bMeta));

// Empty and arbitrary unknown nonempty stems return neutral '3p' pill while retaining host label.
for (const raw of ['Gemini (High)', 'Model', 'Google 2.5', 'Zorblax 42', 'Nebula Engine (XHigh)']) {
  for (const pack of ['physics', 'elements', 'text']) {
    const bUnk = fmt.resolveModelBadge(raw, [], pack);
    const wantKind = pack === 'text' ? 'pill' : '3p';
    assert(bUnk.kind === wantKind && bUnk.key === '3p' && bUnk.tone === '3p' && bUnk.symbol === '3P' && bUnk.fullLabel === raw,
      raw + ' (' + pack + ') must return neutral 3p pill retaining label, got ' + JSON.stringify(bUnk));
  }
}

// Known host alias still resolves to its mapped icon and retains the host label.
fmt.setModelIconAliases({ zorblax: 'octagram' });
try {
  const bAliased = fmt.resolveModelBadge('Zorblax 42', [], 'physics');
  assert(bAliased.kind === 'cathedral' && bAliased.key === 'octagram' && bAliased.tone === 'octagram' && bAliased.fullLabel === 'Zorblax 42',
    'host alias overrides unknown fallback while retaining label: ' + JSON.stringify(bAliased));
} finally {
  fmt.setModelIconAliases({});
}
const bAfterClear = fmt.resolveModelBadge('Zorblax 42', [], 'physics');
assert(bAfterClear.kind === '3p' && bAfterClear.key === '3p' && bAfterClear.tone === '3p' && bAfterClear.fullLabel === 'Zorblax 42',
  'clearing host alias restores neutral 3p fallback: ' + JSON.stringify(bAfterClear));

// Non-canvas member badge prefers badge.text over 'Oc'/'La' two-letter artwork symbols.
N.state = { models: [] };
const htmlOc = N._swarmInternals.memberModelBadgeHtml({ model_label: 'octagram' }, { allowCanvas: false });
const htmlLa = N._swarmInternals.memberModelBadgeHtml({ model_label: 'lancet', model_requested: 'Custom Synth 5' }, { allowCanvas: false });
assert(htmlOc.includes('>Model<') && !htmlOc.includes('>Oc<'), 'non-canvas octagram badge prefers badge.text over Oc: ' + htmlOc);
assert(!htmlLa.includes('>La<'), 'non-canvas lancet badge prefers badge.text over La: ' + htmlLa);

// Default pack when omitted is physics.
assert(fmt.resolveModelBadge('Gemini Pro Max', []).pack === 'physics', 'default resolveModelBadge pack is physics');
`
	runJSHarness(t, "model_labels_stage8", appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"), false, graphDOMShim, body)
}
