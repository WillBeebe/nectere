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
    unk: { name: 'unk', state: 'working', model_label: 'Llama 3', conversation_id: 'chat-unk' },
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
// Hovering .node-model-pill reveals progressive tooltip with model, effort, tokens, quota, and Open chat action.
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
svgEl.dispatchEvent({ type: 'pointerover', pointerType: 'mouse', target: withSelClosest(step('t1_api').querySelector('.node-model-pill')) });
const tipEl = surfaceEl.querySelector('.graph-model-tooltip');
assert(tipEl && tipEl.getAttribute('data-open') === 'true', 'hovering model pill opens floating tooltip');
assert(tipEl.innerHTML.includes('Claude Opus') && tipEl.innerHTML.includes('High'), 'tooltip shows model name and effort');
assert(tipEl.innerHTML.includes(N.fmt.formatTokens(123)) && tipEl.innerHTML.includes('82% left'), 'tooltip shows tokens and quota');
assert(tipEl.innerHTML.includes('data-tip-open-chat="chat"') && tipEl.innerHTML.includes('Open chat'), 'tooltip includes Open chat button');
tipEl.dispatchEvent({
  type: 'click',
  target: { closest: s => (s === '[data-tip-open-chat]' ? { getAttribute: () => 'chat' } : null) },
  stopPropagation() {}, preventDefault() {},
});
assert(opened.length === 1 && opened[0] === 'chat', 'clicking tooltip Open chat opens worker conversation');
assert(tipEl.getAttribute('data-open') === 'false', 'tooltip closes after opening chat');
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
