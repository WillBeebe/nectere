package server

import "testing"

func TestSwarmGraphStepCards_JSRuntime(t *testing.T) {
	body := `
const N = window.__nectere;
Object.assign(byIdMap, { 'swarm-svg': svgEl, 'swarm-graph-box': vpEl, 'swarm-graph-empty': emptyEl });
document.getElementById = id => byIdMap[id] || null;
setSurfaceDims(390, 620);
// Render live updates synchronously without waiting for the 180ms debounce.
const create = N.graph.createGraphController;
N.graph.createGraphController = opts => {
  const ctrl = create(opts);
  return { ...ctrl, update: payload => ctrl.update(payload, { immediate: true }) };
};
const sw = {
  swarm_id: 'plan', status: 'active', task_order: ['t1_api', 't2_test_api'],
  members: { builder: { name: 'builder', model_label: 'Claude Opus', conversation_id: 'chat' } },
  tasks: {
    t1_api: { name: 't1_api', purpose: 'Build the API. Keep v2 clients working.', status: 'active', assignee: 'builder' },
    t2_test_api: { name: 't2_test_api', purpose: 'Read the entire implementation and compatibility notes before starting the tests.', status: 'waiting_deps' },
  },
};
N.state = { models: [], swarms: [sw], activeSwarm: sw, selectedSwarmId: 'plan', overviewMode: 'graph' };
const render = () => N.swarm.renderSubTab('overview');
const step = id => svgEl.querySelector('[data-node-key="task:' + id + '"]');
render();
const card = step('t1_api');
assert(card.querySelector('.node-title').textContent === 'Build the API', 'short work summary keeps the original task key');
assert(card.querySelector('.node-sub').textContent === 'Active · @builder', 'state and worker visible together');
assert(card.querySelector('.node-glyph').children.length && card.querySelector('.node-glyph').style.display !== 'none', 'status icon shown separately');
assert(card.querySelector('.node-model-pill').children.length, 'model artwork is still mounted');
assert(card.querySelector('.node-hop').getAttribute('data-hop-conv') === 'chat', 'card still links to the model conversation');
assert(card.querySelector('.node-footer-tok').textContent === N.fmt.resolveModelBadge('Claude Opus', []).text, 'graphical badge has a model label before usage arrives');
assert(card.getAttribute('aria-label').includes('Active · @builder, Claude Opus'), 'accessible state, worker and model');
assert(step('t2_test_api').querySelector('.node-title').textContent === 'Test API', 'long instructions stay in the tooltip');
assert(step('t2_test_api').querySelector('.node-sub').textContent === 'Waiting', 'no invented assignee');
sw.tasks.t1_api.status = 'reported';
N.state.swarmUsage = { breakdown: [{ label: '@builder', input_tokens: 123 }] };
render();
assert(step('t1_api').querySelector('.node-sub').textContent === 'In review · @builder', 'status updates on the same step');
assert(step('t1_api').querySelector('.node-footer-tok').textContent === N.fmt.formatTokens(123), 'live token count takes priority');
sw.attention = [{ kind: 'pending_permission', pending: true, member_name: 'builder' }];
render();
assert(step('t1_api').querySelector('.node-sub').textContent.startsWith('Needs approval'), 'attention stays ahead of the worker name');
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
