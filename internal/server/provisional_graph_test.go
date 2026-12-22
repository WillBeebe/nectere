package server

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestProvisionalGraphProjection(t *testing.T) {
	snap := swarm.SwarmSnapshot{
		SwarmID: "root", Status: swarm.SwarmStatusActive, Planner: swarm.PlannerCogitamus, BoardSeq: 1,
		GoalPurpose: "Measure the tides and inspect the rigging, then rank moorings",
		Constraints: "Stay on shore.", Lineage: &swarm.SwarmLineage{RootSwarmID: "root"},
	}
	before, err := json.Marshal(snap)
	if err != nil {
		t.Fatal(err)
	}
	proj := projectSwarmForUI(&snap)
	expected, err := cogitamus.PlanWithConstraints(snap.GoalPurpose, snap.Constraints)
	if err != nil || len(expected) < 3 || !reflect.DeepEqual(proj.PlanPreview, expected) {
		t.Fatalf("UI diverged from local planner: %+v %v", proj.PlanPreview, err)
	}
	after, err := json.Marshal(snap)
	if err != nil || !bytes.Equal(after, before) || len(proj.Tasks) != 0 || len(proj.TaskOrder) != 0 {
		t.Fatal("preview affected authoritative task state")
	}
	for _, change := range []func(*swarm.SwarmSnapshot){
		func(s *swarm.SwarmSnapshot) { s.Planner = "" },
		func(s *swarm.SwarmSnapshot) { s.Status = "completed" },
		func(s *swarm.SwarmSnapshot) { s.Lineage = &swarm.SwarmLineage{ParentSwarmID: "parent", Depth: 1} },
		func(s *swarm.SwarmSnapshot) { s.GoalPurpose = "" },
		func(s *swarm.SwarmSnapshot) { s.Archived = true },
		func(s *swarm.SwarmSnapshot) { s.Paused = true },
	} {
		other := snap
		change(&other)
		if len(projectSwarmForUI(&other).PlanPreview) != 0 {
			t.Fatalf("ineligible root received a plan: %+v", other)
		}
	}
	snap.BoardSeq++
	snap.Tasks = map[string]*swarm.TaskRecord{"signed": {Name: "signed"}}
	cur := projectSwarmForUI(&snap)
	delta, ok := buildSwarmUIDelta(proj, cur)
	if !ok || len(cur.PlanPreview) != 0 || len(delta.TasksUpsert) != 1 {
		t.Fatal("missing signed replacement")
	}
	raw, err := json.Marshal(delta.Patch)
	if err != nil || !bytes.Contains(raw, []byte(`"plan_preview":null`)) {
		t.Fatalf("stale plan was not cleared: %s %v", raw, err)
	}
}

func TestProvisionalGraph_JSRuntime(t *testing.T) {
	body := `
const N = window.__nectere;
const paintEvents = [], frames = [];
const timers = new Map(); let timerId = 0;
window.setTimeout = fn => { const id = ++timerId; timers.set(id, fn); return id; };
window.clearTimeout = id => timers.delete(id);
window.CustomEvent = class { constructor(type, init) { this.type = type; this.detail = init.detail; } };
window.dispatchEvent = ev => paintEvents.push(ev);
window.requestAnimationFrame = fn => { frames.push(fn); return frames.length; };
const flushFrames = () => { for (let i = 0; i < 12 && frames.length; i++) frames.splice(0).forEach(fn => fn()); };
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
const detailDlg = { id: 'plan-detail', open: false, close() { this.open = false; }, classList: { toggle() {}, add() {}, remove() {}, contains: () => false } };
Object.assign(byIdMap, {
  'swarm-svg': svgEl, 'swarm-graph-box': vpEl, 'swarm-graph-empty': emptyEl,
  'btn-swarm-peek-coord': coordBtn, 'btn-swarm-peek-origin': originBtn,
  'sw-outcome': outcomeDlg, 'plan-detail': detailDlg,
});
document.getElementById = id => byIdMap[id] || null;
document.querySelectorAll ||= () => [];
setSurfaceDims(900, 700);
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
  swarm_id: 'sw-empty', title: 'Draft plan', goal_purpose: 'Build an API and verify behavior.', status: 'active',
  coordinator_conversation_id: 'conv-coord-empty', members: {}, task_order: [], tasks: {},
};
N.state.activeSwarm = emptySw;
N.state.selectedSwarmId = 'sw-empty';
render();
const goalCard = svgEl.querySelector('[data-node-key="goal:sw-empty"]');
assert(goalCard && goalCard.getAttribute('data-hop-always') === 'true', 'empty goal card keeps hop visible');
clickEl(goalCard, 1);
assert(opened.length === 2 && opened[1] === 'conv-coord-empty', 'goal click opens coordinator conv');
assert(!N.state.selectedSwarmItem, 'goal does not select a task');
const preview = svgEl.querySelector('[data-node-key="preview:0"]');
assert(preview && preview.querySelector('.node-title').textContent === 'Build an API', 'preview derives a step from the goal');
assert(preview.querySelector('.node-sub').textContent === 'Provisional', 'preview is labeled');
clickEl(preview);
assert(!N.state.selectedSwarmItem, 'preview cannot select a task');
flushFrames();
assert(paintEvents.some(e => e.type === 'nectere:graph-paint' && e.detail.swarmId === 'sw-empty' && e.detail.kind === 'provisional'), 'provisional presentation proxy emitted');
// Same root, goal and board sequence. The graph cache must now reflect
// actual inferred dependencies, even before the first task arrives.
emptySw.planner = 'cogitamus';
emptySw.plan_preview = [
  { name: 'a', purpose: 'Read only. Measure tides', acceptance: 'Stay on shore.' },
  { name: 'b', purpose: 'Read only. Check rigging' },
  { name: 'c', purpose: 'Read only. Rank moorings', depends_on: ['a', 'b'] },
];
render();
const inferred = svgEl.querySelector('[data-node-key="preview:0"]');
assert(inferred.querySelector('.node-title').textContent === 'Measure tides', 'model purpose replaces text fragments');
assert(inferred.getAttribute('aria-label').includes('Provisional · Cogitamus'), 'model preview identified');
const inferredEdges = () => svgEl.querySelectorAll('.g-edge').map(e => e.getAttribute('data-edge-key'));
assert(inferredEdges().includes('goal:sw-empty->preview:0:preview') && inferredEdges().includes('goal:sw-empty->preview:1:preview'), 'two roots');
assert(inferredEdges().includes('preview:0->preview:2:preview') && inferredEdges().includes('preview:1->preview:2:preview'), 'inferred join');
assert(!inferredEdges().includes('goal:sw-empty->preview:2:preview'), 'no fabricated shortcut');
clickEl(inferred);
assert(!N.state.selectedSwarmItem && !Object.keys(emptySw.tasks).length, 'inference has no task controls');
emptySw.is_remote = true;
render();
assert(svgEl.querySelector('[data-node-key="preview:0"]').querySelector('.node-title').textContent === 'Build an API', 'remote history ignores model preview');
emptySw.is_remote = false;
render();
emptySw.tasks = { real: { name: 'real', purpose: 'Implement launch', status: 'active' } };
emptySw.task_order = ['real']; render();
// No timer or animation-frame callbacks have run since the update.
assert(!svgEl.querySelector('[data-node-key="preview:0"]'), 'preview disappears before timers run');
assert(!inferredEdges().some(k => k.includes('preview:')), 'inferred edges immediately removed');
const realCard = svgEl.querySelector('[data-node-key="task:real"]');
assert(realCard, 'real task rendered before timers run');
flushFrames(); clickEl(realCard);
assert(N.state.selectedSwarmItem?.kind === 'task' && N.state.selectedSwarmItem?.id === 'real', 'real task selects inspector');
assert(paintEvents.some(e => e.type === 'nectere:graph-paint' && e.detail.swarmId === 'sw-empty' && e.detail.kind === 'authoritative'), 'authoritative presentation proxy emitted');
emptySw.tasks = {}; emptySw.task_order = []; emptySw.status = 'completed';
N.state.selectedSwarmItem = null; render(); flushFrames();
assert(!svgEl.querySelector('[data-node-key="preview:0"]'), 'finished empty swarm has no provisional step');
assert(!svgEl.querySelector('[data-node-key="goal:sw-empty"]'), 'finished empty swarm has no provisional goal');


`
	runJSHarness(t, "provisional_graph", appJSFamilyModules("store", "format", "api", "ui", "graph", "swarm"), false, graphDOMShim, body)
}
