package server

import (
	"os"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/tasksteps"
)

// Give the shared dashboard harness native move semantics and count actual
// node writes, including the ones that don't go through innerHTML.
const fariSurfaceDOMHarness = scalePanelDOMHarness + `
if (typeof globalThis.AbortController !== 'function') {
  globalThis.AbortController = class AbortController {
    constructor() {
      this.signal = {
        aborted: false,
        listeners: [],
        addEventListener(t, fn) { if (t === 'abort') this.listeners.push(fn); },
        removeEventListener(t, fn) { if (t === 'abort') this.listeners = this.listeners.filter(f => f !== fn); },
      };
    }
    abort() {
      if (this.signal.aborted) return;
      this.signal.aborted = true;
      for (const fn of this.signal.listeners.slice()) fn();
    }
  };
}
const ticks = new Map();
let nextID = 0, writes = 0;
globalThis.requestAnimationFrame = fn => { ticks.set(++nextID, fn); return nextID; };
globalThis.cancelAnimationFrame = id => ticks.delete(id);
function flush() {
  const tasks = Array.from(ticks.values());
  ticks.clear();
  for (const task of tasks) task();
}
document.createTextNode = value => ({nodeValue:value, parentNode:null});
document.createElement = tag => {
  const el = makeScaleEl(tag, '', '');
  Object.defineProperty(el, 'childNodes', {get: () => el.children});
  el.removeEventListener = (type, fn) => { el.listeners[type] = el.listeners[type].filter(f => f !== fn); };
  el.replaceChildren = () => { while (el.firstChild) el.removeChild(el.firstChild); };
  const insert = el.insertBefore;
  el.insertBefore = (n, ref) => {
    if (n.parentNode) n.parentNode.removeChild(n);
    return insert(n, ref);
  };
  for (const name of ['insertBefore', 'removeChild', 'setAttribute', 'removeAttribute']) {
    const fn = el[name];
    el[name] = (...args) => { writes++; return fn(...args); };
  }
  return el;
};
const clone = obj => JSON.parse(JSON.stringify(obj));
function expectError(fn, name) {
  let err;
  try { fn(); } catch(e) { err = e; }
  assert(err && err.message.includes('Fari surface:'), 'expected rejection of ' + name);
}
`

func runFariSurfaceTest(t *testing.T, body string) {
	t.Helper()
	fixture, err := os.ReadFile("../../docs/plans/fari-ui/contract.json")
	if err != nil {
		t.Fatal(err)
	}
	runJSHarness(t, t.Name(), []string{"assets/js/03_fari_surface.js"}, false, fariSurfaceDOMHarness,
		"const {plan, input, expected} = "+string(fixture)+";\nconst generated = "+tasksteps.PlanJSON()+
			";\nconst ui = window.__nectere.fariSurface;\n"+body)
}

func TestFariSurfaceContract(t *testing.T) {
	runFariSurfaceTest(t, `
const project = ui.compile(plan, 'task_steps');
const frame = project(input);
assert(JSON.stringify(frame.bindings) === JSON.stringify(expected.bindings), 'intent table matches ABI');
function escape(v) {
  return v.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&#34;').replace(/'/g, '&#39;');
}
function serialize(nodes) {
  return nodes.map(n => '<' + n.tag + Object.entries(n.attrs).map(([k,v]) => ' ' + k + '="' + escape(v) + '"').join('')
    + '>' + serialize(n.children) + '</' + n.tag + '>').join('');
}
assert(serialize(frame.nodes) === expected.html, 'fixture tree and escaped HTML');
const production = ui.project(generated, input);
assert(serialize(production.nodes) === expected.html, 'emitted plan produces the same tree');
const normalize = rows => JSON.stringify(rows, (_, obj) =>
  obj && typeof obj === 'object' && !Array.isArray(obj) ? Object.fromEntries(Object.entries(obj).sort(([a],[b]) => a.localeCompare(b))) : obj);
assert(normalize(production.bindings) === normalize(expected.bindings), 'emitted plan binds the same actions');
assert(!project({...input, segments:[]}).nodes.length, 'empty window');
const large = Array.from({length:64}, (_, i) => ({...input.segments[1], key:'k'+i, label:'&'.repeat(256)}));
assert(project({...input, segments:large}).bindings.length === 64, 'maximum escaped labels fit');
const passive = {...input.segments[0], target:{tag:'Passive'}};
const view = project({...input, segments:[passive, input.segments[1]]});
assert(view.bindings.length === 1 && view.bindings[0].slot === 0 && view.bindings[0].intent.id === 'test', 'no passive slots');
assert(view.nodes[1].children[0].attrs.role === 'img', 'passive segment still has an accessible role');
const invalid = [
  m => m.percent = 101, m => m.style = 'hatch', m => m.extra = true, m => m.segments = [...large,passive],
  m => m.segments[0].target.tag = 'Missing', m => m.segments[0].key = 't2',
  m => m.segments[0].label = 'π'.repeat(129), m => m.segments[0].label = '\ud800',
  m => m.segments[0].label = 'x\r', m => m.segments[0].label = 'x\0', m => m.segments[0].label = '\u0085',
  m => m.segments[0].selected = 1, m => m.segments[0].target.id = 'π',
  m => m.segments[0].target = Object.create(m.segments[0].target)
];
for (const mutate of invalid) {
  const model = clone(input);
  mutate(model);
  expectError(() => project(model), mutate.toString());
}
const root = document.createElement('div');
for (const mutate of [
  p => p.abi = 'future', p => p.profile = 'other', p => p.types.Loop = ['record', {self:'Loop'}],
  p => p.body.push(['exec']), p => p.tables.tone.Running = 'a b',
  (p,a) => a.Passive[0][1] = 'script', (p,a) => a.Passive[0][2].onclick = 'no',
  (p,a) => a.Passive[0][2].style = 'display:none', (p,a) => a.Passive[0][2].title = ['get','s.target.id'],
  (p,a) => a.Task[0][2].class = ['get','s.label'], (p,a) => a.Task[0][2].title = ['get','m.__proto__'],
  (p,a) => a.Task[0][4][0] = 'Other', (p,a) => a.Task[0][4][1].extra = true, (p,a) => delete a.Passive
]) {
  const bad = clone(plan);
  mutate(bad, bad.body[0][2][1][3][0][4][0][2]);
  expectError(() => ui.mount(root,bad), mutate.toString());
}
assert(!root.listeners.click, 'no handler installed on plan failure');
`)
}

func TestFariSurfaceLifecycle(t *testing.T) {
	runFariSurfaceTest(t, `
const host = document.createElement('div'), fallback = document.createElement('button');
const calls = [], errors = [];
const live = ui.mount(host, plan, {entry:'task_steps', onIntent:(x, meta) => calls.push({x, meta}),
  onError:e => errors.push(e), focusFallback:fallback});
const model = clone(input);
assert(live.stage(model), 'accept initial input');
model.segments[1].label = 'unscheduled mutation';
assert(!host.children.length && ticks.size === 1, 'defer writes');
flush();
const group = host.children[1];
const button = group.children[1];
assert(button.getAttribute('aria-label') === input.segments[1].label, 'stage isolates submitted model');
assert(group.children[2].getAttribute('aria-label') === 'Review <API> · blocked', 'raw text set once');
assert(group._setHtmlCount === 0 && host._setHtmlCount === 0, 'only DOM operations');
button.click();
assert(calls.length === 1 && calls[0].x.id === 'test' && calls[0].meta.key === 't2', 'typed activation');
const before = writes;
live.stage({...input, percent:50});
button.click();
assert(calls.length === 1 && ticks.size === 1, 'stale action declined while pending');
live.stage(input);
flush();
assert(writes === before, 'A B A has no DOM writes');
const changed = clone(input);
changed.segments[1].target.generation = '3';
button.dispatchEvent({type:'pointerdown'});
live.stage(changed);
flush();
button.click();
assert(calls.length === 1, 'action changed under an in-flight pointer gesture');
button.dispatchEvent({type:'pointerdown'});
live.stage(changed);
assert(!ticks.size, 'redundant updates do not block new actions');
button.click();
assert(writes === before && calls[1].x.generation === '3', 'binding changes without repaint');
assert(calls[1].meta.revision > calls[0].meta.revision, 'revision advanced');
button.focus();
changed.segments.reverse();
live.stage(changed);
flush();
assert(group.children[2] === button && document.activeElement === button, 'keyed move preserves focused element');
button.click();
assert(calls[2].meta.slot === 2 && calls[2].x.id === 'test', 'binding follows reorder');
button.setAttribute('data-fari-slot', '0');
button.click();
assert(calls.length === 3, 'DOM attribute cannot redirect an action');
button.setAttribute('data-fari-slot','2');
changed.segments[2].target = {tag:'Passive'};
live.stage(changed);
flush();
button.click();
assert(group.children[2].tagName === 'SPAN' && calls.length === 3, 'retire removed button');
assert(document.activeElement === group.children[3], 'focus advances to nearby action');
live.stage(input);
const late = Array.from(ticks.values())[0];
live.setVisible(false);
live.stage({...input,percent:53});
late();
assert(ticks.size === 0 && host.children[0].getAttribute('value') === '25', 'hidden mounts do not commit');
group.children[0].click();
assert(calls.length === 3, 'hidden mount cannot activate');
live.setVisible(true);
flush();
assert(host.children[0].getAttribute('value') === '53', 'show only newest model');
group.children[0].focus();
live.stage({...input, segments:[]});
flush();
assert(!host.children.length && document.activeElement === fallback, 'empty focus fallback');
live.stage(input);
const staleTick = Array.from(ticks.values())[0];
live.detach();
staleTick();
assert(!live.stage(input) && !host.children.length && !host.listeners.click.length && !errors.length, 'detached forever');
const broken = ui.mount(host, plan, {onError:e => errors.push(e)});
broken.stage(input);
flush();
assert(!broken.stage({...input,percent:150}) && errors.length === 1 && !host.children.length, 'fail closed');
assert(!broken.stage(input) && !host.listeners.click.length, 'failure detaches once');
`)
}

func TestFariSurfaceTextAndGuard(t *testing.T) {
	runFariSurfaceTest(t, `
// Exercise a second shape without a loop, CSS lookup table or application adapter.
const notice = {
  abi:'fari.html/1', profile:'dashboard-v1', entry:'notice', input:'Notice', intent:'Action',
  types:{
    Notice:['record',{visible:'Bool', busy:'Bool', text:['ascii',1,128]}],
    Action:['choice',{Acknowledge:{id:['ascii',1,16], message:['utf8',1,128]}}]
  },
  tables:{},
  body:[['when','m.visible', [
    ['el','span',{},[['text',['get','m.text']]]],
    ['el','button',{'type':'button','aria-label':'Got it',disabled:['get','m.busy']},
        [['text','Got it']],['Acknowledge',{id:'first',message:['get','m.text']}]]
  ]]]
};
const model = {visible:true,busy:true,text:'<label>'};
const host = document.createElement('div');
const calls = [];
const live = ui.mount(host, notice, {onIntent:(intent, meta) => calls.push({intent, meta})});
live.stage(model);
flush();
const action = host.children[1];
assert(host.children[0].firstChild.nodeValue === '<label>', 'literal text node');
assert(action.getAttribute('disabled') === '' && action.getAttribute('data-fari-slot') === null, 'disabled without binding');
action.click();
assert(!calls.length, 'no disabled activation');
model.busy = false;
model.text = 'OK';
live.stage(model);
flush();
assert(host.children[1] === action && action.getAttribute('disabled') === null, 'enable existing button');
assert(host.children[0].firstChild.nodeValue === 'OK', 'patch text');
action.click();
assert(calls.length === 1 && calls[0].meta.key === '@1' && calls[0].intent.message === 'OK', 'static action key and payload');
live.stage({...model, visible:false});
flush();
assert(!host.children.length, 'when retires subtree');
live.detach();
`)
}

// The /1 contract remains a runnable view without a machine. Exercise /2 with
// a synthetic transition table so invalid and unrendered arms can be tested
// independently of the checked Go package.
const fariMachineFixture = `
const v2 = clone(plan);
v2.abi = 'fari.html/2';
v2.types.Selection = ['choice',{Empty:{},Selected:{id:'Key'}}];
v2.types.Intent[1].ClearSelection = {};
const pick = ['make','Selected',{id:['get','event.id']}];
const clear = ['make','Empty',{}];
const keep = ['state'];
v2.machine = {
  state:'Selection',update:'update',initial:{tag:'Empty'},
  cases:{
    Empty:{ToggleTask:pick,ClearSelection:keep},
    Selected:{ToggleTask:['ifEq',['get','state.id'],['get','event.id'],clear,pick],ClearSelection:clear}
  }
};
`

func TestFariSurfaceMachine(t *testing.T) {
	runFariSurfaceTest(t, fariMachineFixture+`
assert(ui.compile(plan).machine === null, 'legacy plan has no hidden state');
expectError(() => ui.machine(plan), 'missing machine');
const project = ui.compile(v2, 'task_steps');
const [a,b] = project(input).bindings.map(binding => Object.freeze(binding.intent));
const host = document.createElement('div');
const live = ui.mount(host, v2, {entry:'task_steps'});
for (const machine of [ui.machine(v2,'task_steps'), project.machine, live.machine]) {
  const zero = Object.freeze(machine.initial());
  assert(zero.tag === 'Empty' && machine.initial() !== zero, 'fresh initial state');
  const kept = machine.update(zero,{tag:'ClearSelection'});
  assert(kept.tag === 'Empty' && kept !== zero, 'preserve without aliasing');
  const first = Object.freeze(machine.update(zero,a));
  const second = machine.update(first,b);
  assert(first.tag === 'Selected' && first.id === a.id && second.id === b.id, 'select and change');
  assert(machine.update(first,a).tag === 'Empty', 'same key clears');
  assert(machine.update(second,{tag:'ClearSelection'}).tag === 'Empty', 'explicit clear');
  assert(!ticks.size && !host.children.length, 'transition has no render side effects');
  for (const event of [null, {}, Object.create(a), {...a, id:''}, {...a, extra:1},
      {...a,generation:1}, {tag:'ToggleTask',id:a.id}, {tag:'ClearSelection',id:a.id}]) {
    expectError(() => machine.update(zero,event), 'invalid event');
  }
  for (const state of [null, {}, {tag:'Other'}, {tag:'Selected'}, {tag:'Empty',extra:true}, {...first,id:'π'}]) {
    expectError(() => machine.update(state,a), 'invalid state');
  }
}
live.detach();

// A different model exercises enum identity, UTF-8 text, booleans, ranges,
// and eight nested comparisons across both state and event fields.
const kinds = {tone:'Color', title:['utf8',1,12], shown:'Bool', count:['range',0,10]};
const args = source => Object.fromEntries(Object.keys(kinds).map(k => [k,['get',source+'.'+k]]));
const save = ['make','Saved',args('event')];
let compare = keep;
for (let i=0; i<8; i++) {
  const k = Object.keys(kinds)[i%4];
  compare = ['ifEq',['get','state.'+k],['get','event.'+k],compare,save];
}
const colors = {
  abi:'fari.html/2',profile:'dashboard-v1',entry:'colors',input:'Form',intent:'Action',
  types:{Form:['record',kinds],Color:['enum','Blue','Red'],
    Action:['choice',{Save:kinds}],Choice:['choice',{Idle:{},Saved:kinds}]},
  tables:{}, body:[['el','button',{type:'button','aria-label':'Pick'},[],['Save',args('m')]]],
  machine:{state:'Choice',update:'apply',initial:{tag:'Idle'},cases:{Idle:{Save:save},Saved:{Save:compare}}}
};
const palette = ui.compile(colors);
const machine = palette.machine;
const picked = palette({tone:'Blue',title:'α',shown:false,count:3}).bindings[0].intent;
const old = machine.update(machine.initial(),picked);
assert(old.tag === 'Saved' && old.tone === 'Blue' && old.title === 'α' && !old.shown && old.count === 3, 'typed payload');
assert(machine.update(old,picked).tag === 'Saved', 'all eight guards');
assert(machine.update(old,{...picked,tone:'Red'}).tone === 'Red', 'different enum value');
assert(machine.update(old,{...picked,count:4}).count === 4, 'different number');
assert(machine.update(old,{...picked,shown:true}).shown, 'different boolean');
assert(machine.update(old,{...picked,title:'β'}).title === 'β', 'different text');
expectError(() => machine.update(old,{...picked,count:11}), 'out-of-range number');
expectError(() => machine.update(old,{...picked,tone:'Yellow'}), 'unknown enum case');
for (const mutate of [
  p => p.machine.cases.Saved.Save = ['ifEq',['get','state.tone'],['get','event.tone'],keep,compare],
  p => p.body[0][4][1].tone = 'Blue',
  p => { p.types.OtherColor = ['enum','Blue','Red']; p.types.Form[1].tone = 'OtherColor'; },
  p => { p.types.OtherColor = ['enum','Blue','Red']; p.types.Choice[1].Saved.tone = 'OtherColor'; }
]) {
  const bad = clone(colors);
  mutate(bad);
  expectError(() => ui.compile(bad), 'depth, enum literal or nominal mismatch');
}
`)
}

func TestFariSurfaceMachineRejectsBadPlans(t *testing.T) {
	runFariSurfaceTest(t, fariMachineFixture+`
const host = document.createElement('div');
for (const mutate of [
  p => delete p.machine,
  p => p.abi = 'fari.html/1',
  p => p.machine.extra = true,
  p => p.machine.state = 'Intent',
  p => p.machine.update = 'window.update',
  p => p.machine.initial = {tag:'Selected',id:'a'},
  p => p.machine.initial.tag = 'Unknown',
  p => delete p.machine.cases.Selected,
  p => delete p.machine.cases.Selected.ClearSelection,
  p => p.machine.cases.Empty.Missing = keep,
  p => p.machine.cases.Selected.ClearSelection = ['state','x'],
  p => p.machine.cases.Empty.ToggleTask = ['make','Empty',{id:['get','event.id']}],
  p => p.machine.cases.Empty.ToggleTask = ['make','Missing',{}],
  p => p.machine.cases.Empty.ToggleTask = ['make','Selected',{}],
  p => p.machine.cases.Empty.ToggleTask[2].id = 'a',
  p => p.machine.cases.Empty.ToggleTask[2].id = ['get','m.percent'],
  p => p.machine.cases.Empty.ToggleTask[2].id = ['get','event.generation'],
  p => p.machine.cases.Selected.ToggleTask[2] = ['get','event.generation'],
  p => p.machine.cases.Selected.ToggleTask[2] = ['get','state.id.name'],
  p => p.machine.cases.Selected.ToggleTask[3] = ['execute'],
  p => p.machine.cases.Selected.ToggleTask[4] = ['make','Selected',{id:['get','event.constructor']}],
  p => p.body[0][2][1][3][0][4][0][2].Task[0][4][1].generation = ['get','s.target.id'],
  p => p.body[0][2][1][3][0][4][0][2].Task[0][4][1].generation = '',
  p => p.types.Intent[1].ClearSelection.bad = 'Segment',
  p => p.types.Selection[1].Selected.extra = ['window','Key',2],
  p => { for (let i=0;i<255;i++) p.types.Selection[1].Selected['v'+i] = 'Bool'; },
  p => { for (let i=0;i<22;i++) p.types.Intent[1].ClearSelection['v'+i] = ['utf8',1,256]; },
  p => {
    for (let i=0;i<127;i++) {
      p.types.Selection[1]['S'+i] = {};
      p.machine.cases['S'+i] = {ToggleTask:keep,ClearSelection:keep};
    }
  }
]) {
  const bad = clone(v2);
  mutate(bad);
  for (const operation of [ui.machine, ui.compile, p => ui.mount(host,p)]) {
    expectError(() => operation(bad), mutate.toString());
  }
}
assert(!host.listeners.click && !ticks.size, 'no activation before complete validation');
`)
}
