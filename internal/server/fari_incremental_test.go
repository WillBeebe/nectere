package server

import "testing"

func TestFariIncrementalRows(t *testing.T) {
	runFariSurfaceTest(t, `
const originalTest = RegExp.prototype.test;
let labels = 0;
RegExp.prototype.test = function(value) {
  if (this.source.includes('White_Space')) labels++;
  return originalTest.call(this, value);
};
const host = document.createElement('div'), calls = [], errors = [];
const live = ui.mount(host, plan, {onIntent:(intent, meta) => calls.push({intent, meta}), onError:e => errors.push(e)});
const model = clone(input);
live.stage(model); flush();
assert(labels === 6, 'initial projection evaluates all four rows');
labels = 0;
model.segments[1].target.generation = '9';
live.stage(model); flush();
assert(labels === 3, 'only changed row is evaluated');
host.children[1].children[1].click();
assert(calls[0].intent.generation === '9' && calls[0].meta.slot === 1, 'updated intent');
labels = 0;
model.segments.reverse();
live.stage(model); flush();
assert(labels === 2, 'reordered rows reuse cached projections across slot shifts');
assert(host.children[1].children[2].getAttribute('data-fari-slot') === '2', 'reordered row slot attribute updated');
host.children[1].children[2].click();
assert(calls[1].intent.generation === '9' && calls[1].meta.slot === 2, 'reordered intent');
labels = 0;
model.percent = 30;
live.stage(model); flush();
assert(labels === 6, 'parent change invalidates row projections');
// A canceled staged frame never becomes the source of cached projections.
const pending = clone(model); pending.segments[0].label = 'pending';
live.stage(pending); live.stage(model); flush();
assert(host.children[1].children[0].getAttribute('aria-label') !== 'pending', 'cancel preserves committed rows');
const invalid = clone(model); invalid.segments[0].selected = 1;
assert(!live.stage(invalid) && errors.length === 1 && !host.children.length, 'full validation and fail closed');
RegExp.prototype.test = originalTest;
`)
}

func TestFariIncrementalParentAndIsolation(t *testing.T) {
	runFariSurfaceTest(t, `
const p = clone(plan);
p.types.Steps[1].heading = ['utf8',1,100];
const arms = p.body[0][2][1][3][0][4][0][2];
arms.Task[0][2]['aria-label'] = ['get','m.heading'];
arms.Passive[0][2]['aria-label'] = ['get','m.heading'];
const a = {...clone(input), heading:'first'}, b = clone(a);
const host = document.createElement('div'), other = document.createElement('div');
const live = ui.mount(host, p), second = ui.mount(other, p);
live.stage(a); second.stage(b); flush();
a.heading = 'second'; live.stage(a); flush();
assert(host.children[1].children[0].getAttribute('aria-label') === 'second', 'root dependency refreshed');
assert(other.children[1].children[0].getAttribute('aria-label') === 'first', 'mounts isolated');
const projection = ui.compile(p)(a);
assert(projection.nodes[1].children[0].attrs['aria-label'] === 'second' && !('rows' in projection), 'compile remains stateless and compatible');
live.stage({...a,segments:[]}); flush();
live.stage(a); flush();
assert(host.children[1].children.length === 4, 'removed rows restored');
live.detach(); second.detach();
`)
}

func TestFariIncrementalBudgets(t *testing.T) {
	runFariSurfaceTest(t, `
const p = clone(plan);
const group = p.body[0][2];
for (let i = 0; i < 15; i++) group.unshift(clone(group[0]));
const rows = Array.from({length:64}, (_, i) => ({...clone(input.segments[0]), key:'k'+i}));
const host = document.createElement('div'), errors = [];
const live = ui.mount(host, p, {onError:e => errors.push(e)});
live.stage({...input,segments:rows.slice(0,63)}); flush();
assert(!errors.length, '80 elements accepted');
live.stage({...input,segments:rows}); flush();
assert(errors.length === 1 && !host.children.length, 'cached rows still count toward element budget');
const other = ui.mount(host, plan, {onError:e => errors.push(e)});
other.stage(input); flush();
const duplicate = clone(input); duplicate.segments[1].key = duplicate.segments[0].key;
other.stage(duplicate); flush();
assert(errors.length === 2 && !host.children.length, 'duplicate key rejected with cache');
`)
}
