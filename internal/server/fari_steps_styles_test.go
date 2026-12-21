package server

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/tasksteps"
)

func TestFariTaskStepsStyles(t *testing.T) {
	runJSHarness(t, t.Name(), []string{"assets/js/03_fari_surface.js", "assets/js/05_task_steps.js"}, false, fariSurfaceDOMHarness+`globalThis.__nectere = {_swarmInternals:{}};`, `const plan = `+tasksteps.PlanJSON()+`;
runPromise((async () => {
  const N = window.__nectere, styles = ['breakout','studio','pulse','equalizer','hatch','charge'];
  let body = JSON.stringify(plan), item = null, style = 'hatch', refreshes = 0;
  Object.defineProperty(globalThis, 'crypto', {configurable:true,value:{subtle:{digest:async () => new Uint8Array(32).fill(0xab).buffer}}});
  globalThis.fetch = async () => ({ok:true,arrayBuffer:async () => new TextEncoder().encode(body).buffer});
  const sw = {swarm_id:'sw1', tasks:{alpha:{name:'alpha',generation:1},beta:{name:'beta',generation:2}}};
  const bar = document.createElement('div'); bar.style.removeProperty = () => {};
  let currentRows = () => [
    {task:sw.tasks.alpha, bucket:'running', label:'Alpha', selected:item?.id==='alpha'},
    {task:sw.tasks.beta, bucket:'pending', label:'Beta', selected:item?.id==='beta'},
    {task:null, bucket:'ok', label:'Passive', selected:false},
  ];
  const C = N._swarmInternals; Object.assign(C, {
    view:() => ({activeSwarm:sw, selectedSwarmItem:item}), isRemoteSwarm:() => false,
    hasStore:() => false, domKeyCache:new WeakMap(), computeEffectiveProgress:() => ({}),
    renderSwarmStepBar:() => {refreshes++; C.fariSteps.render(bar,sw,style,50,currentRows());},
    stepSegClassForBucket:b => ({running:'is-work',pending:'is-wait',ok:'is-ok'})[b],
    applyStepSelection:next => {item=next; C.fariSteps.render(bar,sw,style,50,currentRows());},
  });
  const sha = 'ab'.repeat(32), wait = async predicate => {
    for (let i=0; i<30 && !predicate(); i++) await Promise.resolve();
    assert(predicate(), 'asynchronous plan load');
  };
  C.fariSteps.configure({mode:'steps', steps_sha256:sha});
  await wait(() => C.fariSteps.mounted()); flush();
  const buttons = () => bar.querySelectorAll('button');
  const first = buttons()[0]; first.click(); flush();
  assert(item?.id === 'alpha' && first.getAttribute('aria-pressed') === 'true', 'initial selection');
  for (const next of styles) {
    style = next;
    assert(C.fariSteps.render(bar,sw,style,50,currentRows()), 'surface owns ' + style); flush();
    assert(bar.children[1].getAttribute('class').split(' ').includes('style-' + style), 'correct theme for ' + style);
    assert(buttons()[0] === first && first.getAttribute('aria-pressed') === 'true' && item.id === 'alpha', 'stable selection for ' + style);
  }
  const before = C.fariSteps.status().transitions;
  sw.tasks.alpha.generation = 2;
  first.click();
  assert(C.fariSteps.status().transitions === before && item.id === 'alpha', 'stale generation rejected');
  C.fariSteps.render(bar,sw,style,50,currentRows()); flush();
  first.click(); flush();
  assert(item === null && C.fariSteps.status().transitions === before+1, 'new generation accepted');
  assert(!C.fariSteps.render(bar,sw,'unknown',50,currentRows()) && !C.fariSteps.mounted(), 'unknown style fallback');
  first.click(); assert(item === null, 'detached stale click');
  assert(C.fariSteps.render(bar,sw,'charge',50,currentRows()), 'remount valid style'); flush();
  C.fariSteps.configure(null);
  assert(!C.fariSteps.mounted(), 'configure null detaches');
  C.fariSteps.configure({mode:'compare', steps_sha256:sha});
  await wait(() => C.fariSteps.status().comparisons > 0);
  for (const next of styles) {
    style = next;
    assert(!C.fariSteps.render(bar,sw,style,50,currentRows()), 'comparison leaves fallback owner');
    assert(C.fariSteps.status().mismatches === 0, 'comparison classes, bindings and theme ' + style);
  }
  C.fariSteps.configure(null);
  const altered = clone(plan); altered.tables.theme.Hatch = 'style-studio';
  body = JSON.stringify(altered); style = 'hatch';
  C.fariSteps.configure({mode:'compare',steps_sha256:sha});
  await wait(() => C.fariSteps.status().comparisons > 0);
  assert(C.fariSteps.status().mismatches > 0, 'comparison detects wrong theme');
  C.fariSteps.configure({mode:'steps',steps_sha256:'00'.repeat(32)});
  await wait(() => C.fariSteps.status().failed);
  assert(!C.fariSteps.mounted() && refreshes > 0, 'digest mismatch falls back');
  C.fariSteps.configure(null);
  body = JSON.stringify({...plan,abi:'incompatible'});
  C.fariSteps.configure({mode:'steps',steps_sha256:sha});
  await wait(() => C.fariSteps.status().failed);
  assert(!C.fariSteps.mounted(), 'incompatible ABI falls back');
  C.fariSteps.configure(null);
})());`)
}
