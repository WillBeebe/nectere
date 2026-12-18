package server

import (
	"os"
	"testing"
)

func TestFariApplicationEffects(t *testing.T) {
	fixture, err := os.ReadFile("../../docs/plans/fari-ui/contract.json")
	if err != nil {
		t.Fatal(err)
	}
	runJSHarness(t, t.Name(), []string{"assets/js/03_fari_surface.js", "assets/js/03_fari_application.js"}, false, fariSurfaceDOMHarness,
		"const {plan, input} = "+string(fixture)+";\n"+fariMachineFixture+`
runPromise((async () => {
  const app = window.__nectere.fariApplication;
  const host = document.createElement('div');
  let scope = 'one', state = {tag:'Empty'}, model = clone(input), bad = false;
  const log = [], errors = [], jobs = [];
  const read = () => { if (bad) throw Error('read failed'); return {state, model, scope}; };
  const live = app.mount(host, v2, {entry:'task_steps', read,
    commit:(next, action) => { log.push('commit:'+action.id); state = next; },
    effects:{ToggleTask:(next, action, context) => {
      log.push('effect:'+action.id); return new Promise((resolve,reject) => jobs.push({resolve,reject,context}));
    }}, onError:e => errors.push(e.message)});
  assert(!log.length && !jobs.length, 'boot has no effects');
  flush();
  const group = host.children[1], a = group.children[1], b = group.children[2];
  a.click();
  assert(log.join(',') === 'commit:test,effect:test', 'commit precedes effect synchronously');
  b.click(); a.click();
  assert(log.join(',') === 'commit:test,effect:test,commit:review,commit:test', 'serial commits while effect runs');
  live.refresh(); live.refresh();
  assert(jobs.length === 1, 'refresh does not execute effects');
  jobs[0].resolve();
  await Promise.resolve(); await Promise.resolve(); await Promise.resolve();
  assert(log[log.length-1] === 'effect:test' && jobs.length === 2, 'latest pending effect wins');
  jobs[1].reject(Error('effect failed'));
  await Promise.resolve(); await Promise.resolve(); await Promise.resolve();
  assert(errors.join(',') === 'effect failed', 'live effect errors reported');
  a.click();
  assert(jobs.length === 3, 'queue continues after failure');
  scope = 'two';
  live.refresh();
  assert(jobs[2].context.signal.aborted, 'scope change aborts old effect');
  jobs[2].reject(Error('stale'));
  await Promise.resolve(); await Promise.resolve(); await Promise.resolve();
  assert(errors.length === 1, 'stale rejection ignored');
  a.click();
  assert(jobs.length === 4 && jobs[3].context.scope === 'two', 'new scope effect');
  const before = log.length;
  scope = 'three';
  a.click();
  assert(log.length === before, 'old staged intent rejected on scope change');
  assert(jobs[3].context.signal.aborted, 'intent detects changed scope');
  bad = true;
  assert(!live.refresh() && host.children.length > 0 && errors.includes('read failed'), 'adapter failure preserves UI');
  bad = false;
  state = {tag:'Selected',id:''};
  assert(!live.refresh() && host.children.length > 0, 'invalid state preserves UI');
  state = {tag:'Empty'};
  model.percent = 200;
  assert(!live.refresh() && host.children.length > 0, 'invalid model preserves UI');
  model = clone(input);
  live.detach();
  const count = errors.length;
  jobs[3].reject(Error('detached'));
  await Promise.resolve(); await Promise.resolve(); await Promise.resolve();
  assert(errors.length === count && !live.refresh() && !host.children.length, 'detach cancels callbacks');
  let threw = false;
  try { app.mount(host,v2,{read,commit:()=>{},effects:{Missing:()=>{}}}); } catch (_) { threw = true; }
  assert(threw, 'unknown effect rejected');
  const preserved = document.createElement('div'), child = document.createElement('span');
  preserved.insertBefore(child, null);
  try { app.mount(preserved,v2,{read:()=>{throw Error('initial');},commit:()=>{}}); } catch (_) {}
  assert(preserved.children[0] === child, 'initial adapter failure preserves host');
  let commits = 0, effects = 0, failures = [], saved = {tag:'Empty'}, where = 'x';
  const second = app.mount(preserved,v2,{read:()=>({state:saved,model:input,scope:where}),
    commit:()=>{commits++; throw Error('commit failed');},
    effects:{ToggleTask:()=>{effects++;}},onError:e=>failures.push(e.message)});
  flush();
  preserved.children[1].children[1].click();
  assert(commits === 1 && effects === 0 && failures[0] === 'commit failed', 'failed commit has no effect');
  assert(preserved.children.length > 0, 'failed commit leaves UI intact');
  second.detach();
  let rejectOld, events = [];
  const third = app.mount(preserved,v2,{read:()=>({state:saved,model:input,scope:where}),
    commit:n=>{saved=n;}, effects:{ToggleTask:()=>new Promise((resolve,reject)=>{rejectOld=reject;})},
    onError:e=>events.push(e.message)});
  flush();
  preserved.children[1].children[1].click();
  where = 'y';
  rejectOld(Error('obsolete without refresh'));
  await Promise.resolve(); await Promise.resolve(); await Promise.resolve();
  assert(!events.length, 'unrefreshed scope switch suppresses stale error');
  third.detach();

  // A view failure after a successful commit must not lose persistence.
  let view = clone(input), selection = {tag:'Empty'}, area = 'first';
  let writes = [], problems = [], release;
  const fourth = app.mount(preserved,v2,{read:()=>({state:selection,model:view,scope:area}),
    commit:n=>{selection=n; view.percent=200;},
    effects:{ToggleTask:(next, action, ctx)=>{writes.push({next,ctx}); return new Promise(r=>{release=r;});}},
    onError:e=>problems.push(e.message)});
  flush();
  preserved.children[1].children[1].click();
  assert(selection.tag === 'Selected' && writes.length === 1 && problems.length === 1,
    'successful commit dispatches effect despite failed refresh');
  assert(preserved.children.length > 0 && !writes[0].ctx.signal.aborted, 'old view and live signal retained');
  area = 'second';
  assert(!fourth.refresh() && writes[0].ctx.signal.aborted, 'invalid new-scope view aborts old work');
  view = clone(input);
  preserved.children[1].children[1].click();
  assert(writes.length === 1, 'invalid scope was never staged and old action cannot commit');
  release();
  await Promise.resolve(); await Promise.resolve(); await Promise.resolve();
  fourth.detach();

  // If the commit itself changes scope, its effect must not escape to that scope.
  area = 'first'; selection = {tag:'Empty'}; view = clone(input); writes = [];
  const fifth = app.mount(preserved,v2,{read:()=>({state:selection,model:view,scope:area}),
    commit:n=>{selection=n; area='second'; view.percent=200;},
    effects:{ToggleTask:()=>{writes.push('effect');}}, onError:()=>{}});
  flush();
  preserved.children[1].children[1].click();
  assert(selection.tag === 'Selected' && !writes.length, 'scope switch in commit suppresses stale effect');
  fifth.detach();

  // A transient read failure after commit must retain the effect for recovery.
  for (const recoveredScope of ['first', 'second']) {
    let unavailable = false, calls = [], errorsOnRead = [];
    area = 'first'; selection = {tag:'Empty'}; view = clone(input);
    const sixth = app.mount(preserved,v2,{
      read:()=>{ if (unavailable) throw Error('temporarily unavailable'); return {state:selection,model:view,scope:area}; },
      commit:n=>{ selection=n; unavailable=true; },
      effects:{ToggleTask:(next, action, ctx)=>calls.push({next,scope:ctx.scope})},
      onError:e=>errorsOnRead.push(e.message)});
    flush();
    preserved.children[1].children[1].click();
    assert(selection.tag === 'Selected' && !calls.length && errorsOnRead.length > 0,
      'read failure retains accepted effect');
    unavailable = false;
    area = recoveredScope;
    assert(sixth.refresh(), 'adapter recovery refreshes');
    assert(calls.length === (recoveredScope === 'first' ? 1 : 0),
      'retry only in original scope');
    sixth.refresh();
    assert(calls.length === (recoveredScope === 'first' ? 1 : 0), 'recovery does not duplicate effect');
    sixth.detach();
    await Promise.resolve(); await Promise.resolve(); await Promise.resolve();
  }
})());
`)
}
