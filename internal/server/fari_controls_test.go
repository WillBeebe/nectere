package server

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/memberfilter"
	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/stylepicker"
)

func TestFariControls(t *testing.T) {
	plans := `const plans = {member_filter:` + memberfilter.PlanJSON() + `,style_picker:` + stylepicker.PlanJSON() + `};`
	runJSHarness(t, t.Name(), []string{"assets/js/03_fari_surface.js", "assets/js/03_fari_application.js", "assets/js/05_fari_controls.js"}, false, fariSurfaceDOMHarness, plans+`
runPromise((async () => {
  const N = window.__nectere, names = Object.keys(plans), listeners = new Set(), actions = [], saves = [];
  let state = {sid:'one', ui:{memberStateFilter:'all'}, prefs:{progressStyle:'breakout'}};
  const changed = patch => { state = {...state, ...patch}; for (const fn of Array.from(listeners)) fn(state); };
  N.actions = {
    uiUpdated:patch => ({type:'ui',patch}),
  };
  N.store = {
    getState:() => state,
    subscribe:fn => { listeners.add(fn); return () => listeners.delete(fn); },
    dispatch:a => {
      actions.push(a);
      if (a.type === 'ui') changed({ui:{...state.ui,...a.patch}});
    }
  };
  N._swarmInternals = {view:() => ({activeSwarm:state.sid ? {swarm_id:state.sid} : null,
    memberStateFilter:state.ui.memberStateFilter})};
  N.ui = {setProgressStyle:(v,opts) => { assert(opts.persist === false,'optimistic style does not persist'); changed({prefs:{progressStyle:v}}); }};
  N.api = {savePrefs:v => { saves.push(v.progress_style); return Promise.resolve(); }};
  N.fariControlPlans = plans;
  const outer = document.createElement('div'); let bubbled = 0;
  outer.addEventListener('click',() => {bubbled++;});
  const hosts = {};
  for (const name of names) { const h = hosts[name] = document.createElement('div'); h.id = 'fari-'+name; outer.appendChild(h); }
  const buttons = name => hosts[name].querySelectorAll('button');
  const pressed = (name,i) => buttons(name)[i].getAttribute('aria-pressed') === 'true';
  const label = (name,i) => buttons(name)[i].getAttribute('aria-label');
  const click = (name,i) => { buttons(name)[i].click(); flush(); };
  N.fariControls.start(); N.fariControls.start(); flush();
  assert(N.fariControls.status().mounted.length === 2 && listeners.size === 1, 'idempotent start and one subscriber');
  assert(pressed('member_filter',0), 'initial state');
  click('member_filter',1);
  assert(state.ui.memberStateFilter === 'working' && pressed('member_filter',1), 'member state');
  changed({ui:{...state.ui,memberStateFilter:'all'},prefs:{progressStyle:'studio'}}); flush();
  assert(pressed('member_filter',0) && pressed('style_picker',1), 'external updates');
  N.fariControls.setMemberCounts(9,4); flush();
  assert(label('member_filter',0) === 'All (9)' && label('member_filter',1) === 'Working (4)', 'member counts');
  N.fariControls.setMemberCounts(4,2); flush();
  assert(label('member_filter',0) === 'All' && label('member_filter',1) === 'Working', 'small member count');
  N.fariControls.setMemberCounts(9,4); flush();
  changed({sid:'two'}); flush();
  assert(label('member_filter',0) === 'All' && label('member_filter',1) === 'Working', 'counts do not leak scopes');
  N.fariControls.setMemberCounts(8,3); flush();
  assert(label('member_filter',0) === 'All (8)', 'counts for new swarm');
  changed({sid:''}); flush();
  click('style_picker',4);
  assert(state.prefs.progressStyle === 'hatch' && saves.join(',') === 'hatch', 'style optimistic update and one save');
  assert(bubbled === 0, 'clicks do not reach outer popover');
  const stale = buttons('member_filter')[1];
  N.fariControls.stop(); assert(listeners.size === 0 && !N.fariControls.status().running, 'stop unsubscribes');
  const prev = actions.length; stale.click(); assert(actions.length === prev, 'detached button inactive');
  delete byIdMap['fari-style_picker'];
  N.fariControls.start(); flush();
  assert(N.fariControls.status().mounted.length === 1, 'partial page');
  byIdMap['fari-style_picker'] = hosts.style_picker;
  N.fariControls.start(); N.fariControls.start(); flush();
  assert(N.fariControls.status().mounted.length === 2 && listeners.size === 1, 'partial mount retries idempotently');
  await Promise.resolve(); await Promise.resolve(); await Promise.resolve();
  click('style_picker',5);
  assert(saves.join(',') === 'hatch,charge', 'restart has one effect');
  N.fariControls.stop();
})());
`)
}

func TestFariControlsRealStore(t *testing.T) {
	plans := `const plans = {member_filter:` + memberfilter.PlanJSON() + `,style_picker:` + stylepicker.PlanJSON() + `};`
	runJSHarness(t, t.Name(), []string{"assets/js/00_store.js", "assets/js/00_store_reducers.js", "assets/js/00_store_selectors.js", "assets/js/03_fari_surface.js", "assets/js/03_fari_application.js", "assets/js/05_fari_controls.js"}, false, fariSurfaceDOMHarness, plans+`
const N = window.__nectere;
N.fariControlPlans = plans;
N._swarmInternals = {view:() => {
  const s = N.store.getState(), sw = N.selectors.selectActiveSwarm(s);
  return {activeSwarm:sw, memberStateFilter:s.ui.memberStateFilter};
}};
N.ui = {setProgressStyle:(style,opts) => { assert(opts.persist === false,'no duplicate save'); N.store.dispatch(N.actions.prefsUpdated({progressStyle:style})); }};
let saves = [];
N.api = {savePrefs:value => {saves.push(value.progress_style); return Promise.resolve();}};
for (const name of Object.keys(plans)) { const h = document.createElement('div'); h.id = 'fari-'+name; }
N.store.dispatch(N.actions.swarmSelected('one'));
N.store.dispatch(N.actions.swarmDetailLoaded({swarm_id:'one'}));
N.fariControls.start(); flush();
const button = (name,i) => document.getElementById('fari-'+name).querySelectorAll('button')[i];
button('member_filter',1).click(); flush();
assert(N.store.getState().ui.memberStateFilter === 'working','real member action');
button('style_picker',4).click(); flush();
assert(N.store.getState().prefs.progressStyle === 'hatch' && saves.join(',') === 'hatch','real preference action');
N.store.dispatch(N.actions.uiUpdated({memberStateFilter:'all'})); flush();
assert(button('member_filter',0).getAttribute('aria-pressed') === 'true','real store subscription');
N.fariControls.stop();
`)
}
