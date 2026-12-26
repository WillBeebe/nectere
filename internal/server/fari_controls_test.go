package server

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/fariui/surfaces/bgtexture"
	"github.com/WillBeebe/nectere/v2/fariui/surfaces/bgtheme"
	"github.com/WillBeebe/nectere/v2/fariui/surfaces/iconpack"
	"github.com/WillBeebe/nectere/v2/fariui/surfaces/scalepicker"
	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/memberfilter"
	"github.com/WillBeebe/nectere/v2/internal/server/surfaces/stylepicker"
)

func fariTestPlansJSON() string {
	return `{member_filter:` + memberfilter.PlanJSON() +
		`,style_picker:` + stylepicker.PlanJSON() +
		`,icon_pack:` + iconpack.PlanJSON() +
		`,bg_theme:` + bgtheme.PlanJSON() +
		`,bg_texture:` + bgtexture.PlanJSON() +
		`,scale_picker:` + scalepicker.PlanJSON() + `}`
}

func TestFariControls(t *testing.T) {
	plans := `const plans = ` + fariTestPlansJSON() + `;`
	runJSHarness(t, t.Name(), []string{"assets/js/03_fari_surface.js", "assets/js/03_fari_application.js", "assets/js/05_fari_controls.js"}, false, fariSurfaceDOMHarness, plans+`
runPromise((async () => {
  const N = window.__nectere, names = Object.keys(plans), listeners = new Set(), actions = [], saves = [];
  let state = {sid:'one', ui:{memberStateFilter:'all'}, prefs:{progressStyle:'breakout', modelIconPack:'elements', graphBgTheme:'krypton', graphBgTexture:'strokes', uiScale:'auto'}};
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
  N.ui = {
    setProgressStyle:(v,opts) => { assert(opts.persist === false,'optimistic style does not persist'); changed({prefs:{...state.prefs,progressStyle:v}}); },
    setModelIconPack:(v,opts) => { assert(opts.persist === false,'optimistic icon pack does not persist'); changed({prefs:{...state.prefs,modelIconPack:v}}); },
    setGraphBgTexture:(v,opts) => { assert(opts.persist === false,'optimistic bg texture does not persist'); changed({prefs:{...state.prefs,graphBgTexture:v}}); },
    setUIScale:(v,opts) => { assert(opts.persist === false,'optimistic ui scale does not persist'); changed({prefs:{...state.prefs,uiScale:v}}); },
    setPlasmaSliderHue:() => {},
  };
  N.livingGrid = {
    getTheme:() => state.prefs.graphBgTheme,
    setTheme:(v,opts) => { assert(opts.persist === false,'optimistic bg theme does not persist'); changed({prefs:{...state.prefs,graphBgTheme:v}}); },
  };
  N.api = {savePrefs:v => { saves.push(v); return Promise.resolve(); }};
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
  assert(N.fariControls.status().mounted.length === 6 && listeners.size === 1, 'idempotent start and one subscriber');
  assert(pressed('member_filter',0) && pressed('icon_pack',1) && pressed('bg_theme',0) && pressed('bg_texture',0) && pressed('scale_picker',0), 'initial state');
  click('member_filter',1);
  assert(state.ui.memberStateFilter === 'working' && pressed('member_filter',1), 'member state');
  changed({ui:{...state.ui,memberStateFilter:'all'},prefs:{...state.prefs,progressStyle:'studio',modelIconPack:'text',graphBgTheme:'neon',graphBgTexture:'ascii',uiScale:'125'}}); flush();
  assert(pressed('member_filter',0) && pressed('style_picker',1) && pressed('icon_pack',2) && pressed('bg_theme',3) && pressed('bg_texture',1) && pressed('scale_picker',2), 'external updates');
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
  click('icon_pack',0);
  click('bg_theme',1);
  click('bg_texture',5);
  click('scale_picker',3);
  assert(state.prefs.progressStyle === 'hatch' && state.prefs.modelIconPack === 'physics' && state.prefs.graphBgTheme === 'hydrogen' && state.prefs.graphBgTexture === 'circuit' && state.prefs.uiScale === '150', 'optimistic state updates');
  assert(saves.map(v => Object.entries(v)[0].join('=')).join(',') === 'progress_style=hatch,model_icon_pack=physics,graph_bg_theme=hydrogen,graph_bg_texture=circuit,ui_scale=150', 'each setting sends one savePrefs call');
  assert(bubbled === 0, 'clicks do not reach outer popover');
  const stale = buttons('member_filter')[1];
  N.fariControls.stop(); assert(listeners.size === 0 && !N.fariControls.status().running, 'stop unsubscribes');
  const prev = actions.length; stale.click(); assert(actions.length === prev, 'detached button inactive');
  delete byIdMap['fari-style_picker'];
  N.fariControls.start(); flush();
  assert(N.fariControls.status().mounted.length === 5, 'partial page');
  byIdMap['fari-style_picker'] = hosts.style_picker;
  N.fariControls.start(); N.fariControls.start(); flush();
  assert(N.fariControls.status().mounted.length === 6 && listeners.size === 1, 'partial mount retries idempotently');
  await Promise.resolve(); await Promise.resolve(); await Promise.resolve();
  click('style_picker',5);
  assert(saves.filter(v => v.progress_style).map(v => v.progress_style).join(',') === 'hatch,charge', 'restart has one effect');
  N.fariControls.stop();
})());
`)
}

func TestFariControlsRealStore(t *testing.T) {
	plans := `const plans = ` + fariTestPlansJSON() + `;`
	runJSHarness(t, t.Name(), []string{"assets/js/00_store.js", "assets/js/00_store_reducers.js", "assets/js/00_store_selectors.js", "assets/js/03_fari_surface.js", "assets/js/03_fari_application.js", "assets/js/05_fari_controls.js"}, false, fariSurfaceDOMHarness, plans+`
const N = window.__nectere;
N.fariControlPlans = plans;
N._swarmInternals = {view:() => {
  const s = N.store.getState(), sw = N.selectors.selectActiveSwarm(s);
  return {activeSwarm:sw, memberStateFilter:s.ui.memberStateFilter};
}};
N.ui = {
  setProgressStyle:(style,opts) => { assert(opts.persist === false,'no duplicate save'); N.store.dispatch(N.actions.prefsUpdated({progressStyle:style})); },
  setModelIconPack:(pack,opts) => { assert(opts.persist === false,'no duplicate icon pack save'); N.store.dispatch(N.actions.prefsUpdated({modelIconPack:pack})); },
  setGraphBgTexture:(tex,opts) => { assert(opts.persist === false,'no duplicate texture save'); N.store.dispatch(N.actions.prefsUpdated({graphBgTexture:tex})); },
  setUIScale:(scale,opts) => { assert(opts.persist === false,'no duplicate scale save'); N.store.dispatch(N.actions.prefsUpdated({uiScale:scale})); },
};
let saves = [];
N.api = {savePrefs:value => {saves.push(value); return Promise.resolve();}};
for (const name of Object.keys(plans)) { const h = document.createElement('div'); h.id = 'fari-'+name; }
N.store.dispatch(N.actions.swarmSelected('one'));
N.store.dispatch(N.actions.swarmDetailLoaded({swarm_id:'one'}));
N.fariControls.start(); flush();
const button = (name,i) => document.getElementById('fari-'+name).querySelectorAll('button')[i];
button('member_filter',1).click(); flush();
assert(N.store.getState().ui.memberStateFilter === 'working','real member action');
button('style_picker',4).click(); flush();
button('icon_pack',2).click(); flush();
button('bg_theme',6).click(); flush();
button('bg_texture',3).click(); flush();
button('scale_picker',2).click(); flush();
const prefs = N.store.getState().prefs;
assert(prefs.progressStyle === 'hatch' && prefs.modelIconPack === 'text' && prefs.graphBgTheme === 'off' && prefs.graphBgTexture === 'hex' && prefs.uiScale === '125', 'real preference actions');
assert(saves.map(v => Object.entries(v)[0].join('=')).join(',') === 'progress_style=hatch,model_icon_pack=text,graph_bg_theme=off,graph_bg_texture=hex,ui_scale=125', 'real savePrefs payloads');
N.store.dispatch(N.actions.uiUpdated({memberStateFilter:'all'}));
N.store.dispatch(N.actions.prefsUpdated({uiScale:'auto'}, {fromServer:true})); flush();
assert(button('member_filter',0).getAttribute('aria-pressed') === 'true' && button('scale_picker',0).getAttribute('aria-pressed') === 'true','real store subscription');
N.fariControls.stop();
`)
}
