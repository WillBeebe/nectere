package server

import (
	"testing"

	"github.com/WillBeebe/nectere/internal/server/surfaces/boardfilter"
	"github.com/WillBeebe/nectere/internal/server/surfaces/memberfilter"
	"github.com/WillBeebe/nectere/internal/server/surfaces/notefilter"
	"github.com/WillBeebe/nectere/internal/server/surfaces/stylepicker"
)

func TestFariControls(t *testing.T) {
	plans := `const plans = {board_filter:` + boardfilter.PlanJSON() + `,member_filter:` + memberfilter.PlanJSON() + `,note_filter:` + notefilter.PlanJSON() + `,style_picker:` + stylepicker.PlanJSON() + `};`
	runJSHarness(t, t.Name(), []string{"assets/js/03_fari_surface.js", "assets/js/03_fari_application.js", "assets/js/05_fari_controls.js"}, false, fariSurfaceDOMHarness, plans+`
runPromise((async () => {
  const N = window.__nectere, names = Object.keys(plans), listeners = new Set(), actions = [], saves = [];
  let state = {sid:'one', ui:{boardKind:'all',memberStateFilter:'all'}, board:{}, note:{}, prefs:{progressStyle:'breakout'}};
  const changed = patch => { state = {...state, ...patch}; for (const fn of Array.from(listeners)) fn(state); };
  N.actions = {
    uiUpdated:patch => ({type:'ui',patch}),
    boardFilterChanged:(id,patch) => ({type:'board',id,patch}),
    blackboardFilterChanged:(id,patch) => ({type:'note',id,patch}),
  };
  N.store = {
    getState:() => state,
    subscribe:fn => { listeners.add(fn); return () => listeners.delete(fn); },
    dispatch:a => {
      actions.push(a);
      if (a.type === 'ui') changed({ui:{...state.ui,...a.patch}});
      else if (a.type === 'board') changed({board:{...state.board,[a.id]:a.patch.kind}});
      else if (a.type === 'note') changed({note:{...state.note,[a.id]:a.patch.kind}});
    }
  };
  N._swarmInternals = {view:() => ({activeSwarm:state.sid ? {swarm_id:state.sid} : null,
    boardKind:state.board[state.sid] || state.ui.boardKind, memberStateFilter:state.ui.memberStateFilter, bbKind:state.note[state.sid] || ''})};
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
  assert(N.fariControls.status().mounted.length === 4 && listeners.size === 1, 'idempotent start and one subscriber');
  assert(pressed('board_filter',0) && pressed('note_filter',0) && pressed('member_filter',0), 'initial state');
  click('board_filter',2);
  assert(state.board.one === 'chat' && state.ui.boardKind === 'chat' && pressed('board_filter',2), 'board per-swarm and fallback');
  assert(actions.filter(a => a.type === 'board').length === 1, 'board written once');
  click('member_filter',1);
  assert(state.ui.memberStateFilter === 'working' && pressed('member_filter',1), 'member state');
  click('note_filter',4);
  assert(state.note.one === 'interface_reservation' && pressed('note_filter',4), 'interface reservation mapping');
  click('note_filter',0);
  assert(state.note.one === '' && pressed('note_filter',0), 'empty note filter');
  changed({board:{...state.board,one:'commitment'},note:{...state.note,one:'finding'},ui:{...state.ui,memberStateFilter:'all'},prefs:{progressStyle:'studio'}}); flush();
  assert(pressed('board_filter',1) && pressed('note_filter',3) && pressed('member_filter',0) && pressed('style_picker',1), 'external updates');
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
  const beforeNote = actions.filter(a => a.type === 'note').length;
  click('note_filter',1); assert(actions.filter(a => a.type === 'note').length === beforeNote, 'no active swarm note is a no-op');
  click('board_filter',2); assert(state.ui.boardKind === 'chat', 'no active swarm board fallback');
  click('style_picker',4);
  assert(state.prefs.progressStyle === 'hatch' && saves.join(',') === 'hatch', 'style optimistic update and one save');
  assert(bubbled === 0, 'clicks do not reach outer popover');
  const stale = buttons('board_filter')[0];
  N.fariControls.stop(); assert(listeners.size === 0 && !N.fariControls.status().running, 'stop unsubscribes');
  const prev = actions.length; stale.click(); assert(actions.length === prev, 'detached button inactive');
  delete byIdMap['fari-note_filter'];
  N.fariControls.start(); flush();
  assert(N.fariControls.status().mounted.length === 3, 'partial page');
  byIdMap['fari-note_filter'] = hosts.note_filter;
  N.fariControls.start(); N.fariControls.start(); flush();
  assert(N.fariControls.status().mounted.length === 4 && listeners.size === 1, 'partial mount retries idempotently');
  await Promise.resolve(); await Promise.resolve(); await Promise.resolve();
  click('style_picker',5);
  assert(saves.join(',') === 'hatch,charge', 'restart has one effect');
  N.fariControls.stop();
})());
`)
}

func TestFariControlsRealStore(t *testing.T) {
	plans := `const plans = {board_filter:` + boardfilter.PlanJSON() + `,member_filter:` + memberfilter.PlanJSON() + `,note_filter:` + notefilter.PlanJSON() + `,style_picker:` + stylepicker.PlanJSON() + `};`
	runJSHarness(t, t.Name(), []string{"assets/js/00_store.js", "assets/js/00_store_reducers.js", "assets/js/00_store_selectors.js", "assets/js/03_fari_surface.js", "assets/js/03_fari_application.js", "assets/js/05_fari_controls.js"}, false, fariSurfaceDOMHarness, plans+`
const N = window.__nectere;
N.fariControlPlans = plans;
N._swarmInternals = {view:() => {
  const s = N.store.getState(), sw = N.selectors.selectActiveSwarm(s), b = N.selectors.selectActiveBoard(s), bb = N.selectors.selectActiveBlackboard(s);
  return {activeSwarm:sw, boardKind:b.kind || s.ui.boardKind || 'all', memberStateFilter:s.ui.memberStateFilter, bbKind:bb.kind || ''};
}};
N.ui = {setProgressStyle:(style,opts) => { assert(opts.persist === false,'no duplicate save'); N.store.dispatch(N.actions.prefsUpdated({progressStyle:style})); }};
let saves = [];
N.api = {savePrefs:value => {saves.push(value.progress_style); return Promise.resolve();}};
for (const name of Object.keys(plans)) { const h = document.createElement('div'); h.id = 'fari-'+name; }
N.store.dispatch(N.actions.swarmSelected('one'));
N.store.dispatch(N.actions.swarmDetailLoaded({swarm_id:'one'}));
N.fariControls.start(); flush();
const button = (name,i) => document.getElementById('fari-'+name).querySelectorAll('button')[i];
button('board_filter',2).click(); flush();
assert(N.store.getState().boardBySwarm.one.kind === 'chat' && N.store.getState().ui.boardKind === 'chat','real board actions');
button('member_filter',1).click(); flush();
assert(N.store.getState().ui.memberStateFilter === 'working','real member action');
button('note_filter',4).click(); flush();
assert(N.store.getState().blackboardBySwarm.one.kind === 'interface_reservation','real note action');
button('style_picker',4).click(); flush();
assert(N.store.getState().prefs.progressStyle === 'hatch' && saves.join(',') === 'hatch','real preference action');
N.store.dispatch(N.actions.blackboardFilterChanged('one',{kind:'hazard'})); flush();
assert(button('note_filter',2).getAttribute('aria-pressed') === 'true','real store subscription');
N.fariControls.stop();
`)
}
