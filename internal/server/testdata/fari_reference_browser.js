// Executed by TestFariReferenceDashboard in the real dashboard and an isolated swarm.
(async () => {
  const N = window.__nectere;
  const check = (ok, message) => { if (!ok) throw Error(message); };
  const waitFor = async (predicate, message) => {
    const deadline = performance.now() + 6000;
    while (!predicate()) {
      if (performance.now() >= deadline) throw Error(message);
      await new Promise(resolve => requestAnimationFrame(resolve));
    }
  };
  const tick = () => new Promise(resolve => requestAnimationFrame(resolve));
  const root = name => document.getElementById('fari-' + name);
  const button = (name, label) => Array.from(root(name)?.querySelectorAll('button') || [])
    .find(el => el.textContent.trim() === label || el.getAttribute('aria-label') === label);
  const pressed = (name, label) => button(name, label)?.getAttribute('aria-pressed') === 'true';
  const click = (name, label) => {
    const el = button(name, label);
    check(el, 'missing ' + name + ' button ' + label);
    el.click();
  };
  await waitFor(() => N?.store?.getState().prefs.loaded && N._swarmInternals?.view().activeSwarm &&
    N.fariControls && N.fariControlPlans, 'dashboard and reference controls boot');
  const sid = N._swarmInternals.view().activeSwarm.swarm_id;
  const state = () => N.store.getState();
  const board = () => state().boardBySwarm[sid]?.kind || state().ui.boardKind;
  const note = () => state().blackboardBySwarm[sid]?.kind || '';
  const names = ['board_filter', 'member_filter', 'note_filter', 'style_picker', 'theme_picker'];
  await waitFor(() => names.every(name => root(name)?.querySelector('button')), 'five controls render while Fari steps are off');
  for (const name of names) check(N.fariControlPlans[name], 'missing generated plan ' + name);
  await waitFor(() => pressed('board_filter', 'All') && pressed('note_filter', 'All'), 'initial filters');

  click('board_filter', 'Chat');
  await waitFor(() => board() === 'chat' && pressed('board_filter', 'Chat'), 'board store and pressed state');
  click('member_filter', Array.from(root('member_filter').querySelectorAll('button'))[1].textContent.trim());
  await waitFor(() => state().ui.memberStateFilter === 'working' &&
    root('member_filter').querySelectorAll('button')[1].getAttribute('aria-pressed') === 'true', 'member store and pressed state');
  click('note_filter', 'Hazards');
  await waitFor(() => note() === 'hazard' && pressed('note_filter', 'Hazards'), 'note store and pressed state');

  N.store.dispatch(N.actions.boardFilterChanged(sid, {kind:'commitment'}));
  N.store.dispatch(N.actions.uiUpdated({boardKind:'commitment', memberStateFilter:'all'}));
  N.store.dispatch(N.actions.blackboardFilterChanged(sid, {kind:'finding'}));
  N.store.dispatch(N.actions.prefsUpdated({progressStyle:'studio'}, {fromServer:true}));
  await waitFor(() => pressed('board_filter', 'Commitments') && pressed('note_filter', 'Findings') &&
    root('member_filter').querySelectorAll('button')[0].getAttribute('aria-pressed') === 'true' &&
    pressed('style_picker', 'Studio'), 'external store changes synchronize controls');

  N.fariControls.setMemberCounts(9, 4);
  await waitFor(() => {
    const buttons = root('member_filter').querySelectorAll('button');
    return /all/i.test(buttons[0]?.textContent || '') && /9/.test(buttons[0]?.textContent || '') &&
      /working/i.test(buttons[1]?.textContent || '') && /4/.test(buttons[1]?.textContent || '');
  }, 'member count labels');

  // Count writes and read them back through the isolated dashboard API.
  const saved = [], originalSave = N.api.savePrefs;
  N.api.savePrefs = async value => {
    const response = await originalSave(value);
    saved.push(value);
    return response;
  };
  click('style_picker', 'Hatch');
  await waitFor(() => state().prefs.progressStyle === 'hatch' && pressed('style_picker', 'Hatch') &&
    saved.some(value => (value.progress_style || value.progressStyle) === 'hatch'), 'style store, render and async save');
  await tick();
  check(saved.length === 1, 'one save per style click');
  check((await N.api.getPrefs()).progress_style === 'hatch', 'Hatch persisted');

  const stale = button('board_filter', 'Chat');
  N.fariControls.stop();
  stale.click();
  check(board() === 'commitment', 'stopped control ignores stale node');
  N.fariControls.start();
  await waitFor(() => pressed('board_filter', 'Commitments') && pressed('style_picker', 'Hatch'), 'restart restores state');
  click('style_picker', 'Charge');
  await waitFor(() => state().prefs.progressStyle === 'charge' && saved.length === 2, 'restart saves once');
  await tick();
  check(saved.length === 2, 'restart has no duplicate handlers');
  check((await N.api.getPrefs()).progress_style === 'charge', 'Charge persisted after restart');
  N.api.savePrefs = originalSave;
  return 'ok';
})().catch(error => JSON.stringify({message:String(error), stack:error.stack,
  controls:window.__nectere?.fariControls && Object.keys(window.__nectere.fariControls),
  roots:['board_filter','member_filter','note_filter','style_picker','theme_picker'].map(name =>
    document.getElementById('fari-'+name)?.outerHTML.slice(0,1000))
})).then(body => fetch('/test-result', {method:'POST', body}));
