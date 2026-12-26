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
  const state = () => N.store.getState();
  const names = ['member_filter', 'style_picker', 'icon_pack', 'bg_theme', 'bg_texture', 'scale_picker'];
  await waitFor(() => names.every(name => root(name)?.querySelector('button')), 'six controls render while Fari steps are off');
  for (const name of names) check(N.fariControlPlans[name], 'missing generated plan ' + name);
  check(!root('theme_picker') && !N.fariControlPlans.theme_picker, 'retired theme_picker absent');
  check(!document.querySelector('#subtab-board, #subtab-blackboard, #subtab-proofs, #btn-run-verify'), 'retired panels absent');

  click('member_filter', Array.from(root('member_filter').querySelectorAll('button'))[1].textContent.trim());
  await waitFor(() => state().ui.memberStateFilter === 'working' &&
    root('member_filter').querySelectorAll('button')[1].getAttribute('aria-pressed') === 'true', 'member store and pressed state');

  N.store.dispatch(N.actions.uiUpdated({memberStateFilter:'all'}));
  N.store.dispatch(N.actions.prefsUpdated({progressStyle:'studio'}, {fromServer:true}));
  await waitFor(() =>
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

  const stale = root('member_filter').querySelectorAll('button')[1];
  N.fariControls.stop();
  stale.click();
  check(state().ui.memberStateFilter === 'all', 'stopped control ignores stale node');
  N.fariControls.start();
  await waitFor(() => pressed('style_picker', 'Hatch'), 'restart restores state');
  click('style_picker', 'Charge');
  await waitFor(() => state().prefs.progressStyle === 'charge' && saved.length === 2, 'restart saves once');
  await tick();
  check(saved.length === 2, 'restart has no duplicate handlers');
  check((await N.api.getPrefs()).progress_style === 'charge', 'Charge persisted after restart');
  click('icon_pack', 'Elemental');
  click('bg_theme', 'Ne');
  click('bg_texture', 'ASCII');
  click('scale_picker', '125%');
  await waitFor(() => state().prefs.modelIconPack === 'physics' && pressed('icon_pack', 'Elemental') &&
    state().prefs.graphBgTheme === 'neon' && pressed('bg_theme', 'Ne') &&
    state().prefs.graphBgTexture === 'ascii' && pressed('bg_texture', 'ASCII') &&
    state().prefs.uiScale === '125' && pressed('scale_picker', '125%') &&
    document.documentElement.getAttribute('data-ui-scale') === '125' &&
    document.getElementById('sw-ov-graph-view')?.getAttribute('data-living-texture') === 'ascii' &&
    saved.length === 6, 'settings controls update store, DOM and savePrefs');
  N.api.savePrefs = originalSave;
  return 'ok';
})().catch(error => JSON.stringify({message:String(error), stack:error.stack,
  controls:window.__nectere?.fariControls && Object.keys(window.__nectere.fariControls),
  roots:['member_filter','style_picker','icon_pack','bg_theme','bg_texture','scale_picker'].map(name =>
    document.getElementById('fari-'+name)?.outerHTML.slice(0,1000))
})).then(body => fetch('/test-result', {method:'POST', body}));
