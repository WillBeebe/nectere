// Runs against an isolated dashboard and sample swarm in runFariDashboard.
(async () => {
  const N = window.__nectere;
  const C = N._swarmInternals;
  const check = (ok, message) => { if (!ok) throw Error(message); };
  const waitFor = async (ok, message) => {
    const deadline = performance.now() + 5000;
    while (!ok()) {
      if (performance.now() >= deadline) throw Error(message);
      await new Promise(resolve => requestAnimationFrame(resolve));
    }
  };
  const root = document.documentElement;
  const picker = document.getElementById('fari-theme_picker');
  const menu = document.getElementById('swarm-more-menu');
  const toggle = document.getElementById('btn-swarm-more');
  const button = label => picker.querySelector(`button[aria-label="${label}"]`);
  await waitFor(() => C.view().activeSwarm && N.store.getState().prefs.loaded, 'dashboard boot');
  await waitFor(() => Array.from(document.styleSheets).some(sheet => {
    try { return sheet.href && new URL(sheet.href).pathname === '/aurora.css' && sheet.cssRules.length > 0; }
    catch (_) { return false; }
  }), 'Aurora stylesheet loaded');
  check(performance.getEntriesByType('resource').some(r => new URL(r.name).pathname === '/aurora.css'), 'real Aurora CSS requested');
  check(root.dataset.theme === 'aurora', 'default theme is Aurora');
  check(getComputedStyle(root).getPropertyValue('--fb-bg').trim().toLowerCase() === '#0c0d16', 'Aurora background token');

  N.ui.setProgressStyle('hatch', {persist:false});
  const bar = document.getElementById('sw-step-bar');
  await waitFor(() => bar.querySelectorAll('button[data-fari-slot]').length === 3, 'task controls');
  bar.querySelectorAll('button[data-fari-slot]')[1].click();
  await waitFor(() => C.view().selectedSwarmItem?.id === 'review_api', 'select task');
  await waitFor(() => document.querySelector('[data-node-key="task:review_api"].is-selected'), 'selected graph node');
  const selectionIntact = () => C.view().selectedSwarmItem?.id === 'review_api' &&
    !!document.querySelector('[data-node-key="task:review_api"].is-selected') &&
    document.getElementById('sw-detail-title').title === 'review_api';
  await waitFor(selectionIntact, 'selected task inspector');

  toggle.click();
  await waitFor(() => !menu.classList.contains('hidden') && button('Aurora') && button('Classic'), 'theme picker opened');
  check(button('Aurora').getAttribute('aria-pressed') === 'true' && button('Classic').getAttribute('aria-pressed') === 'false', 'initial pressed state');
  button('Classic').click();
  await waitFor(() => root.dataset.theme === 'classic' && localStorage.getItem('nectere.dashboard.theme') === 'classic' &&
    button('Classic')?.getAttribute('aria-pressed') === 'true' && button('Aurora')?.getAttribute('aria-pressed') === 'false', 'switch to Classic');
  check(C.view().selectedSwarmItem?.id === 'review_api', 'Classic preserves selection');
  await waitFor(selectionIntact, 'Classic graph and inspector agree');
  if (menu.classList.contains('hidden')) toggle.click();
  await waitFor(() => !menu.classList.contains('hidden') && button('Aurora'), 'reopen theme picker');
  button('Aurora').click();
  await waitFor(() => root.dataset.theme === 'aurora' && localStorage.getItem('nectere.dashboard.theme') === 'aurora' &&
    button('Aurora')?.getAttribute('aria-pressed') === 'true' && button('Classic')?.getAttribute('aria-pressed') === 'false', 'restore Aurora');
  check(getComputedStyle(root).getPropertyValue('--fb-bg').trim().toLowerCase() === '#0c0d16', 'restored Aurora token');
  check(C.view().selectedSwarmItem?.id === 'review_api', 'Aurora preserves selection');
  await waitFor(selectionIntact, 'Aurora graph and inspector agree');
  toggle.click();
  const links = () => document.querySelectorAll('#sw-task-links .task-link');
  await waitFor(() => links().length === 2, 'upstream and downstream links');
  const oldLink = links()[1];
  links()[0].click();
  await waitFor(() => C.view().selectedSwarmItem?.id === 'compile' && links().length === 1, 'follow dependency');
  oldLink.click();
  check(C.view().selectedSwarmItem.id === 'compile', 'detached intent ignored');
  links()[0].click();
  await waitFor(selectionIntact, 'follow downstream link back to review');
  return 'ok';
})().catch(error => {
  const N = window.__nectere;
  return JSON.stringify({message:String(error), stack:error.stack, theme:document.documentElement.dataset.theme,
    selected:N?._swarmInternals?.view().selectedSwarmItem, picker:document.getElementById('fari-theme_picker')?.outerHTML});
}).then(body => fetch('/test-result', {method:'POST', body}));
