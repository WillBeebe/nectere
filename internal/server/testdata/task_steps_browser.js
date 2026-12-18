// This test runs in the real dashboard against an isolated server and swarm.
(async () => {
  const N = window.__nectere;
  const bar = document.getElementById('sw-step-bar');
  const C = N._swarmInternals;
  const check = (ok, message) => { if (!ok) throw Error(message); };
  const waitFor = async (ok, message) => {
    const deadline = performance.now() + 5000;
    while (!ok()) {
      if (performance.now() >= deadline) throw Error(message);
      await new Promise(resolve => requestAnimationFrame(resolve));
    }
  };
  await waitFor(() => C.view().activeSwarm && N.store.getState().prefs.loaded, 'dashboard boot');
  const config = N.store.getState().health.data.fari_ui;
  N.ui.setProgressStyle('hatch', {persist:false});
  const buttons = () => bar.querySelectorAll('button[data-fari-slot]');
  await waitFor(() => buttons().length === 3, 'mount');
  const transitions = () => C.fariSteps.status().transitions;
  check(transitions() === 0, 'rendering must not produce an event');
  check(!bar.hasAttribute('role') && bar.querySelector('progress')?.value === 0, 'native progress');
  check(bar.querySelector('[role=group].style-hatch') && bar.offsetWidth, 'visible task group');
  const second = buttons()[1];
  check(second.title.includes('review_api'), 'task identity');
  second.focus();
  second.click();
  await waitFor(() => second.getAttribute('aria-pressed') === 'true','selection');
  check(C.view().selectedSwarmItem?.id === 'review_api' && buttons()[1] === second, 'keyed update');
  const inspector = document.getElementById('sw-inspector-panel');
  await waitFor(() => !inspector.classList.contains('hidden') &&
    document.getElementById('sw-detail-title').title === 'review_api', 'automatic inspector load');
  await waitFor(() => document.querySelector('[data-node-key="task:review_api"].is-selected'), 'graph selection');
  for (const style of ['breakout', 'studio', 'pulse', 'equalizer', 'hatch', 'charge']) {
    N.ui.setProgressStyle(style, {persist:false});
    await waitFor(() => bar.querySelector('[role=group].style-' + style), 'task style ' + style);
    check(buttons()[1] === second && second.getAttribute('aria-pressed') === 'true', 'selection and key survive ' + style);
    check(C.view().selectedSwarmItem?.id === 'review_api' && !inspector.classList.contains('hidden') &&
      document.getElementById('sw-detail-title').title === 'review_api' &&
      document.querySelector('[data-node-key="task:review_api"].is-selected'), 'graph and inspector survive ' + style);
  }
  second.click();
  await waitFor(() => second.getAttribute('aria-pressed') === 'false','deselection');
  check(!C.view().selectedSwarmItem, 'inspector cleared');
  check(transitions() === 2, 'one machine transition per click');
  // An external graph selection must be the next transition's input.
  N.store.dispatch(N.actions.itemSelected({kind:'task', id:'review_api'}));
  await waitFor(() => second.getAttribute('aria-pressed') === 'true','external selection');
  second.click();
  await waitFor(() => !C.view().selectedSwarmItem && second.getAttribute('aria-pressed') === 'false','clear external selection');
  buttons()[0].click();
  await waitFor(() => buttons()[0].getAttribute('aria-pressed') === 'true','first selection');
  second.click();
  await waitFor(() => second.getAttribute('aria-pressed') === 'true' && buttons()[0].getAttribute('aria-pressed') === 'false','switch selection');
  check(C.view().selectedSwarmItem?.id === 'review_api' && transitions() === 5, 'switch through Fari');
  document.dispatchEvent(new KeyboardEvent('keydown', {key:'Escape',bubbles:true}));
  await waitFor(() => second.getAttribute('aria-pressed') === 'false','clear via inspector');
  check(!C.view().selectedSwarmItem && inspector.classList.contains('hidden') && transitions() === 6, 'ClearSelection through Fari');
  const detached = buttons()[1];
  C.fariSteps.configure(null);
  await waitFor(() => bar.querySelectorAll('[data-step-task]').length === 3, 'legacy fallback after detach');
  check(!bar.dataset.fariSurface && bar.getAttribute('role') === 'progressbar', 'restore attributes');
  detached.click();
  check(!C.view().selectedSwarmItem, 'detached click ignored');
  bar.querySelector('[data-step-task="review_api"]').click();
  await waitFor(() => C.view().selectedSwarmItem?.id === 'review_api', 'fallback remains interactive');
  C.fariSteps.configure(config);
  await waitFor(() => buttons().length === 3 && buttons()[1].getAttribute('aria-pressed') === 'true', 'remount retains selection');
  buttons()[1].click();
  await waitFor(() => !C.view().selectedSwarmItem, 'remounted action');
  check(transitions() === 1, 'one transition after remount');
  check(performance.getEntriesByType('resource').filter(r => r.name.endsWith('/app-fari.js')).length === 1, 'runtime reused');

  // Exercise the actual grouping adapter without creating 801 live tasks.
  const tasks = Array.from({length:801}, (_,i) => ({
    name: 'step_'+i, generation:1, status: i===3 ? 'failed' : 'pending',
  }));
  const draw = (effectiveTasks,taskBuckets=[]) => C.renderSwarmStepBar(null,null,null,{
    effectiveTasks, taskBuckets, bucketOf:t => t.status, pct:25,
  });
  const tick = () => new Promise(resolve => requestAnimationFrame(resolve));
  draw([{name:'review_api',generation:827,status:'pending'}]);
  await tick();
  buttons()[0].click();
  check(!C.view().selectedSwarmItem && transitions() === 1, 'stale attempt rejected before dispatch');
  draw(tasks);
  await tick();
  check(buttons().length === 64 && buttons()[0].title.includes('inspect step_3'), 'grouped priority');
  const changes = [];
  const observer = new MutationObserver(records => changes.push(...records));
  observer.observe(bar,{subtree:true,attributes:true,childList:true,characterData:true});
  draw(tasks);
  await tick();
  observer.disconnect();
  check(!changes.length,'identical model should not write to DOM');
  draw([],['ok','pending']);
  await tick();
  check(!buttons().length && bar.querySelectorAll('[role=img]').length === 2, 'passive buckets');
  draw([]);
  await tick();
  check(!bar.children.length && !bar.offsetWidth, 'empty mount');
  C.renderSwarmStepBar();
  await waitFor(() => buttons().length === 3,'restore after empty');
  C.fariSteps.configure({...config, mode:'compare'});
  await waitFor(() => C.fariSteps.status().comparisons > 0, 'comparison');
  check(C.fariSteps.status().mismatches === 0 && !bar.dataset.fariSurface, 'legacy owns comparison');
  for (const style of ['breakout', 'studio', 'pulse', 'equalizer', 'hatch', 'charge']) {
    const before = C.fariSteps.status().comparisons;
    N.ui.setProgressStyle(style, {persist:false});
    await waitFor(() => C.fariSteps.status().comparisons > before && bar.classList.contains('style-' + style), 'compare ' + style);
    check(C.fariSteps.status().mismatches === 0, 'comparison classes and bindings for ' + style);
  }
  bar.querySelector('[data-step-task="review_api"]').click();
  await waitFor(() => C.view().selectedSwarmItem?.id === 'review_api','comparison selection');
  check(C.fariSteps.status().mismatches === 0 && transitions() === 0, 'comparison never applies the simulated result');
  C.fariSteps.configure({...config, steps_sha256:'0'.repeat(64)});
  await waitFor(() => C.fariSteps.status().failed, 'reject stale digest');
  check(bar.querySelectorAll('[data-step-task]').length === 3,'usable fallback after invalid plan');
  return 'ok';
})().catch(error => {
  const N = window.__nectere;
  const state = N?.store?.getState();
  return JSON.stringify({message:String(error), stack:error.stack, pilot:N?._swarmInternals?.fariSteps?.status(),
    swarm:state?.active?.swarm?.swarm_id, prefs:state?.prefs?.loaded, style:state?.prefs?.progressStyle,
    bar:document.getElementById('sw-step-bar')?.outerHTML.slice(0,900)});
}).then(body => fetch('/test-result',{method:'POST',body}));
