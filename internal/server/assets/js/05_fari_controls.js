(function (root) {
  'use strict';
  const N = (root.__nectere = root.__nectere || {});
  const definitions = {
    theme_picker: { aurora:'Aurora', classic:'Classic' },
    board_filter: { all:'All', commitment:'Commitment', chat:'Chat' },
    member_filter: { all:'All', working:'Working' },
    note_filter: { '':'All', contract:'Contract', hazard:'Hazard', finding:'Finding', interface_reservation:'Interfaces' },
    style_picker: { breakout:'Breakout', studio:'Studio', pulse:'Pulse', equalizer:'Equalizer', hatch:'Hatch', charge:'Charge' },
  };
  const handles = new Map();
  let running = false, subscribedStore = null, unsubscribe = null;
  let countScope = null, counts = null;

  function view() { return N._swarmInternals?.view?.() || {}; }
  function scope(v) { return String(v.activeSwarm?.swarm_id || ''); }
  function syncCounts(id) {
    if (id !== countScope) { countScope = id; counts = null; }
  }
  function selected(name, v, st) {
    switch (name) {
      case 'theme_picker': return root.document.documentElement?.getAttribute?.('data-theme') || 'classic';
      case 'board_filter': return v.boardKind || st.ui?.boardKind || 'all';
      case 'member_filter': return v.memberStateFilter || st.ui?.memberStateFilter || 'all';
      case 'note_filter': return v.bbKind || '';
      case 'style_picker': return st.prefs?.progressStyle || N.ui?.getProgressStyle?.() || 'breakout';
    }
  }
  function read(name) {
    const v = view(), id = scope(v), st = N.store.getState(), choices = definitions[name];
    syncCounts(id);
    let value = selected(name, v, st);
    if (!Object.prototype.hasOwnProperty.call(choices, value)) value = Object.keys(choices)[0];
    const tag = choices[value], model = {};
    for (const [key, choice] of Object.entries(choices)) model[choice.toLowerCase()] = key === value;
    if (name === 'member_filter') {
      model.allLabel = counts && counts.total > 4 ? `All (${counts.total})` : 'All';
      model.workingLabel = counts && counts.total > 4 ? `Working (${counts.working})` : 'Working';
    }
    return {state:{tag}, model, scope:id};
  }
  function commit(name, next) {
    const choices = definitions[name];
    const value = Object.keys(choices).find(key => choices[key] === next.tag);
    const id = scope(view());
    switch (name) {
      case 'board_filter':
        if (id) N.store.dispatch(N.actions.boardFilterChanged(id, {kind:value}));
        N.store.dispatch(N.actions.uiUpdated({boardKind:value}));
        break;
      case 'member_filter': N.store.dispatch(N.actions.uiUpdated({memberStateFilter:value})); break;
      case 'note_filter': if (id) N.store.dispatch(N.actions.blackboardFilterChanged(id, {kind:value})); break;
      case 'style_picker': N.ui.setProgressStyle(value, {persist:false}); break;
      case 'theme_picker':
        root.document.documentElement.setAttribute('data-theme', value);
        try { root.localStorage.setItem('nectere.dashboard.theme', value); } catch (_) {}
        root.dispatchEvent(new Event('nectere-theme-change'));
        break;
    }
  }
  const effects = Object.fromEntries(Object.entries(definitions.style_picker).map(([value, tag]) =>
    ['Save' + tag, () => N.api.savePrefs({progress_style:value})]));
  function refresh() {
    if (!running) return;
    const v = view(), id = scope(v), st = N.store.getState();
    syncCounts(id);
    // Socket traffic and unrelated panels also dispatch to the store.
    // Refresh a control only when its own value or swarm changed.
    for (const [name, item] of handles) {
      const value = selected(name, v, st);
      if (item.id === id && item.value === value) continue;
      if (item.handle.refresh()) { item.id = id; item.value = value; }
    }
  }
  function remove(name, item) {
    item.handle.detach();
    item.host.removeEventListener('click', item.stopClick);
    handles.delete(name);
  }
  function start() {
    const firstMount = !running;
    running = true;
    if (!N.store || typeof N.store.subscribe !== 'function' || !N.fariApplication || !root.document) return;
    if (subscribedStore !== N.store) {
      unsubscribe?.();
      subscribedStore = N.store;
      unsubscribe = N.store.subscribe(refresh);
    }
    for (const name of Object.keys(definitions)) {
      const host = root.document.getElementById('fari-' + name), plan = N.fariControlPlans?.[name];
      const old = handles.get(name);
      if (old && old.host !== host) remove(name, old);
      if (!host || !plan || handles.has(name)) continue;
      try {
        const handle = N.fariApplication.mount(host, plan, {
          entry:name, read:() => read(name), commit:next => commit(name, next),
          effects:name === 'style_picker' ? effects : {},
          onError:error => root.console?.warn?.('Fari control ' + name + ':', error),
        });
        const stopClick = event => event.stopPropagation();
        host.addEventListener('click', stopClick);
        handles.set(name, {host, handle, stopClick});
        if (name === 'member_filter' && N._swarmInternals?.isSubTabVisible?.('subtab-members')) {
          N._swarmInternals.renderSwarmMembers?.();
        }
      } catch (error) { root.console?.warn?.('Fari control ' + name + ':', error); }
    }
    refresh();
    // A restored selection can precede the lazy-loaded Fari bundle.
    if (firstMount && view().selectedSwarmItem?.kind === 'task') N._swarmInternals?.renderSwarmDetailInspector?.();
  }
  function stop() {
    running = false;
    N._swarmInternals?.detachTaskLinks?.();
    unsubscribe?.();
    unsubscribe = null;
    subscribedStore = null;
    for (const [name, item] of handles) remove(name, item);
    countScope = null;
    counts = null;
  }
  function setMemberCounts(total, working) {
    const id = scope(view());
    syncCounts(id);
    if (!Number.isSafeInteger(total) || total < 0 || !Number.isSafeInteger(working) || working < 0) return;
    if (counts && counts.total === total && counts.working === working) return;
    counts = {total, working};
    handles.get('member_filter')?.handle.refresh();
  }
  function status() { return {running, mounted:Array.from(handles.keys())}; }
  N.fariControls = Object.freeze({start, stop, setMemberCounts, status});
})(globalThis);
