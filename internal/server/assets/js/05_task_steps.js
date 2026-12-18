// Map dashboard tasks and the shared selection to the compiled progress surface.
(function (root) {
  const N = root.__nectere;
  const C = N._swarmInternals;
  const buckets = new Map([
    ['ok', 'Done'], ['running', 'Running'], ['waiting', 'Waiting'],
    ['blocked', 'Blocked'], ['failed', 'Failed'], ['pending', 'Pending'],
    ['cancelled', 'Skipped'], ['superseded', 'Skipped'], ['bypassed', 'Skipped'], ['skipped', 'Skipped'],
  ]);
  const styles = Object.freeze({
    breakout:'Breakout', studio:'Studio', pulse:'Pulse', equalizer:'Equalizer', hatch:'Hatch', charge:'Charge',
  });
  let pilot = null, active = null;

  // A delayed response may finish after a dashboard or server switch. Its
  // scope never includes user data, and only the current configuration may mount it.
  async function fetchPlan(sha, signal) {
    const response = await root.fetch('/assets/fari/task-steps.v2.json', {
      credentials: 'omit', redirect: 'error', signal,
    });
    if (!response.ok) throw Error('Surface not available');
    const bytes = await response.arrayBuffer();
    if (bytes.byteLength > 32768) throw Error('Oversize surface');
    const digest = new Uint8Array(await root.crypto.subtle.digest('SHA-256', bytes));
    const hex = Array.from(digest, b => b.toString(16).padStart(2, '0')).join('');
    if (hex !== sha) throw Error('Surface version mismatch');
    return JSON.parse(new TextDecoder('utf-8', {fatal:true}).decode(bytes));
  }

  function scopeOf(sw) {
    return JSON.stringify([sw.swarm_id, sw.created_at, sw.origin_host, sw.origin_peer, sw.history_source,
      C.isRemoteSwarm(sw), sw.read_only, sw.permission_policy]);
  }

  function generation(task) {
    const g = task.generation ?? 1;
    if (Number.isSafeInteger(g) && g >= 0) return String(g);
    if (typeof g === 'string' && /^(0|[1-9][0-9]{0,19})$/.test(g)
        && (g.length < 20 || g <= '18446744073709551615')) return g;
    throw Error('Unrepresentable task generation');
  }

  function boundedLabel(raw) {
    // Keep the status suffix, without splitting a UTF-8 sequence.
    const label = raw.replace(/[\0\r\n]/g, ' ');
    if (label.length <= 64) return label;
    const encoder = new TextEncoder();
    if (encoder.encode(label).length <= 256) return label;
    const chars = Array.from(label);
    return chars.slice(0, 39).join('') + '…' + chars.slice(-24).join('');
  }

  function buildModel(state, style, pct, rows) {
    const handles = new Map(), targets = new Map();
    const segments = rows.map(({task, bucket, label, selected, grouped}, i) => {
      const facts = { bucket: buckets.get(bucket) || 'Pending', label: boundedLabel(label), selected };
      if (!task) return { ...facts, key: 'b'+i, target: {tag:'Passive'} };
      const name = task.name;
      if (!name || handles.has(name)) throw Error('Ambiguous task');
      const id = state.handles.get(name) || 't' + (++state.nextID);
      const key = grouped ? 'g'+i : id;
      handles.set(name, id);
      targets.set(id, {name, key});
      return { ...facts, key, target: {tag:'Task', id, generation:generation(task)} };
    });
    state.handles = handles;
    state.targets = targets;
    return { percent:pct, style:styles[style], segments };
  }

  // Controlled state. Read the shared selection at the point of the gesture,
  // including changes made in the graph, inspector or another progress style.
  function selection(state, machine, item) {
    const id = item?.kind === 'task' && state.handles.get(item.id);
    return id ? {tag:'Selected', id} : machine.initial();
  }

  function transition(state, intent, binding) {
    if (state !== active || !state?.host) return false;
    const {activeSwarm:sw, selectedSwarmItem:item} = C.view();
    if (!sw || scopeOf(sw) !== state.scope) return false;
    const machine = state.host.machine;
    let result;
    try {
      const prev = selection(state, machine, item);
      if (intent.tag === 'ToggleTask') {
        const ref = state.targets.get(intent.id);
        if (!ref || ref.key !== binding?.key) return false;
        const task = sw.tasks?.[ref.name];
        if (task?.name !== ref.name || generation(task) !== intent.generation) return false;
      } else if (intent.tag !== 'ClearSelection' || prev.tag !== 'Selected') {
        return false;
      }
      const next = machine.update(prev, intent);
      // A gesture can only target its own task or clear the inspector.
      if (next.tag === 'Empty') result = null;
      else if (next.tag === 'Selected' && next.id === intent.id) {
        result = {kind:'task', id:state.targets.get(next.id).name};
      } else throw Error('Unexpected task selection');
    } catch (_) {
      fail(pilot);
      return false;
    }
    pilot.transitions++;
    C.applyStepSelection(result);
    return true;
  }

  function release() {
    if (!active) return;
    const {bar, host} = active;
    active = null;
    if (!host) return; // Comparison never takes the mount.
    host.detach();
    C.domKeyCache?.delete(bar);
    bar.className = 'board-step-bar hidden';
    bar.removeAttribute('data-fari-surface');
    bar.setAttribute('role','progressbar');
    bar.setAttribute('aria-label','Swarm task progress');
    bar.setAttribute('aria-valuemin','0');
    bar.setAttribute('aria-valuemax','100');
    bar.setAttribute('aria-valuenow','0');
  }

  function refresh() {
    const sw = C.view().activeSwarm;
    if (sw) C.renderSwarmStepBar(null, null, null, C.computeEffectiveProgress(sw));
    else release();
  }

  function fail(current) {
    if (pilot !== current || current.failed) return;
    current.failed = true;
    current.unsubscribe?.();
    release();
    root.console?.warn?.('Task surface unavailable. Using the built-in progress strip.');
    refresh();
  }

  function configure(config) {
    const mode = config?.mode;
    const sha = config?.steps_sha256;
    const enabled = (mode === 'steps' || mode === 'compare') && /^[a-f0-9]{64}$/.test(sha);
    if (pilot && enabled && pilot.mode === mode && pilot.sha === sha) return;
    if (pilot) {
      pilot.controller.abort();
      pilot.unsubscribe?.();
      pilot = null;
      release();
      refresh();
    }
    if (!enabled || !N.fariSurface) return;
    const current = pilot = {mode, sha, controller:new AbortController(), transitions:0, comparisons:0, mismatches:0};
    fetchPlan(sha, current.controller.signal).then(plan => {
      if (current !== pilot) return;
      if (plan.abi !== 'fari.html/2') throw Error('Task selection requires a machine');
      if (mode === 'compare') current.project = N.fariSurface.compile(plan,'task_steps');
      current.plan = plan;
      // The header's existing condensed signature can miss generation-only changes.
      if (C.hasStore()) current.unsubscribe = N.store.subscribe(st => ({
        swarm: N.selectors.selectActiveSwarm(st), stats: st.active?.effectiveStats,
        selected: st.selection?.selectedItem, style: st.prefs?.progressStyle,
      }), refresh, N.shallowEqual);
      refresh();
    }).catch(() => fail(current));
  }

  function compare(state, model, rows) {
    const {nodes, bindings} = pilot.project(model);
    const machine = pilot.project.machine;
    const prev = selection(state, machine, C.view().selectedSwarmItem);
    const children = nodes[1]?.children || [];
    let slot = 0;
    const ok = machine.update(prev, {tag:'ClearSelection'}).tag === 'Empty'
      && (rows.length ? nodes[0]?.attrs.value === String(model.percent) : !nodes.length)
      && (!rows.length || (nodes[1]?.attrs.class.split(' ').includes('board-step-bar')
        && nodes[1]?.attrs.class.split(' ').includes('style-' + model.style.toLowerCase())))
      && children.length === rows.length && rows.every((row,i) => {
        const {tag, attrs} = children[i];
        const classes = attrs.class.split(' ');
        if (!classes.includes('board-step-seg') || !classes.includes(C.stepSegClassForBucket(row.bucket)) ||
            classes.includes('is-selected') !== row.selected || attrs['aria-label'] !== model.segments[i].label ||
            attrs.title !== model.segments[i].label) return false;
        if (!row.task) return tag === 'span' && attrs.role === 'img';
        const binding = bindings[slot++], action = binding?.intent;
        if (binding?.key !== model.segments[i].key) return false;
        if (action?.tag !== 'ToggleTask') return false;
        const next = machine.update(prev, action);
        return (row.selected ? next.tag === 'Empty' : next.tag === 'Selected' && next.id === action.id)
          && tag === 'button' && attrs['aria-pressed'] === String(row.selected)
          && attrs['aria-label'] === model.segments[i].label
          && state.targets.get(action.id)?.name === row.task.name && action.generation === generation(row.task);
      }) && slot === bindings.length;
    pilot.comparisons++;
    if (!ok && ++pilot.mismatches === 1) root.console?.warn?.('Task progress comparison failed.');
  }

  function render(bar, sw, style, pct, rows) {
    const current = pilot;
    if (!current?.plan || current.failed) return false;
    if (!Object.prototype.hasOwnProperty.call(styles, style) || !sw) { release(); return false; }
    const scope = scopeOf(sw);
    if (active && (active.scope !== scope || active.bar !== bar)) release();
    try {
      const state = active ||= {bar, scope, nextID:0, handles:new Map()};
      const model = buildModel(state,style,pct,rows);
      if (current.mode === 'compare') { compare(state,model,rows); return false; }
      if (!state.host) {
        state.host = N.fariSurface.mount(bar, current.plan, {
          entry:'task_steps', focusFallback:document.getElementById('btn-swarm-team'),
          onIntent:(intent,binding) => transition(state,intent,binding),
          onError:() => { if (state === active) fail(current); },
        });
        C.domKeyCache?.delete(bar);
        bar.className = 'fari-steps';
        for (const attr of ['role','aria-label','aria-valuemin','aria-valuemax','aria-valuenow','data-progress-style']) bar.removeAttribute(attr);
        bar.style.removeProperty('grid-template-columns');
        bar.dataset.fariSurface = 'task_steps';
        state.host.setVisible(!document.hidden && !N.api?.isHostOccluded?.());
      }
      state.host.stage(model);
      return true;
    } catch (_) {
      fail(current);
      return false;
    }
  }

  C.fariSteps = {
    configure, render,
    mounted: () => !!active?.host,
    clearSelection: () => transition(active, {tag:'ClearSelection'}),
    setVisible: value => active?.host?.setVisible(value),
    status: () => ({mode:pilot?.mode || 'off', mounted:!!active?.host, failed:!!pilot?.failed,
      transitions:pilot?.transitions || 0, comparisons:pilot?.comparisons || 0, mismatches:pilot?.mismatches || 0}),
  };
})(window);
