(function (root) {
  'use strict';
  const N = (root.__nectere = root.__nectere || {});
  const controls = {
    member_filter: {
      choices: { all: { tag: 'All' }, working: { tag: 'Working' } },
      selected: (v, st) => v.memberStateFilter || st.ui?.memberStateFilter || 'all',
      commit: value => N.store.dispatch(N.actions.uiUpdated({ memberStateFilter: value })),
    },
    style_picker: {
      choices: {
        breakout: { tag: 'Breakout', intent: 'SaveBreakout' },
        studio: { tag: 'Studio', intent: 'SaveStudio' },
        pulse: { tag: 'Pulse', intent: 'SavePulse' },
        equalizer: { tag: 'Equalizer', intent: 'SaveEqualizer' },
        hatch: { tag: 'Hatch', intent: 'SaveHatch' },
        charge: { tag: 'Charge', intent: 'SaveCharge' },
      },
      selected: (_v, st) => st.prefs?.progressStyle || N.ui?.getProgressStyle?.() || 'breakout',
      commit: value => N.ui.setProgressStyle(value, { persist: false }),
      prefKey: 'progress_style',
    },
    icon_pack: {
      choices: {
        elements: { tag: 'Elements', intent: 'PickElements' },
        physics: { tag: 'Elemental', intent: 'PickElemental' },
        text: { tag: 'Text', field: 'text_pack', intent: 'PickText' },
      },
      selected: (_v, st) => st.prefs?.modelIconPack || N.ui?.getModelIconPack?.() || 'elements',
      commit: value => N.ui?.setModelIconPack?.(value, { persist: false }),
      prefKey: 'model_icon_pack',
    },
    bg_theme: {
      choices: {
        krypton: { tag: 'Krypton', intent: 'PickKrypton' },
        hydrogen: { tag: 'H', intent: 'PickH' },
        helium: { tag: 'Helium', intent: 'PickHelium' },
        neon: { tag: 'Ne', intent: 'PickNe' },
        titanium: { tag: 'Titanium', intent: 'PickTitanium' },
        argon: { tag: 'Argon', intent: 'PickArgon' },
        off: { tag: 'Off', intent: 'PickOff' },
      },
      selected: (_v, st) => st.prefs?.graphBgTheme || N.livingGrid?.getTheme?.() || 'krypton',
      commit: value => {
        N.livingGrid?.setTheme?.(value, { persist: false });
        if (N.store && N.actions?.prefsUpdated && N.store.getState().prefs?.graphBgTheme !== value) {
          N.store.dispatch(N.actions.prefsUpdated({ graphBgTheme: value }, { fromServer: false }));
          try { root.localStorage?.setItem('nectere.graphBgTheme', value); } catch (_) {}
        }
        N.ui?.setPlasmaSliderHue?.(value);
      },
      prefKey: 'graph_bg_theme',
    },
    bg_texture: {
      choices: {
        strokes: { tag: 'Strokes', intent: 'PickStrokes' },
        ascii: { tag: 'Ascii', intent: 'PickAscii' },
        braille: { tag: 'Braille', intent: 'PickBraille' },
        hex: { tag: 'Hex', intent: 'PickHex' },
        katakana: { tag: 'Katakana', intent: 'PickKatakana' },
        circuit: { tag: 'Circuit', intent: 'PickCircuit' },
        halftone: { tag: 'Halftone', intent: 'PickHalftone' },
        blocks: { tag: 'Blocks', intent: 'PickBlocks' },
        runes: { tag: 'Runes', intent: 'PickRunes' },
        topo: { tag: 'Topo', intent: 'PickTopo' },
      },
      selected: (_v, st) => st.prefs?.graphBgTexture || N.ui?.getGraphBgTexture?.() || 'strokes',
      commit: value => N.ui?.setGraphBgTexture?.(value, { persist: false }),
      prefKey: 'graph_bg_texture',
    },
    scale_picker: {
      choices: {
        auto: { tag: 'Auto', field: 'auto_scale', intent: 'PickAuto' },
        100: { tag: 'S100', intent: 'Pick100' },
        125: { tag: 'S125', intent: 'Pick125' },
        150: { tag: 'S150', intent: 'Pick150' },
      },
      selected: (_v, st) => st.prefs?.uiScale || N.ui?.getUIScale?.() || 'auto',
      commit: value => N.ui?.setUIScale?.(value, { persist: false }),
      prefKey: 'ui_scale',
    },
  };
  const handles = new Map();
  let running = false, subscribedStore = null, unsubscribe = null;
  let countScope = null, counts = null;
  let decoratingStylePicker = false;
  const STYLE_PICKER_KEYS = new Set(['breakout', 'studio', 'pulse', 'equalizer', 'hatch', 'charge']);

  function styleKeyForButton(btn) {
    if (!btn) return '';
    const explicit = String(btn.dataset?.style || btn.getAttribute?.('data-style') || btn.getAttribute?.('data-value') || btn.value || '').trim().toLowerCase();
    if (STYLE_PICKER_KEYS.has(explicit)) return explicit;
    const label = String(btn.textContent || '').trim().toLowerCase();
    return STYLE_PICKER_KEYS.has(label) ? label : '';
  }

  function decorateStylePickerHost(host, obs) {
    const C = N._swarmInternals;
    if (!host || typeof C?.decorateStepBar !== 'function' || decoratingStylePicker) return;
    if (typeof host.querySelectorAll !== 'function' || !root.document?.createElement) return;
    decoratingStylePicker = true;
    try {
      const buttons = host.querySelectorAll('button');
      for (let i = 0; i < buttons.length; i += 1) {
        const btn = buttons[i];
        const style = styleKeyForButton(btn);
        if (!style) continue;
        let sample = btn.querySelector?.('.style-picker-sample');
        if (sample && sample.getAttribute?.('data-style') !== style) {
          sample.remove?.();
          sample = null;
        }
        if (!sample) {
          sample = root.document.createElement('span');
          sample.className = 'style-picker-sample';
          sample.setAttribute('aria-hidden', 'true');
          sample.setAttribute('data-style', style);
          const bar = root.document.createElement('span');
          bar.className = `board-step-bar is-mini style-${style}`;
          bar.setAttribute('data-progress-style', style);
          bar.style.gridTemplateColumns = '1fr';
          const seg = root.document.createElement('span');
          seg.className = 'board-step-seg is-work';
          bar.appendChild(seg);
          sample.appendChild(bar);
          btn.appendChild(sample);
        }
        C.decorateStepBar(sample, style);
      }
    } finally {
      obs?.takeRecords?.();
      decoratingStylePicker = false;
    }
  }

  function view() { return N._swarmInternals?.view?.() || {}; }
  function scope(v) { return String(v.activeSwarm?.swarm_id || ''); }
  function syncCounts(id) {
    if (id !== countScope) { countScope = id; counts = null; }
  }
  function selected(name, v, st) {
    return controls[name].selected(v, st);
  }
  function read(name) {
    const v = view(), id = scope(v), st = N.store.getState(), choices = controls[name].choices;
    syncCounts(id);
    let value = selected(name, v, st);
    if (!Object.prototype.hasOwnProperty.call(choices, value)) value = Object.keys(choices)[0];
    const tag = choices[value].tag, model = {};
    for (const [key, choice] of Object.entries(choices)) {
      model[choice.field || choice.tag.toLowerCase()] = key === value;
    }
    if (name === 'member_filter') {
      model.allLabel = counts && counts.total > 4 ? `All (${counts.total})` : 'All';
      model.workingLabel = counts && counts.total > 4 ? `Working (${counts.working})` : 'Working';
    }
    return { state: { tag }, model, scope: id };
  }
  function commit(name, next) {
    const cfg = controls[name];
    const value = Object.keys(cfg.choices).find(key => cfg.choices[key].tag === next.tag);
    cfg.commit(value);
  }
  function buildEffects(name) {
    const cfg = controls[name];
    if (!cfg.prefKey) return {};
    return Object.fromEntries(Object.entries(cfg.choices).map(([value, choice]) =>
      [choice.intent, () => N.api?.savePrefs?.({ [cfg.prefKey]: value })]));
  }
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
    item.styleObserver?.disconnect?.();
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
    for (const name of Object.keys(controls)) {
      const host = root.document.getElementById('fari-' + name), plan = N.fariControlPlans?.[name];
      const old = handles.get(name);
      if (old && old.host !== host) remove(name, old);
      if (!host || !plan || handles.has(name)) continue;
      try {
        const handle = N.fariApplication.mount(host, plan, {
          entry: name, read: () => read(name), commit: next => commit(name, next),
          effects: buildEffects(name),
          onError: error => root.console?.warn?.('Fari control ' + name + ':', error),
        });
        const stopClick = event => event.stopPropagation();
        host.addEventListener('click', stopClick);
        let styleObserver = null;
        if (name === 'style_picker' && typeof root.MutationObserver === 'function' && typeof host.querySelectorAll === 'function') {
          styleObserver = new root.MutationObserver(() => decorateStylePickerHost(host, styleObserver));
          try {
            styleObserver.observe(host, { childList: true, subtree: true });
          } catch (_) {
            styleObserver = null;
          }
        }
        handles.set(name, { host, handle, stopClick, styleObserver });
        if (name === 'member_filter' && N._swarmInternals?.isSubTabVisible?.('subtab-members')) {
          N._swarmInternals.renderSwarmMembers?.();
        }
      } catch (error) { root.console?.warn?.('Fari control ' + name + ':', error); }
    }
    refresh();
    const spItem = handles.get('style_picker');
    if (spItem) decorateStylePickerHost(spItem.host, spItem.styleObserver);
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
    counts = { total, working };
    handles.get('member_filter')?.handle.refresh();
  }
  function status() { return { running, mounted: Array.from(handles.keys()) }; }
  N.fariControls = Object.freeze({ start, stop, setMemberCounts, status });
})(globalThis);
