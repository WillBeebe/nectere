(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const FP = root.__nectereFormatPolicy;
  const { qs, _clampUtf8 } = N.fmt;
  const _cu = (v, n) => (_clampUtf8 ? _clampUtf8(String(v ?? ''), n) : String(v ?? '').slice(0, n));
  const U = (N._uiInternals = N._uiInternals || {});
  const {
    showToast, announceMilestone, isCredentialErrorText, isPeerAuthError, isPeerDegraded,
    formatBytesCompact, formatPeerDisplayName, computeFederationSummary, syncConnectionBanner, syncNoticeSlot, setBlockersPanelOpen,
    setAuthExpired, setOutage, renderFederationMesh, updateFreshnessUI, syncSheetBodyPadding,
    clampPopover, closeAllPopovers, bindPopovers, openConfirmDialog, bindConfirmDialog,
    bindTablistKeyboard, bindEscapeHandler,
    MODEL_ICON_PACK_KEY, MESH_PLACEMENT_POLICY_KEY, GRAPH_ORIENTATION_KEY, PROGRESS_STYLE_KEY,
    GRAPH_BG_TEXTURE_KEY, PLASMA_BRIGHTNESS_KEY, UI_SCALE_KEY,
    MIN_PLASMA_BRIGHTNESS, MAX_PLASMA_BRIGHTNESS, DEFAULT_PLASMA_BRIGHTNESS, DEFAULT_UI_SCALE,
  } = U;
  const GRAPH_STATE_POOLS_KEY = 'nectere.graphStatePools';
  const DEFAULT_GRAPH_STATE_POOLS = true;

  let prefsEpoch = 0;
  let meshPrefEpoch = 0;
  let meshPrefsLoaded = false;
  let meshPrefsInFlight = false;
  let brightnessSaveTimer = null;
  let syncingGraphTexInSet = false;
  let syncingGraphPoolsInSet = false;

  function normalizePlasmaBrightness(val) {
    const has = val !== null && val !== undefined && val !== '';
    const n = Number(typeof val === 'string' ? val.trim().replace(/%$/, '') : val);
    return FP.normalize_plasma_brightness(has, Number.isFinite(n) ? n : 0, Number.isFinite(n));
  }

  function readLocalPlasmaBrightness() {
    try {
      const raw = root.localStorage?.getItem(PLASMA_BRIGHTNESS_KEY);
      return normalizePlasmaBrightness(raw);
    } catch (_) {
      return DEFAULT_PLASMA_BRIGHTNESS;
    }
  }

  function writeLocalPlasmaBrightness(val) {
    try {
      root.localStorage?.setItem(PLASMA_BRIGHTNESS_KEY, String(normalizePlasmaBrightness(val)));
    } catch (_) {}
  }

  const lastPlasmaVars = new Map();
  let lastPlasmaDocEl = null;
  let lastPlasmaBoost = null;
  let lastPlasmaBrightnessPct = null;
  let pendingPlasmaBrightness = undefined;
  let pendingPlasmaSliderHue = undefined;
  let plasmaRafScheduled = false;

  function setDocStyleVarIfChanged(docEl, name, value) {
    if (lastPlasmaVars.get(name) === value) return;
    lastPlasmaVars.set(name, value);
    if (value) docEl.style.setProperty?.(name, value);
    else docEl.style.removeProperty?.(name);
  }

  function flushPlasmaDOM() {
    const docEl = document.documentElement;
    if (!docEl || !docEl.style) {
      pendingPlasmaBrightness = undefined;
      pendingPlasmaSliderHue = undefined;
      return;
    }
    if (docEl !== lastPlasmaDocEl) {
      lastPlasmaDocEl = docEl;
      lastPlasmaVars.clear();
      lastPlasmaBoost = null;
      lastPlasmaBrightnessPct = null;
    }
    if (pendingPlasmaBrightness !== undefined) {
      const pct = pendingPlasmaBrightness;
      pendingPlasmaBrightness = undefined;
      lastPlasmaBrightnessPct = pct;
      const pv = FP.compute_plasma_dom_vars(pct | 0);
      setDocStyleVarIfChanged(docEl, '--plasma-brightness', pv.brightness.toFixed(3));
      setDocStyleVarIfChanged(docEl, '--plasma-badge-bright', pv.badge_bright.toFixed(3));
      setDocStyleVarIfChanged(docEl, '--plasma-badge-sat', pv.badge_sat.toFixed(3));
      setDocStyleVarIfChanged(docEl, '--plasma-glow-blur', pv.glow_active ? `${(pv.glow_blur_x100 / 100).toFixed(2)}px` : '0px');
      setDocStyleVarIfChanged(docEl, '--plasma-glow-mix', pv.glow_active ? `${pv.glow_mix_pct}%` : '0%');
      setDocStyleVarIfChanged(docEl, '--plasma-mist-opacity', pv.mist_op.toFixed(3));
      if (lastPlasmaBoost !== pv.boost) {
        lastPlasmaBoost = pv.boost;
        if (pv.boost) docEl.setAttribute('data-plasma-boost', '1');
        else docEl.removeAttribute('data-plasma-boost');
      }
    }
    if (pendingPlasmaSliderHue !== undefined) {
      const hue = pendingPlasmaSliderHue;
      pendingPlasmaSliderHue = undefined;
      setDocStyleVarIfChanged(docEl, '--plasma-slider-hue', hue);
    }
  }

  function schedulePlasmaDOM() {
    if (plasmaRafScheduled) return;
    const raf = root.requestAnimationFrame || (typeof requestAnimationFrame === 'function' ? requestAnimationFrame : null);
    if (typeof raf === 'function') {
      plasmaRafScheduled = true;
      raf(() => {
        plasmaRafScheduled = false;
        flushPlasmaDOM();
      });
    } else {
      flushPlasmaDOM();
    }
  }

  function applyPlasmaBrightnessDOM(val) {
    const pct = normalizePlasmaBrightness(val);
    const docEl = document.documentElement;
    if (!docEl || !docEl.style) return;
    if (lastPlasmaDocEl === docEl && !plasmaRafScheduled && lastPlasmaBrightnessPct === pct) return;
    if (plasmaRafScheduled && pendingPlasmaBrightness === pct) return;
    pendingPlasmaBrightness = pct;
    schedulePlasmaDOM();
  }

  function setPlasmaSliderHue(themeId) {
    const docEl = document.documentElement;
    if (!docEl || !docEl.style) return;
    const hue = FP.graph_bg_slider_hue(_cu(String(themeId || '').trim().toLowerCase(), 32));
    if (lastPlasmaDocEl === docEl && !plasmaRafScheduled && lastPlasmaVars.get('--plasma-slider-hue') === hue) return;
    if (plasmaRafScheduled && pendingPlasmaSliderHue === hue) return;
    pendingPlasmaSliderHue = hue;
    schedulePlasmaDOM();
  }

  const _lo32 = (v) => _cu(String(v ?? '').trim().toLowerCase(), 32);
  const normalizeGraphOrientation = (orient) => FP.normalize_graph_orientation(_cu(String(orient || '').trim().toUpperCase(), 16));
  const normalizeProgressStyle = (style) => FP.normalize_progress_style(_lo32(style));
  const normalizeModelIconPack = (pack) => FP.normalize_model_icon_pack(_lo32(pack));
  const normalizeMeshPlacementPolicy = (policy) => FP.normalize_mesh_placement_policy(_lo32(policy));
  const effectiveMeshPlacementPolicy = (policy) => FP.effective_mesh_placement_policy(_lo32(policy));

  function readLocalModelIconPack() {
    try {
      const raw = root.localStorage?.getItem(MODEL_ICON_PACK_KEY);
      return normalizeModelIconPack(raw);
    } catch (_) {
      return 'physics';
    }
  }

  function readLocalMeshPlacementPolicy() {
    try {
      const raw = root.localStorage?.getItem(MESH_PLACEMENT_POLICY_KEY);
      return normalizeMeshPlacementPolicy(raw);
    } catch (_) {
      return '';
    }
  }

  function writeLocalModelIconPack(pack) {
    try {
      root.localStorage?.setItem(MODEL_ICON_PACK_KEY, pack);
    } catch (_) {}
  }

  function writeLocalMeshPlacementPolicy(policy) {
    try {
      root.localStorage?.setItem(MESH_PLACEMENT_POLICY_KEY, policy || '');
    } catch (_) {}
  }

  function readLocalGraphOrientation() {
    try {
      const raw = root.localStorage?.getItem(GRAPH_ORIENTATION_KEY);
      return normalizeGraphOrientation(raw);
    } catch (_) {
      return 'TD';
    }
  }

  function writeLocalGraphOrientation(orient) {
    try {
      root.localStorage?.setItem(GRAPH_ORIENTATION_KEY, normalizeGraphOrientation(orient));
    } catch (_) {}
  }

  function readLocalProgressStyle() {
    try {
      const raw = root.localStorage?.getItem(PROGRESS_STYLE_KEY);
      return normalizeProgressStyle(raw);
    } catch (_) {
      return 'breakout';
    }
  }

  function writeLocalProgressStyle(style) {
    try {
      root.localStorage?.setItem(PROGRESS_STYLE_KEY, normalizeProgressStyle(style));
    } catch (_) {}
  }

  const normalizeGraphBgTexture = (tex) => FP.normalize_graph_bg_texture(_lo32(tex));

  function readLocalGraphBgTexture() {
    try {
      const raw = root.localStorage?.getItem(GRAPH_BG_TEXTURE_KEY);
      return normalizeGraphBgTexture(raw);
    } catch (_) {
      return 'ascii';
    }
  }

  function writeLocalGraphBgTexture(tex) {
    try {
      root.localStorage?.setItem(GRAPH_BG_TEXTURE_KEY, normalizeGraphBgTexture(tex));
    } catch (_) {}
  }

  function normalizeGraphStatePools(val) {
    if (typeof val === 'boolean') return val;
    if (val === 0) return false;
    return FP.normalize_graph_state_pools(_cu(String(val ?? '').trim().toLowerCase(), 16));
  }

  function readLocalGraphStatePools() {
    try {
      const raw = root.localStorage?.getItem(GRAPH_STATE_POOLS_KEY);
      return normalizeGraphStatePools(raw);
    } catch (_) {
      return DEFAULT_GRAPH_STATE_POOLS;
    }
  }

  function writeLocalGraphStatePools(val) {
    try {
      root.localStorage?.setItem(GRAPH_STATE_POOLS_KEY, normalizeGraphStatePools(val) ? 'true' : 'false');
    } catch (_) {}
  }

  const normalizeUIScale = (val) => FP.normalize_ui_scale(_cu(String(val ?? '').trim().toLowerCase().replace(/%$/, '').trim(), 32));

  function readLocalUIScale() {
    try {
      const raw = root.localStorage?.getItem(UI_SCALE_KEY);
      return normalizeUIScale(raw);
    } catch (_) {
      return DEFAULT_UI_SCALE;
    }
  }

  function writeLocalUIScale(val) {
    try {
      root.localStorage?.setItem(UI_SCALE_KEY, normalizeUIScale(val));
    } catch (_) {}
  }

  function applyUIScaleDOM(val) {
    const next = normalizeUIScale(val);
    const docEl = typeof document !== 'undefined' ? document.documentElement : null;
    if (docEl && typeof docEl.setAttribute === 'function') {
      docEl.setAttribute('data-ui-scale', next);
    }
    return next;
  }

  function ensureUiPrefs() {
    if (N.store) return N.store.getState().prefs;
    if (!N.state) N.state = {};
    if (!N.state.uiPrefs || typeof N.state.uiPrefs !== 'object') {
      N.state.uiPrefs = {
        modelIconPack: readLocalModelIconPack(),
        meshPlacementPolicy: readLocalMeshPlacementPolicy(),
        graphOrientation: readLocalGraphOrientation(),
        progressStyle: readLocalProgressStyle(),
        graphBgTexture: readLocalGraphBgTexture(),
        graphStatePools: readLocalGraphStatePools(),
        plasmaBrightness: readLocalPlasmaBrightness(),
        uiScale: readLocalUIScale(),
      };
    } else {
      N.state.uiPrefs.modelIconPack = normalizeModelIconPack(N.state.uiPrefs.modelIconPack);
      if (N.state.uiPrefs.meshPlacementPolicy === undefined) {
        N.state.uiPrefs.meshPlacementPolicy = readLocalMeshPlacementPolicy();
      } else {
        N.state.uiPrefs.meshPlacementPolicy = normalizeMeshPlacementPolicy(N.state.uiPrefs.meshPlacementPolicy);
      }
      if (N.state.uiPrefs.graphOrientation === undefined) {
        N.state.uiPrefs.graphOrientation = readLocalGraphOrientation();
      } else {
        N.state.uiPrefs.graphOrientation = normalizeGraphOrientation(N.state.uiPrefs.graphOrientation);
      }
      if (N.state.uiPrefs.progressStyle === undefined) {
        N.state.uiPrefs.progressStyle = readLocalProgressStyle();
      } else {
        N.state.uiPrefs.progressStyle = normalizeProgressStyle(N.state.uiPrefs.progressStyle);
      }
      if (N.state.uiPrefs.graphBgTexture === undefined) {
        N.state.uiPrefs.graphBgTexture = readLocalGraphBgTexture();
      } else {
        N.state.uiPrefs.graphBgTexture = normalizeGraphBgTexture(N.state.uiPrefs.graphBgTexture);
      }
      if (N.state.uiPrefs.graphStatePools === undefined) {
        N.state.uiPrefs.graphStatePools = readLocalGraphStatePools();
      } else {
        N.state.uiPrefs.graphStatePools = normalizeGraphStatePools(N.state.uiPrefs.graphStatePools);
      }
      if (N.state.uiPrefs.plasmaBrightness === undefined) {
        N.state.uiPrefs.plasmaBrightness = readLocalPlasmaBrightness();
      } else {
        N.state.uiPrefs.plasmaBrightness = normalizePlasmaBrightness(N.state.uiPrefs.plasmaBrightness);
      }
      if (N.state.uiPrefs.uiScale === undefined) {
        N.state.uiPrefs.uiScale = readLocalUIScale();
      } else {
        N.state.uiPrefs.uiScale = normalizeUIScale(N.state.uiPrefs.uiScale);
      }
    }
    return N.state.uiPrefs;
  }

  function getModelIconPack() {
    return ensureUiPrefs().modelIconPack;
  }

  function getGraphOrientation() {
    return ensureUiPrefs().graphOrientation;
  }

  function getProgressStyle() {
    return ensureUiPrefs().progressStyle;
  }

  function getGraphBgTexture() {
    return normalizeGraphBgTexture(ensureUiPrefs().graphBgTexture);
  }

  function getGraphStatePools() {
    return normalizeGraphStatePools(ensureUiPrefs().graphStatePools);
  }

  function getPlasmaBrightness() {
    return normalizePlasmaBrightness(ensureUiPrefs().plasmaBrightness);
  }

  function getUIScale() {
    return normalizeUIScale(ensureUiPrefs().uiScale);
  }

  function syncUIScaleButtons(scale) {
    const activeScale = normalizeUIScale(scale);
    if (typeof document === 'undefined' || typeof document.querySelectorAll !== 'function') return;
    document.querySelectorAll('[data-pref-ui-scale]').forEach((btn) => {
      const raw = btn.dataset?.prefUiScale ?? btn.getAttribute?.('data-pref-ui-scale');
      const active = raw !== undefined && raw !== null && raw !== '' && normalizeUIScale(raw) === activeScale;
      btn.classList.toggle('active', active);
      btn.setAttribute('aria-pressed', String(active));
    });
  }

  function syncPlasmaBrightnessControls(val) {
    const pct = normalizePlasmaBrightness(val);
    const ratio = ((pct - MIN_PLASMA_BRIGHTNESS) / (MAX_PLASMA_BRIGHTNESS - MIN_PLASMA_BRIGHTNESS)) * 100;
    const slider = qs('pref-plasma-brightness');
    if (slider) {
      if (String(slider.value) !== String(pct)) slider.value = String(pct);
      slider.setAttribute('aria-valuenow', String(pct));
      slider.style?.setProperty('--slider-pct', `${ratio.toFixed(2)}%`);
    }
    const resetBtn = qs('pref-plasma-brightness-reset');
    if (resetBtn) {
      resetBtn.textContent = `${pct}%`;
      resetBtn.classList.toggle('is-custom', pct !== DEFAULT_PLASMA_BRIGHTNESS);
      resetBtn.setAttribute('aria-label', pct === DEFAULT_PLASMA_BRIGHTNESS
        ? 'Brightness 100%'
        : `Brightness ${pct}%, click to reset to 100%`);
    }
  }

  function syncGraphOrientationButtons(orient) {
    const next = normalizeGraphOrientation(orient);
    document.querySelectorAll('[data-ov-orient]').forEach((btn) => {
      const on = btn.dataset.ovOrient === next;
      btn.classList.toggle('active', on);
      btn.setAttribute('aria-pressed', String(on));
    });
  }

  function syncGraphBgTextureUI(tex) {
    const activeTex = normalizeGraphBgTexture(tex === undefined ? getGraphBgTexture() : tex);
    if (typeof document === 'undefined') return activeTex;
    if (typeof document.querySelectorAll === 'function') {
      document.querySelectorAll('[data-pref-graph-texture], [data-pref-graph-tex], [data-pref-graph-bg-texture]').forEach((btn) => {
        const raw = btn.dataset?.prefGraphTexture
          ?? btn.dataset?.prefGraphTex
          ?? btn.dataset?.prefGraphBgTexture
          ?? btn.getAttribute?.('data-pref-graph-texture')
          ?? btn.getAttribute?.('data-pref-graph-tex')
          ?? btn.getAttribute?.('data-pref-graph-bg-texture');
        const active = raw !== undefined && raw !== null && raw !== '' && normalizeGraphBgTexture(raw) === activeTex;
        btn.classList?.toggle('active', active);
        btn.setAttribute?.('aria-pressed', String(active));
      });
    }
    const surface = qs('sw-ov-graph-view');
    if (surface && typeof surface.setAttribute === 'function') {
      surface.setAttribute('data-living-texture', activeTex);
    }
    return activeTex;
  }

  function syncGraphStatePoolsControl(val) {
    const active = normalizeGraphStatePools(val === undefined ? getGraphStatePools() : val);
    const input = qs('pref-graph-state-pools');
    if (input && input.checked !== active) input.checked = active;
    if (typeof document !== 'undefined' && typeof document.querySelectorAll === 'function') {
      document.querySelectorAll('[data-pref-graph-state-pools]').forEach((el) => {
        if (el !== input && el.checked !== active) el.checked = active;
      });
    }
    return active;
  }

  function getMeshPlacementPolicy() {
    return normalizeMeshPlacementPolicy(ensureUiPrefs().meshPlacementPolicy);
  }

  function syncModelIconPackButtons(pack) {
    const activePack = normalizeModelIconPack(pack);
    document.querySelectorAll('[data-pref-icon-pack]').forEach((btn) => {
      const active = btn.dataset.prefIconPack === activePack;
      btn.classList.toggle('active', active);
      btn.setAttribute('aria-pressed', String(active));
    });
  }

  function syncMeshPlacementPolicyControls(policy) {
    const effective = effectiveMeshPlacementPolicy(policy);
    const selById = qs('mesh-placement-policy-select');
    if (selById && selById.value !== effective) {
      selById.value = effective;
    }
    document.querySelectorAll('[data-pref-mesh-policy]').forEach((el) => {
      if (el.tagName === 'SELECT') {
        if (el.value !== effective) el.value = effective;
      } else if (el.dataset) {
        const active = el.dataset.prefMeshPolicy === effective;
        el.classList.toggle('active', active);
        el.setAttribute('aria-pressed', String(active));
      }
    });
  }

  function getPrefsEpoch() {
    return N.store ? N.store.getState().prefs.epoch : prefsEpoch;
  }

  function getMeshPrefsEpoch() {
    return N.store ? N.store.getState().prefs.meshEpoch : meshPrefEpoch;
  }

  function setModelIconPack(pack, opts = {}) {
    const next = normalizeModelIconPack(pack);
    if (N.store && N.actions?.prefsUpdated) {
      N.store.dispatch(N.actions.prefsUpdated(
        { modelIconPack: next },
        { fromServer: Boolean(opts.fromServer), expectedEpoch: opts.expectedEpoch }
      ));
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ model_icon_pack: next })).catch(() => {});
      }
      return N.store.getState().prefs.modelIconPack;
    }
    const prefs = ensureUiPrefs();
    const prev = normalizeModelIconPack(prefs.modelIconPack);
    if (!opts.fromServer) {
      prefsEpoch += 1;
    }
    prefs.modelIconPack = next;
    writeLocalModelIconPack(next);
    syncModelIconPackButtons(next);

    if (!opts.fromServer || next !== prev) {
      N.swarm?.onPrefsChanged?.();
    }
    if (opts.persist !== false && N.api?.savePrefs) {
      Promise.resolve(N.api.savePrefs({ model_icon_pack: next })).catch(() => {});
    }
    return next;
  }

  function setGraphOrientation(orient, opts = {}) {
    const next = normalizeGraphOrientation(orient);
    if (N.store && N.actions?.prefsUpdated) {
      N.store.dispatch(N.actions.prefsUpdated(
        { graphOrientation: next },
        { fromServer: Boolean(opts.fromServer), expectedEpoch: opts.expectedEpoch }
      ));
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ graph_orientation: next })).catch(() => {});
      }
      return N.store.getState().prefs.graphOrientation;
    }
    const prefs = ensureUiPrefs();
    const prev = normalizeGraphOrientation(prefs.graphOrientation);
    if (!opts.fromServer) {
      prefsEpoch += 1;
    }
    prefs.graphOrientation = next;
    writeLocalGraphOrientation(next);
    syncGraphOrientationButtons(next);
    if (!opts.fromServer || next !== prev) {
      N.swarm?.onPrefsChanged?.();
    }
    if (opts.persist !== false && N.api?.savePrefs) {
      Promise.resolve(N.api.savePrefs({ graph_orientation: next })).catch(() => {});
    }
    return next;
  }

  function setProgressStyle(style, opts = {}) {
    const next = normalizeProgressStyle(style);
    if (N.store && N.actions?.prefsUpdated) {
      N.store.dispatch(N.actions.prefsUpdated(
        { progressStyle: next },
        { fromServer: Boolean(opts.fromServer), expectedEpoch: opts.expectedEpoch }
      ));
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ progress_style: next })).catch(() => {});
      }
      return N.store.getState().prefs.progressStyle;
    }
    const prefs = ensureUiPrefs();
    const prev = normalizeProgressStyle(prefs.progressStyle);
    if (!opts.fromServer) {
      prefsEpoch += 1;
    }
    prefs.progressStyle = next;
    writeLocalProgressStyle(next);
    if (!opts.fromServer || next !== prev) {
      N.swarm?.onPrefsChanged?.();
    }
    if (opts.persist !== false && N.api?.savePrefs) {
      Promise.resolve(N.api.savePrefs({ progress_style: next })).catch(() => {});
    }
    return next;
  }

  function applyGraphBgTextureEffects(tex, opts = {}) {
    const next = normalizeGraphBgTexture(tex);
    writeLocalGraphBgTexture(next);
    syncGraphBgTextureUI(next);
    const gridOpts = {
      persist: false,
      fromServer: true,
      broadcast: opts.broadcast !== undefined ? Boolean(opts.broadcast) : !opts.fromServer,
    };
    if (N.graph && typeof N.graph.setGraphBgTexture === 'function') {
      N.graph.setGraphBgTexture(next, gridOpts);
    } else if (N.livingGrid && typeof N.livingGrid.setTexture === 'function') {
      N.livingGrid.setTexture(next, gridOpts);
    }
    return next;
  }

  function setGraphBgTexture(tex, opts = {}) {
    const next = normalizeGraphBgTexture(tex);
    if (N.store && N.actions?.prefsUpdated) {
      const prev = normalizeGraphBgTexture(N.store.getState().prefs.graphBgTexture);
      syncingGraphTexInSet = true;
      try {
        N.store.dispatch(N.actions.prefsUpdated(
          { graphBgTexture: next },
          { fromServer: Boolean(opts.fromServer), expectedEpoch: opts.expectedEpoch }
        ));
      } finally {
        syncingGraphTexInSet = false;
      }
      const cur = normalizeGraphBgTexture(N.store.getState().prefs.graphBgTexture);
      const changed = cur !== prev;
      if (changed || opts.expectedEpoch === undefined) {
        applyGraphBgTextureEffects(cur, {
          fromServer: Boolean(opts.fromServer),
          broadcast: opts.broadcast !== undefined ? Boolean(opts.broadcast) : !opts.fromServer,
        });
      }
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ graph_bg_texture: cur })).catch(() => {});
      }
      return cur;
    }
    const prefs = ensureUiPrefs();
    if (!opts.fromServer) {
      prefsEpoch += 1;
    }
    prefs.graphBgTexture = next;
    applyGraphBgTextureEffects(next, {
      fromServer: Boolean(opts.fromServer),
      broadcast: opts.broadcast !== undefined ? Boolean(opts.broadcast) : !opts.fromServer,
    });
    if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
      Promise.resolve(N.api.savePrefs({ graph_bg_texture: next })).catch(() => {});
    }
    return next;
  }

  function applyGraphStatePoolsEffects(val, opts = {}) {
    const next = normalizeGraphStatePools(val);
    writeLocalGraphStatePools(next);
    syncGraphStatePoolsControl(next);
    const gridOpts = {
      persist: false,
      fromServer: true,
      broadcast: opts.broadcast !== undefined ? Boolean(opts.broadcast) : !opts.fromServer,
    };
    N.livingGrid?.setStatePools?.(next, gridOpts);
    return next;
  }

  function setGraphStatePools(val, opts = {}) {
    const next = normalizeGraphStatePools(val);
    if (N.store && N.actions?.prefsUpdated) {
      const prev = normalizeGraphStatePools(N.store.getState().prefs.graphStatePools);
      syncingGraphPoolsInSet = true;
      try {
        N.store.dispatch(N.actions.prefsUpdated(
          { graphStatePools: next },
          { fromServer: Boolean(opts.fromServer), expectedEpoch: opts.expectedEpoch }
        ));
      } finally {
        syncingGraphPoolsInSet = false;
      }
      const cur = normalizeGraphStatePools(N.store.getState().prefs.graphStatePools);
      if (cur !== prev || opts.expectedEpoch === undefined) {
        applyGraphStatePoolsEffects(cur, {
          fromServer: Boolean(opts.fromServer),
          broadcast: opts.broadcast !== undefined ? Boolean(opts.broadcast) : !opts.fromServer,
        });
      }
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ graph_state_pools: cur })).catch(() => {});
      }
      return cur;
    }
    const prefs = ensureUiPrefs();
    if (!opts.fromServer) prefsEpoch += 1;
    prefs.graphStatePools = next;
    applyGraphStatePoolsEffects(next, {
      fromServer: Boolean(opts.fromServer),
      broadcast: opts.broadcast !== undefined ? Boolean(opts.broadcast) : !opts.fromServer,
    });
    if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
      Promise.resolve(N.api.savePrefs({ graph_state_pools: next })).catch(() => {});
    }
    return next;
  }

  function setPlasmaBrightness(val, opts = {}) {
    const next = normalizePlasmaBrightness(val);
    const persistBrightness = () => {
      if (brightnessSaveTimer) {
        clearTimeout(brightnessSaveTimer);
        brightnessSaveTimer = null;
      }
      if (opts.fromServer || opts.persist === false || !N.api?.savePrefs) return;
      if (opts.debounce) {
        brightnessSaveTimer = setTimeout(() => {
          brightnessSaveTimer = null;
          Promise.resolve(N.api.savePrefs({ plasma_brightness: getPlasmaBrightness() })).catch(() => {});
        }, 160);
      } else {
        Promise.resolve(N.api.savePrefs({ plasma_brightness: next })).catch(() => {});
      }
    };
    if (N.store && N.actions?.prefsUpdated) {
      N.store.dispatch(N.actions.prefsUpdated(
        { plasmaBrightness: next },
        { fromServer: Boolean(opts.fromServer), expectedEpoch: opts.expectedEpoch }
      ));
      applyPlasmaBrightnessDOM(N.store.getState().prefs.plasmaBrightness);
      syncPlasmaBrightnessControls(N.store.getState().prefs.plasmaBrightness);
      N.livingGrid?.setBrightness?.(N.store.getState().prefs.plasmaBrightness, { instant: Boolean(opts.instant || opts.debounce) });
      N.gyro?.redrawAll?.();
      persistBrightness();
      return N.store.getState().prefs.plasmaBrightness;
    }
    const prefs = ensureUiPrefs();
    if (!opts.fromServer) prefsEpoch += 1;
    prefs.plasmaBrightness = next;
    writeLocalPlasmaBrightness(next);
    applyPlasmaBrightnessDOM(next);
    syncPlasmaBrightnessControls(next);
    N.livingGrid?.setBrightness?.(next, { instant: Boolean(opts.instant || opts.debounce) });
    N.gyro?.redrawAll?.();
    persistBrightness();
    return next;
  }

  function setUIScale(val, opts = {}) {
    const next = normalizeUIScale(val);
    if (N.store && N.actions?.prefsUpdated) {
      const wasBound = subscribedStore === N.store;
      const prev = normalizeUIScale(N.store.getState().prefs.uiScale);
      N.store.dispatch(N.actions.prefsUpdated(
        { uiScale: next },
        { fromServer: Boolean(opts.fromServer), expectedEpoch: opts.expectedEpoch }
      ));
      const cur = normalizeUIScale(N.store.getState().prefs.uiScale);
      writeLocalUIScale(cur);
      applyUIScaleDOM(cur);
      syncUIScaleButtons(cur);
      if (!wasBound && (!opts.fromServer || cur !== prev)) {
        N.swarm?.onPrefsChanged?.();
      }
      if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
        Promise.resolve(N.api.savePrefs({ ui_scale: cur })).catch(() => {});
      }
      return cur;
    }
    const prefs = ensureUiPrefs();
    const prev = normalizeUIScale(prefs.uiScale);
    if (!opts.fromServer) {
      prefsEpoch += 1;
    }
    prefs.uiScale = next;
    writeLocalUIScale(next);
    applyUIScaleDOM(next);
    syncUIScaleButtons(next);
    if (!opts.fromServer || next !== prev) {
      N.swarm?.onPrefsChanged?.();
    }
    if (!opts.fromServer && opts.persist !== false && N.api?.savePrefs) {
      Promise.resolve(N.api.savePrefs({ ui_scale: next })).catch(() => {});
    }
    return next;
  }

  function setMeshPlacementPolicy(policy, opts = {}) {
    const cleanRaw = String(policy ?? '').trim().toLowerCase();
    const next = cleanRaw === '' ? '' : normalizeMeshPlacementPolicy(cleanRaw);
    if (cleanRaw !== '' && !next) return getMeshPlacementPolicy();

    let epochAtSave = getMeshPrefsEpoch();
    if (N.store && N.actions?.prefsUpdated) {
      N.store.dispatch(N.actions.prefsUpdated(
        { meshPlacementPolicy: next },
        { fromServer: Boolean(opts.fromServer), expectedEpoch: opts.expectedEpoch }
      ));
      epochAtSave = N.store.getState().prefs.meshEpoch;
    } else {
      const prefs = ensureUiPrefs();
      const prev = normalizeMeshPlacementPolicy(prefs.meshPlacementPolicy);
      if (!opts.fromServer) {
        prefsEpoch += 1;
        meshPrefEpoch += 1;
      }
      epochAtSave = meshPrefEpoch;
      prefs.meshPlacementPolicy = next;
      writeLocalMeshPlacementPolicy(next);
      syncMeshPlacementPolicyControls(next);
      if (next !== prev) {
        renderFederationMesh();
        updateFreshnessUI();
      }
    }
    if (!opts.fromServer && opts.persist !== false) {
      const req = N.api?.savePrefs
        ? N.api.savePrefs({ mesh_placement_policy: next })
        : (N.api?.fetch ? N.api.fetch('/api/prefs', { method: 'POST', body: JSON.stringify({ mesh_placement_policy: next }) }) : null);
      if (req) {
        Promise.resolve(req)
          .then((saved) => {
            if (!saved || typeof saved !== 'object' || getMeshPrefsEpoch() !== epochAtSave) return;
            const serverPolicy = normalizeMeshPlacementPolicy(saved.mesh_placement_policy ?? saved.meshPlacementPolicy ?? '');
            if (serverPolicy !== next) {
              setMeshPlacementPolicy(serverPolicy, { persist: false, fromServer: true });
            }
          })
          .catch(() => {});
      }
    }
    return N.store ? N.store.getState().prefs.meshPlacementPolicy : next;
  }

  function ensureMeshPrefsLoaded(force = false) {
    const storeLoaded = Boolean(N.store && N.store.getState().prefs.loaded);
    if (meshPrefsInFlight || ((meshPrefsLoaded || storeLoaded) && !force)) return;
    const loader = N.api?.getPrefs || (N.api?.fetch ? () => N.api.fetch('/api/prefs', { method: 'GET' }) : null);
    if (!loader) return;
    meshPrefsInFlight = true;
    const epochAtStart = getPrefsEpoch();
    Promise.resolve(loader())
      .then((data) => {
        meshPrefsLoaded = true;
        if (!data || typeof data !== 'object' || getPrefsEpoch() !== epochAtStart) return;
        if (N.store && N.actions?.prefsLoaded) {
          N.store.dispatch(N.actions.prefsLoaded(data, { expectedEpoch: epochAtStart }));
          return;
        }
        const raw = data.mesh_placement_policy ?? data.meshPlacementPolicy;
        if (raw !== undefined) {
          setMeshPlacementPolicy(raw, { persist: false, fromServer: true });
        }
        const rawScale = data.ui_scale ?? data.uiScale;
        if (rawScale !== undefined) {
          setUIScale(rawScale, { persist: false, fromServer: true });
        }
        const rawTex = data.graph_bg_texture ?? data.graphBgTexture;
        if (rawTex) {
          setGraphBgTexture(rawTex, { persist: false, fromServer: true });
        }
        const rawPools = data.graph_state_pools ?? data.graphStatePools;
        if (rawPools !== undefined) {
          setGraphStatePools(rawPools, { persist: false, fromServer: true });
        }
      })
      .catch(() => {})
      .finally(() => {
        meshPrefsInFlight = false;
      });
  }

  function bindMeshPolicySelectElement(el) {
    if (!el) return;
    const effective = effectiveMeshPlacementPolicy(getMeshPlacementPolicy());
    if (el.tagName === 'SELECT') {
      if (el.value !== effective) el.value = effective;
      if (el.dataset && el.dataset.prefBound === '1') return;
      if (el.dataset) el.dataset.prefBound = '1';
      el.addEventListener?.('click', (e) => e.stopPropagation?.());
      el.addEventListener?.('change', (e) => {
        e.stopPropagation?.();
        setMeshPlacementPolicy(e.target?.value ?? el.value);
      });
      return;
    }
    if (el.dataset) {
      const active = el.dataset.prefMeshPolicy === effective;
      el.classList?.toggle('active', active);
      el.setAttribute?.('aria-pressed', String(active));
      if (el.dataset.prefBound === '1') return;
      el.dataset.prefBound = '1';
      el.addEventListener?.('click', (e) => {
        e.stopPropagation?.();
        if (el.dataset?.prefMeshPolicy) setMeshPlacementPolicy(el.dataset.prefMeshPolicy);
      });
    }
  }

  function bindMeshPolicyControls(container) {
    if (!container) return;
    const list = typeof container.querySelectorAll === 'function'
      ? container.querySelectorAll('[data-pref-mesh-policy]')
      : [];
    if (list && list.length) {
      list.forEach((el) => bindMeshPolicySelectElement(el));
    } else {
      bindMeshPolicySelectElement(qs('mesh-placement-policy-select'));
    }
  }

  let subscribedStore = null;

  const meshSnapKeyCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  function meshSnapKey(snap) {
    if (!snap || typeof snap !== 'object') return '';
    if (meshSnapKeyCache) {
      const hit = meshSnapKeyCache.get(snap);
      if (hit !== undefined) return hit;
    }
    let key = '';
    try { key = JSON.stringify(snap); } catch (_) { key = String(snap); }
    if (meshSnapKeyCache) meshSnapKeyCache.set(snap, key);
    return key;
  }

  function bindStoreSubscriptions() {
    if (!N.store || typeof N.store.subscribe !== 'function' || subscribedStore === N.store) return;
    subscribedStore = N.store;
    const eq = typeof N.shallowEqual === 'function' ? N.shallowEqual : undefined;

    N.store.subscribe(
      (s) => ({
        snapKey: meshSnapKey(s.mesh.snap),
        error: s.mesh.error,
        authExpired: s.health.authExpired,
        meshPlacementPolicy: s.prefs.meshPlacementPolicy,
        progressStyle: s.prefs.progressStyle,
        graphBgTheme: s.prefs.graphBgTheme,
      }),
      () => renderFederationMesh(),
      eq
    );

    N.store.subscribe(
      (s) => ({
        lsConnected: s.health.data?.ls_connected ?? null,
        streamMode: s.health.streamMode,
        lastSyncAt: s.health.lastSyncAt,
        consecutiveErrors: s.health.consecutiveErrors,
        authExpired: s.health.authExpired,
        meshSnapKey: meshSnapKey(s.mesh.snap),
        meshError: s.mesh.error,
      }),
      () => updateFreshnessUI(),
      eq
    );

    N.store.subscribe(
      (s) => ({
        authExpired: s.health.authExpired,
        outageMessage: s.health.outageMessage,
      }),
      () => syncConnectionBanner(),
      eq
    );

    N.store.subscribe(
      N.selectors?.selectPrefs || ((s) => s.prefs),
      (nextPrefs, prevPrefs) => {
        const packChanged = nextPrefs.modelIconPack !== prevPrefs?.modelIconPack;
        const orientChanged = nextPrefs.graphOrientation !== prevPrefs?.graphOrientation;
        const styleChanged = nextPrefs.progressStyle !== prevPrefs?.progressStyle;
        const policyChanged = nextPrefs.meshPlacementPolicy !== prevPrefs?.meshPlacementPolicy;
        const bgChanged = nextPrefs.graphBgTheme !== prevPrefs?.graphBgTheme;
        const texChanged = nextPrefs.graphBgTexture !== prevPrefs?.graphBgTexture;
        const poolsChanged = nextPrefs.graphStatePools !== prevPrefs?.graphStatePools;
        const brightnessChanged = nextPrefs.plasmaBrightness !== prevPrefs?.plasmaBrightness;
        const uiScaleChanged = nextPrefs.uiScale !== prevPrefs?.uiScale;
        if (packChanged) {
          writeLocalModelIconPack(nextPrefs.modelIconPack);
          syncModelIconPackButtons(nextPrefs.modelIconPack);
        }
        if (orientChanged) {
          writeLocalGraphOrientation(nextPrefs.graphOrientation);
          syncGraphOrientationButtons(nextPrefs.graphOrientation);
        }
        if (styleChanged) {
          writeLocalProgressStyle(nextPrefs.progressStyle);
        }
        if (policyChanged) {
          writeLocalMeshPlacementPolicy(nextPrefs.meshPlacementPolicy);
          syncMeshPlacementPolicyControls(nextPrefs.meshPlacementPolicy);
        }
        if (bgChanged && nextPrefs.graphBgTheme) {
          setPlasmaSliderHue(nextPrefs.graphBgTheme);
          N.livingGrid?.setTheme?.(nextPrefs.graphBgTheme, { persist: false, fromServer: true, broadcast: false });
        }
        if (texChanged && !syncingGraphTexInSet) {
          applyGraphBgTextureEffects(nextPrefs.graphBgTexture, {
            fromServer: true,
            broadcast: false,
          });
        }
        if (poolsChanged && !syncingGraphPoolsInSet) {
          applyGraphStatePoolsEffects(nextPrefs.graphStatePools, {
            fromServer: true,
            broadcast: false,
          });
        }
        if (brightnessChanged) {
          writeLocalPlasmaBrightness(nextPrefs.plasmaBrightness);
          applyPlasmaBrightnessDOM(nextPrefs.plasmaBrightness);
          syncPlasmaBrightnessControls(nextPrefs.plasmaBrightness);
          N.livingGrid?.setBrightness?.(nextPrefs.plasmaBrightness);
          N.gyro?.redrawAll?.();
        }
        if (uiScaleChanged) {
          writeLocalUIScale(nextPrefs.uiScale);
          applyUIScaleDOM(nextPrefs.uiScale);
          syncUIScaleButtons(nextPrefs.uiScale);
        }
        const onlySilentPrefEdit =
          !packChanged && !orientChanged && !styleChanged && !uiScaleChanged && (
            nextPrefs.meshEpoch !== prevPrefs?.meshEpoch ||
            nextPrefs.brightnessEpoch !== prevPrefs?.brightnessEpoch ||
            nextPrefs.bgEpoch !== prevPrefs?.bgEpoch
          );
        const userVisualLayoutEdit = nextPrefs.epoch !== prevPrefs?.epoch && !onlySilentPrefEdit;
        if (packChanged || orientChanged || styleChanged || uiScaleChanged || userVisualLayoutEdit) {
          N.swarm?.onPrefsChanged?.();
        }
      },
      eq
    );
  }

  function bindPrefsControls() {
    bindStoreSubscriptions();
    syncModelIconPackButtons(getModelIconPack());
    syncGraphOrientationButtons(getGraphOrientation());
    const initTexture = getGraphBgTexture();
    syncGraphBgTextureUI(initTexture);
    const curGridTex = (N.livingGrid && typeof N.livingGrid.getTexture === 'function')
      ? N.livingGrid.getTexture()
      : N.graph?.getGraphBgTexture?.();
    if (curGridTex !== undefined && normalizeGraphBgTexture(curGridTex) !== initTexture) {
      applyGraphBgTextureEffects(initTexture, { fromServer: true, broadcast: false });
    }
    const initPools = getGraphStatePools();
    syncGraphStatePoolsControl(initPools);
    const curGridPools = N.livingGrid?.getStatePools?.();
    if (curGridPools !== undefined && normalizeGraphStatePools(curGridPools) !== initPools) {
      N.livingGrid?.setStatePools?.(initPools, { persist: false, fromServer: true, broadcast: false });
    }
    syncMeshPlacementPolicyControls(getMeshPlacementPolicy());
    const initBrightness = getPlasmaBrightness();
    applyPlasmaBrightnessDOM(initBrightness);
    syncPlasmaBrightnessControls(initBrightness);
    const initScale = getUIScale();
    applyUIScaleDOM(initScale);
    syncUIScaleButtons(initScale);
    setPlasmaSliderHue(N.store ? N.store.getState().prefs.graphBgTheme : N.livingGrid?.getTheme?.());
    ensureMeshPrefsLoaded();
    const brightnessInput = qs('pref-plasma-brightness');
    if (brightnessInput && brightnessInput.dataset.prefBound !== '1') {
      brightnessInput.dataset.prefBound = '1';
      brightnessInput.addEventListener('click', (e) => e.stopPropagation());
      brightnessInput.addEventListener('pointerdown', (e) => e.stopPropagation());
      brightnessInput.addEventListener('input', (e) => {
        e.stopPropagation();
        setPlasmaBrightness(e.target?.value ?? brightnessInput.value, { debounce: true, instant: true });
      });
      brightnessInput.addEventListener('change', (e) => {
        e.stopPropagation();
        setPlasmaBrightness(e.target?.value ?? brightnessInput.value, { debounce: false, instant: true });
      });
    }
    const brightnessReset = qs('pref-plasma-brightness-reset');
    if (brightnessReset && brightnessReset.dataset.prefBound !== '1') {
      brightnessReset.dataset.prefBound = '1';
      brightnessReset.addEventListener('click', (e) => {
        e.stopPropagation();
        setPlasmaBrightness(DEFAULT_PLASMA_BRIGHTNESS, { debounce: false, instant: true });
      });
    }
    const poolsInput = qs('pref-graph-state-pools');
    if (poolsInput && poolsInput.dataset?.prefBound !== '1') {
      if (poolsInput.dataset) poolsInput.dataset.prefBound = '1';
      poolsInput.addEventListener('click', (e) => e.stopPropagation());
      poolsInput.addEventListener('change', (e) => {
        e.stopPropagation();
        setGraphStatePools(Boolean(e.target?.checked ?? poolsInput.checked));
      });
    }
    document.querySelectorAll('[data-pref-icon-pack]').forEach((btn) => {
      if (btn.dataset.prefBound === '1') return;
      btn.dataset.prefBound = '1';
      btn.addEventListener('click', (e) => {
        e.stopPropagation();
        setModelIconPack(btn.dataset.prefIconPack);
      });
    });
    document.querySelectorAll('[data-pref-graph-texture]').forEach((btn) => {
      if (btn.dataset?.prefBound === '1' || btn.dataset?.prefGraphTexBound === '1') return;
      if (btn.dataset) {
        btn.dataset.prefBound = '1';
        btn.dataset.prefGraphTexBound = '1';
      }
      btn.addEventListener('click', (e) => {
        e?.stopPropagation?.();
        const val = btn.dataset?.prefGraphTexture ?? btn.getAttribute?.('data-pref-graph-texture');
        setGraphBgTexture(val);
      });
    });
    document.querySelectorAll('[data-pref-ui-scale]').forEach((btn) => {
      if (btn.dataset?.prefBound === '1') return;
      if (btn.dataset) btn.dataset.prefBound = '1';
      btn.addEventListener('click', (e) => {
        e?.stopPropagation?.();
        const val = btn.dataset?.prefUiScale ?? btn.getAttribute?.('data-pref-ui-scale');
        setUIScale(val);
      });
    });
    document.querySelectorAll('[data-pref-mesh-policy]').forEach((el) => {
      if (el.tagName === 'SELECT') {
        bindMeshPolicySelectElement(el);
        return;
      }
      if (el.dataset.prefBound === '1') return;
      el.dataset.prefBound = '1';
      el.addEventListener('click', (e) => {
        e.stopPropagation();
        setMeshPlacementPolicy(el.dataset.prefMeshPolicy);
      });
    });
  }

  Object.assign(U, {
    effectiveMeshPlacementPolicy,
    getProgressStyle,
    getMeshPlacementPolicy,
    ensureMeshPrefsLoaded,
    bindMeshPolicyControls,
  });

  // Seed elemental plasma CSS brightness, texture UI, and display scale immediately to avoid flash before hydration
  applyPlasmaBrightnessDOM(readLocalPlasmaBrightness());
  applyUIScaleDOM(readLocalUIScale());
  syncGraphBgTextureUI(readLocalGraphBgTexture());
  syncGraphStatePoolsControl(readLocalGraphStatePools());

  N.ui = {
    normalizeModelIconPack,
    normalizeMeshPlacementPolicy,
    normalizeGraphOrientation,
    normalizeProgressStyle,
    normalizeGraphBgTexture,
    normalizeGraphStatePools,
    normalizePlasmaBrightness,
    normalizeUIScale,
    effectiveMeshPlacementPolicy,
    readLocalModelIconPack,
    readLocalMeshPlacementPolicy,
    readLocalGraphOrientation,
    readLocalProgressStyle,
    readLocalGraphBgTexture,
    readLocalGraphStatePools,
    readLocalPlasmaBrightness,
    readLocalUIScale,
    getModelIconPack,
    getMeshPlacementPolicy,
    getGraphOrientation,
    getProgressStyle,
    getGraphBgTexture,
    getGraphStatePools,
    getPlasmaBrightness,
    getUIScale,
    setModelIconPack,
    setMeshPlacementPolicy,
    setGraphOrientation,
    setProgressStyle,
    setGraphBgTexture,
    setGraphStatePools,
    setPlasmaBrightness,
    setUIScale,
    setPlasmaSliderHue,
    applyPlasmaBrightnessDOM,
    applyUIScaleDOM,
    syncModelIconPackButtons,
    syncGraphOrientationButtons,
    syncGraphBgTextureUI,
    syncGraphStatePoolsControl,
    syncMeshPlacementPolicyControls,
    syncPlasmaBrightnessControls,
    syncUIScaleButtons,
    bindPrefsControls,
    bindStoreSubscriptions,
    getPrefsEpoch,
    showToast,
    announceMilestone,
    setAuthExpired,
    setOutage,
    syncConnectionBanner,
    syncNoticeSlot,
    setBlockersPanelOpen,
    renderFederationMesh,
    computeFederationSummary,
    formatPeerDisplayName,
    formatBytesCompact,
    isCredentialErrorText,
    isPeerDegraded,
    isPeerAuthError,
    updateFreshnessUI,
    syncSheetBodyPadding,
    clampPopover,
    closeAllPopovers,
    bindPopovers,
    openConfirmDialog,
    bindConfirmDialog,
    bindTablistKeyboard,
    bindEscapeHandler,
  };
  bindStoreSubscriptions();

  delete N._uiInternals;
})(window);
