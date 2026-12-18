(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const { qs, esc, elapsedBetween, redactPaths } = N.fmt;
  const deepLinkSwarmId = String(N.api?.initialSwarmId || '').trim();
  const VALID_SUBTABS = new Set(['overview', 'board', 'members', 'proofs', 'blackboard']);
  const rawSub = String(N.api?.initialSubTab || '').trim().toLowerCase();
  const deepLinkSubTab = VALID_SUBTABS.has(rawSub) ? rawSub : '';

  if (!N.store && typeof N.createStore === 'function') {
    N.store = N.createStore();
  }
  if (N.store && !Object.getOwnPropertyDescriptor(N, 'state')?.get && typeof N.bindLegacyStateFacade === 'function') {
    N.bindLegacyStateFacade(N, N.store);
  }
  N.ui?.bindStoreSubscriptions?.();
  const applyCachedUIScaleAtBoot = () => {
    let cachedScale = '';
    try {
      const raw = root.localStorage?.getItem('nectere.uiScale');
      if (raw !== null && raw !== undefined && raw !== '') {
        cachedScale = N.ui?.normalizeUIScale
          ? N.ui.normalizeUIScale(raw)
          : String(raw).trim().toLowerCase().replace(/%$/, '').trim();
      }
    } catch (_) {}
    const effective = cachedScale || N.ui?.getUIScale?.() || N.ui?.readLocalUIScale?.() || 'auto';
    if (cachedScale && N.store && N.actions?.prefsUpdated && !N.store.getState().prefs.loaded && N.store.getState().prefs.uiScale !== cachedScale) {
      N.store.dispatch(N.actions.prefsUpdated({ uiScale: cachedScale }, { fromCache: true }));
    }
    N.ui?.applyUIScaleDOM?.(effective);
    N.ui?.syncUIScaleButtons?.(effective);
  };
  applyCachedUIScaleAtBoot();
  const applyCachedGraphBgTextureAtBoot = () => {
    let cachedTex = '';
    try {
      const raw = root.localStorage?.getItem('nectere.graphBgTexture');
      if (raw !== null && raw !== undefined && raw !== '') {
        cachedTex = N.ui?.normalizeGraphBgTexture
          ? N.ui.normalizeGraphBgTexture(raw)
          : String(raw).trim().toLowerCase();
      }
    } catch (_) {}
    const effective = cachedTex || N.ui?.getGraphBgTexture?.() || N.ui?.readLocalGraphBgTexture?.() || 'strokes';
    if (cachedTex && N.store && N.actions?.prefsUpdated && !N.store.getState().prefs.loaded && N.store.getState().prefs.graphBgTexture !== cachedTex) {
      N.store.dispatch(N.actions.prefsUpdated({ graphBgTexture: cachedTex }, { fromCache: true }));
    }
    N.ui?.syncGraphBgTextureUI?.(effective);
  };
  applyCachedGraphBgTextureAtBoot();

  if (N.store && N.actions) {
    const stInit = N.store.getState();
    const taskFromApi = String(N.api?.initialTaskName || '').trim();
    if (deepLinkSwarmId && stInit.selection.selectedSwarmId !== deepLinkSwarmId) {
      N.store.dispatch(N.actions.swarmSelected(deepLinkSwarmId, {
        autoFollowConv: false,
        pendingDeepLinkTask: taskFromApi,
      }));
    } else if (!deepLinkSwarmId && taskFromApi && stInit.selection.pendingDeepLinkTask !== taskFromApi) {
      N.store.dispatch(N.actions.deepLinkTaskSet(taskFromApi));
    }
    if (deepLinkSubTab && stInit.ui.activeSubTab !== deepLinkSubTab) {
      N.store.dispatch(N.actions.uiSubtabSet(deepLinkSubTab));
    }
  } else if (!N.state) {
    N.state = {
      health: null, federationMesh: null, federationError: '', federationUpdatedAt: 0,
      models: [], workspaceUris: [], streamMode: 'polling', lastSyncAt: 0, consecutiveErrors: 0,
      swarmsLoaded: false, swarms: [], selectedSwarmId: deepLinkSwarmId || null, chatSwarmId: null,
      activeSwarm: null, activeSwarmReady: [], autoFollowConv: !deepLinkSwarmId,
      pendingDeepLinkTask: String(N.api?.initialTaskName || '').trim(),
      swarmDetailsOpen: false, goalExpanded: false, overviewMode: 'graph', overviewScope: 'all',
      selectedSwarmItem: null, attentionDrafts: {}, lastBlockerSig: '',
      boardEntries: [], boardHeadSeq: 0, boardSwarmId: null, boardKind: 'all', boardShowAll: false,
      boardAutoScroll: true, boardRenderedKey: '', boardRenderedSeq: 0, boardDatalistSig: '',
      memberStateFilter: 'all', expandedMembers: new Set(),
      proofReport: null, proofSwarmId: null, proofHasRaw: false, proofLoading: false, expandedProofs: new Set(),
      uiPrefs: {
        modelIconPack: N.ui?.readLocalModelIconPack?.() || 'elements',
        graphBgTexture: N.ui?.readLocalGraphBgTexture?.() || 'strokes',
        uiScale: N.ui?.readLocalUIScale?.() || 'auto',
      },
      lastSwarmRenderSig: '', lastMembersRenderSig: '', lastBoardRenderSig: '', lastBoardChanSig: '',
      lastBoardThreadSig: '', lastBlackboardRenderSig: '', lastProofsRenderSig: '',
      swarmUsage: null, swarmUsageCache: new Map(),
    };
  }
  const S = N.state;
  const getHealth = () => (N.store ? N.store.getState().health : S);
  const getMesh = () => (N.store ? N.store.getState().mesh : { snap: S.federationMesh, error: S.federationError, updatedAt: S.federationUpdatedAt });
  const isUiOccluded = () => Boolean(
    (typeof N.api?.isHostOccluded === 'function' && N.api.isHostOccluded()) ||
    (typeof document !== 'undefined' && (
      document.hidden ||
      document.documentElement?.getAttribute?.('data-host-occluded') === '1'
    )) ||
    root.sidecar?.isHostOccluded?.()
  );
  function ensureChunk(name, onReady) {
    if (!N.chunks || N.chunks.isLoaded(name)) {
      if (typeof onReady === 'function') onReady(true);
      return Promise.resolve(true);
    }
    return N.chunks.load(name).then((ok) => {
      if (ok && typeof onReady === 'function') onReady(true);
      return ok;
    });
  }

  // Historical section URLs open secondary records over the live plan.
  // The graph keeps its position and continues to receive updates.
  const detailTitles = {members:'Team', proofs:'Review records', blackboard:'Shared notes'};
  function showDetail(name) {
    N.ui.closeAllPopovers();
    document.querySelectorAll('.subtab-panel').forEach(p => {
      p.classList.toggle('active', p.id === 'subtab-overview' || p.id === 'subtab-' + name);
    });
    const dialog = qs('plan-detail');
    if (name === 'overview') {
      if (dialog?.open) dialog.close();
    } else if (dialog?.showModal) {
      qs('plan-detail-title').textContent = detailTitles[name];
      if (!dialog.open) dialog.showModal();
    }
    N.ui.syncSheetBodyPadding();
  }
  function isProofVerifyNeeded() {
    if (N.store && N.selectors?.selectActiveProofs) {
      const sw = N.selectors.selectActiveSwarm(N.store.getState());
      const pr = N.selectors.selectActiveProofs(N.store.getState());
      return Boolean(sw && !pr.report && !pr.loading);
    }
    return Boolean(S.activeSwarm && S.proofSwarmId !== S.activeSwarm.swarm_id && !S.proofLoading);
  }
  function switchSubTab(name) {
    const clean = String(name || '').trim().toLowerCase();
    const next = VALID_SUBTABS.has(clean) && clean !== 'board' ? clean : 'overview';
    if (N.store && N.actions?.uiSubtabSet) {
      N.store.dispatch(N.actions.uiSubtabSet(next));
    }
    showDetail(next);
    const finishSubTab = () => {
      N.swarm.renderSubTab?.(next);
      const activeSw = N.store ? N.selectors?.selectActiveSwarm?.(N.store.getState()) : S.activeSwarm;
      if (next === 'overview') requestAnimationFrame(() => N.swarm.reflow());
      else if (next === 'proofs' && isProofVerifyNeeded()) {
        N.swarm.runVerify?.(false);
      } else if (next === 'blackboard' && activeSw) N.swarm.refreshBlackboard?.(false);
    };
    if (next !== 'overview' && N.chunks && !N.chunks.isLoaded('panels')) {
      void ensureChunk('panels', finishSubTab);
      return;
    }
    finishSubTab();
  }

  let [healthInFlight, lastHealthAt, fedInFlight, fedPendingForce, fedReqSeq, lastFedAt] = [false, 0, false, false, 0, 0];
  // Lazy mesh discovery (outcome-first plan section 5): an ordinary local
  // health refresh never queries Comlink federation peers. Background
  // refreshes query only when a cheap signal says the mesh matters; an
  // explicit open (freshness popover, manual sync, retry, peers drawer) or a
  // direct refreshFederationPeers() call always queries.
  const MESH_KNOWN_KEY = 'nectere.meshConfigured';
  const MESH_REQUIRED_POLICIES = new Set(['prefer_mesh', 'mesh_only']);
  let meshKnownHint = false;
  try { meshKnownHint = root.localStorage?.getItem(MESH_KNOWN_KEY) === '1'; } catch (_) {}
  const meshDiscovery = { lastReason: '', lastQueryAt: 0, queries: 0, skipped: 0 };
  function writeMeshKnownHint(on) {
    const next = Boolean(on);
    if (next === meshKnownHint) return;
    meshKnownHint = next;
    try {
      if (next) root.localStorage?.setItem(MESH_KNOWN_KEY, '1');
      else root.localStorage?.removeItem(MESH_KNOWN_KEY);
    } catch (_) {}
  }
  const membersRemoteCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  function hasRemoteComlinkMember(membersObj) {
    if (!membersObj || typeof membersObj !== 'object') return false;
    if (membersRemoteCache && membersRemoteCache.has(membersObj)) return membersRemoteCache.get(membersObj);
    let found = false;
    for (const k in membersObj) {
      if (!Object.prototype.hasOwnProperty.call(membersObj, k)) continue;
      const m = membersObj[k];
      if (m && (m.transport === 'comlink' || String(m.comlink_peer || '').trim())) {
        found = true;
        break;
      }
    }
    if (membersRemoteCache) membersRemoteCache.set(membersObj, found);
    return found;
  }
  let lastMeshReasonTuple = null;
  let lastMeshReasonVal = '';
  function meshDiscoveryReason(stArg) {
    const st = stArg || (N.store ? N.store.getState() : null);
    const health = st ? st.health?.data : S.health;
    const mesh = st ? (st.mesh || {}) : getMesh();
    const rawPolicy = st ? st.prefs?.meshPlacementPolicy : (N.ui?.getMeshPlacementPolicy?.() || S.uiPrefs?.meshPlacementPolicy);
    const sw = st ? N.selectors?.selectActiveSwarm?.(st) : S.activeSwarm;
    const membersObj = sw && typeof sw === 'object' ? (sw.members || null) : null;
    if (
      lastMeshReasonTuple &&
      lastMeshReasonTuple[0] === health &&
      lastMeshReasonTuple[1] === mesh &&
      lastMeshReasonTuple[2] === rawPolicy &&
      lastMeshReasonTuple[3] === meshKnownHint &&
      lastMeshReasonTuple[4] === membersObj
    ) {
      return lastMeshReasonVal;
    }
    let reason = '';
    // Additive health signal: honored when a server reports it; never required.
    if (health && (health.federation_configured === true || health.comlink_configured === true)) reason = 'configured';
    else if (mesh.snap && mesh.snap.configured) reason = 'configured';
    else if (String(mesh.error || '').trim()) reason = 'error';
    else if (meshKnownHint) reason = 'configured';
    else {
      const policy = String(rawPolicy || '').trim().toLowerCase();
      if (MESH_REQUIRED_POLICIES.has(policy)) reason = 'placement';
      else if (hasRemoteComlinkMember(membersObj)) reason = 'remote_work';
    }
    lastMeshReasonTuple = [health, mesh, rawPolicy, meshKnownHint, membersObj];
    lastMeshReasonVal = reason;
    return reason;
  }
  function maybeRefreshFederationPeers(force = false) {
    const reason = meshDiscoveryReason();
    meshDiscovery.lastReason = reason;
    if (!reason) {
      meshDiscovery.skipped += 1;
      return false;
    }
    void refreshFederationPeers(force);
    return true;
  }
  async function refreshFederationPeers(force = false) {
    if (!force && lastFedAt > 0 && (Date.now() - lastFedAt) < 20000) return;
    if (fedInFlight) {
      if (force) fedPendingForce = true;
      return;
    }
    fedInFlight = true;
    const reqSeq = ++fedReqSeq;
    meshDiscovery.queries += 1;
    meshDiscovery.lastQueryAt = Date.now();
    try {
      const res = await N.api.postJson('/api/mcp/call', { name: 'nex_federation_peers', arguments: { include_offline: true } });
      if (reqSeq !== fedReqSeq) return;
      const snap = res?.structuredContent && typeof res.structuredContent === 'object' ? res.structuredContent : null;
      const errMsg = String((res?.isError ? res?.content?.[0]?.text : '') || snap?.error || '').trim();
      const now = Date.now();
      const curMesh = getMesh();
      if (res?.isError) {
        const keep = !/mcp executor unavailable|swarm manager unavailable/i.test(errMsg) && (
          snap?.configured || curMesh.snap?.configured || N.ui?.isCredentialErrorText?.(errMsg)
          || /comlink|federation|circuit/i.test(errMsg)
        );
        const nextSnap = keep ? (snap || curMesh.snap || { configured: true, count: 0, eligible_count: 0, peers: [] }) : null;
        const nextErr = keep ? (errMsg || 'Comlink federation check failed') : '';
        if (!keep) writeMeshKnownHint(false);
        else if (nextSnap?.configured) writeMeshKnownHint(true);
        if (N.store && N.actions?.meshError) {
          N.store.dispatch(N.actions.meshError(nextErr, { snap: nextSnap, updatedAt: now }));
        } else {
          S.federationMesh = nextSnap;
          S.federationError = nextErr;
          S.federationUpdatedAt = now;
        }
      } else {
        const nextErr = snap?.configured ? errMsg : '';
        writeMeshKnownHint(Boolean(snap?.configured));
        if (N.store && N.actions?.meshLoaded) {
          N.store.dispatch(N.actions.meshLoaded(snap || null, nextErr, now));
        } else {
          S.federationMesh = snap || null;
          S.federationError = nextErr;
          S.federationUpdatedAt = now;
        }
      }
      lastFedAt = now;
    } catch (err) {
      if (reqSeq !== fedReqSeq) return;
      const [msg, st] = [String(err?.message || '').trim(), Number(err?.status || 0)];
      const now = Date.now();
      const curMesh = getMesh();
      if (st === 404 || st === 501 || st === 503) {
        writeMeshKnownHint(false);
        if (N.store && N.actions?.meshLoaded) {
          N.store.dispatch(N.actions.meshLoaded(null, '', now));
        } else {
          S.federationMesh = null;
          S.federationError = '';
          S.federationUpdatedAt = now;
        }
      } else if (st === 401 || st === 403 || N.ui?.isCredentialErrorText?.(msg)) {
        const errText = msg || `HTTP ${st} unauthorized`;
        if (N.store && N.actions?.meshError) {
          N.store.dispatch(N.actions.meshError(errText, { updatedAt: now }));
        } else {
          S.federationError = errText;
          S.federationUpdatedAt = now;
        }
      } else if (!curMesh.snap?.configured) {
        writeMeshKnownHint(false);
        if (N.store && N.actions?.meshLoaded) {
          N.store.dispatch(N.actions.meshLoaded(null, '', now));
        } else {
          S.federationMesh = null;
          S.federationError = '';
          S.federationUpdatedAt = now;
        }
      }
      lastFedAt = now;
    } finally {
      fedInFlight = false;
      if (!N.store) {
        N.ui.renderFederationMesh?.();
        N.ui.updateFreshnessUI?.();
        N.ui.syncConnectionBanner?.();
      }
      if (fedPendingForce) {
        fedPendingForce = false;
        void refreshFederationPeers(true);
      }
    }
  }
  // Controls are part of the dashboard. The strip has a separate rollback
  // switch. Neither a late script nor a stale health response owns a page.
  let surfaceRevision = 0;
  async function configureSurface(config) {
    const revision = ++surfaceRevision;
    if (qs('fari-style_picker') || config?.mode === 'steps' || config?.mode === 'compare') {
      if (!await ensureChunk('fari')) return;
    }
    if (streamTornDown || revision !== surfaceRevision) return;
    N.fariControls?.start();
    N._swarmInternals?.fariSteps?.configure(config);
  }
  async function refreshHealth(force = false, opts = {}) {
    const explicitMesh = Boolean(opts && opts.mesh === 'explicit');
    if (explicitMesh) void refreshFederationPeers(true);
    if (!force && getHealth().streamMode === 'sse' && lastHealthAt > 0 && (Date.now() - lastHealthAt) < 30000) return;
    if (healthInFlight) return;
    healthInFlight = true;
    const body = qs('freshness-popover-body');
    try {
      const h = await N.api.fetch('/api/health');
      if (N.store && N.actions?.healthLoaded) {
        N.store.dispatch(N.actions.healthLoaded(h));
      } else {
        S.health = h;
      }
      if (!streamTornDown) void configureSurface(h.fari_ui);
      lastHealthAt = Date.now();
      const swTxt = `${h.active_swarms || 0} active swarm${h.active_swarms === 1 ? '' : 's'}`;
      const mode = getHealth().streamMode === 'sse' ? 'Live event stream' : 'Polling every 1.5s';
      if (body) {
        body.innerHTML = h.ls_connected
          ? `<div><strong>Connected</strong></div><div class="muted-text tnum">`
            + `${esc(h.model_count)} models · ${esc(swTxt)}</div><div class="muted-text">${esc(mode)}</div>`
          : `<div><strong>Language Server offline</strong></div>`
            + `<div class="muted-text">Showing last-known state (${esc(swTxt)}). New turns pause until reconnected.</div>`;
      }
    } catch (err) {
      if (N.store && N.actions?.healthLoaded) {
        N.store.dispatch(N.actions.healthLoaded(null));
      } else {
        S.health = null;
      }
      if (body) body.innerHTML = `<div><strong>Sidecar unreachable</strong></div><div class="muted-text">${esc(redactPaths(err.message))}</div>`;
    } finally {
      healthInFlight = false;
      N.outcome?.refreshStart?.();
    }
    // Evaluated after health lands so an additive health signal can apply.
    if (!explicitMesh) maybeRefreshFederationPeers(force);
    if (!N.store) {
      N.ui.renderFederationMesh?.();
      N.ui.updateFreshnessUI();
      N.ui.syncConnectionBanner?.();
    }
  }
  async function loadModels() {
    try {
      const resp = await N.api.fetch('/api/models');
      N.fmt?.setModelIconAliases?.(resp?.icon_aliases);
      const models = resp?.models || [];
      if (N.store && N.actions?.modelsLoaded) {
        N.store.dispatch(N.actions.modelsLoaded(models));
      } else {
        S.models = models;
      }
      if (!N.store) {
        const activeSw = S.activeSwarm;
        if (activeSw) {
          S.lastMembersRenderSig = '';
          N.swarm.renderMembers();
        }
      }
    } catch (_) {}
  }
  async function loadPrefs() {
    if (!N.api?.getPrefs || (!N.store && !N.ui?.setModelIconPack)) return;
    const epoch = N.store ? N.store.getState().prefs.epoch : (N.ui.getPrefsEpoch?.() || 0);
    try {
      const d = await N.api.getPrefs();
      if (N.store && N.actions?.prefsLoaded) {
        if (N.store.getState().prefs.epoch !== epoch) return;
        N.store.dispatch(N.actions.prefsLoaded(d || {}, { expectedEpoch: epoch }));
        return;
      }
      if ((N.ui.getPrefsEpoch?.() || 0) !== epoch) return;
      const raw = d?.model_icon_pack ?? d?.modelIconPack;
      if (raw) N.ui.setModelIconPack(raw, { persist: false, fromServer: true });
      const rawPolicy = d?.mesh_placement_policy ?? d?.meshPlacementPolicy;
      if (rawPolicy !== undefined && N.ui.setMeshPlacementPolicy) {
        N.ui.setMeshPlacementPolicy(rawPolicy, { persist: false, fromServer: true });
        if (meshDiscoveryReason() === 'placement') void refreshFederationPeers(false);
      }
      const rawOrient = d?.graph_orientation ?? d?.graphOrientation;
      if (rawOrient && N.ui.setGraphOrientation) N.ui.setGraphOrientation(rawOrient, { persist: false, fromServer: true });
      const rawProg = d?.progress_style ?? d?.progressStyle;
      if (rawProg && N.ui.setProgressStyle) N.ui.setProgressStyle(rawProg, { persist: false, fromServer: true });
      const rawTex = d?.graph_bg_texture ?? d?.graphBgTexture;
      if (rawTex) {
        if (N.ui.setGraphBgTexture) N.ui.setGraphBgTexture(rawTex, { persist: false, fromServer: true });
        else if (N.graph?.setGraphBgTexture) N.graph.setGraphBgTexture(rawTex, { persist: false, fromServer: true, broadcast: false });
        else N.livingGrid?.setTexture?.(rawTex, { persist: false, fromServer: true, broadcast: false });
      }
      const rawBright = d?.plasma_brightness ?? d?.plasmaBrightness;
      if (rawBright !== undefined && N.ui.setPlasmaBrightness) N.ui.setPlasmaBrightness(rawBright, { persist: false, fromServer: true });
      const rawScale = d?.ui_scale ?? d?.uiScale;
      if (rawScale !== undefined) {
        if (N.ui.setUIScale) N.ui.setUIScale(rawScale, { persist: false, fromServer: true });
        else {
          N.ui.applyUIScaleDOM?.(rawScale);
          N.ui.syncUIScaleButtons?.(rawScale);
        }
      }
    } catch (_) {}
  }
  function syncNow(forceUsage = false, opts = {}) {
    N.ui.closeAllPopovers();
    refreshHealth(true, opts);
    loadModels();
    loadPrefs();
    N.swarm.refresh({ priority: 'high' });
    if (forceUsage) N.swarm.refreshUsage(true);
    eventStream.nudge();
  }
  let streamTornDown = false;
  let elapsedTimerId = null;
  let pollIntervalId = null;
  let healthIntervalId = null;
  let swPopObserver = null;
  let graphResizeObserver = null;
  let deferredModalRefresh = false;

  function clearElapsedTimer() {
    if (elapsedTimerId) {
      clearTimeout(elapsedTimerId);
      elapsedTimerId = null;
    }
  }

  const isPlanDetailModalOpen = () => Boolean((N.graph?.isPlanDetailOpen || N._graphInternals?.isPlanDetailOpen)?.());

  function tickElapsedLabels() {
    if (isUiOccluded() || isPlanDetailModalOpen()) return 15000;
    const now = Date.now();
    let nextDelayMs = 15000;
    document.querySelectorAll('[data-elapsed-since]').forEach((el) => {
      const since = el.dataset?.elapsedSince;
      if (!since || el.dataset?.elapsedEnd || el.classList?.contains?.('hidden')) return;
      if (typeof el.closest === 'function' && el.closest('.hidden, [hidden]')) return;
      const startMs = Date.parse(since);
      if (Number.isFinite(startMs) && (now - startMs) < 60000) nextDelayMs = 1000;
      const next = elapsedBetween(since, '');
      if (next && el.textContent !== next) el.textContent = next;
    });
    const h = getHealth();
    if (h.streamMode !== 'sse' && h.lastSyncAt) N.ui.updateFreshnessUI();
    return nextDelayMs;
  }

  function scheduleElapsedTick(delayMs) {
    clearElapsedTimer();
    if (streamTornDown || isUiOccluded() || N.graph?.isPlanDetailOpen?.()) return;
    const wait = Number.isFinite(delayMs) && delayMs >= 0 ? delayMs : 15000;
    elapsedTimerId = setTimeout(() => {
      elapsedTimerId = null;
      if (streamTornDown || isUiOccluded() || N.graph?.isPlanDetailOpen?.()) return;
      const nextDelay = tickElapsedLabels();
      scheduleElapsedTick(nextDelay);
    }, wait);
  }

  function flushModalClose() {
    if (streamTornDown || isUiOccluded() || N.graph?.isPlanDetailOpen?.()) return;
    scheduleElapsedTick(0);
    if (deferredModalRefresh) {
      deferredModalRefresh = false;
      N.swarm.refresh({ background: true });
    }
  }

  Object.assign(N, {
    switchSubTab, refreshHealth, refreshFederationPeers, loadPrefs,
    meshDiscoveryReason: () => meshDiscoveryReason(),
    getMeshDiscoveryStats: () => ({ ...meshDiscovery, knownHint: meshKnownHint }),
  });
  if (N.store && typeof N.store.subscribe === 'function') {
    // Placement turning mesh-dependent or remote members appearing (existing
    // remote work) are cheap local signals; react without waiting for a tick.
    N.store.subscribe((st) => meshDiscoveryReason(st), (reason) => {
      if (reason === 'placement' || reason === 'remote_work') void refreshFederationPeers(false);
    }, Object.is);
    // Lazy-load secondary JS chunks only on demand when running from /app-core.js.
    N.store.subscribe(
      (st) => ({
        empty: Boolean(st.swarms?.loaded && !(st.swarms?.list || []).length),
        wsScope: st.ui?.graphScope === 'workspace',
        hasSel: Boolean(st.selection?.selectedItem),
        peersOpen: Boolean(st.workspace?.peersOpen),
        hasOutcome: st.active?.swarm?.outcome?.version === 1,
      }),
      (flags) => {
        if (flags.empty) {
          if (N.chunks && !N.chunks.isLoaded('example')) {
            void ensureChunk('example', () => N.examplePlan?.show?.(true));
          }
          if (N.chunks && !N.chunks.isLoaded('panels')) {
            void ensureChunk('panels', () => {
              N.outcome?.bindStart?.();
              N.outcome?.refreshStart?.();
            });
          }
        }
        if (flags.wsScope && N.chunks && !N.chunks.isLoaded('workspace-graph')) {
          void ensureChunk('workspace-graph', () => {
            N.swarm?.refreshWorkspaceGraph?.(false);
            N.swarm?.renderSubTab?.('overview');
          });
        }
        if ((flags.hasSel || flags.peersOpen || flags.hasOutcome) && N.chunks && !N.chunks.isLoaded('panels')) {
          void ensureChunk('panels', () => {
            if (flags.hasSel) N.swarm?.renderDetailInspector?.();
            if (flags.peersOpen) N.swarm?.refreshPeers?.(false);
            if (flags.hasOutcome) N.swarm?.renderSubTab?.('overview');
          });
        }
      },
      N.shallowEqual
    );
  }
  N.ui.bindConfirmDialog();
  N.ui.bindPopovers((panelId) => {
    if (panelId === 'swarm-switcher-popover') {
      N.swarm.renderSwitcherList();
      syncSseSwarmId();
      N.swarm.refresh({ background: true, immediate: true, refreshHistory: true });
    } else if (panelId === 'freshness-popover') {
      // Explicitly opening the mesh/freshness details always loads peers.
      refreshHealth(true, { mesh: 'explicit' });
      if (getHealth().consecutiveErrors >= 1) syncNow();
    }
  });
  const swPop = qs('swarm-switcher-popover');
  const bindSwPopObserver = () => {
    if (swPopObserver || typeof MutationObserver === 'undefined' || !swPop) return;
    let prev = swPop.classList.contains('hidden');
    swPopObserver = new MutationObserver(() => {
      const now = swPop.classList.contains('hidden');
      if (now !== prev) {
        prev = now;
        syncSseSwarmId();
      }
    });
    swPopObserver.observe(swPop, { attributes: true, attributeFilter: ['class'] });
  };
  bindSwPopObserver();
  N.ui.bindEscapeHandler(() => (N.swarm.closeInspector() || N.swarm.closeDetails()));
  qs('plan-detail')?.addEventListener('close', () => {
    if (!qs('plan-detail')?.open) {
      const activeSid = N.store && N.selectors?.selectActiveSwarmId
        ? N.selectors.selectActiveSwarmId(N.store.getState())
        : (S.activeSwarm?.swarm_id || S.proofSwarmId || null);
      switchSubTab('overview');
      N.swarm?.onOverlayClosed?.('plan-detail');
      N.swarm?.resetDetailWindows?.();
      if (activeSid && N.store && N.actions?.proofsCleared) {
        N.store.dispatch(N.actions.proofsCleared(activeSid));
      }
      flushModalClose();
    }
  });
  qs('sw-outcome')?.addEventListener('close', () => {
    if (!qs('sw-outcome')?.open) {
      if (typeof N.swarm?.onOutcomeClosed === 'function') {
        N.swarm.onOutcomeClosed();
      } else if (typeof N.outcome?.onClosed === 'function') {
        N.outcome.onClosed();
      } else {
        const bodyEl = qs('sw-outcome-body');
        const routeEl = qs('sw-outcome-routing');
        if (bodyEl) bodyEl.innerHTML = '';
        if (routeEl) {
          routeEl.innerHTML = '';
          routeEl.classList.add('hidden');
        }
      }
      flushModalClose();
    }
  });
  (N.graph?.subscribeDetail || N._graphInternals?.subscribeDetail)?.((open) => {
    if (!open) flushModalClose();
  });
  qs('sw-outcome-toggle')?.addEventListener('click', () => {
    if (N.chunks && !N.chunks.isLoaded('panels')) {
      void ensureChunk('panels', () => {
        N.swarm?.renderSubTab?.('overview');
        const host = qs('sw-outcome');
        if (host && !host.open && typeof host.showModal === 'function') host.showModal();
      });
    }
  });
  qs('btn-graph-scope-workspace')?.addEventListener('click', () => {
    if (N.chunks && !N.chunks.isLoaded('workspace-graph')) void ensureChunk('workspace-graph');
  });
  qs('btn-swarm-team')?.addEventListener('click', () => switchSubTab('members'));
  [
    ['btn-manual-sync', () => syncNow(true, { mesh: 'explicit' })],
    ['btn-retry-connection', () => syncNow(true, { mesh: 'explicit' })], ['btn-refresh-creds', () => N.api.requestCredentialRefresh()],
    ['btn-popover-refresh-creds', () => N.api.requestCredentialRefresh()],
  ].forEach(([id, fn]) => qs(id)?.addEventListener('click', fn));
  N.ui.bindPrefsControls?.();
  N.swarm.bindEvents();
  const applyWorkspaceUris = (uris) => {
    if (N.store && N.actions?.workspaceUrisSet) {
      N.store.dispatch(N.actions.workspaceUrisSet(uris));
    } else {
      S.workspaceUris = Array.isArray(uris) ? uris : [];
    }
    syncSseSwarmId();
  };
  const currentWorkspaceUris = () => (N.store
    ? (N.selectors?.selectWorkspaceUris?.(N.store.getState()) || [])
    : (S.workspaceUris || []));
  const toWorkspaceUri = (raw) => {
    const clean = String(raw || '').trim();
    if (!clean) return '';
    if (clean.startsWith('file://')) return clean;
    return clean.startsWith('/') ? `file://${clean}` : clean;
  };
  async function hydrateWorkspaceUrisFallback() {
    if (currentWorkspaceUris().length) return;
    const activeSw = N.store ? N.selectors?.selectActiveSwarm?.(N.store.getState()) : S.activeSwarm;
    if (Array.isArray(activeSw?.workspace_uris) && activeSw.workspace_uris.length) {
      applyWorkspaceUris(activeSw.workspace_uris);
      return;
    }
    try {
      const resp = await N.api.listWorkspaces?.();
      if (currentWorkspaceUris().length) return;
      const uris = Array.from(new Set((resp?.workspaces || []).map((w) => toWorkspaceUri(w?.ws_key)).filter(Boolean)));
      if (uris.length) applyWorkspaceUris(uris);
    } catch (_) {}
  }
  if (window.sidecar?.getWorkspaceUris) {
    window.sidecar.getWorkspaceUris()
      .then((u) => (Array.isArray(u) && u.length ? applyWorkspaceUris(u) : hydrateWorkspaceUrisFallback()))
      .catch(() => hydrateWorkspaceUrisFallback());
  } else {
    void hydrateWorkspaceUrisFallback();
  }
  window.sidecar?.onWorkspaceChange?.(applyWorkspaceUris);
  const reflowAll = () => {
    if (isUiOccluded()) return;
    N.ui.syncSheetBodyPadding();
    N.swarm.reflow();
  };
  let reflowRafId = null;
  const scheduleReflow = () => {
    if (reflowRafId) return;
    reflowRafId = requestAnimationFrame(() => {
      reflowRafId = null;
      reflowAll();
    });
  };
  const bindGraphResizeObserver = () => {
    if (graphResizeObserver || typeof ResizeObserver === 'undefined') return;
    const ovGraph = qs('sw-ov-graph-view');
    if (!ovGraph) return;
    graphResizeObserver = new ResizeObserver((entries) => {
      if (!entries.some((e) => e.contentRect.width > 10 && e.contentRect.height > 10)) return;
      scheduleReflow();
    });
    graphResizeObserver.observe(ovGraph);
  };
  bindGraphResizeObserver();
  window.addEventListener('resize', scheduleReflow);

  const sseTimers = { swarm: null, unrelated: null, peers: null, blackboard: null };
  const pendingBbBySwarm = new Map();
  const clearSseTimers = () => {
    Object.keys(sseTimers).forEach((k) => {
      if (sseTimers[k]) clearTimeout(sseTimers[k]);
      sseTimers[k] = null;
    });
    pendingBbBySwarm.clear();
  };
  const scheduleSse = (key, delayMs, fn) => {
    if (sseTimers[key]) return;
    sseTimers[key] = setTimeout(() => {
      sseTimers[key] = null;
      if (!isUiOccluded()) fn();
    }, delayMs);
  };
  const sseJitterDelayMs = () => (document.hasFocus?.() ? 80 : (120 + Math.floor(Math.random() * 120)));
  function collectTreeSwarmIds(node, out) {
    if (!node || typeof node !== 'object') return;
    if (node.summary?.swarm_id) out.add(String(node.summary.swarm_id));
    for (const ch of (node.children || [])) collectTreeSwarmIds(ch, out);
  }
  const treeIdSetCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  function getTreeSwarmIdSet(tree) {
    if (!tree || typeof tree !== 'object') return null;
    if (treeIdSetCache && treeIdSetCache.has(tree)) return treeIdSetCache.get(tree);
    const out = new Set();
    collectTreeSwarmIds(tree, out);
    if (treeIdSetCache) treeIdSetCache.set(tree, out);
    return out;
  }
  function flushBlackboardSse() {
    sseTimers.blackboard = null;
    if (isUiOccluded() || !pendingBbBySwarm.size) {
      pendingBbBySwarm.clear();
      return;
    }
    const batches = Array.from(pendingBbBySwarm.entries());
    pendingBbBySwarm.clear();
    if (N.store && N.actions?.blackboardSseEvent) {
      for (let i = 0; i < batches.length; i += 1) {
        const [sid, batch] = batches[i];
        const stBefore = N.store.getState();
        const isLoaded = Boolean(stBefore.blackboardBySwarm?.[sid]?.loaded);
        if (isLoaded && batch.entries.length) {
          for (let j = 0; j < batch.entries.length; j += 1) {
            const isLast = j === batch.entries.length - 1;
            N.store.dispatch(N.actions.blackboardSseEvent({
              swarm_id: sid,
              entry: batch.entries[j],
              ...(isLast && batch.count !== undefined ? { blackboard_count: batch.count } : {}),
            }));
          }
        } else {
          N.store.dispatch(N.actions.blackboardSseEvent({
            swarm_id: sid,
            ...(batch.count !== undefined ? { blackboard_count: batch.count } : {}),
            ...(batch.entries.length ? { entry: batch.entries[batch.entries.length - 1] } : {}),
          }));
        }
      }
      const stNow = N.store.getState();
      const activeId = N.selectors?.selectActiveSwarmId?.(stNow);
      const activeBatch = activeId ? batches.find(([id]) => id === activeId) : null;
      if (activeBatch) {
        const badge = qs('subtab-blackboard-badge');
        const counts = N.selectors?.selectSubtabCounts?.(stNow, activeId);
        if (badge && counts) badge.textContent = String(counts.blackboard);
        if (qs('subtab-blackboard')?.classList.contains('active')) {
          if (stNow.blackboardBySwarm?.[activeId]?.loaded) N.swarm.renderSubTab?.('blackboard');
          else N.swarm.refreshBlackboard?.(true);
        }
      }
      return;
    }
    const activeSid = S.activeSwarm?.swarm_id;
    const activeBatch = activeSid ? batches.find(([id]) => id === activeSid) : null;
    if (activeBatch) {
      const [, batch] = activeBatch;
      if (batch.entries.length && S.bbSwarmId === activeSid) {
        const dropIds = new Set(batch.entries.map((e) => e?.id).filter(Boolean));
        S.bbEntries = [...(S.bbEntries || []).filter((e) => !dropIds.has(e?.id)), ...batch.entries];
      }
      const badge = qs('subtab-blackboard-badge');
      if (badge && batch.count !== undefined) badge.textContent = String(batch.count);
      N.swarm.refreshBlackboard?.(true);
    }
  }
  function getSseStreamFilter() {
    const runId = N.runPlayback?.liveRunId();
    if (!qs('swarm-switcher-popover')?.classList.contains('hidden')) return '';
    if (N.store && N.selectors?.selectSseStreamFilterParams) {
      const p = N.selectors.selectSseStreamFilterParams(N.store.getState());
      if (!p?.swarmIds?.length || p.swarmIds.length > 64) return '';
      return { swarmIds: p.swarmIds, ws: N.api.normalizeWorkspaceKey?.(p.rawWs) || '*', includeNew: Boolean(p.includeNew), runId };
    }
    const sw = S.activeSwarm;
    const idSet = new Set();
    [S.selectedSwarmId, S.chatSwarmId, sw?.swarm_id, sw?.lineage?.root_swarm_id, sw?.lineage?.parent_swarm_id,
      ...(sw?.lineage?.child_swarm_ids || [])].forEach((v) => {
      const s = String(v || '').trim();
      if (s) idSet.add(s);
    });
    const rootId = sw?.lineage?.root_swarm_id || sw?.swarm_id || '';
    if (S.swarmTree && (!rootId || S.swarmTree.summary?.swarm_id === rootId)) collectTreeSwarmIds(S.swarmTree, idSet);
    const swarmIds = Array.from(idSet).sort();
    if (!swarmIds.length || swarmIds.length > 64) return '';
    const rawWs = sw?.workspace_uris?.[0] || S.workspaceUris?.[0] || '';
    return { swarmIds, ws: N.api.normalizeWorkspaceKey?.(rawWs) || '*', includeNew: true, runId };
  }
  function syncSseSwarmId() {
    (eventStream?.setFilter || eventStream?.setSwarmId)?.(getSseStreamFilter());
  }
  N.syncSseSwarmId = syncSseSwarmId;
  const eventStream = N.api.createEventStream({
    getStreamFilter: getSseStreamFilter,
    onReconnect: () => {
      if (!isUiOccluded()) {
        N.swarm.refresh({ background: true });
        N.runPlayback?.refresh();
      }
    },
    onStatus: (mode) => {
      if (N.store && N.actions?.streamModeSet) {
        N.store.dispatch(N.actions.streamModeSet(mode));
      } else {
        S.streamMode = mode;
        N.ui.updateFreshnessUI();
      }
    },
    onEvent: (eventName, payload = {}) => {
      if (isUiOccluded()) return;
      if (eventName === 'run') return N.runPlayback?.refresh(payload.run_id);
      if (eventName === 'prefs') {
        if (N.store && N.actions?.prefsSseEvent) {
          N.store.dispatch(N.actions.prefsSseEvent(payload || {}));
        } else {
          const rawPack = payload?.model_icon_pack ?? payload?.modelIconPack;
          if (rawPack && N.ui?.setModelIconPack) N.ui.setModelIconPack(rawPack, { persist: false, fromServer: true });
          const rawPolicy = payload?.mesh_placement_policy ?? payload?.meshPlacementPolicy;
          if (rawPolicy !== undefined && N.ui?.setMeshPlacementPolicy) N.ui.setMeshPlacementPolicy(rawPolicy, { persist: false, fromServer: true });
          const rawOrient = payload?.graph_orientation ?? payload?.graphOrientation;
          if (rawOrient && N.ui?.setGraphOrientation) N.ui.setGraphOrientation(rawOrient, { persist: false, fromServer: true });
          const rawProg = payload?.progress_style ?? payload?.progressStyle;
          if (rawProg && N.ui?.setProgressStyle) N.ui.setProgressStyle(rawProg, { persist: false, fromServer: true });
          const rawBright = payload?.plasma_brightness ?? payload?.plasmaBrightness;
          if (rawBright !== undefined && N.ui?.setPlasmaBrightness) N.ui.setPlasmaBrightness(rawBright, { persist: false, fromServer: true });
          const rawScale = payload?.ui_scale ?? payload?.uiScale;
          if (rawScale !== undefined) {
            if (N.ui?.setUIScale) N.ui.setUIScale(rawScale, { persist: false, fromServer: true });
            else {
              N.ui?.applyUIScaleDOM?.(rawScale);
              N.ui?.syncUIScaleButtons?.(rawScale);
            }
          }
          const rawBg = payload?.graph_bg_theme ?? payload?.graphBgTheme;
          if (rawBg && N.livingGrid?.setTheme) N.livingGrid.setTheme(rawBg, { persist: false, fromServer: true, broadcast: false });
          const rawTex = payload?.graph_bg_texture ?? payload?.graphBgTexture;
          if (rawTex) {
            if (N.ui?.setGraphBgTexture) N.ui.setGraphBgTexture(rawTex, { persist: false, fromServer: true });
            else if (N.graph?.setGraphBgTexture) N.graph.setGraphBgTexture(rawTex, { persist: false, fromServer: true, broadcast: false });
            else if (N.livingGrid?.setTexture) N.livingGrid.setTexture(rawTex, { persist: false, fromServer: true, broadcast: false });
          }
        }
        return;
      }
      if (eventName === 'blackboard') {
        const sid = String(payload?.swarm_id || payload?.swarmId || '').trim();
        if (!sid) return;
        let batch = pendingBbBySwarm.get(sid);
        if (!batch) {
          batch = { count: undefined, entries: [] };
          pendingBbBySwarm.set(sid, batch);
        }
        const rawCount = payload?.blackboard_count ?? payload?.count ?? payload?.blackboardCount ?? payload?.total;
        if (rawCount !== undefined && rawCount !== null && Number.isFinite(Number(rawCount))) {
          batch.count = Math.max(0, Number(rawCount));
        }
        if (payload?.entry && typeof payload.entry === 'object') {
          if (batch.entries.length >= 64) batch.entries.shift();
          batch.entries.push(payload.entry);
        }
        if (!sseTimers.blackboard) {
          sseTimers.blackboard = setTimeout(flushBlackboardSse, 100);
        }
        return;
      }
      if (eventName === 'swarm') {
        const sid = String(payload?.swarm_id || '');
        if (sid === '_workspace' || sid.startsWith('workspace:')) return scheduleSse('peers', 80, () => N.swarm.refreshPeers(false));
        if (sid === '_history') return scheduleSse('history', 250, () => N.swarm.refresh({ background: true }));
        const stNow = N.store ? N.store.getState() : null;
        const sw = stNow ? N.selectors?.selectActiveSwarm?.(stNow) : S.activeSwarm;
        const selectedId = stNow ? stNow.selection.selectedSwarmId : S.selectedSwarmId;
        const chatId = stNow ? stNow.selection.chatSwarmId : S.chatSwarmId;
        const tree = stNow ? N.selectors?.selectActiveTree?.(stNow) : S.swarmTree;
        const swarmsList = stNow ? stNow.swarms.list : S.swarms;
        const summaryById = stNow ? stNow.swarms.summaryById : null;
        const lin = sw?.lineage;
        const treeIds = getTreeSwarmIdSet(tree);
        const inLin = Boolean(sid && ((lin && [lin.root_swarm_id, lin.parent_swarm_id, ...(lin.child_swarm_ids || [])].includes(sid))
          || (treeIds && treeIds.has(sid))));
        const isKnown = Boolean(sid && (summaryById ? summaryById[sid] : swarmsList?.some?.((s) => s.swarm_id === sid)));
        const isRel = !sid || !selectedId || [selectedId, sw?.swarm_id || '', chatId || ''].includes(sid)
          || inLin || !isKnown;
        if (isRel) {
          if (sseTimers.unrelated) clearTimeout(sseTimers.unrelated);
          sseTimers.unrelated = null;
          scheduleSse('swarm', sseJitterDelayMs(), () => N.swarm.refresh({ background: true }));
        } else if (!qs('swarm-switcher-popover')?.classList.contains('hidden') && !sseTimers.swarm) {
          scheduleSse('unrelated', 350, () => N.swarm.refresh({ background: true }));
        }
      }
    },
  });
  if (N.store && typeof N.store.subscribe === 'function' && N.selectors?.selectSseStreamFilterParams) {
    N.store.subscribe(N.selectors.selectSseStreamFilterParams, () => syncSseSwarmId(), N.shallowEqual);
  }
  const COLD_SHED_DELAY_MS = 15000;
  let coldShedTimer = null;
  let wasOccluded = isUiOccluded();
  const cancelColdCacheShed = () => {
    if (coldShedTimer) {
      clearTimeout(coldShedTimer);
      coldShedTimer = null;
    }
  };
  const runColdCacheShed = () => {
    coldShedTimer = null;
    if (!isUiOccluded()) return;
    if (N.store && N.actions?.coldCachesPruned) {
      N.store.dispatch(N.actions.coldCachesPruned());
    }
    N.api?.trimCaches?.();
    N.swarm?.onColdCachePrune?.();
  };
  const scheduleColdCacheShed = () => {
    if (coldShedTimer) return;
    coldShedTimer = setTimeout(runColdCacheShed, COLD_SHED_DELAY_MS);
  };
  let pollTicks = 0;
  function startBootTimers() {
    if (!pollIntervalId) {
      pollIntervalId = setInterval(() => {
        if (isUiOccluded()) return;
        if (isPlanDetailModalOpen()) {
          deferredModalRefresh = true;
          return;
        }
        pollTicks += 1;
        const h = getHealth();
        if ((h.streamMode === 'sse' && pollTicks % 7 !== 0) || (h.consecutiveErrors >= 2 && pollTicks % 3 !== 0)) return;
        deferredModalRefresh = false;
        N.swarm.refresh({ background: true });
      }, 1500);
    }
    if (!healthIntervalId) {
      healthIntervalId = setInterval(() => {
        if (!isUiOccluded()) refreshHealth(false);
      }, 15000);
    }
    if (!elapsedTimerId) scheduleElapsedTick(1000);
  }
  function stopBootTimersAndObservers() {
    clearElapsedTimer();
    if (pollIntervalId) {
      clearInterval(pollIntervalId);
      pollIntervalId = null;
    }
    if (healthIntervalId) {
      clearInterval(healthIntervalId);
      healthIntervalId = null;
    }
    if (reflowRafId) {
      cancelAnimationFrame(reflowRafId);
      reflowRafId = null;
    }
    if (swPopObserver) {
      try { swPopObserver.disconnect(); } catch (_) {}
      swPopObserver = null;
    }
    if (graphResizeObserver) {
      try { graphResizeObserver.disconnect(); } catch (_) {}
      graphResizeObserver = null;
    }
  }
  const handleVisibilityChange = () => {
    const occluded = isUiOccluded();
    if (occluded === wasOccluded) return;
    wasOccluded = occluded;
    N._swarmInternals?.fariSteps?.setVisible(!occluded);
    if (occluded) {
      clearSseTimers();
      clearElapsedTimer();
      eventStream.pause();
      scheduleColdCacheShed();
      return;
    }
    cancelColdCacheShed();
    deferredModalRefresh = false;
    eventStream.resume();
    scheduleElapsedTick(0);
    syncNow();
  };
  const teardownStream = () => {
    streamTornDown = true;
    surfaceRevision++;
    N.fariControls?.stop();
    N._swarmInternals?.fariSteps?.configure(null);
    cancelColdCacheShed();
    clearSseTimers();
    stopBootTimersAndObservers();
    eventStream.stop();
  };
  ['pagehide', 'beforeunload'].forEach((ev) => window.addEventListener(ev, teardownStream));
  window.addEventListener('pageshow', (e) => {
    if (!e.persisted || isUiOccluded()) return;
    streamTornDown = false;
    void configureSurface(getHealth().data?.fari_ui);
    cancelColdCacheShed();
    wasOccluded = false;
    bindSwPopObserver();
    bindGraphResizeObserver();
    startBootTimers();
    eventStream.start();
    syncNow();
  });
  document.addEventListener('visibilitychange', handleVisibilityChange);
  window.addEventListener('nectere:host-visibility', handleVisibilityChange);
  window.sidecar?.onHostVisibilityChange?.(handleVisibilityChange);
  if (wasOccluded) scheduleColdCacheShed();
  N.runPlayback?.bind();
  void configureSurface();
  N.api.getDriver?.().catch(() => {});
  refreshHealth(true);
  loadModels();
  loadPrefs();
  if (deepLinkSubTab === 'board') switchSubTab('board');
  N.swarm.refresh({ priority: 'high' }).then(() => {
    void hydrateWorkspaceUrisFallback();
    if (detailTitles[deepLinkSubTab]) switchSubTab(deepLinkSubTab);
    eventStream.start();
  });
  startBootTimers();
})(window);
