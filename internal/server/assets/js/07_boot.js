(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const { qs, esc, elapsedBetween, redactPaths } = N.fmt;
  const deepLinkSwarmId = String(N.api?.initialSwarmId || '').trim();
  const VALID_SUBTABS = new Set(['overview', 'members']);
  const rawSub = String(N.api?.initialSubTab || '').trim().toLowerCase();
  const deepLinkSubTab = VALID_SUBTABS.has(rawSub) ? rawSub : '';

  if (!N.store && typeof N.createStore === 'function') {
    N.store = N.createStore();
  }
  if (N.store && !Object.getOwnPropertyDescriptor(N, 'state')?.get && typeof N.bindLegacyStateFacade === 'function') {
    N.bindLegacyStateFacade(N, N.store);
  }
  N.ui?.bindStoreSubscriptions?.();
  // Per-page measurements are inspectable at __nectere.graphPaintTelemetry.
  // performance.now() keeps selection-to-paint independent of wall clock changes.
  const perfNow = () => (typeof root.performance?.now === 'function' ? root.performance.now() : Date.now());
  const graphPaintTelemetry = N.graphPaintTelemetry = {
    unit: 'ms', origin: 'browser selection/navigation (performance.now)',
    measurement: 'animation-frame render proxy; not observed display paint', lifecycle: 'page lifetime',
    provisional: { count: 0, total: 0, last: null },
    authoritative: { count: 0, total: 0, last: null },
  };
  let graphActivation = null;
  function activateGraph(swarmId, start, origin) {
    graphActivation = swarmId ? { swarmId, start, origin, seen: new Set() } : null;
  }
  if (N.store) {
    const initialId = N.store.getState().selection?.selectedSwarmId || deepLinkSwarmId;
    activateGraph(initialId, 0, 'navigation');
    N.store.subscribe((st) => st.selection?.selectedSwarmId || null, (id) => {
      if ((graphActivation?.swarmId || null) === id) return;
      activateGraph(id, perfNow(), 'selection');
    });
  } else {
    activateGraph(deepLinkSwarmId, 0, 'navigation');
  }
  root.addEventListener('nectere:graph-paint', (event) => {
    const { swarmId, kind } = event.detail || {};
    const activation = graphActivation;
    if (!activation || activation.swarmId !== swarmId || activation.seen.has(kind) ||
        (kind !== 'provisional' && kind !== 'authoritative') || document.hidden ||
        N.api?.isHostOccluded?.() || document.documentElement?.getAttribute?.('data-host-occluded') === '1') return;
    const graph = document.getElementById('swarm-graph-box');
    if (!graph || !graph.getClientRects().length) return;
    const bounds = graph.getBoundingClientRect?.();
    if (bounds && (bounds.bottom <= 0 || bounds.right <= 0 ||
        bounds.top >= root.innerHeight || bounds.left >= root.innerWidth)) return;
    const elapsed = perfNow() - activation.start;
    if (!Number.isFinite(elapsed) || elapsed < 0) return;
    activation.seen.add(kind);
    const metric = graphPaintTelemetry[kind];
    metric.count++;
    metric.total += elapsed;
    metric.last = elapsed;
    metric.lastOrigin = activation.origin;
    N.api?.postJson?.('/api/telemetry/graph-paint', {
      swarm_id: swarmId, kind, origin: activation.origin, milliseconds: elapsed,
    })?.catch?.(() => {});
  });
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
    const effective = cachedTex || N.ui?.getGraphBgTexture?.() || N.ui?.readLocalGraphBgTexture?.() || 'ascii';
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
      memberStateFilter: 'all', expandedMembers: new Set(),
      uiPrefs: {
        modelIconPack: N.ui?.readLocalModelIconPack?.() || 'physics',
        graphBgTexture: N.ui?.readLocalGraphBgTexture?.() || 'ascii',
        graphStatePools: N.ui?.readLocalGraphStatePools ? N.ui.readLocalGraphStatePools() : true,
        uiScale: N.ui?.readLocalUIScale?.() || 'auto',
      },
      lastSwarmRenderSig: '', lastMembersRenderSig: '',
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
  function syncPlaybackNow() {
    if (typeof N.runPlayback?.sync !== 'function') return;
    let v = null;
    if (N.store && N.selectors) {
      const st = N.store.getState();
      const board = N.selectors.selectActiveBoard?.(st);
      const selectedSwarmId = N.selectors.selectActiveSwarmId?.(st);
      v = {
        selectedSwarmId,
        activeSwarm: N.selectors.selectActiveSwarm?.(st),
        boardSwarmId: board?.loaded ? selectedSwarmId : '',
        boardEntries: board?.entries || [],
      };
    } else if (S) {
      v = S;
    }
    if (v?.activeSwarm) N.runPlayback.sync(v);
  }
  let playbackEnsureInFlight = null;
  function ensurePlaybackChunks(onReady) {
    const alreadyReady = (!N.chunks || (N.chunks.isLoaded('audio') && N.chunks.isLoaded('playback')))
      && typeof N.runPlayback?.bind === 'function';
    if (alreadyReady) {
      if (!N.runPlayback._bound) {
        N.runPlayback.bind();
        N.runPlayback._bound = true;
        syncPlaybackNow();
      }
      if (typeof onReady === 'function') onReady(true);
      return Promise.resolve(true);
    }
    if (!N.chunks) return Promise.resolve(false);
    if (!playbackEnsureInFlight) {
      playbackEnsureInFlight = (async () => {
        try {
          if (!await N.chunks.load('audio')) return false;
          if (!await N.chunks.load('playback')) return false;
          if (typeof N.runPlayback?.bind === 'function' && !N.runPlayback._bound) {
            N.runPlayback.bind();
            N.runPlayback._bound = true;
            syncPlaybackNow();
          }
          return Boolean(N.runPlayback);
        } finally {
          playbackEnsureInFlight = null;
        }
      })();
    }
    return playbackEnsureInFlight.then((ok) => {
      if (ok && typeof onReady === 'function') onReady(true);
      return ok;
    });
  }
  N.ensurePlayback = ensurePlaybackChunks;

  // Historical section URLs open secondary records in the docked right rail.
  // The graph keeps its position and continues to receive updates.
  const detailTitles = { members: 'Team' };
  function isTeamPaneOpen() {
    const pane = qs('plan-detail');
    return Boolean(pane && !pane.classList?.contains?.('hidden'));
  }
  function syncPlanButtonState() {
    const planBtn = qs('btn-swarm-plan');
    if (!planBtn) return;
    const railOpen = typeof N.ui?.hasOpenRightRail === 'function' ? N.ui.hasOpenRightRail() : isTeamPaneOpen();
    planBtn.classList.toggle('active', !railOpen);
    planBtn.setAttribute('aria-pressed', String(!railOpen));
  }
  function showDetail(name) {
    N.ui.closeAllPopovers();
    const membersWasActive = Boolean(qs('subtab-members')?.classList?.contains?.('active'));
    const teamWasOpen = isTeamPaneOpen();
    const wasOpen = teamWasOpen || membersWasActive;
    document.querySelectorAll('.subtab-panel').forEach(p => {
      p.classList.toggle('active', p.id === 'subtab-overview' || p.id === 'subtab-' + name);
    });
    const pane = qs('plan-detail');
    if (name === 'overview') {
      if (teamWasOpen) {
        if (typeof N.ui?.closeRightRail === 'function') {
          N.ui.closeRightRail();
          if (typeof N.swarm?.onRailPaneClosed !== 'function') {
            N.swarm?.onOverlayClosed?.('plan-detail');
            N.swarm?.resetDetailWindows?.();
          }
        } else {
          pane?.classList?.add?.('hidden');
          qs('btn-swarm-team')?.setAttribute?.('aria-expanded', 'false');
          if (typeof N.swarm?.onRailPaneClosed === 'function') {
            N.swarm.onRailPaneClosed('plan-detail');
          } else {
            N.swarm?.onOverlayClosed?.('plan-detail');
            N.swarm?.resetDetailWindows?.();
          }
        }
      } else if (wasOpen) {
        N.ui?.syncRightRail?.();
        if (typeof N.swarm?.onRailPaneClosed !== 'function') {
          N.swarm?.onOverlayClosed?.('plan-detail');
          N.swarm?.resetDetailWindows?.();
        }
      }
      if (wasOpen) flushModalClose();
    } else if (pane) {
      const titleEl = qs('plan-detail-title');
      if (titleEl) titleEl.textContent = detailTitles[name] || 'Team';
      if (typeof N.ui?.openRightRail === 'function') {
        N.ui.openRightRail('plan-detail');
      } else {
        pane.classList?.remove?.('hidden');
        qs('btn-swarm-team')?.setAttribute?.('aria-expanded', 'true');
      }
    }
    syncPlanButtonState();
    N.ui.syncSheetBodyPadding();
  }
  function switchSubTab(name) {
    const clean = String(name || '').trim().toLowerCase();
    const next = VALID_SUBTABS.has(clean) ? clean : 'overview';
    if (N.store && N.actions?.uiSubtabSet) {
      N.store.dispatch(N.actions.uiSubtabSet(next));
    }
    showDetail(next);
    const finishSubTab = () => {
      N.swarm.renderSubTab?.(next);
      requestAnimationFrame(() => N.swarm.reflow());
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
    if (qs('fari-style_picker') || qs('fari-icon_pack') || qs('fari-bg_theme') || qs('fari-bg_texture') || qs('fari-scale_picker') || config?.mode === 'steps' || config?.mode === 'compare') {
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
      const rawPools = d?.graph_state_pools ?? d?.graphStatePools;
      if (rawPools !== undefined) {
        if (N.ui.setGraphStatePools) N.ui.setGraphStatePools(rawPools, { persist: false, fromServer: true });
        else N.livingGrid?.setStatePools?.(rawPools, { persist: false, fromServer: true, broadcast: false });
      }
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
    N.store.subscribe((st) => st.ui?.activeSubTab || 'overview', (sub) => {
      if (sub !== 'overview') return;
      qs('subtab-members')?.classList?.remove?.('active');
      syncPlanButtonState();
      flushModalClose();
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
  N.ui.bindEscapeHandler(() => {
    if (N.swarm.closeInspector()) return true;
    if (N.swarm.closeDetails()) return true;
    if (isTeamPaneOpen()) {
      switchSubTab('overview');
      return true;
    }
    if (N.ui?.hasOpenRightRail?.()) {
      if (N.swarm?.isDecisionCardsOpen?.()) return false;
      N.ui.closeRightRail();
      syncPlanButtonState();
      return true;
    }
    return false;
  });
  qs('btn-plan-detail-close')?.addEventListener('click', () => {
    switchSubTab('overview');
  });
  qs('sw-outcome')?.addEventListener('close', () => {
    if (!qs('sw-outcome')?.open) {
      if (typeof N.swarm?.onOutcomeClosed === 'function') {
        N.swarm.onOutcomeClosed();
      } else if (typeof N.outcome?.onOutcomeClosed === 'function') {
        N.outcome.onOutcomeClosed();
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
  let bootPlaybackReplayActive = false;
  const wireLazyPlaybackControl = (id, eventType) => {
    const ctrl = qs(id);
    if (!ctrl || typeof ctrl.addEventListener !== 'function') return;
    ctrl.addEventListener(eventType, (ev) => {
      if (bootPlaybackReplayActive) return;
      const isChange = eventType === 'change';
      const hasHandler = isChange ? typeof ctrl.onchange === 'function' : typeof ctrl.onclick === 'function';
      if (N.runPlayback?._bound || hasHandler) return;
      const pendingVal = isChange ? ctrl.value : undefined;
      void ensurePlaybackChunks(() => {
        bootPlaybackReplayActive = true;
        try {
          if (isChange) {
            if (pendingVal !== undefined) ctrl.value = pendingVal;
            ctrl.onchange?.(ev);
          } else {
            ctrl.onclick?.(ev);
          }
        } finally {
          bootPlaybackReplayActive = false;
        }
      });
    });
  };
  ['replay-open', 'listen-live', 'listen-ada', 'record-live'].forEach((id) => wireLazyPlaybackControl(id, 'click'));
  wireLazyPlaybackControl('pref-sound-style', 'change');
  qs('btn-swarm-plan')?.addEventListener('click', () => {
    N.ui?.closeAllPopovers?.();
    const outDlg = qs('sw-outcome');
    if (outDlg?.open && typeof outDlg.close === 'function') outDlg.close();
    if (isTeamPaneOpen()) {
      switchSubTab('overview');
      return;
    }
    if (typeof N.ui?.closeRightRail === 'function') {
      N.ui.closeRightRail();
    } else {
      N.swarm?.closeInspector?.();
      N.swarm?.closeDetails?.();
    }
    switchSubTab('overview');
  });
  qs('btn-swarm-team')?.addEventListener('click', () => {
    switchSubTab(isTeamPaneOpen() ? 'overview' : 'members');
  });
  qs('btn-mesh-open-peers')?.addEventListener('click', (e) => {
    e?.stopPropagation?.();
    N.ui?.closeAllPopovers?.('swarm-peers-drawer');
    const openPeers = () => {
      if (typeof N.swarm?.openWorkspacePeersDrawer === 'function') {
        N.swarm.openWorkspacePeersDrawer();
        return;
      }
      if (N.store && N.actions?.workspacePeersOpenSet) {
        N.store.dispatch(N.actions.workspacePeersOpenSet(true));
      } else if (S) {
        S.wsPeersOpen = true;
      }
      N.swarm?.refreshPeers?.(true);
      requestAnimationFrame(() => N.ui?.clampPopover?.(qs('swarm-peers-drawer')));
    };
    if (N.chunks && !N.chunks.isLoaded('panels')) {
      void ensureChunk('panels', openPeers);
      return;
    }
    openPeers();
  });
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

  const sseTimers = { swarm: null, unrelated: null, peers: null };
  const clearSseTimers = () => {
    Object.keys(sseTimers).forEach((k) => {
      if (sseTimers[k]) clearTimeout(sseTimers[k]);
      sseTimers[k] = null;
    });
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
          const rawPools = payload?.graph_state_pools ?? payload?.graphStatePools;
          if (rawPools !== undefined) {
            if (N.ui?.setGraphStatePools) N.ui.setGraphStatePools(rawPools, { persist: false, fromServer: true });
            else N.livingGrid?.setStatePools?.(rawPools, { persist: false, fromServer: true, broadcast: false });
          }
        }
        return;
      }
      if (eventName === 'blackboard') return;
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
        const isNewSwarm = !isKnown || payload?.action === 'swarm_init' || Number(payload?.board_seq || 0) <= 2;
        const isRel = !sid || !selectedId || [selectedId, sw?.swarm_id || '', chatId || ''].includes(sid)
          || inLin || !isKnown;
        if (isRel) {
          if (sseTimers.unrelated) clearTimeout(sseTimers.unrelated);
          sseTimers.unrelated = null;
          if (isNewSwarm) {
            if (sseTimers.swarm) { clearTimeout(sseTimers.swarm); sseTimers.swarm = null; }
            if (!isUiOccluded()) N.swarm.refresh({ background: true, immediate: true });
          } else {
            scheduleSse('swarm', sseJitterDelayMs(), () => N.swarm.refresh({ background: true }));
          }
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
  if (typeof N.runPlayback?.bind === 'function' && !N.runPlayback._bound) {
    N.runPlayback.bind();
    N.runPlayback._bound = true;
  }
  N.picker?.scan?.();
  void configureSurface();
  N.api.getDriver?.().catch(() => {});
  refreshHealth(true);
  loadModels();
  loadPrefs();
  if (deepLinkSubTab === 'board') switchSubTab('board');
  eventStream.start();
  N.swarm.refresh({ priority: 'high' }).then(() => {
    if (!N.store) N.swarm?.renderChrome?.();
    void hydrateWorkspaceUrisFallback();
    if (detailTitles[deepLinkSubTab]) switchSubTab(deepLinkSubTab);
  });
  startBootTimers();
})(window);
