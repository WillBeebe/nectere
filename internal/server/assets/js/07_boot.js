(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const { qs, esc, elapsedBetween, redactPaths } = N.fmt;

  N.state = {
    health: null,
    federationMesh: null,
    federationError: '',
    federationUpdatedAt: 0,
    models: [],
    workspaceUris: [],
    streamMode: 'polling', // 'sse' | 'polling'
    lastSyncAt: 0,
    consecutiveErrors: 0,

    // Swarm state
    swarmsLoaded: false,
    swarms: [],
    selectedSwarmId: null,
    chatSwarmId: null,
    activeSwarm: null,
    activeSwarmReady: [],
    autoFollowConv: true,
    swarmDetailsOpen: false,
    goalExpanded: false,
    overviewMode: 'graph',
    overviewScope: 'all', // 'all' | 'issues'
    selectedSwarmItem: null,
    attentionDrafts: {},
    lastBlockerSig: '',

    // Board state
    boardEntries: [],
    boardHeadSeq: 0,
    boardSwarmId: null,
    boardKind: 'all',
    boardShowAll: false,
    boardAutoScroll: true,
    boardRenderedKey: '',
    boardRenderedSeq: 0,
    boardDatalistSig: '',

    // Members state
    memberStateFilter: 'all', // 'all' | 'working'
    expandedMembers: new Set(),

    // Proofs state
    proofReport: null,
    proofSwarmId: null,
    proofHasRaw: false,
    proofLoading: false,
    expandedProofs: new Set(),

    // Memoization & usage caches
    uiPrefs: {
      modelIconPack: N.ui?.readLocalModelIconPack?.() || 'elements',
    },
    lastSwarmRenderSig: '',
    lastMembersRenderSig: '',
    swarmUsage: null,
    swarmUsageKey: '',
    swarmUsageAt: 0,
    runUsage: null,
    runUsageKey: '',
    runUsageAt: 0,

    // DAG state
    pipelines: [],
    runs: [],
    selectedPipelineId: null,
    activeRun: null,
    userExitedRun: false,
    selectedDagItem: null,
    dagMode: 'graph',
    dagDescExpanded: false,
    lastDagRenderSig: '',
  };

  function switchTopTab(name) {
    N.ui.closeAllPopovers();
    document.querySelectorAll('.tab').forEach((b) => {
      const active = b.dataset.tab === name;
      b.classList.toggle('active', active);
      b.setAttribute('aria-selected', String(active));
      b.tabIndex = active ? 0 : -1;
    });
    document.querySelectorAll('.tab-panel').forEach((p) => {
      p.classList.toggle('active', p.id === `tab-${name}`);
    });
    N.ui.syncSheetBodyPadding();
    if (name === 'swarm') {
      N.swarm.updateTabTitle();
      N.swarm.refresh({ priority: 'high' });
      requestAnimationFrame(() => N.swarm.reflow());
    } else if (name === 'run') {
      N.dag.updateTabTitle();
      N.dag.loadPipelines();
      N.dag.loadRuns();
      requestAnimationFrame(() => N.dag.reflow());
    }
  }

  function switchSubTab(name) {
    N.ui.closeAllPopovers();
    document.querySelectorAll('.subtab').forEach((b) => {
      const active = b.dataset.subtab === name;
      b.classList.toggle('active', active);
      b.setAttribute('aria-selected', String(active));
      b.tabIndex = active ? 0 : -1;
    });
    document.querySelectorAll('.subtab-panel').forEach((p) => {
      p.classList.toggle('active', p.id === `subtab-${name}`);
    });
    N.ui.syncSheetBodyPadding();
    if (name === 'overview') {
      requestAnimationFrame(() => N.swarm.reflow());
    } else if (name === 'proofs' && N.state.activeSwarm) {
      if (N.state.proofSwarmId !== N.state.activeSwarm.swarm_id && !N.state.proofLoading) {
        N.swarm.runVerify(false);
      }
    } else if (name === 'board' && N.state.boardAutoScroll) {
      const feed = qs('board-feed');
      if (feed) feed.scrollTop = feed.scrollHeight;
    }
  }

  const FEDERATION_REFRESH_MS = 20000;
  let healthInFlight = false;
  let lastHealthAt = 0;
  let federationInFlight = false;
  let federationPendingForce = false;
  let federationReqSeq = 0;
  let lastFederationAt = 0;

  async function refreshFederationPeers(force = false) {
    if (!force && lastFederationAt > 0 && (Date.now() - lastFederationAt) < FEDERATION_REFRESH_MS) {
      return;
    }
    if (federationInFlight) {
      if (force) federationPendingForce = true;
      return;
    }
    federationInFlight = true;
    const reqSeq = ++federationReqSeq;
    try {
      const res = await N.api.fetch('/api/mcp/call', {
        method: 'POST',
        body: JSON.stringify({
          name: 'nex_federation_peers',
          arguments: { include_offline: true },
        }),
      });
      if (reqSeq !== federationReqSeq) return;
      const snap = res?.structuredContent && typeof res.structuredContent === 'object'
        ? res.structuredContent
        : null;
      const errMsg = res?.isError
        ? String(res?.content?.[0]?.text || snap?.error || '').trim()
        : (typeof snap?.error === 'string' ? snap.error.trim() : '');

      if (res?.isError) {
        const isStandaloneUnavailable = /mcp executor unavailable|swarm manager unavailable/i.test(errMsg);
        if (isStandaloneUnavailable) {
          N.state.federationMesh = null;
          N.state.federationError = '';
        } else if (
          snap?.configured ||
          N.state.federationMesh?.configured ||
          N.ui?.isCredentialErrorText?.(errMsg) ||
          /comlink|federation|circuit/i.test(errMsg)
        ) {
          N.state.federationMesh = snap || N.state.federationMesh || { configured: true, count: 0, eligible_count: 0, peers: [] };
          N.state.federationError = errMsg || 'Comlink federation check failed';
        } else {
          N.state.federationMesh = null;
          N.state.federationError = '';
        }
      } else if (snap && snap.configured) {
        N.state.federationMesh = snap;
        N.state.federationError = errMsg;
      } else {
        N.state.federationMesh = snap || null;
        N.state.federationError = '';
      }
      N.state.federationUpdatedAt = Date.now();
      lastFederationAt = N.state.federationUpdatedAt;
    } catch (err) {
      if (reqSeq !== federationReqSeq) return;
      const msg = String(err?.message || '').trim();
      const status = Number(err?.status || 0);
      if (status === 404 || status === 501 || status === 503) {
        N.state.federationMesh = null;
        N.state.federationError = '';
      } else if (N.state.federationMesh?.configured && N.ui?.isCredentialErrorText?.(msg)) {
        N.state.federationError = msg;
      } else if (!N.state.federationMesh?.configured) {
        N.state.federationMesh = null;
        N.state.federationError = '';
      }
      lastFederationAt = Date.now();
    } finally {
      federationInFlight = false;
      N.ui.renderFederationMesh?.();
      N.ui.updateFreshnessUI?.();
      N.ui.syncConnectionBanner?.();
      if (federationPendingForce) {
        federationPendingForce = false;
        void refreshFederationPeers(true);
      }
    }
  }

  async function refreshHealth(force = false) {
    if (!force && N.state.streamMode === 'sse' && lastHealthAt > 0 && (Date.now() - lastHealthAt) < 30000) {
      return;
    }
    void refreshFederationPeers(force);
    if (healthInFlight) return;
    healthInFlight = true;
    const body = qs('freshness-popover-body');
    try {
      const h = await N.api.fetch('/api/health', { method: 'GET' });
      N.state.health = h;
      lastHealthAt = Date.now();
      const modeLabel = N.state.streamMode === 'sse' ? 'Live event stream' : 'Polling every 1.5s';
      const swTxt = `${h.active_swarms || 0} active swarm${h.active_swarms === 1 ? '' : 's'}`;
      const runTxt = `${h.active_runs || 0} active DAG${h.active_runs === 1 ? '' : 's'}`;
      if (body) {
        body.innerHTML = h.ls_connected
          ? `<div><strong>Connected</strong></div><div class="muted-text tnum">${esc(h.model_count)} models · ${esc(swTxt)} · ${esc(runTxt)}</div><div class="muted-text">${esc(modeLabel)}</div>`
          : `<div><strong>Language Server offline</strong></div><div class="muted-text">Showing last-known state (${esc(swTxt)}). New turns pause until reconnected.</div>`;
      }
    } catch (err) {
      N.state.health = null;
      if (body) {
        body.innerHTML = `<div><strong>Sidecar unreachable</strong></div><div class="muted-text">${esc(redactPaths(err.message))}</div>`;
      }
    } finally {
      healthInFlight = false;
    }
    N.ui.updateFreshnessUI();
  }

  async function loadModels() {
    try {
      const data = await N.api.fetch('/api/models', { method: 'GET' });
      N.state.models = data.models || [];
      if (N.state.activeSwarm) {
        N.state.lastMembersRenderSig = '';
        N.swarm.renderMembers();
      }
    } catch (_) {}
  }

  async function loadPrefs() {
    if (!N.api?.getPrefs || !N.ui?.setModelIconPack) return;
    const epochAtStart = N.ui.getPrefsEpoch?.() || 0;
    try {
      const data = await N.api.getPrefs();
      if ((N.ui.getPrefsEpoch?.() || 0) !== epochAtStart) return;
      const raw = data?.model_icon_pack ?? data?.modelIconPack;
      if (raw) {
        N.ui.setModelIconPack(raw, { persist: false, fromServer: true });
      }
    } catch (_) {}
  }

  function syncNow() {
    N.ui.closeAllPopovers();
    refreshHealth(true);
    loadModels();
    loadPrefs();
    if (qs('tab-swarm')?.classList.contains('active')) {
      N.swarm.refresh({ priority: 'high' });
      N.swarm.refreshUsage(true);
    } else {
      N.dag.loadPipelines();
      N.dag.loadRuns();
      N.dag.pollActiveRun();
    }
    eventStream.nudge();
  }

  function tickElapsedLabels() {
    if (document.hidden) return;
    document.querySelectorAll('[data-elapsed-since]').forEach((el) => {
      const since = el.dataset.elapsedSince;
      const end = el.dataset.elapsedEnd || '';
      if (!since || end || el.classList.contains('hidden')) return;
      const next = elapsedBetween(since, '');
      if (next && el.textContent !== next) el.textContent = next;
    });
    if (N.state.streamMode !== 'sse' && N.state.lastSyncAt) {
      N.ui.updateFreshnessUI();
    }
  }

  N.switchTopTab = switchTopTab;
  N.switchSubTab = switchSubTab;
  N.refreshHealth = refreshHealth;
  N.refreshFederationPeers = refreshFederationPeers;
  N.loadPrefs = loadPrefs;

  // Bind global controls.
  N.ui.bindConfirmDialog();
  N.ui.bindPopovers((panelId) => {
    if (panelId === 'swarm-switcher-popover') N.swarm.renderSwitcherList();
    else if (panelId === 'dag-runs-popover') N.dag.loadRuns();
    else if (panelId === 'freshness-popover') {
      refreshHealth(true);
      if (N.state.consecutiveErrors >= 1) syncNow();
    }
  });
  N.ui.bindEscapeHandler(() => {
    if (qs('tab-swarm')?.classList.contains('active')) {
      if (N.swarm.closeInspector()) return;
      N.swarm.closeDetails();
      return;
    }
    N.dag.closeInspector();
  });

  document.querySelectorAll('.tab').forEach((b) => b.addEventListener('click', () => switchTopTab(b.dataset.tab)));
  document.querySelectorAll('.subtab').forEach((b) => b.addEventListener('click', () => switchSubTab(b.dataset.subtab)));
  N.ui.bindTablistKeyboard('.tabs', (b) => switchTopTab(b.dataset.tab));
  N.ui.bindTablistKeyboard('.subtabs', (b) => switchSubTab(b.dataset.subtab));

  qs('btn-empty-browse-dags')?.addEventListener('click', () => switchTopTab('run'));
  qs('btn-manual-sync')?.addEventListener('click', syncNow);
  qs('btn-retry-connection')?.addEventListener('click', syncNow);
  qs('btn-refresh-creds')?.addEventListener('click', () => N.api.requestCredentialRefresh());
  qs('btn-popover-refresh-creds')?.addEventListener('click', () => N.api.requestCredentialRefresh());

  N.ui.bindPrefsControls?.();
  N.swarm.bindEvents();
  N.dag.bindEvents();

  // Workspace URI sync from host context (zero user-pasted paths).
  if (window.sidecar?.getWorkspaceUris) {
    window.sidecar.getWorkspaceUris().then((uris) => {
      if (Array.isArray(uris)) N.state.workspaceUris = uris;
    }).catch(() => {});
  }
  if (window.sidecar?.onWorkspaceChange) {
    window.sidecar.onWorkspaceChange((uris) => {
      N.state.workspaceUris = Array.isArray(uris) ? uris : [];
    });
  }

  // Guard ResizeObserver against 0x0 hidden iframe frames.
  if (typeof ResizeObserver !== 'undefined') {
    let rafId = null;
    const ro = new ResizeObserver((entries) => {
      const valid = entries.some((e) => e.contentRect.width > 10 && e.contentRect.height > 10);
      if (!valid) return;
      if (rafId) cancelAnimationFrame(rafId);
      rafId = requestAnimationFrame(() => {
        N.ui.syncSheetBodyPadding();
        N.swarm.reflow();
        N.dag.reflow();
      });
    });
    // Observe the non-scrolling .graph-surface wrappers so inner scrollbars never trigger ResizeObserver.
    ['sw-ov-graph-view', 'dag-graph-view'].forEach((id) => {
      const el = qs(id);
      if (el) ro.observe(el);
    });
  }
  qs('sw-watchdog-details')?.addEventListener('toggle', () => requestAnimationFrame(() => N.swarm.reflow()));
  qs('dag-events-details')?.addEventListener('toggle', () => requestAnimationFrame(() => N.dag.reflow()));
  window.addEventListener('resize', () => {
    N.ui.syncSheetBodyPadding();
    requestAnimationFrame(() => {
      N.swarm.reflow();
      N.dag.reflow();
    });
  });

  // Live SSE hint stream with payload-aware routing and quiet polling fallback.
  let sseSwarmTimer = null;
  let sseUnrelatedSwarmTimer = null;
  let ssePeersTimer = null;
  let sseRunTimer = null;

  function clearSseTimers() {
    if (sseSwarmTimer) {
      clearTimeout(sseSwarmTimer);
      sseSwarmTimer = null;
    }
    if (sseUnrelatedSwarmTimer) {
      clearTimeout(sseUnrelatedSwarmTimer);
      sseUnrelatedSwarmTimer = null;
    }
    if (ssePeersTimer) {
      clearTimeout(ssePeersTimer);
      ssePeersTimer = null;
    }
    if (sseRunTimer) {
      clearTimeout(sseRunTimer);
      sseRunTimer = null;
    }
  }

  function sseJitterDelayMs() {
    return (typeof document.hasFocus === 'function' && document.hasFocus())
      ? 80
      : (120 + Math.floor(Math.random() * 120));
  }

  const eventStream = N.api.createEventStream({
    onStatus: (mode) => {
      N.state.streamMode = mode;
      N.ui.updateFreshnessUI();
    },
    onEvent: (eventName, payload = {}) => {
      if (document.hidden) return;
      if (eventName === 'swarm' && qs('tab-swarm')?.classList.contains('active')) {
        const sid = String(payload?.swarm_id || '');
        if (sid === '_workspace' || sid.startsWith('workspace:')) {
          if (!ssePeersTimer) {
            ssePeersTimer = setTimeout(() => {
              ssePeersTimer = null;
              if (!document.hidden) N.swarm.refreshPeers(false);
            }, 80);
          }
          return;
        }
        const activeId = N.state.activeSwarm?.swarm_id || '';
        const selectedId = N.state.selectedSwarmId || '';
        const chatId = N.state.chatSwarmId || '';
        const lineage = N.state.activeSwarm?.lineage;
        const inLineage = Boolean(
          sid && lineage && (
            lineage.root_swarm_id === sid ||
            lineage.parent_swarm_id === sid ||
            (lineage.child_swarm_ids || []).includes(sid)
          )
        );
        const isKnownSwarm = Boolean(sid && N.state.swarms.some((s) => s.swarm_id === sid));
        const isRelevant = !sid || !selectedId || sid === selectedId || sid === activeId || sid === chatId || inLineage || !isKnownSwarm;
        if (isRelevant) {
          if (sseUnrelatedSwarmTimer) {
            clearTimeout(sseUnrelatedSwarmTimer);
            sseUnrelatedSwarmTimer = null;
          }
          if (!sseSwarmTimer) {
            sseSwarmTimer = setTimeout(() => {
              sseSwarmTimer = null;
              if (!document.hidden) N.swarm.refresh({ background: true });
            }, sseJitterDelayMs());
          }
        } else if (!sseSwarmTimer && !sseUnrelatedSwarmTimer) {
          sseUnrelatedSwarmTimer = setTimeout(() => {
            sseUnrelatedSwarmTimer = null;
            if (!document.hidden) N.swarm.refresh({ background: true });
          }, 3000);
        }
      } else if (eventName === 'run' && qs('tab-run')?.classList.contains('active')) {
        const runId = String(payload?.run_id || '');
        const activeRunId = N.state.activeRun?.run_id || '';
        if (activeRunId && runId && runId !== activeRunId) {
          if (!qs('dag-runs-popover')?.classList.contains('hidden') && !sseRunTimer) {
            sseRunTimer = setTimeout(() => {
              sseRunTimer = null;
              if (!document.hidden) N.dag.loadRuns();
            }, 500);
          }
          return;
        }
        if (!sseRunTimer) {
          sseRunTimer = setTimeout(() => {
            sseRunTimer = null;
            if (document.hidden) return;
            if (N.state.activeRun) N.dag.pollActiveRun();
            else N.dag.loadRuns();
          }, sseJitterDelayMs());
        }
      }
    },
  });

  function teardownStream() {
    clearSseTimers();
    eventStream.stop();
  }

  window.addEventListener('pagehide', teardownStream);
  window.addEventListener('beforeunload', teardownStream);
  window.addEventListener('pageshow', (e) => {
    if (e.persisted && !document.hidden) {
      eventStream.start();
      syncNow();
    }
  });

  document.addEventListener('visibilitychange', () => {
    if (document.hidden) {
      clearSseTimers();
      eventStream.pause();
      return;
    }
    eventStream.resume();
    syncNow();
  });

  // Boot fetches (DAG pipelines/runs are deferred until switchTopTab('run')).
  refreshHealth(true);
  loadModels();
  loadPrefs();
  N.swarm.refresh({ priority: 'high' }).then(() => {
    if (!N.api.isAuxView && !N.state.swarms.length) {
      switchTopTab('run');
    }
    eventStream.start();
  });

  // Safety-net polling: 1.5s when SSE unavailable (backing off to 5s on error); 10s reconciliation in SSE mode.
  let pollTicks = 0;
  setInterval(() => {
    if (document.hidden) return;
    pollTicks += 1;
    if (N.state.streamMode === 'sse' && pollTicks % 7 !== 0) return;
    if (N.state.consecutiveErrors >= 2 && pollTicks % 3 !== 0) return;
    if (qs('tab-swarm')?.classList.contains('active')) {
      N.swarm.refresh({ background: true });
      N.swarm.refreshUsage(false);
    } else if (N.state.activeRun) {
      N.dag.pollActiveRun();
    }
  }, 1500);

  setInterval(() => {
    if (!document.hidden) refreshHealth(false);
  }, 15000);

  setInterval(tickElapsedLabels, 1000);
})(window);
