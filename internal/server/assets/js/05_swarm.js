(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  // Only permission requests and questions surface as UI blockers; autonomous
  // notices (deadlocked accords, exhausted rework) stay with the coordinator.
  const isActionableAttn = (a) => (N.fmt?.isActionableAttention ? N.fmt.isActionableAttention(a)
    : Boolean(a && a.pending && (a.kind === 'pending_permission'
      || (String(a.kind || '').includes('question') && a.kind !== 'question_answered'))));
  const { qs, trim, esc, formatStatusLabel, hasBlockingDissent, taskBucket, accordBucket, glyphIdForBucket, toneForBucket, pillClassForBucket, glyphHtml, renderTokenPopover } = N.fmt;
  const { pill, hide } = N.dom || {};

  function initDom() {
    N.state = N.state || {};
  }

  const lazyNoop = () => {};
  const lazyFalse = () => false;
  const emptyPeerPartition = Object.freeze({ total: 0, swarms: [], solos: [], remotes: [] });

  const C = (N._swarmInternals = {
    get S() { return N.state || (N.state = {}); },
    swarmGraph: null,
    boundStore: null,
    storeUnsubscribes: [],
    initDom,
    // Safe defaults for lazy /app-panels.js (05_swarm_panels.js + 05_swarm_peers.js) symbols;
    // overwritten via Object.assign(C, ...) once the chunk loads.
    renderSwarmDetailInspector: lazyNoop,
    closeSwarmInspector: lazyFalse,
    renderSwarmBoard: lazyNoop,
    renderSwarmMembers: lazyNoop,
    resetDetailWindows: lazyNoop,
    onOverlayClosed: lazyNoop,
    handleModelChange: lazyNoop,
    confirmWithEscalation: lazyNoop,
    promptKillMember: lazyNoop,
    runOfflineVerify: () => Promise.resolve(),
    ensureProofRawJson: () => Promise.resolve(''),
    formatProofPreview: (raw) => String(raw || ''),
    renderSwarmProofs: lazyNoop,
    renderSwarmBlackboard: lazyNoop,
    resolveActiveWorkspaceReport: () => null,
    partitionWorkspacePeers: () => emptyPeerPartition,
    clearWorkspacePeersDrawerBody: lazyNoop,
    closeWorkspacePeersDrawer: lazyFalse,
    hideWorkspacePeersUI: lazyNoop,
    renderWorkspacePeersChip: lazyNoop,
    renderWorkspacePeersDrawer: lazyNoop,
    refreshWorkspacePeers: lazyNoop,
    renderMeshPeersSection: lazyNoop,
    loadMeshPeerDetails: () => Promise.resolve(),
  });

  let milestoneSwarmId = '';
  let seenTaskBuckets = new Map();
  let seenAccordPhases = new Map();
  let seenPendingAttn = new Set();
  let seenSwarmStatus = '';
  const WS_GRAPH_DEBOUNCE_MS = 180;
  const BOARD_RETAIN_CAP = 600;
  const SURGERY_META_CACHE_MAX = 8;
  const LOCAL_CANCEL_STACKS_MAX = 8;
  const INSPECTED_DETAIL_CACHE_MAX = 16;
  const INSPECTED_DETAIL_CACHE_MAX_BYTES = 512 * 1024;
  let refreshSeq = 0;
  let refreshInFlight = false;
  let refreshPending = false;
  let refreshAbort = null;
  let bgCoalesceTimer = null;
  let bgCoalescePromise = null;
  let bgCoalesceResolve = null;
  let bgCoalesceOpts = null;
  let hiddenRefreshDeferred = false;
  let visibilityBound = false;
  let lastConvCheckAt = 0;
  let swarmUsageSync = null;
  const childFetchInFlight = new Set();
  const renderedBranchExpanded = new Map();
  const effectiveStatsBySwarm = new Map();
  const orphanHintsBySwarm = new Map();
  const inspectedDetailCache = new Map();
  let inspectedDetailBytes = 0;
  const localCancelStacksExpanded = new Set();
  const domKeyCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const pendingMembersCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const usagePayloadSigCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const viewSnapshotCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;

  function lruMapSet(map, key, val, max) {
    map.delete(key);
    map.set(key, val);
    while (map.size > max) {
      const oldest = map.keys().next().value;
      if (oldest === undefined) break;
      map.delete(oldest);
    }
  }
  function attachOutcome(data) {
    if (N.outcome?.attach) return N.outcome.attach(data);
    if (data?.swarm && data.outcome?.version === 1) {
      data.swarm = { ...data.swarm, outcome: data.outcome, routing: data.routing || null };
    }
  }

  const GHOST_TASK_STATUSES = new Set(['skipped', 'cancelled', 'superseded', 'bypassed', 'pruned']);
  const isGhostStatus = (status) => (
    typeof N.fmt?.isGhostTaskStatus === 'function'
      ? Boolean(N.fmt.isGhostTaskStatus(status))
      : GHOST_TASK_STATUSES.has(String(status || '').toLowerCase())
  );
  const apiSkipTask = (swarmId, taskName, { reason = '', cascade = false, supersededBy = [] } = {}) => {
    const sup = Array.isArray(supersededBy) ? supersededBy.filter(Boolean) : [];
    const body = { reason, cascade: Boolean(cascade), superseded_by: sup };
    if (typeof N.api?.skipTask === 'function') {
      return N.api.skipTask(swarmId, taskName, { ...body, supersededBy: sup });
    }
    return N.api.postJson(`/api/swarms/${encodeURIComponent(swarmId)}/tasks/${encodeURIComponent(taskName)}/skip?view=ui`, body);
  };
  const apiCancelTask = (swarmId, taskName, { reason = '', cascade = false } = {}) => {
    const body = { reason, cascade: Boolean(cascade) };
    if (typeof N.api?.cancelTask === 'function') {
      return N.api.cancelTask(swarmId, taskName, body);
    }
    return N.api.postJson(`/api/swarms/${encodeURIComponent(swarmId)}/tasks/${encodeURIComponent(taskName)}/cancel?view=ui`, body);
  };
  const apiHoldTask = (swarmId, taskName, { reason = '' } = {}) => {
    const body = { reason };
    if (typeof N.api?.holdTask === 'function') {
      return N.api.holdTask(swarmId, taskName, body);
    }
    return N.api.postJson(`/api/swarms/${encodeURIComponent(swarmId)}/tasks/${encodeURIComponent(taskName)}/hold?view=ui`, body);
  };
  const apiResumeTask = (swarmId, taskName, { reason = '' } = {}) => {
    const body = { reason };
    if (typeof N.api?.resumeTask === 'function') {
      return N.api.resumeTask(swarmId, taskName, body);
    }
    return N.api.postJson(`/api/swarms/${encodeURIComponent(swarmId)}/tasks/${encodeURIComponent(taskName)}/resume?view=ui`, body);
  };
  const apiArchiveSwarm = (swarmId, archived = true) => {
    const flag = Boolean(archived);
    if (typeof N.api?.archiveSwarm === 'function') {
      return N.api.archiveSwarm(swarmId, flag);
    }
    return N.api.postJson(`/api/swarms/${encodeURIComponent(swarmId)}/archive?view=ui`, { archived: flag });
  };

  const hasStore = () => Boolean(N.store && N.actions && N.selectors);
  const storeState = () => (hasStore() ? N.store.getState() : null);
  const dispatch = (act) => (hasStore() && act ? N.store.dispatch(act) : undefined);
  const isStoreSubscribed = () => Boolean(hasStore() && C.boundStore === N.store && C.storeUnsubscribes.length > 0);
  const hasFlag = (col, key) => (!col ? false
    : (col instanceof Set || col instanceof Map) ? col.has(key)
    : Array.isArray(col) ? col.includes(key) : Boolean(col[key]));
  const getEntry = (col, key) => (!col ? undefined : col instanceof Map ? col.get(key) : col[key]);
  const sortedKeys = (col) => (!col ? []
    : col instanceof Set ? Array.from(col).map(String).sort()
    : Array.isArray(col) ? col.map(String).sort()
    : Object.keys(col).filter((k) => col[k]).sort());
  function sameDomKey(el, slot, key) {
    if (!domKeyCache || !el) return false;
    let rec = domKeyCache.get(el);
    if (rec && rec[slot] === key) return true;
    if (!rec) {
      rec = {};
      domKeyCache.set(el, rec);
    }
    rec[slot] = key;
    return false;
  }
  function subscribeKeyed(keySelector, renderFn) {
    if (!hasStore()) return () => {};
    return N.store.subscribe(
      keySelector,
      (slice, prevSlice) => renderFn(slice, prevSlice),
      (a, b) => Boolean(a && b && a.key === b.key)
    );
  }

  const UI_SETS = ['collapsedTreeNodes', 'expandedBlackboard', 'foldedDoneExpanded', 'expandedMembers', 'expandedProofs', 'expandedCancelStacks'];
  const UI_MAPS = ['subSwarmExpanded', 'childSwarmCache', 'swarmUsageCache'];
  const UI_DEFAULTS = {
    swarms: [], swarmsLoaded: false, selectedSwarmId: null, chatSwarmId: null, autoFollowConv: true,
    pendingDeepLinkTask: '', selectedSwarmItem: null, activeSwarm: null, activeSwarmReady: [],
    activeEffectiveStats: null, activeOrphanHints: [],
    boardSwarmId: null, boardEntries: [], boardHeadSeq: 0, boardKind: 'all',
    boardChannel: '', boardThread: '', boardFilterText: '', boardShowAll: false, boardAutoScroll: true,
    bbKind: '', bbIncludeAncestors: null, bbEntries: [], bbSwarmId: null, bbFilterText: '',
    bbLoading: false, bbLoadingSwarmId: '', bbFetchKey: '', bbFetchAt: 0,
    proofSwarmId: null, proofReport: null, proofHasRaw: false, proofLoading: false,
    swarmTree: null, swarmTreeKey: '', swarmTreeAt: 0,
    wsWorkspaces: [], wsActiveReport: null, wsPeersOpen: false, wsPeersAt: 0,
    wsEvents: [], wsEventsWsKey: '', wsEventsHeadSeq: 0, wsEventsLoaded: false,
    wsGraph: null, wsGraphWsKey: '', wsGraphAt: 0, wsGraphLoading: false, wsGraphError: '',
    swarmUsage: null, swarmUsageSwarmId: '', models: [], workspaceUris: [],
    switcherFilter: 'all', memberStateFilter: 'all', memberFilterText: '',
    overviewMode: 'graph', graphScope: 'swarm', wsGraphLayout: 'portals', wsGraphFocus: '',
    swarmDetailsOpen: false, goalExpanded: false,
    attentionDrafts: {}, lastSyncAt: 0, consecutiveErrors: 0,
  };

  function ensureUiState() {
    initDom();
    if (hasStore()) {
      C.bindSwarmStoreSubscriptions();
      return;
    }
    for (const k of UI_SETS) if (!(C.S[k] instanceof Set)) C.S[k] = new Set(Array.isArray(C.S[k]) ? C.S[k] : []);
    for (const k of UI_MAPS) if (!(C.S[k] instanceof Map)) C.S[k] = new Map();
    for (const [k, v] of Object.entries(UI_DEFAULTS)) {
      if (C.S[k] === undefined) C.S[k] = Array.isArray(v) ? [] : (v && typeof v === 'object' ? {} : v);
    }
  }

  function view() {
    if (hasStore()) {
      const st = N.store.getState();
      const selRef = N.selectors;
      const cached = viewSnapshotCache && st && typeof st === 'object' ? viewSnapshotCache.get(st) : null;
      if (cached && cached.sel === selRef) return cached.val;
      const sw = selRef.selectActiveSwarm(st);
      const swSlice = selRef.selectSwarmsSlice(st);
      const sel = selRef.selectSelection(st);
      const board = selRef.selectActiveBoard(st);
      const bb = selRef.selectActiveBlackboard(st);
      const usage = selRef.selectActiveUsage(st);
      const proofs = selRef.selectActiveProofs(st);
      const ui = selRef.selectUI(st);
      const ws = selRef.selectWorkspace(st);
      const health = selRef.selectHealth(st);
      const rootId = selRef.selectRootSwarmId(st);
      const treeRec = rootId ? st.treeByRoot?.[rootId] : null;
      const sid = sw?.swarm_id || sel.selectedSwarmId || null;
      const snap = {
        st,
        swarms: swSlice.list || [],
        swarmsLoaded: Boolean(swSlice.loaded),
        childSwarmCache: swSlice.childById || {},
        selectedSwarmId: sel.selectedSwarmId || null,
        chatSwarmId: sel.chatSwarmId || null,
        autoFollowConv: Boolean(sel.autoFollowConv),
        pendingDeepLinkTask: sel.pendingDeepLinkTask || '',
        selectedSwarmItem: sel.selectedItem || null,
        activeSwarm: sw || null,
        activeSwarmReady: N.selectors.selectActiveSwarmReady(st) || [],
        boardSwarmId: (board?.loaded && sid) ? sid : null,
        boardLoaded: Boolean(board?.loaded),
        boardEntries: board?.entries || [],
        boardHeadSeq: board?.headSeq || 0,
        boardKind: board?.kind || ui.boardKind || 'all',
        boardChannel: board?.channel || '',
        boardThread: board?.thread || '',
        boardFilterText: board?.filterText ?? ui.boardFilterText ?? '',
        boardShowAll: Boolean(board?.showAll),
        boardAutoScroll: board?.autoScroll !== false,
        bbSwarmId: (bb?.loaded && sid) ? sid : null,
        bbLoaded: Boolean(bb?.loaded),
        bbEntries: bb?.entries || [],
        bbKind: bb?.kind || '',
        bbIncludeAncestors: bb?.includeAncestors ?? null,
        bbFilterText: bb?.filterText || '',
        bbLoading: Boolean(bb?.loading),
        bbLoadingSwarmId: bb?.loading ? (sid || '') : '',
        bbFetchKey: bb?.fetchKey || '',
        bbFetchAt: bb?.fetchAt || 0,
        bbCount: bb?.count,
        expandedBlackboard: bb?.expandedIds || [],
        swarmUsage: usage || null,
        swarmUsageSwarmId: (usage && sid) ? sid : '',
        swarmUsageCache: st.usageBySwarm?.byId || {},
        proofSwarmId: (proofs?.report && sid) ? sid : null,
        proofReport: proofs?.report || null,
        proofHasRaw: Boolean(proofs?.hasRaw),
        proofLoading: Boolean(proofs?.loading),
        proofError: proofs?.error || '',
        expandedProofs: proofs?.expandedIndices || [],
        swarmTree: N.selectors.selectActiveTree(st),
        swarmTreeRootId: rootId || '',
        swarmTreeKey: treeRec?.key || '',
        swarmTreeAt: treeRec?.fetchedAt || 0,
        models: N.selectors.selectModels(st) || [],
        workspaceUris: N.selectors.selectWorkspaceUris(st) || [],
        wsWorkspaces: ws.workspaces || [],
        wsActiveReport: ws.activeReport || null,
        wsPeersOpen: Boolean(ws.peersOpen),
        wsPeersAt: ws.peersAt || 0,
        wsEvents: ws.events || [],
        wsEventsWsKey: ws.eventsWsKey || '',
        wsEventsHeadSeq: ws.eventsHeadSeq || 0,
        wsEventsLoaded: Boolean(ws.eventsLoaded),
        wsGraph: ws.graph || null,
        wsGraphWsKey: ws.graphWsKey || '',
        wsGraphAt: ws.graphAt || 0,
        wsGraphLoading: Boolean(ws.graphLoading),
        wsGraphError: ws.graphError || '',
        lastSyncAt: health.lastSyncAt || 0,
        consecutiveErrors: health.consecutiveErrors || 0,
        ui,
        subtab: ui.activeSubTab || 'overview',
        overviewMode: ui.overviewMode || 'graph',
        graphScope: ui.graphScope === 'workspace' ? 'workspace' : 'swarm',
        wsGraphLayout: ui.wsGraphLayout === 'metro' ? 'metro' : 'portals',
        wsGraphFocus: ui.wsGraphFocus || '',
        switcherFilter: ui.switcherFilter || 'all',
        memberStateFilter: ui.memberStateFilter || 'all',
        memberFilterText: ui.memberFilterText || '',
        swarmDetailsOpen: Boolean(ui.swarmDetailsOpen),
        goalExpanded: Boolean(ui.goalExpanded),
        attentionDrafts: ui.attentionDrafts || {},
        expandedMembers: ui.expandedMembers || {},
        collapsedTreeNodes: ui.collapsedTreeNodes || {},
        subSwarmExpanded: ui.subSwarmExpanded || {},
        foldedDoneExpanded: ui.foldedDoneExpanded || {},
      };
      if (viewSnapshotCache && st && typeof st === 'object') viewSnapshotCache.set(st, { sel: selRef, val: snap });
      return snap;
    }
    ensureUiState();
    return C.S;
  }

  const toggleSet = (set, key) => (set.has(key) ? set.delete(key) : set.add(key));
  const insertBeforeFirstChild = (parent, node, ...refs) =>
    parent.insertBefore(node, refs.find((r) => r && r.parentNode === parent) || null);
  const handoff = (prompt, targetConvId, title) => N.api.handoffToChat({ prompt, targetConvId, title });
  const optTag = (v, lbl, sel = false, tip = '') =>
    `<option value="${esc(v)}"${sel ? ' selected' : ''}${tip ? ` title="${esc(tip)}"` : ''}>${esc(lbl)}</option>`;
  const kvDivs = (rows) => rows.map(([k, v]) => `<div class="kv-k">${esc(k)}</div><div class="kv-v">${v}</div>`).join('');
  const isSubTabVisible = (id) => (!qs('tab-swarm') || qs('tab-swarm').classList.contains('active'))
    && (!qs(id) || qs(id).classList.contains('active'));
  const accordVoterCount = (a) => new Set((a?.ballots || []).map((b) => b.voter).filter(Boolean)).size;
  const accordWinner = (a) => a?.outcome?.winning_option_id || a?.gate_resolution?.winning_option_id || '';
  const accordOutcomeHash = (a) => a?.gate_resolution?.outcome_hash || a?.head || '';
  const isSealedAccordPrivacy = (p) => ['sealed_paillier', 'two_phase_sealed', 'threshold_paillier'].includes(p);
  const isMemberApprovalAttention = (ev) => ['pending_permission', 'pending_question'].includes(String(ev?.kind || ''));
  // A replacement question may reuse both the event ID and its option IDs.
  C.attentionKey = (sid, ev) => JSON.stringify([sid, ev.id, ev.revision || '']);
  const normalizeWsKey = (raw) => (N.api?.normalizeWorkspaceKey ? N.api.normalizeWorkspaceKey(raw) : String(raw || '').trim());
  const computeSwarmLineage = (sw) => (N.graph?.computeTaskRecoveryLineage
    ? N.graph.computeTaskRecoveryLineage(sw) : { supersededBy: new Map(), bypassedBy: new Map() });
  const taskUpstreamDeps = (t, byId) => (N.graph?.extractTaskDeps ? N.graph.extractTaskDeps(t, byId) : []);

  function usagePayloadSig(rep) {
    if (!rep || typeof rep !== 'object') return '0';
    if (usagePayloadSigCache) {
      const hit = usagePayloadSigCache.get(rep);
      if (hit !== undefined) return hit;
    }
    const t = rep.total || {};
    const rows = Array.isArray(rep.breakdown) ? rep.breakdown.map((r) => [
      r?.label || '', r?.input_tokens || 0, r?.cache_read_tokens || 0, r?.cache_write_tokens || 0,
      r?.output_tokens || 0, r?.thinking_tokens || 0, r?.model_calls || 0, r?.conversations || 0,
    ].join(':')).sort().join(',') : '';
    const sig = [
      t.input_tokens || 0, t.cache_read_tokens || 0, t.cache_write_tokens || 0, t.output_tokens || 0,
      t.thinking_tokens || 0, t.model_calls || 0, rep.conversations || 0, rep.partial ? 1 : 0, rep.updated_at_utc || '', rows,
    ].join('|');
    if (usagePayloadSigCache) usagePayloadSigCache.set(rep, sig);
    return sig;
  }

  function applySwarmUsage(id, data, refreshOverview = false) {
    ensureUiState();
    const v = view();
    if (!id) {
      if (!hasStore()) Object.assign(C.S, { swarmUsage: null, swarmUsageSwarmId: '' });
      return renderTokenPopover(qs('btn-sw-tokens'), qs('sw-tokens-popover'), null, 'Agent');
    }
    if (v.activeSwarm?.swarm_id !== id || !data) return;
    if (hasStore()) {
      const prevEntry = getEntry(v.swarmUsageCache, id);
      const sameActiveRef = v.swarmUsageSwarmId === id && v.swarmUsage === data;
      const sameCachedRef = Boolean(prevEntry && prevEntry.data === data);
      // Skip redundant USAGE_LOADED when USAGE_CACHE_SET already stored this payload.
      if (sameActiveRef || sameCachedRef) {
        if (!isStoreSubscribed() && !sameActiveRef) {
          renderTokenPopover(qs('btn-sw-tokens'), qs('sw-tokens-popover'), data, 'Agent');
        }
        return;
      }
      const nextSig = usagePayloadSig(data);
      const sameActiveSig = v.swarmUsageSwarmId === id && usagePayloadSig(v.swarmUsage) === nextSig;
      const sameCachedSig = Boolean(prevEntry?.data && usagePayloadSig(prevEntry.data) === nextSig);
      if (sameActiveSig || sameCachedSig) return;
      dispatch(N.actions.usageLoaded(id, data, {
        key: prevEntry?.key || `${id}:${v.activeSwarm?.status || 'active'}:tree`,
        watermark: prevEntry?.watermark || '',
        at: Date.now(),
      }));
      if (!isStoreSubscribed()) {
        renderTokenPopover(qs('btn-sw-tokens'), qs('sw-tokens-popover'), data, 'Agent');
        if (refreshOverview && v.overviewMode === 'graph' && isSubTabVisible('subtab-overview')) C.renderSwarmOverview(true);
        if (isSubTabVisible('subtab-members')) C.renderSwarmMembers();
        if (!qs('swarm-switcher-popover')?.classList.contains('hidden')) C.renderSwarmSwitcherList();
      }
      return;
    }
    if (C.S.swarmUsageSwarmId === id && C.S.swarmUsage === data) return;
    const changed = usagePayloadSig(v.swarmUsage) !== usagePayloadSig(data) || v.swarmUsageSwarmId !== id;
    Object.assign(C.S, { swarmUsage: data, swarmUsageSwarmId: id });
    if (!changed) return;
    renderTokenPopover(qs('btn-sw-tokens'), qs('sw-tokens-popover'), data, 'Agent');
    if (refreshOverview && C.S.overviewMode === 'graph' && isSubTabVisible('subtab-overview')) {
      C.renderSwarmOverview(true);
    }
    if (isSubTabVisible('subtab-members')) C.renderSwarmMembers();
    if (!qs('swarm-switcher-popover')?.classList.contains('hidden')) C.renderSwarmSwitcherList();
  }

  function selectSwarm(swarmId) {
    if (!swarmId) return;
    ensureUiState();
    renderedBranchExpanded.clear();
    if (hasStore()) {
      dispatch(N.actions.swarmSelected(swarmId));
      if (typeof N.actions.graphScopeSet === 'function') dispatch(N.actions.graphScopeSet('swarm'));
      if (view().wsGraphFocus && typeof N.actions.wsGraphFocusSet === 'function') dispatch(N.actions.wsGraphFocusSet(''));
      const v = view();
      if (!isStoreSubscribed()) {
        renderTokenPopover(qs('btn-sw-tokens'), qs('sw-tokens-popover'), v.swarmUsage, 'Agent');
        C.syncOverviewBoardControls(v);
        hide('workspace-graph-box', true);
        hide('swarm-graph-box', v.overviewMode !== 'graph');
      }
      N.syncSseSwarmId?.();
      hide('swarm-details-drawer', true);
      hide('swarm-peers-drawer', true);
      qs('btn-swarm-peers')?.setAttribute('aria-expanded', 'false');
      const pendingSw = v.swarms.find((s) => s.swarm_id === swarmId) || null;
      const pendingTitle = pendingSw?.title || swarmId;
      const [plain, swBtn, swTxt] = [qs('swarm-title'), qs('btn-swarm-switcher'), qs('swarm-switcher-text')];
      if (swBtn) swBtn.setAttribute('aria-busy', 'true');
      if (!v.activeSwarm && plain && swBtn && swTxt) {
        const loadVerb = (isRemoteSwarm(pendingSw) && !pendingSw.snapshot_cached)
          ? `Loading from ${swarmHostLabel(pendingSw) || 'remote'}…`
          : 'Switching…';
        plain.textContent = swTxt.textContent = `${pendingTitle} · ${loadVerb}`;
      }
      updateDetachedBar(pendingSw || v.activeSwarm, v.chatSwarmId, swarmId);
      N.ui?.closeAllPopovers?.();
      refreshSwarmView({ abortInFlight: true, priority: 'high', fastSwitch: true });
      return;
    }
    const cu = N.api?.lruGetUsage?.(C.S.swarmUsageCache, swarmId) || C.S.swarmUsageCache.get(swarmId);
    Object.assign(C.S, {
      selectedSwarmId: swarmId, autoFollowConv: false, pendingDeepLinkTask: '', selectedSwarmItem: null,
      activeEffectiveStats: effectiveStatsBySwarm.get(swarmId) || null,
      activeOrphanHints: orphanHintsBySwarm.get(swarmId) || [],
      proofReport: null, proofSwarmId: null, proofHasRaw: false, swarmDetailsOpen: false,
      graphScope: 'swarm', wsGraphFocus: '',
      wsPeersOpen: false, wsPeersAt: 0, boardChannel: '', boardThread: '', boardFilterText: '',
      bbKind: '', bbIncludeAncestors: null, bbEntries: [], bbSwarmId: null, bbFilterText: '',
      bbLoading: false, bbLoadingSwarmId: '', bbFetchKey: '', bbFetchAt: 0, swarmTreeKey: '',
      swarmUsage: cu?.data || null, swarmUsageSwarmId: cu?.data ? swarmId : '',
    });
    ['foldedDoneExpanded', 'subSwarmExpanded'].forEach((k) => C.S[k]?.clear?.());
    renderTokenPopover(qs('btn-sw-tokens'), qs('sw-tokens-popover'), C.S.swarmUsage, 'Agent');
    C.syncOverviewBoardControls(C.S);
    hide('workspace-graph-box', true);
    hide('swarm-graph-box', C.S.overviewMode !== 'graph');
    N.syncSseSwarmId?.();
    hide('swarm-details-drawer', true);
    hide('swarm-peers-drawer', true);
    qs('btn-swarm-peers')?.setAttribute('aria-expanded', 'false');
    const pendingSw = C.S.swarms.find((s) => s.swarm_id === swarmId) || null;
    const pendingTitle = pendingSw?.title || swarmId;
    const [plain, swBtn, swTxt] = [qs('swarm-title'), qs('btn-swarm-switcher'), qs('swarm-switcher-text')];
    if (plain && swBtn && swTxt) {
      const loadVerb = (isRemoteSwarm(pendingSw) && !pendingSw.snapshot_cached)
        ? `Loading from ${swarmHostLabel(pendingSw) || 'remote'}…`
        : 'Switching…';
      plain.textContent = swTxt.textContent = `${pendingTitle} · ${loadVerb}`;
      swBtn.setAttribute('aria-busy', 'true');
    }
    updateDetachedBar(pendingSw || C.S.activeSwarm, C.S.chatSwarmId, swarmId);
    N.ui?.closeAllPopovers?.();
    refreshSwarmView({ abortInFlight: true, priority: 'high', fastSwitch: true });
  }

  let sharedHistoryMeta = null;
  let sharedHistoryHostLabel = '';
  let lastHistoryRefreshAt = 0;

  function isRemoteSwarm(sw) {
    return Boolean(sw && (sw.is_remote === true || sw.is_local === false));
  }

  function swarmHostLabel(sw) {
    const raw = String(sw?.origin_host || '').trim();
    if (raw) return raw;
    return isRemoteSwarm(sw) ? 'remote' : '';
  }

  function getHistoryMeta() {
    return sharedHistoryMeta;
  }

  function getLocalHostLabel() {
    return sharedHistoryHostLabel;
  }

  function updateDetachedBar(sw, chatSwarmId, selectedSwarmId) {
    const bar = qs('swarm-detached-bar');
    if (!bar) return;
    const remote = isRemoteSwarm(sw);
    const hasOtherChat = Boolean(chatSwarmId && selectedSwarmId && selectedSwarmId !== chatSwarmId);
    const show = remote || hasOtherChat;
    bar.classList.toggle('hidden', !show);
    bar.classList.toggle('is-remote', remote);
    const txt = qs('swarm-detached-text') || bar.querySelector?.('span');
    if (txt) {
      if (remote) {
        const host = swarmHostLabel(sw) || 'another machine';
        const srcNote = sw?.history_source === 'cached' ? ' · cached' : '';
        txt.textContent = `Viewing run from ${host} (read-only${srcNote})`;
      } else {
        txt.textContent = 'Pinned to another swarm';
      }
    }
    const followBtn = qs('btn-follow-chat-inline');
    if (followBtn) {
      followBtn.classList.toggle('hidden', !chatSwarmId);
    }
  }

  function ensureGraph() {
    if (C.swarmGraph) return C.swarmGraph;
    C.swarmGraph = N.graph.createGraphController({
      svg: qs('swarm-svg'), viewport: qs('swarm-graph-box'), emptyEl: qs('swarm-graph-empty'),
      controlsEl: null, legendEl: null, prefix: 'sw',
      onSelect: (node) => {
        if (node.openChatOnSelect || node.kind === 'goal' || node.kind === 'coordinator' || node.kind === 'origin') {
          if (node.convId && !isRemoteSwarm(view().activeSwarm)) N.api.openConversation(node.convId);
          return;
        }
        const nextSel = { kind: node.kind, id: node.id };
        if (hasStore()) {
          dispatch(N.actions.itemSelected(nextSel));
        } else {
          ensureUiState();
          C.S.selectedSwarmItem = nextSel;
        }
        C.swarmGraph.setSelectedKey(node.key);
        if (!isStoreSubscribed()) {
          C.renderSwarmDetailInspector();
          C.renderSwarmList(view().activeSwarm);
        }
        requestAnimationFrame(() => C.swarmGraph.resize());
      },
      onOpenChat: (cid) => { if (cid && !isRemoteSwarm(view().activeSwarm)) N.api.openConversation(cid); },
      onOpenSubSwarm: (cid) => selectSwarm(cid),
      onToggleSubSwarm: (cid) => C.toggleSubSwarmDock(cid),
      onToggleFoldedDone: (tn) => C.toggleFoldedDoneDock(tn),
    });
    return C.swarmGraph;
  }

  function cacheSwarmSurgeryMeta(sw, effectiveStats, orphanHints) {
    const sid = sw?.swarm_id;
    if (sid) {
      if (effectiveStats && typeof effectiveStats === 'object') lruMapSet(effectiveStatsBySwarm, sid, effectiveStats, SURGERY_META_CACHE_MAX);
      else effectiveStatsBySwarm.delete(sid);
      if (Array.isArray(orphanHints)) lruMapSet(orphanHintsBySwarm, sid, orphanHints, SURGERY_META_CACHE_MAX);
      else orphanHintsBySwarm.delete(sid);
    }
    if (!hasStore()) {
      C.S.activeEffectiveStats = (effectiveStats && typeof effectiveStats === 'object') ? effectiveStats : null;
      C.S.activeOrphanHints = Array.isArray(orphanHints) ? orphanHints : [];
    }
  }

  function getActiveEffectiveStats(sw) {
    if (!sw) return null;
    if (sw.effective_stats && typeof sw.effective_stats === 'object') return sw.effective_stats;
    if (C.S.activeEffectiveStats && typeof C.S.activeEffectiveStats === 'object'
        && (!C.S.activeSwarm || C.S.activeSwarm.swarm_id === sw.swarm_id)) {
      return C.S.activeEffectiveStats;
    }
    return sw.swarm_id ? (effectiveStatsBySwarm.get(sw.swarm_id) || null) : null;
  }

  function getActiveOrphanHints(sw) {
    if (!sw) return [];
    if (Array.isArray(sw.orphan_hints)) return sw.orphan_hints;
    if (Array.isArray(C.S.activeOrphanHints)
        && (!C.S.activeSwarm || C.S.activeSwarm.swarm_id === sw.swarm_id)) {
      if (C.S.activeOrphanHints.length || !orphanHintsBySwarm.has(sw.swarm_id)) return C.S.activeOrphanHints;
    }
    return sw.swarm_id ? (orphanHintsBySwarm.get(sw.swarm_id) || []) : [];
  }

  function effectiveTaskBucket(task, hasPendingAttn, lineage) {
    if (!task) return 'pending';
    const st = String(task.status || '').toLowerCase();
    if (!hasPendingAttn) {
      if (st === 'superseded' || lineage?.supersededBy?.has(task.name)) return 'superseded';
      if (st === 'bypassed' || lineage?.bypassedBy?.has(task.name)) return 'bypassed';
      if (st === 'cancelled') return 'cancelled';
      if (st === 'skipped') return 'skipped';
    }
    return taskBucket(task, hasPendingAttn);
  }

  function describeTaskLineage(t, hasAttn, lineage, opts = {}) {
    const st = String(t?.status || '').toLowerCase();
    const bucket = effectiveTaskBucket(t, hasAttn, lineage);
    const sup = bucket === 'superseded' ? (lineage?.supersededBy?.get(t.name) || null) : null;
    const byp = bucket === 'bypassed' ? (lineage?.bypassedBy?.get(t.name) || null) : null;
    const supTargets = Array.from(new Set([
      ...(Array.isArray(t?.superseded_by) ? t.superseded_by : []),
      ...(sup?.name ? [sup.name] : []),
    ].filter(Boolean)));
    const bypTask = String(t?.bypassed_by_task || byp?.supersededTask?.name || '').trim();
    const bypGate = String(t?.bypassed_by_gate || '').trim();
    // An explicit DAG-surgery bypass has recoveryTask=null (and supersededTask=null when only
    // a gate is named), so renderers must read these names instead of dereferencing byp.
    const bypRec = byp?.recoveryTask?.name || '';
    const bypSup = byp?.supersededTask?.name || '';
    const isGhost = !hasAttn && (isGhostStatus(st) || isGhostStatus(bucket));
    const readyList = opts.readyList || [];
    const primarySup = sup?.name || supTargets[0] || '';
    const stWord = hasAttn ? (opts.shortAttn ? 'Approval' : 'Needs approval')
      : (bucket === 'superseded' && primarySup) ? `Superseded → ${opts.trimSup ? trim(primarySup, opts.trimSup) : primarySup}`
      : bucket === 'superseded' ? 'Superseded'
      : (byp || bucket === 'bypassed') ? 'Bypassed'
      : bucket === 'cancelled' ? 'Cancelled'
      : bucket === 'skipped' ? 'Skipped'
      : st === 'waiting_hold' ? 'Held'
      : (hasBlockingDissent(t) && ['reported', 'reviewed'].includes(st)) ? 'Dissent'
      : (!t.assignee && readyList.includes(t.name)) ? 'Ready'
      : formatStatusLabel(t.status);
    return { bucket, sup, byp, supTargets, bypTask, bypGate, bypRec, bypSup, isGhost, stWord };
  }

  function computeEffectiveProgress(sw, effectiveStatsArg = null) {
    if (!sw) {
      return {
        totalTasks: 0, effectiveTotal: 0, accepted: 0, skipped: 0, held: 0,
        active: 0, runningOnly: 0, inReview: 0, blocked: 0, failed: 0, issueCount: 0, pct: 0,
        effectiveTasks: [], taskBuckets: [], allTasks: [], allAccords: [],
        pendingSet: new Set(), lineage: { supersededBy: new Map(), bypassedBy: new Map() },
        bucketOf: () => 'pending',
      };
    }
    const es = (effectiveStatsArg && typeof effectiveStatsArg === 'object') ? effectiveStatsArg : getActiveEffectiveStats(sw);
    const { allTasks, allAccords, pendingSet, lineage } = C.filteredSwarmItems(sw);
    const allMap = es?.all_task_buckets && typeof es.all_task_buckets === 'object' ? es.all_task_buckets : null;
    const bucketOf = (t) => {
      if (!t) return 'pending';
      const hasAttn = Boolean(t.assignee && pendingSet.has(t.assignee));
      if (hasAttn) return 'blocked';
      if (allMap && Object.prototype.hasOwnProperty.call(allMap, t.name)) {
        return String(allMap[t.name] || 'pending').toLowerCase();
      }
      return effectiveTaskBucket(t, false, lineage);
    };
    const isTaskGhost = (t) => {
      if (!t) return true;
      const hasAttn = Boolean(t.assignee && pendingSet.has(t.assignee));
      if (hasAttn) return false;
      const b = bucketOf(t);
      return isGhostStatus(t.status) || isGhostStatus(b);
    };
    const effectiveTasks = allTasks.filter((t) => !isTaskGhost(t));
    const localAcc = effectiveTasks.filter((t) => String(t.status || '').toLowerCase() === 'accepted').length;
    const localHeld = effectiveTasks.filter((t) => String(t.status || '').toLowerCase() === 'waiting_hold').length;
    const localRunOnly = effectiveTasks.filter((t) => String(t.status || '').toLowerCase() === 'active').length;
    const localInRev = effectiveTasks.filter((t) => ['reported', 'reviewed'].includes(String(t.status || '').toLowerCase())).length;
    const localActive = effectiveTasks.filter((t) => ['active', 'leased', 'reported', 'reviewed', 'waiting_gate'].includes(String(t.status || '').toLowerCase())).length;
    const localBlocked = effectiveTasks.filter((t) => bucketOf(t) === 'blocked').length;
    const localFailed = effectiveTasks.filter((t) => bucketOf(t) === 'failed').length
      + allAccords.filter((a) => accordBucket(a) === 'failed').length;
    const totalTasks = typeof es?.total_tasks === 'number' ? Math.max(0, es.total_tasks) : allTasks.length;
    const effectiveTotal = typeof es?.effective_total === 'number' ? Math.max(0, es.effective_total) : effectiveTasks.length;
    const accepted = typeof es?.accepted === 'number' ? Math.max(0, es.accepted) : localAcc;
    const skipped = typeof es?.skipped === 'number' ? Math.max(0, es.skipped) : Math.max(0, allTasks.length - effectiveTasks.length);
    const held = typeof es?.held === 'number' ? Math.max(0, es.held) : localHeld;
    const active = typeof es?.active === 'number' ? Math.max(0, es.active) : localActive;
    const blocked = typeof es?.blocked === 'number' ? Math.max(0, es.blocked) : localBlocked;
    const failed = typeof es?.failed === 'number' ? Math.max(0, es.failed) : localFailed;
    const issueCount = typeof es?.issue_count === 'number' ? Math.max(0, es.issue_count) : (failed + blocked);
    const pct = effectiveTotal > 0 ? Math.min(100, Math.round((accepted / effectiveTotal) * 100))
      : (sw.status === 'completed' ? 100 : 0);
    const taskBuckets = Array.isArray(es?.task_buckets)
      ? es.task_buckets.map((b) => String(b || 'pending').toLowerCase()).filter((b) => !isGhostStatus(b))
      : effectiveTasks.map((t) => bucketOf(t));
    return {
      totalTasks, effectiveTotal, accepted, skipped, held, active,
      runningOnly: localRunOnly, inReview: localInRev, blocked, failed, issueCount, pct,
      effectiveTasks, taskBuckets, allTasks, allAccords, pendingSet, lineage, bucketOf,
    };
  }

  function taskGlyphHtml(bucket, size = 12) {
    if (bucket === 'superseded') {
      return `<svg class="glyph tone-superseded" width="${size}" height="${size}" viewBox="0 0 12 12" aria-hidden="true">`
        + '<path d="M2.5 3.2V6.6C2.5 7.4 3.1 8 3.9 8H9.2" fill="none" stroke="currentColor" stroke-width="1.45" '
        + 'stroke-linecap="round" stroke-linejoin="round"/><path d="M7.1 5.8L9.5 8L7.1 10.2" fill="none" '
        + 'stroke="currentColor" stroke-width="1.45" stroke-linecap="round" stroke-linejoin="round"/></svg>';
    }
    if (bucket === 'bypassed') return glyphHtml('g-skipped', 'tone-muted', size);
    return glyphHtml(glyphIdForBucket(bucket), toneForBucket(bucket), size);
  }

  const taskPillClass = (b) => (b === 'superseded' ? 'pill-superseded' : b === 'bypassed' ? 'pill-bypassed' : pillClassForBucket(b));

  function selectAndFocusSwarmTask(sw, taskName) {
    ensureUiState();
    if (!sw || !taskName || !sw.tasks?.[taskName]) return;
    const nextSel = { kind: 'task', id: taskName };
    if (hasStore()) {
      dispatch(N.actions.itemSelected(nextSel));
    } else {
      C.S.selectedSwarmItem = nextSel;
    }
    const v = view();
    const key = `task:${taskName}`;
    if (v.overviewMode === 'graph') {
      ensureGraph().focusNode(key);
      ensureGraph().setSelectedKey(key);
    }
    if (!isStoreSubscribed()) {
      C.renderSwarmDetailInspector();
      C.renderSwarmList(sw);
    }
  }

  function selectAndFocusSwarmAccord(sw, gateId) {
    ensureUiState();
    if (!sw || !gateId || !sw.accords?.[gateId]) return;
    const nextSel = { kind: 'accord', id: gateId };
    if (hasStore()) {
      dispatch(N.actions.itemSelected(nextSel));
    } else {
      C.S.selectedSwarmItem = nextSel;
    }
    const v = view();
    const key = `accord:${gateId}`;
    if (v.overviewMode === 'graph') {
      ensureGraph().focusNode(key);
      ensureGraph().setSelectedKey(key);
    }
    if (!isStoreSubscribed()) {
      C.renderSwarmDetailInspector();
      C.renderSwarmList(sw);
    }
  }

  function attentionMilestoneText(ev) {
    if (isMemberApprovalAttention(ev) || ev.member_name) return `Action needed for @${ev.member_name || 'worker'}`;
    return ev.summary || 'Swarm attention needed';
  }

  const pendingMembersSet = (sw) => {
    if (!sw || typeof sw !== 'object') return new Set();
    const attn = sw.attention;
    if (pendingMembersCache) {
      const hit = pendingMembersCache.get(sw);
      if (hit && hit.attn === attn && hit.len === (attn ? attn.length : 0)) return hit.set;
    }
    const set = new Set();
    if (Array.isArray(attn)) {
      for (let i = 0; i < attn.length; i += 1) {
        const a = attn[i];
        if (a && a.pending && a.member_name && isMemberApprovalAttention(a)) set.add(a.member_name);
      }
    }
    if (pendingMembersCache) pendingMembersCache.set(sw, { attn, len: attn ? attn.length : 0, set });
    return set;
  };

  function emitSwarmMilestones(sw) {
    if (!sw) {
      milestoneSwarmId = seenSwarmStatus = '';
      seenTaskBuckets.clear();
      seenAccordPhases.clear();
      return seenPendingAttn.clear();
    }
    const pendingSet = pendingMembersSet(sw);
    const seed = milestoneSwarmId !== sw.swarm_id;
    if (seed) {
      milestoneSwarmId = sw.swarm_id;
      seenTaskBuckets = new Map();
      seenAccordPhases = new Map();
      seenPendingAttn = new Set();
      seenSwarmStatus = sw.status || 'active';
    }
    const pending = new Set();
    for (const a of (sw.attention || [])) {
      if (!isActionableAttn(a)) continue;
      const key = C.attentionKey(sw.swarm_id, a);
      if (!seed && !seenPendingAttn.has(key) && !pending.has(key)) N.ui.announceMilestone(attentionMilestoneText(a));
      pending.add(key);
    }
    seenPendingAttn = pending;
    const lineage = computeSwarmLineage(sw);
    for (const name of (sw.task_order || [])) {
      const t = sw.tasks?.[name];
      if (!t) continue;
      const b = effectiveTaskBucket(t, Boolean(t.assignee && pendingSet.has(t.assignee)), lineage);
      const prev = seenTaskBuckets.get(name);
      if (!seed && prev && prev !== b) {
        if (b === 'failed') {
          N.ui.announceMilestone(hasBlockingDissent(t)
            ? `Witness dissent on ${name}` : `Task ${name} ${formatStatusLabel(t.status).toLowerCase()}`);
        } else if (b === 'blocked' || b === 'ok') {
          N.ui.announceMilestone(`Task ${name} ${b === 'ok' ? 'accepted' : 'blocked'}`);
        }
      }
      seenTaskBuckets.set(name, b);
    }
    for (const gid of (sw.accord_order || [])) {
      const a = sw.accords?.[gid];
      if (!a) continue;
      const ph = String(a.phase || 'open');
      const prev = seenAccordPhases.get(gid);
      if (!seed && prev && prev !== ph) {
        const win = accordWinner(a);
        N.ui.announceMilestone(win ? `Accord ${gid} decided: ${win}` : `Accord ${gid} ${formatStatusLabel(ph).toLowerCase()}`);
      }
      seenAccordPhases.set(gid, ph);
    }
    if (!seed && seenSwarmStatus !== sw.status && sw.status !== 'active') {
      N.ui.announceMilestone(`Swarm ${formatStatusLabel(sw.status).toLowerCase()}`);
    }
    seenSwarmStatus = sw.status || 'active';
  }

  function updateSwarmTabTitle() {
    ensureUiState();
    if (!qs('tab-swarm')?.classList.contains('active')) return;
    const sw = view().activeSwarm;
    if (!sw) return N.api.setTabTitle('Nectere');
    const pendingAttns = (sw.attention || []).filter(isActionableAttn).length;
    if (pendingAttns > 0) return N.api.setTabTitle(`Nectere · ${pendingAttns} blocked`);
    const prog = computeEffectiveProgress(sw);
    const issues = prog.issueCount;
    const suffix = issues > 0 ? `${issues} issue${issues === 1 ? '' : 's'}`
      : (sw.status === 'completed' || sw.status === 'cancelled')
        ? `${trim(sw.title || 'Swarm', 18)} (${sw.status === 'completed' ? 'done' : 'cancelled'})`
      : prog.effectiveTotal > 0 ? `${prog.accepted}/${prog.effectiveTotal} active`
      : trim(sw.title || 'Swarm', 22);
    N.api.setTabTitle(`Nectere · ${suffix}`);
  }

  function refreshSwarmUsage(force = false) {
    ensureUiState();
    swarmUsageSync ||= N.api.createUsageSync({
      kind: 'swarm', cacheKey: 'swarmUsageCache', btnId: 'btn-sw-tokens', popId: 'sw-tokens-popover', colLabel: 'Agent',
      defaultKeySuffix: ':active:tree', fetcher: (id) => N.api.getSwarmUsage(id, true),
      onApply: (id, data, changedRefresh) => applySwarmUsage(id, data, changedRefresh),
    });
    const sw = view().activeSwarm;
    return swarmUsageSync(sw ? {
      id: sw.swarm_id, key: `${sw.swarm_id}:${sw.status}:tree`,
      watermark: `${sw.status || ''}:${sw.updated_at || ''}:${sw.board_seq || 0}:${(sw.lineage?.child_swarm_ids || []).join(',')}`,
      terminal: sw.status !== 'active', force,
    } : { id: '' });
  }

  function findTreeNode(node, swarmId) {
    if (!node || !swarmId) return null;
    if (node.summary?.swarm_id === swarmId) return node;
    for (const ch of (node.children || [])) {
      const hit = findTreeNode(ch, swarmId);
      if (hit) return hit;
    }
    return null;
  }

  function buildTreePath(node, targetId, acc = []) {
    if (!node || !targetId) return null;
    const next = acc.concat([node]);
    if (node.summary?.swarm_id === targetId) return next;
    for (const ch of (node.children || [])) {
      const hit = buildTreePath(ch, targetId, next);
      if (hit) return hit;
    }
    return null;
  }

  async function refreshSwarmTree(force = false) {
    ensureUiState();
    const v = view();
    const sw = v.activeSwarm;
    if (!sw || !(sw.lineage?.parent_swarm_id || (sw.lineage?.child_swarm_ids || []).length || (sw.lineage?.depth || 0) > 0)) {
      if (hasStore()) {
        if (v.swarmTreeRootId && (v.swarmTree || v.swarmTreeKey)) dispatch(N.actions.treeCleared(v.swarmTreeRootId));
      } else {
        C.S.swarmTree = null;
        C.S.swarmTreeKey = '';
      }
      if (sw && !isStoreSubscribed()) {
        C.renderSwarmBreadcrumb(sw);
        C.renderSwarmHeaderV3Badges(sw);
      }
      return;
    }
    const rootId = sw.lineage?.root_swarm_id || sw.swarm_id;
    const key = `${rootId}:${sw.updated_at || ''}:${sw.board_seq || 0}`;
    if (!force && v.swarmTreeKey === key && (Date.now() - v.swarmTreeAt) < (sw.status !== 'active' ? 60_000 : 3_000)) return;
    if (!hasStore()) {
      C.S.swarmTreeKey = key;
      C.S.swarmTreeAt = Date.now();
    }
    try {
      const tree = await N.api.getSwarmTree(rootId);
      const curSw = view().activeSwarm;
      if (curSw && (curSw.lineage?.root_swarm_id || curSw.swarm_id) === rootId) {
        if (hasStore()) {
          dispatch(N.actions.treeLoaded(rootId, tree, { key, fetchedAt: Date.now() }));
        } else {
          C.S.swarmTree = tree;
          C.renderSwarmBreadcrumb(curSw);
          C.renderSwarmOverview(true);
        }
        N.syncSseSwarmId?.();
      }
    } catch (_) {}
  }

  async function refreshSwarmBlackboard(force = false) {
    ensureUiState();
    const v = view();
    const sw = v.activeSwarm;
    if (!sw) {
      if (!hasStore()) {
        Object.assign(C.S, { bbEntries: [], bbSwarmId: null, bbFetchKey: '', bbFetchAt: 0, bbLoading: false, bbLoadingSwarmId: '' });
      }
      return !isStoreSubscribed() ? C.renderSwarmBlackboard() : undefined;
    }
    const sid = sw.swarm_id;
    if (!hasStore() && C.S.bbSwarmId !== sid) {
      C.S.bbIncludeAncestors = null;
      C.S.expandedBlackboard.clear();
    }
    const bbCur = view();
    const isChild = (sw.lineage?.depth || 0) > 0;
    const ancVal = typeof bbCur.bbIncludeAncestors === 'boolean' ? bbCur.bbIncludeAncestors : isChild;
    const qText = (qs('bb-filter-text')?.value ?? bbCur.bbFilterText ?? '').trim();
    const fileFilter = (qText.includes('/') || /\.(go|js|md)$/.test(qText)) ? qText : '';
    const fetchKey = `${sid}:${sw.updated_at || ''}:${sw.board_seq || 0}:${bbCur.bbKind || ''}:${fileFilter}:${ancVal ? 1 : 0}`;
    if (!force && bbCur.bbLoading && bbCur.bbLoadingSwarmId === sid) return;
    if (!force && bbCur.bbSwarmId === sid && bbCur.bbFetchKey === fetchKey
        && (Date.now() - (bbCur.bbFetchAt || 0)) < (sw.status !== 'active' ? 60_000 : 3_000)) return;
    if (hasStore()) {
      dispatch(N.actions.blackboardLoadingSet(sid, true));
    } else {
      C.S.bbLoading = true;
      C.S.bbLoadingSwarmId = sid;
    }
    try {
      const opts = { kind: bbCur.bbKind || '' };
      if (fileFilter) opts.file = fileFilter;
      if (typeof bbCur.bbIncludeAncestors === 'boolean') opts.includeAncestors = bbCur.bbIncludeAncestors;
      const resp = await N.api.getSwarmBlackboard(sid, opts);
      if (view().activeSwarm?.swarm_id === sid) {
        const entries = resp?.entries || [];
        if (hasStore()) {
          const isFiltered = Boolean(opts.kind || fileFilter);
          const ownCount = isFiltered ? undefined : entries.filter((e) => !e?.swarm_id || e.swarm_id === sid).length;
          dispatch(N.actions.blackboardLoaded(sid, entries, {
            filtered: isFiltered,
            ...(ownCount !== undefined ? { count: ownCount } : {}),
            fetchKey,
            fetchAt: Date.now(),
          }));
        } else {
          C.S.bbSwarmId = sid;
          C.S.bbEntries = entries;
          C.S.bbFetchKey = fetchKey;
          C.S.bbFetchAt = Date.now();
          C.renderSwarmBlackboard();
        }
      }
    } catch (_) {
      if (view().activeSwarm?.swarm_id === sid && !isStoreSubscribed()) C.renderSwarmBlackboard();
    } finally {
      if (hasStore()) {
        if (storeState()?.blackboardBySwarm?.[sid]?.loading) dispatch(N.actions.blackboardLoadingSet(sid, false));
      } else if (C.S.bbLoadingSwarmId === sid) {
        C.S.bbLoading = false;
        C.S.bbLoadingSwarmId = '';
      }
    }
  }

  function getSwarmScaleCount(sw) {
    if (!sw || typeof sw !== 'object') return 0;
    let mCount = 0;
    if (sw.members && typeof sw.members === 'object') {
      for (const k in sw.members) if (Object.prototype.hasOwnProperty.call(sw.members, k)) mCount += 1;
    } else {
      mCount = Number(sw.member_count || 0);
    }
    let tCount = 0;
    if (Array.isArray(sw.task_order) && sw.task_order.length) {
      tCount = sw.task_order.length;
    } else if (sw.tasks && typeof sw.tasks === 'object') {
      for (const k in sw.tasks) if (Object.prototype.hasOwnProperty.call(sw.tasks, k)) tCount += 1;
    } else {
      tCount = Number(sw.task_count || 0);
    }
    return mCount + tCount;
  }

  function adaptiveRefreshDelayMs(sw) {
    const total = getSwarmScaleCount(sw);
    if (total > 500) return 1200;
    if (total >= 100) return 600;
    return 200;
  }

  function estimateDetailBytes(obj) {
    if (!obj || typeof obj !== 'object') return 64;
    const approx = N.api?.getApproxBytes?.(obj);
    if (Number.isFinite(approx) && approx > 0) return approx;
    if (typeof N.api?.estimatePayloadBytes === 'function') {
      const est = N.api.estimatePayloadBytes(obj);
      if (Number.isFinite(est) && est > 0) return est;
    }
    try { return Math.max(128, JSON.stringify(obj).length * 2); } catch (_) { return 4096; }
  }

  function deleteInspectedDetail(key) {
    const prev = inspectedDetailCache.get(key);
    if (!prev) return false;
    inspectedDetailBytes = Math.max(0, inspectedDetailBytes - (prev.bytes || 0));
    return inspectedDetailCache.delete(key);
  }

  function cacheInspectedDetail(swarmId, kind, name, detail) {
    const sid = String(swarmId || '').trim();
    const itemKind = String(kind || '').trim();
    const itemName = String(name || '').trim();
    if (!sid || !itemKind || !itemName || !detail || typeof detail !== 'object') return;
    const key = `${sid}:${itemKind}:${itemName}`;
    deleteInspectedDetail(key);
    const bytes = estimateDetailBytes(detail);
    if (bytes > INSPECTED_DETAIL_CACHE_MAX_BYTES) return;
    inspectedDetailCache.set(key, {
      detail,
      updatedAt: String(detail.updated_at || ''),
      generation: Number(detail.generation ?? 0),
      bytes,
    });
    inspectedDetailBytes += bytes;
    while (inspectedDetailCache.size > INSPECTED_DETAIL_CACHE_MAX
      || (inspectedDetailBytes > INSPECTED_DETAIL_CACHE_MAX_BYTES && inspectedDetailCache.size > 1)) {
      const oldest = inspectedDetailCache.keys().next().value;
      if (oldest === undefined) break;
      deleteInspectedDetail(oldest);
    }
  }

  function taskDetailVersionMatches(cached, compact) {
    if (!cached || !compact) return false;
    return String(cached.updated_at || '') === String(compact.updated_at || '')
      && Number(cached.generation || 1) === Number(compact.generation || 1)
      && String(cached.status || '') === String(compact.status || '')
      && String(cached.assignee || '') === String(compact.assignee || '')
      && String(cached.report_hash || '') === String(compact.report_hash || '')
      && (Array.isArray(cached.reviews) ? cached.reviews.length : 0) === (Array.isArray(compact.reviews) ? compact.reviews.length : 0);
  }

  function memberNeedsHydration(m) {
    return Boolean(m && (m.brief_omitted || m.subscriptions_omitted || m.pin_decision_omitted || m.detail_omitted));
  }

  function memberDetailVersionMatches(cached, compact) {
    if (!cached || !compact) return false;
    return String(cached.public_id || '') === String(compact.public_id || '')
      && Boolean(cached.pin_decision) === Boolean(compact.pin_decision_omitted || compact.pin_decision)
      && String(cached.updated_at || '') === String(compact.updated_at || '')
      && Number(cached.generation || 0) === Number(compact.generation || 0)
      && String(cached.last_active_at || '') === String(compact.last_active_at || '')
      && String(cached.state || '') === String(compact.state || '')
      && String(cached.model_enum || '') === String(compact.model_enum || '')
      && String(cached.last_model_switch_at || '') === String(compact.last_model_switch_at || '')
      && String(cached.current_task || '') === String(compact.current_task || '')
      && Number(cached.tasks_completed || 0) === Number(compact.tasks_completed || 0)
      && Number(cached.reviews_completed || 0) === Number(compact.reviews_completed || 0)
      && Number(cached.post_count || 0) === Number(compact.post_count || 0);
  }

  function mergePreservedTaskReviews(fullReviews, compactReviews) {
    if (!Array.isArray(compactReviews)) return fullReviews;
    if (!Array.isArray(fullReviews) || fullReviews.length !== compactReviews.length) return compactReviews;
    return compactReviews.map((r, idx) => {
      const fr = fullReviews[idx];
      if (!r || !r.assessment_omitted || !fr) return r;
      return {
        ...fr,
        ...r,
        ...(fr.assessment !== undefined ? { assessment: fr.assessment } : {}),
        ...(fr.challenge_assessment !== undefined ? { challenge_assessment: fr.challenge_assessment } : {}),
        ...(fr.attestation !== undefined ? { attestation: fr.attestation } : {}),
        assessment_omitted: false,
      };
    });
  }

  function preserveInspectedDetail(nextSw, prevSw, selItem = null) {
    if (!nextSw || !nextSw.swarm_id) return nextSw;
    const sid = nextSw.swarm_id;
    const vNow = view();
    const sel = selItem || vNow.selectedSwarmItem;
    const prevSame = prevSw && prevSw.swarm_id === sid ? prevSw : null;
    let outTasks = null;
    let outMembers = null;

    if (sel?.kind === 'task' && sel.id && nextSw.tasks?.[sel.id]) {
      const compactTask = nextSw.tasks[sel.id];
      const cacheKey = `${sid}:task:${sel.id}`;
      const cachedRec = inspectedDetailCache.get(cacheKey);
      const prevTask = prevSame?.tasks?.[sel.id];
      const fullCandidate = (prevTask && !prevTask.detail_omitted) ? prevTask
        : (cachedRec?.detail && !cachedRec.detail.detail_omitted ? cachedRec.detail : null);
      if (compactTask.detail_omitted) {
        if (fullCandidate && taskDetailVersionMatches(fullCandidate, compactTask)) {
          const mergedReviews = mergePreservedTaskReviews(fullCandidate.reviews, compactTask.reviews);
          const mergedTask = {
            ...fullCandidate,
            ...compactTask,
            ...(fullCandidate.report_summary && (!compactTask.report_summary || fullCandidate.report_summary.length > compactTask.report_summary.length)
              ? { report_summary: fullCandidate.report_summary } : {}),
            ...(fullCandidate.purpose && (!compactTask.purpose || fullCandidate.purpose.length > compactTask.purpose.length)
              ? { purpose: fullCandidate.purpose } : {}),
            ...(fullCandidate.acceptance_criteria && (!compactTask.acceptance_criteria || fullCandidate.acceptance_criteria.length > compactTask.acceptance_criteria.length)
              ? { acceptance_criteria: fullCandidate.acceptance_criteria } : {}),
            ...(mergedReviews !== undefined ? { reviews: mergedReviews } : {}),
            detail_omitted: false,
          };
          outTasks = { ...nextSw.tasks, [sel.id]: mergedTask };
          cacheInspectedDetail(sid, 'task', sel.id, mergedTask);
        } else {
          deleteInspectedDetail(cacheKey);
        }
      } else {
        cacheInspectedDetail(sid, 'task', sel.id, compactTask);
      }
    }

    const memberNames = new Set();
    if (sel?.kind === 'member' && sel.id) memberNames.add(sel.id);
    const expM = vNow.expandedMembers;
    if (expM instanceof Set) expM.forEach((n) => memberNames.add(n));
    else if (Array.isArray(expM)) expM.forEach((n) => memberNames.add(n));

    for (const mName of memberNames) {
      const compactMem = nextSw.members?.[mName];
      if (!compactMem) continue;
      const cacheKey = `${sid}:member:${mName}`;
      const cachedRec = inspectedDetailCache.get(cacheKey);
      const prevMem = prevSame?.members?.[mName];
      const fullCandidate = prevMem && !memberNeedsHydration(prevMem) ? prevMem
        : (cachedRec?.detail && !memberNeedsHydration(cachedRec.detail) ? cachedRec.detail : null);
      if (memberNeedsHydration(compactMem)) {
        if (fullCandidate && memberDetailVersionMatches(fullCandidate, compactMem)) {
          const mergedMem = {
            ...fullCandidate,
            ...compactMem,
            ...(compactMem.brief_omitted && fullCandidate.brief !== undefined
              ? { brief: fullCandidate.brief, brief_omitted: false } : {}),
            ...(compactMem.subscriptions_omitted && Array.isArray(fullCandidate.subscriptions)
              ? { subscriptions: fullCandidate.subscriptions, subscriptions_omitted: false } : {}),
            ...(compactMem.pin_decision_omitted ? { pin_decision_omitted: false } : {}),
          };
          outMembers = outMembers || { ...nextSw.members };
          outMembers[mName] = mergedMem;
          cacheInspectedDetail(sid, 'member', mName, mergedMem);
        } else {
          deleteInspectedDetail(cacheKey);
        }
      } else {
        cacheInspectedDetail(sid, 'member', mName, compactMem);
      }
    }

    if (!outTasks && !outMembers) return nextSw;
    return {
      ...nextSw,
      ...(outTasks ? { tasks: outTasks } : {}),
      ...(outMembers ? { members: outMembers } : {}),
    };
  }

  function clearBgCoalesce(result = { _cancelled: true }) {
    if (bgCoalesceTimer) {
      clearTimeout(bgCoalesceTimer);
      bgCoalesceTimer = null;
    }
    const resolve = bgCoalesceResolve;
    bgCoalesceResolve = null;
    bgCoalescePromise = null;
    bgCoalesceOpts = null;
    if (resolve) resolve(result);
  }

  function bindVisibilityRefresh() {
    if (visibilityBound || typeof document === 'undefined' || typeof document.addEventListener !== 'function') return;
    visibilityBound = true;
    document.addEventListener('visibilitychange', () => {
      if (document.hidden) {
        if (bgCoalesceTimer) {
          hiddenRefreshDeferred = true;
          clearBgCoalesce({ _deferred: true });
        }
        return;
      }
      if (!hiddenRefreshDeferred) return;
      Promise.resolve().then(() => {
        if (!document.hidden && hiddenRefreshDeferred && !refreshInFlight) {
          hiddenRefreshDeferred = false;
          void execRefreshSwarmView({ background: true, immediate: true });
        }
      });
    });
  }

  function isBoardPanelReachable() {
    if (Boolean(N.runPlayback?.isListening?.())) return true;
    const boardEl = qs('subtab-board');
    if (!boardEl) return false;
    const dlg = qs('plan-detail');
    if (dlg && !dlg.open) return false;
    return isSubTabVisible('subtab-board');
  }

  async function syncBoardForActiveSwarm(activeSwarm, fetchOpts = { method: 'GET' }, seq = refreshSeq) {
    if (!activeSwarm) {
      if (!hasStore()) Object.assign(C.S, { boardSwarmId: null, boardEntries: [], boardHeadSeq: 0 });
      return true;
    }
    const v = view();
    const sid = activeSwarm.swarm_id;
    const prevBoardSid = hasStore() ? (v.boardLoaded ? sid : null) : v.boardSwarmId;
    const needsFullBoard = hasStore() ? !v.boardLoaded : (v.boardSwarmId !== sid);
    if (needsFullBoard) {
      const bResp = await N.api.fetch(`/api/swarms/${encodeURIComponent(sid)}/board?tail=true&limit=200&format=compact`, fetchOpts);
      if (seq !== refreshSeq) return false;
      const rawEntries = bResp.entries || [];
      const entries = (!v.boardShowAll && rawEntries.length > BOARD_RETAIN_CAP)
        ? rawEntries.slice(-BOARD_RETAIN_CAP) : rawEntries;
      const headSeq = bResp.head_seq || (entries.length ? entries[entries.length - 1].seq : 0);
      if (hasStore()) {
        dispatch(N.actions.boardLoaded(sid, entries, headSeq));
        if (prevBoardSid && prevBoardSid !== sid) dispatch(N.actions.uiUpdated({ goalExpanded: false }));
      } else {
        Object.assign(C.S, {
          boardSwarmId: sid, boardEntries: entries, boardHeadSeq: headSeq,
          boardShowAll: false, boardAutoScroll: true, goalExpanded: false,
        });
        C.S.expandedMembers.clear();
        C.S.expandedProofs.clear();
      }
    } else if ((activeSwarm.board_seq || 0) > v.boardHeadSeq) {
      const bResp = await N.api.fetch(`/api/swarms/${encodeURIComponent(sid)}/board?since=${v.boardHeadSeq}&limit=600&format=compact`, fetchOpts);
      if (seq !== refreshSeq) return false;
      const delta = bResp.entries || [];
      if (hasStore()) {
        dispatch(N.actions.boardDeltaAppended(sid, delta, bResp.head_seq || 0, { keepOlder: Boolean(v.boardShowAll) }));
      } else {
        if (delta.length) {
          const seen = new Set(C.S.boardEntries.map((e) => e.seq));
          for (const e of delta) if (!seen.has(e.seq)) C.S.boardEntries.push(e);
          if (!v.boardShowAll && C.S.boardEntries.length > BOARD_RETAIN_CAP) {
            C.S.boardEntries = C.S.boardEntries.slice(-BOARD_RETAIN_CAP);
          }
        }
        C.S.boardHeadSeq = Math.max(C.S.boardHeadSeq, bResp.head_seq || 0);
      }
    }
    return true;
  }

  async function refreshSwarmView(opts = {}) {
    ensureUiState();
    bindVisibilityRefresh();
    const isHidden = typeof document !== 'undefined' && Boolean(document.hidden);
    if (opts.background && !opts.immediate) {
      if (isHidden) {
        hiddenRefreshDeferred = true;
        clearBgCoalesce({ _deferred: true });
        return Promise.resolve({ _deferred: true });
      }
      if (refreshInFlight) {
        refreshPending = true;
        return bgCoalescePromise || Promise.resolve({ _coalesced: true });
      }
      bgCoalesceOpts = {
        ...(bgCoalesceOpts || {}),
        ...opts,
        refreshHistory: Boolean(bgCoalesceOpts?.refreshHistory || opts.refreshHistory),
      };
      if (bgCoalesceTimer) return bgCoalescePromise;
      const delayMs = adaptiveRefreshDelayMs(view().activeSwarm);
      bgCoalescePromise = new Promise((resolve) => {
        bgCoalesceResolve = resolve;
        bgCoalesceTimer = setTimeout(() => {
          bgCoalesceTimer = null;
          const runOpts = { ...(bgCoalesceOpts || {}), immediate: true };
          const done = bgCoalesceResolve;
          bgCoalesceResolve = null;
          bgCoalescePromise = null;
          bgCoalesceOpts = null;
          if (typeof document !== 'undefined' && document.hidden) {
            hiddenRefreshDeferred = true;
            if (done) done({ _deferred: true });
            return;
          }
          execRefreshSwarmView(runOpts).then(done, done);
        }, delayMs);
      });
      return bgCoalescePromise;
    }
    hiddenRefreshDeferred = false;
    clearBgCoalesce();
    return execRefreshSwarmView(opts);
  }

  async function execRefreshSwarmView(opts = {}) {
    ensureUiState();
    if (opts.background && refreshInFlight) {
      refreshPending = true;
      return;
    }
    if ((opts.abortInFlight || !opts.background) && refreshAbort) {
      refreshAbort.abort();
      refreshAbort = null;
    }
    if (!opts.background) refreshPending = false;
    const seq = ++refreshSeq;
    const ac = typeof AbortController !== 'undefined' ? new AbortController() : null;
    refreshAbort = ac;
    refreshInFlight = true;
    const isAborted = () => seq !== refreshSeq || Boolean(ac?.signal?.aborted);
    const fetchOpts = { method: 'GET', ...(ac ? { signal: ac.signal } : {}), ...(opts.priority ? { priority: opts.priority } : {}) };
    const markSynced = () => {
      if (hasStore()) {
        dispatch(N.actions.syncSucceeded(Date.now()));
      } else {
        C.S.lastSyncAt = Date.now();
        C.S.consecutiveErrors = 0;
        N.ui.setOutage('');
      }
    };
    let hasBlackboardCount = false;
    const setActive = (sw, ready = [], bbCount = undefined, effectiveStats = undefined, orphanHints = undefined) => {
      hasBlackboardCount = Number.isFinite(bbCount);
      const prevSw = view().activeSwarm;
      const mergedSw = sw ? preserveInspectedDetail(sw, prevSw) : null;
      if (mergedSw) cacheSwarmSurgeryMeta(mergedSw, effectiveStats, orphanHints);
      else if (!hasStore()) {
        C.S.activeEffectiveStats = null;
        C.S.activeOrphanHints = [];
      }
      if (hasStore()) {
        if (mergedSw) {
          dispatch(N.actions.swarmDetailLoaded(mergedSw, ready || [], {
            activate: true,
            ...(typeof bbCount === 'number' ? { blackboardCount: bbCount } : {}),
          }));
          if (Array.isArray(mergedSw.workspace_uris) && mergedSw.workspace_uris.length
              && !(N.selectors?.selectWorkspaceUris?.(N.store.getState()) || []).length
              && N.actions?.workspaceUrisSet) {
            dispatch(N.actions.workspaceUrisSet(mergedSw.workspace_uris));
          }
        } else {
          dispatch(N.actions.activeSwarmCleared());
        }
      } else {
        C.S.activeSwarm = mergedSw && hasBlackboardCount ? { ...mergedSw, blackboard_count: bbCount } : mergedSw || null;
        C.S.activeSwarmReady = ready || [];
        if (Array.isArray(mergedSw?.workspace_uris) && mergedSw.workspace_uris.length && !(C.S.workspaceUris || []).length) {
          C.S.workspaceUris = [...mergedSw.workspace_uris];
        }
      }
      markSynced();
    };
    const applyDelta = (sid, delta) => {
      if (!sid || !delta || delta.delta !== true) return false;
      if (delta.swarm_id && String(delta.swarm_id) !== String(sid)) return false;
      const usingStore = hasStore();
      const stBefore = usingStore ? storeState() : null;
      const prevSw = usingStore
        ? ((stBefore?.active?.swarm?.swarm_id === sid ? stBefore.active.swarm : null) || stBefore?.active?.byId?.[sid] || null)
        : (C.S.activeSwarm?.swarm_id === sid ? C.S.activeSwarm : null);
      if (!prevSw) return false;
      if (delta.from_seq !== undefined && delta.from_seq !== null && Number.isFinite(Number(delta.from_seq))) {
        if (Number(prevSw.board_seq || 0) !== Number(delta.from_seq)) return false;
      }
      const hasOwn = (k) => Object.prototype.hasOwnProperty.call(delta, k);
      const commitMeta = () => {
        if (delta.effective_stats && typeof delta.effective_stats === 'object') {
          lruMapSet(effectiveStatsBySwarm, sid, delta.effective_stats, SURGERY_META_CACHE_MAX);
          if (!usingStore) C.S.activeEffectiveStats = delta.effective_stats;
        }
        if (hasOwn('orphan_hints')) {
          const hints = Array.isArray(delta.orphan_hints) ? delta.orphan_hints : [];
          lruMapSet(orphanHintsBySwarm, sid, hints, SURGERY_META_CACHE_MAX);
          if (!usingStore) C.S.activeOrphanHints = hints;
        }
        if (Number.isFinite(delta.blackboard_count) || Number.isFinite(view().bbCount)) hasBlackboardCount = true;
        markSynced();
      };
      if (usingStore) {
        if (typeof N.actions?.swarmDeltaApplied !== 'function') return false;
        dispatch(N.actions.swarmDeltaApplied(sid, delta, { activate: true }));
        const stAfter = storeState();
        const nextSw = (stAfter?.active?.swarm?.swarm_id === sid ? stAfter.active.swarm : null) || stAfter?.active?.byId?.[sid] || null;
        if (!nextSw || nextSw === prevSw) return false;
        commitMeta();
        return true;
      }
      const tasks = { ...(prevSw.tasks || {}) };
      if (delta.tasks_upsert) Object.assign(tasks, delta.tasks_upsert);
      if (Array.isArray(delta.tasks_delete)) for (const k of delta.tasks_delete) delete tasks[k];
      const members = { ...(prevSw.members || {}) };
      if (delta.members_upsert) Object.assign(members, delta.members_upsert);
      if (Array.isArray(delta.members_delete)) for (const k of delta.members_delete) delete members[k];
      const accords = { ...(prevSw.accords || {}) };
      if (delta.accords_upsert) Object.assign(accords, delta.accords_upsert);
      if (Array.isArray(delta.accords_delete)) for (const k of delta.accords_delete) delete accords[k];
      C.S.activeSwarm = {
        ...prevSw, ...(delta.patch || {}), tasks, members, accords,
        board_seq: delta.board_seq ?? prevSw.board_seq,
        ...(delta.updated_at ? { updated_at: delta.updated_at } : {}),
        ...(delta.outcome !== undefined ? { outcome: delta.outcome } : {}),
        ...(delta.routing !== undefined ? { routing: delta.routing } : {}),
        ...(hasOwn('orphan_hints') ? { orphan_hints: Array.isArray(delta.orphan_hints) ? delta.orphan_hints : [] } : {}),
        ...(delta.effective_stats !== undefined ? { effective_stats: delta.effective_stats } : {}),
        ...(Number.isFinite(delta.blackboard_count) ? { blackboard_count: delta.blackboard_count } : {}),
      };
      if (hasOwn('ready_tasks')) C.S.activeSwarmReady = Array.isArray(delta.ready_tasks) ? delta.ready_tasks : [];
      commitMeta();
      return true;
    };
    try {
      let curV = view();
      const syncV = () => (curV = view());
      const wantHistoryRefresh = Boolean(opts.refreshHistory) && (opts.forceHistory || (Date.now() - lastHistoryRefreshAt) >= 4000);
      if (wantHistoryRefresh || !(opts.fastSwitch && curV.swarmsLoaded && (Date.now() - curV.lastSyncAt) < 5000)) {
        if (wantHistoryRefresh) lastHistoryRefreshAt = Date.now();
        const listUrl = wantHistoryRefresh ? '/api/swarms?refresh_history=1' : '/api/swarms';
        const listResp = await N.api.fetch(listUrl, { ...fetchOpts, etag: !wantHistoryRefresh });
        if (isAborted()) return;
        if (!listResp?._notModified) {
          const prevHistSig = sharedHistoryMeta ? `${sharedHistoryMeta.configured ? 1 : 0}:${sharedHistoryMeta.syncing ? 1 : 0}:${sharedHistoryMeta.truncated ? 1 : 0}:${sharedHistoryMeta.synced_at || ''}:${sharedHistoryMeta.online_peers || 0}:${sharedHistoryMeta.registry_online ? 1 : 0}` : '';
          sharedHistoryMeta = listResp?.history && typeof listResp.history === 'object' ? listResp.history : null;
          if (listResp?.host_label) sharedHistoryHostLabel = String(listResp.host_label);
          const nextHistSig = sharedHistoryMeta ? `${sharedHistoryMeta.configured ? 1 : 0}:${sharedHistoryMeta.syncing ? 1 : 0}:${sharedHistoryMeta.truncated ? 1 : 0}:${sharedHistoryMeta.synced_at || ''}:${sharedHistoryMeta.online_peers || 0}:${sharedHistoryMeta.registry_online ? 1 : 0}` : '';
          const swarmsList = listResp.swarms || [];
          if (hasStore()) {
            dispatch(N.actions.swarmsLoaded(swarmsList, { at: Date.now() }));
          } else {
            C.S.swarms = swarmsList;
            C.S.swarmsLoaded = true;
          }
          if (prevHistSig !== nextHistSig) {
            C.renderSwarmChrome?.();
            if (!qs('swarm-switcher-popover')?.classList.contains('hidden')) C.renderSwarmSwitcherList?.();
          }
          markSynced();
        }
        syncV();
      }
      const convId = N.api.currentConvId();
      let matchedConv = false;
      let forceFullDetail = false;
      const curBeforeConv = curV;
      const convFresh = !opts.fastSwitch && !(lastConvCheckAt > 0 && (Date.now() - lastConvCheckAt) < 15000);
      if (!convId) {
        if (curBeforeConv.chatSwarmId) {
          if (hasStore()) dispatch(N.actions.chatSwarmResolved(null, { follow: false }));
          else C.S.chatSwarmId = null;
          syncV();
        }
      } else if (curBeforeConv.autoFollowConv || convFresh) {
        try {
          const activeForConv = curBeforeConv.activeSwarm;
          const convSinceSeq = (
            curBeforeConv.autoFollowConv
            && curBeforeConv.chatSwarmId
            && activeForConv?.swarm_id === curBeforeConv.chatSwarmId
            && Number(activeForConv.board_seq || 0) > 0
          ) ? Number(activeForConv.board_seq) : 0;
          const convUrl = `/api/conversations/${encodeURIComponent(convId)}/swarm?view=ui${convSinceSeq > 0 ? `&since_seq=${convSinceSeq}` : ''}`;
          const byConvRaw = await N.api.fetch(convUrl, { ...fetchOpts, etag: true });
          if (isAborted()) return;
          lastConvCheckAt = Date.now();
          const convNotMod = Boolean(byConvRaw && byConvRaw._notModified === true);
          const curAfterConv = syncV();
          if (convNotMod && curBeforeConv.chatSwarmId && curAfterConv.autoFollowConv && curAfterConv.activeSwarm?.swarm_id === curBeforeConv.chatSwarmId) {
            const cachedBb = byConvRaw.data?.blackboard_count ?? byConvRaw.data?.swarm?.blackboard_count ?? curAfterConv.bbCount;
            if (Number.isFinite(cachedBb)) hasBlackboardCount = true;
            if (curAfterConv.consecutiveErrors > 0) { markSynced(); syncV(); }
            matchedConv = true;
          } else if (convNotMod && curBeforeConv.chatSwarmId && !curAfterConv.autoFollowConv
            && (!byConvRaw.data?.swarm?.swarm_id || byConvRaw.data.swarm.swarm_id === curBeforeConv.chatSwarmId)) {
            if (curAfterConv.consecutiveErrors > 0) { markSynced(); syncV(); }
          } else {
            const byConv = convNotMod ? (byConvRaw.data || null) : byConvRaw;
            if (byConv?.delta === true) {
              const deltaSid = byConv.swarm_id || activeForConv?.swarm_id || null;
              if (deltaSid && curAfterConv.activeSwarm?.swarm_id === deltaSid && curAfterConv.autoFollowConv && applyDelta(deltaSid, byConv)) {
                matchedConv = true;
              } else {
                forceFullDetail = true;
              }
              syncV();
            } else if (byConv) {
              attachOutcome(byConv);
              const convSwId = byConv?.swarm?.swarm_id || null;
              const followNow = Boolean(convSwId && curAfterConv.autoFollowConv);
              const convBbCount = byConv?.blackboard_count ?? byConv?.swarm?.blackboard_count;
              const convSw = byConv?.swarm ? (followNow ? preserveInspectedDetail(byConv.swarm, curAfterConv.activeSwarm) : byConv.swarm) : null;
              if (convSw && followNow) {
                cacheSwarmSurgeryMeta(convSw, byConv.effective_stats, byConv.orphan_hints);
              }
              if (hasStore()) {
                dispatch(N.actions.chatSwarmResolved(convSwId, {
                  follow: followNow,
                  swarm: convSw,
                  readyTasks: byConv?.ready_tasks || [],
                  ...(typeof convBbCount === 'number' ? { blackboardCount: convBbCount } : {}),
                }));
                if (followNow) {
                  hasBlackboardCount = Number.isFinite(convBbCount);
                  markSynced();
                  matchedConv = true;
                }
              } else {
                C.S.chatSwarmId = convSwId;
                if (followNow) {
                  C.S.selectedSwarmId = convSwId;
                  setActive(convSw, byConv.ready_tasks, convBbCount, byConv.effective_stats, byConv.orphan_hints);
                  matchedConv = true;
                }
              }
              syncV();
            }
          }
        } catch (err) {
          if (isAborted() || err?.name === 'AbortError') return;
          if (err.status === 401) throw err;
          if (err.status === 404) {
            if (hasStore()) dispatch(N.actions.chatSwarmResolved(null, { follow: false }));
            else C.S.chatSwarmId = null;
            lastConvCheckAt = Date.now();
            syncV();
          }
        }
      }
      if (!matchedConv) {
        const curSw = curV;
        const firstActiveId = (list = curSw.swarms) => (
          list.find((s) => !isRemoteSwarm(s) && s.status === 'active')
          || list.find((s) => !isRemoteSwarm(s))
          || list.find((s) => s.status === 'active')
          || list[0]
        )?.swarm_id || null;
        let targetId = curSw.selectedSwarmId;
        if (!targetId && curSw.swarms.length) {
          targetId = firstActiveId();
          if (targetId) {
            if (hasStore()) dispatch(N.actions.swarmSelected(targetId, { preserveAutoFollow: true, preserveSelectedItem: true }));
            else C.S.selectedSwarmId = targetId;
          }
        }
        if (targetId) {
          let d = null;
          const targetSum = (curSw.swarms || []).find((s) => s.swarm_id === targetId) || null;
          const targetIsRemote = isRemoteSwarm(targetSum) || (curSw.activeSwarm?.swarm_id === targetId && isRemoteSwarm(curSw.activeSwarm));
          const uiFetchOpts = { ...fetchOpts, etag: true };
          const sinceSeq = (!targetIsRemote && !forceFullDetail && curSw.activeSwarm?.swarm_id === targetId && Number(curSw.activeSwarm.board_seq || 0) > 0)
            ? Number(curSw.activeSwarm.board_seq) : 0;
          const detailUrl = `/api/swarms/${encodeURIComponent(targetId)}?view=ui${sinceSeq > 0 ? `&since_seq=${sinceSeq}` : ''}`;
          try { d = await N.api.fetch(detailUrl, uiFetchOpts); }
          catch (err) {
            if (isAborted() || err?.name === 'AbortError') return;
            if (targetIsRemote && (err.status === 502 || err.status === 503 || err.status === 504)) {
              const prevId = (curSw.activeSwarm?.swarm_id && curSw.activeSwarm.swarm_id !== targetId)
                ? curSw.activeSwarm.swarm_id
                : (curSw.chatSwarmId || null);
              if (prevId) {
                if (hasStore()) dispatch(N.actions.swarmSelected(prevId, { preserveAutoFollow: true, preserveSelectedItem: true }));
                else C.S.selectedSwarmId = prevId;
              }
              const host = swarmHostLabel(targetSum) || 'remote machine';
              N.ui?.showToast?.(err?.message || `Run on ${host} is currently offline and not cached locally.`, { variant: 'warn', durationMs: 5000 });
              C.renderSwarmChrome?.();
              return;
            }
            if (err.status !== 404) throw err;
            if (hasStore()) dispatch(N.actions.swarmSelected(null, { autoFollowConv: true }));
            else Object.assign(C.S, { selectedSwarmId: null, pendingDeepLinkTask: '', autoFollowConv: true });
            const missingId = targetId;
            const afterErr = syncV();
            const fb = afterErr.chatSwarmId || firstActiveId(afterErr.swarms);
            if (fb && fb !== missingId) {
              if (hasStore()) dispatch(N.actions.swarmSelected(fb, { autoFollowConv: true }));
              else C.S.selectedSwarmId = fb;
              targetId = fb;
              d = await N.api.fetch(`/api/swarms/${encodeURIComponent(fb)}?view=ui`, uiFetchOpts);
            }
            N.ui?.showToast?.(`Swarm "${missingId}" not found.`, { variant: 'warn', durationMs: 4000 });
          }
          if (isAborted()) return;
          const curBeforeSet = syncV();
          const latestSelId = curBeforeSet.selectedSwarmId;
          if (latestSelId && latestSelId !== targetId) return;
          const notModified = Boolean(d && d._notModified === true);
          if (notModified && curBeforeSet.activeSwarm?.swarm_id === targetId && (curBeforeSet.boardLoaded || !isBoardPanelReachable())) {
            if (N.runPlayback?.isListening?.()) N.runPlayback.sync?.(curBeforeSet);
            if (curBeforeSet.consecutiveErrors > 0) markSynced();
            return;
          }
          const detailResp = notModified ? (d.data || null) : d;
          if (!notModified && detailResp?.delta === true) {
            const applied = curBeforeSet.activeSwarm?.swarm_id === targetId && applyDelta(targetId, detailResp);
            if (!applied && sinceSeq > 0) {
              const fullRaw = await N.api.fetch(`/api/swarms/${encodeURIComponent(targetId)}?view=ui`, uiFetchOpts);
              if (isAborted()) return;
              const curAfterFb = syncV();
              const latestAfterFb = curAfterFb.selectedSwarmId;
              if (latestAfterFb && latestAfterFb !== targetId) return;
              const fullNotMod = Boolean(fullRaw && fullRaw._notModified === true);
              const fullResp = fullNotMod ? (fullRaw.data || null) : fullRaw;
              if (fullResp && !fullResp.delta && (!fullNotMod || curAfterFb.activeSwarm?.swarm_id !== targetId)) {
                attachOutcome(fullResp);
                setActive(fullResp?.swarm, fullResp?.ready_tasks, fullResp?.blackboard_count ?? fullResp?.swarm?.blackboard_count, fullResp?.effective_stats, fullResp?.orphan_hints);
              } else if (fullNotMod && curAfterFb.consecutiveErrors > 0) {
                markSynced();
              }
            }
          } else if (detailResp && !detailResp.delta && (!notModified || curBeforeSet.activeSwarm?.swarm_id !== targetId)) {
            attachOutcome(detailResp);
            setActive(detailResp?.swarm, detailResp?.ready_tasks, detailResp?.blackboard_count ?? detailResp?.swarm?.blackboard_count, detailResp?.effective_stats, detailResp?.orphan_hints);
          } else if (!notModified && !detailResp?.delta) {
            attachOutcome(detailResp);
            setActive(detailResp?.swarm, detailResp?.ready_tasks, detailResp?.blackboard_count ?? detailResp?.swarm?.blackboard_count, detailResp?.effective_stats, detailResp?.orphan_hints);
          } else if (notModified && curBeforeSet.activeSwarm?.swarm_id === targetId && curBeforeSet.consecutiveErrors > 0) {
            markSynced();
          }
          syncV();
        } else {
          if (hasStore()) dispatch(N.actions.activeSwarmCleared());
          else {
            C.S.activeSwarm = null;
            C.S.activeSwarmReady = [];
          }
          syncV();
        }
      }
      if (isAborted()) return;
      const v1 = curV;
      if (hasStore() && v1.activeSwarm) {
        const pendingIds = (v1.activeSwarm.attention || []).filter(isActionableAttn)
          .map((a) => C.attentionKey(v1.activeSwarm.swarm_id, a));
        dispatch(N.actions.attentionDraftsPruned(pendingIds));
        if (v1.wsWorkspaces.length) {
          const rep = C.resolveActiveWorkspaceReport(v1.activeSwarm, v1.wsWorkspaces);
          if ((rep?.ws_key || null) !== (v1.wsActiveReport?.ws_key || null)
              || (rep?.version || 0) !== (v1.wsActiveReport?.version || 0)) {
            dispatch(N.actions.workspaceActiveReportSet(rep));
          }
        }
        syncV();
      }
      if (!isStoreSubscribed()) {
        updateDetachedBar(v1.activeSwarm, v1.chatSwarmId, v1.selectedSwarmId);
      }
      if (isBoardPanelReachable()) {
        if (!(await syncBoardForActiveSwarm(v1.activeSwarm, fetchOpts, seq)) || isAborted()) return;
        syncV();
      }
      N.syncSseSwarmId?.();
      const v2 = curV;
      N.runPlayback?.sync(v2);
      if (!hasStore() && v2.activeSwarm && v2.swarmUsageSwarmId !== v2.activeSwarm.swarm_id) {
        const cached = N.api?.lruGetUsage?.(C.S.swarmUsageCache, v2.activeSwarm.swarm_id);
        if (cached?.data) applySwarmUsage(v2.activeSwarm.swarm_id, cached.data, false);
      }
      emitSwarmMilestones(v2.activeSwarm);
      updateSwarmTabTitle();
      if (!isStoreSubscribed()) {
        N.ui.updateFreshnessUI();
        C.renderSwarm(false);
        if (!qs('swarm-switcher-popover')?.classList.contains('hidden')) C.renderSwarmSwitcherList();
        if (isSubTabVisible('subtab-members')) C.renderSwarmMembers();
      }
      if (v2.pendingDeepLinkTask && v2.activeSwarm) {
        const want = v2.pendingDeepLinkTask;
        if (hasStore()) dispatch(N.actions.deepLinkTaskConsumed());
        else C.S.pendingDeepLinkTask = '';
        if (v2.activeSwarm.tasks?.[want]) selectAndFocusSwarmTask(v2.activeSwarm, want);
      }
      refreshSwarmTree(false);
      refreshSwarmUsage(false);
      if (!isRemoteSwarm(v2.activeSwarm)) C.refreshWorkspacePeers(false);
      // Modern details already include the badge count. Read the full notes on
      // demand, preserving the old fallback for servers without counts.
      if (!hasBlackboardCount || isSubTabVisible('subtab-blackboard')) refreshSwarmBlackboard(false);
    } catch (err) {
      if (isAborted() || err?.name === 'AbortError') return;
      if (hasStore()) {
        dispatch(N.actions.syncFailed(err?.message || 'Connection error'));
      } else {
        C.S.consecutiveErrors += 1;
        N.ui.updateFreshnessUI();
      }
      if (err.status === 401) {
        N.ui.setOutage('Credential expired — refresh this view or re-issue the session token.');
        N.api.requestCredentialRefresh();
      } else if (view().consecutiveErrors >= 2) {
        N.ui.setOutage('Reconnecting to sidecar — showing last-known swarm state.');
      }
    } finally {
      if (refreshAbort === ac) refreshAbort = null;
      if (seq === refreshSeq) {
        qs('btn-swarm-switcher')?.removeAttribute('aria-busy');
        refreshInFlight = false;
        if (refreshPending) {
          refreshPending = false;
          refreshSwarmView({ background: true });
        }
      }
    }
  }

  function isCancelStackExpanded(key) {
    return hasStore() ? localCancelStacksExpanded.has(key) : Boolean(C.S.expandedCancelStacks?.has?.(key));
  }
  function toggleCancelStackExpanded(key) {
    if (hasStore()) {
      if (localCancelStacksExpanded.has(key)) {
        localCancelStacksExpanded.delete(key);
      } else {
        localCancelStacksExpanded.add(key);
        while (localCancelStacksExpanded.size > LOCAL_CANCEL_STACKS_MAX) {
          const oldest = localCancelStacksExpanded.values().next().value;
          if (oldest === undefined) break;
          localCancelStacksExpanded.delete(oldest);
        }
      }
    } else {
      if (!(C.S.expandedCancelStacks instanceof Set)) C.S.expandedCancelStacks = new Set();
      toggleSet(C.S.expandedCancelStacks, key);
    }
  }

  function onColdCachePrune() {
    effectiveStatsBySwarm.clear();
    orphanHintsBySwarm.clear();
    localCancelStacksExpanded.clear();
    inspectedDetailCache.clear();
    inspectedDetailBytes = 0;
    renderedBranchExpanded.clear();
    C.clearGraphModelCache?.();
    C.clearSwarmSwitcherList?.();
    C.clearEventSelectorCaches?.();
    C.resetDetailWindows?.();
    C.swarmGraph?.releaseTransient?.();
    N.wsGraph?.clear?.(qs('workspace-graph-box'));
    N.gyro?.releaseBuffers?.();
    N.api?.trimCaches?.();
  }

  function applySwarmSummaryPatch(swarmId, patch) {
    if (!swarmId || !patch) return;
    if (hasStore()) {
      const curList = view().swarms || [];
      const nextList = curList.map((s) => (s.swarm_id === swarmId ? { ...s, ...patch } : s));
      dispatch(N.actions.swarmsLoaded(nextList, { at: Date.now() }));
    } else if (Array.isArray(C.S.swarms)) {
      C.S.swarms = C.S.swarms.map((s) => (s.swarm_id === swarmId ? { ...s, ...patch } : s));
    }
  }

  function applySurgeryResponse(resp) {
    if (!resp || typeof resp !== 'object') return;
    attachOutcome(resp);
    const sw = resp.swarm || null;
    if (sw) {
      const es = resp.effective_stats;
      const oh = resp.orphan_hints;
      cacheSwarmSurgeryMeta(sw, es, oh);
      if (hasStore()) {
        dispatch(N.actions.swarmDetailLoaded(sw, resp.ready_tasks || [], { activate: true }));
      } else {
        C.S.activeSwarm = sw;
        C.S.activeSwarmReady = resp.ready_tasks || [];
      }
      const prog = computeEffectiveProgress(sw, es);
      applySwarmSummaryPatch(sw.swarm_id, {
        status: sw.status,
        archived: Boolean(sw.archived),
        paused: Boolean(sw.paused),
        updated_at: sw.updated_at,
        task_count: prog.totalTasks,
        effective_task_count: prog.effectiveTotal,
        accepted_tasks: prog.accepted,
        skipped_tasks: prog.skipped,
        active_tasks: prog.active,
        blocked_tasks: prog.blocked,
        failed_tasks: prog.failed,
        issue_count: prog.issueCount,
        task_buckets: prog.taskBuckets,
      });
      C.renderSwarm(true);
      if (!qs('swarm-switcher-popover')?.classList.contains('hidden')) C.renderSwarmSwitcherList();
    }
  }


  function resolveRootOrigin(sw, v) {
    if (!sw) return null;
    const coordConv = String(sw.coordinator_conversation_id || '').trim();
    const isChild = (sw.lineage?.depth || 0) > 0 && Boolean(sw.lineage?.parent_swarm_id || sw.lineage?.root_swarm_id);
    if (!isChild) return null;
    const rootId = String(sw.lineage?.root_swarm_id || '').trim();
    const list = Array.isArray(v?.swarms) ? v.swarms : [];
    let rootSum = null;
    if (v?.swarmTree?.summary?.swarm_id) {
      rootSum = (!rootId || v.swarmTree.summary.swarm_id === rootId)
        ? v.swarmTree.summary
        : (findTreeNode(v.swarmTree, rootId)?.summary || null);
    }
    if (!rootSum && rootId) {
      rootSum = list.find((s) => s?.swarm_id === rootId) || null;
    }
    if (!rootSum && list.length) {
      const byId = new Map(list.map((s) => [s?.swarm_id, s]));
      const seen = new Set([sw.swarm_id]);
      let pid = sw.lineage?.parent_swarm_id || '';
      while (pid && !seen.has(pid)) {
        seen.add(pid);
        const cur = byId.get(pid);
        if (!cur) break;
        rootSum = cur;
        pid = cur.parent_swarm_id || '';
      }
    }
    if (!rootSum || rootSum.swarm_id === sw.swarm_id) return null;
    const rootConv = isRemoteSwarm(sw) ? '' : String(rootSum.coordinator_conversation_id || '').trim();
    if (!isRemoteSwarm(sw) && (!rootConv || rootConv === coordConv)) return null;
    return {
      swarmId: rootSum.swarm_id || rootId,
      title: rootSum.title || rootSum.swarm_id || 'Originating swarm',
      convId: rootConv,
      status: rootSum.status || '',
    };
  }

  Object.assign(C, {
    isRemoteSwarm, swarmHostLabel, getHistoryMeta, getLocalHostLabel, updateDetachedBar,
    memberNeedsHydration, onColdCachePrune, isBoardPanelReachable, syncBoardForActiveSwarm,
    WS_GRAPH_DEBOUNCE_MS, BOARD_RETAIN_CAP, childFetchInFlight, renderedBranchExpanded, domKeyCache, isGhostStatus, apiSkipTask, apiCancelTask, apiHoldTask, apiResumeTask, apiArchiveSwarm, hasStore, storeState, dispatch, isStoreSubscribed, hasFlag, getEntry, sortedKeys, sameDomKey, subscribeKeyed, ensureUiState, view, toggleSet, insertBeforeFirstChild, handoff, optTag, kvDivs, isSubTabVisible, accordVoterCount, accordWinner, accordOutcomeHash, isSealedAccordPrivacy, normalizeWsKey, computeSwarmLineage, taskUpstreamDeps, usagePayloadSig, applySwarmUsage, selectSwarm, ensureGraph, getActiveOrphanHints, effectiveTaskBucket, describeTaskLineage, computeEffectiveProgress, taskGlyphHtml, taskPillClass, selectAndFocusSwarmTask, selectAndFocusSwarmAccord, pendingMembersSet, updateSwarmTabTitle, refreshSwarmUsage, findTreeNode, buildTreePath, resolveRootOrigin, refreshSwarmBlackboard, refreshSwarmView, getSwarmScaleCount, adaptiveRefreshDelayMs, cacheInspectedDetail, preserveInspectedDetail, bindVisibilityRefresh, isCancelStackExpanded, toggleCancelStackExpanded, applySwarmSummaryPatch, applySurgeryResponse,
  });
})(window);
