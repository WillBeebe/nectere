(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const {
    qs, trim, esc, sentenceCase, formatStatusLabel, formatActionLabel, formatShortTime, formatDateTime,
    elapsedBetween, formatTokens, shortModelLabel, formatModelMetaCompact, formatModelOptionLabel,
    formatModelTooltip, resolveModelMeta, resolveModelBadge, compactModelTag: fmtCompactModelTag,
    shortWorkspaceName, redactPaths, highlightMentions, hasBlockingDissent, taskBucket, accordBucket,
    glyphIdForBucket, toneForBucket, pillClassForBucket, glyphHtml, renderTokenPopover,
  } = N.fmt;

  let S;
  let tag, pill, btnHtml, hide, emptyHint, kvGrid, evRow, subList;
  let flatRow, disclosure, syncElapsed, delegateClick, bindActivatedRows, bindSeg;
  function initDom() {
    S = N.state || (N.state = {});
    if (tag || !N.dom) return;
    ({
      tag, pill, btnHtml, hide, emptyHint, kvGrid, evRow, subList, flatRow,
      disclosure, syncElapsed, delegateClick, bindActivatedRows, bindSeg,
    } = N.dom);
  }

  let swarmGraph = null;
  let milestoneSwarmId = '';
  let seenTaskBuckets = new Map();
  let seenAccordPhases = new Map();
  let seenPendingAttn = new Set();
  let seenSwarmStatus = '';
  let wsPeersInFlight = false;
  let wsPeersPending = false;
  let wsPeersReqSeq = 0;
  let wsEventsReqSeq = 0;
  let wsGraphReqSeq = 0;
  let wsGraphTimer = null;
  const WS_GRAPH_DEBOUNCE_MS = 180;
  let refreshSeq = 0;
  let refreshInFlight = false;
  let refreshPending = false;
  let refreshAbort = null;
  let lastConvCheckAt = 0;
  let swarmUsageSync = null;
  let boundStore = null;
  let storeUnsubscribes = [];
  const childFetchInFlight = new Set();
  const renderedBranchExpanded = new Map();
  const effectiveStatsBySwarm = new Map();
  const orphanHintsBySwarm = new Map();
  const localCancelStacksExpanded = new Set();
  const domKeyCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;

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
    return N.api.postJson(`/api/swarms/${encodeURIComponent(swarmId)}/tasks/${encodeURIComponent(taskName)}/skip`, body);
  };
  const apiCancelTask = (swarmId, taskName, { reason = '', cascade = false } = {}) => {
    const body = { reason, cascade: Boolean(cascade) };
    if (typeof N.api?.cancelTask === 'function') {
      return N.api.cancelTask(swarmId, taskName, body);
    }
    return N.api.postJson(`/api/swarms/${encodeURIComponent(swarmId)}/tasks/${encodeURIComponent(taskName)}/cancel`, body);
  };
  const apiHoldTask = (swarmId, taskName, { reason = '' } = {}) => {
    const body = { reason };
    if (typeof N.api?.holdTask === 'function') {
      return N.api.holdTask(swarmId, taskName, body);
    }
    return N.api.postJson(`/api/swarms/${encodeURIComponent(swarmId)}/tasks/${encodeURIComponent(taskName)}/hold`, body);
  };
  const apiResumeTask = (swarmId, taskName, { reason = '' } = {}) => {
    const body = { reason };
    if (typeof N.api?.resumeTask === 'function') {
      return N.api.resumeTask(swarmId, taskName, body);
    }
    return N.api.postJson(`/api/swarms/${encodeURIComponent(swarmId)}/tasks/${encodeURIComponent(taskName)}/resume`, body);
  };
  const apiArchiveSwarm = (swarmId, archived = true) => {
    const flag = Boolean(archived);
    if (typeof N.api?.archiveSwarm === 'function') {
      return N.api.archiveSwarm(swarmId, flag);
    }
    return N.api.postJson(`/api/swarms/${encodeURIComponent(swarmId)}/archive`, { archived: flag });
  };

  const hasStore = () => Boolean(N.store && N.actions && N.selectors);
  const storeState = () => (hasStore() ? N.store.getState() : null);
  const dispatch = (act) => (hasStore() && act ? N.store.dispatch(act) : undefined);
  const isStoreSubscribed = () => Boolean(hasStore() && boundStore === N.store && storeUnsubscribes.length > 0);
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
      bindSwarmStoreSubscriptions();
      return;
    }
    for (const k of UI_SETS) if (!(S[k] instanceof Set)) S[k] = new Set(Array.isArray(S[k]) ? S[k] : []);
    for (const k of UI_MAPS) if (!(S[k] instanceof Map)) S[k] = new Map();
    for (const [k, v] of Object.entries(UI_DEFAULTS)) {
      if (S[k] === undefined) S[k] = Array.isArray(v) ? [] : (v && typeof v === 'object' ? {} : v);
    }
  }

  function view() {
    if (hasStore()) {
      const st = N.store.getState();
      const sw = N.selectors.selectActiveSwarm(st);
      const swSlice = N.selectors.selectSwarmsSlice(st);
      const sel = N.selectors.selectSelection(st);
      const board = N.selectors.selectActiveBoard(st);
      const bb = N.selectors.selectActiveBlackboard(st);
      const usage = N.selectors.selectActiveUsage(st);
      const proofs = N.selectors.selectActiveProofs(st);
      const ui = N.selectors.selectUI(st);
      const ws = N.selectors.selectWorkspace(st);
      const health = N.selectors.selectHealth(st);
      const rootId = N.selectors.selectRootSwarmId(st);
      const treeRec = rootId ? st.treeByRoot?.[rootId] : null;
      const sid = sw?.swarm_id || sel.selectedSwarmId || null;
      return {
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
    }
    ensureUiState();
    return S;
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
  const normalizeWsKey = (raw) => (N.api?.normalizeWorkspaceKey ? N.api.normalizeWorkspaceKey(raw) : String(raw || '').trim());
  const computeSwarmLineage = (sw) => (N.graph?.computeTaskRecoveryLineage
    ? N.graph.computeTaskRecoveryLineage(sw) : { supersededBy: new Map(), bypassedBy: new Map() });
  const taskUpstreamDeps = (t, byId) => (N.graph?.extractTaskDeps ? N.graph.extractTaskDeps(t, byId) : []);

  function usagePayloadSig(rep) {
    if (!rep) return '0';
    const t = rep.total || {};
    const rows = Array.isArray(rep.breakdown) ? rep.breakdown.map((r) => [
      r?.label || '', r?.input_tokens || 0, r?.cache_read_tokens || 0, r?.cache_write_tokens || 0,
      r?.output_tokens || 0, r?.thinking_tokens || 0, r?.model_calls || 0, r?.conversations || 0,
    ].join(':')).sort().join(',') : '';
    return [
      t.input_tokens || 0, t.cache_read_tokens || 0, t.cache_write_tokens || 0, t.output_tokens || 0,
      t.thinking_tokens || 0, t.model_calls || 0, rep.conversations || 0, rep.partial ? 1 : 0, rep.updated_at_utc || '', rows,
    ].join('|');
  }

  function applySwarmUsage(id, data, refreshOverview = false) {
    ensureUiState();
    const v = view();
    if (!id) {
      if (!hasStore()) Object.assign(S, { swarmUsage: null, swarmUsageSwarmId: '' });
      return renderTokenPopover(qs('btn-sw-tokens'), qs('sw-tokens-popover'), null, 'Agent');
    }
    if (v.activeSwarm?.swarm_id !== id || !data) return;
    const changed = usagePayloadSig(v.swarmUsage) !== usagePayloadSig(data) || v.swarmUsageSwarmId !== id;
    if (hasStore()) {
      if (!changed) return;
      const prevEntry = getEntry(v.swarmUsageCache, id);
      dispatch(N.actions.usageLoaded(id, data, {
        key: prevEntry?.key || `${id}:${v.activeSwarm?.status || 'active'}:tree`,
        watermark: prevEntry?.watermark || '',
        at: Date.now(),
      }));
      if (!isStoreSubscribed()) {
        renderTokenPopover(qs('btn-sw-tokens'), qs('sw-tokens-popover'), data, 'Agent');
        if (refreshOverview && v.overviewMode === 'graph' && isSubTabVisible('subtab-overview')) renderSwarmOverview(true);
        if (isSubTabVisible('subtab-members')) renderSwarmMembers();
        if (!qs('swarm-switcher-popover')?.classList.contains('hidden')) renderSwarmSwitcherList();
      }
      return;
    }
    Object.assign(S, { swarmUsage: data, swarmUsageSwarmId: id });
    if (!changed) return;
    renderTokenPopover(qs('btn-sw-tokens'), qs('sw-tokens-popover'), data, 'Agent');
    if (refreshOverview && S.overviewMode === 'graph' && isSubTabVisible('subtab-overview')) {
      renderSwarmOverview(true);
    }
    if (isSubTabVisible('subtab-members')) renderSwarmMembers();
    if (!qs('swarm-switcher-popover')?.classList.contains('hidden')) renderSwarmSwitcherList();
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
        syncOverviewBoardControls(v);
        hide('workspace-graph-box', true);
        hide('swarm-graph-box', v.overviewMode !== 'graph');
      }
      N.syncSseSwarmId?.();
      hide('swarm-details-drawer', true);
      hide('swarm-peers-drawer', true);
      qs('btn-swarm-peers')?.setAttribute('aria-expanded', 'false');
      const pendingTitle = v.swarms.find((s) => s.swarm_id === swarmId)?.title || swarmId;
      const [plain, swBtn, swTxt] = [qs('swarm-title'), qs('btn-swarm-switcher'), qs('swarm-switcher-text')];
      if (swBtn) swBtn.setAttribute('aria-busy', 'true');
      if (!v.activeSwarm && plain && swBtn && swTxt) {
        plain.textContent = swTxt.textContent = `${pendingTitle} · Switching…`;
      }
      hide('swarm-detached-bar', !(v.chatSwarmId && swarmId !== v.chatSwarmId));
      N.ui?.closeAllPopovers?.();
      refreshSwarmView({ abortInFlight: true, priority: 'high', fastSwitch: true });
      return;
    }
    const cu = N.api?.lruGetUsage?.(S.swarmUsageCache, swarmId) || S.swarmUsageCache.get(swarmId);
    Object.assign(S, {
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
    ['foldedDoneExpanded', 'subSwarmExpanded'].forEach((k) => S[k]?.clear?.());
    renderTokenPopover(qs('btn-sw-tokens'), qs('sw-tokens-popover'), S.swarmUsage, 'Agent');
    syncOverviewBoardControls(S);
    hide('workspace-graph-box', true);
    hide('swarm-graph-box', S.overviewMode !== 'graph');
    N.syncSseSwarmId?.();
    hide('swarm-details-drawer', true);
    hide('swarm-peers-drawer', true);
    qs('btn-swarm-peers')?.setAttribute('aria-expanded', 'false');
    const pendingTitle = S.swarms.find((s) => s.swarm_id === swarmId)?.title || swarmId;
    const [plain, swBtn, swTxt] = [qs('swarm-title'), qs('btn-swarm-switcher'), qs('swarm-switcher-text')];
    if (plain && swBtn && swTxt) {
      plain.textContent = swTxt.textContent = `${pendingTitle} · Switching…`;
      swBtn.setAttribute('aria-busy', 'true');
    }
    hide('swarm-detached-bar', !(S.chatSwarmId && swarmId !== S.chatSwarmId));
    N.ui?.closeAllPopovers?.();
    refreshSwarmView({ abortInFlight: true, priority: 'high', fastSwitch: true });
  }

  function ensureGraph() {
    if (swarmGraph) return swarmGraph;
    swarmGraph = N.graph.createGraphController({
      svg: qs('swarm-svg'), viewport: qs('swarm-graph-box'), emptyEl: qs('swarm-graph-empty'),
      controlsEl: null, legendEl: null, prefix: 'sw',
      onSelect: (node) => {
        const nextSel = { kind: node.kind, id: node.id };
        if (hasStore()) {
          dispatch(N.actions.itemSelected(nextSel));
        } else {
          ensureUiState();
          S.selectedSwarmItem = nextSel;
        }
        swarmGraph.setSelectedKey(node.key);
        if (!isStoreSubscribed()) {
          renderSwarmDetailInspector();
          renderSwarmList(view().activeSwarm);
        }
        requestAnimationFrame(() => swarmGraph.resize());
      },
      onOpenChat: (cid) => N.api.openConversation(cid),
      onOpenSubSwarm: (cid) => selectSwarm(cid),
      onToggleSubSwarm: (cid) => toggleSubSwarmDock(cid),
      onToggleFoldedDone: (tn) => toggleFoldedDoneDock(tn),
    });
    return swarmGraph;
  }

  function cacheSwarmSurgeryMeta(sw, effectiveStats, orphanHints) {
    const sid = sw?.swarm_id;
    if (sid) {
      if (effectiveStats && typeof effectiveStats === 'object') effectiveStatsBySwarm.set(sid, effectiveStats);
      else effectiveStatsBySwarm.delete(sid);
      if (Array.isArray(orphanHints)) orphanHintsBySwarm.set(sid, orphanHints);
      else orphanHintsBySwarm.delete(sid);
    }
    if (!hasStore()) {
      S.activeEffectiveStats = (effectiveStats && typeof effectiveStats === 'object') ? effectiveStats : null;
      S.activeOrphanHints = Array.isArray(orphanHints) ? orphanHints : [];
    }
  }

  function getActiveEffectiveStats(sw) {
    if (!sw) return null;
    if (sw.effective_stats && typeof sw.effective_stats === 'object') return sw.effective_stats;
    if (S.activeEffectiveStats && typeof S.activeEffectiveStats === 'object'
        && (!S.activeSwarm || S.activeSwarm.swarm_id === sw.swarm_id)) {
      return S.activeEffectiveStats;
    }
    return sw.swarm_id ? (effectiveStatsBySwarm.get(sw.swarm_id) || null) : null;
  }

  function getActiveOrphanHints(sw) {
    if (!sw) return [];
    if (Array.isArray(sw.orphan_hints)) return sw.orphan_hints;
    if (Array.isArray(S.activeOrphanHints)
        && (!S.activeSwarm || S.activeSwarm.swarm_id === sw.swarm_id)) {
      if (S.activeOrphanHints.length || !orphanHintsBySwarm.has(sw.swarm_id)) return S.activeOrphanHints;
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
    const { allTasks, allAccords, pendingSet, lineage } = filteredSwarmItems(sw);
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
      S.selectedSwarmItem = nextSel;
    }
    const v = view();
    const key = `task:${taskName}`;
    if (v.overviewMode === 'graph') {
      ensureGraph().focusNode(key);
      ensureGraph().setSelectedKey(key);
    }
    if (!isStoreSubscribed()) {
      renderSwarmDetailInspector();
      renderSwarmList(sw);
    }
  }

  function selectAndFocusSwarmAccord(sw, gateId) {
    ensureUiState();
    if (!sw || !gateId || !sw.accords?.[gateId]) return;
    const nextSel = { kind: 'accord', id: gateId };
    if (hasStore()) {
      dispatch(N.actions.itemSelected(nextSel));
    } else {
      S.selectedSwarmItem = nextSel;
    }
    const v = view();
    const key = `accord:${gateId}`;
    if (v.overviewMode === 'graph') {
      ensureGraph().focusNode(key);
      ensureGraph().setSelectedKey(key);
    }
    if (!isStoreSubscribed()) {
      renderSwarmDetailInspector();
      renderSwarmList(sw);
    }
  }

  function attentionMilestoneText(ev) {
    const k = String(ev?.kind || '');
    if (k === 'accord_deadlocked') return ev.summary || 'Accord deadlocked';
    if (k === 'rework_exhausted') return ev.summary || 'Rework limit reached';
    if (isMemberApprovalAttention(ev) || ev.member_name) return `Action needed for @${ev.member_name || 'worker'}`;
    return ev.summary || 'Swarm attention needed';
  }

  const pendingMembersSet = (sw) => new Set(
    (sw?.attention || []).filter((a) => a.pending && a.member_name && isMemberApprovalAttention(a)).map((a) => a.member_name)
  );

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
    for (const a of (sw.attention || [])) {
      if (!a.pending) continue;
      if (!seed && !seenPendingAttn.has(a.id)) N.ui.announceMilestone(attentionMilestoneText(a));
      seenPendingAttn.add(a.id);
    }
    for (const id of Array.from(seenPendingAttn)) {
      if (!(sw.attention || []).some((a) => a.pending && a.id === id)) seenPendingAttn.delete(id);
    }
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
    const pendingAttns = (sw.attention || []).filter((a) => a.pending).length;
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
        S.swarmTree = null;
        S.swarmTreeKey = '';
      }
      if (sw && !isStoreSubscribed()) {
        renderSwarmBreadcrumb(sw);
        renderSwarmHeaderV3Badges(sw);
      }
      return;
    }
    const rootId = sw.lineage?.root_swarm_id || sw.swarm_id;
    const key = `${rootId}:${sw.updated_at || ''}:${sw.board_seq || 0}`;
    if (!force && v.swarmTreeKey === key && (Date.now() - v.swarmTreeAt) < (sw.status !== 'active' ? 60_000 : 3_000)) return;
    if (!hasStore()) {
      S.swarmTreeKey = key;
      S.swarmTreeAt = Date.now();
    }
    try {
      const tree = await N.api.getSwarmTree(rootId);
      const curSw = view().activeSwarm;
      if (curSw && (curSw.lineage?.root_swarm_id || curSw.swarm_id) === rootId) {
        if (hasStore()) {
          dispatch(N.actions.treeLoaded(rootId, tree, { key, fetchedAt: Date.now() }));
        } else {
          S.swarmTree = tree;
          renderSwarmBreadcrumb(curSw);
          renderSwarmOverview(true);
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
        Object.assign(S, { bbEntries: [], bbSwarmId: null, bbFetchKey: '', bbFetchAt: 0, bbLoading: false, bbLoadingSwarmId: '' });
      }
      return !isStoreSubscribed() ? renderSwarmBlackboard() : undefined;
    }
    const sid = sw.swarm_id;
    if (!hasStore() && S.bbSwarmId !== sid) {
      S.bbIncludeAncestors = null;
      S.expandedBlackboard.clear();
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
      S.bbLoading = true;
      S.bbLoadingSwarmId = sid;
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
          S.bbSwarmId = sid;
          S.bbEntries = entries;
          S.bbFetchKey = fetchKey;
          S.bbFetchAt = Date.now();
          renderSwarmBlackboard();
        }
      }
    } catch (_) {
      if (view().activeSwarm?.swarm_id === sid && !isStoreSubscribed()) renderSwarmBlackboard();
    } finally {
      if (hasStore()) {
        if (storeState()?.blackboardBySwarm?.[sid]?.loading) dispatch(N.actions.blackboardLoadingSet(sid, false));
      } else if (S.bbLoadingSwarmId === sid) {
        S.bbLoading = false;
        S.bbLoadingSwarmId = '';
      }
    }
  }

  async function syncBoardForActiveSwarm(activeSwarm, fetchOpts, seq) {
    if (!activeSwarm) {
      if (!hasStore()) Object.assign(S, { boardSwarmId: null, boardEntries: [], boardHeadSeq: 0 });
      return true;
    }
    const v = view();
    const sid = activeSwarm.swarm_id;
    const prevBoardSid = hasStore() ? (v.boardLoaded ? sid : null) : v.boardSwarmId;
    const needsFullBoard = hasStore() ? !v.boardLoaded : (v.boardSwarmId !== sid);
    if (needsFullBoard) {
      const bResp = await N.api.fetch(`/api/swarms/${encodeURIComponent(sid)}/board?tail=true&limit=400`, fetchOpts);
      if (seq !== refreshSeq) return false;
      const entries = bResp.entries || [];
      const headSeq = bResp.head_seq || (entries.length ? entries[entries.length - 1].seq : 0);
      if (hasStore()) {
        dispatch(N.actions.boardLoaded(sid, entries, headSeq));
        if (prevBoardSid && prevBoardSid !== sid) dispatch(N.actions.uiUpdated({ goalExpanded: false }));
      } else {
        Object.assign(S, {
          boardSwarmId: sid, boardEntries: entries, boardHeadSeq: headSeq,
          boardShowAll: false, boardAutoScroll: true, goalExpanded: false,
        });
        S.expandedMembers.clear();
        S.expandedProofs.clear();
      }
    } else if ((activeSwarm.board_seq || 0) > v.boardHeadSeq) {
      const bResp = await N.api.fetch(`/api/swarms/${encodeURIComponent(sid)}/board?since=${v.boardHeadSeq}&limit=1000`, fetchOpts);
      if (seq !== refreshSeq) return false;
      const delta = bResp.entries || [];
      if (hasStore()) {
        dispatch(N.actions.boardDeltaAppended(sid, delta, bResp.head_seq || 0));
      } else {
        if (delta.length) {
          const seen = new Set(S.boardEntries.map((e) => e.seq));
          for (const e of delta) if (!seen.has(e.seq)) S.boardEntries.push(e);
          if (S.boardEntries.length > 2000) S.boardEntries = S.boardEntries.slice(-2000);
        }
        S.boardHeadSeq = Math.max(S.boardHeadSeq, bResp.head_seq || 0);
      }
    }
    return true;
  }

  async function refreshSwarmView(opts = {}) {
    ensureUiState();
    if (opts.background && refreshInFlight) {
      refreshPending = true;
      return;
    }
    if (opts.abortInFlight && refreshAbort) {
      refreshAbort.abort();
      refreshAbort = null;
    }
    const seq = ++refreshSeq;
    const ac = typeof AbortController !== 'undefined' ? new AbortController() : null;
    refreshAbort = ac;
    refreshInFlight = true;
    const fetchOpts = { method: 'GET', ...(ac ? { signal: ac.signal } : {}), ...(opts.priority ? { priority: opts.priority } : {}) };
    const markSynced = () => {
      if (hasStore()) {
        dispatch(N.actions.syncSucceeded(Date.now()));
      } else {
        S.lastSyncAt = Date.now();
        S.consecutiveErrors = 0;
        N.ui.setOutage('');
      }
    };
    const setActive = (sw, ready = [], bbCount = undefined, effectiveStats = undefined, orphanHints = undefined) => {
      if (sw) cacheSwarmSurgeryMeta(sw, effectiveStats, orphanHints);
      else if (!hasStore()) {
        S.activeEffectiveStats = null;
        S.activeOrphanHints = [];
      }
      if (hasStore()) {
        if (sw) {
          dispatch(N.actions.swarmDetailLoaded(sw, ready || [], {
            activate: true,
            ...(typeof bbCount === 'number' ? { blackboardCount: bbCount } : {}),
          }));
          if (Array.isArray(sw.workspace_uris) && sw.workspace_uris.length
              && !(N.selectors?.selectWorkspaceUris?.(N.store.getState()) || []).length
              && N.actions?.workspaceUrisSet) {
            dispatch(N.actions.workspaceUrisSet(sw.workspace_uris));
          }
        } else {
          dispatch(N.actions.activeSwarmCleared());
        }
      } else {
        S.activeSwarm = sw || null;
        S.activeSwarmReady = ready || [];
        if (Array.isArray(sw?.workspace_uris) && sw.workspace_uris.length && !(S.workspaceUris || []).length) {
          S.workspaceUris = [...sw.workspace_uris];
        }
      }
      markSynced();
    };
    try {
      const v0 = view();
      if (!(opts.fastSwitch && v0.swarmsLoaded && (Date.now() - v0.lastSyncAt) < 5000)) {
        const listResp = await N.api.fetch('/api/swarms', fetchOpts);
        if (seq !== refreshSeq) return;
        const swarmsList = listResp.swarms || [];
        if (hasStore()) {
          dispatch(N.actions.swarmsLoaded(swarmsList, { at: Date.now() }));
        } else {
          S.swarms = swarmsList;
          S.swarmsLoaded = true;
        }
        markSynced();
      }
      const convId = N.api.currentConvId();
      let matchedConv = false;
      const curBeforeConv = view();
      const convFresh = !opts.fastSwitch && !(lastConvCheckAt > 0 && (Date.now() - lastConvCheckAt) < 15000);
      if (!convId) {
        if (hasStore()) dispatch(N.actions.chatSwarmResolved(null, { follow: false }));
        else S.chatSwarmId = null;
      } else if (curBeforeConv.autoFollowConv || convFresh) {
        try {
          const byConv = await N.api.fetch(`/api/conversations/${encodeURIComponent(convId)}/swarm`, fetchOpts);
          if (seq !== refreshSeq) return;
          lastConvCheckAt = Date.now();
          const convSwId = byConv?.swarm?.swarm_id || null;
          const followNow = Boolean(convSwId && view().autoFollowConv);
          const convBbCount = byConv?.blackboard_count ?? byConv?.swarm?.blackboard_count;
          if (byConv?.swarm && followNow) {
            cacheSwarmSurgeryMeta(byConv.swarm, byConv.effective_stats, byConv.orphan_hints);
          }
          if (hasStore()) {
            dispatch(N.actions.chatSwarmResolved(convSwId, {
              follow: followNow,
              swarm: byConv?.swarm || null,
              readyTasks: byConv?.ready_tasks || [],
              ...(typeof convBbCount === 'number' ? { blackboardCount: convBbCount } : {}),
            }));
            if (followNow) {
              markSynced();
              matchedConv = true;
            }
          } else {
            S.chatSwarmId = convSwId;
            if (followNow) {
              S.selectedSwarmId = convSwId;
              setActive(byConv.swarm, byConv.ready_tasks, convBbCount, byConv.effective_stats, byConv.orphan_hints);
              matchedConv = true;
            }
          }
        } catch (err) {
          if (seq !== refreshSeq || err?.name === 'AbortError') return;
          if (err.status === 401) throw err;
          if (err.status === 404) {
            if (hasStore()) dispatch(N.actions.chatSwarmResolved(null, { follow: false }));
            else S.chatSwarmId = null;
            lastConvCheckAt = Date.now();
          }
        }
      }
      if (!matchedConv) {
        const curSw = view();
        const firstActiveId = (list = curSw.swarms) => (list.find((s) => s.status === 'active') || list[0])?.swarm_id || null;
        let targetId = curSw.selectedSwarmId;
        if (!targetId && curSw.swarms.length) {
          targetId = firstActiveId();
          if (targetId) {
            if (hasStore()) dispatch(N.actions.swarmSelected(targetId, { preserveAutoFollow: true, preserveSelectedItem: true }));
            else S.selectedSwarmId = targetId;
          }
        }
        if (targetId) {
          let d = null;
          try { d = await N.api.fetch(`/api/swarms/${encodeURIComponent(targetId)}`, fetchOpts); }
          catch (err) {
            if (seq !== refreshSeq || err?.name === 'AbortError') return;
            if (err.status !== 404) throw err;
            if (hasStore()) dispatch(N.actions.swarmSelected(null, { autoFollowConv: true }));
            else Object.assign(S, { selectedSwarmId: null, pendingDeepLinkTask: '', autoFollowConv: true });
            const afterErr = view();
            const fb = afterErr.chatSwarmId || firstActiveId(afterErr.swarms);
            if (fb && fb !== targetId) {
              if (hasStore()) dispatch(N.actions.swarmSelected(fb, { autoFollowConv: true }));
              else S.selectedSwarmId = fb;
              d = await N.api.fetch(`/api/swarms/${encodeURIComponent(fb)}`, fetchOpts);
            }
            N.ui?.showToast?.(`Swarm "${targetId}" not found.`, { variant: 'warn', durationMs: 4000 });
          }
          if (seq !== refreshSeq) return;
          setActive(d?.swarm, d?.ready_tasks, d?.blackboard_count ?? d?.swarm?.blackboard_count, d?.effective_stats, d?.orphan_hints);
        } else {
          if (hasStore()) dispatch(N.actions.activeSwarmCleared());
          else {
            S.activeSwarm = null;
            S.activeSwarmReady = [];
          }
        }
      }
      if (seq !== refreshSeq) return;
      const v1 = view();
      if (hasStore() && v1.activeSwarm) {
        const pendingIds = (v1.activeSwarm.attention || []).filter((a) => a.pending).map((a) => a.id);
        dispatch(N.actions.attentionDraftsPruned(pendingIds));
        if (v1.wsWorkspaces.length) {
          const rep = resolveActiveWorkspaceReport(v1.activeSwarm, v1.wsWorkspaces);
          if ((rep?.ws_key || null) !== (v1.wsActiveReport?.ws_key || null)
              || (rep?.version || 0) !== (v1.wsActiveReport?.version || 0)) {
            dispatch(N.actions.workspaceActiveReportSet(rep));
          }
        }
      }
      if (!isStoreSubscribed()) {
        hide('swarm-detached-bar', !(v1.chatSwarmId && v1.selectedSwarmId && v1.selectedSwarmId !== v1.chatSwarmId));
      }
      if (!(await syncBoardForActiveSwarm(v1.activeSwarm, fetchOpts, seq)) || seq !== refreshSeq) return;
      N.syncSseSwarmId?.();
      const v2 = view();
      if (!hasStore() && v2.activeSwarm && v2.swarmUsageSwarmId !== v2.activeSwarm.swarm_id) {
        const cached = N.api?.lruGetUsage?.(S.swarmUsageCache, v2.activeSwarm.swarm_id);
        if (cached?.data) applySwarmUsage(v2.activeSwarm.swarm_id, cached.data, false);
      }
      emitSwarmMilestones(v2.activeSwarm);
      updateSwarmTabTitle();
      if (!isStoreSubscribed()) {
        N.ui.updateFreshnessUI();
        renderSwarm(false);
        if (!qs('swarm-switcher-popover')?.classList.contains('hidden')) renderSwarmSwitcherList();
        if (isSubTabVisible('subtab-members')) renderSwarmMembers();
      }
      if (v2.pendingDeepLinkTask && v2.activeSwarm) {
        const want = v2.pendingDeepLinkTask;
        if (hasStore()) dispatch(N.actions.deepLinkTaskConsumed());
        else S.pendingDeepLinkTask = '';
        if (v2.activeSwarm.tasks?.[want]) selectAndFocusSwarmTask(v2.activeSwarm, want);
      }
      refreshSwarmTree(false);
      refreshSwarmUsage(false);
      refreshWorkspacePeers(false);
      refreshSwarmBlackboard(false);
    } catch (err) {
      if (seq !== refreshSeq || err?.name === 'AbortError') return;
      if (hasStore()) {
        dispatch(N.actions.syncFailed(err?.message || 'Connection error'));
      } else {
        S.consecutiveErrors += 1;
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
    return hasStore() ? localCancelStacksExpanded.has(key) : Boolean(S.expandedCancelStacks?.has?.(key));
  }
  function toggleCancelStackExpanded(key) {
    if (hasStore()) toggleSet(localCancelStacksExpanded, key);
    else {
      if (!(S.expandedCancelStacks instanceof Set)) S.expandedCancelStacks = new Set();
      toggleSet(S.expandedCancelStacks, key);
    }
  }

  function applySwarmSummaryPatch(swarmId, patch) {
    if (!swarmId || !patch) return;
    if (hasStore()) {
      const curList = view().swarms || [];
      const nextList = curList.map((s) => (s.swarm_id === swarmId ? { ...s, ...patch } : s));
      dispatch(N.actions.swarmsLoaded(nextList, { at: Date.now() }));
    } else if (Array.isArray(S.swarms)) {
      S.swarms = S.swarms.map((s) => (s.swarm_id === swarmId ? { ...s, ...patch } : s));
    }
  }

  function applySurgeryResponse(resp) {
    if (!resp || typeof resp !== 'object') return;
    const sw = resp.swarm || null;
    if (sw) {
      const es = resp.effective_stats;
      const oh = resp.orphan_hints;
      cacheSwarmSurgeryMeta(sw, es, oh);
      if (hasStore()) {
        dispatch(N.actions.swarmDetailLoaded(sw, resp.ready_tasks || [], { activate: true }));
      } else {
        S.activeSwarm = sw;
        S.activeSwarmReady = resp.ready_tasks || [];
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
      renderSwarm(true);
      if (!qs('swarm-switcher-popover')?.classList.contains('hidden')) renderSwarmSwitcherList();
    }
  }

  function resolveSwitcherTaskBuckets(sw) {
    if (Array.isArray(sw?.task_buckets) && sw.task_buckets.length) {
      return sw.task_buckets
        .map((b) => String(b || '').toLowerCase())
        .filter((lo) => !isGhostStatus(lo))
        .map((lo) => ((lo === 'ok' || lo === 'running' || lo === 'blocked' || lo === 'failed' || lo === 'waiting') ? lo : 'pending'));
    }
    if (sw?.tasks && typeof sw.tasks === 'object' && Object.keys(sw.tasks).length) {
      return computeEffectiveProgress(sw).taskBuckets;
    }
    const rawTotal = Number(sw?.task_count || 0);
    const skipped = Number(sw?.skipped_tasks || 0);
    const total = typeof sw?.effective_task_count === 'number'
      ? Math.max(0, sw.effective_task_count)
      : Math.max(0, rawTotal - skipped);
    if (total <= 0) return [];
    const cap = Math.min(total, 32);
    const scale = (n) => (total <= 32 ? n : Math.round((n / total) * cap));
    const acc = Math.max(0, scale(Number(sw.accepted_tasks || 0)));
    const fail = Math.max(0, scale(Number(sw.failed_tasks || 0)));
    const blk = Math.max(0, scale(Number(sw.blocked_tasks || 0)));
    const activeRaw = sw.active_tasks !== undefined ? Number(sw.active_tasks || 0)
      : (sw.status === 'active' ? Math.min(Number(sw.active_members || 0), Math.max(0, total - Number(sw.accepted_tasks || 0))) : 0);
    const run = Math.max(0, scale(activeRaw));
    const out = [];
    const pushN = (b, n) => { for (let i = 0; i < n && out.length < cap; i++) out.push(b); };
    pushN('ok', acc);
    pushN('failed', fail);
    pushN('blocked', blk);
    pushN('running', run);
    while (out.length < cap) out.push('pending');
    return out;
  }

  function summarizeSwarmSwitcher(sw) {
    const buckets = resolveSwitcherTaskBuckets(sw);
    const hasTasksObj = Boolean(sw?.tasks && typeof sw.tasks === 'object' && Object.keys(sw.tasks).length);
    const localProg = hasTasksObj ? computeEffectiveProgress(sw) : null;
    const skippedCount = typeof sw.skipped_tasks === 'number'
      ? Math.max(0, sw.skipped_tasks)
      : (localProg ? localProg.skipped : 0);
    const rawTotal = typeof sw.task_count === 'number'
      ? Math.max(0, sw.task_count)
      : (localProg ? localProg.totalTasks : buckets.length);
    const tCount = typeof sw.effective_task_count === 'number'
      ? Math.max(0, sw.effective_task_count)
      : (localProg ? localProg.effectiveTotal
        : (typeof sw.skipped_tasks === 'number' ? Math.max(0, rawTotal - skippedCount)
          : (buckets.length || rawTotal)));
    const accCount = typeof sw.accepted_tasks === 'number'
      ? Math.max(0, sw.accepted_tasks)
      : (localProg ? localProg.accepted : buckets.filter((b) => b === 'ok').length);
    const membersArr = (sw?.members && typeof sw.members === 'object') ? Object.values(sw.members).filter(Boolean) : null;
    const mCount = sw.member_count ?? (membersArr ? membersArr.length : 0);
    const hasLiveCount = typeof sw.active_members === 'number' || Boolean(membersArr);
    const liveCount = typeof sw.active_members === 'number'
      ? Math.max(0, sw.active_members)
      : (membersArr ? membersArr.filter((m) => m.state !== 'killed').length : mCount);
    const hasWorkingCount = typeof sw.working_members === 'number' || Boolean(membersArr);
    const workingCount = typeof sw.working_members === 'number'
      ? Math.max(0, sw.working_members)
      : (membersArr ? membersArr.filter((m) => m.state === 'working').length : null);
    const killedCount = Math.max(0, mCount - liveCount);
    const failedCount = typeof sw.failed_tasks === 'number'
      ? Math.max(0, sw.failed_tasks)
      : (localProg ? localProg.failed : buckets.filter((b) => b === 'failed').length);
    const blockedCount = typeof sw.blocked_tasks === 'number'
      ? Math.max(0, sw.blocked_tasks)
      : (localProg ? localProg.blocked : buckets.filter((b) => b === 'blocked').length);
    const attnCount = Number(sw.pending_attention || 0);
    const hasExplicitIssue = typeof sw.issue_count === 'number';
    const issueCount = hasExplicitIssue
      ? Math.max(0, sw.issue_count)
      : (localProg ? localProg.issueCount : (failedCount + blockedCount));
    const hasErr = hasExplicitIssue
      ? ((issueCount > 0 && failedCount > 0) || attnCount > 0 || (issueCount > 0 && blockedCount === 0))
      : (failedCount > 0 || attnCount > 0);
    const hasWarn = !hasErr && (hasExplicitIssue ? (issueCount > 0 && blockedCount > 0) : blockedCount > 0);
    const hasIssue = hasErr || hasWarn;
    const isDone = sw.status === 'completed';
    const isArchived = Boolean(sw.archived);
    return {
      sw, buckets, tCount, rawTotal, skippedCount, accCount, mCount,
      liveCount, hasLiveCount, workingCount, hasWorkingCount, killedCount,
      failedCount, blockedCount, attnCount, issueCount, hasErr, hasWarn, hasIssue, isDone, isArchived,
    };
  }

  function renderSwarmSwitcherList() {
    ensureUiState();
    const v = view();
    const [bar, list] = [qs('swarm-switcher-bar'), qs('swarm-switcher-list')];
    if (!list) return;
    const filter = ['all', 'issues', 'done', 'archived'].includes(v.switcherFilter) ? v.switcherFilter : 'all';
    if (!hasStore()) S.switcherFilter = filter;
    const summaries = v.swarms.map(summarizeSwarmSwitcher);
    const metaById = new Map(summaries.map((m) => [m.sw.swarm_id, m]));
    const liveSummaries = summaries.filter((m) => !m.isArchived);
    const archivedSummaries = summaries.filter((m) => m.isArchived);
    const issueCount = liveSummaries.filter((m) => m.hasIssue).length;
    const doneCount = liveSummaries.filter((m) => m.isDone).length;
    const activeSummaries = liveSummaries.filter((m) => m.sw.status === 'active');
    const activeRosterAgents = activeSummaries.reduce((sum, m) => sum + Number(m.mCount || 0), 0);
    const activeLiveAgents = activeSummaries.reduce((sum, m) => sum + Number(m.liveCount || 0), 0);
    const activeWorkingAgents = activeSummaries.reduce((sum, m) => sum + Number(m.workingCount || 0), 0);
    const activeKilledAgents = activeSummaries.reduce((sum, m) => sum + Number(m.killedCount || 0), 0);
    const activeHasWorking = activeSummaries.length > 0 && activeSummaries.every((m) => m.hasWorkingCount);
    const activeHasLive = activeSummaries.length > 0 && activeSummaries.every((m) => m.hasLiveCount);
    const totalAgents = liveSummaries.reduce((sum, m) => sum + Number(m.mCount || 0), 0);
    const visible = filter === 'archived'
      ? archivedSummaries
      : liveSummaries.filter((m) => (filter === 'issues' ? m.hasIssue : filter === 'done' ? m.isDone : true));
    const visibleAgents = visible.reduce((sum, m) => sum + Number((m.sw.status === 'active' && m.hasLiveCount) ? m.liveCount : (m.mCount || 0)), 0);
    let fleetLabel = `${visibleAgents === 1 ? '1 agent' : `${visibleAgents} agents`}`;
    let fleetTip = `${activeRosterAgents} agents across ${activeSummaries.length} active swarm${activeSummaries.length === 1 ? '' : 's'} · ${totalAgents} total across ${liveSummaries.length} swarms`;
    if (filter === 'all' && activeSummaries.length > 0) {
      if (activeHasWorking) {
        fleetLabel = `${activeWorkingAgents} running`;
        const parked = Math.max(0, activeLiveAgents - activeWorkingAgents);
        fleetTip = `${activeWorkingAgents} running · ${parked} parked${activeKilledAgents > 0 ? ` · ${activeKilledAgents} killed` : ''} across ${activeSummaries.length} active swarm${activeSummaries.length === 1 ? '' : 's'} (${activeRosterAgents} roster · ${totalAgents} total across ${liveSummaries.length} swarms)`;
      } else if (activeHasLive) {
        fleetLabel = `${activeLiveAgents} live`;
        fleetTip = `${activeLiveAgents} live (non-killed)${activeKilledAgents > 0 ? ` · ${activeKilledAgents} killed` : ''} across ${activeSummaries.length} active swarm${activeSummaries.length === 1 ? '' : 's'} (${activeRosterAgents} roster)`;
      } else if (activeRosterAgents > 0) {
        fleetLabel = activeRosterAgents === 1 ? '1 active agent' : `${activeRosterAgents} active`;
      }
    }
    if (bar) {
      bar.innerHTML = `<div class="switcher-chips" role="tablist" aria-label="Filter swarms">`
        + `<button type="button" class="filter-chip${filter === 'all' ? ' active' : ''}" data-switcher-filter="all" aria-pressed="${filter === 'all'}">All ${liveSummaries.length}</button>`
        + `<button type="button" class="filter-chip${filter === 'issues' ? ' active' : ''}" data-switcher-filter="issues" aria-pressed="${filter === 'issues'}"><span class="chip-issue-dot" aria-hidden="true">●</span> Issues ${issueCount}</button>`
        + `<button type="button" class="filter-chip${filter === 'done' ? ' active' : ''}" data-switcher-filter="done" aria-pressed="${filter === 'done'}">Done ${doneCount}</button>`
        + `<button type="button" class="filter-chip${filter === 'archived' ? ' active' : ''}" data-switcher-filter="archived" aria-pressed="${filter === 'archived'}">Archived (${archivedSummaries.length})</button>`
        + `</div>`
        + `<span class="switcher-fleet-agents tnum" title="${esc(fleetTip)}">${esc(fleetLabel)}</span>`;
      if (!bar._stopClickBound) {
        bar._stopClickBound = true;
        bar.addEventListener('click', (e) => e.stopPropagation());
      }
      bar.querySelectorAll('[data-switcher-filter]').forEach((btn) => btn.addEventListener('click', (e) => {
        e.stopPropagation();
        const next = btn.dataset.switcherFilter || 'all';
        if (view().switcherFilter !== next) {
          if (hasStore()) {
            dispatch(N.actions.uiUpdated({ switcherFilter: next }));
            renderSwarmSwitcherList();
          } else {
            S.switcherFilter = next;
            renderSwarmSwitcherList();
          }
        }
      }));
    }
    if (!v.swarms.length) {
      list.innerHTML = emptyHint('No swarms yet.', 'padding:8px;');
      return;
    }
    if (!visible.length) {
      const msg = filter === 'issues' ? 'No swarms with active issues.'
        : filter === 'done' ? 'No completed swarms yet.'
        : filter === 'archived' ? 'No archived swarms.'
        : 'All swarms are archived.';
      list.innerHTML = emptyHint(msg, 'padding:12px;');
      return;
    }
    const recencyMs = (sw) => {
      const raw = sw?.updated_at || sw?.created_at || '';
      const parsed = raw ? Date.parse(raw) : 0;
      return Number.isFinite(parsed) ? parsed : 0;
    };
    const byRecentDesc = (a, b) => recencyMs(b) - recencyMs(a) || String(b.swarm_id || '').localeCompare(String(a.swarm_id || ''));
    const visById = new Map(visible.map((m) => [m.sw.swarm_id, m.sw]));
    const kidsMap = new Map();
    const roots = [];
    for (const { sw } of visible) {
      const pid = sw.parent_swarm_id || '';
      if (pid && visById.has(pid) && pid !== sw.swarm_id) (kidsMap.get(pid) || kidsMap.set(pid, []).get(pid)).push(sw);
      else roots.push(sw);
    }
    for (const kids of kidsMap.values()) kids.sort(byRecentDesc);
    const activeRoots = roots.filter((sw) => sw.status === 'active').sort(byRecentDesc);
    const restRoots = roots.filter((sw) => sw.status !== 'active').sort(byRecentDesc);
    const style = N.ui?.getProgressStyle?.() || 'breakout';
    const renderNode = (sw, depth, seen) => {
      if (!sw || seen.has(sw.swarm_id)) return '';
      seen.add(sw.swarm_id);
      const {
        buckets, tCount, skippedCount, accCount, mCount, liveCount, hasLiveCount, workingCount, hasWorkingCount, killedCount,
        failedCount, blockedCount, attnCount, issueCount: swIssueCount,
        hasErr, hasWarn, isDone, isArchived,
      } = metaById.get(sw.swarm_id) || summarizeSwarmSwitcher(sw);
      const isCancelled = sw.status === 'cancelled' || sw.status === 'pruned';
      const isPaused = sw.status !== 'active' || Boolean(sw.paused);
      const pct = tCount > 0 ? Math.min(100, Math.round((accCount / tCount) * 100)) : (isDone ? 100 : 0);
      const ringTone = isCancelled ? 'muted'
        : hasErr ? 'err' : hasWarn ? 'warn'
        : (isDone || (tCount > 0 && accCount >= tCount)) ? 'ok' : 'info';
      const children = kidsMap.get(sw.swarm_id) || [];
      const collapsed = hasFlag(v.collapsedTreeNodes, sw.swarm_id);
      const ctxTag = sw.parent_task_name ? `d=${sw.depth || depth} · ${humanizeTaskTitle(sw.parent_task_name)} · ` : (depth > 0 ? `d=${sw.depth || depth} · ` : '');
      const tog = children.length
        ? btnHtml('tree-toggle', `data-tree-toggle="${esc(sw.swarm_id)}" aria-expanded="${!collapsed}" `
            + `aria-label="${collapsed ? 'Expand' : 'Collapse'} child swarms"`, collapsed ? '▸' : '▾')
        : (depth > 0 ? '<span class="tree-branch-mark" aria-hidden="true">└</span>' : '');
      const ringPct = tCount > 0 ? pct : (isDone ? 100 : (isCancelled ? 0 : 25));
      const ringTitle = tCount > 0
        ? `${pct}% accepted${skippedCount > 0 ? ` (${accCount}/${tCount} · ${skippedCount} skipped)` : ''}`
        : (isDone ? 'Completed' : formatStatusLabel(sw.status || 'active'));
      const leadRing = swarmProgressRingHtml(ringPct, 20, ringTone, ringTitle);
      let rightPillCls = (isDone || (!isCancelled && tCount > 0 && accCount >= tCount)) ? 'pill-ok' : (isCancelled ? '' : 'pill-info');
      let stLbl = isDone ? '100%'
        : sw.status === 'pruned' ? 'Pruned'
        : sw.status === 'cancelled' ? 'Cancelled'
        : (tCount > 0 ? `${pct}%` : formatStatusLabel(sw.status || 'active'));
      if (!isCancelled && hasErr) {
        rightPillCls = 'pill-err';
        stLbl = failedCount > 0 ? `${failedCount} fail` : (attnCount > 0 ? `${attnCount} attn` : `${swIssueCount} issue${swIssueCount === 1 ? '' : 's'}`);
      } else if (!isCancelled && hasWarn) {
        rightPillCls = 'pill-warn';
        stLbl = blockedCount > 0 ? `${blockedCount} block` : `${swIssueCount} issue${swIssueCount === 1 ? '' : 's'}`;
      }
      const cachedUsage = (sw.swarm_id === v.activeSwarm?.swarm_id && v.swarmUsage)
        ? v.swarmUsage
        : (hasStore()
          ? (getEntry(v.swarmUsageCache, sw.swarm_id)?.data || null)
          : (N.api?.lruGetUsage?.(v.swarmUsageCache, sw.swarm_id)?.data || getEntry(v.swarmUsageCache, sw.swarm_id)?.data || null));
      const tokNum = cachedUsage?.total
        ? (cachedUsage.total.input_tokens || 0) + (cachedUsage.total.cache_read_tokens || 0) + (cachedUsage.total.output_tokens || 0)
        : Number(sw.total_tokens || sw.tokens || 0);
      const tokStr = tokNum > 0 ? ` · ${formatTokens(tokNum)} tok` : '';
      const attnStr = !isCancelled && failedCount > 0 && attnCount > 0 ? ` · ${attnCount} attn` : '';
      const taskFrag = tCount > 0
        ? `${accCount}/${tCount}${skippedCount > 0 ? ` · ${skippedCount} skipped` : ''}`
        : (skippedCount > 0 ? `0/0 · ${skippedCount} skipped` : '0 tasks');
      let agentFrag = `${mCount} agent${mCount === 1 ? '' : 's'}`;
      let agentTip = '';
      if (sw.status === 'active') {
        if (hasWorkingCount) {
          agentFrag = `${workingCount}/${liveCount} running`;
          const parked = Math.max(0, liveCount - workingCount);
          agentTip = `${workingCount} running · ${parked} parked${killedCount > 0 ? ` · ${killedCount} killed` : ''} (${mCount} total roster)`;
        } else if (hasLiveCount) {
          agentFrag = `${liveCount} live`;
          agentTip = `${liveCount} live (non-killed)${killedCount > 0 ? ` · ${killedCount} killed` : ''} (${mCount} total roster)`;
        }
      }
      const metaLine = `${ctxTag}${taskFrag} · ${agentFrag}${tokStr}${attnStr}`;
      const barHtml = buckets.length > 0
        ? `<div class="board-step-bar is-mini style-${esc(style)}${isPaused ? ' is-paused' : ''}${isCancelled ? ' is-cancelled' : ''}" data-progress-style="${esc(style)}" style="grid-template-columns:repeat(${buckets.length}, minmax(0, 1fr));" aria-hidden="true">`
          + buckets.map((b, idx) => {
            const stCls = stepSegClassForBucket(b);
            return `<span class="board-step-seg ${stCls}">${buildStepBarInnerHtml(stCls, style, idx)}</span>`;
          }).join('') + '</div>'
        : '';
      const titleText = sw.title || sw.swarm_id;
      const archLbl = isArchived ? 'Unarchive' : 'Archive';
      const archBtn = btnHtml('btn-ghost btn-sm switcher-archive-btn',
        `data-archive-swarm="${esc(sw.swarm_id)}" data-archive-next="${isArchived ? '0' : '1'}" title="${archLbl} ${esc(titleText)}" aria-label="${archLbl} ${esc(titleText)}"`,
        archLbl);
      const cardCls = `run-picker-item${depth > 0 || children.length ? ' tree-row' : ''}${sw.swarm_id === v.selectedSwarmId ? ' active' : ''}${!isCancelled && hasErr ? ' is-err' : ''}${isPaused ? ' is-paused' : ''}${isCancelled ? ' is-cancelled' : ''}${isArchived ? ' is-archived' : ''}`;
      const indentAttr = depth > 0 ? ` style="margin-left:${Math.min(depth, 5) * 14}px;"` : '';
      let html = `<div class="${cardCls}" role="button" tabindex="0" data-switch-swarm="${esc(sw.swarm_id)}"${indentAttr}>`
        + `<div class="switcher-card-top">`
        + `<div class="switcher-card-left">${tog}${leadRing}<div class="switcher-card-info">`
        + `<div class="switcher-card-title" title="${esc(titleText)}">${esc(titleText)}</div>`
        + `<div class="switcher-card-sub tnum"${agentTip ? ` title="${esc(agentTip)}"` : ''}>${esc(metaLine)}</div>`
        + `</div></div>`
        + `<div class="switcher-card-right">${archBtn}${pill(`${rightPillCls} switcher-status-pill tnum`, stLbl)}</div>`
        + `</div>${barHtml}</div>`;
      if (children.length && !collapsed) for (const ch of children) html += renderNode(ch, depth + 1, seen);
      return html;
    };
    const isFoldableCancelled = (sw) => (sw?.status === 'cancelled' || sw?.status === 'pruned') && !(kidsMap.get(sw.swarm_id)?.length);
    const normStackTitle = (sw) => String(sw?.title || sw?.swarm_id || '').trim().toLowerCase();
    const renderRestWithCancelFolding = (items) => {
      let out = '';
      for (let i = 0; i < items.length; ) {
        const first = items[i];
        if (!isFoldableCancelled(first)) {
          out += renderNode(first, 0, new Set());
          i += 1;
          continue;
        }
        const keyTitle = normStackTitle(first);
        let j = i + 1;
        while (j < items.length && isFoldableCancelled(items[j]) && normStackTitle(items[j]) === keyTitle) j += 1;
        const group = items.slice(i, j);
        i = j;
        if (group.length < 2) {
          out += renderNode(first, 0, new Set());
          continue;
        }
        const stackKey = `cancel-stack:${first.swarm_id}:${group.length}`;
        const expanded = isCancelStackExpanded(stackKey);
        const stackTitle = first.title || first.swarm_id;
        const latestWhen = first.updated_at || first.created_at;
        const subTxt = `${group.length} consecutive cancelled runs${latestWhen ? ` · latest ${formatShortTime(latestWhen)}` : ''}`;
        out += `<div class="run-picker-item is-cancelled switcher-cancel-stack${expanded ? ' is-expanded' : ''}" role="button" tabindex="0" data-cancel-stack="${esc(stackKey)}" aria-expanded="${expanded}">`
          + `<div class="switcher-card-top">`
          + `<div class="switcher-card-left"><span class="tree-toggle" aria-hidden="true">${expanded ? '▾' : '▸'}</span>`
          + `${swarmProgressRingHtml(0, 20, 'muted', `${group.length} cancelled runs`)}`
          + `<div class="switcher-card-info">`
          + `<div class="switcher-card-title" title="${esc(stackTitle)}">${esc(stackTitle)}</div>`
          + `<div class="switcher-card-sub tnum">${esc(subTxt)}</div>`
          + `</div></div>`
          + `<div class="switcher-card-right">${pill('switcher-cancel-stack-pill switcher-status-pill tnum', `×${group.length} cancelled`)}</div>`
          + `</div></div>`;
        if (expanded) {
          out += `<div class="switcher-cancel-stack-body">${group.map((sw) => renderNode(sw, 0, new Set())).join('')}</div>`;
        }
      }
      return out;
    };
    const activeGroupMetas = activeRoots.map((sw) => metaById.get(sw.swarm_id) || summarizeSwarmSwitcher(sw));
    const activeGroupRoster = activeGroupMetas.reduce((sum, m) => sum + Number(m.mCount || 0), 0);
    const activeGroupLive = activeGroupMetas.reduce((sum, m) => sum + Number(m.liveCount || 0), 0);
    const activeGroupWorking = activeGroupMetas.reduce((sum, m) => sum + Number(m.workingCount || 0), 0);
    const activeGroupKilled = activeGroupMetas.reduce((sum, m) => sum + Number(m.killedCount || 0), 0);
    const activeGroupHasWorking = activeGroupMetas.length > 0 && activeGroupMetas.every((m) => m.hasWorkingCount);
    const activeGroupHasLive = activeGroupMetas.length > 0 && activeGroupMetas.every((m) => m.hasLiveCount);
    const activeGroupLabel = activeGroupHasWorking
      ? `${activeGroupWorking}/${activeGroupLive} running`
      : (activeGroupHasLive
        ? `${activeGroupLive} live`
        : `${activeGroupRoster} agent${activeGroupRoster === 1 ? '' : 's'}`);
    const activeGroupTip = activeGroupHasWorking
      ? `${activeGroupWorking} running · ${Math.max(0, activeGroupLive - activeGroupWorking)} parked${activeGroupKilled > 0 ? ` · ${activeGroupKilled} killed` : ''} (${activeGroupRoster} roster)`
      : (activeGroupHasLive
        ? `${activeGroupLive} live (non-killed)${activeGroupKilled > 0 ? ` · ${activeGroupKilled} killed` : ''} (${activeGroupRoster} roster)`
        : '');
    let listHtml = '';
    if (activeRoots.length) {
      listHtml += `<div class="switcher-sec-divider is-active">`
        + `<span class="switcher-sec-dot" aria-hidden="true"></span>`
        + `<span>Active · ${activeRoots.length}</span>`
        + `<span class="switcher-sec-line" aria-hidden="true"></span>`
        + `<span class="switcher-sec-meta tnum"${activeGroupTip ? ` title="${esc(activeGroupTip)}"` : ''}>${esc(activeGroupLabel)}</span>`
        + `<button type="button" class="switcher-ws-graph-btn" data-open-ws-graph="portals" title="Open Workspace Graph">⬡ Graph ↗</button>`
        + `</div>`;
      listHtml += activeRoots.map((sw) => renderNode(sw, 0, new Set())).join('');
    }
    if (restRoots.length) {
      if (activeRoots.length) {
        listHtml += `<div class="switcher-sec-divider">`
          + `<span>Recent · ${restRoots.length}</span>`
          + `<span class="switcher-sec-line" aria-hidden="true"></span>`
          + `</div>`;
      }
      listHtml += renderRestWithCancelFolding(restRoots);
    }
    list.innerHTML = listHtml;
    list.querySelectorAll('[data-open-ws-graph]').forEach((btn) => {
      btn.addEventListener('keydown', (e) => e.stopPropagation());
      btn.addEventListener('click', (e) => {
        e.stopPropagation();
        const layout = btn.dataset?.openWsGraph || 'portals';
        N.ui?.closeAllPopovers?.();
        openWorkspaceGraph(layout);
      });
    });
    list.querySelectorAll('[data-tree-toggle]').forEach((btn) => btn.addEventListener('click', (e) => {
      e.stopPropagation();
      const tid = btn.dataset.treeToggle;
      if (hasStore()) {
        dispatch(N.actions.treeNodeCollapsedToggled(tid));
        if (!isStoreSubscribed()) renderSwarmSwitcherList();
      } else {
        toggleSet(S.collapsedTreeNodes, tid);
        renderSwarmSwitcherList();
      }
    }));
    list.querySelectorAll('[data-archive-swarm]').forEach((btn) => {
      btn.addEventListener('keydown', (e) => e.stopPropagation());
      btn.addEventListener('click', async (e) => {
      e.stopPropagation();
      const sid = btn.dataset.archiveSwarm;
      const nextArch = btn.dataset.archiveNext !== '0';
      if (!sid) return;
      btn.disabled = true;
      try {
        const resp = await apiArchiveSwarm(sid, nextArch);
        const archivedNow = typeof resp?.archived === 'boolean' ? resp.archived : nextArch;
        applySwarmSummaryPatch(sid, { archived: archivedNow });
        if (!hasStore() && S.activeSwarm?.swarm_id === sid) {
          S.activeSwarm = { ...S.activeSwarm, archived: archivedNow };
        }
        const swTitle = (view().swarms || []).find((s) => s.swarm_id === sid)?.title || sid;
        N.ui?.showToast?.(`${archivedNow ? 'Archived' : 'Restored'} "${swTitle}".`, { variant: 'ok' });
        renderSwarmSwitcherList();
      } catch (err) {
        N.ui?.showToast?.(redactPaths(err?.message || `Could not ${nextArch ? 'archive' : 'restore'} swarm.`), { variant: 'err' });
      } finally {
        btn.disabled = false;
      }
      });
    });
    bindActivatedRows(list, 'data-cancel-stack', (row) => {
      const sk = row.dataset.cancelStack;
      if (!sk) return;
      toggleCancelStackExpanded(sk);
      renderSwarmSwitcherList();
    });
    bindActivatedRows(list, 'data-switch-swarm', (row) => selectSwarm(row.dataset.switchSwarm));
  }

  function renderSwarmBreadcrumb(sw) {
    ensureUiState();
    const v = view();
    const [bar, nav] = [qs('swarm-lineage-bar'), qs('swarm-breadcrumb')];
    if (!bar || !nav) return;
    const isChild = (sw?.lineage?.depth || 0) > 0 && Boolean(sw?.lineage?.parent_swarm_id);
    const hasKids = (sw?.lineage?.child_swarm_ids || []).length > 0;
    const canPrune = Boolean(sw && isChild && sw.status === 'active');
    hide('btn-prune-branch', !canPrune);
    hide('menu-swarm-prune', !canPrune);
    if (!sw || (!isChild && !hasKids)) {
      bar.classList.add('hidden');
      nav.innerHTML = '';
      return;
    }
    let chain = v.swarmTree ? buildTreePath(v.swarmTree, sw.swarm_id)?.map((n) => ({
      swarm_id: n.summary.swarm_id, title: n.summary.title || n.summary.swarm_id, depth: n.summary.depth || 0,
      parent_task_name: n.summary.parent_task_name || '', parent_member: n.lineage?.parent_member || '', budget_pct: n.budget_pct || 0,
    })) : null;
    if (!chain) {
      const byId = new Map(v.swarms.map((s) => [s.swarm_id, s]));
      const [rev, seen] = [[], new Set()];
      let cur = {
        swarm_id: sw.swarm_id, title: sw.title || sw.swarm_id, depth: sw.lineage?.depth || 0,
        parent_task_name: sw.lineage?.parent_task_name || '', parent_member: sw.lineage?.parent_member || '',
        budget_pct: 0, parent_swarm_id: sw.lineage?.parent_swarm_id || '',
      };
      while (cur && !seen.has(cur.swarm_id)) {
        seen.add(cur.swarm_id);
        rev.push(cur);
        const pid = cur.parent_swarm_id;
        if (!pid) break;
        const p = byId.get(pid);
        cur = {
          swarm_id: p?.swarm_id || pid, title: p?.title || p?.swarm_id || pid,
          depth: p ? (p.depth || 0) : Math.max(0, (cur.depth || 1) - 1),
          parent_task_name: p?.parent_task_name || '', parent_member: '', budget_pct: 0, parent_swarm_id: p?.parent_swarm_id || '',
        };
      }
      chain = rev.reverse();
    }
    bar.classList.remove('hidden');
    nav.innerHTML = chain.map((c, idx) => {
      const isLast = idx === chain.length - 1;
      const mp = [`d=${c.depth}`, c.budget_pct > 0 ? `${Math.round(c.budget_pct)}%` : ''].filter(Boolean);
      const lbl = idx === 0 ? trim(c.title || 'Root', 18)
        : (c.parent_member && c.parent_task_name && !isLast) ? `@${c.parent_member} (${c.parent_task_name})`
        : `${trim(c.title || c.swarm_id, 18)} [${mp.join(' · ')}]`;
      const el = isLast ? tag('span', 'crumb-current tnum', esc(lbl), 'aria-current="page"')
        : btnHtml('crumb-btn tnum', `data-crumb-swarm="${esc(c.swarm_id)}" title="Switch to ${esc(c.title)}"`, esc(lbl));
      return idx > 0 ? `<span class="crumb-sep" aria-hidden="true">›</span>${el}` : el;
    }).join('');
    nav.querySelectorAll('[data-crumb-swarm]').forEach((b) => b.addEventListener('click', () => selectSwarm(b.dataset.crumbSwarm)));
  }

  function promptPruneSwarm(swarmId, title, parentSwarmID) {
    if (!swarmId) return;
    N.ui.openConfirmDialog({
      title: 'Prune branch?',
      body: `Stops child swarm "${title || swarmId}", closes open tasks with incomplete_return `
        + '(preserving shared inherited verifiers in parent swarms), and wakes the parent task.',
      confirmLabel: 'Prune Branch', danger: true,
      onConfirm: async (dlg) => {
        await N.api.pruneSwarm(swarmId, { reason: 'pruned_from_ui', keepPartial: true });
        dlg.close();
        N.ui.showToast(`Pruned "${title || swarmId}".`, { variant: 'ok' });
        if (parentSwarmID && view().selectedSwarmId === swarmId) selectSwarm(parentSwarmID);
        else {
          const rid = view().swarmTreeRootId;
          if (hasStore() && rid) dispatch(N.actions.treeCleared(rid));
          else if (!hasStore()) S.swarmTreeKey = '';
          await refreshSwarmView();
        }
      },
    });
  }

  function renderSwarmHeaderV3Badges(sw) {
    initDom();
    const strip = qs('swarm-v3-badges');
    if (!strip) return;
    const hasSharded = sw?.goal_store_mode === 'sharded';
    const hasCons = Boolean(sw?.consensus_mode && sw.consensus_mode !== 'single');
    const hasThresh = Object.values(sw?.accords || {}).some((a) => a && (a.privacy === 'threshold_paillier' || (a.threshold_t || 0) > 0));
    const hasStream = Object.values(sw?.tasks || {}).some((t) => t?.streaming_root_digest);
    const hasV3 = Boolean(sw && ((sw.protocol_version || 0) >= 3 || hasSharded || hasCons || (sw.epoch_height || 0) > 0 || hasThresh || hasStream));
    strip.classList.toggle('hidden', !hasV3);
    if (!hasV3) {
      strip.innerHTML = '';
      return;
    }
    const b = [
      pill('pill-info', 'Nexum v3'),
      hasSharded && pill('pill-ok', 'sharded'),
      hasCons && pill('pill-info', `${sw.consensus_mode}${sw.epoch_height ? ` #${sw.epoch_height}` : ''}`),
      (hasThresh || (sw.threshold_t || 0) > 0) && pill('pill-sealed', sw.threshold_t ? `(${sw.threshold_t},${sw.threshold_n || '?'})` : 'threshold'),
      hasStream && pill('', 'streaming'),
    ].filter(Boolean);
    strip.innerHTML = b.join('');
  }

  function renderSwarmDetailsDrawer() {
    ensureUiState();
    const v = view();
    const drawer = qs('swarm-details-drawer');
    const sw = v.activeSwarm;
    if (!drawer) return;
    if (!v.swarmDetailsOpen || !sw) return drawer.classList.add('hidden');
    drawer.classList.remove('hidden');
    const strategy = sw.default_witness_strategy
      ? `${sw.default_witness_strategy}${sw.default_witness_count ? ` ×${sw.default_witness_count}` : ''}` : 'manual';
    const showV3 = (sw.protocol_version || 0) >= 3 || sw.goal_store_mode || (sw.consensus_mode && sw.consensus_mode !== 'single');
    const rows = [
      ['Status', formatStatusLabel(sw.status || 'active'), false], ['Policy', sw.permission_policy || 'yolo', true],
      ['Witnesses', strategy, true], ['Created', formatDateTime(sw.created_at), false],
      ['Goal ID', sw.nexum_goal_id || '—', true], ['Plan head', sw.nexum_plan_head || '—', true], ['Swarm ID', sw.swarm_id, true],
      ['Workspace', shortWorkspaceName((sw.workspace_uris || [])[0] || v.workspaceUris[0]), true],
      ...(showV3 ? [
        ['Protocol', `v${sw.protocol_version || 2}`, true], ['Goal store', sw.goal_store_mode || 'default', true],
        ['Consensus', `${sw.consensus_mode || 'single'}${sw.epoch_height ? ` (epoch #${sw.epoch_height})` : ''}`, true],
        sw.state_root && ['State root', sw.state_root, true],
      ].filter(Boolean) : []),
    ];
    drawer.innerHTML = tag('div', 'inspector-head', tag('span', 'inspector-title', 'Swarm details')
      + btnHtml('btn-ghost btn-icon', 'id="btn-close-swarm-details" aria-label="Close swarm details"', '✕'), 'style="margin-bottom:8px;"')
      + kvGrid(rows, '', 'margin-bottom:0;');
    qs('btn-close-swarm-details')?.addEventListener('click', () => {
      if (hasStore()) {
        dispatch(N.actions.uiUpdated({ swarmDetailsOpen: false }));
      } else {
        S.swarmDetailsOpen = false;
      }
      drawer.classList.add('hidden');
    });
  }

  function syncFreshnessPlacement(swarmActive) {
    const anchor = qs('freshness-anchor');
    const topbar = qs('app-topbar');
    const heroActions = qs('swarm-hero-actions');
    if (!anchor) return;
    if (swarmActive && heroActions) {
      if (anchor.parentNode !== heroActions) {
        insertBeforeFirstChild(heroActions, anchor, qs('swarm-peers-anchor'), qs('btn-swarm-peers'), qs('btn-swarm-peek-coord'), heroActions.firstChild);
      }
      topbar?.classList.add('hidden');
    } else if (topbar) {
      if (anchor.parentNode !== topbar) topbar.appendChild(anchor);
      topbar.classList.remove('hidden');
    }
  }

  function computeSubtabCountsView() {
    if (hasStore()) return N.selectors.selectSubtabCounts(storeState());
    const v = view();
    const sw = v.activeSwarm;
    if (!sw) return { board: 0, members: 0, proofs: 0, blackboard: 0 };
    const summary = v.swarms.find((s) => s.swarm_id === sw.swarm_id);
    const bbLoaded = v.bbSwarmId === sw.swarm_id;
    const bb = bbLoaded
      ? (v.bbEntries || []).length
      : Number(sw.blackboard_count ?? summary?.blackboard_count ?? 0);
    const rep = (v.proofSwarmId === sw.swarm_id) ? v.proofReport : null;
    let proofs = 0;
    if (rep && typeof rep === 'object') {
      proofs = Math.max(0, Number(rep.total_checked || 0), Array.isArray(rep.items) ? rep.items.length : 0);
    } else {
      for (const t of Object.values(sw.tasks || {})) {
        if (!t) continue;
        if (t.result != null) proofs += 1;
        if (t.lifecycle_receipt != null || /^(?:skipped|cancelled|superseded|bypassed)$/i.test(String(t.status || ''))) proofs += 1;
        if (t.streaming_root_digest || t.artifacts?.streaming_report?.digest) proofs += 1;
      }
      for (const ac of Object.values(sw.accords || {})) {
        if (ac && ac.phase && String(ac.phase).toLowerCase() !== 'open') proofs += 1;
      }
      if (sw.nexum_goal_id && sw.nexum_plan_head) proofs += 1;
    }
    return {
      board: Number(sw.board_seq || (v.boardEntries || []).length || 0),
      members: Object.keys(sw.members || {}).length,
      proofs,
      blackboard: Number.isFinite(bb) ? bb : 0,
    };
  }

  function renderSubtabBadges(countsOverride = null) {
    ensureUiState();
    const c = countsOverride || computeSubtabCountsView();
    if (qs('subtab-board-badge')) qs('subtab-board-badge').textContent = String(c.board ?? 0);
    if (qs('subtab-members-badge')) qs('subtab-members-badge').textContent = String(c.members ?? 0);
    if (qs('subtab-proofs-badge')) qs('subtab-proofs-badge').textContent = String(c.proofs ?? 0);
    if (qs('subtab-blackboard-badge')) qs('subtab-blackboard-badge').textContent = String(c.blackboard ?? 0);
  }

  function syncSegActiveDom(attr, dataKey, curVal) {
    document.querySelectorAll(`[${attr}]`).forEach((b) => {
      const active = b.dataset[dataKey] === curVal;
      b.classList.toggle('active', active);
      b.setAttribute('aria-pressed', String(active));
    });
  }

  function syncFilterControlsDom(vArg = null) {
    const v = vArg || view();
    syncSegActiveDom('data-ov-mode', 'ovMode', v.overviewMode || 'graph');
    syncSegActiveDom('data-board-kind', 'boardKind', v.boardKind || 'all');
    syncSegActiveDom('data-mem-state', 'memState', v.memberStateFilter || 'all');
    syncSegActiveDom('data-bb-kind', 'bbKind', v.bbKind || '');
    const syncInput = (id, val) => {
      const el = qs(id);
      if (el && document.activeElement !== el && el.value !== val) el.value = val;
    };
    syncInput('board-filter-text', v.boardFilterText || '');
    syncInput('mem-filter-text', v.memberFilterText || '');
    syncInput('bb-filter-text', v.bbFilterText || '');
  }

  function renderSwarmChrome() {
    ensureUiState();
    const v = view();
    const [loaded, sw] = [v.swarmsLoaded, v.activeSwarm];
    const has = Boolean(sw);
    syncFreshnessPlacement(loaded && has);
    hide('swarm-loading', loaded);
    hide('swarm-empty', !loaded || has);
    hide('swarm-workspace', !loaded || !has);
    hide('swarm-hero-header', !loaded || !has);
    hide('swarm-detached-bar', !(v.chatSwarmId && v.selectedSwarmId && v.selectedSwarmId !== v.chatSwarmId));
    if (!loaded || !has) {
      hide('swarm-blockers');
      hide('swarm-details-drawer');
      hideWorkspacePeersUI();
      renderSwarmBreadcrumb(null);
      renderSubtabBadges({ board: 0, members: 0, blackboard: 0 });
      return N.ui?.syncSheetBodyPadding?.();
    }
    renderSwarmBreadcrumb(sw);
    renderSwarmHeaderV3Badges(sw);
    const titleText = sw.title || sw.swarm_id;
    const multi = v.swarms.length > 1;
    const [plain, swBtn, swTxt] = [qs('swarm-title'), qs('btn-swarm-switcher'), qs('swarm-switcher-text')];
    if (plain && swBtn && swTxt) {
      plain.textContent = plain.title = swTxt.textContent = titleText;
      swBtn.title = `${titleText} — click to switch swarm`;
      swBtn.removeAttribute('aria-busy');
      plain.classList.toggle('hidden', multi);
      swBtn.classList.toggle('hidden', !multi);
    }
    const workingCount = Object.values(sw.members || {}).filter((m) => m.state === 'working').length;
    const pendingAttns = (sw.attention || []).filter((a) => a.pending).length;
    const prog = computeEffectiveProgress(sw);
    const hasFailed = prog.failed > 0;
    const hasBlocked = prog.blocked > 0;
    const hb = sw.status === 'completed' ? 'ok' : (sw.status === 'cancelled' || sw.status === 'pruned') ? 'cancelled'
      : hasFailed ? 'failed' : (pendingAttns > 0 || hasBlocked) ? 'blocked' : (workingCount > 0 || prog.runningOnly > 0) ? 'running' : 'waiting';
    if (qs('swarm-status-glyph')) {
      if (prog.effectiveTotal > 0 || prog.totalTasks > 0) {
        const ringTone = hasFailed ? 'err'
          : (pendingAttns > 0 || hasBlocked) ? 'warn'
          : (sw.status === 'completed' || (prog.effectiveTotal > 0 && prog.accepted >= prog.effectiveTotal)) ? 'ok'
          : (sw.status === 'cancelled' || sw.status === 'pruned' || prog.effectiveTotal === 0) ? 'muted'
          : 'info';
        const ringTitle = prog.effectiveTotal > 0
          ? `${prog.pct}% (${prog.accepted}/${prog.effectiveTotal}${prog.skipped > 0 ? ` · ${prog.skipped} skipped` : ''})`
          : `${prog.skipped} skipped`;
        qs('swarm-status-glyph').innerHTML = swarmProgressRingHtml(prog.pct, 28, ringTone, ringTitle);
      } else {
        qs('swarm-status-glyph').innerHTML = glyphHtml(glyphIdForBucket(hb), toneForBucket(hb), 14);
      }
    }
    hide('menu-swarm-finish', sw.status !== 'active');
    const coordConv = sw.coordinator_conversation_id;
    hide('btn-swarm-peek-coord', !coordConv || Boolean(N.api.isAuxView && coordConv === N.api.currentConvId()));
    renderWorkspacePeersChip();
    renderSubtabBadges();
    syncFilterControlsDom(v);
    if (v.swarmDetailsOpen) renderSwarmDetailsDrawer();
    else hide('swarm-details-drawer');
    renderBoardHeaderBar(sw);
    updateSwarmTabTitle();
  }

  function renderSwarm(force = true) {
    ensureUiState();
    renderSwarmChrome();
    const v = view();
    const sw = v.activeSwarm;
    if (!v.swarmsLoaded || !sw) return;
    renderSwarmBlockers(sw);
    for (const [sub, fn] of [
      ['subtab-overview', () => renderSwarmOverview(force)], ['subtab-board', renderSwarmBoard],
      ['subtab-members', renderSwarmMembers], ['subtab-proofs', renderSwarmProofs], ['subtab-blackboard', renderSwarmBlackboard],
    ]) if (isSubTabVisible(sub)) fn();
  }

  function normalizeQuestionEntries(rawList) {
    return rawList.filter((q) => q && typeof q === 'object').map((q) => ({
      question: String(q.question || '').trim() || 'Provide a response',
      isMultiSelect: Boolean(q.isMultiSelect || q.is_multi_select),
      options: Array.isArray(q.options) ? q.options.map((o, idx) => (typeof o === 'string'
        ? { id: o || `opt_${idx}`, text: o || `Option ${idx + 1}` }
        : {
            id: String(o?.id || String(o?.text || o?.label || `opt_${idx}`).trim()).trim(),
            text: String(o?.text || o?.label || o?.id || `Option ${idx + 1}`).trim(),
          })) : [],
    }));
  }

  function parseAttentionQuestions(ev) {
    if (Array.isArray(ev?.questions) && ev.questions.length) {
      const p = normalizeQuestionEntries(ev.questions);
      if (p.length) return p;
    }
    const raw = String(ev?.detail || '').trim();
    if (raw.startsWith('[')) {
      try {
        const arr = JSON.parse(raw);
        if (Array.isArray(arr) && arr.length) {
          const p = normalizeQuestionEntries(arr);
          if (p.length) return p;
        }
      } catch (_) {}
    }
    return [{ question: redactPaths(raw || ev?.summary || 'Provide a response'), isMultiSelect: false, options: [] }];
  }

  function ensureQuestionDraft(eventId, count) {
    const drafts = view().attentionDrafts || {};
    const ex = drafts[eventId];
    if (ex && typeof ex === 'object' && Array.isArray(ex.answers) && ex.answers.length === count) {
      const cloned = {
        step: Math.max(0, Math.min(count - 1, ex.step || 0)),
        error: ex.error || '',
        answers: ex.answers.map((a) => ({
          selected: Array.isArray(a?.selected) ? a.selected.slice() : [],
          otherChecked: Boolean(a?.otherChecked),
          writeIn: a?.writeIn || '',
          skipped: Boolean(a?.skipped),
        })),
      };
      if (!hasStore()) S.attentionDrafts[eventId] = cloned;
      return cloned;
    }
    const fresh = {
      step: 0, error: '', answers: Array.from({ length: count }, () => ({ selected: [], otherChecked: false, writeIn: '', skipped: false })),
    };
    if (hasStore()) dispatch(N.actions.attentionDraftSet(eventId, fresh));
    else S.attentionDrafts[eventId] = fresh;
    return fresh;
  }

  function saveQuestionDraft(eventId, draft) {
    if (hasStore()) {
      dispatch(N.actions.attentionDraftSet(eventId, {
        step: draft.step || 0,
        error: draft.error || '',
        answers: (draft.answers || []).map((a) => ({
          selected: Array.isArray(a?.selected) ? a.selected.slice() : [],
          otherChecked: Boolean(a?.otherChecked),
          writeIn: a?.writeIn || '',
          skipped: Boolean(a?.skipped),
        })),
      }));
    } else {
      S.attentionDrafts[eventId] = draft;
    }
  }

  const isQuestionAnswered = (a) => Boolean(a && (a.skipped || a.selected.length > 0 || (a.writeIn || '').trim() !== ''));

  function buildQuestionCardInner(ev, qsList, draft) {
    const [total, step] = [qsList.length, draft.step];
    const [q, ans] = [qsList[step], draft.answers[step]];
    const [isMulti, hasOpts, member] = [q.isMultiSelect, q.options.length > 0, ev.member_name || 'worker'];
    const pager = total > 1 ? `<div class="q-pager-meta tnum"><div class="q-dots" role="tablist" aria-label="Questions">`
      + qsList.map((_, i) => {
        const a = draft.answers[i];
        const cls = i === step ? 'is-current' : a.skipped ? 'is-skipped' : isQuestionAnswered(a) ? 'is-answered' : '';
        const w = a.skipped ? 'skipped' : isQuestionAnswered(a) ? 'answered' : 'unanswered';
        return btnHtml(`q-dot ${cls}`, `data-q-step="${i}" aria-label="Question ${i + 1} of ${total} (${w})" `
          + `aria-current="${i === step ? 'step' : 'false'}"`, '<span class="q-dot-pip" aria-hidden="true"></span>');
      }).join('') + `</div><span>${step + 1} of ${total}</span></div>` : '';
    const indMark = (sel) => (!sel ? '' : isMulti ? glyphHtml('g-ok', '', 10) : '<span class="q-ind-mark" aria-hidden="true"></span>');
    let bodyHtml;
    if (hasOpts) {
      const optBtn = (sel, attrs, num, txt, extra = '') => tag('div', 'q-opt-wrap',
        btnHtml(`q-opt${sel ? ' is-selected' : ''}`, `role="${isMulti ? 'checkbox' : 'radio'}" aria-checked="${sel}" ${attrs}`,
          `<span class="q-indicator ${isMulti ? 'check' : 'radio'}" aria-hidden="true">${indMark(sel)}</span>`
          + `<span class="q-num tnum">${num}</span><span class="q-opt-text">${txt}</span>`) + extra);
      const preset = q.options.map((o, idx) =>
        optBtn(ans.selected.includes(o.id), `data-q-opt="${esc(o.id)}"`, idx + 1, esc(redactPaths(o.text)))).join('');
      const otherBox = ans.otherChecked
        ? `<div class="q-other-box"><input type="text" class="q-other-input" data-attn-input="${esc(ev.id)}:${step}" `
          + `aria-label="Custom response for question ${step + 1}" placeholder="Type your response…" value="${esc(ans.writeIn)}"></div>` : '';
      bodyHtml = tag('div', 'q-list', preset + optBtn(Boolean(ans.otherChecked), 'data-q-other="1"', q.options.length + 1, 'Other', otherBox),
        `role="${isMulti ? 'group' : 'radiogroup'}" aria-label="${esc(q.question)}"`);
    } else {
      bodyHtml = `<input type="text" class="q-free-input" data-attn-input="${esc(ev.id)}:${step}" `
        + `aria-label="${esc(q.question)}" placeholder="Reply to @${esc(member)}…" value="${esc(ans.writeIn)}">`;
    }
    const backBtn = total > 1 && step > 0 ? btnHtml('btn-secondary btn-sm', 'data-q-prev="1"', '← Back') : '';
    const nextBtn = step === total - 1
      ? btnHtml('btn-primary btn-sm', 'data-q-submit="1"', total > 1 ? 'Submit answers' : 'Send answer')
      : btnHtml('btn-primary btn-sm', 'data-q-next="1"', 'Next →');
    const errCls = `blocker-validation${draft.error ? '' : ' hidden'}`;
    return `<div class="blocker-head"><span class="blocker-head-main">${glyphHtml('g-warn', 'tone-warn', 14)}`
      + `<span>@${esc(member)} needs ${total > 1 ? 'input' : 'an answer'}</span></span>${pager}</div>`
      + `<fieldset class="q-fieldset"><legend class="q-prompt">${esc(redactPaths(q.question))}</legend>`
      + `${hasOpts && isMulti ? '<span class="q-hint">Select all that apply</span>' : ''}`
      + `${ans.skipped ? '<span class="q-hint">Marked skipped</span>' : ''}${bodyHtml}</fieldset>`
      + `<div class="${errCls}" data-attn-err="${esc(ev.id)}" role="alert">${esc(draft.error || '')}</div>`
      + `<div class="q-foot">${btnHtml('btn-ghost btn-sm', 'data-q-skip="1"', 'Skip')}<div class="q-foot-nav">${backBtn}${nextBtn}</div></div>`;
  }

  function mountQuestionCard(card, ev, focusSelector = '') {
    const qsList = parseAttentionQuestions(ev);
    const draft = ensureQuestionDraft(ev.id, qsList.length);
    card.innerHTML = buildQuestionCardInner(ev, qsList, draft);
    const [q, ans] = [qsList[draft.step], draft.answers[draft.step]];
    const redraw = (focus = '') => {
      draft.error = '';
      saveQuestionDraft(ev.id, draft);
      mountQuestionCard(card, ev, focus);
    };
    const setStep = (s) => {
      draft.step = s;
      redraw();
    };
    delegateClick(card, [
      ['[data-q-step]', (el) => setStep(Number(el.dataset.qStep))],
      ['[data-q-prev]', () => setStep(Math.max(0, draft.step - 1))],
      ['[data-q-next]', () => setStep(Math.min(qsList.length - 1, draft.step + 1))],
      ['[data-q-opt]', (el) => {
        const id = el.dataset.qOpt;
        if (q.isMultiSelect) {
          const i = ans.selected.indexOf(id);
          if (i >= 0) ans.selected.splice(i, 1);
          else ans.selected.push(id);
        } else {
          Object.assign(ans, { selected: [id], otherChecked: false, writeIn: '' });
        }
        ans.skipped = false;
        redraw(`[data-q-opt="${CSS.escape(id)}"]`);
      }],
      ['[data-q-other]', () => {
        ans.otherChecked = q.isMultiSelect ? !ans.otherChecked : true;
        if (q.isMultiSelect && !ans.otherChecked) ans.writeIn = '';
        if (!q.isMultiSelect) ans.selected = [];
        ans.skipped = false;
        redraw(ans.otherChecked ? '.q-other-input' : '[data-q-other]');
      }],
      ['[data-q-skip]', () => {
        Object.assign(ans, { selected: [], otherChecked: false, writeIn: '', skipped: true });
        if (draft.step < qsList.length - 1) return setStep(draft.step + 1);
        const miss = draft.answers.findIndex((a) => !isQuestionAnswered(a));
        if (miss >= 0) {
          draft.step = miss;
          draft.error = 'Answer or skip this question before submitting.';
          saveQuestionDraft(ev.id, draft);
          return mountQuestionCard(card, ev);
        }
        submitQuestionCard(card, ev, qsList, draft, card.querySelector('[data-q-submit]'));
      }],
      ['[data-q-submit]', (el) => submitQuestionCard(card, ev, qsList, draft, el)],
    ]);
    const inp = card.querySelector('.q-other-input, .q-free-input');
    if (inp) {
      inp.addEventListener('input', () => {
        ans.writeIn = inp.value;
        ans.skipped = false;
        draft.error = '';
        saveQuestionDraft(ev.id, draft);
        card.querySelector(`[data-attn-err="${CSS.escape(ev.id)}"]`)?.classList.add('hidden');
      });
      inp.addEventListener('keydown', (e) => {
        if (e.key !== 'Enter' || e.shiftKey) return;
        e.preventDefault();
        if (draft.step < qsList.length - 1) {
          draft.step += 1;
          saveQuestionDraft(ev.id, draft);
          redraw('.q-other-input, .q-free-input, .q-opt');
        } else submitQuestionCard(card, ev, qsList, draft, card.querySelector('[data-q-submit]'));
      });
    }
    card.onkeydown = (e) => {
      if (e.ctrlKey || e.metaKey || e.altKey || e.target.closest('input, textarea') || !q.options.length || e.key < '1' || e.key > '9') return;
      const idx = Number(e.key) - 1;
      const sel = idx < q.options.length ? `[data-q-opt="${CSS.escape(q.options[idx].id)}"]`
        : idx === q.options.length ? '[data-q-other]' : '';
      if (!sel) return;
      e.preventDefault();
      card.querySelector(sel)?.click();
    };
    if (focusSelector) card.querySelector(focusSelector)?.focus();
  }

  function submitQuestionCard(card, ev, qsList, draft, triggerBtn) {
    const missing = draft.answers.findIndex((a) => !isQuestionAnswered(a));
    if (missing >= 0) {
      draft.step = missing;
      draft.error = qsList.length > 1 ? 'Answer or skip this question before submitting.'
        : (qsList[0].options.length ? 'Choose an option, type a response, or click Skip.' : 'Enter a response or click Skip.');
      saveQuestionDraft(ev.id, draft);
      return mountQuestionCard(card, ev, '.q-other-input, .q-free-input');
    }
    const answers = draft.answers.map((a, i) => ({
      question_index: i, selected_option_ids: a.skipped ? [] : a.selected.slice(),
      write_in_response: a.skipped ? '' : (a.writeIn || '').trim(), skipped: Boolean(a.skipped),
    }));
    resolveAttention(ev.id, { allow: true, answers }, triggerBtn, qsList.length > 1 ? 'Answers sent.' : 'Answer sent.');
  }

  function escalationHeading(ev) {
    const kind = String(ev?.kind || '');
    if (kind === 'accord_deadlocked') return 'Accord deadlocked';
    if (kind === 'rework_exhausted') return ev.member_name ? `Rework limit reached · @${ev.member_name}` : 'Rework limit reached';
    return ev.member_name ? `Attention needed · @${ev.member_name}` : 'Swarm attention needed';
  }

  const blockerShell = (heading, summary, detail, controlsHtml) =>
    `<div class="blocker-head"><span class="blocker-head-main">${glyphHtml('g-warn', 'tone-warn', 14)}`
    + `<span>${esc(heading)}</span></span></div>`
    + `<div class="blocker-detail">${esc(redactPaths(summary))}${detail ? esc(`\n${redactPaths(detail)}`) : ''}</div>`
    + `<div class="blocker-controls">${controlsHtml}</div>`;

  function mountEscalationCard(card, ev, isActive) {
    const draftText = typeof S.attentionDrafts[ev.id] === 'string' ? S.attentionDrafts[ev.id] : '';
    const controlsHtml = isActive
      ? `<input type="text" data-attn-input="${esc(ev.id)}" placeholder="Optional guidance for @coordinator…" `
        + 'aria-label="Optional guidance for coordinator">'
        + btnHtml('btn-secondary btn-sm', `data-attn-guide="${esc(ev.id)}"${draftText.trim() ? '' : ' disabled'}`, 'Send guidance')
        + btnHtml('btn-ghost btn-sm', `data-attn-dismiss="${esc(ev.id)}"`, 'Dismiss')
      : btnHtml('btn-secondary btn-sm', `data-attn-dismiss="${esc(ev.id)}"`, 'Dismiss');
    card.innerHTML = blockerShell(escalationHeading(ev), ev.summary, ev.detail, controlsHtml);
    const [inp, guideBtn] = [card.querySelector('[data-attn-input]'), card.querySelector('[data-attn-guide]')];
    const sendGuide = (btn) => {
      if (inp?.value.trim()) resolveAttention(ev.id, { allow: true, answer: inp.value.trim() }, btn, 'Guidance sent to @coordinator.');
    };
    if (inp) {
      inp.value = draftText;
      inp.addEventListener('input', () => {
        S.attentionDrafts[ev.id] = inp.value;
        if (guideBtn) guideBtn.disabled = !inp.value.trim();
      });
      inp.addEventListener('keydown', (e) => {
        if (e.key === 'Enter' && !e.shiftKey && inp.value.trim()) {
          e.preventDefault();
          sendGuide(guideBtn || inp);
        }
      });
    }
    guideBtn?.addEventListener('click', (e) => sendGuide(e.currentTarget));
    card.querySelector('[data-attn-dismiss]')?.addEventListener('click', (e) =>
      resolveAttention(ev.id, { allow: true, answer: '' }, e.currentTarget, 'Notice dismissed.')
    );
  }

  function blockerContentSig(sw) {
    if (!sw) return '';
    const pending = (sw.attention || []).filter((a) => Boolean(a.pending));
    if (!pending.length) return '';
    return `${sw.swarm_id || ''}|${sw.status || ''}|` + pending.map(
      (ev) => `${ev.id}:${ev.kind}:${ev.summary}:${ev.detail || ''}:${JSON.stringify(ev.questions || [])}`
    ).join('|');
  }

  function renderSwarmBlockers(sw) {
    ensureUiState();
    const region = qs('swarm-blockers');
    if (!region) return;
    const pending = (sw?.attention || []).filter((a) => Boolean(a.pending));
    if (!hasStore()) {
      const ids = new Set(pending.map((ev) => ev.id));
      for (const k of Object.keys(S.attentionDrafts || {})) if (!ids.has(k)) delete S.attentionDrafts[k];
    }
    if (!pending.length) {
      domKeyCache?.delete(region);
      region.classList.add('hidden');
      region.innerHTML = '';
      return;
    }
    region.classList.remove('hidden');
    const sig = blockerContentSig(sw);
    if (sameDomKey(region, 'blockers', sig)) return;
    const activeEl = document.activeElement;
    const [prevFocus, ps, pe] = [activeEl?.dataset?.attnInput || null, activeEl?.selectionStart, activeEl?.selectionEnd];
    region.innerHTML = '';
    for (const ev of pending) {
      const card = document.createElement('div');
      card.className = 'blocker-card';
      card.dataset.attnId = ev.id;
      const kind = String(ev.kind || '');
      const isPerm = kind === 'pending_permission';
      if (kind === 'pending_question' || kind.includes('question')) mountQuestionCard(card, ev);
      else if (isPerm) {
        card.innerHTML = blockerShell(
          `@${ev.member_name || 'worker'} needs permission`, ev.summary, ev.detail,
          btnHtml('btn-ok-soft btn-sm', `data-attn-allow="${esc(ev.id)}"`, 'Allow')
            + btnHtml('btn-danger-soft btn-sm', `data-attn-deny="${esc(ev.id)}"`, 'Deny')
        );
        delegateClick(card, [
          ['[data-attn-allow]', (el) => resolveAttention(ev.id, { allow: true, answer: '' }, el, 'Permission granted.')],
          ['[data-attn-deny]', (el) => resolveAttention(ev.id, { allow: false, answer: '' }, el, 'Permission denied.')],
        ]);
      } else mountEscalationCard(card, ev, sw.status === 'active');
      region.appendChild(card);
    }
    if (prevFocus) {
      const r = region.querySelector(`[data-attn-input="${CSS.escape(prevFocus)}"]`);
      if (r) {
        r.focus();
        if (typeof ps === 'number' && typeof pe === 'number') try { r.setSelectionRange(ps, pe); } catch (_) {}
      }
    }
  }

  async function resolveAttention(eventId, payload, triggerBtn, okMessage) {
    const sw = view().activeSwarm;
    if (!sw) return;
    const card = triggerBtn?.closest('.blocker-card');
    const controls = card ? Array.from(card.querySelectorAll('button, input')) : [];
    const prevDis = new Map(controls.map((el) => [el, el.disabled]));
    const isBtn = triggerBtn?.tagName === 'BUTTON';
    const prevLbl = isBtn ? triggerBtn.textContent : null;
    for (const el of controls) el.disabled = true;
    if (isBtn) triggerBtn.textContent = 'Sending…';
    try {
      await N.api.fetch(`/api/swarms/${encodeURIComponent(sw.swarm_id)}/attention/${encodeURIComponent(eventId)}`, {
        method: 'POST', body: JSON.stringify(payload),
      });
      if (hasStore()) dispatch(N.actions.attentionDraftDeleted(eventId));
      else delete S.attentionDrafts[eventId];
      domKeyCache?.delete(qs('swarm-blockers'));
      N.ui.showToast(okMessage || 'Submitted.', { variant: 'ok' });
      await refreshSwarmView();
    } catch (err) {
      for (const el of controls) el.disabled = Boolean(prevDis.get(el));
      if (isBtn && prevLbl) triggerBtn.textContent = prevLbl;
      N.ui.showToast(`Could not resolve request: ${redactPaths(err.message)}`, { variant: 'err' });
    }
  }

  function syncGoalCaption(sw) {
    const v = view();
    const [nBtn, wBtn, exp] = [qs('sw-ov-goal'), qs('sw-ov-goal-wide'), qs('sw-ov-goal-expanded')];
    const [goal, cons] = [(sw?.goal_purpose || '').trim(), (sw?.constraints || '').trim()];
    if (!goal && !cons) {
      [nBtn, wBtn, exp].forEach((el) => el?.classList.add('hidden'));
      return;
    }
    const text = goal || `Constraints: ${cons}`;
    if (nBtn) {
      nBtn.textContent = text;
      nBtn.classList.remove('hidden');
      nBtn.classList.add('has-inline-mirror');
      nBtn.setAttribute('aria-expanded', String(v.goalExpanded));
    }
    if (wBtn) {
      wBtn.textContent = `— ${text}`;
      wBtn.title = text;
      wBtn.classList.remove('hidden');
      wBtn.setAttribute('aria-expanded', String(v.goalExpanded));
    }
    if (exp) {
      exp.classList.toggle('hidden', !v.goalExpanded);
      if (v.goalExpanded) {
        exp.innerHTML = `${goal ? `<div>${esc(goal)}</div>` : ''}${cons ? `<div class="goal-constraints">Constraints: ${esc(cons)}</div>` : ''}`;
      }
    }
  }

  function filteredSwarmItems(sw) {
    const pendingSet = pendingMembersSet(sw);
    const lineage = computeSwarmLineage(sw);
    const tasks = (sw.task_order || []).map((n) => sw.tasks?.[n]).filter(Boolean);
    const accords = (sw.accord_order || []).map((id) => sw.accords?.[id]).filter(Boolean);
    return { tasks, accords, allTasks: tasks, allAccords: accords, pendingSet, lineage };
  }

  const BOARD_ACRONYMS = new Set([
    'ui', 'sse', 'mcp', 'api', 'db', 'wal', 'pr', 'cl', 'v2', 'v3', 'dag', 'rtt', 'ls',
    'bft', 'vfs', 'sod', 'rpc', 'cpu', 'gpu', 'io', 'html', 'css', 'js', 'sql', 'id', 'url', 'e2e', 'qa', 'cli',
  ]);
  function humanizeTaskTitle(raw) {
    const s = String(raw || '').trim();
    if (!s) return '';
    const stripped = s.replace(/^[a-z]\d+[a-z]?[_\-\s]+/i, '');
    const base = stripped.length >= 3 ? stripped : s;
    return base.split(/[_\-\s]+/).filter(Boolean).map((w) => {
      const lo = w.toLowerCase();
      if (lo === 'sod') return 'SoD';
      if (lo === 'sqlite') return 'SQLite';
      if (lo === 'lsclient') return 'LSClient';
      if (BOARD_ACRONYMS.has(lo)) return lo.toUpperCase();
      return w.charAt(0).toUpperCase() + w.slice(1);
    }).join(' ');
  }

  const RING_TONE_COLORS = {
    ok: '#22c55e', info: '#4f8cff', warn: '#f59e0b', err: '#ef4444', muted: 'var(--ink-muted)',
  };
  function swarmProgressRingHtml(pct, size = 26, tone = 'ok', titleOverride = '') {
    const clamped = Math.max(0, Math.min(100, Number(pct) || 0));
    const strokeColor = RING_TONE_COLORS[tone] || RING_TONE_COLORS.ok;
    const c = size / 2, sw = size <= 20 ? 2.2 : 2.6, r = c - sw - 0.8, circ = 2 * Math.PI * r, off = circ * (1 - clamped / 100);
    return `<span class="swarm-progress-ring" title="${esc(titleOverride || `${clamped}% accepted`)}"><svg width="${size}" height="${size}" viewBox="0 0 ${size} ${size}" aria-hidden="true">`
      + `<circle cx="${c}" cy="${c}" r="${r}" fill="none" stroke="color-mix(in srgb, var(--ink-fg) 16%, transparent)" stroke-width="${sw}"></circle>`
      + `<circle cx="${c}" cy="${c}" r="${r}" fill="none" stroke="${strokeColor}" stroke-width="${sw}" stroke-linecap="round"`
      + ` stroke-dasharray="${circ.toFixed(1)}" stroke-dashoffset="${off.toFixed(1)}" transform="rotate(-90 ${c} ${c})"></circle></svg></span>`;
  }

  function stripeClassForBucket(b, opts = {}) {
    if (opts.sealed && (b === 'waiting' || b === 'ok' || b === 'running')) return 'stripe-sealed';
    if (b === 'ok') return 'stripe-ok';
    if (b === 'running' || b === 'waiting') return 'stripe-active';
    if (b === 'blocked' || b === 'warn') return 'stripe-warn';
    if (b === 'failed' || b === 'err') return 'stripe-err';
    return 'stripe-muted';
  }
  const hMetricsHtml = (items) => {
    const clean = (items || []).filter(Boolean);
    return clean.length ? `<div class="h-metrics tnum">${clean.join('')}</div>` : '';
  };
  const shortHexEdge = (raw) => {
    const s = String(raw || '').trim();
    return s.length > 10 ? `${s.slice(0, 4)}…${s.slice(-4)}` : s;
  };
  function memberModelBadgeHtml(member) {
    const badge = member ? resolveModelBadge(member, view().models) : null;
    if (!badge || (!badge.fullLabel && !badge.text)) {
      return '<span class="el-badge is-text" data-model-tone="3p" aria-hidden="true">?</span>';
    }
    const pack = badge.pack || 'elements';
    const tone = badge.tone || '3p';
    const tip = badge.fullLabel ? `Model: ${badge.fullLabel}` : String(badge.text || '');
    if (pack === 'physics' && badge.kind !== 'pill' && badge.key) {
      const gyroKey = (badge.key === 'flash-next' && tone === 'lite') ? 'flash-lite' : badge.key;
      const seed = String(member?.name || member?.conversation_id || '').trim();
      return `<span class="el-badge is-gyro" data-model-tone="${esc(tone)}" title="${esc(tip)}" aria-hidden="true">`
        + `<canvas class="gyro-atom-canvas" data-gyro-el="${esc(gyroKey)}" data-gyro-size="24"${seed ? ` data-gyro-seed="${esc(seed)}"` : ''} width="48" height="48"></canvas></span>`;
    }
    const sym = (pack === 'text' || !badge.symbol)
      ? trim(badge.text || shortModelLabel(badge.fullLabel) || '3P', 4)
      : badge.symbol;
    const cls = (pack === 'text' || sym.length > 2) ? 'el-badge is-text' : 'el-badge';
    return `<span class="${cls}" data-model-tone="${esc(tone)}" title="${esc(tip)}" aria-hidden="true">${esc(sym)}</span>`;
  }

  function stepSegClassForBucket(b) {
    if (b === 'ok') return 'is-ok';
    if (b === 'running' || b === 'waiting') return 'is-work';
    if (b === 'blocked') return 'is-issue';
    if (b === 'failed') return 'is-failed';
    if (b === 'skipped' || b === 'cancelled' || b === 'superseded' || b === 'bypassed') return 'is-skipped';
    return 'is-wait';
  }
  function buildStepBarInnerHtml(stCls, style, idx) {
    const d = ((idx % 4) * 0.28).toFixed(2);
    if ((style === 'studio' || style === 'breakout') && stCls === 'is-work') {
      return `<span class="ps-ball" style="animation-delay:${d}s;"></span>`;
    }
    if (style === 'pulse') {
      if (stCls === 'is-work') return `<span class="ps-orb" style="animation-delay:${d}s;"></span>`;
      if (stCls === 'is-issue' || stCls === 'is-failed') return '<span class="ps-pip"></span><span class="ps-pip"></span>';
    } else if (style === 'equalizer') {
      return `<span class="ps-eq-p3" style="animation-delay:${d}s;"></span><span class="ps-eq-p2" style="animation-delay:${d}s;"></span><span class="ps-eq-p1"></span>`;
    } else if (style === 'charge' && stCls === 'is-work') {
      return `<span class="ps-chg-1" style="animation-delay:${d}s;"></span><span class="ps-chg-2" style="animation-delay:${d}s;"></span><span class="ps-chg-3" style="animation-delay:${d}s;"></span>`;
    }
    return '';
  }

  function activeWorkspaceReport(v = view()) {
    return v.wsActiveReport || resolveActiveWorkspaceReport(v.activeSwarm, v.wsWorkspaces) || (v.wsWorkspaces || [])[0] || null;
  }

  function activeWorkspaceKey(v = view()) {
    const rep = activeWorkspaceReport(v);
    if (rep?.ws_key) return rep.ws_key;
    const raw = (v.activeSwarm?.workspace_uris || [])[0] || v.workspaceUris?.[0] || '';
    return normalizeWsKey(raw) || v.wsGraphWsKey || '';
  }

  function activeWorkspaceSwarmCount(v = view()) {
    const rep = activeWorkspaceReport(v);
    const ids = new Set();
    if (rep) {
      for (const ps of (rep.swarms || [])) {
        if (ps?.swarm_id && (!ps.status || ps.status === 'active')) ids.add(ps.swarm_id);
      }
    } else if (Array.isArray(v.wsGraph?.swarms) && v.wsGraph.swarms.length) {
      for (const gs of v.wsGraph.swarms) {
        if (gs?.swarm_id && (!gs.status || gs.status === 'active')) ids.add(gs.swarm_id);
      }
    } else {
      for (const sw of (v.swarms || [])) {
        if (sw?.swarm_id && sw.status === 'active' && !sw.archived) ids.add(sw.swarm_id);
      }
    }
    if (v.activeSwarm?.swarm_id && v.activeSwarm.status === 'active') ids.add(v.activeSwarm.swarm_id);
    return ids.size;
  }

  function buildFallbackWorkspaceGraph(v = view()) {
    const rep = activeWorkspaceReport(v);
    const wsKey = activeWorkspaceKey(v);
    const byId = new Map();
    const sumById = new Map((v.swarms || []).map((s) => [s?.swarm_id, s]));
    const activeSw = v.activeSwarm;
    const upsertSwarm = (raw) => {
      if (!raw?.swarm_id) return;
      const sum = sumById.get(raw.swarm_id) || {};
      const det = activeSw?.swarm_id === raw.swarm_id ? activeSw : null;
      const prog = det ? computeEffectiveProgress(det) : null;
      const tasksObj = det?.tasks || {};
      const taskOrder = det?.task_order?.length ? det.task_order : Object.keys(tasksObj);
      const nodes = det ? taskOrder.map((name) => {
        const t = tasksObj[name];
        return {
          name, label: humanizeTaskTitle(name), status: t?.status || 'pending',
          assignee: t?.assignee || '', host: t?.host || '', wave: 0,
          depends_on: taskUpstreamDeps(t, tasksObj), generation: t?.generation || 1,
          owned_paths: Array.isArray(t?.owned_paths) ? t.owned_paths : [],
        };
      }) : [];
      const edges = [];
      for (const n of nodes) for (const dep of n.depends_on) edges.push({ from: dep, to: n.name });
      const totalTasks = prog ? prog.effectiveTotal : Number(raw.total_tasks ?? sum.effective_task_count ?? sum.task_count ?? 0);
      const doneTasks = prog ? prog.accepted : Number(raw.done_tasks ?? sum.accepted_tasks ?? 0);
      const totalAgents = det ? Object.keys(det.members || {}).length : Number(raw.total_agents ?? sum.member_count ?? raw.active_members ?? 0);
      const activeAgents = det
        ? Object.values(det.members || {}).filter((m) => m && m.state !== 'killed').length
        : Number(raw.active_agents ?? raw.active_members ?? sum.active_agent_count ?? 0);
      byId.set(raw.swarm_id, {
        swarm_id: raw.swarm_id,
        parent_swarm_id: raw.parent_swarm_id || sum.parent_swarm_id || det?.lineage?.parent_swarm_id || '',
        title: raw.title || sum.title || det?.title || raw.swarm_id,
        goal: raw.goal || det?.goal_purpose || sum.goal_purpose || '',
        status: raw.status || det?.status || sum.status || 'active',
        branch: raw.branch || '',
        isolated_worktree: Boolean(raw.isolated_worktree),
        active_agents: activeAgents,
        total_agents: totalAgents,
        effective_pct: totalTasks > 0 ? Math.min(100, Math.round((doneTasks / totalTasks) * 100)) : ((raw.status || sum.status) === 'completed' ? 100 : 0),
        done_tasks: doneTasks,
        total_tasks: totalTasks,
        total_tokens: Number(raw.total_tokens ?? sum.total_tokens ?? 0),
        dominant_model: raw.dominant_model || sum.dominant_model || '',
        element_key: raw.element_key || sum.element_key || '',
        nodes,
        edges,
      });
    };
    for (const ps of (rep?.swarms || [])) upsertSwarm(ps);
    if (!byId.size) for (const s of (v.swarms || [])) if (s?.status === 'active' && !s.archived) upsertSwarm(s);
    if (activeSw?.swarm_id) upsertSwarm(activeSw);
    const swarms = Array.from(byId.values());
    const swarmSet = new Set(swarms.map((s) => s.swarm_id));
    const links = swarms.filter((s) => s.parent_swarm_id && swarmSet.has(s.parent_swarm_id))
      .map((s) => ({ from: s.parent_swarm_id, to: s.swarm_id, kind: 'lineage' }));
    const overlaps = (Array.isArray(rep?.overlaps) ? rep.overlaps : [])
      .map((o) => ({ path: o.path || '', owners: Array.isArray(o.owners) ? o.owners : [], seq: Number(o.seq || 0), body: o.body || '' }));
    if (!overlaps.length) {
      for (const ev of (v.wsEvents || [])) {
        if ((ev?.kind === 'overlap' || ev?.kind === 'overlap_notice') && (ev.paths?.length || ev.body)) {
          overlaps.push({ path: ev.paths?.[0] || '', owners: [ev.from_session, ev.to_session].filter(Boolean), seq: Number(ev.seq || 0), body: ev.body || '' });
        }
      }
    }
    return {
      ws_key: wsKey,
      repo_name: rep?.repo_name || (wsKey ? shortWorkspaceName(wsKey) : 'Workspace'),
      branch: rep?.branch || '',
      dirty_unmerged: Boolean(rep?.dirty_unmerged),
      bus_seq: Number(rep?.bus_seq || 0),
      swarms,
      solos: Array.isArray(rep?.solos) ? rep.solos : [],
      remotes: Array.isArray(rep?.remotes) ? rep.remotes : [],
      links,
      overlaps,
    };
  }

  function setWsGraphFocus(focusId) {
    ensureUiState();
    const next = String(focusId || '').trim();
    if (hasStore() && typeof N.actions?.wsGraphFocusSet === 'function') dispatch(N.actions.wsGraphFocusSet(next));
    else S.wsGraphFocus = next;
    if (!isStoreSubscribed() && isSubTabVisible('subtab-overview')) renderSwarmOverview(true);
  }

  function setWsGraphLayout(layout, opts = {}) {
    ensureUiState();
    const next = String(layout || '').toLowerCase() === 'metro' ? 'metro' : 'portals';
    if (hasStore() && typeof N.actions?.wsGraphLayoutSet === 'function') dispatch(N.actions.wsGraphLayoutSet(next, opts));
    else S.wsGraphLayout = next;
    syncOverviewBoardControls();
    if (!isStoreSubscribed() && isSubTabVisible('subtab-overview')) renderSwarmOverview(true);
  }

  function openWorkspacePeersFromGraph() {
    ensureUiState();
    const v = view();
    if (!v.activeSwarm || v.activeSwarm.status !== 'active') return;
    N.ui?.closeAllPopovers?.('swarm-peers-drawer');
    if (hasStore()) dispatch(N.actions.workspacePeersOpenSet(true));
    else S.wsPeersOpen = true;
    renderWorkspacePeersChip();
    renderWorkspacePeersDrawer(true);
    refreshWorkspacePeers(true);
  }

  function diveIntoSwarmFromWorkspaceGraph(swarmId) {
    if (!swarmId) return;
    ensureUiState();
    if (hasStore()) {
      if (typeof N.actions?.graphScopeSet === 'function') dispatch(N.actions.graphScopeSet('swarm'));
      if (view().wsGraphFocus && typeof N.actions?.wsGraphFocusSet === 'function') dispatch(N.actions.wsGraphFocusSet(''));
    } else {
      S.graphScope = 'swarm';
      S.wsGraphFocus = '';
    }
    selectSwarm(swarmId);
    if (!isStoreSubscribed()) renderSwarmOverview(true);
  }

  function renderWorkspaceGraphCanvas(v = view()) {
    const box = qs('workspace-graph-box');
    if (!box || typeof N.wsGraph?.render !== 'function') return null;
    const data = (v.wsGraph && typeof v.wsGraph === 'object') ? v.wsGraph : buildFallbackWorkspaceGraph(v);
    const layout = v.wsGraphLayout === 'metro' ? 'metro' : 'portals';
    const focusId = v.wsGraphFocus || '';
    const prevKey = box.dataset?.wsRenderedKey || '';
    const nextKey = `${data.ws_key || ''}|${layout}|${v.wsGraphAt || 0}|${(data.swarms || []).length}`;
    const preserveView = prevKey === nextKey && Boolean(v.wsGraphAt);
    if (box.dataset) box.dataset.wsRenderedKey = nextKey;
    return N.wsGraph.render(box, data, {
      layout,
      focusId,
      preserveView,
      onDiveSwarm: (swarmId) => diveIntoSwarmFromWorkspaceGraph(swarmId),
      onFocusChange: (nextFocus) => setWsGraphFocus(nextFocus),
      onSelectSolo: (solo) => {
        if (solo?.conv_id) N.api?.openConversation?.(solo.conv_id);
      },
      onSelectRemote: () => openWorkspacePeersFromGraph(),
    });
  }

  async function refreshWorkspaceGraph(force = false) {
    ensureUiState();
    clearTimeout(wsGraphTimer);
    wsGraphTimer = null;
    const v0 = view();
    const wsKey = activeWorkspaceKey(v0);
    if (!force && v0.wsGraphLoading) return v0.wsGraph || null;
    if (!force && v0.wsGraph && v0.wsGraphWsKey === wsKey && v0.wsGraphAt && (Date.now() - v0.wsGraphAt) < 800) {
      return v0.wsGraph;
    }
    const reqId = ++wsGraphReqSeq;
    if (typeof N.api?.getWorkspaceGraph !== 'function') {
      const fb = buildFallbackWorkspaceGraph(v0);
      if (hasStore() && typeof N.actions?.workspaceGraphLoaded === 'function') {
        dispatch(N.actions.workspaceGraphLoaded(wsKey || fb.ws_key, fb, { graphAt: Date.now() }));
      } else {
        Object.assign(S, { wsGraph: fb, wsGraphWsKey: wsKey || fb.ws_key, wsGraphAt: Date.now(), wsGraphLoading: false, wsGraphError: '' });
      }
      if (!isStoreSubscribed() && view().graphScope === 'workspace' && isSubTabVisible('subtab-overview')) renderWorkspaceGraphCanvas(view());
      return fb;
    }
    if (hasStore() && typeof N.actions?.workspaceGraphLoading === 'function') {
      dispatch(N.actions.workspaceGraphLoading(wsKey, true));
    } else {
      Object.assign(S, { wsGraphWsKey: wsKey, wsGraphLoading: true, wsGraphError: '' });
    }
    try {
      const resp = await N.api.getWorkspaceGraph(wsKey);
      if (reqId !== wsGraphReqSeq) return view().wsGraph || null;
      const curView = view();
      const graph = (resp && typeof resp === 'object') ? resp : buildFallbackWorkspaceGraph(curView);
      const resolvedKey = graph.ws_key || wsKey || '';
      if (hasStore() && typeof N.actions?.workspaceGraphLoaded === 'function') {
        dispatch(N.actions.workspaceGraphLoaded(resolvedKey, graph, { graphAt: Date.now() }));
      } else {
        Object.assign(S, { wsGraph: graph, wsGraphWsKey: resolvedKey, wsGraphAt: Date.now(), wsGraphLoading: false, wsGraphError: '' });
      }
      if (!isStoreSubscribed() && view().graphScope === 'workspace' && isSubTabVisible('subtab-overview')) renderWorkspaceGraphCanvas(view());
      return graph;
    } catch (err) {
      if (reqId !== wsGraphReqSeq) return view().wsGraph || null;
      const msg = err?.message || 'Failed to load workspace graph';
      if (hasStore() && typeof N.actions?.workspaceGraphFailed === 'function') {
        dispatch(N.actions.workspaceGraphFailed(wsKey, msg));
      } else {
        Object.assign(S, { wsGraphLoading: false, wsGraphError: msg });
      }
      if (!isStoreSubscribed() && view().graphScope === 'workspace' && isSubTabVisible('subtab-overview')) renderWorkspaceGraphCanvas(view());
      return view().wsGraph || null;
    }
  }

  function scheduleWorkspaceGraphRefresh(force = false) {
    if (force) return refreshWorkspaceGraph(true);
    clearTimeout(wsGraphTimer);
    wsGraphTimer = setTimeout(() => {
      wsGraphTimer = null;
      if (view().graphScope === 'workspace') refreshWorkspaceGraph(true);
    }, WS_GRAPH_DEBOUNCE_MS);
  }

  function setGraphScope(scope) {
    ensureUiState();
    const nextScope = String(scope || '').toLowerCase() === 'workspace' ? 'workspace' : 'swarm';
    const prevScope = view().graphScope;
    if (hasStore() && typeof N.actions?.graphScopeSet === 'function') dispatch(N.actions.graphScopeSet(nextScope));
    else S.graphScope = nextScope;
    syncOverviewBoardControls();
    if (nextScope === 'workspace') {
      if (!isStoreSubscribed() && isSubTabVisible('subtab-overview')) renderSwarmOverview(true);
      if (!view().wsGraphLoading && (prevScope !== 'workspace' || !view().wsGraph)) refreshWorkspaceGraph(prevScope !== 'workspace');
    } else if (!isStoreSubscribed() && isSubTabVisible('subtab-overview')) {
      renderSwarmOverview(true);
    }
  }

  function openWorkspaceGraph(layout = 'portals') {
    ensureUiState();
    const normLayout = String(layout || '').toLowerCase() === 'metro' ? 'metro' : 'portals';
    N.ui?.closeAllPopovers?.();
    closeWorkspacePeersDrawer();
    if (hasStore()) {
      if (typeof N.actions?.wsGraphLayoutSet === 'function') dispatch(N.actions.wsGraphLayoutSet(normLayout));
      if (view().overviewMode !== 'graph') dispatch(N.actions.uiUpdated({ overviewMode: 'graph' }));
      if (typeof N.switchSubTab === 'function') {
        if (view().subtab !== 'overview') N.switchSubTab('overview');
      } else if (typeof N.actions?.uiSubtabSet === 'function') {
        dispatch(N.actions.uiSubtabSet('overview'));
      }
      if (typeof N.actions?.graphScopeSet === 'function') dispatch(N.actions.graphScopeSet('workspace'));
    } else {
      Object.assign(S, { wsGraphLayout: normLayout, overviewMode: 'graph', graphScope: 'workspace' });
      if (typeof N.switchSubTab === 'function' && S.subtab !== 'overview') N.switchSubTab('overview');
    }
    syncOverviewBoardControls();
    if (!isStoreSubscribed() && isSubTabVisible('subtab-overview')) renderSwarmOverview(true);
    refreshWorkspaceGraph(true);
  }

  function syncOverviewBoardControls(vArg = null) {
    const v = vArg || view();
    const orient = (N.ui?.getGraphOrientation?.() || storeState()?.prefs?.graphOrientation || swarmGraph?.getOrientation?.() || 'TD').toUpperCase();
    const setSeg = (b, on) => {
      if (!b) return;
      b.classList?.toggle('active', on);
      b.setAttribute?.('aria-pressed', String(on));
    };
    const orientBtns = new Set([qs('btn-ov-orient-td'), qs('btn-ov-orient-lr'), ...(document.querySelectorAll?.('[data-ov-orient]') || [])].filter(Boolean));
    orientBtns.forEach((b) => setSeg(b, (b.dataset?.ovOrient || b.getAttribute?.('data-ov-orient')) === orient));
    const scope = v.graphScope === 'workspace' ? 'workspace' : 'swarm';
    const layout = v.wsGraphLayout === 'metro' ? 'metro' : 'portals';
    const scopeBtns = new Set([qs('btn-graph-scope-swarm'), qs('btn-graph-scope-workspace'), ...(document.querySelectorAll?.('[data-graph-scope]') || [])].filter(Boolean));
    scopeBtns.forEach((b) => setSeg(b, (b.dataset?.graphScope || b.getAttribute?.('data-graph-scope')) === scope));
    const layoutBtns = new Set([qs('btn-ws-layout-portals'), qs('btn-ws-layout-metro'), ...(document.querySelectorAll?.('[data-ws-layout]') || [])].filter(Boolean));
    layoutBtns.forEach((b) => setSeg(b, (b.dataset?.wsLayout || b.getAttribute?.('data-ws-layout')) === layout));
    const activeCount = activeWorkspaceSwarmCount(v);
    const countEl = qs('ws-scope-count');
    if (countEl) countEl.textContent = String(activeCount);
    hide('sw-ov-scope-pill', !(activeCount >= 1 || Boolean(v.activeSwarm)));
    hide('sw-ov-orient-pill', scope === 'workspace');
    hide('sw-ov-ws-layout-pill', scope !== 'workspace');
  }

  function renderSwarmStepBar(allTasks, pendingSet, lineage, progArg = null) {
    const bar = qs('sw-step-bar');
    if (!bar) return;
    const prog = progArg || (view().activeSwarm ? computeEffectiveProgress(view().activeSwarm) : null);
    const effTasks = prog
      ? prog.effectiveTasks
      : (allTasks || []).filter((t) => {
        const hasAttn = Boolean(t?.assignee && pendingSet?.has?.(t.assignee));
        if (hasAttn) return true;
        const b = effectiveTaskBucket(t, false, lineage);
        return !isGhostStatus(t?.status) && !isGhostStatus(b);
      });
    const fallbackBuckets = (!effTasks.length && prog?.taskBuckets?.length) ? prog.taskBuckets : [];
    const segCount = effTasks.length || fallbackBuckets.length;
    if (!segCount) {
      bar.classList.add('hidden');
      bar.innerHTML = '';
      bar.setAttribute('aria-valuenow', String(prog ? prog.pct : 0));
      return;
    }
    const selItem = view().selectedSwarmItem;
    const done = prog ? prog.accepted : effTasks.filter((t) => t.status === 'accepted').length;
    const denom = prog ? (prog.effectiveTotal || segCount) : effTasks.length;
    const pct = prog ? prog.pct : Math.min(100, Math.round((done / denom) * 100));
    const selName = selItem?.kind === 'task' ? selItem.id : '';
    const style = N.ui?.getProgressStyle?.() || 'breakout';
    bar.className = `board-step-bar style-${style}`;
    bar.dataset.progressStyle = style;
    bar.setAttribute('aria-valuenow', String(pct));
    bar.style.gridTemplateColumns = `repeat(${segCount}, minmax(0, 1fr))`;
    if (effTasks.length) {
      bar.innerHTML = effTasks.map((t, idx) => {
        const b = prog ? prog.bucketOf(t) : effectiveTaskBucket(t, Boolean(t.assignee && pendingSet?.has?.(t.assignee)), lineage);
        const stCls = stepSegClassForBucket(b);
        const sel = selName === t.name ? ' is-selected' : '';
        const tip = `${humanizeTaskTitle(t.name)} (${t.name})${t.assignee ? ` — @${t.assignee}` : ''} · ${t.status || 'pending'}`;
        return `<button type="button" class="board-step-seg ${stCls}${sel}" data-step-task="${esc(t.name)}" title="${esc(tip)}" aria-label="${esc(tip)}">${buildStepBarInnerHtml(stCls, style, idx)}</button>`;
      }).join('');
    } else {
      bar.innerHTML = fallbackBuckets.map((b, idx) => {
        const stCls = stepSegClassForBucket(b);
        return `<span class="board-step-seg ${stCls}">${buildStepBarInnerHtml(stCls, style, idx)}</span>`;
      }).join('');
    }
  }

  function renderBoardHeaderBar(sw) {
    if (!sw) return;
    const prog = computeEffectiveProgress(sw);
    const summarySegs = [
      prog.effectiveTotal > 0
        ? (prog.skipped > 0
          ? `<span class="m-ok">${prog.accepted}/${prog.effectiveTotal} · ${prog.skipped} skipped</span>`
          : `<span class="m-ok">${prog.accepted}/${prog.effectiveTotal} accepted</span>`)
        : (prog.skipped > 0
          ? `<span class="m-muted">0/0 · ${prog.skipped} skipped</span>`
          : `<span class="m-active">${esc(formatStatusLabel(sw.status || 'active'))}</span>`),
      prog.effectiveTotal > 0 ? `<span class="m-pct muted-text">${prog.pct}%</span>` : '',
      prog.issueCount > 0
        ? `<span class="m-warn">${prog.issueCount} issue${prog.issueCount === 1 ? '' : 's'}</span>`
        : (prog.runningOnly > 0 ? `<span class="m-active">${prog.runningOnly} active</span>`
          : (prog.inReview > 0 ? `<span class="m-active">${prog.inReview} in review</span>`
            : (prog.active > 0 ? `<span class="m-active">${prog.active} active</span>` : ''))),
      prog.held > 0 ? `<span class="m-muted">${prog.held} held</span>` : '',
    ].filter(Boolean);
    if (qs('sw-summary-text')) qs('sw-summary-text').innerHTML = summarySegs.join('<span class="v-sep" aria-hidden="true"></span>');
    syncElapsed('sw-summary-elapsed', sw.created_at, sw.status === 'active' ? '' : (sw.updated_at || ''));
    const memberList = Object.values(sw.members || {}).filter(Boolean);
    const totalAgents = memberList.length;
    const liveAgents = memberList.filter((m) => m.state !== 'killed').length;
    const workingAgents = memberList.filter((m) => m.state === 'working').length;
    const killedAgents = Math.max(0, totalAgents - liveAgents);
    const parkedAgents = Math.max(0, liveAgents - workingAgents);
    const agentsEl = qs('sw-summary-agents');
    if (agentsEl) {
      if (sw.status === 'active') {
        agentsEl.textContent = `${workingAgents}/${liveAgents} running`;
        agentsEl.title = `${workingAgents} running · ${parkedAgents} parked${killedAgents > 0 ? ` · ${killedAgents} killed` : ''} (${totalAgents} total roster)`;
      } else {
        agentsEl.textContent = `${totalAgents} agent${totalAgents === 1 ? '' : 's'}`;
        agentsEl.title = killedAgents > 0 ? `${liveAgents} live · ${killedAgents} killed (${totalAgents} total)` : '';
      }
      agentsEl.classList.toggle('hidden', totalAgents === 0);
    }
    const v = view();
    const rep = v.wsActiveReport || resolveActiveWorkspaceReport(sw, v.wsWorkspaces);
    const { total: peerTotal } = partitionWorkspacePeers(sw, rep);
    const peersEl = qs('sw-summary-peers');
    if (peersEl) {
      peersEl.textContent = `${peerTotal} peer${peerTotal === 1 ? '' : 's'}`;
      peersEl.classList.toggle('hidden', peerTotal <= 0);
    }
    renderSwarmStepBar(prog.allTasks, prog.pendingSet, prog.lineage, prog);
  }

  function renderSwarmOverview(immediate = false) {
    ensureUiState();
    const v = view();
    const sw = v.activeSwarm;
    const scope = v.graphScope === 'workspace' ? 'workspace' : 'swarm';
    if ((!sw && scope !== 'workspace') || !isSubTabVisible('subtab-overview')) return;
    if (sw) syncGoalCaption(sw);
    const { tasks, accords, allTasks, allAccords, pendingSet, lineage } = sw
      ? filteredSwarmItems(sw)
      : { tasks: [], accords: [], allTasks: [], allAccords: [], pendingSet: new Set(), lineage: { supersededBy: new Map(), bypassedBy: new Map() } };
    const issueTs = allTasks.filter((t) => ['failed', 'blocked'].includes(
      effectiveTaskBucket(t, Boolean(t.assignee && pendingSet.has(t.assignee)), lineage)
    ));
    const issueAs = allAccords.filter((a) => accordBucket(a) === 'failed');
    const pendingAttns = sw ? (sw.attention || []).filter((a) => a.pending) : [];
    if (sw) renderBoardHeaderBar(sw);
    syncOverviewBoardControls(v);
    const isGraph = v.overviewMode === 'graph';
    const isWsGraph = isGraph && scope === 'workspace';
    const clearFocusBtn = qs('btn-ws-clear-focus');
    const cta = qs('btn-sw-contextual');
    let showClearFocus = false;
    let showCta = false;
    if (isWsGraph) {
      showClearFocus = Boolean(v.wsGraphFocus);
      if (clearFocusBtn) hide('btn-ws-clear-focus', !showClearFocus);
      if (cta) {
        cta.textContent = '';
        cta.className = 'btn-secondary btn-sm hidden';
        cta.onclick = null;
      }
    } else {
      if (clearFocusBtn) hide('btn-ws-clear-focus', true);
      if (cta) {
        const setCta = (txt, cls, fn) => {
          cta.textContent = txt;
          cta.className = cls;
          cta.onclick = fn;
          showCta = Boolean(txt);
        };
        if (pendingAttns.length) {
          setCta('Jump to blocker', 'btn-secondary btn-sm', () => {
            const r = qs('swarm-blockers');
            r?.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
            r?.querySelector('input, button')?.focus();
          });
        } else if (issueTs[0] || issueAs[0]) {
          const target = issueTs[0] ? { kind: 'task', id: issueTs[0].name } : { kind: 'accord', id: issueAs[0].gate_id };
          setCta('Inspect issue', 'btn-danger-soft btn-sm', () => {
            if (hasStore()) {
              dispatch(N.actions.itemSelected(target));
            } else {
              S.selectedSwarmItem = target;
            }
            const k = `${target.kind}:${target.id}`;
            ensureGraph().focusNode(k);
            ensureGraph().setSelectedKey(k);
            if (!isStoreSubscribed()) {
              renderSwarmDetailInspector();
              renderSwarmList(sw);
            }
          });
        } else setCta('', 'btn-secondary btn-sm hidden', null);
      }
    }
    hide('sw-ov-right-pill', !(showClearFocus || showCta));
    hide('sw-ov-graph-view', !isGraph);
    hide('sw-ov-list-view', isGraph);
    hide('swarm-graph-box', !isGraph || scope === 'workspace');
    hide('workspace-graph-box', !isGraph || scope !== 'workspace');
    if (isGraph) {
      if (scope === 'workspace') {
        renderWorkspaceGraphCanvas(v);
      } else {
        N.wsGraph?.clear?.(qs('workspace-graph-box'));
        if (sw) renderSwarmGraph(sw, tasks, accords, pendingSet, immediate || sw.status !== 'active', lineage);
      }
    } else if (sw) {
      renderSwarmList(sw);
    }
    renderSwarmDetailInspector();
  }

  function resolveChildSummary(parentSw, childId) {
    if (!childId) return null;
    const v = view();
    if (v.swarmTree) {
      const n = findTreeNode(v.swarmTree, childId);
      if (n?.summary) return n.summary;
    }
    return v.swarms.find((s) => s.swarm_id === childId) || null;
  }

  function formatSubSwarmBadge(parentSw, childId, indexHint = 0) {
    if (!childId) return '';
    const sum = resolveChildSummary(parentSw, childId);
    const pos = (parentSw?.lineage?.child_swarm_ids || []).indexOf(childId);
    const prefix = pos >= 0 ? `S${pos + 1}` : (indexHint > 0 ? `S${indexHint}` : trim(childId, 6));
    return (sum && typeof sum.task_count === 'number') ? `${prefix} ${sum.accepted_tasks || 0}/${sum.task_count}` : prefix;
  }

  const usageRowTotal = (r) => (r ? (r.input_tokens || 0) + (r.cache_read_tokens || 0) + (r.output_tokens || 0) : 0);

  function buildUsageIndex(usage) {
    const [byMember, bySwarmDirect, bySwarmMember] = [new Map(), new Map(), new Map()];
    const bump = (m, k, v) => m.set(k, (m.get(k) || 0) + v);
    for (const row of (usage?.breakdown || [])) {
      const [lbl, tot] = [String(row.label || '').trim(), usageRowTotal(row)];
      if (!lbl || tot <= 0) continue;
      if (lbl.startsWith('@')) {
        bump(byMember, lbl.slice(1), tot);
        continue;
      }
      const sep = lbl.indexOf(':');
      if (sep <= 0) continue;
      const [sid, rest] = [lbl.slice(0, sep), lbl.slice(sep + 1)];
      bump(bySwarmDirect, sid, tot);
      if (rest.startsWith('@')) bump(bySwarmMember, `${sid}:${rest.slice(1)}`, tot);
    }
    return { byMember, bySwarmDirect, bySwarmMember };
  }

  function subtreeTokenTotal(swarmId, treeNode, usageIdx, seen = new Set()) {
    if (!swarmId || seen.has(swarmId) || !usageIdx) return 0;
    seen.add(swarmId);
    let tot = usageIdx.bySwarmDirect.get(swarmId) || 0;
    const tRoot = view().swarmTree;
    const node = treeNode || (tRoot ? findTreeNode(tRoot, swarmId) : null);
    for (const ch of (node?.children || [])) if (ch?.summary?.swarm_id) tot += subtreeTokenTotal(ch.summary.swarm_id, ch, usageIdx, seen);
    return tot;
  }

  function ensureChildSwarmLoaded(childId, isActive = false) {
    if (!childId) return null;
    ensureUiState();
    const v = view();
    const prev = getEntry(v.childSwarmCache, childId);
    const now = Date.now();
    if (childFetchInFlight.has(childId) || prev?.loading) {
      return { swarm: prev?.swarm || null, ready: prev?.ready || [], fetchedAt: prev?.fetchedAt || 0, loading: true };
    }
    if (prev?.swarm && ((prev.swarm.status && prev.swarm.status !== 'active')
      || (!isActive && (now - prev.fetchedAt) < 30_000) || (now - prev.fetchedAt) < 6_000)) return prev;
    childFetchInFlight.add(childId);
    const entry = { swarm: prev?.swarm || null, ready: prev?.ready || [], fetchedAt: prev?.fetchedAt || 0, loading: true };
    if (!hasStore()) S.childSwarmCache.set(childId, entry);
    N.api.fetch(`/api/swarms/${encodeURIComponent(childId)}`).then((d) => {
      childFetchInFlight.delete(childId);
      const nextEntry = { swarm: d?.swarm || null, ready: d?.ready_tasks || [], fetchedAt: Date.now(), loading: false };
      if (hasStore()) {
        dispatch(N.actions.childSwarmCached(childId, nextEntry));
      } else {
        S.childSwarmCache.set(childId, nextEntry);
        if (S.activeSwarm && S.overviewMode === 'graph') renderSwarmOverview(true);
      }
    }).catch(() => {
      childFetchInFlight.delete(childId);
      const errEntry = { swarm: prev?.swarm || null, ready: prev?.ready || [], fetchedAt: Date.now(), loading: false };
      if (hasStore()) dispatch(N.actions.childSwarmCached(childId, errEntry));
      else S.childSwarmCache.set(childId, errEntry);
    });
    return entry;
  }

  function toggleSubSwarmDock(childId) {
    if (!childId) return;
    ensureUiState();
    const cur = renderedBranchExpanded.has(childId)
      ? renderedBranchExpanded.get(childId) === true
      : getEntry(view().subSwarmExpanded, childId) === true;
    const next = !cur;
    renderedBranchExpanded.set(childId, next);
    if (hasStore()) {
      dispatch(N.actions.subSwarmExpandedSet(childId, next));
      if (next) ensureChildSwarmLoaded(childId, true);
      if (!isStoreSubscribed()) renderSwarmOverview(true);
    } else {
      S.subSwarmExpanded.set(childId, next);
      if (next) ensureChildSwarmLoaded(childId, true);
      renderSwarmOverview(true);
    }
  }

  function toggleFoldedDoneDock(taskName) {
    if (!taskName) return;
    ensureUiState();
    if (hasStore()) {
      dispatch(N.actions.foldedDoneToggled(taskName));
      if (!isStoreSubscribed()) renderSwarmOverview(true);
    } else {
      toggleSet(S.foldedDoneExpanded, taskName);
      renderSwarmOverview(true);
    }
  }

  function collectTaskChildSwarmIds(sw, task, parentTreeNode) {
    const out = [];
    const add = (id) => {
      if (id && id !== sw?.swarm_id && !out.includes(id)) out.push(id);
    };
    if (task?.delegated_child_swarm_id) add(task.delegated_child_swarm_id);
    for (const cid of (task?.child_swarm_ids || [])) add(cid);
    for (const ch of (parentTreeNode?.children || [])) if (ch?.summary?.parent_task_name === task?.name) add(ch.summary.swarm_id);
    return out;
  }

  function computeSubtreeStats(swarmId, treeNode, fallbackSummary, seen = new Set()) {
    const v = view();
    const node = treeNode || (v.swarmTree ? findTreeNode(v.swarmTree, swarmId) : null);
    const sum = node?.summary || fallbackSummary || v.swarms.find((s) => s.swarm_id === swarmId) || null;
    const baseDepth = sum?.depth || 1;
    const base = {
      sum, node, depth: baseDepth, maxDepth: baseDepth, descendantCount: 1,
      taskCount: sum?.task_count || 0, acceptedTasks: sum?.accepted_tasks || 0,
      subtreeTaskCount: sum?.task_count || 0, subtreeAcceptedTasks: sum?.accepted_tasks || 0,
      isHot: false, hasIssue: false, bucket: 'ok',
    };
    if (seen.has(swarmId)) return base;
    seen.add(swarmId);
    const st = sum?.status || 'active';
    const cached = getEntry(v.childSwarmCache, swarmId)?.swarm || null;
    let [hasDissent, hasFailed] = [false, false];
    if (cached?.tasks) {
      const lin = computeSwarmLineage(cached);
      for (const ct of Object.values(cached.tasks)) {
        if (!ct) continue;
        if (hasBlockingDissent(ct) && (ct.status === 'reported' || ct.status === 'reviewed')) hasDissent = true;
        if (ct.status === 'incomplete' && !lin.supersededBy.has(ct.name)) hasFailed = true;
      }
    }
    const ownAttn = (sum?.pending_attention || 0) > 0;
    let [maxDepth, descCount, childHot, childIssue] = [baseDepth, 1, false, false];
    let subTasks = sum?.task_count ?? (cached ? Object.keys(cached.tasks || {}).length : 0);
    let subAcc = sum?.accepted_tasks ?? (cached ? Object.values(cached.tasks || {}).filter((x) => x?.status === 'accepted').length : 0);
    for (const ch of (node?.children || [])) {
      if (!ch?.summary?.swarm_id) continue;
      const cs = computeSubtreeStats(ch.summary.swarm_id, ch, ch.summary, seen);
      maxDepth = Math.max(maxDepth, cs.maxDepth);
      descCount += cs.descendantCount;
      subTasks += cs.subtreeTaskCount;
      subAcc += cs.subtreeAcceptedTasks;
      if (cs.isHot) childHot = true;
      if (cs.hasIssue) childIssue = true;
    }
    const hasIssue = hasDissent || hasFailed || ownAttn || childIssue;
    const isHot = st === 'active' || hasIssue || childHot;
    const bucket = (hasDissent || hasFailed) ? 'failed'
      : ownAttn ? 'blocked' : isHot ? 'running' : (st === 'cancelled' || st === 'pruned') ? 'cancelled' : 'ok';
    return { ...base, maxDepth, descendantCount: descCount, subtreeTaskCount: subTasks, subtreeAcceptedTasks: subAcc, isHot, hasIssue, bucket };
  }

  function validTimestamp(ts) {
    const s = String(ts || '').trim();
    return (!s || s.startsWith('0001-01-01') || Number.isNaN(Date.parse(s))) ? '' : s;
  }

  function compactElapsed(startTs, endTs) {
    const s = validTimestamp(startTs);
    if (!s) return '';
    const e = endTs ? validTimestamp(endTs) : '';
    if (endTs && !e) return '';
    const raw = elapsedBetween(s, e);
    return raw ? raw.replace(/\s+/g, '') : '';
  }

  function resolveMemberModelDisplay(member) {
    if (!member || typeof member !== 'object') return '';
    const meta = resolveModelMeta(view().models, member.model_enum, member.model_label, member.bucket_id);
    for (const c of [member.model_label, meta?.label, member.model_requested, member.model, member.resolved_model]) {
      const [s, lo] = [String(c || '').trim(), String(c || '').trim().toLowerCase()];
      if (s && !['default', 'default model', 'agent default', 'unknown'].includes(lo) && !lo.startsWith('model_')) return s;
    }
    const badge = resolveModelBadge(member, view().models);
    if (badge?.fullLabel) return badge.fullLabel;
    const re = String(member.model_enum || '').trim();
    return (re && !re.toLowerCase().startsWith('model_')) ? re : '';
  }

  function compactHostTag(member) {
    if (!member || member.transport !== 'comlink') return '';
    const raw = String(member.comlink_peer || '').trim();
    if (!raw) return 'comlink';
    if (/^[a-z0-9]{48,}$/i.test(raw)) return `${raw.slice(0, 8)}…${raw.slice(-4)}`;
    const hostPart = raw.replace(/:\d+$/, '');
    const isIP = /^\d+(?:\.\d+){3}$/.test(hostPart) || hostPart.includes(':');
    const clean = (!isIP && hostPart.includes('.')) ? (hostPart.split('.')[0] || raw) : raw;
    return clean.length > 16 ? trim(clean, 16) : clean;
  }

  const isReviewDissent = (r) => (typeof r?.dissent === 'boolean' ? r.dissent : String(r?.verdict || '').toLowerCase() === 'dissent');

  function buildWitnessPips(task) {
    if (!task || typeof task !== 'object') return [];
    const byName = new Map();
    const addW = (w) => {
      const n = String(typeof w === 'object' && w ? (w.name || w.witness || '') : w || '').trim().replace(/^@+/, '');
      if (n && !byName.has(n)) byName.set(n, { state: 'pending', ts: NaN });
    };
    (task.required_witnesses || []).forEach(addW);
    (task.witnesses || []).forEach(addW);
    for (const r of (task.reviews || [])) {
      if (!r || typeof r !== 'object') continue;
      const n = String(r.witness || r.reviewer || r.name || '').trim().replace(/^@+/, '');
      if (!n) continue;
      const tsStr = validTimestamp(r.timestamp);
      const curTs = tsStr ? Date.parse(tsStr) : NaN;
      const prev = byName.get(n);
      if (prev && Number.isFinite(prev.ts) && Number.isFinite(curTs) && curTs < prev.ts) continue;
      byName.set(n, { state: isReviewDissent(r) ? 'dissent' : 'approve', ts: curTs });
    }
    return Array.from(byName.entries(), ([name, info]) => ({ name, state: info.state }));
  }

  function taskDurationLabel(task, swarmStatus) {
    if (!task || typeof task !== 'object') return '';
    const st = String(task.status || '').toLowerCase();
    const claimedAt = validTimestamp(task.claimed_at);
    if (['unclaimed', 'waiting_deps', 'waiting_gate', 'waiting_paths'].includes(st) && !claimedAt) return '';
    const startTs = claimedAt || validTimestamp(task.created_at);
    if (!startTs) return '';
    let endTs = '';
    if (['accepted', 'rejected', 'incomplete'].includes(st) || (swarmStatus && String(swarmStatus).toLowerCase() !== 'active')) {
      endTs = validTimestamp(task.resolved_at) || validTimestamp(task.updated_at)
        || validTimestamp(task.reported_at) || validTimestamp(task.phase_entered_at);
      if (!endTs) return '';
    }
    return compactElapsed(startTs, endTs);
  }

  function taskTelemetry(t, swStatus, member) {
    const models = view().models;
    const genNum = t.generation || 1;
    const modelDisplay = resolveMemberModelDisplay(member);
    const modelBadge = member ? resolveModelBadge(member, models) : null;
    const modelTag = modelBadge?.text || fmtCompactModelTag(modelDisplay || member, models);
    return {
      genNum, genLabel: `g${genNum}`, isRetry: genNum > 1,
      modelDisplay, modelBadge, modelTag, hostTag: compactHostTag(member),
      hostFull: member?.transport === 'comlink' ? (member.comlink_peer || 'comlink') : '',
      witnessPips: buildWitnessPips(t), durationLabel: taskDurationLabel(t, swStatus),
      convId: member?.conversation_id || '',
    };
  }

  function summarizeChildWitnesses(childSnap) {
    if (!childSnap?.tasks) return '';
    let [approve, dissent, total] = [0, 0, 0];
    for (const ct of Object.values(childSnap.tasks)) {
      if (!ct) continue;
      for (const p of buildWitnessPips(ct)) {
        total++;
        if (p.state === 'approve') approve++;
        else if (p.state === 'dissent') dissent++;
      }
    }
    return total ? `w:${approve}/${total}✓${dissent > 0 ? ` ${dissent}!` : ''}` : '';
  }

  function buildBranchDescriptor(childId, parentSw, parentTreeNode, usageIdx, depthBudget, autoExpandHot, seenIds) {
    const v = view();
    const childNode = (parentTreeNode?.children || []).find((c) => c?.summary?.swarm_id === childId)
      || (v.swarmTree ? findTreeNode(v.swarmTree, childId) : null);
    const stats = computeSubtreeStats(childId, childNode, resolveChildSummary(parentSw, childId));
    const explicitVal = getEntry(v.subSwarmExpanded, childId);
    const explicit = typeof explicitVal === 'boolean' ? explicitVal : null;
    const expanded = explicit !== null ? explicit : Boolean(autoExpandHot && stats.isHot && depthBudget > 0);
    renderedBranchExpanded.set(childId, expanded);
    const [acc, tot] = [stats.subtreeAcceptedTasks, stats.subtreeTaskCount];
    const mark = stats.bucket === 'ok' ? ' ✓' : stats.bucket === 'failed' ? ' !' : stats.bucket === 'running' ? ' ●' : '';
    const statusWord = stats.sum?.status === 'pruned' ? 'Pruned' : formatStatusLabel(stats.sum?.status || 'active');
    const statLabel = tot > 0 ? `${acc}/${tot}${mark}` : statusWord;
    const tokNum = subtreeTokenTotal(childId, childNode, usageIdx);
    const prevCached = getEntry(v.childSwarmCache, childId)?.swarm || null;
    const brSt = stats.sum?.status || prevCached?.status || 'active';
    const brEnd = brSt === 'active' ? '' : (stats.sum?.updated_at || prevCached?.updated_at || '');
    const br = {
      swarmId: childId, title: stats.sum?.title || trim(childId, 14), depth: stats.depth, maxDepth: stats.maxDepth,
      depthLabel: stats.maxDepth > stats.depth ? `d=${stats.depth}..${stats.maxDepth}` : `d=${stats.depth}`,
      descendantCount: stats.descendantCount, taskCount: stats.taskCount, acceptedTasks: stats.acceptedTasks,
      subtreeTaskCount: tot, subtreeAcceptedTasks: acc, isHot: stats.isHot, bucket: stats.bucket, statLabel,
      tokenTotal: tokNum, tokenLabel: tokNum > 0 ? formatTokens(tokNum) : '',
      durationLabel: (brSt === 'active' || validTimestamp(brEnd))
        ? compactElapsed(stats.sum?.created_at || prevCached?.created_at || '', brEnd) : '',
      witnessSummary: summarizeChildWitnesses(prevCached), expanded, loading: false, tasks: [], orphanDock: null,
    };
    if (expanded && depthBudget > 0 && !seenIds.has(childId)) {
      const nextSeen = new Set(seenIds).add(childId);
      const ce = ensureChildSwarmLoaded(childId, stats.isHot);
      const childSnap = ce?.swarm || null;
      br.loading = Boolean(ce?.loading && !childSnap);
      const claimedChildIds = new Set();
      if (childSnap) {
        if (!br.durationLabel && childSnap.created_at) {
          const cs = childSnap.status || 'active';
          const cEnd = cs === 'active' ? '' : (childSnap.updated_at || '');
          if (cs === 'active' || validTimestamp(cEnd)) br.durationLabel = compactElapsed(childSnap.created_at, cEnd);
        }
        br.witnessSummary = summarizeChildWitnesses(childSnap);
        const order = childSnap.task_order?.length ? childSnap.task_order : Object.keys(childSnap.tasks || {});
        const pendingAttn = pendingMembersSet(childSnap);
        const childLineage = computeSwarmLineage(childSnap);
        for (const tName of order) {
          const ct = childSnap.tasks?.[tName];
          if (!ct) continue;
          const { bucket: cb, sup, byp, stWord } = describeTaskLineage(
            ct, Boolean(ct.assignee && pendingAttn.has(ct.assignee)), childLineage, { shortAttn: true }
          );
          const mTok = ct.assignee ? (usageIdx.bySwarmMember.get(`${childId}:${ct.assignee}`) || 0) : 0;
          const tel = taskTelemetry(ct, childSnap.status, ct.assignee ? (childSnap.members?.[ct.assignee] || null) : null);
          const gk = collectTaskChildSwarmIds(childSnap, ct, childNode);
          gk.forEach((id) => claimedChildIds.add(id));
          br.tasks.push({
            name: ct.name, title: ct.name, bucket: cb,
            subtitle: (sup || byp) ? stWord : (ct.assignee ? `@${ct.assignee} · ${stWord}` : stWord),
            modelTag: tel.modelTag, modelBadge: tel.modelBadge, hostTag: tel.hostTag, hostFull: tel.hostFull,
            witnessPips: tel.witnessPips, tokenLabel: mTok > 0 ? formatTokens(mTok) : '',
            durationLabel: tel.durationLabel, genLabel: tel.genLabel, isRetry: tel.isRetry,
            dock: gk.length
              ? buildDockFromChildIds(`${childId}:${ct.name}`, gk, childSnap, childNode, usageIdx, depthBudget - 1, nextSeen) : null,
          });
        }
      }
      const orphanIds = (childNode?.children || []).map((c) => c?.summary?.swarm_id).filter((cid) => cid && !claimedChildIds.has(cid));
      if (orphanIds.length) {
        br.orphanDock = buildDockFromChildIds(
          `${childId}:__orphans`, orphanIds, childSnap || parentSw, childNode, usageIdx, depthBudget - 1, nextSeen
        );
      }
    }
    return br;
  }

  function buildDockSig(dock) {
    if (!dock) return '';
    const brSig = (b) => [
      b.swarmId, b.expanded ? 1 : 0, b.loading ? 1 : 0, b.bucket, b.statLabel, b.tokenLabel,
      b.durationLabel || '', b.witnessSummary || '',
      (b.tasks || []).map((t) => [
        t.name, t.bucket, t.modelBadge?.sig || t.modelTag || '', t.hostTag || '', t.tokenLabel || '',
        t.durationLabel || '', t.genLabel || '', t.isRetry ? 1 : 0,
        (t.witnessPips || []).map((p) => `${p.name}=${p.state}`).join(';'), buildDockSig(t.dock),
      ].join(':')).join(','),
      buildDockSig(b.orphanDock),
    ].join('~');
    const foldedSig = (dock.foldedDone || []).map((f) =>
      `${f.swarmId}:${f.statLabel}:${f.tokenLabel}:${f.durationLabel || ''}:${f.witnessSummary || ''}`
    ).join('+');
    return [dock.bucket, dock.foldedExpanded ? 1 : 0, (dock.branches || []).map(brSig).join('+'), foldedSig].join('#');
  }

  function buildDockFromChildIds(dockKey, childIds, parentSw, parentTreeNode, usageIdx, depthBudget, seenIds = new Set()) {
    if (!childIds?.length) return null;
    const v = view();
    const all = childIds.map((cid) => buildBranchDescriptor(cid, parentSw, parentTreeNode, usageIdx, depthBudget, true, seenIds));
    const branches = childIds.length < 2 ? all : all.filter((b) => b.isHot || getEntry(v.subSwarmExpanded, b.swarmId) === true);
    const foldedDone = childIds.length < 2 ? [] : all.filter((b) => !branches.includes(b));
    const sum = (arr, k) => arr.reduce((s, b) => s + (b[k] || 0), 0);
    const [fAcc, fTot, fTok] = [sum(foldedDone, 'subtreeAcceptedTasks'), sum(foldedDone, 'subtreeTaskCount'), sum(foldedDone, 'tokenTotal')];
    const dockBucket = ['failed', 'blocked', 'running'].find((st) => all.some((b) => b.bucket === st)) || 'ok';
    const dock = {
      taskName: dockKey, bucket: dockBucket, branches, foldedDone, foldedExpanded: hasFlag(v.foldedDoneExpanded, dockKey),
      foldedStatLabel: fTot > 0 ? `${fAcc}/${fTot} ✓` : `${foldedDone.length} done ✓`,
      foldedTokenLabel: fTok > 0 ? formatTokens(fTok) : '',
    };
    dock.sig = buildDockSig(dock);
    return dock;
  }

  function renderSwarmGraph(sw, tasks, accords, pendingSet, immediate, lineageArg) {
    ensureUiState();
    const v = view();
    const [nodes, edges] = [[], []];
    const pushEdge = (from, to, kind, label, isBranchCondition = false) =>
      edges.push({ key: `${from}->${to}:${kind}`, from, to, kind, label, isBranchCondition });
    const lineage = lineageArg || computeSwarmLineage(sw);
    const taskById = new Map();
    for (const t of Object.values(sw.tasks || {})) if (t?.task_id && t?.name) taskById.set(t.task_id, t.name);
    const usageIdx = buildUsageIndex(v.swarmUsage);
    const parentTreeNode = v.swarmTree ? findTreeNode(v.swarmTree, sw.swarm_id) : null;
    const memberTaskCounts = new Map();
    for (const t of tasks) if (t.assignee) memberTaskCounts.set(t.assignee, (memberTaskCounts.get(t.assignee) || 0) + 1);
    let hasSubSwarmDock = false;
    for (const t of tasks) {
      const { bucket, sup, byp, supTargets, bypTask, bypGate, bypRec, bypSup, isGhost, stWord } = describeTaskLineage(
        t, Boolean(t.assignee && pendingSet.has(t.assignee)), lineage, { readyList: v.activeSwarmReady }
      );
      const tel = taskTelemetry(t, sw.status, t.assignee ? (sw.members?.[t.assignee] || null) : null);
      const genTag = tel.isRetry ? `${tel.genLabel} · ` : '';
      const childIds = collectTaskChildSwarmIds(sw, t, parentTreeNode);
      const dock = childIds.length ? buildDockFromChildIds(t.name, childIds, sw, parentTreeNode, usageIdx, 4, new Set([sw.swarm_id])) : null;
      if (dock) hasSubSwarmDock = true;
      const childId = childIds[childIds.length - 1] || '';
      const subSwarmBadge = (!dock && childId) ? formatSubSwarmBadge(sw, childId) : '';
      const memberTok = t.assignee ? (usageIdx.byMember.get(t.assignee) || 0) : 0;
      const childTokSum = childIds.reduce((s, cid) => s + subtreeTokenTotal(cid, null, usageIdx), 0);
      const displayTok = memberTok + childTokSum;
      const tokenLabel = displayTok > 0 ? formatTokens(displayTok) : '';
      const sharedCount = t.assignee ? (memberTaskCounts.get(t.assignee) || 1) : 1;
      const tokNotes = [
        childTokSum > 0 ? `worker ${formatTokens(memberTok)} + sub-swarms ${formatTokens(childTokSum)}` : '',
        sharedCount > 1 ? `shared across ${sharedCount} @${t.assignee} tasks` : '',
      ].filter(Boolean);
      const modMetaName = tel.modelDisplay || tel.modelBadge?.fullLabel || tel.modelTag;
      const telParts = [
        tel.hostTag ? `Host: ${tel.hostFull || tel.hostTag} (Comlink)` : '', modMetaName ? `Model: ${modMetaName}` : '',
        tel.durationLabel ? `Duration: ${tel.durationLabel}` : '',
        `Gen: ${tel.genLabel} (${tel.isRetry ? 'retry ' : ''}attempt ${tel.genNum})`,
      ].filter(Boolean);
      const subtitle = (sup || (bucket === 'superseded' && supTargets.length)) ? stWord
        : (byp || bucket === 'bypassed') ? (bypGate ? `Bypassed · ${bypGate}` : bypTask ? `Bypassed · ${bypTask}` : 'Bypassed')
        : isGhost ? stWord
        : (t.assignee ? `@${t.assignee}` : stWord);
      const lineageTip = sup
        ? `\nRecovered by ${sup.name} (${formatStatusLabel(sup.status).toLowerCase()}); not blocking progress.`
          + (t.assignee ? `\nOriginal assignee: @${t.assignee}` : '')
        : (bucket === 'superseded' && supTargets.length)
          ? `\nSuperseded by ${supTargets.join(', ')}; not blocking progress.`
        : bypRec ? `\nReplaced by live recovery lane via ${bypRec}${bypSup ? ` (supersedes ${bypSup})` : ''}.`
        : (bucket === 'bypassed' && (bypGate || bypTask))
          ? `\nBypassed by ${bypGate ? `Accord ${bypGate}` : bypTask}; not blocking progress.`
        : '';
      const tooltip = [
        `${t.name} — ${t.assignee ? `@${t.assignee} · ` : ''}${genTag}${stWord}${lineageTip}`,
        telParts.length ? `\n${telParts.join(' · ')}` : '',
        tel.witnessPips.length ? `\nWitnesses: ${tel.witnessPips.map((p) => `@${p.name} (${p.state})`).join(', ')}` : '',
        displayTok > 0 ? `\nTokens: ${tokenLabel}${tokNotes.length ? ` (${tokNotes.join('; ')})` : ''}` : '',
        childIds.length ? `\nChild swarms: ${childIds.length} (click dock below to expand inline)` : '',
        t.purpose ? `\n${trim(t.purpose, 140)}` : '',
        tel.convId ? '\nDouble-click to open chat' : '',
      ].join('');
      nodes.push({
        key: `task:${t.name}`, kind: 'task', id: t.name, shape: 'rect', dense: true, title: humanizeTaskTitle(t.name), subtitle, tooltip, bucket, status: t.status || '', isGhost,
        convId: tel.convId, modelTag: tel.modelTag, modelBadge: tel.modelBadge, hostTag: tel.hostTag, hostFull: tel.hostFull,
        witnessPips: tel.witnessPips, tokenLabel, durationLabel: tel.durationLabel, genLabel: tel.genLabel, isRetry: tel.isRetry,
        subSwarmId: dock ? '' : childId, subSwarmBadge, dock,
      });
    }
    for (const a of accords) {
      const [isSealed, win] = [isSealedAccordPrivacy(a.privacy), accordWinner(a)];
      const sub = win ? `Winner: ${win}` : `${accordVoterCount(a)}/${(a.voters || []).length} voted`;
      nodes.push({
        key: `accord:${a.gate_id}`, kind: 'accord', id: a.gate_id, shape: 'hex', accordType: isSealed ? 'sealed' : 'public',
        title: a.gate_id, subtitle: sub, bucket: accordBucket(a),
        tooltip: `Accord ${a.gate_id} (${isSealed ? 'Sealed Paillier' : 'Public'}) — ${sub}`,
      });
    }
    let [hasHandoff, hasEvidence, hasGate] = [false, false, false];
    for (const a of accords) {
      for (const evTask of (a.evidence_tasks || [])) {
        hasEvidence = true;
        pushEdge(`task:${evTask}`, `accord:${a.gate_id}`, 'evidence', 'evidence');
      }
    }
    for (const t of tasks) {
      for (const dep of taskUpstreamDeps(t, taskById)) {
        hasHandoff = true;
        const b = Boolean(dep.outcome && dep.outcome !== 'accepted');
        pushEdge(`task:${dep.name}`, `task:${t.name}`, 'handoff', b ? dep.outcome : '', b);
      }
      for (const gd of (t.gate_deps || [])) {
        hasGate = true;
        const l = gd.option_id || '';
        pushEdge(`accord:${gd.gate_id}`, `task:${t.name}`, 'gate', l || 'gate', Boolean(l));
      }
    }
    const legend = [
      hasHandoff && { swatch: '<span class="leg-line"></span>', label: 'Task handoff' },
      hasEvidence && { swatch: '<span class="leg-line dot"></span>', label: 'Evidence attestation' },
      (hasGate || accords.length) && { swatch: '<span class="leg-hex"></span>', label: 'Accord gate' },
      hasSubSwarmDock && { swatch: '<span class="leg-line dot"></span>', label: 'Child swarm dock' },
    ].filter(Boolean);
    const selKey = v.selectedSwarmItem ? `${v.selectedSwarmItem.kind}:${v.selectedSwarmItem.id}` : null;
    ensureGraph().update({
      graphId: `swarm:${sw.swarm_id}`, nodes, edges, legend, selectedKey: selKey,
      emptyText: 'No tasks or Accords declared yet.',
    }, { immediate });
  }

  function renderSwarmList(sw) {
    ensureUiState();
    const v = view();
    const box = qs('sw-ov-list-view');
    if (!box || !sw) return;
    const { tasks, accords, pendingSet, lineage } = filteredSwarmItems(sw);
    if (!tasks.length && !accords.length) {
      box.innerHTML = emptyHint('No tasks or Accords declared yet.');
      return;
    }
    const listRow = (kind, id, glyph, titleHtml, sub, pillCls, pillTxt, extra = '', pillTitle = '') => {
      const sel = v.selectedSwarmItem?.kind === kind && v.selectedSwarmItem.id === id;
      return flatRow({
        cls: `${sel ? 'selected' : ''}${extra}`.trim(),
        attrs: `role="button" tabindex="0" aria-pressed="${sel}" data-pick-kind="${kind}" data-pick-id="${esc(id)}"`,
        leadHtml: glyph, titleHtml, sub, right: tag('div', 'flat-row-right', pill(pillCls, pillTxt, pillTitle)),
      });
    };
    const taskHtml = tasks.map((t) => {
      const { bucket, sup, byp, supTargets, bypTask, bypGate, bypRec, isGhost, stWord } = describeTaskLineage(t, Boolean(t.assignee && pendingSet.has(t.assignee)), lineage, { trimSup: 22 });
      const tHost = compactHostTag(t.assignee ? sw.members?.[t.assignee] : null);
      const hostHtml = tHost ? ` ${pill('pill-host mono', tHost, 'Remote host (Comlink)')}` : '';
      const pTip = sup ? `Superseded — recovered by ${sup.name} (${formatStatusLabel(sup.status).toLowerCase()})`
        : (bucket === 'superseded' && supTargets.length) ? `Superseded by ${supTargets.join(', ')}`
        : bypRec ? `Bypassed — replaced by live recovery lane via ${bypRec}`
        : (bucket === 'bypassed' && (bypGate || bypTask)) ? `Bypassed by ${bypGate ? `Accord ${bypGate}` : bypTask}` : '';
      const revN = (t.reviews || []).length;
      const sub = bypRec ? `Replaced via ${bypRec}`
        : (bucket === 'superseded' && supTargets.length) ? `Superseded by ${supTargets.join(', ')}`
        : (bucket === 'bypassed' && (bypGate || bypTask)) ? `Bypassed by ${bypGate ? `Accord ${bypGate}` : bypTask}`
        : `${t.assignee ? `@${t.assignee}` : 'Unclaimed'}${(t.generation || 1) > 1 ? ` · attempt ${t.generation}` : ''}`
          + `${revN ? ` · ${revN} review${revN === 1 ? '' : 's'}` : ''}`;
      const rowExtra = (byp || bucket === 'bypassed') ? ' is-bypassed' : isGhost ? ' is-ghost' : '';
      return listRow(
        'task', t.name, taskGlyphHtml(bucket, 13), `<span title="${esc(t.name)}">${esc(humanizeTaskTitle(t.name) || t.name)}</span>${hostHtml}`, sub,
        taskPillClass(bucket), stWord, rowExtra, pTip
      );
    }).join('');
    const accHtml = accords.map((a) => {
      const [isS, b, win] = [isSealedAccordPrivacy(a.privacy), accordBucket(a), accordWinner(a)];
      const sub = `${win ? `Winner: ${win}` : `${accordVoterCount(a)}/${(a.voters || []).length} voted`}`
        + `${isS ? (win ? ' · Sealed' : ' · Sealed Paillier') : ''}`;
      return listRow('accord', a.gate_id, glyphHtml(glyphIdForBucket(b, { sealed: isS }), toneForBucket(b, { sealed: isS, accord: true }), 13),
        esc(a.gate_id), sub, pillClassForBucket(b, { sealed: isS, accord: true }), formatStatusLabel(a.phase || 'open'));
    }).join('');
    box.innerHTML = (tasks.length && accords.length)
      ? `<div class="list-group-label">Tasks</div>${taskHtml}<div class="list-group-label">Accords</div>${accHtml}`
      : taskHtml + accHtml;
    bindActivatedRows(box, 'data-pick-kind', (row) => {
      const nextSel = { kind: row.dataset.pickKind, id: row.dataset.pickId };
      if (hasStore()) {
        dispatch(N.actions.itemSelected(nextSel));
      } else {
        S.selectedSwarmItem = nextSel;
      }
      if (!isStoreSubscribed()) {
        renderSwarmList(sw);
        renderSwarmDetailInspector();
      }
    });
  }

  function buildTaskDiagnosePrompt(sw, t) {
    const dissents = (t.reviews || []).filter(isReviewDissent).map(
      (r) => `- @${r.witness}: ${trim(redactPaths(r.assessment || r.rationale || 'dissented'), 260)}`
    );
    return [
      `Diagnose Nectere task "${t.name}" in swarm "${sw.title || sw.swarm_id}".`,
      `- Status: ${t.status} (generation ${t.generation || 1})`,
      `- Assignee: ${t.assignee ? `@${t.assignee}` : 'unclaimed'}`,
      t.resolution_reason ? `- Resolution reason: ${redactPaths(t.resolution_reason)}` : '',
      t.missing_obligations?.length ? `- Missing obligations: ${t.missing_obligations.join('; ')}` : '',
      dissents.length ? `- Blocking witness dissents:\n${dissents.join('\n')}` : '',
      t.result_hash ? `- Result hash: ${t.result_hash.slice(0, 16)}` : '',
      'Inspect the root cause and recommend (or execute, if coordinator) the minimal next step to unblock or resolve it.',
    ].filter(Boolean).join('\n');
  }

  function renderSwarmDetailInspector() {
    ensureUiState();
    const v = view();
    const sw = v.activeSwarm;
    const [split, panel, head, title, statusPill, hMetrics, body, chatBtn] = [
      qs('sw-workspace-split'), qs('sw-inspector-panel'), qs('sw-inspector-head'), qs('sw-detail-title'),
      qs('sw-detail-status-pill'), qs('sw-detail-hmetrics'), qs('sw-detail-body'), qs('btn-sw-inspector-chat'),
    ];
    const sel = v.selectedSwarmItem;
    const item = sel && sw ? (sel.kind === 'task' ? sw.tasks?.[sel.id] : sel.kind === 'accord' ? sw.accords?.[sel.id] : null) : null;
    if (!item || !panel || !body) {
      panel?.classList.add('hidden');
      chatBtn?.classList.add('hidden');
      split?.classList.remove('has-inspector');
      return N.ui.syncSheetBodyPadding();
    }
    panel.classList.remove('hidden');
    split?.classList.add('has-inspector');
    N.ui.syncSheetBodyPadding();
    const techDetails = (rows, extra = '') => disclosure('Technical details', kvGrid(rows, 'mono', 'margin-top:8px;margin-bottom:0;'), extra);
    const chipRow = (lbl, html) => (html ? `<div class="inspector-section"><div class="inspector-label">${esc(lbl)}</div><div class="path-chips">${html}</div></div>` : '');
    const setHeadChrome = (stripeCls, pillCls, statusText, metrics) => {
      if (head) head.className = `inspector-head ${stripeCls}`;
      if (statusPill) {
        statusPill.className = `pill ${pillCls}`;
        statusPill.textContent = statusText;
      }
      if (hMetrics) {
        const clean = (metrics || []).filter(Boolean);
        hMetrics.classList.toggle('hidden', !clean.length);
        hMetrics.innerHTML = clean.join('');
      }
    };

    if (sel.kind === 'task') {
      const t = item;
      const humanTitle = humanizeTaskTitle(t.name) || t.name;
      title.textContent = humanTitle;
      title.title = t.name;
      const convId = t.assignee ? sw.members?.[t.assignee]?.conversation_id : '';
      chatBtn.classList.toggle('hidden', !convId);
      if (convId) {
        chatBtn.textContent = 'Chat ↗';
        chatBtn.title = `Open @${t.assignee} chat`;
        chatBtn.onclick = () => N.api.openConversation(convId);
      }
      const pendingSet = pendingMembersSet(sw);
      const stLower = String(t.status || '').toLowerCase();
      const { bucket, sup, byp, supTargets, bypTask, bypGate, bypRec, bypSup, isGhost, stWord } = describeTaskLineage(
        t, Boolean(t.assignee && pendingSet.has(t.assignee)), computeSwarmLineage(sw)
      );
      const am = t.assignee ? (sw.members?.[t.assignee] || null) : null;
      const tel = taskTelemetry(t, sw.status, am);
      const usageIdx = buildUsageIndex(v.swarmUsage);
      const mTok = t.assignee ? (usageIdx.byMember.get(t.assignee) || 0) : 0;
      const statusDisp = (sup || bucket === 'superseded') ? 'Superseded'
        : (byp || bucket === 'bypassed') ? 'Bypassed' : stWord;
      setHeadChrome(stripeClassForBucket(bucket), taskPillClass(bucket), statusDisp, [
        t.assignee ? `<span>@${esc(t.assignee)}</span>` : '<span>Unclaimed</span>',
        mTok > 0 && `<span>${esc(formatTokens(mTok))} tok</span>`,
        tel.durationLabel && `<span>${esc(tel.durationLabel)}</span>`,
        `<span>Gen ${tel.genNum}</span>`,
      ]);
      const renderTaskJumpLink = (tn) => (sw.tasks?.[tn]
        ? btnHtml('btn-link', `data-jump-task="${esc(tn)}" title="${esc(tn)}"`, esc(humanizeTaskTitle(tn) || tn))
        : `<strong class="mono">${esc(tn)}</strong>`);
      const renderAccordJumpLink = (gid) => (sw.accords?.[gid]
        ? btnHtml('btn-link', `data-jump-accord="${esc(gid)}" title="${esc(gid)}"`, `Accord ${esc(gid)}`)
        : `<strong class="mono">Accord ${esc(gid)}</strong>`);
      let calloutHtml = '';
      if (sup || bypRec) {
        const jumpId = sup ? sup.name : bypRec;
        const msg = sup
          ? `Superseded — recovered by <strong>${esc(humanizeTaskTitle(sup.name))}</strong> (${esc(formatStatusLabel(sup.status).toLowerCase())}). Not blocking progress.`
          : `Bypassed — replaced by live lane via <strong>${esc(humanizeTaskTitle(bypRec))}</strong>${bypSup ? ` (supersedes ${esc(bypSup)})` : ''}.`;
        calloutHtml = tag('div', `inspector-callout ${sup ? 'info-recovery' : 'info-bypassed'}`,
          tag('span', 'inspector-callout-msg', msg)
          + tag('div', 'inspector-callout-actions', btnHtml('btn-secondary btn-sm', `data-jump-task="${esc(jumpId)}" title="${esc(jumpId)}"`, `Open ${esc(humanizeTaskTitle(jumpId))}`)));
      } else if (bucket === 'superseded') {
        const links = supTargets.map(renderTaskJumpLink).join(', ');
        const msg = links
          ? `Superseded by ${links}. Not blocking progress.`
          : 'Superseded. Not blocking progress.';
        const primaryTarget = supTargets.find((tn) => sw.tasks?.[tn]);
        calloutHtml = tag('div', 'inspector-callout info-recovery',
          tag('span', 'inspector-callout-msg', msg)
          + (primaryTarget ? tag('div', 'inspector-callout-actions', btnHtml('btn-secondary btn-sm', `data-jump-task="${esc(primaryTarget)}" title="${esc(primaryTarget)}"`, `Open ${esc(humanizeTaskTitle(primaryTarget) || primaryTarget)}`)) : ''));
      } else if (bucket === 'bypassed') {
        const bypParts = [
          bypTask ? renderTaskJumpLink(bypTask) : '',
          bypGate ? renderAccordJumpLink(bypGate) : '',
        ].filter(Boolean);
        const msg = bypParts.length
          ? `Bypassed by ${bypParts.join(' · ')}. Not blocking progress.`
          : 'Bypassed. Not blocking progress.';
        const jumpBtn = (bypTask && sw.tasks?.[bypTask])
          ? btnHtml('btn-secondary btn-sm', `data-jump-task="${esc(bypTask)}" title="${esc(bypTask)}"`, `Open ${esc(humanizeTaskTitle(bypTask) || bypTask)}`)
          : (bypGate && sw.accords?.[bypGate])
            ? btnHtml('btn-secondary btn-sm', `data-jump-accord="${esc(bypGate)}" title="${esc(bypGate)}"`, `Open ${esc(bypGate)}`)
            : '';
        calloutHtml = tag('div', 'inspector-callout info-bypassed',
          tag('span', 'inspector-callout-msg', msg)
          + (jumpBtn ? tag('div', 'inspector-callout-actions', jumpBtn) : ''));
      } else if (bucket === 'skipped' || bucket === 'cancelled') {
        const reasonTxt = t.resolution_reason ? redactPaths(t.resolution_reason) : `Task was ${bucket}.`;
        calloutHtml = tag('div', 'inspector-callout info-bypassed',
          tag('span', 'inspector-callout-msg', `${esc(formatStatusLabel(bucket))} — ${esc(reasonTxt)} Not blocking progress.`));
      } else if (bucket === 'failed' || bucket === 'blocked') {
        const msg = hasBlockingDissent(t) ? 'Blocking witness dissent recorded.'
          : (t.resolution_reason ? redactPaths(t.resolution_reason) : `Task is ${formatStatusLabel(t.status).toLowerCase()}.`);
        calloutHtml = tag('div', `inspector-callout${bucket === 'blocked' ? ' warn' : ''}`,
          `<span>${esc(msg)}</span>${btnHtml('btn-secondary btn-sm', 'id="btn-sw-diagnose"', 'Ask Antigravity to diagnose')}`);
      }
      const orphanHint = !isGhost ? getActiveOrphanHints(sw).find((h) => h && h.task_name === t.name) : null;
      let orphanBannerHtml = '';
      if (orphanHint) {
        const covTasks = Array.isArray(orphanHint.covered_by_tasks) ? orphanHint.covered_by_tasks.filter(Boolean) : [];
        const covPaths = Array.isArray(orphanHint.covered_paths) ? orphanHint.covered_paths.filter(Boolean) : [];
        const covTasksHtml = covTasks.map(renderTaskJumpLink).join(', ') || 'accepted tasks';
        const covPathsHtml = covPaths.length
          ? ` (${covPaths.map((p) => `<code class="mono">${esc(p)}</code>`).join(', ')})`
          : '';
        orphanBannerHtml = tag('div', 'inspector-callout info-recovery inspector-orphan-banner',
          tag('span', 'inspector-callout-msg', `Owned paths already covered by ${covTasksHtml}${covPathsHtml}.`)
          + tag('div', 'inspector-callout-actions', btnHtml('btn-primary btn-sm',
            `id="btn-sw-skip-superseded" data-task-action="skip-superseded" data-superseded-by="${esc(covTasks.join(','))}"`,
            'Skip as superseded')),
          'id="sw-orphan-hint-banner"');
      }
      const canMutateTask = !sw.archived && sw.status !== 'completed' && sw.status !== 'cancelled' && sw.status !== 'pruned';
      const isHeld = stLower === 'waiting_hold';
      const isSkipHoldEligible = ['unclaimed', 'waiting_deps', 'waiting_gate', 'waiting_paths', 'waiting_hold'].includes(stLower);
      const isCancelEligible = ['active', 'leased', 'reported', 'reviewed'].includes(stLower);
      let surgeryHtml = '';
      if (canMutateTask && isSkipHoldEligible) {
        const holdNote = isHeld && t.hold_reason
          ? `<div class="muted-text inspector-hold-note">Held: ${esc(redactPaths(t.hold_reason))}</div>` : '';
        surgeryHtml = `<div class="inspector-section inspector-surgery-bar" id="sw-task-surgery-bar">`
          + `<div class="inspector-surgery-actions">`
          + btnHtml('btn-secondary btn-sm', 'id="btn-sw-task-skip" data-task-action="skip"', 'Skip task')
          + (isHeld
            ? btnHtml('btn-primary btn-sm', 'id="btn-sw-task-resume" data-task-action="resume"', 'Resume')
            : btnHtml('btn-ghost btn-sm', 'id="btn-sw-task-hold" data-task-action="hold"', 'Hold'))
          + `</div>`
          + `<label class="surgery-check"><input id="chk-sw-task-cascade" type="checkbox"> <span>Also bypass downstream</span></label>`
          + `${holdNote}</div>`;
      } else if (canMutateTask && isCancelEligible) {
        surgeryHtml = `<div class="inspector-section inspector-surgery-bar" id="sw-task-surgery-bar">`
          + `<div class="inspector-surgery-actions">`
          + btnHtml('btn-danger-soft btn-sm', 'id="btn-sw-task-cancel" data-task-action="cancel-arm"', 'Cancel task')
          + `</div>`
          + `<div id="sw-task-cancel-confirm" class="inspector-cancel-confirm hidden">`
          + `<div class="inspector-cancel-msg">Release active lease${t.assignee ? ` held by @${esc(t.assignee)}` : ''} and mark task cancelled?</div>`
          + `<label class="surgery-check"><input id="chk-sw-task-cancel-cascade" type="checkbox"> <span>Also bypass downstream</span></label>`
          + `<div class="inspector-surgery-actions">`
          + btnHtml('btn-danger btn-sm', 'id="btn-sw-task-cancel-confirm" data-task-action="cancel-confirm"', 'Cancel &amp; release leases')
          + btnHtml('btn-ghost btn-sm', 'id="btn-sw-task-cancel-abort" data-task-action="cancel-abort"', 'Keep running')
          + `</div></div></div>`;
      }
      const modMeta = am ? resolveModelMeta(v.models, am.model_enum, am.model_label, am.bucket_id) : null;
      const modTip = formatModelTooltip(modMeta);
      const modHtml = am
        ? `<div class="inspector-model-val"${modTip ? ` title="${esc(modTip)}"` : ''}>${memberModelBadgeHtml(am)}<span>${esc(tel.modelDisplay || 'Default model')}</span></div>`
        : '<span class="muted-text">Unassigned</span>';
      const hostVal = am?.transport === 'comlink' ? esc(am.comlink_peer || 'connected') : 'Local';
      const witHtml = tel.witnessPips.length
        ? `<div class="inspector-pills">${tel.witnessPips.map((p) => {
          const pCls = p.state === 'approve' ? 'pill-ok' : p.state === 'dissent' ? 'pill-err' : '';
          return pill(pCls, `@${p.name}`, `${p.state}`);
        }).join('')}</div>`
        : '<span class="muted-text">None</span>';
      const metaGridHtml = '<div class="inspector-meta-grid">'
        + `<div><div class="inspector-label">Model</div><div class="inspector-val">${modHtml}</div></div>`
        + `<div><div class="inspector-label">Host</div><div class="inspector-val mono">${hostVal}</div></div>`
        + `<div><div class="inspector-label">Witnesses</div><div class="inspector-val">${witHtml}</div></div>`
        + `<div><div class="inspector-label">Task ID</div><div class="inspector-val mono muted-text" title="${esc(t.name)}">${esc(t.name)}</div></div>`
        + '</div>';
      const ghostLinksRows = [];
      if (supTargets.length) {
        ghostLinksRows.push(['Superseded by', supTargets.map(renderTaskJumpLink).join(', ')]);
      }
      if (bypTask || bypGate || byp) {
        const bypEls = [];
        if (bypTask) bypEls.push(renderTaskJumpLink(bypTask));
        if (bypRec && bypRec !== bypTask) bypEls.push(renderTaskJumpLink(bypRec));
        if (bypGate) bypEls.push(renderAccordJumpLink(bypGate));
        if (bypEls.length) ghostLinksRows.push(['Bypassed by', bypEls.join(' · ')]);
      }
      const receipt = t.lifecycle_receipt || t.receipt || null;
      if (receipt && typeof receipt === 'object') {
        const hasSig = Boolean(receipt.signature && String(receipt.signature).trim());
        const sigPill = pill(hasSig ? 'pill-ok' : 'pill-warn', hasSig ? 'Signed receipt' : 'Unsigned receipt');
        const actorHtml = receipt.actor ? ` <span class="muted-text">by @${esc(receipt.actor)}</span>` : '';
        const sigHex = hasSig
          ? ` <span class="mono muted-text" title="${esc(receipt.signature)}">${esc(shortHexEdge(receipt.signature))}</span>` : '';
        const transitionHtml = (receipt.from_status || receipt.to_status)
          ? ` <span class="muted-text">(${esc(receipt.from_status || '—')} → ${esc(receipt.to_status || '—')})</span>` : '';
        ghostLinksRows.push(['Lifecycle receipt', `${sigPill}${actorHtml}${sigHex}${transitionHtml}`]);
      } else if (['skipped', 'cancelled', 'superseded', 'bypassed'].includes(stLower)) {
        ghostLinksRows.push(['Lifecycle receipt', pill('', 'No signed receipt')]);
      }
      const extraPrim = [
        sup ? ['Recovered by', `${sup.name} (${formatStatusLabel(sup.status).toLowerCase()})`]
          : bypRec ? ['Replaced via', `${bypRec}${bypSup ? ` (supersedes ${bypSup})` : ''}`] : null,
        isHeld && t.hold_reason && ['Hold reason', t.hold_reason],
        t.purpose && ['Purpose', t.purpose],
        t.acceptance_criteria && ['Acceptance', t.acceptance_criteria],
        t.missing_obligations?.length && ['Missing', t.missing_obligations.join(' · ')],
      ].filter(Boolean);
      const extraRowsHtml = [
        ...ghostLinksRows,
        ...extraPrim.map(([k, val]) => [k, esc(redactPaths(val))]),
      ];
      const extraKv = extraRowsHtml.length ? `<div class="kv-grid" style="margin-bottom:0;">${kvDivs(extraRowsHtml)}</div>` : '';
      const ownedPathsRow = chipRow('Write Leases', (t.owned_paths || []).map((p) => {
        const u = N.api.resolveOwnedPathUri(p, sw.workspace_uris);
        return u && window.sidecar?.ui?.toggleAuxPane ? btnHtml('path-chip mono', `data-open-file="${esc(u)}" title="Open in native viewer"`, `${esc(p)} ↗`) : pill('mono', p);
      }).join(''));
      const childIds = Array.from(new Set([...(t.delegated_child_swarm_id ? [t.delegated_child_swarm_id] : []), ...(t.child_swarm_ids || [])]));
      const childSwarmsRow = chipRow('Sub-swarms', childIds.map((cid, idx) => {
        const sum = resolveChildSummary(sw, cid);
        const badgeTxt = `${formatSubSwarmBadge(sw, cid, idx + 1)}${sum?.status ? ` · ${sum.status}` : ''} ↗`;
        const pBtn = sum?.status === 'active' ? btnHtml('btn-danger-soft btn-sm',
          `data-prune-child-swarm="${esc(cid)}" data-prune-child-title="${esc(sum?.title || cid)}"`, 'Prune Branch') : '';
        return tag('span', 'child-swarm-chip-wrap', btnHtml('path-chip tnum', `data-open-child-swarm="${esc(cid)}"`, esc(badgeTxt)) + pBtn);
      }).join(''));
      const artStr = Object.entries(t.artifacts || {})
        .map(([s, ref]) => `${s}: ${(ref.Digest || ref.digest || '').slice(0, 14)}`).join(', ') || '—';
      const tech = [
        ['Task name', t.name],
        ['Dissent policy', t.dissent_policy || 'block'], ['Cost tier', t.cost_tier || 'default'],
        ['Protocol ID', t.protocol_id || '—'], ['Protocol head', t.protocol_head || '—'],
        ['Result hash', t.result_hash || '—'], ['Artifacts', artStr],
      ];
      if (sup && t.resolution_reason) tech.unshift(['Closeout note', redactPaths(t.resolution_reason)]);
      if (receipt && typeof receipt === 'object') {
        if (receipt.authority_pub_id) tech.push(['Receipt authority', receipt.authority_pub_id]);
        if (receipt.signature) tech.push(['Receipt signature', receipt.signature]);
      }
      const revHtml = subList('Witness reviews', (t.reviews || []).map((r) => {
        const d = isReviewDissent(r);
        const h = r.receipt_hash || r.review_hash || '';
        const n = r.assessment || r.rationale || '';
        return `<div class="stripe-card ${d ? 'stripe-err' : 'stripe-ok'}" style="margin-bottom:6px;">`
          + `<div class="board-head"><div class="board-head-left"><span class="board-author">@${esc(r.witness)}</span>`
          + `${pill(d ? 'pill-err' : 'pill-ok', d ? 'Dissent' : 'Approved')}</div>`
          + `${h ? `<span class="board-time mono" title="${esc(h)}">${esc(shortHexEdge(h))}</span>` : ''}</div>`
          + `${n ? `<div class="event-detail">${esc(redactPaths(n))}</div>` : ''}</div>`;
      }).join(''));
      const repHtml = t.report_summary ? subList('Work report', tag('pre', 'output-pre', esc(redactPaths(t.report_summary)))) : '';
      const diagBtn = btnHtml('btn-ghost btn-sm', 'id="btn-sw-diagnose"', 'Ask Antigravity to diagnose');
      const supDiag = sup ? tag('div', 'inspector-tech-actions', diagBtn) : '';
      body.innerHTML = `${calloutHtml}${orphanBannerHtml}${surgeryHtml}${metaGridHtml}${extraKv}${ownedPathsRow}${childSwarmsRow}${revHtml}${repHtml}${techDetails(tech, supDiag)}`;
      N.gyro?.scan?.(body);
      const runTaskSurgery = async (triggerBtn, execFn, okMsg, fallbackErr) => {
        if (triggerBtn) triggerBtn.disabled = true;
        try {
          const resp = await execFn();
          if (resp?.swarm) applySurgeryResponse(resp);
          else await refreshSwarmView({ priority: 'high' });
          N.ui?.showToast?.(okMsg, { variant: 'ok' });
        } catch (err) {
          N.ui?.showToast?.(redactPaths(err?.message || fallbackErr), { variant: 'err' });
        } finally {
          if (triggerBtn) triggerBtn.disabled = false;
        }
      };
      body.onclick = (e) => {
        if (e.target.closest('#btn-sw-diagnose')) {
          return handoff(buildTaskDiagnosePrompt(sw, t), sw.coordinator_conversation_id || convId || N.api.currentConvId(), `Diagnose ${t.name}`);
        }
        const actBtn = e.target.closest('[data-task-action]');
        if (actBtn) {
          const action = actBtn.dataset.taskAction;
          if (action === 'skip') {
            const cascade = Boolean(body.querySelector('#chk-sw-task-cascade')?.checked);
            return runTaskSurgery(actBtn, () => apiSkipTask(sw.swarm_id, t.name, { cascade }), `Skipped "${humanTitle}".`, 'Could not skip task.');
          }
          if (action === 'skip-superseded') {
            const supList = String(actBtn.dataset.supersededBy || '').split(',').map((x) => x.trim()).filter(Boolean);
            const cascade = Boolean(body.querySelector('#chk-sw-task-cascade')?.checked);
            const reason = supList.length ? `superseded by ${supList.join(', ')}` : 'superseded';
            return runTaskSurgery(actBtn, () => apiSkipTask(sw.swarm_id, t.name, { supersededBy: supList, cascade, reason }), `Marked "${humanTitle}" as superseded.`, 'Could not supersede task.');
          }
          if (action === 'hold') {
            return runTaskSurgery(actBtn, () => apiHoldTask(sw.swarm_id, t.name, {}), `Held "${humanTitle}".`, 'Could not hold task.');
          }
          if (action === 'resume') {
            return runTaskSurgery(actBtn, () => apiResumeTask(sw.swarm_id, t.name, {}), `Resumed "${humanTitle}".`, 'Could not resume task.');
          }
          if (action === 'cancel-arm') {
            actBtn.classList.add('hidden');
            body.querySelector('#sw-task-cancel-confirm')?.classList.remove('hidden');
            return;
          }
          if (action === 'cancel-abort') {
            body.querySelector('#sw-task-cancel-confirm')?.classList.add('hidden');
            body.querySelector('#btn-sw-task-cancel')?.classList.remove('hidden');
            return;
          }
          if (action === 'cancel-confirm') {
            const cascade = Boolean(body.querySelector('#chk-sw-task-cancel-cascade')?.checked);
            return runTaskSurgery(actBtn, () => apiCancelTask(sw.swarm_id, t.name, { cascade }), `Cancelled "${humanTitle}".`, 'Could not cancel task.');
          }
        }
        for (const [s, fn] of [
          ['[data-jump-task]', (el) => selectAndFocusSwarmTask(sw, el.dataset.jumpTask)],
          ['[data-jump-accord]', (el) => selectAndFocusSwarmAccord(sw, el.dataset.jumpAccord)],
          ['[data-open-file]', (el) => N.api.openWorkspaceFile(el.dataset.openFile)],
          ['[data-open-child-swarm]', (el) => selectSwarm(el.dataset.openChildSwarm)],
          ['[data-prune-child-swarm]', (el) => promptPruneSwarm(el.dataset.pruneChildSwarm, el.dataset.pruneChildTitle, sw.swarm_id)],
        ]) {
          const hit = e.target.closest(s);
          if (hit) return fn(hit);
        }
      };
      return;
    }

    chatBtn.classList.add('hidden');
    const a = item;
    const [isS, win, b] = [isSealedAccordPrivacy(a.privacy), accordWinner(a), accordBucket(a)];
    title.textContent = humanizeTaskTitle(a.gate_id) || a.gate_id;
    title.title = a.gate_id;
    const privLbl = a.privacy === 'threshold_paillier'
      ? `Threshold Paillier (${a.threshold_t || 2},${a.threshold_n || (a.threshold_authorities || []).length || '?'})`
      : a.privacy === 'two_phase_sealed' ? 'Two-Phase Sealed Paillier' : isS ? 'Sealed Paillier' : 'Public';
    setHeadChrome(
      stripeClassForBucket(b, { sealed: isS }),
      pillClassForBucket(b, { sealed: isS, accord: true }),
      formatStatusLabel(a.phase || 'open'),
      [
        `<span>${accordVoterCount(a)}/${(a.voters || []).length} voted</span>`,
        `<span>${esc(privLbl)}</span>`,
        win && `<span>Winner: ${esc(win)}</span>`,
      ]
    );
    const prim = [
      ['Gate ID', a.gate_id],
      ['Status', formatStatusLabel(a.phase || 'open')], win && ['Winner', win],
      ['Privacy', privLbl], ['Voters', (a.voters || []).map((v) => `@${v}`).join(', ') || '—'], a.purpose && ['Purpose', a.purpose],
    ].filter(Boolean);
    const tMap = Object.fromEntries((a.outcome?.tallies || []).map((t) => [t.option_id, t]));
    const optHtml = subList('Options &amp; tally', (a.options || []).map((o) => {
      const t = tMap[o.id];
      const dq = t?.disqualification_reasons?.length ? `Disqualified: ${t.disqualification_reasons.join(', ')}` : '';
      const guard = o.require_evidence_tasks?.length
        ? `Requires ${o.require_evidence_tasks.join(', ')}${t ? ` (${t.guard_passed ? 'passed' : 'failed'})` : ''}` : '';
      const stStripe = win === o.id ? 'stripe-ok' : (dq || t?.veto_effective) ? 'stripe-err' : 'stripe-muted';
      const stPillCls = win === o.id ? 'pill-ok' : (dq || t?.veto_effective) ? 'pill-err' : '';
      return `<div class="stripe-card ${stStripe}" style="margin-bottom:6px;">`
        + `<div class="board-head"><div class="board-head-left"><strong>${esc(o.id)}</strong>`
        + `${o.title && o.title !== o.id ? `<span class="muted-text">${esc(o.title)}</span>` : ''}</div>`
        + `${t ? pill(stPillCls, `${t.approve_count} vote${t.approve_count === 1 ? '' : 's'}${t.veto_effective ? ' · Vetoed' : ''}`) : ''}</div>`
        + `${(guard || dq) ? `<div class="event-detail">${esc([guard, dq].filter(Boolean).join(' · '))}</div>` : ''}</div>`;
    }).join(''));
    const balHtml = subList('Cast ballots', (a.ballots || []).map((bl) => evRow(
      `@${esc(bl.voter)} ${bl.sealed ? pill('pill-sealed', 'Sealed ballot') : pill('pill-info', bl.option_id || '')}`,
      esc((bl.receipt_hash || '').slice(0, 10)), bl.rationale ? esc(bl.rationale) : '', 'muted-text mono'
    )).join(''));
    const vetoHtml = subList('Vetoes', (a.vetoes || []).map((v) => evRow(
      `@${esc(v.voter)} vetoed <strong>${esc(v.option_id)}</strong>`,
      esc((v.receipt_hash || '').slice(0, 10)), v.reason ? esc(v.reason) : '', 'muted-text mono'
    )).join(''));
    const tampMsg = a.tampered_rationales > 0
      ? `${a.tampered_rationales} tampered rationale${a.tampered_rationales === 1 ? '' : 's'} discarded during post-tally check.` : '';
    const ratItems = [
      a.rationale_release_suppressed_reason ? tag('div', 'muted-text', esc(a.rationale_release_suppressed_reason)) : '',
      tampMsg ? tag('div', 'inline-banner err', tampMsg, 'style="margin:6px 0;"') : '',
      ...(a.released_rationales || []).map((r, i) => evRow(
        r.author ? `@${esc(r.author)}` : `Voter #${i + 1}`, r.verified ? 'Hash verified' : 'Unverified',
        esc(redactPaths(r.text || '')), `pill ${r.verified ? 'pill-ok' : 'pill-err'}`
      )),
    ].join('');
    const rulesStr = [
      `veto=${Boolean(a.allow_veto)}`, `proposals=${Boolean(a.allow_proposals)}`, isS && `proof_ok=${Boolean(a.sealed_proof_ok)}`,
    ].filter(Boolean).join(' · ');
    const callout = b === 'failed' ? tag('div', 'inspector-callout',
      `<span>Accord ${esc(formatStatusLabel(a.phase).toLowerCase())}.</span>`
      + btnHtml('btn-secondary btn-sm', 'id="btn-sw-accord-diagnose"', 'Ask Antigravity to diagnose')) : '';
    body.innerHTML = callout + kvGrid(prim, '') + optHtml + balHtml + vetoHtml + subList('Verified rationales', ratItems)
      + techDetails([['Gate ID', a.gate_id], ['Outcome hash', accordOutcomeHash(a) || '—'], ['Rules', rulesStr]]);
    body.onclick = (e) => {
      if (!e.target.closest('#btn-sw-accord-diagnose')) return;
      handoff(
        `Diagnose ${a.phase} Accord "${a.gate_id}" in swarm "${sw.title || sw.swarm_id}" `
          + `(${a.purpose || 'decision gate'}). Summarize ballot/veto conflicts and suggest how to resolve.`,
        sw.coordinator_conversation_id || N.api.currentConvId(), `Diagnose Accord ${a.gate_id}`
      );
    };
  }

  function closeSwarmInspector() {
    ensureUiState();
    const v = view();
    if (!v.selectedSwarmItem) return false;
    if (hasStore()) dispatch(N.actions.itemSelected(null));
    else S.selectedSwarmItem = null;
    ensureGraph().setSelectedKey(null);
    if (!isStoreSubscribed()) {
      renderSwarmDetailInspector();
      if (v.overviewMode === 'list') renderSwarmList(v.activeSwarm);
    }
    requestAnimationFrame(() => ensureGraph().resize());
    return true;
  }

  function buildBoardEntryHtml(e) {
    if (e.kind === 'system') {
      return `<article class="board-entry system-line stripe-card stripe-muted" data-seq="${e.seq}">`
        + `<span>${esc(redactPaths(e.text || formatActionLabel(e.action || 'system')))}</span>`
        + `<span class="board-time tnum">#${e.seq} · ${esc(formatShortTime(e.timestamp))}</span></article>`;
    }
    const [isCommit, act, txt, intent] = [
      e.kind === 'commitment', (e.action || '').toLowerCase(), (e.text || '').toLowerCase(), (e.intent || '').toLowerCase(),
    ];
    const isOk = act.includes('accept') || act.includes('resolved') || act.includes('completed')
      || (act.includes('witness') && txt.includes('approved'));
    const isErr = ['reject', 'dissent', 'veto', 'failed', 'deadlocked'].some((w) => act.includes(w))
      || (act.includes('witness') && txt.includes('dissented'));
    const isSealed = act.includes('sealed') || act.includes('threshold');
    const isWarn = act.includes('incomplete') || act.includes('blocked') || act.includes('escalat')
      || act.includes('anneal') || act.includes('cascad') || intent === 'critique';
    const stripeCls = isCommit
      ? (isOk ? 'stripe-ok' : isErr ? 'stripe-err' : isSealed ? 'stripe-sealed' : isWarn ? 'stripe-warn' : 'stripe-active')
      : (intent === 'critique' ? 'stripe-warn' : (intent === 'contract' || intent === 'request_reply') ? 'stripe-active' : 'stripe-muted');
    const verdictCls = !isCommit ? '' : isOk ? 'verdict-ok' : isErr ? 'verdict-err' : isSealed ? 'verdict-sealed' : '';
    const pillCls = isOk ? 'pill-ok' : isErr ? 'pill-err' : isSealed ? 'pill-sealed' : isWarn ? 'pill-warn' : (isCommit ? 'pill-info' : '');
    const badgeHtml = isCommit
      ? pill(pillCls, formatActionLabel(e.action))
      : (e.intent ? pill(pillCls, sentenceCase(e.intent)) : '');
    const metricBtn = (cls, attr, label, tip = '') =>
      `<button type="button" class="h-metric-btn ${cls}" ${attr}${tip ? ` title="${esc(tip)}"` : ''}>${label}</button>`;
    const jumpMetric = (k, v, prefix) => (v
      ? metricBtn('', `data-board-jump-kind="${k}" data-board-jump-id="${esc(v)}"`, `${prefix}: ${esc(humanizeTaskTitle(v) || v)}`, `${prefix}: ${v} (click to inspect)`)
      : '');
    const metrics = [
      jumpMetric('task', e.task_name, 'Task'),
      jumpMetric('accord', e.accord_gate_id, 'Accord'),
      e.channel && metricBtn('board-chan-tag mono', `data-board-pick-channel="${esc(e.channel)}"`, `#${esc(e.channel)}`, `Filter #${e.channel}`),
      e.thread_id && metricBtn('mono', `data-board-pick-thread="${esc(e.thread_id)}"`, `thread:${esc(trim(e.thread_id, 14))}`, `Filter thread ${e.thread_id}`),
      e.digest && `<span class="mono" title="SHA-256: ${esc(e.digest)}">sha:${esc(shortHexEdge(e.digest))}</span>`,
      e.head && `<span class="mono" title="Head: ${esc(e.head)}">head:${esc(shortHexEdge(e.head))}</span>`,
      e.receipt_hash && `<span class="mono" title="Receipt: ${esc(e.receipt_hash)}">rcpt:${esc(shortHexEdge(e.receipt_hash))}</span>`,
      e.mentions?.length && `<span>to ${esc(e.mentions.map((m) => `@${m}`).join(', '))}</span>`,
    ].filter(Boolean);
    return `<article class="board-entry stripe-card ${stripeCls}${isCommit ? ` commitment ${verdictCls}` : ''}" data-seq="${e.seq}">`
      + `<div class="board-head"><div class="board-head-left"><span class="board-author">@${esc(e.author)}</span>${badgeHtml}</div>`
      + `<span class="board-time tnum" title="#${e.seq}">${esc(formatShortTime(e.timestamp))} · #${e.seq}</span></div>`
      + `<div class="board-body">${highlightMentions(esc(redactPaths(e.text || '')))}</div>${hMetricsHtml(metrics)}</article>`;
  }

  function renderFacetBar(box, slot, sig, items, cur, attr, allLbl, fmtItem) {
    if (sameDomKey(box, slot, sig)) return;
    box.classList.toggle('hidden', !items.length);
    if (!items.length) {
      box.innerHTML = '';
      return;
    }
    box.innerHTML = [
      btnHtml(`facet-pill${!cur ? ' active' : ''}`, `${attr}="" aria-pressed="${!cur}"`, allLbl),
      ...items.map((v) => btnHtml(`facet-pill mono${cur === v ? ' active' : ''}`, `${attr}="${esc(v)}" aria-pressed="${cur === v}"`, fmtItem(v))),
    ].join('');
  }

  function renderSwarmBoard() {
    ensureUiState();
    const v = view();
    const [sw, feed] = [v.activeSwarm, qs('board-feed')];
    if (!sw || !feed || !isSubTabVisible('subtab-board')) return;
    const uniqSorted = (arr) => Array.from(new Set(arr.filter(Boolean))).sort();
    const entries = v.boardEntries || [];
    const channels = uniqSorted(entries.map((e) => e.channel));
    const threads = uniqSorted(entries.filter((e) => !v.boardChannel || e.channel === v.boardChannel).map((e) => e.thread_id));
    const [facetBar, chanBox, threadBox] = [qs('board-facet-bar'), qs('board-channel-pills'), qs('board-thread-pills')];
    if (facetBar && chanBox && threadBox) {
      facetBar.classList.toggle('hidden', !channels.length && !threads.length);
      renderFacetBar(chanBox, 'chan', `${sw.swarm_id}|${v.boardChannel}|${channels.join(',')}`,
        channels, v.boardChannel, 'data-filter-channel', 'All channels', (c) => `#${esc(c)}`);
      renderFacetBar(threadBox, 'thread', `${sw.swarm_id}|${v.boardChannel}|${v.boardThread}|${threads.join(',')}`,
        threads, v.boardThread, 'data-filter-thread', 'All threads', (t) => `thread:${esc(trim(t, 16))}`);
    }
    const memberNames = Object.keys(sw.members || {}).sort();
    const dlSig = memberNames.join(',');
    const dlEl = qs('board-members-datalist');
    if (dlEl && !sameDomKey(dlEl, 'dl', dlSig)) {
      dlEl.innerHTML = memberNames.map((m) => `<option value="@${esc(m)}">`).join('');
    }
    const rawQ = (qs('board-filter-text')?.value ?? v.boardFilterText ?? '').trim().toLowerCase();
    const tokens = rawQ ? rawQ.split(/\s+/) : [];
    const authTok = tokens.find((tok) => tok.startsWith('@') && tok.length > 1 && memberNames.some((m) => `@${m.toLowerCase()}` === tok));
    const [authMatch, textMatch] = [authTok ? authTok.slice(1) : '', tokens.filter((tok) => tok !== authTok).join(' ')];
    const filtered = entries.filter((e) => {
      if ((v.boardKind === 'commitment' && e.kind !== 'commitment') || (v.boardKind === 'chat' && e.kind !== 'chat')) return false;
      if ((v.boardChannel && e.channel !== v.boardChannel) || (v.boardThread && e.thread_id !== v.boardThread)) return false;
      if (authMatch && String(e.author || '').toLowerCase() !== authMatch) return false;
      return !textMatch || `@${e.author} ${e.action || ''} ${e.channel || ''} ${e.thread_id || ''} `
        .concat(`${e.intent || ''} ${e.task_name || ''} ${e.accord_gate_id || ''} ${e.text || ''}`).toLowerCase().includes(textMatch);
    });
    const [winBar, winInfo, btnAll] = [qs('board-window-bar'), qs('board-window-info'), qs('btn-board-show-all')];
    const filterKey = `${sw.swarm_id}|${v.boardKind}|${v.boardChannel}|${v.boardThread}|${rawQ}|${v.boardShowAll}`;
    let feedState = domKeyCache?.get(feed);
    if (!feedState) {
      feedState = { boardKey: '', boardSeq: 0 };
      domKeyCache?.set(feed, feedState);
    }
    if (!filtered.length) {
      winBar?.classList.add('hidden');
      hide('btn-board-jump-latest');
      if (feedState.boardKey !== `${filterKey}|empty`) {
        feedState.boardKey = `${filterKey}|empty`;
        feedState.boardSeq = 0;
        feed.innerHTML = emptyHint('No board entries match this filter.');
      }
      return;
    }
    const winSz = 200;
    const clipped = !v.boardShowAll && filtered.length > winSz;
    const visible = clipped ? filtered.slice(-winSz) : filtered;
    winBar?.classList.toggle('hidden', filtered.length <= winSz);
    if (filtered.length > winSz) {
      if (winInfo) winInfo.textContent = clipped ? `Showing latest ${visible.length} of ${filtered.length} entries` : `Showing all ${filtered.length} entries`;
      if (btnAll) btnAll.textContent = clipped ? `Show all ${filtered.length}` : `Show latest ${winSz}`;
    }
    const tailSeq = visible[visible.length - 1].seq;
    if (filterKey === feedState.boardKey && feedState.boardSeq > 0) {
      if (tailSeq === feedState.boardSeq && visible.length === feed.children.length) return;
      const fresh = tailSeq > feedState.boardSeq ? visible.filter((e) => e.seq > feedState.boardSeq) : [];
      if (fresh.length && !clipped) {
        const tpl = document.createElement('template');
        tpl.innerHTML = fresh.map(buildBoardEntryHtml).join('');
        feed.appendChild(tpl.content);
        feedState.boardSeq = tailSeq;
      } else if (fresh.length && clipped && visible.length <= winSz) {
        const tpl = document.createElement('template');
        tpl.innerHTML = fresh.map(buildBoardEntryHtml).join('');
        feed.appendChild(tpl.content);
        while (feed.children.length > winSz) feed.removeChild(feed.firstElementChild);
        feedState.boardSeq = tailSeq;
      } else {
        feed.innerHTML = visible.map(buildBoardEntryHtml).join('');
        feedState.boardKey = filterKey;
        feedState.boardSeq = tailSeq;
      }
    } else {
      feed.innerHTML = visible.map(buildBoardEntryHtml).join('');
      feedState.boardKey = filterKey;
      feedState.boardSeq = tailSeq;
    }
    if (v.boardAutoScroll) {
      feed.scrollTop = feed.scrollHeight;
      hide('btn-board-jump-latest');
    }
  }

  function renderSwarmMembers() {
    ensureUiState();
    const v = view();
    const [sw, list, activeEl] = [v.activeSwarm, qs('members-list'), document.activeElement];
    if (!sw || !list || (activeEl && list.contains(activeEl) && activeEl.tagName === 'SELECT') || !isSubTabVisible('subtab-members')) return;
    const rank = { working: 0, waiting: 1, killed: 2 };
    const allM = Object.values(sw.members || {}).sort((a, b) => (a.name === 'coordinator' ? -1 : b.name === 'coordinator' ? 1
      : ((rank[a.state] ?? 1) - (rank[b.state] ?? 1)) || a.name.localeCompare(b.name)));
    const [stF, q] = [v.memberStateFilter || 'all', (qs('mem-filter-text')?.value ?? v.memberFilterText ?? '').trim().toLowerCase()];
    hide('members-toolbar', allM.length <= 4 && stF === 'all' && !q);
    const activeByA = {};
    const doneByA = {};
    const reviewsByW = {};
    for (const t of Object.values(sw.tasks || {})) {
      if (t.assignee && (t.status === 'active' || t.status === 'reported')) activeByA[t.assignee] = t;
      if (t.assignee && t.status === 'accepted') doneByA[t.assignee] = (doneByA[t.assignee] || 0) + 1;
      for (const r of (t.reviews || [])) if (r?.witness) reviewsByW[r.witness] = (reviewsByW[r.witness] || 0) + 1;
    }
    const pendingSet = pendingMembersSet(sw);
    const filtered = allM.filter((m) => (stF !== 'working' || m.state === 'working') && (!q
      || `@${m.name} ${m.role} ${m.model_label || ''} ${m.bucket_id || ''} ${m.original_model || ''} ${activeByA[m.name]?.name || ''} ${m.state || ''}`.toLowerCase().includes(q)));
    const mSig = (v.models || []).map((x) => [x.model_enum || '', x.bucket_id || '', x.quota_known ? Math.round(x.quota_pct || 0) : '',
      x.frozen ? 1 : 0, x.verifier_reserve_active ? 1 : 0, x.disabled ? 1 : 0, x.congestion_stale ? '' : (x.congestion_bucket || '')].join(':')).join(';');
    const memSig = filtered.map((m) => [m.name, m.state, m.model_enum || '', m.model_label || '', m.bucket_id || '',
      m.fallback_from_3p ? 1 : 0, m.original_model || '', m.horizontal_switches || 0, activeByA[m.name]?.name || '',
      pendingSet.has(m.name) ? 1 : 0, doneByA[m.name] || 0, reviewsByW[m.name] || 0].join(':')).join(',');
    const iconPack = N.ui?.getModelIconPack?.() || 'elements';
    const usageSig = usagePayloadSig(v.swarmUsage);
    const sig = `${sw.swarm_id}|${stF}|${q}|${iconPack}|${usageSig}|${mSig}|${sortedKeys(v.expandedMembers).join(',')}|${memSig}`;
    if (sameDomKey(list, 'members', sig)) {
      N.gyro?.scan?.(list);
      return;
    }
    if (!filtered.length) {
      list.innerHTML = emptyHint('No members match this filter.');
      return;
    }
    const usageIdx = buildUsageIndex(v.swarmUsage);
    list.innerHTML = filtered.map((m) => {
      const [leased, isCoord, isAlive, exp] = [activeByA[m.name], m.name === 'coordinator', m.state !== 'killed', hasFlag(v.expandedMembers, m.name)];
      const hasAttn = pendingSet.has(m.name);
      const curM = m.model_label || m.agent || 'Default model';
      const meta = resolveModelMeta(v.models, m.model_enum, m.model_label, m.bucket_id);
      const [mTip, mCmp] = [formatModelTooltip(meta), meta ? formatModelMetaCompact(meta) : ''];
      const mDisp = `${shortModelLabel(curM)}${mCmp ? ` [${mCmp}]` : ''}`;
      const peerTag = m.transport === 'comlink' ? compactHostTag(m) : '';
      const mTok = usageIdx.byMember.get(m.name) || 0;
      const stripeCls = !isAlive ? 'stripe-muted'
        : hasAttn ? 'stripe-warn'
        : m.state === 'working' ? 'stripe-active'
        : m.role === 'verifier' ? 'stripe-ok'
        : (isCoord && sw.status === 'active') ? 'stripe-active'
        : 'stripe-muted';
      const statePill = !isAlive ? pill('', 'Removed')
        : hasAttn ? pill('pill-warn', 'Needs input')
        : m.state === 'working' ? pill('pill-info', 'Working')
        : m.role === 'verifier' ? pill('pill-ok', 'Verifier · Idle')
        : isCoord ? pill(sw.status === 'active' ? 'pill-info' : '', 'Coordinator')
        : pill('', 'Parked');
      const fbBadge = m.fallback_from_3p
        ? pill('pill-warn', '3P→G', `Fallback from ${m.original_model || '3P'} to Google (${curM}) due to 3P quota exhaustion`) : '';
      const taskDur = leased ? taskDurationLabel(leased, sw.status) : '';
      const metricItems = [
        leased ? `<span title="Raw task: ${esc(leased.name)}">Task: ${esc(humanizeTaskTitle(leased.name) || leased.name)}</span>`
          : (m.role === 'verifier' && reviewsByW[m.name]) ? `<span>${reviewsByW[m.name]} review${reviewsByW[m.name] === 1 ? '' : 's'} signed</span>`
          : doneByA[m.name] ? `<span>${doneByA[m.name]} accepted</span>` : '',
        `<span class="member-model-label"${mTip ? ` title="${esc(mTip)}"` : ''}>${esc(mDisp)}</span>`,
        mTok > 0 && `<span>${esc(formatTokens(mTok))} tok</span>`,
        peerTag && `<span class="mono" title="${esc(m.comlink_peer || 'comlink')}">${esc(peerTag)}</span>`,
        taskDur && `<span>${esc(taskDur)}</span>`,
        (!leased && m.state === 'waiting' && !mTok && m.role !== 'verifier') && '<span>0 token idle</span>',
      ];
      let drawerHtml = '';
      if (exp) {
        let modelCtrl = `<span class="muted-text"${mTip ? ` title="${esc(mTip)}"` : ''}>${esc(curM)}${mCmp ? ` [${esc(mCmp)}]` : ''}</span>`;
        if (!isCoord && isAlive && v.models.length) {
          const isCur = (x) => x.label === curM || (m.model_enum && x.model_enum === m.model_enum);
          const opts = [
            ...(!v.models.some(isCur) ? [optTag(curM, mCmp ? `${curM} [${mCmp}]` : curM, true, mTip)] : []),
            ...v.models.map((mod) => optTag(mod.label || mod.model_enum || '',
              formatModelOptionLabel(mod) || mod.label || mod.model_enum || '', isCur(mod), formatModelTooltip(mod))),
          ];
          modelCtrl = `<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;"><label for="mod-sel-${esc(m.name)}">Model</label>`
            + `<select id="mod-sel-${esc(m.name)}" class="model-select" data-mem-model="${esc(m.name)}" `
            + `data-prev-model="${esc(meta?.label || curM)}"${mTip ? ` title="${esc(mTip)}"` : ''}>${opts.join('')}</select></div>`;
        }
        const eb = m.bucket_id || meta?.bucket_id || '';
        const swStamp = validTimestamp(m.last_model_switch_at) ? ` · ${formatShortTime(m.last_model_switch_at)}` : '';
        const mr = [
          ['State', formatStatusLabel(m.state || 'waiting'), false],
          ['Workspace', m.worktree?.branch ? `worktree (${m.worktree.branch})` : (m.workspace_mode || 'inherit'), true],
          ['Wake mode', m.wake_mode || 'mentions', true], ['Public ID', m.public_id ? `${m.public_id.slice(0, 18)}…` : '—', true],
          eb && ['Bucket', eb, true], m.fallback_from_3p && ['3P fallback', m.original_model ? `from ${m.original_model}` : 'active', true],
          m.horizontal_switches && ['Model switches', `${m.horizontal_switches}${swStamp}`, false],
          m.cost_tier && ['Cost tier', m.cost_tier, true], m.escalation_rung && ['Escalation', `rung ${m.escalation_rung}`, false],
          m.transport === 'comlink' && ['Comlink peer', m.comlink_peer || 'connected', true],
          (m.questions_answered || m.permissions_solved) && ['Zero-HITL', `${m.questions_answered || 0} Q&A · ${m.permissions_solved || 0} perms`, false],
        ].filter(Boolean);
        const act = !isCoord && isAlive
          ? tag('div', 'member-actions-row', `${modelCtrl}${btnHtml('btn-danger-soft btn-sm', `data-mem-kill="${esc(m.name)}"`, 'Remove member…')}`)
          : '';
        drawerHtml = tag('div', 'member-drawer', `${act}${kvGrid(mr, '', 'margin-bottom:0;')}`);
      }
      const hopBtn = m.conversation_id
        ? btnHtml('btn-secondary btn-sm member-hop-btn', `data-mem-open="${esc(m.conversation_id)}" aria-label="Open @${esc(m.name)} chat" `
            + `title="Open @${esc(m.name)} chat"`, 'Chat ↗') : '';
      return `<div class="member-item stripe-card ${stripeCls} state-${esc(m.state || 'waiting')}"><div class="member-summary">`
        + btnHtml('member-toggle', `data-mem-toggle="${esc(m.name)}" aria-expanded="${exp}"`,
            `${memberModelBadgeHtml(m)}<div class="member-summary-main"><div class="member-top-line">`
            + `<span class="member-name">@${esc(m.name)}</span>${statePill}${!isCoord && m.role !== 'verifier' ? `<span class="member-role">${esc(sentenceCase(m.role))}</span>` : ''}${fbBadge}</div>`
            + `${hMetricsHtml(metricItems)}</div>`)
        + `${hopBtn}</div>${drawerHtml}</div>`;
    }).join('');
    N.gyro?.scan?.(list);
  }

  async function handleModelChange(sel) {
    const sw = view().activeSwarm;
    if (!sw) return;
    const [target, prev, next] = [sel.dataset.memModel, sel.dataset.prevModel, sel.value];
    if (!next || next === prev) return;
    sel.disabled = true;
    const url = `/api/swarms/${encodeURIComponent(sw.swarm_id)}/members/${encodeURIComponent(target)}/model`;
    const postModel = (m) => N.api.fetch(url, { method: 'POST', body: JSON.stringify({ model: m }) });
    try {
      await postModel(next);
      sel.dataset.prevModel = next;
      sel.disabled = false;
      N.ui.showToast(`Switched @${target} to ${shortModelLabel(next)}.`, {
        variant: 'ok', undoLabel: 'Undo', durationMs: 6000,
        onUndo: async () => {
          await postModel(prev);
          domKeyCache?.delete(qs('members-list'));
          await refreshSwarmView();
          N.ui.showToast(`Reverted @${target} to ${shortModelLabel(prev)}.`, { variant: 'ok' });
        },
      });
      domKeyCache?.delete(qs('members-list'));
      await refreshSwarmView();
    } catch (err) {
      sel.value = prev;
      sel.disabled = false;
      N.ui.showToast(`Could not switch @${target}: ${redactPaths(err.message)}`, { variant: 'err' });
    }
  }

  function confirmWithEscalation({ title, body, confirmLabel, exec, shouldEscalate, escalateOpts, fallbackErr, onDone }) {
    N.ui.openConfirmDialog({
      title, body, confirmLabel, danger: true,
      onConfirm: async (dlg) => {
        try {
          await exec(false);
          dlg.close();
          await onDone(false);
        } catch (err) {
          const msg = String(err.message || '');
          if (!shouldEscalate(err, msg)) return dlg.setError(msg || fallbackErr);
          dlg.escalate({
            ...escalateOpts(msg), error: msg, danger: true,
            onConfirm: async (d2) => {
              await exec(true);
              d2.close();
              await onDone(true);
            },
          });
        }
      },
    });
  }

  function promptKillMember(target) {
    const sw = view().activeSwarm;
    if (!sw) return;
    const mem = sw.members?.[target];
    const leased = Object.values(sw.tasks || {}).find((t) => t.assignee === target && (t.status === 'active' || t.status === 'reported'));
    const notes = [
      `Cancels @${target}'s conversation permanently.`,
      leased && `Active lease on "${leased.name}" will remain unresolved.`,
      mem?.worktree?.branch && `Cleans up worktree branch "${mem.worktree.branch}" (unmerged commits are protected).`,
    ].filter(Boolean);
    const url = `/api/swarms/${encodeURIComponent(sw.swarm_id)}/members/${encodeURIComponent(target)}/kill`;
    confirmWithEscalation({
      title: `Remove @${target}?`, body: notes.join(' '), confirmLabel: `Remove @${target}`,
      exec: (force) => N.api.fetch(url, { method: 'POST', body: JSON.stringify({ force }) }),
      shouldEscalate: (_err, msg) => /unmerged|uncommitted/i.test(msg),
      escalateOpts: () => ({
        title: `Discard worktree changes for @${target}?`,
        body: `Worktree "${mem?.worktree?.branch || target}" contains uncommitted or unmerged commits. `
          + 'Force removing will permanently delete those changes.',
        confirmLabel: 'Force remove & discard',
      }),
      fallbackErr: `Could not remove @${target}.`,
      onDone: async (forced) => {
        if (hasStore()) {
          if (hasFlag(view().expandedMembers, target)) dispatch(N.actions.memberExpandedToggled(target, false));
        } else {
          S.expandedMembers.delete(target);
        }
        domKeyCache?.delete(qs('members-list'));
        N.ui.showToast(forced ? `Force-removed @${target} and discarded worktree.` : `Removed @${target}.`, { variant: forced ? 'warn' : 'ok' });
        await refreshSwarmView();
      },
    });
  }

  async function runOfflineVerify(includeRaw = false, recursive = false) {
    ensureUiState();
    const v0 = view();
    const sw = v0.activeSwarm;
    if (!sw) return null;
    const [btn, treeBtn, bar, txt] = [qs('btn-run-verify'), qs('btn-verify-tree'), qs('proofs-bar'), qs('proofs-summary-text')];
    if (hasStore()) dispatch(N.actions.proofsLoadingSet(sw.swarm_id, true));
    else S.proofLoading = true;
    if (btn) {
      btn.disabled = true;
      btn.textContent = recursive ? 'Verify proofs' : 'Verifying…';
    }
    if (treeBtn) {
      treeBtn.disabled = true;
      if (recursive) treeBtn.textContent = 'Verifying Tree…';
    }
    if (bar) bar.className = 'proofs-bar';
    if (txt) {
      txt.textContent = recursive
        ? 'Recursively verifying swarm tree signatures, grants, and rollups…'
        : 'Verifying signatures, SHA-256 digests, and Accord tally proofs…';
    }
    try {
      const rep = await N.api.verifySwarm(sw.swarm_id, { raw: includeRaw, recursive });
      if (hasStore()) {
        dispatch(N.actions.proofsLoaded(sw.swarm_id, rep, { hasRaw: includeRaw }));
      } else {
        Object.assign(S, { proofReport: rep, proofSwarmId: sw.swarm_id, proofHasRaw: includeRaw });
        renderSwarmProofs();
      }
      if (!isStoreSubscribed() && hasStore()) renderSwarmProofs();
      return rep;
    } catch (err) {
      const errMsg = redactPaths(err.message);
      if (hasStore()) {
        const cur = view();
        dispatch(N.actions.proofsLoaded(sw.swarm_id, cur.proofSwarmId === sw.swarm_id ? cur.proofReport : null, {
          hasRaw: cur.proofHasRaw,
          error: errMsg,
        }));
      }
      if (bar) bar.className = 'proofs-bar err';
      if (txt) txt.textContent = `Verification failed: ${errMsg}`;
      return null;
    } finally {
      if (hasStore()) dispatch(N.actions.proofsLoadingSet(sw.swarm_id, false));
      else S.proofLoading = false;
      const curProof = view().proofReport;
      if (btn) {
        btn.disabled = false;
        btn.textContent = curProof ? 'Re-verify' : 'Verify proofs';
      }
      if (treeBtn) {
        treeBtn.disabled = false;
        treeBtn.textContent = 'Verify Tree';
      }
    }
  }

  async function ensureProofRawJson(idx) {
    const v = view();
    const sw = v.activeSwarm;
    if (!sw) return '';
    const cur = v.proofReport?.items?.[idx];
    if (cur?.export_json) return cur.export_json;
    const repRaw = await N.api.verifySwarm(sw.swarm_id, { raw: true, recursive: Boolean(v.proofReport?.children?.length) });
    if (hasStore()) {
      dispatch(N.actions.proofsLoaded(sw.swarm_id, repRaw, { hasRaw: true }));
    } else {
      S.proofReport = repRaw;
      S.proofHasRaw = true;
    }
    return repRaw.items?.[idx]?.export_json || '';
  }

  function renderProofTreeChildren(children, depth = 1) {
    if (!children?.length) return '';
    return children.map((ch) => {
      const checks = [
        ch.goal_plan_verified ? 'goal_plan✓' : 'goal_plan✗',
        ch.delegation_verified && 'grant✓', ch.cross_tree_independent && 'cross_tree✓',
      ].filter(Boolean);
      const ok = ch.all_verified;
      const metrics = [
        `<span>${ch.total_checked || 0} checked</span>`,
        ...checks.map((c) => `<span>${esc(c)}</span>`),
      ];
      return tag('div', `proof-item stripe-card ${ok ? 'ok stripe-ok' : 'err stripe-err'}`,
        `<div class="proof-toggle" style="cursor:default;"><div class="proof-head-main">`
        + `<div class="proof-title-row"><span class="flat-row-title">Child ${esc(ch.swarm_id)}</span>`
        + `${pill(ok ? 'pill-ok' : 'pill-err', ok ? 'Verified' : 'Failed')}</div>`
        + `${hMetricsHtml(metrics)}</div></div>` + renderProofTreeChildren(ch.children, depth + 1),
        `style="margin-left:${Math.min(depth, 4) * 14}px;"`);
    }).join('');
  }

  const PROOF_KIND_LABELS = {
    accord_bundle: 'Accord bundle', two_phase_sealed_accord: '2-Phase Sealed Accord',
    two_phase_threshold_accord: '(t,n) Threshold Paillier', streaming_work_report: 'Streaming WorkReport',
    causal_sod: 'CausalSoDGraph', protocol_v3_transcript: 'Protocol v3 Transcript',
    epoch_chain: 'Authority EpochChain', goal_plan: 'Goal plan',
  };

  function renderSwarmProofs() {
    ensureUiState();
    const v = view();
    const sw = v.activeSwarm;
    const rep = sw && (hasStore() || v.proofSwarmId === sw.swarm_id) ? v.proofReport : null;
    const [bar, txt, btn, list, v3Strip] = [qs('proofs-bar'), qs('proofs-summary-text'), qs('btn-run-verify'), qs('proofs-list'), qs('proofs-v3-strip')];
    if (!bar || !txt || !btn || !list || !isSubTabVisible('subtab-proofs')) return;
    const sig = [
      sw?.swarm_id || '', (sw?.lineage?.child_swarm_ids || []).length, sw?.lineage?.depth || 0,
      v.proofLoading ? 1 : 0, v.proofError || '',
      rep?.verified_at_utc || 'none', rep?.passed ? 1 : 0, (rep?.items || []).length,
      (rep?.child_rollups || []).length, sortedKeys(v.expandedProofs).join(','),
    ].join('|');
    if (sameDomKey(list, 'proofs', sig)) return;
    hide('btn-verify-tree', !(sw && ((sw.lineage?.child_swarm_ids || []).length > 0 || (sw.lineage?.depth || 0) > 0)));
    if (!rep) {
      bar.className = v.proofError ? 'proofs-bar err' : 'proofs-bar';
      txt.textContent = v.proofError ? `Verification failed: ${v.proofError}`
        : 'Checks signatures, artifact digests, CausalSoD, streaming reports, EpochChain, and Accord tally proofs from disk.';
      btn.textContent = 'Verify proofs';
      if (v3Strip) {
        v3Strip.classList.add('hidden');
        v3Strip.innerHTML = '';
      }
      list.innerHTML = '';
      return;
    }
    btn.textContent = 'Re-verify';
    if (v3Strip) {
      const hasV3 = Boolean((rep.protocol_version || 0) >= 3 || rep.goal_store_mode === 'sharded'
        || (rep.consensus_mode && rep.consensus_mode !== 'single') || rep.causal_sod_verified || rep.epoch_chain_verified);
      v3Strip.classList.toggle('hidden', !hasV3);
      v3Strip.innerHTML = !hasV3 ? '' : [
        pill('pill-info', `Nexum v${rep.protocol_version || 3}`),
        rep.goal_store_mode === 'sharded' && pill('pill-ok', `sharded${rep.shard_count ? ` ×${rep.shard_count}` : ''}`),
        rep.consensus_mode && rep.consensus_mode !== 'single'
          && pill('pill-info', `consensus:${rep.consensus_mode}${rep.epoch_height ? ` #${rep.epoch_height}` : ''}`),
        rep.consensus_mode && rep.consensus_mode !== 'single'
          && pill(rep.epoch_chain_verified ? 'pill-ok' : 'pill-err', `EpochChain ${rep.epoch_chain_verified ? '✓' : '✗'}`),
        pill(rep.causal_sod_verified ? 'pill-ok' : 'pill-err', `CausalSoD ${rep.causal_sod_verified ? '✓' : '✗'}`),
      ].filter(Boolean).join(' ');
    }
    if (rep.total_checked === 0 && !rep.children?.length) {
      bar.className = 'proofs-bar';
      txt.textContent = 'No finalized tasks or resolved Accords yet.';
      list.innerHTML = '';
      return;
    }
    const items = rep.items || [];
    const verifiedCount = items.filter((it) => it?.verified).length;
    const handoffCount = items.filter((it) => !it?.kind || it.kind === 'task_handoff' || it.kind === 'streaming_work_report').length;
    const accordCount = items.filter((it) => String(it?.kind || '').includes('accord')).length;
    const summaryMetrics = [
      rep.all_verified
        ? `<span><strong class="tone-ok">${verifiedCount || rep.total_checked}/${rep.total_checked}</strong> verified</span>`
        : `<span><strong class="tone-err">${verifiedCount}/${rep.total_checked}</strong> verified (failed)</span>`,
      handoffCount > 0 && `<span>${handoffCount} handoff${handoffCount === 1 ? '' : 's'}</span>`,
      accordCount > 0 && `<span>${accordCount} accord${accordCount === 1 ? '' : 's'}</span>`,
      rep.epoch_height && `<span>Epoch #${rep.epoch_height}</span>`,
      rep.verified_at_utc && `<span>${esc(formatShortTime(rep.verified_at_utc))}</span>`,
    ];
    bar.className = `proofs-bar ${rep.all_verified ? 'ok' : 'err'}`;
    txt.innerHTML = hMetricsHtml(summaryMetrics);
    list.innerHTML = items.map((it, idx) => {
      const [exp, ok] = [hasFlag(v.expandedProofs, idx), it.verified];
      const isSealed = Boolean(it.sealed || it.kind === 'two_phase_sealed_accord' || it.kind === 'two_phase_threshold_accord');
      const stripeCls = !ok ? 'stripe-err' : isSealed ? 'stripe-sealed' : 'stripe-ok';
      const statusBadge = !ok
        ? pill('pill-err', 'Verification Failed')
        : it.kind === 'two_phase_threshold_accord'
          ? pill('pill-sealed', 'Threshold Paillier OK')
          : isSealed
            ? pill('pill-sealed', 'Sealed Paillier OK')
            : pill('pill-ok', 'Ed25519 + SHA-256 OK');
      const metrics = [
        `<span>${esc(PROOF_KIND_LABELS[it.kind] || 'Task handoff')}</span>`,
        it.outcome && `<span>${esc(it.outcome)}</span>`,
        it.head && `<span class="mono" title="Head: ${esc(it.head)}">head:${esc(shortHexEdge(it.head))}</span>`,
        it.artifacts_verified && `<span>${it.artifacts_verified} artifact${it.artifacts_verified === 1 ? '' : 's'}</span>`,
        it.review_severity && `<span>sev=${esc(it.review_severity)}</span>`,
        it.epoch_height && `<span>epoch #${esc(it.epoch_height)}</span>`,
      ];
      const errHtml = it.error ? tag('div', 'inline-banner err', esc(redactPaths(it.error)), 'style="margin-bottom:0;"') : '';
      const diagBtn = !ok ? btnHtml('btn-danger-soft btn-sm', `data-proof-diagnose="${idx}"`, 'Ask Antigravity to investigate') : '';
      const body = exp ? `<div class="proof-body">${errHtml}<div class="proof-body-actions"><span class="muted-text mono">`
        + `${esc(it.name)} · head ${esc(it.head || '—')}</span><div class="header-actions">${diagBtn}`
        + `${btnHtml('btn-secondary btn-sm', `data-copy-proof="${idx}"`, 'Copy JSON')}</div></div>`
        + `<pre class="output-pre" id="proof-json-${idx}">${it.export_json ? esc(it.export_json) : 'Loading bundle JSON…'}</pre></div>` : '';
      const displayName = humanizeTaskTitle(it.name) || it.name;
      return tag('div', `proof-item stripe-card ${ok ? 'ok' : 'err'} ${stripeCls}`,
        btnHtml('proof-toggle', `data-proof-toggle="${idx}" aria-expanded="${exp}" title="${esc(it.name)}"`,
          `<div class="proof-head-main"><div class="proof-title-row"><span class="flat-row-title">${esc(displayName)}</span>`
          + `${statusBadge}</div>${hMetricsHtml(metrics)}</div>`
          + tag('span', 'muted-text proof-caret', exp ? '▾' : '▸')) + body);
    }).join('') + (rep.children?.length ? `<div class="list-group-label" style="padding-left:8px;">Child Swarm Tree</div>${renderProofTreeChildren(rep.children)}` : '');
  }

  function renderSwarmBlackboard() {
    ensureUiState();
    const v = view();
    const [sw, list, ancBtn] = [v.activeSwarm, qs('blackboard-list'), qs('btn-bb-ancestors')];
    renderSubtabBadges();
    if (!sw || !list || !isSubTabVisible('subtab-blackboard')) return;
    const isChild = (sw.lineage?.depth || 0) > 0;
    const ancOn = v.bbIncludeAncestors === null ? isChild : Boolean(v.bbIncludeAncestors);
    if (ancBtn) {
      ancBtn.classList.toggle('hidden', !isChild);
      ancBtn.textContent = ancOn ? 'Ancestors: On' : 'Ancestors: Off';
      ancBtn.setAttribute('aria-pressed', String(ancOn));
    }
    const q = (qs('bb-filter-text')?.value ?? v.bbFilterText ?? '').trim().toLowerCase();
    const bbKind = v.bbKind || '';
    const bbEntries = v.bbEntries || [];
    const filtered = bbEntries.filter((e) => (!bbKind || e.kind === bbKind)
      && (!q || `${e.id} ${e.kind} ${e.domain} ${e.title} ${e.body} ${e.author} ${(e.files || []).join(' ')}`.toLowerCase().includes(q)));
    const expBb = v.expandedBlackboard;
    const sig = `${sw.swarm_id}|${ancOn ? 1 : 0}|${bbKind}|${q}|${sortedKeys(expBb).join(',')}|`
      + filtered.map((e) => `${e.swarm_id}:${e.id}:${e.seq}:${e.status || ''}:${e.entry_sha256 || ''}`).join(';');
    if (sameDomKey(list, 'blackboard', sig)) return;
    if (!filtered.length) {
      list.innerHTML = emptyHint('No blackboard entries match this filter.');
      return;
    }
    const kindPill = { hazard: 'pill-warn', contract: 'pill-info', interface_reservation: 'pill-sealed', finding: 'pill-ok' };
    list.innerHTML = filtered.map((e) => {
      const key = `${e.swarm_id}:${e.id}`;
      const st = String(e.status || 'open').toLowerCase();
      const stripeCls = st === 'superseded' ? 'stripe-muted'
        : e.kind === 'hazard' ? (st === 'resolved' ? 'stripe-ok' : 'stripe-warn')
        : e.kind === 'interface_reservation' ? 'stripe-sealed'
        : e.kind === 'contract' ? 'stripe-active'
        : (st === 'confirmed' || st === 'resolved') ? 'stripe-ok' : 'stripe-active';
      const sPill = (st === 'confirmed' || st === 'resolved') ? 'pill-ok' : st === 'superseded' ? '' : '';
      const filesList = e.files || [];
      const shownFiles = filesList.slice(0, 3).map((f) => `<span class="mono">${esc(f)}</span>`);
      if (filesList.length > 3) shownFiles.push(`<span>+${filesList.length - 3} more</span>`);
      const metricItems = [
        `<span>#${e.seq}</span>`,
        e.domain && `<span>${esc(e.domain)}</span>`,
        ...shownFiles,
        (e.swarm_id && e.swarm_id !== sw.swarm_id) && `<span class="mono">from ${esc(e.swarm_id)}</span>`,
      ];
      const files = filesList.length ? tag('div', 'path-chips', filesList.map((f) => pill('mono', f)).join(''), 'style="margin-top:6px;"') : '';
      const metaParts = [
        `id=${esc(e.id)}`, e.supersedes_id && `supersedes=${esc(e.supersedes_id)}`,
        e.evidence_ref && `ref=${esc(e.evidence_ref)}`, `sha256=${esc((e.entry_sha256 || '').slice(0, 14))}`,
      ].filter(Boolean).join(' · ');
      return `<details class="bb-entry stripe-card ${stripeCls}" data-bb-key="${esc(key)}"${hasFlag(expBb, key) ? ' open' : ''}><summary class="bb-summary">`
        + `<div class="flat-row-main"><div class="bb-head-top"><div class="bb-title-row">${pill(kindPill[e.kind] || '', sentenceCase(e.kind))}`
        + `<span class="flat-row-title">${esc(e.title)}</span></div><div class="bb-head-right"><span class="muted-text tnum">@${esc(e.author)}</span>`
        + `${st !== 'open' ? pill(sPill, formatStatusLabel(st)) : ''}</div></div>`
        + `${hMetricsHtml(metricItems)}</div></summary>`
        + `<div class="bb-body"><pre class="output-pre" style="margin-top:0;">${esc(redactPaths(e.body || ''))}</pre>${files}`
        + `<div class="board-meta-line mono" style="margin-top:6px;">${metaParts}</div></div></details>`;
    }).join('');
  }

  function resolveActiveWorkspaceReport(sw, workspaces) {
    if (!sw || !Array.isArray(workspaces) || !workspaces.length) return null;
    const byMem = workspaces.find((rep) => Array.isArray(rep?.swarms) && rep.swarms.some((p) => p?.swarm_id === sw.swarm_id));
    if (byMem) return byMem;
    const vUris = view().workspaceUris || N.state?.workspaceUris || [];
    const cands = new Set([...(sw.workspace_uris || []), ...vUris].map(normalizeWsKey).filter(Boolean));
    return cands.size ? (workspaces.find((rep) => cands.has(normalizeWsKey(rep?.ws_key))) || null) : null;
  }

  function partitionWorkspacePeers(sw, report) {
    if (!sw || !report) return { swarms: [], solos: [], remotes: [], total: 0 };
    const myRoot = sw.lineage?.root_swarm_id || sw.swarm_id;
    const famIds = new Set([sw.swarm_id, myRoot].filter(Boolean));
    for (const p of (report.swarms || [])) if (p?.swarm_id && (p.root_swarm_id || p.swarm_id) === myRoot) famIds.add(p.swarm_id);
    const famConvs = new Set([sw.coordinator_conversation_id, ...Object.values(sw.members || {}).map((m) => m?.conversation_id)].filter(Boolean));
    const swarms = (report.swarms || []).filter((p) => p?.swarm_id && !famIds.has(p.swarm_id));
    const solos = (report.solos || []).filter((s) => s?.session_id && !(s.conv_id && famConvs.has(s.conv_id))
      && !((String(s.label || '').indexOf('/') > 0) && famIds.has(String(s.label).split('/')[0])));
    const remotes = (report.remotes || []).filter((r) => r && (r.full_session_id || r.session_id));
    return { swarms, solos, remotes, total: swarms.length + solos.length + remotes.length };
  }

  let wsPeersTab = 'peers';

  function ensureWorkspacePeersButton() {
    let btn = qs('btn-swarm-peers');
    if (btn) return btn;
    const actions = qs('swarm-hero-actions') || document.querySelector('#swarm-hero-header .header-actions');
    if (!actions) return null;
    let anchor = qs('swarm-peers-anchor');
    if (!anchor) {
      anchor = Object.assign(document.createElement('div'), {
        id: 'swarm-peers-anchor',
        className: 'popover-anchor peers-popover-anchor',
      });
      insertBeforeFirstChild(actions, anchor, qs('btn-swarm-peek-coord'), actions.firstChild);
    }
    btn = Object.assign(document.createElement('button'), {
      id: 'btn-swarm-peers', type: 'button', className: 'btn-ghost btn-sm peers-chip tnum hidden',
    });
    btn.setAttribute('aria-expanded', 'false');
    btn.setAttribute('aria-controls', 'swarm-peers-drawer');
    btn.addEventListener('click', (e) => {
      e?.stopPropagation?.();
      ensureUiState();
      const v = view();
      const nextOpen = !v.wsPeersOpen;
      N.ui.closeAllPopovers(nextOpen ? 'swarm-peers-drawer' : null);
      if (hasStore()) {
        dispatch(N.actions.workspacePeersOpenSet(nextOpen));
        if (nextOpen && v.swarmDetailsOpen) {
          dispatch(N.actions.uiUpdated({ swarmDetailsOpen: false }));
          hide('swarm-details-drawer');
        }
        if (!isStoreSubscribed()) {
          renderWorkspacePeersChip();
          renderWorkspacePeersDrawer(true);
        }
      } else {
        S.wsPeersOpen = nextOpen;
        if (S.wsPeersOpen && S.swarmDetailsOpen) {
          S.swarmDetailsOpen = false;
          hide('swarm-details-drawer');
        }
        renderWorkspacePeersChip();
        renderWorkspacePeersDrawer(true);
      }
      if (nextOpen) {
        refreshWorkspacePeers(true);
        requestAnimationFrame(() => N.ui?.clampPopover?.(qs('swarm-peers-drawer')));
      }
    });
    anchor.appendChild(btn);
    return btn;
  }

  const PEER_INTENTS = [
    ['fyi', 'FYI'], ['request_reply', 'Request reply'], ['lease_request', 'Lease request'],
    ['lease_yielded', 'Lease yielded'], ['handoff', 'Handoff'],
  ];

  function syncPeersTabUI() {
    const drawer = qs('swarm-peers-drawer');
    if (!drawer) return;
    drawer.querySelectorAll?.('[data-peers-tab]').forEach((b) => {
      const active = b.dataset?.peersTab === wsPeersTab;
      b.classList?.toggle('active', active);
      b.setAttribute?.('aria-selected', String(active));
    });
    const body = qs('peers-drawer-body');
    const form = qs('peers-composer-form');
    if (body) body.classList?.toggle('hidden', wsPeersTab === 'send');
    if (form) form.classList?.toggle('hidden', wsPeersTab !== 'send');
  }

  function ensureWorkspacePeersDrawer() {
    let drawer = qs('swarm-peers-drawer');
    if (drawer) return drawer;
    const anchor = qs('swarm-peers-anchor') || qs('swarm-details-drawer') || qs('swarm-hero-header');
    if (!anchor) return null;
    const isPopoverMount = anchor.id === 'swarm-peers-anchor';
    drawer = Object.assign(document.createElement('div'), {
      id: 'swarm-peers-drawer',
      className: isPopoverMount ? 'popover peers-drawer peers-popover hidden' : 'details-drawer peers-drawer hidden',
    });
    drawer.setAttribute('role', 'region');
    drawer.setAttribute('aria-label', 'Workspace peers');
    drawer.innerHTML = [
      '<div class="peers-hub-top">',
      '<div class="peers-drawer-head"><div class="peers-drawer-title-wrap">',
      '<span id="peers-drawer-dot" class="status-dot ok" aria-hidden="true"></span>',
      '<span id="peers-drawer-repo" class="peers-hub-repo">Workspace peers</span>',
      '<span id="peers-drawer-meta" class="muted-text mono peers-drawer-meta"></span></div>',
      '<div class="peers-drawer-head-actions">',
      '<span id="peers-drawer-status" class="pill pill-ok peers-hub-status">Disjoint</span>',
      btnHtml('peers-ws-graph-btn', 'id="btn-peers-open-ws-graph" data-open-ws-graph="portals" title="Open Workspace Graph"', '⬡ Graph ↗'),
      btnHtml('btn-ghost btn-icon peers-head-icon', 'id="btn-refresh-swarm-peers" aria-label="Refresh workspace peers" title="Refresh"', '↻'),
      btnHtml('btn-ghost btn-icon peers-head-icon', 'id="btn-close-swarm-peers" aria-label="Close workspace peers" title="Close"', '✕'),
      '</div></div>',
      '<div class="peers-tabs" role="tablist" aria-label="Workspace peers views">',
      '<button type="button" class="peers-tab-btn active" role="tab" aria-selected="true" data-peers-tab="peers" id="peers-tab-peers">Peers</button>',
      '<button type="button" class="peers-tab-btn" role="tab" aria-selected="false" data-peers-tab="bus" id="peers-tab-bus">Bus</button>',
      '<button type="button" class="peers-tab-btn" role="tab" aria-selected="false" data-peers-tab="send" id="peers-tab-send">Message</button>',
      '</div></div>',
      '<div id="peers-overlap-banner" class="peers-ov-banner hidden" role="status"></div>',
      '<div id="peers-drawer-body" class="peers-drawer-body"></div>',
      '<form id="peers-composer-form" class="peers-composer hidden" novalidate>',
      '<div class="peers-composer-row"><select id="peers-msg-to" class="peers-select" aria-label="Target workspace peer">',
      `${optTag('all', 'All peers')}</select><select id="peers-msg-intent" class="peers-select peers-select-intent" aria-label="Message intent">`,
      `${PEER_INTENTS.map(([v, l]) => optTag(v, l)).join('')}</select></div>`,
      '<div class="peers-composer-row"><input id="peers-msg-paths" type="text" class="peers-input peers-input-paths mono" ',
      'aria-label="Related file paths (optional, comma-separated)" placeholder="Paths (optional)"></div>',
      '<div class="peers-composer-row"><input id="peers-msg-text" type="text" class="peers-input peers-input-text" aria-label="Message to workspace peers" ',
      'placeholder="Coordinate edits or hand off context…"><button id="btn-peers-msg-send" type="submit" class="btn-primary btn-sm">Send</button>',
      '</div></form>',
    ].join('');
    if (isPopoverMount) anchor.appendChild(drawer);
    else if (anchor.parentNode) insertBeforeFirstChild(anchor.parentNode, drawer, anchor.nextSibling);
    drawer.addEventListener('click', (e) => {
      e?.stopPropagation?.();
      const wsGraphBtn = e?.target?.closest?.('[data-open-ws-graph]');
      if (wsGraphBtn?.dataset?.openWsGraph) {
        const layout = wsGraphBtn.dataset.openWsGraph;
        closeWorkspacePeersDrawer();
        openWorkspaceGraph(layout);
        return;
      }
      const tabBtn = e?.target?.closest?.('[data-peers-tab]');
      if (tabBtn?.dataset?.peersTab) {
        wsPeersTab = tabBtn.dataset.peersTab;
        renderWorkspacePeersDrawer(true);
        if (wsPeersTab === 'send') qs('peers-msg-text')?.focus?.();
      }
    });
    qs('btn-peers-open-ws-graph')?.addEventListener('click', (e) => {
      e?.stopPropagation?.();
      closeWorkspacePeersDrawer();
      openWorkspaceGraph('portals');
    });
    qs('btn-close-swarm-peers')?.addEventListener('click', closeWorkspacePeersDrawer);
    qs('btn-refresh-swarm-peers')?.addEventListener('click', () => refreshWorkspacePeers(true));
    delegateClick(qs('peers-drawer-body'), [
      ['[data-peer-switch-swarm]', (el) => { closeWorkspacePeersDrawer(); selectSwarm(el.dataset.peerSwitchSwarm); }],
      ['[data-peer-open-conv]', (el) => { closeWorkspacePeersDrawer(); N.api.openConversation(el.dataset.peerOpenConv); }],
    ]);
    qs('peers-composer-form')?.addEventListener('submit', async (e) => {
      e.preventDefault();
      ensureUiState();
      const v = view();
      const rep = v.wsActiveReport || resolveActiveWorkspaceReport(v.activeSwarm, v.wsWorkspaces);
      const [textEl, pathsEl, sendBtn, formEl] = [
        qs('peers-msg-text'), qs('peers-msg-paths'), qs('btn-peers-msg-send'), qs('peers-composer-form'),
      ];
      const text = String(textEl?.value || '').trim();
      if (!rep?.ws_key) return N.ui.showToast('No active workspace room selected.', { variant: 'warn' });
      if (!text) return textEl?.focus();
      const paths = String(pathsEl?.value || '').split(',').map((p) => p.trim()).filter(Boolean);
      const payload = {
        ws_key: rep.ws_key, to: qs('peers-msg-to')?.value || 'all',
        intent: qs('peers-msg-intent')?.value || 'fyi', text, from_label: 'ui', ...(paths.length ? { paths } : {}),
      };
      if (formEl?.dataset.sending) return;
      if (formEl) formEl.dataset.sending = '1';
      if (sendBtn) sendBtn.disabled = true;
      try {
        await N.api.sendWorkspaceMessage(payload);
        if (textEl) textEl.value = '';
        if (pathsEl) pathsEl.value = '';
        wsPeersTab = 'bus';
        N.ui.showToast('Sent workspace peer message.', { variant: 'ok', durationMs: 2400 });
        await refreshWorkspacePeers(true);
      } catch (err) {
        N.ui.showToast(`Could not send peer message: ${redactPaths(err.message)}`, { variant: 'err' });
      } finally {
        if (formEl) delete formEl.dataset.sending;
        const curRep = view().wsActiveReport || resolveActiveWorkspaceReport(view().activeSwarm, view().wsWorkspaces);
        if (sendBtn) sendBtn.disabled = !curRep?.ws_key;
      }
    });
    return drawer;
  }

  function closeWorkspacePeersDrawer() {
    ensureUiState();
    const v = view();
    if (!v.wsPeersOpen) return false;
    if (hasStore()) {
      dispatch(N.actions.workspacePeersOpenSet(false));
      if (!isStoreSubscribed()) {
        hide('swarm-peers-drawer');
        qs('btn-swarm-peers')?.setAttribute('aria-expanded', 'false');
        renderWorkspacePeersChip();
      }
    } else {
      S.wsPeersOpen = false;
      hide('swarm-peers-drawer');
      qs('btn-swarm-peers')?.setAttribute('aria-expanded', 'false');
      renderWorkspacePeersChip();
    }
    return true;
  }

  function hideWorkspacePeersUI() {
    ensureUiState();
    if (!hasStore()) Object.assign(S, { wsActiveReport: null, wsPeersOpen: false });
    const btn = qs('btn-swarm-peers');
    if (btn) {
      btn.classList.add('hidden');
      btn.setAttribute('aria-expanded', 'false');
    }
    hide('swarm-peers-drawer');
    qs('sw-summary-peers')?.classList.add('hidden');
  }

  function renderPeerPathChips(items, maxVisible = 8) {
    if (!items.length) return '<span class="muted-text peers-none-inline">No leased paths</span>';
    const shown = items.slice(0, maxVisible);
    const extra = items.length - shown.length;
    return shown.map(({ path, cls, title }) => pill(`mono ${cls}`, path, title)).join('')
      + (extra > 0 ? `<span class="pill tnum">+${extra} more</span>` : '');
  }

  function renderWorkspacePeersChip() {
    ensureUiState();
    const v = view();
    const [sw, btn] = [v.activeSwarm, ensureWorkspacePeersButton()];
    if (!btn) return;
    if (!sw || sw.status !== 'active') {
      btn.classList.add('hidden');
      btn.setAttribute('aria-expanded', 'false');
      return;
    }
    const report = v.wsActiveReport || resolveActiveWorkspaceReport(sw, v.wsWorkspaces);
    if (!hasStore()) S.wsActiveReport = report;
    const { total } = partitionWorkspacePeers(sw, report);
    const hasLoaded = Boolean(v.wsPeersAt);
    btn.classList.toggle('hidden', !(total > 0 || v.wsPeersOpen || !hasLoaded));
    const hasOverlap = Boolean(report?.dirty_unmerged
      || (report?.ws_key && v.wsEventsWsKey === report.ws_key && (v.wsEvents || []).some((ev) => ev?.kind === 'overlap_notice')));
    btn.textContent = hasLoaded ? `Peers (${total}) ▾` : 'Peers ▾';
    btn.title = !hasLoaded ? 'Workspace peers — click to inspect and message'
      : `${total} active workspace peer${total === 1 ? '' : 's'} — click to inspect and message`;
    btn.setAttribute('aria-expanded', String(Boolean(v.wsPeersOpen)));
    btn.classList.toggle('active', Boolean(v.wsPeersOpen));
    btn.classList.toggle('has-overlap', hasOverlap);
    const peersSummaryEl = qs('sw-summary-peers');
    if (peersSummaryEl) {
      peersSummaryEl.textContent = `${total} peer${total === 1 ? '' : 's'}`;
      peersSummaryEl.classList.toggle('hidden', total <= 0);
    }
  }

  function renderWorkspacePeersDrawer(force = false) {
    ensureUiState();
    const v = view();
    const sw = v.activeSwarm;
    if (!sw || !v.wsPeersOpen) return hide('swarm-peers-drawer');
    const drawer = ensureWorkspacePeersDrawer();
    if (!drawer) return;
    drawer.classList.remove('hidden');
    const report = v.wsActiveReport || resolveActiveWorkspaceReport(sw, v.wsWorkspaces);
    const peers = partitionWorkspacePeers(sw, report);
    const events = (report && v.wsEventsWsKey === report.ws_key) ? (v.wsEvents || []) : [];
    const overlaps = events.filter((ev) => ev?.kind === 'overlap_notice').slice(-5).reverse();
    const feed = events.slice(-30).reverse();
    const hasOverlap = Boolean(overlaps.length > 0 || report?.dirty_unmerged);
    if (qs('peers-drawer-repo')) {
      qs('peers-drawer-repo').textContent = report?.ws_key ? shortWorkspaceName(report.ws_key) : 'Workspace peers';
    }
    if (qs('peers-drawer-meta')) {
      qs('peers-drawer-meta').textContent = report?.branch || '';
    }
    const dotEl = qs('peers-drawer-dot');
    if (dotEl) dotEl.className = `status-dot ${hasOverlap ? 'warn' : 'ok'}`;
    const stEl = qs('peers-drawer-status');
    if (stEl) {
      stEl.className = `pill ${hasOverlap ? 'pill-warn' : 'pill-ok'} peers-hub-status tnum`;
      stEl.textContent = overlaps.length > 0
        ? `${overlaps.length} overlap${overlaps.length === 1 ? '' : 's'}`
        : (report?.dirty_unmerged ? 'Dirty' : 'Disjoint');
    }
    if (qs('peers-tab-peers')) qs('peers-tab-peers').textContent = `Peers (${peers.total})`;
    if (qs('peers-tab-bus')) qs('peers-tab-bus').textContent = `Bus (${feed.length})`;
    syncPeersTabUI();

    const ovBanner = qs('peers-overlap-banner');
    if (ovBanner) {
      if (overlaps.length > 0) {
        const latest = overlaps[0];
        const firstPath = Array.isArray(latest.paths) && latest.paths.length ? latest.paths[0] : '';
        ovBanner.classList.remove('hidden');
        ovBanner.innerHTML = `<span class="peers-ov-text"><strong>Overlap:</strong> ${
          firstPath ? `<span class="mono">${esc(firstPath)}</span>` : esc(redactPaths(latest.body || 'Shared path touched by multiple peers'))
        }</span><span class="pill pill-warn tnum">${overlaps.length} warn</span>`
          + '<button type="button" class="peers-ov-metro-btn" data-open-ws-graph="metro">Inspect in Metro ↗</button>';
      } else if (report?.dirty_unmerged) {
        ovBanner.classList.remove('hidden');
        ovBanner.innerHTML = '<span class="peers-ov-text"><strong>Notice:</strong> Unmerged dirty paths detected across peers.</span><span class="pill pill-warn">Dirty</span>'
          + '<button type="button" class="peers-ov-metro-btn" data-open-ws-graph="metro">Inspect in Metro ↗</button>';
      } else {
        ovBanner.classList.add('hidden');
        ovBanner.innerHTML = '';
      }
      ovBanner.querySelectorAll?.('[data-open-ws-graph]')?.forEach((btn) => btn.addEventListener('click', (e) => {
        e?.stopPropagation?.();
        closeWorkspacePeersDrawer();
        openWorkspaceGraph(btn.dataset?.openWsGraph || 'metro');
      }));
    }

    const toEl = qs('peers-msg-to');
    const opts = [
      { value: 'all', label: 'All peers' },
      ...peers.swarms.map((p) => ({ value: p.swarm_id, label: `Swarm: ${p.title || p.swarm_id}` })),
      ...peers.solos.map((s) => ({ value: s.session_id, label: `Solo: ${s.label || s.session_id}` })),
      ...peers.remotes.map((r) => ({
        value: r.full_session_id || `peer:${r.peer_prefix}:${r.session_id}`,
        label: `Remote (${r.host_label || r.peer_prefix}): ${r.title || r.session_id}`,
      })),
    ];
    const tSig = JSON.stringify(opts);
    if (toEl && (force || !sameDomKey(toEl, 'peerTarget', tSig))) {
      const prev = toEl.value || 'all';
      toEl.innerHTML = opts.map((o) => optTag(o.value, o.label)).join('');
      toEl.value = opts.some((o) => o.value === prev) ? prev : 'all';
    }
    const sendBtn = qs('btn-peers-msg-send');
    if (sendBtn && (!report?.ws_key || !qs('peers-composer-form')?.dataset.sending)) sendBtn.disabled = !report?.ws_key;
    const body = qs('peers-drawer-body');
    if (!body) return;
    const bSig = JSON.stringify({
      tab: wsPeersTab,
      ws: report?.ws_key || '', ver: report?.version || 0, seq: report?.bus_seq || 0,
      evHead: v.wsEventsHeadSeq || 0, evLen: events.length, unmerged: Boolean(report?.dirty_unmerged),
      swarms: peers.swarms.map((p) => [p.swarm_id, p.title, p.branch, p.active_tasks, p.active_members]),
      solos: peers.solos.map((s) => [s.session_id, s.label, s.branch]),
      remotes: peers.remotes.map((r) => [r.full_session_id || r.session_id, r.host_label, r.branch]),
    });
    if (!force && sameDomKey(body, 'peerBody', bSig)) return;

    if (wsPeersTab === 'bus') {
      const busBadgeCls = { overlap_notice: 'pill-warn', lease_request: 'pill-info', lease_yielded: 'pill-ok', handoff: 'pill-ok' };
      const feedBody = feed.length ? `<div class="peers-feed">${feed.map((ev) => {
        const k = ev.kind || 'message';
        const intentKey = ev.intent || k;
        const sender = (ev.from_label || ev.from_session || 'peer')
          + (ev.from_host && ev.from_host !== 'local' ? `@${ev.from_host}` : '') + (ev.to_session ? ` → ${ev.to_session}` : '');
        const txt = ev.title && ev.body ? `${ev.title}: ${ev.body}` : (ev.body || ev.title || '');
        const timeStr = ev.timestamp ? formatShortTime(ev.timestamp) : '';
        return `<div class="peers-event">`
          + `<div class="peers-event-head tnum">`
          + `<span class="peers-event-left">${pill(busBadgeCls[intentKey] || busBadgeCls[k] || '', ev.intent ? sentenceCase(ev.intent) : sentenceCase(k))}`
          + `<span class="peers-event-sender">${esc(sender)}</span></span>`
          + `<span class="muted-text mono peers-event-time">#${esc(ev.seq || 0)}${timeStr ? ` · ${esc(timeStr)}` : ''}</span>`
          + `</div>`
          + `${txt ? `<div class="peers-event-body">${esc(redactPaths(txt))}</div>` : ''}`
          + `</div>`;
      }).join('')}</div>` : emptyHint('No workspace bus events yet.');
      body.innerHTML = feedBody;
    } else if (wsPeersTab === 'peers') {
      const peerCard = (toneCls, badgeCls, badgeLbl, title, actBtn, meta, rightMeta) =>
        `<div class="peer-card ${toneCls}">`
        + `<span class="peer-card-edge" aria-hidden="true"></span>`
        + `<div class="peer-card-inner">`
        + `<div class="peer-card-head"><div class="peer-card-title-row">${pill(badgeCls, badgeLbl)}`
        + `<span class="peer-card-title" title="${esc(title)}">${esc(title)}</span></div>${actBtn}</div>`
        + `<div class="peer-card-foot tnum"><span class="peer-card-meta">${esc(meta.filter(Boolean).join(' · '))}</span>`
        + `${rightMeta ? `<span class="peer-card-right mono">${esc(rightMeta)}</span>` : ''}</div>`
        + `</div></div>`;
      const cards = [
        ...peers.swarms.map((p) => peerCard('is-swarm', 'pill-info', 'Swarm', p.title || p.swarm_id,
          btnHtml('btn-ghost btn-sm peer-act-btn', `data-peer-switch-swarm="${esc(p.swarm_id)}"`, 'View ↗'),
          [p.branch || '', p.isolated_worktree ? 'worktree' : '',
            `${p.active_tasks || 0} task${p.active_tasks === 1 ? '' : 's'}`,
            `${p.active_members || 0} agent${p.active_members === 1 ? '' : 's'}`],
          p.updated_at ? formatShortTime(p.updated_at) : '')),
        ...peers.solos.map((s) => peerCard('is-solo', 'pill-warn', 'Solo', s.label || s.session_id,
          s.conv_id ? btnHtml('btn-ghost btn-sm peer-act-btn', `data-peer-open-conv="${esc(s.conv_id)}"`, 'Chat ↗') : '',
          [s.branch || '', s.joined_explicit ? 'joined' : 'auto-tracked'],
          s.session_id ? String(s.session_id).slice(0, 13) : '')),
        ...peers.remotes.map((r) => peerCard('is-remote', 'pill-sealed', 'Remote', r.title || r.session_id, '',
          [r.host_label || r.peer_prefix || 'remote', r.branch || '', r.head_sha ? r.head_sha.slice(0, 8) : ''],
          r.kind || 'peer')),
      ];
      body.innerHTML = cards.length
        ? `<div class="peers-list">${cards.join('')}</div>`
        : emptyHint('No other active peers on this workspace.');
    }
    requestAnimationFrame(() => N.ui?.clampPopover?.(drawer));
  }

  async function refreshWorkspaceEvents(wsKey, expectedBusSeq, force = false) {
    ensureUiState();
    if (!wsKey) return;
    const expected = Number(expectedBusSeq) || 0;
    const v0 = view();
    const needsReset = v0.wsEventsWsKey !== wsKey || expected < v0.wsEventsHeadSeq;
    if (!hasStore() && needsReset) {
      Object.assign(S, { wsEventsWsKey: wsKey, wsEvents: [], wsEventsHeadSeq: 0, wsEventsLoaded: false });
    }
    if (!force && !needsReset && v0.wsEventsLoaded && expected <= v0.wsEventsHeadSeq) return;
    const reqId = ++wsEventsReqSeq;
    let fetched = false;
    let replaceNext = needsReset;
    try {
      let curLoaded = !needsReset && v0.wsEventsLoaded;
      let curHead = needsReset ? 0 : v0.wsEventsHeadSeq;
      let since = curLoaded ? curHead : Math.max(0, expected - 50);
      for (let page = 0; page < 12; page++) {
        const res = await N.api.getWorkspaceEvents(wsKey, since, !curLoaded && page === 0 ? 50 : 100);
        if (reqId !== wsEventsReqSeq) return;
        fetched = true;
        const inc = Array.isArray(res?.events) ? res.events : [];
        const headSeq = Number(res?.head_seq) || 0;
        const rn = res?.next_since_seq == null ? NaN : Number(res.next_since_seq);
        const nextSince = Number.isFinite(rn) && rn >= since ? rn : (inc.length ? (Number(inc[inc.length - 1]?.seq) || since) : since);
        if (hasStore()) {
          dispatch(N.actions.workspaceEventsLoaded(wsKey, inc, nextSince, { replace: replaceNext }));
          replaceNext = false;
        } else {
          if (S.wsEventsWsKey !== wsKey) return;
          const seen = new Set(S.wsEvents.map((ev) => ev.seq));
          for (const ev of inc) {
            if (!seen.has(ev.seq)) {
              seen.add(ev.seq);
              S.wsEvents.push(ev);
            }
          }
          if (S.wsEvents.length > 200) S.wsEvents = S.wsEvents.slice(-200);
          S.wsEventsHeadSeq = Math.max(S.wsEventsHeadSeq, nextSince);
          S.wsEventsLoaded = true;
        }
        curLoaded = true;
        curHead = Math.max(curHead, nextSince);
        if (nextSince >= headSeq || nextSince <= since) break;
        since = nextSince;
      }
    } catch (_) {}
    finally {
      const vc = view();
      if (fetched && reqId === wsEventsReqSeq && vc.wsEventsWsKey === wsKey && !isStoreSubscribed()) {
        renderWorkspacePeersChip();
        if (vc.wsPeersOpen) renderWorkspacePeersDrawer(false);
      }
    }
  }

  async function refreshWorkspacePeers(force = false) {
    ensureUiState();
    const v0 = view();
    const sw = v0.activeSwarm;
    if (!sw || sw.status !== 'active') return hideWorkspacePeersUI();
    if (!v0.wsPeersOpen || (!force && v0.wsPeersAt && (Date.now() - v0.wsPeersAt) < 500)) {
      return !isStoreSubscribed() ? renderWorkspacePeersChip() : undefined;
    }
    if (wsPeersInFlight) {
      if (force) wsPeersPending = true;
      return;
    }
    wsPeersInFlight = true;
    const reqId = ++wsPeersReqSeq;
    try {
      const resp = await N.api.listWorkspaces(normalizeWsKey((sw.workspace_uris || [])[0] || v0.workspaceUris?.[0] || ''));
      if (reqId !== wsPeersReqSeq) return;
      const list = Array.isArray(resp?.workspaces) ? resp.workspaces : [];
      const curSw = view().activeSwarm || sw;
      const activeReport = resolveActiveWorkspaceReport(curSw, list);
      if (hasStore()) {
        dispatch(N.actions.workspacesLoaded(list, { peersAt: Date.now(), activeReport }));
      } else {
        S.wsWorkspaces = list;
        S.wsPeersAt = Date.now();
        S.wsActiveReport = activeReport;
        renderWorkspacePeersChip();
      }
      const vc = view();
      if (vc.wsPeersOpen) {
        if (!isStoreSubscribed()) renderWorkspacePeersDrawer(force);
        const rep = vc.wsActiveReport || activeReport;
        if (rep?.ws_key) {
          await refreshWorkspaceEvents(rep.ws_key, rep.bus_seq || 0, force);
        }
      }
    } catch (_) {
      if (!isStoreSubscribed()) renderWorkspacePeersChip();
    } finally {
      wsPeersInFlight = false;
      if (wsPeersPending) {
        wsPeersPending = false;
        refreshWorkspacePeers(true);
      }
    }
  }

  function promptFinishActiveSwarm() {
    N.ui.closeAllPopovers();
    const sw = view().activeSwarm;
    if (!sw) return;
    const actM = Object.values(sw.members || {}).filter((m) => m.state !== 'killed' && m.name !== 'coordinator').length;
    const openT = Object.values(sw.tasks || {}).filter((t) => t && !['accepted', 'incomplete', 'blocked'].includes(t.status)).length;
    const openA = Object.values(sw.accords || {}).filter((a) => a?.phase === 'open').length;
    const notes = [
      actM && `${actM} active member${actM === 1 ? '' : 's'} will stop receiving wakes`,
      openT && `${openT} non-terminal task${openT === 1 ? '' : 's'} remain`,
      openA && `${openA} open accord${openA === 1 ? '' : 's'} remain`,
    ].filter(Boolean);
    const url = `/api/swarms/${encodeURIComponent(sw.swarm_id)}/finish`;
    const name = sw.title || sw.swarm_id;
    confirmWithEscalation({
      title: 'Complete swarm?', confirmLabel: 'Complete swarm',
      body: `Marks "${name}" completed and detaches it from live chat hooks${notes.length ? ` (${notes.join('; ')})` : ''}. `
        + 'Proofs and history stay readable.',
      exec: (force) => N.api.fetch(url, {
        method: 'POST', body: JSON.stringify(force ? { status: 'completed', force: true } : { status: 'completed' }),
      }),
      shouldEscalate: (_err, msg) => /force=true|non-terminal task|open accord/i.test(msg),
      escalateOpts: () => ({
        title: 'Force complete swarm?', confirmLabel: 'Force complete swarm',
        body: `Swarm "${name}" still has unfinished tasks or open Accord gates. `
          + 'Force completing will finalize the swarm immediately without waiting for remaining work or witness reviews.',
      }),
      fallbackErr: 'Could not complete swarm.',
      onDone: async (forced) => {
        N.ui.showToast(`${forced ? 'Force-c' : 'C'}ompleted "${name}".`, { variant: forced ? 'warn' : 'ok' });
        await refreshSwarmView({ priority: 'high' });
      },
    });
  }

  function modelsContentSig(models) {
    return (models || []).map((x) => [x.model_enum || '', x.bucket_id || '', x.quota_known ? Math.round(x.quota_pct || 0) : '',
      x.frozen ? 1 : 0, x.verifier_reserve_active ? 1 : 0, x.disabled ? 1 : 0, x.congestion_stale ? '' : (x.congestion_bucket || '')].join(':')).join(';');
  }

  function childCacheRenderSig(cache, ids = null) {
    if (!cache) return '';
    const keys = ids ? ids : Object.keys(cache).sort();
    return keys.map((cid) => {
      const e = getEntry(cache, cid);
      const sw = e?.swarm;
      return `${cid}:${e?.loading ? 1 : 0}:${sw?.updated_at || ''}:${sw?.status || ''}:${Object.keys(sw?.tasks || {}).length}`;
    }).join(',');
  }

  function bindSwarmStoreSubscriptions() {
    if (!hasStore()) return;
    if (boundStore === N.store && storeUnsubscribes.length) return;
    for (const unsub of storeUnsubscribes) try { unsub(); } catch (_) {}
    storeUnsubscribes = [];
    boundStore = N.store;
    const {
      selectSubtabCounts, selectActiveSwarm, selectActiveSwarmId, selectActiveSwarmReady,
      selectSwarmsSlice, selectSelection, selectActiveBoard, selectActiveBlackboard,
      selectActiveUsage, selectActiveProofs, selectActiveTree, selectRootSwarmId,
      selectModels, selectWorkspaceUris, selectWorkspace, selectUI,
      selectGraphScope, selectWsGraphLayout, selectWsGraphFocus,
    } = N.selectors;

    storeUnsubscribes.push(
      N.store.subscribe(
        (st) => ({ sid: selectActiveSwarmId(st) || '', ...selectSubtabCounts(st) }),
        (counts) => renderSubtabBadges(counts),
        N.shallowEqual
      ),
      subscribeKeyed((st) => {
        const sw = selectActiveSwarm(st);
        const sws = selectSwarmsSlice(st);
        const sel = selectSelection(st);
        const ui = selectUI(st);
        const ws = selectWorkspace(st);
        const brd = selectActiveBoard(st);
        const rootId = selectRootSwarmId(st);
        const treeKey = (rootId && st.treeByRoot?.[rootId]?.key) || '';
        const rep = ws.activeReport || resolveActiveWorkspaceReport(sw, ws.workspaces);
        const peersTot = sw ? partitionWorkspacePeers(sw, rep).total : 0;
        const style = N.ui?.getProgressStyle?.() || 'breakout';
        const swSig = !sw ? 'none' : [
          sw.swarm_id, sw.status || '', sw.title || '', sw.created_at || '', sw.board_seq || 0,
          sw.coordinator_conversation_id || '', sw.goal_store_mode || '', sw.consensus_mode || '', sw.epoch_height || 0,
          sw.protocol_version || 0, sw.state_root || '', sw.permission_policy || '', sw.default_witness_strategy || '',
          sw.default_witness_count || 0, sw.nexum_goal_id || '', sw.nexum_plan_head || '',
          sw.lineage?.parent_swarm_id || '', sw.lineage?.root_swarm_id || '', sw.lineage?.depth || 0,
          (sw.lineage?.child_swarm_ids || []).join(','),
          Object.values(sw.members || {}).map((m) => `${m.name}:${m.state}`).sort().join(','),
          (sw.task_order || []).map((n) => `${n}:${sw.tasks?.[n]?.status || ''}:${sw.tasks?.[n]?.assignee || ''}`).join(','),
          (sw.accord_order || []).map((id) => `${id}:${sw.accords?.[id]?.phase || ''}:${accordWinner(sw.accords?.[id])}`).join(','),
          (sw.attention || []).filter((a) => a.pending).map((a) => `${a.id}:${a.member_name || ''}:${a.kind || ''}`).join(','),
        ].join('|');
        const selKey = sel.selectedItem ? `${sel.selectedItem.kind}:${sel.selectedItem.id}` : '';
        return {
          key: [
            sws.loaded ? 1 : 0, (sws.list || []).length > 1 ? 1 : 0, (sws.list || []).map((s) => `${s.swarm_id}:${s.title || ''}`).join(','),
            sel.selectedSwarmId || '', sel.chatSwarmId || '', sel.autoFollowConv ? 1 : 0,
            ui.swarmDetailsOpen ? 1 : 0, style, selKey, (brd?.entries || []).length,
            treeKey, (selectWorkspaceUris(st) || []).join(','), peersTot, swSig,
          ].join('#'),
        };
      }, () => renderSwarmChrome()),
      subscribeKeyed((st) => {
        const sw = selectActiveSwarm(st);
        const usage = selectActiveUsage(st) || null;
        return { key: `${sw?.swarm_id || ''}|${usagePayloadSig(usage)}`, usage };
      }, ({ usage }) => renderTokenPopover(qs('btn-sw-tokens'), qs('sw-tokens-popover'), usage, 'Agent')),
      subscribeKeyed((st) => {
        const sid = selectActiveSwarmId(st) || '';
        const ui = selectUI(st);
        const brd = selectActiveBoard(st);
        const bb = selectActiveBlackboard(st);
        return {
          key: [
            sid, ui.overviewMode || 'graph', brd?.kind || ui.boardKind || 'all', brd?.filterText ?? ui.boardFilterText ?? '',
            ui.memberStateFilter || 'all', ui.memberFilterText || '', bb?.kind || '', bb?.filterText || '',
            bb?.includeAncestors === null || bb?.includeAncestors === undefined ? 'auto' : (bb.includeAncestors ? 1 : 0),
          ].join('|'),
        };
      }, () => syncFilterControlsDom()),
      subscribeKeyed((st) => {
        const sw = selectActiveSwarm(st);
        return { key: blockerContentSig(sw), sw };
      }, ({ sw }) => renderSwarmBlockers(sw)),
      subscribeKeyed((st) => {
        const p = st.prefs || {};
        const orient = p.graphOrientation || N.ui?.getGraphOrientation?.() || 'TD';
        const scale = p.uiScale || N.ui?.getUIScale?.() || 'auto';
        const visualEpoch = (p.epoch || 0) - (p.meshEpoch || 0) - (p.brightnessEpoch || 0) - (p.bgEpoch || 0);
        return { key: `${orient}|${scale}|${visualEpoch}`, orient, scale, visualEpoch };
      }, (slice, prevSlice) => {
        if (!prevSlice) return;
        const orientChanged = slice.orient !== prevSlice.orient;
        const scaleChanged = slice.scale !== prevSlice.scale;
        const visualEdit = slice.visualEpoch !== prevSlice.visualEpoch;
        if (!orientChanged && !scaleChanged && !visualEdit) return;
        if (orientChanged || visualEdit) {
          swarmGraph?.clearManualOrientation?.();
          syncOverviewBoardControls();
        }
        const v = view();
        if (v.activeSwarm && v.overviewMode === 'graph' && isSubTabVisible('subtab-overview')) {
          renderSwarmOverview(true);
          requestAnimationFrame(() => swarmGraph?.resize?.());
        } else if (swarmGraph && (orientChanged || scaleChanged)) {
          swarmGraph.reflow?.({ clearManualOrientation: orientChanged, resetViewport: true });
        }
      }),
      subscribeKeyed((st) => {
        const sw = selectActiveSwarm(st);
        const ui = selectUI(st);
        const scope = (selectGraphScope ? selectGraphScope(st) : ui.graphScope) || 'swarm';
        if ((!sw && scope !== 'workspace') || !isSubTabVisible('subtab-overview')) return { key: 'hidden', immediate: false };
        const sel = selectSelection(st);
        const ws = selectWorkspace(st);
        const proofs = selectActiveProofs(st);
        const usage = selectActiveUsage(st) || null;
        const rootId = selectRootSwarmId(st);
        const treeKey = (rootId && st.treeByRoot?.[rootId]?.key) || '';
        const sws = selectSwarmsSlice(st);
        const childSig = childCacheRenderSig(sws.childById);
        const subExpSig = Object.entries(ui.subSwarmExpanded || {}).map(([k, v]) => `${k}=${v ? 1 : 0}`).sort().join(',');
        const foldExpSig = sortedKeys(ui.foldedDoneExpanded).join(',');
        const wsLayout = (selectWsGraphLayout ? selectWsGraphLayout(st) : ui.wsGraphLayout) || 'portals';
        const wsFocus = (selectWsGraphFocus ? selectWsGraphFocus(st) : ui.wsGraphFocus) || '';
        const wsRep = ws.activeReport || resolveActiveWorkspaceReport(sw, ws.workspaces);
        const wsScopeSig = `${(ws.workspaces || []).map((r) => `${r.ws_key}:${(r.swarms || []).length}:${r.version || 0}`).join(';')}|${wsRep?.ws_key || ''}:${(wsRep?.swarms || []).length}|${(sws.list || []).filter((s) => s?.status === 'active' && !s.archived).length}`;
        const wsGraphSig = `${ws.graphAt || 0}:${ws.graphWsKey || ''}:${ws.graphLoading ? 1 : 0}:${ws.graphError || ''}:${(ws.graph?.swarms || []).length}`;
        const swKey = !sw ? 'none' : [
          sw.swarm_id, sw.status || '', sw.goal_purpose || '', sw.constraints || '',
          (sw.task_order || []).map((n) => {
            const t = sw.tasks?.[n];
            return t ? `${n}:${t.status}:${t.assignee || ''}:${t.generation || 1}:${(t.reviews || []).length}:${hasBlockingDissent(t) ? 1 : 0}:${(t.child_swarm_ids || []).join('+')}:${t.delegated_child_swarm_id || ''}` : n;
          }).join(','),
          (sw.accord_order || []).map((id) => {
            const a = sw.accords?.[id];
            return a ? `${id}:${a.phase}:${accordWinner(a)}:${accordVoterCount(a)}` : id;
          }).join(','),
          Object.values(sw.members || {}).map((m) => `${m.name}:${m.state}:${m.model_enum || ''}:${m.model_label || ''}:${m.bucket_id || ''}`).sort().join(','),
          (sw.attention || []).filter((a) => a.pending).map((a) => `${a.id}:${a.member_name || ''}`).join(','),
        ].join(';');
        return {
          key: [
            ui.activeSubTab || '', ui.overviewMode || 'graph', scope, wsLayout, wsFocus, wsScopeSig, wsGraphSig, ui.goalExpanded ? 1 : 0,
            sel.selectedItem ? `${sel.selectedItem.kind}:${sel.selectedItem.id}` : '',
            (selectActiveSwarmReady(st) || []).join(','), proofs?.report ? sw?.swarm_id || '' : '', proofs?.report?.verified_at_utc || '',
            treeKey, usagePayloadSig(usage), childSig, subExpSig, foldExpSig,
            N.ui?.getModelIconPack?.() || 'elements',
            st.prefs?.graphOrientation || N.ui?.getGraphOrientation?.() || 'TD',
            st.prefs?.uiScale || N.ui?.getUIScale?.() || 'auto',
            N.ui?.getProgressStyle?.() || 'breakout',
            swKey,
          ].join('#'),
          immediate: !sw || sw.status !== 'active',
        };
      }, ({ key, immediate }) => {
        if (key !== 'hidden') renderSwarmOverview(Boolean(immediate));
      }),
      subscribeKeyed((st) => {
        const ui = selectUI(st);
        const scope = (selectGraphScope ? selectGraphScope(st) : ui.graphScope) || 'swarm';
        if (scope !== 'workspace') return { key: 'swarm', scope: 'swarm' };
        const sw = selectActiveSwarm(st);
        const sws = selectSwarmsSlice(st);
        const ws = selectWorkspace(st);
        const rep = ws.activeReport || resolveActiveWorkspaceReport(sw, ws.workspaces);
        const wsSig = (ws.workspaces || []).map((r) => `${r.ws_key}:${r.version || 0}:${r.bus_seq || 0}:${(r.swarms || []).length}:${(r.solos || []).length}:${(r.remotes || []).length}:${r.dirty_unmerged ? 1 : 0}`).join(';');
        const listSig = (sws.list || []).map((s) => `${s.swarm_id}:${s.status || ''}:${s.updated_at || ''}:${s.accepted_tasks || 0}/${s.effective_task_count ?? s.task_count ?? 0}`).join(',');
        return {
          key: [
            sw?.swarm_id || '', sw?.updated_at || '', sw?.board_seq || 0,
            rep?.ws_key || '', rep?.version || 0, rep?.bus_seq || 0,
            ws.eventsHeadSeq || 0, wsSig, listSig,
          ].join('|'),
          scope: 'workspace',
        };
      }, (val, prev) => {
        if (val.scope !== 'workspace') return;
        if (prev?.scope !== 'workspace') refreshWorkspaceGraph(false);
        else scheduleWorkspaceGraphRefresh(false);
      }),
      subscribeKeyed((st) => {
        const sw = selectActiveSwarm(st);
        const sel = selectSelection(st).selectedItem;
        if (!sw || !sel) return { key: 'none' };
        const item = sel.kind === 'task' ? sw.tasks?.[sel.id] : sel.kind === 'accord' ? sw.accords?.[sel.id] : null;
        if (!item) return { key: `missing:${sw.swarm_id}:${sel.kind}:${sel.id}` };
        const am = sel.kind === 'task' && item.assignee ? (sw.members?.[item.assignee] || null) : null;
        const usage = selectActiveUsage(st) || null;
        const sws = selectSwarmsSlice(st);
        const rootId = selectRootSwarmId(st);
        const treeKey = (rootId && st.treeByRoot?.[rootId]?.key) || '';
        const extra = sel.kind === 'task'
          ? [item.status, item.assignee || '', item.generation || 1, (item.reviews || []).length, item.resolution_reason || '',
            item.report_summary || '', (item.missing_obligations || []).join(','), (item.child_swarm_ids || []).join(','),
            item.delegated_child_swarm_id || '', item.hold_reason || '', (item.superseded_by || []).join('+'),
            item.bypassed_by_task || '', item.bypassed_by_gate || '', item.lifecycle_receipt?.signature || '',
            getActiveOrphanHints(sw).map((h) => h.task_name).join(','),
            am?.state || '', am?.model_enum || '', am?.model_label || '', am?.bucket_id || '',
            pendingMembersSet(sw).has(item.assignee || '') ? 1 : 0, childCacheRenderSig(sws.childById, item.child_swarm_ids)].join(':')
          : [item.phase, accordWinner(item), accordVoterCount(item), (item.vetoes || []).length, (item.released_rationales || []).length,
            item.sealed_proof_ok ? 1 : 0].join(':');
        return {
          key: [sw.swarm_id, sel.kind, sel.id, extra, usagePayloadSig(usage), modelsContentSig(selectModels(st)),
            N.ui?.getModelIconPack?.() || 'elements', treeKey].join('|'),
        };
      }, () => renderSwarmDetailInspector()),
      subscribeKeyed((st) => {
        const sw = selectActiveSwarm(st);
        if (!sw || !isSubTabVisible('subtab-board')) return { key: 'hidden' };
        const brd = selectActiveBoard(st);
        const ui = selectUI(st);
        const entries = brd?.entries || [];
        const lastSeq = entries.length ? entries[entries.length - 1]?.seq : 0;
        const memberNames = Object.keys(sw.members || {}).sort().join(',');
        return {
          key: [
            ui.activeSubTab || '', sw.swarm_id, brd?.headSeq || 0, entries.length, lastSeq,
            brd?.kind || ui.boardKind || 'all', brd?.channel || '', brd?.thread || '',
            brd?.filterText ?? ui.boardFilterText ?? '', brd?.showAll ? 1 : 0, memberNames,
          ].join('|'),
        };
      }, ({ key }) => {
        if (key !== 'hidden') renderSwarmBoard();
      }),
      subscribeKeyed((st) => {
        const sw = selectActiveSwarm(st);
        if (!sw || !isSubTabVisible('subtab-members')) return { key: 'hidden' };
        const ui = selectUI(st);
        const usage = selectActiveUsage(st) || null;
        const models = selectModels(st);
        const pendingSet = pendingMembersSet(sw);
        const taskAssignSig = Object.values(sw.tasks || {})
          .map((t) => `${t.name}:${t.status || ''}:${t.assignee || ''}:${(t.reviews || []).map((r) => r?.witness || '').join('+')}`)
          .sort().join(',');
        const memSig = Object.values(sw.members || {}).map((m) => [
          m.name, m.state, m.model_enum || '', m.model_label || '', m.bucket_id || '',
          m.fallback_from_3p ? 1 : 0, m.original_model || '', m.horizontal_switches || 0,
          pendingSet.has(m.name) ? 1 : 0,
        ].join(':')).sort().join(',');
        return {
          key: [
            ui.activeSubTab || '', sw.swarm_id, ui.memberStateFilter || 'all', ui.memberFilterText || '',
            N.ui?.getModelIconPack?.() || 'elements', usagePayloadSig(usage), modelsContentSig(models),
            sortedKeys(ui.expandedMembers).join(','), taskAssignSig, memSig,
          ].join('|'),
        };
      }, ({ key }) => {
        if (key !== 'hidden') renderSwarmMembers();
      }),
      subscribeKeyed((st) => {
        const sw = selectActiveSwarm(st);
        if (!sw || !isSubTabVisible('subtab-proofs')) return { key: 'hidden' };
        const ui = selectUI(st);
        const p = selectActiveProofs(st);
        const rep = p?.report || null;
        return {
          key: [
            ui.activeSubTab || '', sw.swarm_id, (sw.lineage?.child_swarm_ids || []).length, sw.lineage?.depth || 0,
            p?.loading ? 1 : 0, p?.error || '', rep?.verified_at_utc || 'none', rep?.passed ? 1 : 0,
            (rep?.items || []).length, (rep?.child_rollups || []).length, p?.hasRaw ? 1 : 0,
            sortedKeys(p?.expandedIndices).join(','),
          ].join('|'),
        };
      }, ({ key }) => {
        if (key !== 'hidden') renderSwarmProofs();
      }),
      subscribeKeyed((st) => {
        const sw = selectActiveSwarm(st);
        if (!sw || !isSubTabVisible('subtab-blackboard')) return { key: 'hidden' };
        const ui = selectUI(st);
        const bb = selectActiveBlackboard(st);
        const isChild = (sw.lineage?.depth || 0) > 0;
        const ancVal = bb?.includeAncestors === null || bb?.includeAncestors === undefined ? isChild : Boolean(bb.includeAncestors);
        const eSig = (bb?.entries || []).map((e) => `${e.swarm_id}:${e.id}:${e.seq}:${e.status || ''}:${e.entry_sha256 || ''}`).join(';');
        return {
          key: [
            ui.activeSubTab || '', sw.swarm_id, isChild ? 1 : 0, ancVal ? 1 : 0, bb?.kind || '', bb?.filterText || '',
            bb?.loading ? 1 : 0, eSig,
          ].join('|'),
        };
      }, ({ key }) => {
        if (key !== 'hidden') renderSwarmBlackboard();
      }),
      subscribeKeyed((st) => {
        if (!qs('swarm-switcher-popover') || qs('swarm-switcher-popover').classList.contains('hidden')) return { key: 'closed' };
        const sws = selectSwarmsSlice(st);
        const sel = selectSelection(st);
        const ui = selectUI(st);
        const rootId = selectRootSwarmId(st);
        const treeKey = (rootId && st.treeByRoot?.[rootId]?.key) || '';
        const listSig = (sws.list || []).map((s) => `${s.swarm_id}:${s.status}:${s.archived ? 1 : 0}:${s.paused ? 1 : 0}:${s.updated_at || ''}:${s.accepted_tasks || 0}/${s.effective_task_count ?? s.task_count ?? 0}:${s.skipped_tasks || 0}:${s.issue_count ?? ''}:${s.pending_attention || 0}:${(s.task_buckets || []).join(',')}`).join(';');
        const usageSig = Object.entries(st.usageBySwarm?.byId || {}).map(([id, u]) => `${id}:${u?.data?.total?.input_tokens || 0}`).sort().join(',');
        return {
          key: [
            listSig, sel.selectedSwarmId || '', ui.switcherFilter || 'all',
            sortedKeys(ui.collapsedTreeNodes).join(','), treeKey, usageSig,
            childCacheRenderSig(sws.childById), N.ui?.getProgressStyle?.() || 'breakout',
          ].join('#'),
        };
      }, ({ key }) => {
        if (key !== 'closed') renderSwarmSwitcherList();
      }),
      subscribeKeyed((st) => {
        const sw = selectActiveSwarm(st);
        const ws = selectWorkspace(st);
        const rep = ws.activeReport || resolveActiveWorkspaceReport(sw, ws.workspaces);
        const wsListSig = (ws.workspaces || []).map((r) => `${r.ws_key}:${r.version || 0}:${r.bus_seq || 0}:${r.dirty_unmerged ? 1 : 0}:${(r.swarms || []).length}:${(r.solos || []).length}:${(r.remotes || []).length}`).join(';');
        return {
          key: [
            sw?.swarm_id || '', sw?.status || '', ws.peersOpen ? 1 : 0, ws.peersAt || 0,
            rep?.ws_key || '', rep?.version || 0, rep?.bus_seq || 0,
            wsListSig, ws.eventsWsKey || '', ws.eventsHeadSeq || 0, (ws.events || []).length,
          ].join('|'),
          open: Boolean(ws.peersOpen),
        };
      }, ({ open }) => {
        renderWorkspacePeersChip();
        if (open) renderWorkspacePeersDrawer(false);
        else hide('swarm-peers-drawer');
      })
    );
    if (selectSwarmsSlice(N.store.getState()).loaded) renderSwarm(false);
  }

  function bindSwarmEvents() {
    ensureUiState();
    const toggleGoal = () => {
      const next = !view().goalExpanded;
      if (hasStore()) {
        dispatch(N.actions.uiUpdated({ goalExpanded: next }));
        if (!isStoreSubscribed() && view().activeSwarm) syncGoalCaption(view().activeSwarm);
      } else {
        S.goalExpanded = next;
        if (S.activeSwarm) syncGoalCaption(S.activeSwarm);
      }
    };
    const onPrune = () => {
      N.ui.closeAllPopovers();
      const sw = view().activeSwarm;
      if (sw) promptPruneSwarm(sw.swarm_id, sw.title, sw.lineage?.parent_swarm_id);
    };
    const rerenderOverview = () => {
      const sw = view().activeSwarm;
      if (sw && !isStoreSubscribed()) renderSwarmOverview(true);
    };
    const rerenderMembers = () => {
      domKeyCache?.delete(qs('members-list'));
      if (!isStoreSubscribed()) renderSwarmMembers();
    };
    const setBoardFilter = (ch, th) => {
      const sid = view().activeSwarm?.swarm_id;
      if (hasStore()) {
        if (sid) {
          dispatch(N.actions.boardFilterChanged(sid, ch !== null ? { channel: ch, thread: '' } : { thread: th }));
        }
        if (!isStoreSubscribed()) renderSwarmBoard();
      } else {
        if (ch !== null) {
          S.boardChannel = ch;
          S.boardThread = '';
        } else S.boardThread = th;
        renderSwarmBoard();
      }
    };
    const bindStoreSeg = (attr, dataKey, stateKey, onPick) => {
      if (!hasStore()) return bindSeg(attr, dataKey, stateKey, onPick);
      document.querySelectorAll(`[${attr}]`).forEach((btn) => btn.addEventListener('click', () => {
        const val = btn.dataset[dataKey];
        onPick(val);
        syncSegActiveDom(attr, dataKey, val);
      }));
    };
    const bindings = [
      ['sw-ov-goal', 'click', toggleGoal], ['sw-ov-goal-wide', 'click', toggleGoal],
      ['btn-empty-start-swarm', 'click', () => handoff(
        '/nectere — help me plan and launch a Nexum-backed swarm for the current workspace.',
        N.api.currentConvId(), 'New Nectere swarm'
      )],
      ['btn-follow-chat-inline', 'click', () => {
        if (hasStore()) {
          dispatch(N.actions.autoFollowConvSet(true));
          dispatch(N.actions.itemSelected(null));
        } else {
          S.autoFollowConv = true;
          S.selectedSwarmItem = null;
        }
        refreshSwarmView({ abortInFlight: true, priority: 'high', fastSwitch: true });
      }],
      ['btn-swarm-peek-coord', 'click', () => N.api.openConversation(view().activeSwarm?.coordinator_conversation_id)],
      ['menu-swarm-details', 'click', () => {
        N.ui.closeAllPopovers();
        const nextOpen = !view().swarmDetailsOpen;
        if (hasStore()) {
          dispatch(N.actions.uiUpdated({ swarmDetailsOpen: nextOpen }));
          if (nextOpen) closeWorkspacePeersDrawer();
          if (!isStoreSubscribed()) renderSwarmDetailsDrawer();
        } else {
          S.swarmDetailsOpen = nextOpen;
          if (S.swarmDetailsOpen) closeWorkspacePeersDrawer();
          renderSwarmDetailsDrawer();
        }
      }],
      ['btn-prune-branch', 'click', onPrune], ['menu-swarm-prune', 'click', onPrune], ['menu-swarm-finish', 'click', promptFinishActiveSwarm],
      ['btn-sw-inspector-close', 'click', closeSwarmInspector],
      ['board-filter-text', 'input', (e) => {
        const val = e?.target?.value ?? qs('board-filter-text')?.value ?? '';
        const sid = view().activeSwarm?.swarm_id;
        if (hasStore()) {
          if (sid) dispatch(N.actions.boardFilterChanged(sid, { filterText: val }));
          dispatch(N.actions.uiUpdated({ boardFilterText: val }));
          if (!isStoreSubscribed()) renderSwarmBoard();
        } else renderSwarmBoard();
      }],
      ['mem-filter-text', 'input', (e) => {
        const val = e?.target?.value ?? qs('mem-filter-text')?.value ?? '';
        if (hasStore()) {
          dispatch(N.actions.uiUpdated({ memberFilterText: val }));
          if (!isStoreSubscribed()) renderSwarmMembers();
        } else rerenderMembers();
      }],
      ['btn-board-show-all', 'click', () => {
        const v = view();
        const sid = v.activeSwarm?.swarm_id;
        if (hasStore()) {
          if (sid) dispatch(N.actions.boardFilterChanged(sid, { showAll: !v.boardShowAll }));
          if (!isStoreSubscribed()) renderSwarmBoard();
        } else {
          S.boardShowAll = !S.boardShowAll;
          renderSwarmBoard();
        }
      }],
      ['btn-board-jump-latest', 'click', () => {
        const f = qs('board-feed');
        const sid = view().activeSwarm?.swarm_id;
        if (hasStore()) {
          if (sid) dispatch(N.actions.boardFilterChanged(sid, { autoScroll: true }));
        } else S.boardAutoScroll = true;
        if (f) f.scrollTop = f.scrollHeight;
        hide('btn-board-jump-latest');
      }],
      ['btn-run-verify', 'click', () => runOfflineVerify(view().proofHasRaw, false)],
      ['btn-verify-tree', 'click', () => runOfflineVerify(view().proofHasRaw, true)],
      ['subtab-btn-blackboard', 'click', () => refreshSwarmBlackboard(true)],
      ['bb-filter-text', 'input', (e) => {
        const val = e?.target?.value ?? qs('bb-filter-text')?.value ?? '';
        const sid = view().activeSwarm?.swarm_id;
        if (hasStore()) {
          if (sid) dispatch(N.actions.blackboardFilterChanged(sid, { filterText: val }));
          if (!isStoreSubscribed()) renderSwarmBlackboard();
        } else renderSwarmBlackboard();
      }],
      ['btn-bb-ancestors', 'click', () => {
        const v = view();
        const sid = v.activeSwarm?.swarm_id;
        const cur = v.bbIncludeAncestors === null ? (v.activeSwarm?.lineage?.depth || 0) > 0 : Boolean(v.bbIncludeAncestors);
        if (hasStore()) {
          if (sid) dispatch(N.actions.blackboardFilterChanged(sid, { includeAncestors: !cur }));
        } else S.bbIncludeAncestors = !cur;
        refreshSwarmBlackboard(true);
      }],
    ];
    for (const [id, ev, fn] of bindings) qs(id)?.addEventListener(ev, fn);
    bindStoreSeg('data-ov-mode', 'ovMode', 'overviewMode', (val) => {
      if (hasStore()) {
        dispatch(N.actions.uiUpdated({ overviewMode: val }));
        if (!isStoreSubscribed()) rerenderOverview();
      } else rerenderOverview();
    });
    const orientBtns = new Set([qs('btn-ov-orient-td'), qs('btn-ov-orient-lr'), ...(document.querySelectorAll?.('[data-ov-orient]') || [])].filter(Boolean));
    orientBtns.forEach((btn) => {
      btn.addEventListener('click', () => {
        swarmGraph?.clearManualOrientation?.();
        const orientVal = btn.dataset?.ovOrient || btn.getAttribute?.('data-ov-orient');
        if (N.ui?.setGraphOrientation) N.ui.setGraphOrientation(orientVal);
        else ensureGraph().setOrientation?.(orientVal);
        syncOverviewBoardControls();
      });
    });
    const scopeBtns = new Set([qs('btn-graph-scope-swarm'), qs('btn-graph-scope-workspace'), ...(document.querySelectorAll?.('[data-graph-scope]') || [])].filter(Boolean));
    scopeBtns.forEach((btn) => {
      btn.addEventListener('click', () => {
        setGraphScope(btn.dataset?.graphScope || btn.getAttribute?.('data-graph-scope') || 'swarm');
      });
    });
    const layoutBtns = new Set([qs('btn-ws-layout-portals'), qs('btn-ws-layout-metro'), ...(document.querySelectorAll?.('[data-ws-layout]') || [])].filter(Boolean));
    layoutBtns.forEach((btn) => {
      btn.addEventListener('click', () => {
        setWsGraphLayout(btn.dataset?.wsLayout || btn.getAttribute?.('data-ws-layout') || 'portals');
      });
    });
    qs('btn-ws-clear-focus')?.addEventListener('click', () => setWsGraphFocus(''));
    delegateClick(qs('sw-step-bar'), [['[data-step-task]', (el) => {
      const taskName = el.dataset.stepTask;
      const v = view();
      if (!taskName || !v.activeSwarm) return;
      const same = v.selectedSwarmItem?.kind === 'task' && v.selectedSwarmItem.id === taskName;
      const nextSel = same ? null : { kind: 'task', id: taskName };
      if (hasStore()) dispatch(N.actions.itemSelected(nextSel));
      else S.selectedSwarmItem = nextSel;
      const k = same ? null : `task:${taskName}`;
      ensureGraph().setSelectedKey(k);
      if (k) ensureGraph().focusNode(k);
      if (!isStoreSubscribed()) renderSwarmOverview(true);
    }]]);
    bindStoreSeg('data-board-kind', 'boardKind', 'boardKind', (val) => {
      const sid = view().activeSwarm?.swarm_id;
      if (hasStore()) {
        if (sid) dispatch(N.actions.boardFilterChanged(sid, { kind: val }));
        dispatch(N.actions.uiUpdated({ boardKind: val }));
        if (!isStoreSubscribed()) renderSwarmBoard();
      } else renderSwarmBoard();
    });
    bindStoreSeg('data-mem-state', 'memState', 'memberStateFilter', (val) => {
      if (hasStore()) {
        dispatch(N.actions.uiUpdated({ memberStateFilter: val }));
        if (!isStoreSubscribed()) rerenderMembers();
      } else rerenderMembers();
    });
    bindStoreSeg('data-bb-kind', 'bbKind', 'bbKind', (val) => {
      const sid = view().activeSwarm?.swarm_id;
      if (hasStore()) {
        if (sid) dispatch(N.actions.blackboardFilterChanged(sid, { kind: val }));
        if (!isStoreSubscribed()) renderSwarmBlackboard();
      } else renderSwarmBlackboard();
    });
    qs('board-feed')?.addEventListener('scroll', () => {
      const feed = qs('board-feed');
      const near = feed.scrollHeight - feed.scrollTop - feed.clientHeight < 48;
      const v = view();
      if (near !== v.boardAutoScroll) {
        if (hasStore()) {
          if (v.activeSwarm?.swarm_id) dispatch(N.actions.boardFilterChanged(v.activeSwarm.swarm_id, { autoScroll: near }));
        } else S.boardAutoScroll = near;
      }
      hide('btn-board-jump-latest', near);
    });
    delegateClick(qs('board-feed'), [
      ['[data-board-pick-channel]', (el) => setBoardFilter(el.dataset.boardPickChannel, null)],
      ['[data-board-pick-thread]', (el) => setBoardFilter(null, el.dataset.boardPickThread)],
      ['[data-board-jump-kind]', (el) => {
        if (!view().activeSwarm) return;
        const nextSel = { kind: el.dataset.boardJumpKind, id: el.dataset.boardJumpId };
        if (hasStore()) dispatch(N.actions.itemSelected(nextSel));
        else S.selectedSwarmItem = nextSel;
        N.switchSubTab('overview');
        if (!isStoreSubscribed()) renderSwarmOverview(true);
      }],
    ]);
    delegateClick(qs('board-facet-bar'), [
      ['[data-filter-channel]', (el) => setBoardFilter(el.dataset.filterChannel, null)],
      ['[data-filter-thread]', (el) => setBoardFilter(null, el.dataset.filterThread)],
    ]);
    delegateClick(qs('members-list'), [
      ['[data-mem-open]', (el) => N.api.openConversation(el.dataset.memOpen)],
      ['[data-mem-kill]', (el) => promptKillMember(el.dataset.memKill)],
      ['[data-mem-toggle]', (el) => {
        const mName = el.dataset.memToggle;
        if (hasStore()) {
          dispatch(N.actions.memberExpandedToggled(mName));
          if (!isStoreSubscribed()) rerenderMembers();
        } else {
          toggleSet(S.expandedMembers, mName);
          rerenderMembers();
        }
      }],
    ]);
    qs('members-list')?.addEventListener('change', (e) => {
      const s = e.target.closest('[data-mem-model]');
      if (s) handleModelChange(s);
    });
    delegateClick(qs('blackboard-list'), [['[data-bb-key]', (d) => {
      const v = view();
      const sid = v.activeSwarm?.swarm_id;
      const bbKey = d.dataset.bbKey;
      if (hasStore()) {
        if (sid) dispatch(N.actions.blackboardEntryToggled(sid, bbKey, Boolean(d.open)));
      } else {
        if (d.open) S.expandedBlackboard.add(bbKey);
        else S.expandedBlackboard.delete(bbKey);
      }
    }]], 'toggle', true);
    delegateClick(qs('proofs-list'), [
      ['[data-proof-diagnose]', (el) => {
        const v = view();
        const it = v.activeSwarm && v.proofReport?.items?.[Number(el.dataset.proofDiagnose)];
        if (!it) return;
        handoff(
          `Investigate failed offline Nexum proof "${it.name}" (${it.kind}, outcome ${it.outcome}, head ${(it.head || '').slice(0, 16)}) `
            + `in swarm "${v.activeSwarm.title || v.activeSwarm.swarm_id}". Error: ${redactPaths(it.error || 'verification failed')}.`,
          v.activeSwarm.coordinator_conversation_id || N.api.currentConvId(), `Investigate proof ${it.name}`
        );
      }],
      ['[data-copy-proof]', async (copy) => {
        copy.disabled = true;
        try {
          const j = await ensureProofRawJson(Number(copy.dataset.copyProof));
          if (j) {
            await navigator.clipboard.writeText(j);
            N.ui.showToast('Copied proof JSON.', { variant: 'ok', durationMs: 2400 });
          }
        } catch (_) {
          N.ui.showToast('Clipboard unavailable in this frame — select directly from the preview.', { variant: 'warn' });
        } finally { copy.disabled = false; }
      }],
      ['[data-proof-toggle]', async (tg) => {
        const idx = Number(tg.dataset.proofToggle);
        const v = view();
        const sid = v.activeSwarm?.swarm_id;
        const wasOpen = hasFlag(v.expandedProofs, idx);
        if (wasOpen) {
          if (hasStore()) {
            if (sid) dispatch(N.actions.proofExpandedToggled(sid, idx, false));
            if (!isStoreSubscribed()) return renderSwarmProofs();
            return;
          }
          S.expandedProofs.delete(idx);
          return renderSwarmProofs();
        }
        if (hasStore()) {
          if (sid) dispatch(N.actions.proofExpandedToggled(sid, idx, true));
          if (!isStoreSubscribed()) renderSwarmProofs();
        } else {
          S.expandedProofs.add(idx);
          renderSwarmProofs();
        }
        try {
          const j = await ensureProofRawJson(idx);
          const pre = qs(`proof-json-${idx}`);
          if (pre) pre.textContent = j || 'No export payload available.';
        } catch (err) {
          const pre = qs(`proof-json-${idx}`);
          if (pre) pre.textContent = `Could not load proof JSON: ${redactPaths(err.message)}`;
        }
      }],
    ]);
  }

  N.swarm = {
    bindEvents: bindSwarmEvents, bindStoreSubscriptions: bindSwarmStoreSubscriptions,
    refresh: refreshSwarmView, refreshUsage: refreshSwarmUsage,
    refreshBlackboard: refreshSwarmBlackboard, refreshPeers: refreshWorkspacePeers,
    openWorkspaceGraph, refreshWorkspaceGraph,
    renderSwitcherList: renderSwarmSwitcherList, renderMembers: renderSwarmMembers,
    renderSubTab: (name) => {
      ensureUiState();
      if (!view().activeSwarm) return;
      ({
        overview: () => renderSwarmOverview(false), board: renderSwarmBoard,
        members: renderSwarmMembers, proofs: renderSwarmProofs, blackboard: renderSwarmBlackboard,
      })[name]?.();
    },
    runVerify: runOfflineVerify, closeInspector: closeSwarmInspector, closeWorkspacePeersDrawer,
    effectiveTaskBucket, computeSwarmLineage,
    computeEffectiveProgress, isGhostStatus, summarizeSwarmSwitcher, resolveSwitcherTaskBuckets,
    renderDetailInspector: renderSwarmDetailInspector, renderBoardHeaderBar, renderChrome: renderSwarmChrome,
    closeDetails: () => {
      ensureUiState();
      const v = view();
      if (v.swarmDetailsOpen) {
        if (hasStore()) dispatch(N.actions.uiUpdated({ swarmDetailsOpen: false }));
        else S.swarmDetailsOpen = false;
        hide('swarm-details-drawer');
        return true;
      }
      return closeWorkspacePeersDrawer();
    },
    updateTabTitle: updateSwarmTabTitle,
    onPrefsChanged: () => {
      ensureUiState();
      const v = view();
      domKeyCache?.delete(qs('members-list'));
      swarmGraph?.clearManualOrientation?.();
      if (v.activeSwarm) {
        const prog = computeEffectiveProgress(v.activeSwarm);
        renderSwarmStepBar(prog.allTasks, prog.pendingSet, prog.lineage, prog);
        syncOverviewBoardControls();
        renderSwarmOverview(true);
        if (v.overviewMode === 'graph' && isSubTabVisible('subtab-overview')) {
          requestAnimationFrame(() => swarmGraph?.resize?.());
        }
        if (isSubTabVisible('subtab-members')) renderSwarmMembers();
        if (v.selectedSwarmItem) renderSwarmDetailInspector();
      } else if (swarmGraph) {
        swarmGraph.reflow?.({ clearManualOrientation: true });
      }
      renderSwarmSwitcherList();
      N.gyro?.scan?.();
    },
    reflow: () => {
      ensureUiState();
      const v = view();
      if (qs('tab-swarm')?.classList.contains('active') && v.activeSwarm && v.overviewMode === 'graph') ensureGraph().resize();
    },
  };
})(window);
