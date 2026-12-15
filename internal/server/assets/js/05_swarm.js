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

  const C = (N._swarmInternals = {
    get S() { return N.state || (N.state = {}); },
    swarmGraph: null,
    boundStore: null,
    storeUnsubscribes: [],
    initDom,
  });

  let milestoneSwarmId = '';
  let seenTaskBuckets = new Map();
  let seenAccordPhases = new Map();
  let seenPendingAttn = new Set();
  let seenSwarmStatus = '';
  const WS_GRAPH_DEBOUNCE_MS = 180;
  let refreshSeq = 0;
  let refreshInFlight = false;
  let refreshPending = false;
  let refreshAbort = null;
  let lastConvCheckAt = 0;
  let swarmUsageSync = null;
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
      if (!hasStore()) Object.assign(C.S, { swarmUsage: null, swarmUsageSwarmId: '' });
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
        if (refreshOverview && v.overviewMode === 'graph' && isSubTabVisible('subtab-overview')) C.renderSwarmOverview(true);
        if (isSubTabVisible('subtab-members')) C.renderSwarmMembers();
        if (!qs('swarm-switcher-popover')?.classList.contains('hidden')) C.renderSwarmSwitcherList();
      }
      return;
    }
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
    const pendingTitle = C.S.swarms.find((s) => s.swarm_id === swarmId)?.title || swarmId;
    const [plain, swBtn, swTxt] = [qs('swarm-title'), qs('btn-swarm-switcher'), qs('swarm-switcher-text')];
    if (plain && swBtn && swTxt) {
      plain.textContent = swTxt.textContent = `${pendingTitle} · Switching…`;
      swBtn.setAttribute('aria-busy', 'true');
    }
    hide('swarm-detached-bar', !(C.S.chatSwarmId && swarmId !== C.S.chatSwarmId));
    N.ui?.closeAllPopovers?.();
    refreshSwarmView({ abortInFlight: true, priority: 'high', fastSwitch: true });
  }

  function ensureGraph() {
    if (C.swarmGraph) return C.swarmGraph;
    C.swarmGraph = N.graph.createGraphController({
      svg: qs('swarm-svg'), viewport: qs('swarm-graph-box'), emptyEl: qs('swarm-graph-empty'),
      controlsEl: null, legendEl: null, prefix: 'sw',
      onSelect: (node) => {
        if (node.kind === 'goal') {
          N.planChat?.expand?.();
          qs('chat-draft')?.focus?.();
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
      onOpenChat: (cid) => N.api.openConversation(cid),
      onOpenSubSwarm: (cid) => selectSwarm(cid),
      onToggleSubSwarm: (cid) => C.toggleSubSwarmDock(cid),
      onToggleFoldedDone: (tn) => C.toggleFoldedDoneDock(tn),
    });
    return C.swarmGraph;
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

  async function syncBoardForActiveSwarm(activeSwarm, fetchOpts, seq) {
    if (!activeSwarm) {
      if (!hasStore()) Object.assign(C.S, { boardSwarmId: null, boardEntries: [], boardHeadSeq: 0 });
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
        Object.assign(C.S, {
          boardSwarmId: sid, boardEntries: entries, boardHeadSeq: headSeq,
          boardShowAll: false, boardAutoScroll: true, goalExpanded: false,
        });
        C.S.expandedMembers.clear();
        C.S.expandedProofs.clear();
      }
    } else if ((activeSwarm.board_seq || 0) > v.boardHeadSeq) {
      const bResp = await N.api.fetch(`/api/swarms/${encodeURIComponent(sid)}/board?since=${v.boardHeadSeq}&limit=1000`, fetchOpts);
      if (seq !== refreshSeq) return false;
      const delta = bResp.entries || [];
      if (hasStore()) {
        dispatch(N.actions.boardDeltaAppended(sid, delta, bResp.head_seq || 0));
      } else {
        if (delta.length) {
          const seen = new Set(C.S.boardEntries.map((e) => e.seq));
          for (const e of delta) if (!seen.has(e.seq)) C.S.boardEntries.push(e);
          if (C.S.boardEntries.length > 2000) C.S.boardEntries = C.S.boardEntries.slice(-2000);
        }
        C.S.boardHeadSeq = Math.max(C.S.boardHeadSeq, bResp.head_seq || 0);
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
        C.S.lastSyncAt = Date.now();
        C.S.consecutiveErrors = 0;
        N.ui.setOutage('');
      }
    };
    let hasBlackboardCount = false;
    const setActive = (sw, ready = [], bbCount = undefined, effectiveStats = undefined, orphanHints = undefined) => {
      hasBlackboardCount = Number.isFinite(bbCount);
      if (sw) cacheSwarmSurgeryMeta(sw, effectiveStats, orphanHints);
      else if (!hasStore()) {
        C.S.activeEffectiveStats = null;
        C.S.activeOrphanHints = [];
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
        C.S.activeSwarm = sw && hasBlackboardCount ? { ...sw, blackboard_count: bbCount } : sw || null;
        C.S.activeSwarmReady = ready || [];
        if (Array.isArray(sw?.workspace_uris) && sw.workspace_uris.length && !(C.S.workspaceUris || []).length) {
          C.S.workspaceUris = [...sw.workspace_uris];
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
          C.S.swarms = swarmsList;
          C.S.swarmsLoaded = true;
        }
        markSynced();
      }
      const convId = N.api.currentConvId();
      let matchedConv = false;
      const curBeforeConv = view();
      const convFresh = !opts.fastSwitch && !(lastConvCheckAt > 0 && (Date.now() - lastConvCheckAt) < 15000);
      if (!convId) {
        if (hasStore()) dispatch(N.actions.chatSwarmResolved(null, { follow: false }));
        else C.S.chatSwarmId = null;
      } else if (curBeforeConv.autoFollowConv || convFresh) {
        try {
          const byConv = await N.api.fetch(`/api/conversations/${encodeURIComponent(convId)}/swarm`, fetchOpts);
          if (seq !== refreshSeq) return;
          N.outcome.attach(byConv);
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
              hasBlackboardCount = Number.isFinite(convBbCount);
              markSynced();
              matchedConv = true;
            }
          } else {
            C.S.chatSwarmId = convSwId;
            if (followNow) {
              C.S.selectedSwarmId = convSwId;
              setActive(byConv.swarm, byConv.ready_tasks, convBbCount, byConv.effective_stats, byConv.orphan_hints);
              matchedConv = true;
            }
          }
        } catch (err) {
          if (seq !== refreshSeq || err?.name === 'AbortError') return;
          if (err.status === 401) throw err;
          if (err.status === 404) {
            if (hasStore()) dispatch(N.actions.chatSwarmResolved(null, { follow: false }));
            else C.S.chatSwarmId = null;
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
            else C.S.selectedSwarmId = targetId;
          }
        }
        if (targetId) {
          let d = null;
          try { d = await N.api.fetch(`/api/swarms/${encodeURIComponent(targetId)}`, fetchOpts); }
          catch (err) {
            if (seq !== refreshSeq || err?.name === 'AbortError') return;
            if (err.status !== 404) throw err;
            if (hasStore()) dispatch(N.actions.swarmSelected(null, { autoFollowConv: true }));
            else Object.assign(C.S, { selectedSwarmId: null, pendingDeepLinkTask: '', autoFollowConv: true });
            const afterErr = view();
            const fb = afterErr.chatSwarmId || firstActiveId(afterErr.swarms);
            if (fb && fb !== targetId) {
              if (hasStore()) dispatch(N.actions.swarmSelected(fb, { autoFollowConv: true }));
              else C.S.selectedSwarmId = fb;
              d = await N.api.fetch(`/api/swarms/${encodeURIComponent(fb)}`, fetchOpts);
            }
            N.ui?.showToast?.(`Swarm "${targetId}" not found.`, { variant: 'warn', durationMs: 4000 });
          }
          if (seq !== refreshSeq) return;
          N.outcome.attach(d);
          setActive(d?.swarm, d?.ready_tasks, d?.blackboard_count ?? d?.swarm?.blackboard_count, d?.effective_stats, d?.orphan_hints);
        } else {
          if (hasStore()) dispatch(N.actions.activeSwarmCleared());
          else {
            C.S.activeSwarm = null;
            C.S.activeSwarmReady = [];
          }
        }
      }
      if (seq !== refreshSeq) return;
      const v1 = view();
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
      }
      if (!isStoreSubscribed()) {
        hide('swarm-detached-bar', !(v1.chatSwarmId && v1.selectedSwarmId && v1.selectedSwarmId !== v1.chatSwarmId));
      }
      if (!(await syncBoardForActiveSwarm(v1.activeSwarm, fetchOpts, seq)) || seq !== refreshSeq) return;
      N.syncSseSwarmId?.();
      const v2 = view();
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
      C.refreshWorkspacePeers(false);
      // Modern details already include the badge count. Read the full notes on
      // demand, preserving the old fallback for servers without counts.
      if (!hasBlackboardCount || isSubTabVisible('subtab-blackboard')) refreshSwarmBlackboard(false);
    } catch (err) {
      if (seq !== refreshSeq || err?.name === 'AbortError') return;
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
    if (hasStore()) toggleSet(localCancelStacksExpanded, key);
    else {
      if (!(C.S.expandedCancelStacks instanceof Set)) C.S.expandedCancelStacks = new Set();
      toggleSet(C.S.expandedCancelStacks, key);
    }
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
    N.outcome.attach(resp);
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


  Object.assign(C, {
    WS_GRAPH_DEBOUNCE_MS, childFetchInFlight, renderedBranchExpanded, domKeyCache, isGhostStatus, apiSkipTask, apiCancelTask, apiHoldTask, apiResumeTask, apiArchiveSwarm, hasStore, storeState, dispatch, isStoreSubscribed, hasFlag, getEntry, sortedKeys, sameDomKey, subscribeKeyed, ensureUiState, view, toggleSet, insertBeforeFirstChild, handoff, optTag, kvDivs, isSubTabVisible, accordVoterCount, accordWinner, accordOutcomeHash, isSealedAccordPrivacy, normalizeWsKey, computeSwarmLineage, taskUpstreamDeps, usagePayloadSig, applySwarmUsage, selectSwarm, ensureGraph, getActiveOrphanHints, effectiveTaskBucket, describeTaskLineage, computeEffectiveProgress, taskGlyphHtml, taskPillClass, selectAndFocusSwarmTask, selectAndFocusSwarmAccord, pendingMembersSet, updateSwarmTabTitle, refreshSwarmUsage, findTreeNode, buildTreePath, refreshSwarmBlackboard, refreshSwarmView, isCancelStackExpanded, toggleCancelStackExpanded, applySwarmSummaryPatch, applySurgeryResponse,
  });
})(window);
