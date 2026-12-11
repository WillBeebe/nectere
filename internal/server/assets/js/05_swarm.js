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
    S = N.state;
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
  let refreshSeq = 0;
  let refreshInFlight = false;
  let refreshPending = false;
  let refreshAbort = null;
  let lastConvCheckAt = 0;
  let swarmUsageSync = null;

  const UI_SETS = ['collapsedTreeNodes', 'expandedBlackboard', 'foldedDoneExpanded'];
  const UI_MAPS = ['subSwarmExpanded', 'childSwarmCache', 'lastBranchExpanded', 'swarmUsageCache'];
  const UI_DEFAULTS = {
    boardChannel: '', boardThread: '', bbKind: '', bbIncludeAncestors: null, bbEntries: [], bbSwarmId: null,
    bbLoading: false, bbLoadingSwarmId: '', bbFetchKey: '', bbFetchAt: 0, swarmTree: null, swarmTreeKey: '', swarmTreeAt: 0, wsWorkspaces: [], wsActiveReport: null,
    wsPeersOpen: false, wsPeersAt: 0, wsPeersRenderSig: '', wsPeersTargetSig: '', wsEvents: [], wsEventsWsKey: '',
    wsEventsHeadSeq: 0, wsEventsLoaded: false, swarmUsageSwarmId: '', lastBoardChanSig: '',
    lastBoardThreadSig: '', lastBlackboardRenderSig: '', lastProofsRenderSig: '',
    switcherFilter: 'all',
  };

  function ensureUiState() {
    initDom();
    for (const k of UI_SETS) if (!(S[k] instanceof Set)) S[k] = new Set();
    for (const k of UI_MAPS) if (!(S[k] instanceof Map)) S[k] = new Map();
    for (const [k, v] of Object.entries(UI_DEFAULTS)) if (S[k] === undefined) S[k] = Array.isArray(v) ? [] : v;
  }

  const toggleSet = (set, key) => (set.has(key) ? set.delete(key) : set.add(key));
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
    initDom();
    if (!id) {
      Object.assign(S, { swarmUsage: null, swarmUsageSwarmId: '' });
      return renderTokenPopover(qs('btn-sw-tokens'), qs('sw-tokens-popover'), null, 'Agent');
    }
    if (S.activeSwarm?.swarm_id !== id || !data) return;
    const changed = usagePayloadSig(S.swarmUsage) !== usagePayloadSig(data) || S.swarmUsageSwarmId !== id;
    Object.assign(S, { swarmUsage: data, swarmUsageSwarmId: id });
    if (!changed) return;
    renderTokenPopover(qs('btn-sw-tokens'), qs('sw-tokens-popover'), data, 'Agent');
    if (refreshOverview && S.overviewMode === 'graph' && isSubTabVisible('subtab-overview')) {
      S.lastSwarmRenderSig = '';
      renderSwarmOverview(true);
    }
    if (isSubTabVisible('subtab-members')) renderSwarmMembers();
    if (!qs('swarm-switcher-popover')?.classList.contains('hidden')) renderSwarmSwitcherList();
  }

  function selectSwarm(swarmId) {
    if (!swarmId) return;
    ensureUiState();
    const cu = N.api?.lruGetUsage?.(S.swarmUsageCache, swarmId) || S.swarmUsageCache.get(swarmId);
    Object.assign(S, {
      selectedSwarmId: swarmId, autoFollowConv: false, pendingDeepLinkTask: '', selectedSwarmItem: null,
      proofReport: null, proofSwarmId: null, proofHasRaw: false, swarmDetailsOpen: false,
      wsPeersOpen: false, wsPeersAt: 0, wsPeersRenderSig: '', boardChannel: '', boardThread: '',
      bbKind: '', bbIncludeAncestors: null, bbEntries: [], bbSwarmId: null, bbLoading: false, bbLoadingSwarmId: '',
      bbFetchKey: '', bbFetchAt: 0, swarmTreeKey: '', lastSwarmRenderSig: '', lastBlackboardRenderSig: '',
      swarmUsage: cu?.data || null, swarmUsageSwarmId: cu?.data ? swarmId : '',
    });
    ['foldedDoneExpanded', 'subSwarmExpanded', 'lastBranchExpanded'].forEach((k) => S[k].clear());
    renderTokenPopover(qs('btn-sw-tokens'), qs('sw-tokens-popover'), S.swarmUsage, 'Agent');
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
    N.ui.closeAllPopovers();
    refreshSwarmView({ abortInFlight: true, priority: 'high', fastSwitch: true });
  }

  function ensureGraph() {
    if (swarmGraph) return swarmGraph;
    swarmGraph = N.graph.createGraphController({
      svg: qs('swarm-svg'), viewport: qs('swarm-graph-box'), emptyEl: qs('swarm-graph-empty'),
      controlsEl: null, legendEl: null, prefix: 'sw',
      onSelect: (node) => {
        S.selectedSwarmItem = { kind: node.kind, id: node.id };
        swarmGraph.setSelectedKey(node.key);
        renderSwarmDetailInspector();
        renderSwarmList(S.activeSwarm);
        requestAnimationFrame(() => swarmGraph.resize());
      },
      onOpenChat: (cid) => N.api.openConversation(cid),
      onOpenSubSwarm: (cid) => selectSwarm(cid),
      onToggleSubSwarm: (cid) => toggleSubSwarmDock(cid),
      onToggleFoldedDone: (tn) => toggleFoldedDoneDock(tn),
    });
    return swarmGraph;
  }

  function effectiveTaskBucket(task, hasPendingAttn, lineage) {
    if (!task) return 'pending';
    if (!hasPendingAttn && lineage?.supersededBy?.has(task.name)) return 'superseded';
    if (!hasPendingAttn && lineage?.bypassedBy?.has(task.name)) return 'bypassed';
    return taskBucket(task, hasPendingAttn);
  }

  function describeTaskLineage(t, hasAttn, lineage, opts = {}) {
    const bucket = effectiveTaskBucket(t, hasAttn, lineage);
    const sup = bucket === 'superseded' ? lineage.supersededBy.get(t.name) : null;
    const byp = bucket === 'bypassed' ? lineage.bypassedBy.get(t.name) : null;
    const readyList = opts.readyList || [];
    const stWord = hasAttn ? (opts.shortAttn ? 'Approval' : 'Needs approval')
      : sup ? `Superseded → ${opts.trimSup ? trim(sup.name, opts.trimSup) : sup.name}`
      : byp ? 'Bypassed'
      : (hasBlockingDissent(t) && ['reported', 'reviewed'].includes(t.status)) ? 'Dissent'
      : (!t.assignee && readyList.includes(t.name)) ? 'Ready'
      : formatStatusLabel(t.status);
    return { bucket, sup, byp, stWord };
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
    initDom();
    if (!sw || !taskName || !sw.tasks?.[taskName]) return;
    S.selectedSwarmItem = { kind: 'task', id: taskName };
    const key = `task:${taskName}`;
    if (S.overviewMode === 'graph') {
      ensureGraph().focusNode(key);
      ensureGraph().setSelectedKey(key);
    }
    renderSwarmDetailInspector();
    renderSwarmList(sw);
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
    initDom();
    if (!qs('tab-swarm')?.classList.contains('active')) return;
    const sw = S.activeSwarm;
    if (!sw) return N.api.setTabTitle('Nectere');
    const pendingAttns = (sw.attention || []).filter((a) => a.pending).length;
    if (pendingAttns > 0) return N.api.setTabTitle(`Nectere · ${pendingAttns} blocked`);
    const pendingSet = pendingMembersSet(sw);
    const lineage = computeSwarmLineage(sw);
    const tasks = (sw.task_order || []).map((n) => sw.tasks?.[n]).filter(Boolean);
    const accords = (sw.accord_order || []).map((id) => sw.accords?.[id]).filter(Boolean);
    const issues = tasks.filter((t) => ['failed', 'blocked'].includes(
      effectiveTaskBucket(t, Boolean(t.assignee && pendingSet.has(t.assignee)), lineage)
    )).length + accords.filter((a) => accordBucket(a) === 'failed').length;
    const suffix = issues > 0 ? `${issues} issue${issues === 1 ? '' : 's'}`
      : (sw.status === 'completed' || sw.status === 'cancelled')
        ? `${trim(sw.title || 'Swarm', 18)} (${sw.status === 'completed' ? 'done' : 'cancelled'})`
      : tasks.length ? `${tasks.filter((t) => t.status === 'accepted').length}/${tasks.length} active`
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
    const sw = S.activeSwarm;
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
    const sw = S.activeSwarm;
    if (!sw || !(sw.lineage?.parent_swarm_id || (sw.lineage?.child_swarm_ids || []).length || (sw.lineage?.depth || 0) > 0)) {
      S.swarmTree = null;
      S.swarmTreeKey = '';
      if (sw) {
        renderSwarmBreadcrumb(sw);
        renderSwarmHeaderV3Badges(sw);
      }
      return;
    }
    const rootId = sw.lineage?.root_swarm_id || sw.swarm_id;
    const key = `${rootId}:${sw.updated_at || ''}:${sw.board_seq || 0}`;
    if (!force && S.swarmTreeKey === key && (Date.now() - S.swarmTreeAt) < (sw.status !== 'active' ? 60_000 : 3_000)) return;
    S.swarmTreeKey = key;
    S.swarmTreeAt = Date.now();
    try {
      const tree = await N.api.getSwarmTree(rootId);
      if (S.activeSwarm && (S.activeSwarm.lineage?.root_swarm_id || S.activeSwarm.swarm_id) === rootId) {
        S.swarmTree = tree;
        N.syncSseSwarmId?.();
        renderSwarmBreadcrumb(S.activeSwarm);
        S.lastSwarmRenderSig = '';
        renderSwarmOverview(true);
      }
    } catch (_) {}
  }

  async function refreshSwarmBlackboard(force = false) {
    ensureUiState();
    const sw = S.activeSwarm;
    if (!sw) {
      Object.assign(S, { bbEntries: [], bbSwarmId: null, bbFetchKey: '', bbFetchAt: 0, bbLoading: false, bbLoadingSwarmId: '' });
      return renderSwarmBlackboard();
    }
    const sid = sw.swarm_id;
    if (S.bbSwarmId !== sid) {
      S.bbIncludeAncestors = null;
      S.expandedBlackboard.clear();
    }
    const isChild = (sw.lineage?.depth || 0) > 0;
    const ancVal = typeof S.bbIncludeAncestors === 'boolean' ? S.bbIncludeAncestors : isChild;
    const qText = (qs('bb-filter-text')?.value || '').trim();
    const fileFilter = (qText.includes('/') || /\.(go|js|md)$/.test(qText)) ? qText : '';
    const fetchKey = `${sid}:${sw.updated_at || ''}:${sw.board_seq || 0}:${S.bbKind || ''}:${fileFilter}:${ancVal ? 1 : 0}`;
    if (!force && S.bbLoading && S.bbLoadingSwarmId === sid) return;
    if (!force && S.bbSwarmId === sid && S.bbFetchKey === fetchKey
        && (Date.now() - (S.bbFetchAt || 0)) < (sw.status !== 'active' ? 60_000 : 3_000)) return;
    S.bbLoading = true;
    S.bbLoadingSwarmId = sid;
    try {
      const opts = { kind: S.bbKind || '' };
      if (fileFilter) opts.file = fileFilter;
      if (typeof S.bbIncludeAncestors === 'boolean') opts.includeAncestors = S.bbIncludeAncestors;
      const resp = await N.api.getSwarmBlackboard(sid, opts);
      if (S.activeSwarm?.swarm_id === sid) {
        S.bbSwarmId = sid;
        S.bbEntries = resp?.entries || [];
        S.bbFetchKey = fetchKey;
        S.bbFetchAt = Date.now();
        renderSwarmBlackboard();
      }
    } catch (_) {
      if (S.activeSwarm?.swarm_id === sid) renderSwarmBlackboard();
    } finally {
      if (S.bbLoadingSwarmId === sid) {
        S.bbLoading = false;
        S.bbLoadingSwarmId = '';
      }
    }
  }

  async function syncBoardForActiveSwarm(activeSwarm, fetchOpts, seq) {
    if (!activeSwarm) {
      Object.assign(S, { boardSwarmId: null, boardEntries: [], boardHeadSeq: 0 });
      return true;
    }
    const sid = activeSwarm.swarm_id;
    if (S.boardSwarmId !== sid) {
      const bResp = await N.api.fetch(`/api/swarms/${encodeURIComponent(sid)}/board?tail=true&limit=400`, fetchOpts);
      if (seq !== refreshSeq) return false;
      const entries = bResp.entries || [];
      Object.assign(S, {
        boardSwarmId: sid, boardEntries: entries,
        boardHeadSeq: bResp.head_seq || (entries.length ? entries[entries.length - 1].seq : 0),
        boardShowAll: false, boardAutoScroll: true, boardRenderedKey: '', boardRenderedSeq: 0,
        boardDatalistSig: '', goalExpanded: false, lastSwarmRenderSig: '',
        lastMembersRenderSig: '', lastBlockerSig: '',
      });
      S.expandedMembers.clear();
      S.expandedProofs.clear();
    } else if ((activeSwarm.board_seq || 0) > S.boardHeadSeq) {
      const bResp = await N.api.fetch(`/api/swarms/${encodeURIComponent(sid)}/board?since=${S.boardHeadSeq}&limit=1000`, fetchOpts);
      if (seq !== refreshSeq) return false;
      const delta = bResp.entries || [];
      if (delta.length) {
        const seen = new Set(S.boardEntries.map((e) => e.seq));
        for (const e of delta) if (!seen.has(e.seq)) S.boardEntries.push(e);
        if (S.boardEntries.length > 2000) {
          S.boardEntries = S.boardEntries.slice(-2000);
          S.boardRenderedKey = '';
        }
      }
      S.boardHeadSeq = Math.max(S.boardHeadSeq, bResp.head_seq || 0);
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
      S.lastSyncAt = Date.now();
      S.consecutiveErrors = 0;
      N.ui.setOutage('');
    };
    const setActive = (sw, ready = []) => {
      S.activeSwarm = sw || null;
      S.activeSwarmReady = ready || [];
      markSynced();
    };
    try {
      if (!(opts.fastSwitch && S.swarmsLoaded && (Date.now() - S.lastSyncAt) < 5000)) {
        const listResp = await N.api.fetch('/api/swarms', fetchOpts);
        if (seq !== refreshSeq) return;
        S.swarms = listResp.swarms || [];
        S.swarmsLoaded = true;
        markSynced();
      }
      const convId = N.api.currentConvId();
      let matchedConv = false;
      const convFresh = !opts.fastSwitch && !(lastConvCheckAt > 0 && (Date.now() - lastConvCheckAt) < 15000);
      if (!convId) S.chatSwarmId = null;
      else if (S.autoFollowConv || convFresh) {
        try {
          const byConv = await N.api.fetch(`/api/conversations/${encodeURIComponent(convId)}/swarm`, fetchOpts);
          if (seq !== refreshSeq) return;
          lastConvCheckAt = Date.now();
          S.chatSwarmId = byConv?.swarm?.swarm_id || null;
          if (S.chatSwarmId && S.autoFollowConv) {
            S.selectedSwarmId = S.chatSwarmId;
            setActive(byConv.swarm, byConv.ready_tasks);
            matchedConv = true;
          }
        } catch (err) {
          if (seq !== refreshSeq || err?.name === 'AbortError') return;
          if (err.status === 401) throw err;
          if (err.status === 404) {
            S.chatSwarmId = null;
            lastConvCheckAt = Date.now();
          }
        }
      }
      if (!matchedConv) {
        const firstActiveId = () => (S.swarms.find((s) => s.status === 'active') || S.swarms[0])?.swarm_id || null;
        if (!S.selectedSwarmId && S.swarms.length) S.selectedSwarmId = firstActiveId();
        const targetId = S.selectedSwarmId;
        if (targetId) {
          let d = null;
          try { d = await N.api.fetch(`/api/swarms/${encodeURIComponent(targetId)}`, fetchOpts); }
          catch (err) {
            if (seq !== refreshSeq || err?.name === 'AbortError') return;
            if (err.status !== 404) throw err;
            Object.assign(S, { selectedSwarmId: null, pendingDeepLinkTask: '', autoFollowConv: true });
            const fb = S.chatSwarmId || firstActiveId();
            if (fb && fb !== targetId) {
              S.selectedSwarmId = fb;
              d = await N.api.fetch(`/api/swarms/${encodeURIComponent(fb)}`, fetchOpts);
            }
            N.ui?.showToast?.(`Swarm "${targetId}" not found.`, { variant: 'warn', durationMs: 4000 });
          }
          if (seq !== refreshSeq) return;
          setActive(d?.swarm, d?.ready_tasks);
        } else {
          S.activeSwarm = null;
          S.activeSwarmReady = [];
        }
      }
      if (seq !== refreshSeq) return;
      hide('swarm-detached-bar', !(S.chatSwarmId && S.selectedSwarmId && S.selectedSwarmId !== S.chatSwarmId));
      if (!(await syncBoardForActiveSwarm(S.activeSwarm, fetchOpts, seq)) || seq !== refreshSeq) return;
      N.syncSseSwarmId?.();
      if (S.activeSwarm && S.swarmUsageSwarmId !== S.activeSwarm.swarm_id) {
        const cached = N.api?.lruGetUsage?.(S.swarmUsageCache, S.activeSwarm.swarm_id);
        if (cached?.data) applySwarmUsage(S.activeSwarm.swarm_id, cached.data, false);
      }
      emitSwarmMilestones(S.activeSwarm);
      updateSwarmTabTitle();
      N.ui.updateFreshnessUI();
      renderSwarm(false);
      if (S.pendingDeepLinkTask && S.activeSwarm) {
        const want = S.pendingDeepLinkTask;
        S.pendingDeepLinkTask = '';
        if (S.activeSwarm.tasks?.[want]) selectAndFocusSwarmTask(S.activeSwarm, want);
      }
      refreshSwarmTree(false);
      refreshSwarmUsage(false);
      refreshWorkspacePeers(false);
      refreshSwarmBlackboard(false);
      if (!qs('swarm-switcher-popover')?.classList.contains('hidden')) renderSwarmSwitcherList();
      if (isSubTabVisible('subtab-members')) renderSwarmMembers();
    } catch (err) {
      if (seq !== refreshSeq || err?.name === 'AbortError') return;
      S.consecutiveErrors += 1;
      N.ui.updateFreshnessUI();
      if (err.status === 401) {
        N.ui.setOutage('Credential expired — refresh this view or re-issue the session token.');
        N.api.requestCredentialRefresh();
      } else if (S.consecutiveErrors >= 2) {
        N.ui.setOutage('Reconnecting to sidecar — showing last-known swarm state.');
      }
    } finally {
      if (refreshAbort === ac) refreshAbort = null;
      if (seq === refreshSeq) {
        refreshInFlight = false;
        if (refreshPending) {
          refreshPending = false;
          refreshSwarmView({ background: true });
        }
      }
    }
  }

  function resolveSwitcherTaskBuckets(sw) {
    if (Array.isArray(sw?.task_buckets) && sw.task_buckets.length) {
      return sw.task_buckets.map((b) => {
        const lo = String(b || '').toLowerCase();
        return (lo === 'ok' || lo === 'running' || lo === 'blocked' || lo === 'failed' || lo === 'waiting'
          || lo === 'skipped' || lo === 'cancelled' || lo === 'superseded' || lo === 'bypassed') ? lo : 'pending';
      });
    }
    if (sw?.tasks && typeof sw.tasks === 'object' && Object.keys(sw.tasks).length) {
      const pendingSet = pendingMembersSet(sw);
      const lineage = computeSwarmLineage(sw);
      const order = Array.isArray(sw.task_order) && sw.task_order.length ? sw.task_order : Object.keys(sw.tasks);
      return order.map((n) => sw.tasks[n]).filter(Boolean)
        .map((t) => effectiveTaskBucket(t, Boolean(t.assignee && pendingSet.has(t.assignee)), lineage));
    }
    const total = Number(sw?.task_count || 0);
    if (total <= 0) return [];
    const cap = Math.min(total, 32);
    const scale = (n) => (total <= 32 ? n : Math.round((n / total) * cap));
    const acc = Math.max(0, scale(Number(sw.accepted_tasks || 0)));
    const fail = Math.max(0, scale(Number(sw.failed_tasks || 0)));
    const blk = Math.max(0, scale(Number(sw.blocked_tasks || 0)));
    const skip = Math.max(0, scale(Number(sw.skipped_tasks || 0)));
    const activeRaw = sw.active_tasks !== undefined ? Number(sw.active_tasks || 0)
      : (sw.status === 'active' ? Math.min(Number(sw.active_members || 0), Math.max(0, total - Number(sw.accepted_tasks || 0))) : 0);
    const run = Math.max(0, scale(activeRaw));
    const out = [];
    const pushN = (b, n) => { for (let i = 0; i < n && out.length < cap; i++) out.push(b); };
    pushN('ok', acc);
    pushN('failed', fail);
    pushN('blocked', blk);
    pushN('running', run);
    pushN('skipped', skip);
    while (out.length < cap) out.push('pending');
    return out;
  }

  function summarizeSwarmSwitcher(sw) {
    const buckets = resolveSwitcherTaskBuckets(sw);
    const tCount = sw.task_count ?? buckets.length;
    const accCount = sw.accepted_tasks ?? buckets.filter((b) => b === 'ok').length;
    const mCount = sw.member_count ?? Object.keys(sw.members || {}).length;
    const failedCount = Number(sw.failed_tasks || 0) || buckets.filter((b) => b === 'failed').length;
    const blockedCount = Number(sw.blocked_tasks || 0) || buckets.filter((b) => b === 'blocked').length;
    const attnCount = Number(sw.pending_attention || 0);
    const hasErr = failedCount > 0 || attnCount > 0;
    const hasWarn = !hasErr && blockedCount > 0;
    const hasIssue = hasErr || hasWarn;
    const isDone = sw.status === 'completed';
    return { sw, buckets, tCount, accCount, mCount, failedCount, blockedCount, attnCount, hasErr, hasWarn, hasIssue, isDone };
  }

  function renderSwarmSwitcherList() {
    ensureUiState();
    const [bar, list] = [qs('swarm-switcher-bar'), qs('swarm-switcher-list')];
    if (!list) return;
    const filter = ['all', 'issues', 'done'].includes(S.switcherFilter) ? S.switcherFilter : 'all';
    S.switcherFilter = filter;
    const summaries = S.swarms.map(summarizeSwarmSwitcher);
    const metaById = new Map(summaries.map((m) => [m.sw.swarm_id, m]));
    const issueCount = summaries.filter((m) => m.hasIssue).length;
    const doneCount = summaries.filter((m) => m.isDone).length;
    const activeSummaries = summaries.filter((m) => m.sw.status === 'active');
    const activeAgents = activeSummaries.reduce((sum, m) => sum + Number(m.mCount || 0), 0);
    const totalAgents = summaries.reduce((sum, m) => sum + Number(m.mCount || 0), 0);
    const visible = summaries.filter((m) => (filter === 'issues' ? m.hasIssue : filter === 'done' ? m.isDone : true));
    const visibleAgents = visible.reduce((sum, m) => sum + Number(m.mCount || 0), 0);
    const fleetLabel = filter === 'all' && activeAgents > 0
      ? `${activeAgents === 1 ? '1 active agent' : `${activeAgents} active`}`
      : `${visibleAgents === 1 ? '1 agent' : `${visibleAgents} agents`}`;
    const fleetTip = `${activeAgents} agents across ${activeSummaries.length} active swarm${activeSummaries.length === 1 ? '' : 's'} · ${totalAgents} total across ${S.swarms.length} swarms`;
    if (bar) {
      bar.innerHTML = `<div class="switcher-chips" role="tablist" aria-label="Filter swarms">`
        + `<button type="button" class="filter-chip${filter === 'all' ? ' active' : ''}" data-switcher-filter="all" aria-pressed="${filter === 'all'}">All ${S.swarms.length}</button>`
        + `<button type="button" class="filter-chip${filter === 'issues' ? ' active' : ''}" data-switcher-filter="issues" aria-pressed="${filter === 'issues'}"><span class="chip-issue-dot" aria-hidden="true">●</span> Issues ${issueCount}</button>`
        + `<button type="button" class="filter-chip${filter === 'done' ? ' active' : ''}" data-switcher-filter="done" aria-pressed="${filter === 'done'}">Done ${doneCount}</button>`
        + `</div>`
        + `<span class="switcher-fleet-agents tnum" title="${esc(fleetTip)}">${esc(fleetLabel)}</span>`;
      if (!bar._stopClickBound) {
        bar._stopClickBound = true;
        bar.addEventListener('click', (e) => e.stopPropagation());
      }
      bar.querySelectorAll('[data-switcher-filter]').forEach((btn) => btn.addEventListener('click', (e) => {
        e.stopPropagation();
        const next = btn.dataset.switcherFilter || 'all';
        if (S.switcherFilter !== next) {
          S.switcherFilter = next;
          renderSwarmSwitcherList();
        }
      }));
    }
    if (!S.swarms.length) {
      list.innerHTML = emptyHint('No swarms yet.', 'padding:8px;');
      return;
    }
    if (!visible.length) {
      list.innerHTML = emptyHint(filter === 'issues' ? 'No swarms with active issues.' : 'No completed swarms yet.', 'padding:12px;');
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
        buckets, tCount, accCount, mCount, failedCount, blockedCount, attnCount, hasErr, hasWarn, isDone,
      } = metaById.get(sw.swarm_id) || summarizeSwarmSwitcher(sw);
      const isCancelled = sw.status === 'cancelled' || sw.status === 'pruned';
      const isPaused = sw.status !== 'active';
      const pct = tCount > 0 ? Math.round((accCount / tCount) * 100) : (isDone ? 100 : 0);
      const ringTone = isCancelled ? 'muted'
        : hasErr ? 'err' : hasWarn ? 'warn'
        : isDone ? 'ok' : 'info';
      const children = kidsMap.get(sw.swarm_id) || [];
      const collapsed = S.collapsedTreeNodes.has(sw.swarm_id);
      const ctxTag = sw.parent_task_name ? `d=${sw.depth || depth} · ${humanizeTaskTitle(sw.parent_task_name)} · ` : (depth > 0 ? `d=${sw.depth || depth} · ` : '');
      const tog = children.length
        ? btnHtml('tree-toggle', `data-tree-toggle="${esc(sw.swarm_id)}" aria-expanded="${!collapsed}" `
            + `aria-label="${collapsed ? 'Expand' : 'Collapse'} child swarms"`, collapsed ? '▸' : '▾')
        : (depth > 0 ? '<span class="tree-branch-mark" aria-hidden="true">└</span>' : '');
      const ringPct = tCount > 0 ? pct : (isDone ? 100 : (isCancelled ? 0 : 25));
      const ringTitle = tCount > 0 ? `${pct}% accepted` : (isDone ? 'Completed' : formatStatusLabel(sw.status || 'active'));
      const leadRing = swarmProgressRingHtml(ringPct, 20, ringTone, ringTitle);
      let rightPillCls = isDone ? 'pill-ok' : (isCancelled ? '' : 'pill-info');
      let stLbl = isDone ? '100%'
        : sw.status === 'pruned' ? 'Pruned'
        : sw.status === 'cancelled' ? 'Cancelled'
        : (tCount > 0 ? `${pct}%` : formatStatusLabel(sw.status || 'active'));
      if (!isCancelled && hasErr) {
        rightPillCls = 'pill-err';
        stLbl = failedCount > 0 ? `${failedCount} fail` : `${attnCount} attn`;
      } else if (!isCancelled && hasWarn) {
        rightPillCls = 'pill-warn';
        stLbl = `${blockedCount} block`;
      }
      const cachedUsage = (sw.swarm_id === S.activeSwarm?.swarm_id && S.swarmUsage)
        ? S.swarmUsage
        : (N.api?.lruGetUsage?.(S.swarmUsageCache, sw.swarm_id)?.data || S.swarmUsageCache?.get(sw.swarm_id)?.data || null);
      const tokNum = cachedUsage?.total
        ? (cachedUsage.total.input_tokens || 0) + (cachedUsage.total.cache_read_tokens || 0) + (cachedUsage.total.output_tokens || 0)
        : Number(sw.total_tokens || sw.tokens || 0);
      const tokStr = tokNum > 0 ? ` · ${formatTokens(tokNum)} tok` : '';
      const attnStr = !isCancelled && failedCount > 0 && attnCount > 0 ? ` · ${attnCount} attn` : '';
      const metaLine = `${ctxTag}${tCount > 0 ? `${accCount}/${tCount}` : '0 tasks'} · ${mCount} agent${mCount === 1 ? '' : 's'}${tokStr}${attnStr}`;
      const barHtml = buckets.length > 0
        ? `<div class="board-step-bar is-mini style-${esc(style)}${isPaused ? ' is-paused' : ''}${isCancelled ? ' is-cancelled' : ''}" data-progress-style="${esc(style)}" style="grid-template-columns:repeat(${buckets.length}, minmax(0, 1fr));" aria-hidden="true">`
          + buckets.map((b, idx) => {
            const stCls = stepSegClassForBucket(b);
            return `<span class="board-step-seg ${stCls}">${buildStepBarInnerHtml(stCls, style, idx)}</span>`;
          }).join('') + '</div>'
        : '';
      const titleText = sw.title || sw.swarm_id;
      const cardCls = `run-picker-item${depth > 0 || children.length ? ' tree-row' : ''}${sw.swarm_id === S.selectedSwarmId ? ' active' : ''}${!isCancelled && hasErr ? ' is-err' : ''}${isPaused ? ' is-paused' : ''}${isCancelled ? ' is-cancelled' : ''}`;
      const indentAttr = depth > 0 ? ` style="margin-left:${Math.min(depth, 5) * 14}px;"` : '';
      let html = `<div class="${cardCls}" role="button" tabindex="0" data-switch-swarm="${esc(sw.swarm_id)}"${indentAttr}>`
        + `<div class="switcher-card-top">`
        + `<div class="switcher-card-left">${tog}${leadRing}<div class="switcher-card-info">`
        + `<div class="switcher-card-title" title="${esc(titleText)}">${esc(titleText)}</div>`
        + `<div class="switcher-card-sub tnum">${esc(metaLine)}</div>`
        + `</div></div>`
        + pill(`${rightPillCls} switcher-status-pill tnum`, stLbl)
        + `</div>${barHtml}</div>`;
      if (children.length && !collapsed) for (const ch of children) html += renderNode(ch, depth + 1, seen);
      return html;
    };
    const activeGroupAgents = activeRoots.reduce((sum, sw) => sum + Number((metaById.get(sw.swarm_id)?.mCount) || sw.member_count || 0), 0);
    let listHtml = '';
    if (activeRoots.length) {
      listHtml += `<div class="switcher-sec-divider is-active">`
        + `<span class="switcher-sec-dot" aria-hidden="true"></span>`
        + `<span>Active · ${activeRoots.length}</span>`
        + `<span class="switcher-sec-line" aria-hidden="true"></span>`
        + `<span class="switcher-sec-meta tnum">${activeGroupAgents} agent${activeGroupAgents === 1 ? '' : 's'}</span>`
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
      listHtml += restRoots.map((sw) => renderNode(sw, 0, new Set())).join('');
    }
    list.innerHTML = listHtml;
    list.querySelectorAll('[data-tree-toggle]').forEach((btn) => btn.addEventListener('click', (e) => {
      e.stopPropagation();
      toggleSet(S.collapsedTreeNodes, btn.dataset.treeToggle);
      renderSwarmSwitcherList();
    }));
    bindActivatedRows(list, 'data-switch-swarm', (row) => selectSwarm(row.dataset.switchSwarm));
  }

  function renderSwarmBreadcrumb(sw) {
    ensureUiState();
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
    let chain = S.swarmTree ? buildTreePath(S.swarmTree, sw.swarm_id)?.map((n) => ({
      swarm_id: n.summary.swarm_id, title: n.summary.title || n.summary.swarm_id, depth: n.summary.depth || 0,
      parent_task_name: n.summary.parent_task_name || '', parent_member: n.lineage?.parent_member || '', budget_pct: n.budget_pct || 0,
    })) : null;
    if (!chain) {
      const byId = new Map(S.swarms.map((s) => [s.swarm_id, s]));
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
        if (parentSwarmID && S.selectedSwarmId === swarmId) selectSwarm(parentSwarmID);
        else {
          S.swarmTreeKey = '';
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
    initDom();
    const drawer = qs('swarm-details-drawer');
    const sw = S.activeSwarm;
    if (!drawer) return;
    if (!S.swarmDetailsOpen || !sw) return drawer.classList.add('hidden');
    drawer.classList.remove('hidden');
    const strategy = sw.default_witness_strategy
      ? `${sw.default_witness_strategy}${sw.default_witness_count ? ` ×${sw.default_witness_count}` : ''}` : 'manual';
    const showV3 = (sw.protocol_version || 0) >= 3 || sw.goal_store_mode || (sw.consensus_mode && sw.consensus_mode !== 'single');
    const rows = [
      ['Status', formatStatusLabel(sw.status || 'active'), false], ['Policy', sw.permission_policy || 'yolo', true],
      ['Witnesses', strategy, true], ['Created', formatDateTime(sw.created_at), false],
      ['Goal ID', sw.nexum_goal_id || '—', true], ['Plan head', sw.nexum_plan_head || '—', true], ['Swarm ID', sw.swarm_id, true],
      ['Workspace', shortWorkspaceName((sw.workspace_uris || [])[0] || S.workspaceUris[0]), true],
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
      S.swarmDetailsOpen = false;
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
        heroActions.insertBefore(anchor, qs('btn-swarm-peers') || qs('btn-swarm-peek-coord') || heroActions.firstChild || null);
      }
      topbar?.classList.add('hidden');
    } else if (topbar) {
      if (anchor.parentNode !== topbar) topbar.appendChild(anchor);
      topbar.classList.remove('hidden');
    }
  }

  function renderSwarm(force = true) {
    ensureUiState();
    const [loaded, sw] = [S.swarmsLoaded, S.activeSwarm];
    const has = Boolean(sw);
    syncFreshnessPlacement(loaded && has);
    hide('swarm-loading', loaded);
    hide('swarm-empty', !loaded || has);
    hide('swarm-workspace', !loaded || !has);
    hide('swarm-hero-header', !loaded || !has);
    if (!loaded || !has) {
      hide('swarm-blockers');
      hide('swarm-details-drawer');
      hideWorkspacePeersUI();
      renderSwarmBreadcrumb(null);
      return N.ui.syncSheetBodyPadding();
    }
    renderSwarmBreadcrumb(sw);
    renderSwarmHeaderV3Badges(sw);
    const titleText = sw.title || sw.swarm_id;
    const multi = S.swarms.length > 1;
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
    const pendingSet = pendingMembersSet(sw);
    const lineage = computeSwarmLineage(sw);
    const taskList = Object.values(sw.tasks || {});
    const accordList = Object.values(sw.accords || {});
    const hasFailed = taskList.some((t) => effectiveTaskBucket(t, Boolean(t?.assignee && pendingSet.has(t.assignee)), lineage) === 'failed')
      || accordList.some((a) => accordBucket(a) === 'failed');
    const hasBlocked = taskList.some((t) => effectiveTaskBucket(t, Boolean(t?.assignee && pendingSet.has(t.assignee)), lineage) === 'blocked');
    const hb = sw.status === 'completed' ? 'ok' : sw.status === 'cancelled' ? 'cancelled'
      : hasFailed ? 'failed' : (pendingAttns > 0 || hasBlocked) ? 'blocked' : workingCount > 0 ? 'running' : 'waiting';
    if (qs('swarm-status-glyph')) {
      if (taskList.length > 0) {
        const acc = taskList.filter((t) => t?.status === 'accepted').length;
        const ringTone = hasFailed ? 'err'
          : (pendingAttns > 0 || hasBlocked) ? 'warn'
          : (sw.status === 'completed' || acc === taskList.length) ? 'ok'
          : (sw.status === 'cancelled' || sw.status === 'pruned') ? 'muted'
          : 'info';
        qs('swarm-status-glyph').innerHTML = swarmProgressRingHtml(Math.round((acc / taskList.length) * 100), 28, ringTone);
      } else {
        qs('swarm-status-glyph').innerHTML = glyphHtml(glyphIdForBucket(hb), toneForBucket(hb), 14);
      }
    }
    hide('menu-swarm-finish', sw.status !== 'active');
    const coordConv = sw.coordinator_conversation_id;
    hide('btn-swarm-peek-coord', !coordConv || Boolean(N.api.isAuxView && coordConv === N.api.currentConvId()));
    renderWorkspacePeersChip();
    renderSwarmBlockers(sw);
    const selSig = S.selectedSwarmItem ? `${S.selectedSwarmItem.kind}:${S.selectedSwarmItem.id}` : '';
    const sig = [
      sw.swarm_id, sw.updated_at || '', sw.board_seq || 0, S.boardEntries.length, S.activeSwarmReady.length,
      sw.status, S.overviewMode, N.ui?.getModelIconPack?.() || 'elements', N.ui?.getGraphOrientation?.() || 'TD',
      N.ui?.getProgressStyle?.() || 'breakout', selSig, S.proofReport?.verified_at_utc || '',
    ].join('|');
    if (!force && sig === S.lastSwarmRenderSig) return;
    S.lastSwarmRenderSig = sig;
    if (qs('subtab-board-badge')) qs('subtab-board-badge').textContent = String(sw.board_seq || S.boardEntries.length);
    if (qs('subtab-members-badge')) qs('subtab-members-badge').textContent = String(Object.keys(sw.members || {}).length);
    if (qs('subtab-blackboard-badge')) {
      qs('subtab-blackboard-badge').textContent = S.bbSwarmId === sw.swarm_id ? String((S.bbEntries || []).length) : '0';
    }
    if (S.swarmDetailsOpen) renderSwarmDetailsDrawer();
    renderBoardHeaderBar(sw);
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
    const ex = S.attentionDrafts[eventId];
    if (ex && typeof ex === 'object' && Array.isArray(ex.answers) && ex.answers.length === count) {
      ex.step = Math.max(0, Math.min(count - 1, ex.step || 0));
      return ex;
    }
    return (S.attentionDrafts[eventId] = {
      step: 0, error: '', answers: Array.from({ length: count }, () => ({ selected: [], otherChecked: false, writeIn: '', skipped: false })),
    });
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
        card.querySelector(`[data-attn-err="${CSS.escape(ev.id)}"]`)?.classList.add('hidden');
      });
      inp.addEventListener('keydown', (e) => {
        if (e.key !== 'Enter' || e.shiftKey) return;
        e.preventDefault();
        if (draft.step < qsList.length - 1) {
          draft.step += 1;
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

  function renderSwarmBlockers(sw) {
    initDom();
    const region = qs('swarm-blockers');
    if (!region) return;
    const pending = (sw.attention || []).filter((a) => Boolean(a.pending));
    const ids = new Set(pending.map((ev) => ev.id));
    for (const k of Object.keys(S.attentionDrafts)) if (!ids.has(k)) delete S.attentionDrafts[k];
    if (!pending.length) {
      S.lastBlockerSig = '';
      region.classList.add('hidden');
      region.innerHTML = '';
      return;
    }
    region.classList.remove('hidden');
    const sig = `${sw.status || ''}|` + pending.map(
      (ev) => `${ev.id}:${ev.kind}:${ev.summary}:${ev.detail || ''}:${JSON.stringify(ev.questions || [])}`
    ).join('|');
    if (sig === S.lastBlockerSig) return;
    const activeEl = document.activeElement;
    const [prevFocus, ps, pe] = [activeEl?.dataset?.attnInput || null, activeEl?.selectionStart, activeEl?.selectionEnd];
    S.lastBlockerSig = sig;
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
    if (!S.activeSwarm) return;
    const card = triggerBtn?.closest('.blocker-card');
    const controls = card ? Array.from(card.querySelectorAll('button, input')) : [];
    const prevDis = new Map(controls.map((el) => [el, el.disabled]));
    const isBtn = triggerBtn?.tagName === 'BUTTON';
    const prevLbl = isBtn ? triggerBtn.textContent : null;
    for (const el of controls) el.disabled = true;
    if (isBtn) triggerBtn.textContent = 'Sending…';
    try {
      await N.api.fetch(`/api/swarms/${encodeURIComponent(S.activeSwarm.swarm_id)}/attention/${encodeURIComponent(eventId)}`, {
        method: 'POST', body: JSON.stringify(payload),
      });
      delete S.attentionDrafts[eventId];
      S.lastBlockerSig = S.lastSwarmRenderSig = '';
      N.ui.showToast(okMessage || 'Submitted.', { variant: 'ok' });
      await refreshSwarmView();
    } catch (err) {
      for (const el of controls) el.disabled = Boolean(prevDis.get(el));
      if (isBtn && prevLbl) triggerBtn.textContent = prevLbl;
      N.ui.showToast(`Could not resolve request: ${redactPaths(err.message)}`, { variant: 'err' });
    }
  }

  function syncGoalCaption(sw) {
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
      nBtn.setAttribute('aria-expanded', String(S.goalExpanded));
    }
    if (wBtn) {
      wBtn.textContent = `— ${text}`;
      wBtn.title = text;
      wBtn.classList.remove('hidden');
      wBtn.setAttribute('aria-expanded', String(S.goalExpanded));
    }
    if (exp) {
      exp.classList.toggle('hidden', !S.goalExpanded);
      if (S.goalExpanded) {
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
    const badge = member ? resolveModelBadge(member, S.models) : null;
    if (!badge || (!badge.fullLabel && !badge.text)) {
      return '<span class="el-badge is-text" data-model-tone="3p" aria-hidden="true">?</span>';
    }
    const pack = badge.pack || 'elements';
    const tone = badge.tone || '3p';
    const tip = badge.fullLabel ? `Model: ${badge.fullLabel}` : String(badge.text || '');
    if (pack === 'physics' && badge.kind !== 'pill' && badge.key) {
      const gyroKey = (badge.key === 'flash-next' && tone === 'lite') ? 'flash-lite' : badge.key;
      return `<span class="el-badge is-gyro" data-model-tone="${esc(tone)}" title="${esc(tip)}" aria-hidden="true">`
        + `<canvas class="gyro-atom-canvas" data-gyro-el="${esc(gyroKey)}" data-gyro-size="24" width="48" height="48"></canvas></span>`;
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

  function syncOverviewBoardControls() {
    const orient = (N.ui?.getGraphOrientation?.() || S.swarmGraph?.getOrientation?.() || 'TD').toUpperCase();
    document.querySelectorAll('[data-ov-orient]').forEach((b) => {
      const on = b.dataset.ovOrient === orient;
      b.classList.toggle('active', on);
      b.setAttribute('aria-pressed', String(on));
    });
  }

  function renderSwarmStepBar(allTasks, pendingSet, lineage) {
    const bar = qs('sw-step-bar');
    if (!bar) return;
    if (!allTasks.length) {
      bar.classList.add('hidden');
      bar.innerHTML = '';
      return;
    }
    const done = allTasks.filter((t) => t.status === 'accepted').length;
    const pct = Math.round((done / allTasks.length) * 100);
    const selName = S.selectedSwarmItem?.kind === 'task' ? S.selectedSwarmItem.id : '';
    const style = N.ui?.getProgressStyle?.() || 'breakout';
    bar.className = `board-step-bar style-${style}`;
    bar.dataset.progressStyle = style;
    bar.setAttribute('aria-valuenow', String(pct));
    bar.style.gridTemplateColumns = `repeat(${allTasks.length}, minmax(0, 1fr))`;
    bar.innerHTML = allTasks.map((t, idx) => {
      const b = effectiveTaskBucket(t, Boolean(t.assignee && pendingSet.has(t.assignee)), lineage);
      const stCls = stepSegClassForBucket(b);
      const sel = selName === t.name ? ' is-selected' : '';
      const tip = `${humanizeTaskTitle(t.name)} (${t.name})${t.assignee ? ` — @${t.assignee}` : ''} · ${t.status || 'pending'}`;
      return `<button type="button" class="board-step-seg ${stCls}${sel}" data-step-task="${esc(t.name)}" title="${esc(tip)}" aria-label="${esc(tip)}">${buildStepBarInnerHtml(stCls, style, idx)}</button>`;
    }).join('');
  }

  function renderBoardHeaderBar(sw) {
    if (!sw) return;
    const { allTasks, allAccords, pendingSet, lineage } = filteredSwarmItems(sw);
    const doneT = allTasks.filter((t) => t.status === 'accepted').length;
    const runT = allTasks.filter((t) => t.status === 'active').length;
    const revT = allTasks.filter((t) => t.status === 'reported' || t.status === 'reviewed').length;
    const issueTs = allTasks.filter((t) => ['failed', 'blocked'].includes(
      effectiveTaskBucket(t, Boolean(t.assignee && pendingSet.has(t.assignee)), lineage)
    ));
    const issueAs = allAccords.filter((a) => accordBucket(a) === 'failed');
    const issueCount = issueTs.length + issueAs.length;
    const summarySegs = [
      allTasks.length
        ? `<span class="m-ok">${doneT}/${allTasks.length} accepted</span>`
        : `<span class="m-active">${esc(formatStatusLabel(sw.status || 'active'))}</span>`,
      issueCount > 0
        ? `<span class="m-warn">${issueCount} issue${issueCount === 1 ? '' : 's'}</span>`
        : (runT > 0 ? `<span class="m-active">${runT} active</span>` : (revT > 0 ? `<span class="m-active">${revT} in review</span>` : '')),
    ].filter(Boolean);
    if (qs('sw-summary-text')) qs('sw-summary-text').innerHTML = summarySegs.join('<span class="v-sep" aria-hidden="true"></span>');
    syncElapsed('sw-summary-elapsed', sw.created_at, sw.status === 'active' ? '' : (sw.updated_at || ''));
    const agentCount = Object.keys(sw.members || {}).length;
    const agentsEl = qs('sw-summary-agents');
    if (agentsEl) {
      agentsEl.textContent = `${agentCount} agent${agentCount === 1 ? '' : 's'}`;
      agentsEl.classList.toggle('hidden', agentCount === 0);
    }
    const { total: peerTotal } = partitionWorkspacePeers(sw, S.wsActiveReport);
    const peersEl = qs('sw-summary-peers');
    if (peersEl) {
      peersEl.textContent = `${peerTotal} peer${peerTotal === 1 ? '' : 's'}`;
      peersEl.classList.toggle('hidden', peerTotal <= 0);
    }
    renderSwarmStepBar(allTasks, pendingSet, lineage);
  }

  function renderSwarmOverview(immediate = false) {
    ensureUiState();
    const sw = S.activeSwarm;
    if (!sw || !isSubTabVisible('subtab-overview')) return;
    syncGoalCaption(sw);
    const { tasks, accords, allTasks, allAccords, pendingSet, lineage } = filteredSwarmItems(sw);
    const runT = allTasks.filter((t) => t.status === 'active').length;
    const issueTs = allTasks.filter((t) => ['failed', 'blocked'].includes(
      effectiveTaskBucket(t, Boolean(t.assignee && pendingSet.has(t.assignee)), lineage)
    ));
    const issueAs = allAccords.filter((a) => accordBucket(a) === 'failed');
    const issueCount = issueTs.length + issueAs.length;
    const pendingAttns = (sw.attention || []).filter((a) => a.pending);
    renderBoardHeaderBar(sw);
    syncOverviewBoardControls();
    const cta = qs('btn-sw-contextual');
    if (cta) {
      const setCta = (txt, cls, fn) => {
        cta.textContent = txt;
        cta.className = cls;
        cta.onclick = fn;
        hide('sw-ov-right-pill', !txt);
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
          S.selectedSwarmItem = target;
          const k = `${target.kind}:${target.id}`;
          ensureGraph().focusNode(k);
          ensureGraph().setSelectedKey(k);
          renderSwarmDetailInspector();
          renderSwarmList(sw);
        });
      } else if (sw.status === 'completed' && S.proofSwarmId !== sw.swarm_id) {
        setCta('Verify proofs', 'btn-primary btn-sm', () => {
          N.switchSubTab('proofs');
          runOfflineVerify(false);
        });
      } else setCta('', 'btn-secondary btn-sm hidden', null);
    }
    const isGraph = S.overviewMode === 'graph';
    hide('sw-ov-graph-view', !isGraph);
    hide('sw-ov-list-view', isGraph);
    if (isGraph) renderSwarmGraph(sw, tasks, accords, pendingSet, immediate || sw.status !== 'active', lineage);
    else renderSwarmList(sw);
    renderSwarmDetailInspector();
  }

  function resolveChildSummary(parentSw, childId) {
    if (!childId) return null;
    if (S.swarmTree) {
      const n = findTreeNode(S.swarmTree, childId);
      if (n?.summary) return n.summary;
    }
    return S.swarms.find((s) => s.swarm_id === childId) || null;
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
    const node = treeNode || (S.swarmTree ? findTreeNode(S.swarmTree, swarmId) : null);
    for (const ch of (node?.children || [])) if (ch?.summary?.swarm_id) tot += subtreeTokenTotal(ch.summary.swarm_id, ch, usageIdx, seen);
    return tot;
  }

  function ensureChildSwarmLoaded(childId, isActive = false) {
    if (!childId) return null;
    ensureUiState();
    const cache = S.childSwarmCache;
    const prev = cache.get(childId);
    const now = Date.now();
    if (prev?.loading) return prev;
    if (prev?.swarm && ((prev.swarm.status && prev.swarm.status !== 'active')
      || (!isActive && (now - prev.fetchedAt) < 30_000) || (now - prev.fetchedAt) < 6_000)) return prev;
    const entry = { swarm: prev?.swarm || null, ready: prev?.ready || [], fetchedAt: prev?.fetchedAt || 0, loading: true };
    cache.set(childId, entry);
    N.api.fetch(`/api/swarms/${encodeURIComponent(childId)}`).then((d) => {
      cache.set(childId, { swarm: d?.swarm || null, ready: d?.ready_tasks || [], fetchedAt: Date.now(), loading: false });
      if (S.activeSwarm && S.overviewMode === 'graph') {
        S.lastSwarmRenderSig = '';
        renderSwarmOverview(true);
      }
    }).catch(() => cache.set(childId, { swarm: prev?.swarm || null, ready: prev?.ready || [], fetchedAt: Date.now(), loading: false }));
    return entry;
  }

  function toggleSubSwarmDock(childId) {
    if (!childId) return;
    ensureUiState();
    const next = !(S.lastBranchExpanded.get(childId) === true);
    S.subSwarmExpanded.set(childId, next);
    if (next) ensureChildSwarmLoaded(childId, true);
    S.lastSwarmRenderSig = '';
    renderSwarmOverview(true);
  }

  function toggleFoldedDoneDock(taskName) {
    if (!taskName) return;
    ensureUiState();
    toggleSet(S.foldedDoneExpanded, taskName);
    S.lastSwarmRenderSig = '';
    renderSwarmOverview(true);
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
    const node = treeNode || (S.swarmTree ? findTreeNode(S.swarmTree, swarmId) : null);
    const sum = node?.summary || fallbackSummary || S.swarms.find((s) => s.swarm_id === swarmId) || null;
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
    const cached = S.childSwarmCache?.get(swarmId)?.swarm || null;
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
    const meta = resolveModelMeta(S.models, member.model_enum, member.model_label, member.bucket_id);
    for (const c of [member.model_label, meta?.label, member.model_requested, member.model, member.resolved_model]) {
      const [s, lo] = [String(c || '').trim(), String(c || '').trim().toLowerCase()];
      if (s && !['default', 'default model', 'agent default', 'unknown'].includes(lo) && !lo.startsWith('model_placeholder_')) return s;
    }
    const re = String(member.model_enum || '').trim();
    return (re && !re.toLowerCase().startsWith('model_placeholder_')) ? re : '';
  }

  function compactHostTag(member) {
    if (!member || member.transport !== 'comlink') return '';
    const raw = String(member.comlink_peer || '').trim();
    if (!raw) return 'comlink';
    if (/^[a-z0-9]{48,}$/i.test(raw)) return `${raw.slice(0, 8)}…${raw.slice(-4)}`;
    const clean = raw.replace(/\.(?:c\.googlers|corp\.google)\.com$/i, '');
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
    const genNum = t.generation || 1;
    const modelDisplay = resolveMemberModelDisplay(member);
    const modelBadge = member ? resolveModelBadge(member, S.models) : null;
    const modelTag = modelBadge?.text || fmtCompactModelTag(modelDisplay || member, S.models);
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
    const childNode = (parentTreeNode?.children || []).find((c) => c?.summary?.swarm_id === childId)
      || (S.swarmTree ? findTreeNode(S.swarmTree, childId) : null);
    const stats = computeSubtreeStats(childId, childNode, resolveChildSummary(parentSw, childId));
    const explicit = S.subSwarmExpanded.has(childId) ? S.subSwarmExpanded.get(childId) : null;
    const expanded = explicit !== null ? explicit : Boolean(autoExpandHot && stats.isHot && depthBudget > 0);
    S.lastBranchExpanded.set(childId, expanded);
    const [acc, tot] = [stats.subtreeAcceptedTasks, stats.subtreeTaskCount];
    const mark = stats.bucket === 'ok' ? ' ✓' : stats.bucket === 'failed' ? ' !' : stats.bucket === 'running' ? ' ●' : '';
    const statusWord = stats.sum?.status === 'pruned' ? 'Pruned' : formatStatusLabel(stats.sum?.status || 'active');
    const statLabel = tot > 0 ? `${acc}/${tot}${mark}` : statusWord;
    const tokNum = subtreeTokenTotal(childId, childNode, usageIdx);
    const prevCached = S.childSwarmCache?.get(childId)?.swarm || null;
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
    const all = childIds.map((cid) => buildBranchDescriptor(cid, parentSw, parentTreeNode, usageIdx, depthBudget, true, seenIds));
    const branches = childIds.length < 2 ? all : all.filter((b) => b.isHot || S.subSwarmExpanded.get(b.swarmId) === true);
    const foldedDone = childIds.length < 2 ? [] : all.filter((b) => !branches.includes(b));
    const sum = (arr, k) => arr.reduce((s, b) => s + (b[k] || 0), 0);
    const [fAcc, fTot, fTok] = [sum(foldedDone, 'subtreeAcceptedTasks'), sum(foldedDone, 'subtreeTaskCount'), sum(foldedDone, 'tokenTotal')];
    const dockBucket = ['failed', 'blocked', 'running'].find((st) => all.some((b) => b.bucket === st)) || 'ok';
    const dock = {
      taskName: dockKey, bucket: dockBucket, branches, foldedDone, foldedExpanded: S.foldedDoneExpanded.has(dockKey),
      foldedStatLabel: fTot > 0 ? `${fAcc}/${fTot} ✓` : `${foldedDone.length} done ✓`,
      foldedTokenLabel: fTok > 0 ? formatTokens(fTok) : '',
    };
    dock.sig = buildDockSig(dock);
    return dock;
  }

  function renderSwarmGraph(sw, tasks, accords, pendingSet, immediate, lineageArg) {
    ensureUiState();
    const [nodes, edges] = [[], []];
    const pushEdge = (from, to, kind, label, isBranchCondition = false) =>
      edges.push({ key: `${from}->${to}:${kind}`, from, to, kind, label, isBranchCondition });
    const lineage = lineageArg || computeSwarmLineage(sw);
    const taskById = new Map();
    for (const t of Object.values(sw.tasks || {})) if (t?.task_id && t?.name) taskById.set(t.task_id, t.name);
    const usageIdx = buildUsageIndex(S.swarmUsage);
    const parentTreeNode = S.swarmTree ? findTreeNode(S.swarmTree, sw.swarm_id) : null;
    const memberTaskCounts = new Map();
    for (const t of tasks) if (t.assignee) memberTaskCounts.set(t.assignee, (memberTaskCounts.get(t.assignee) || 0) + 1);
    let hasSubSwarmDock = false;
    for (const t of tasks) {
      const { bucket, sup, byp, stWord } = describeTaskLineage(
        t, Boolean(t.assignee && pendingSet.has(t.assignee)), lineage, { readyList: S.activeSwarmReady }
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
      const subtitle = sup ? stWord : byp ? 'Bypassed' : (t.assignee ? `@${t.assignee} · ${genTag}${stWord}` : `${genTag}${stWord}`);
      const lineageTip = sup
        ? `\nRecovered by ${sup.name} (${formatStatusLabel(sup.status).toLowerCase()}); not blocking progress.`
          + (t.assignee ? `\nOriginal assignee: @${t.assignee}` : '')
        : byp ? `\nReplaced by live recovery lane via ${byp.recoveryTask.name} (supersedes ${byp.supersededTask.name}).` : '';
      const tooltip = [
        `${t.name} — ${subtitle}${lineageTip}`,
        telParts.length ? `\n${telParts.join(' · ')}` : '',
        tel.witnessPips.length ? `\nWitnesses: ${tel.witnessPips.map((p) => `@${p.name} (${p.state})`).join(', ')}` : '',
        displayTok > 0 ? `\nTokens: ${tokenLabel}${tokNotes.length ? ` (${tokNotes.join('; ')})` : ''}` : '',
        childIds.length ? `\nChild swarms: ${childIds.length} (click dock below to expand inline)` : '',
        t.purpose ? `\n${trim(t.purpose, 140)}` : '',
        tel.convId ? '\nDouble-click to open chat' : '',
      ].join('');
      nodes.push({
        key: `task:${t.name}`, kind: 'task', id: t.name, shape: 'rect', dense: true, title: humanizeTaskTitle(t.name), subtitle, tooltip, bucket,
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
    const selKey = S.selectedSwarmItem ? `${S.selectedSwarmItem.kind}:${S.selectedSwarmItem.id}` : null;
    ensureGraph().update({
      graphId: `swarm:${sw.swarm_id}`, nodes, edges, legend, selectedKey: selKey,
      emptyText: 'No tasks or Accords declared yet.',
    }, { immediate });
  }

  function renderSwarmList(sw) {
    initDom();
    const box = qs('sw-ov-list-view');
    if (!box || !sw) return;
    const { tasks, accords, pendingSet, lineage } = filteredSwarmItems(sw);
    if (!tasks.length && !accords.length) {
      box.innerHTML = emptyHint('No tasks or Accords declared yet.');
      return;
    }
    const listRow = (kind, id, glyph, titleHtml, sub, pillCls, pillTxt, extra = '', pillTitle = '') => {
      const sel = S.selectedSwarmItem?.kind === kind && S.selectedSwarmItem.id === id;
      return flatRow({
        cls: `${sel ? 'selected' : ''}${extra}`.trim(),
        attrs: `role="button" tabindex="0" aria-pressed="${sel}" data-pick-kind="${kind}" data-pick-id="${esc(id)}"`,
        leadHtml: glyph, titleHtml, sub, right: tag('div', 'flat-row-right', pill(pillCls, pillTxt, pillTitle)),
      });
    };
    const taskHtml = tasks.map((t) => {
      const { bucket, sup, byp, stWord } = describeTaskLineage(t, Boolean(t.assignee && pendingSet.has(t.assignee)), lineage, { trimSup: 22 });
      const tHost = compactHostTag(t.assignee ? sw.members?.[t.assignee] : null);
      const hostHtml = tHost ? ` ${pill('pill-host mono', tHost, 'Remote Cloudtop (Comlink)')}` : '';
      const pTip = sup ? `Superseded — recovered by ${sup.name} (${formatStatusLabel(sup.status).toLowerCase()})`
        : byp ? `Bypassed — replaced by live recovery lane via ${byp.recoveryTask.name}` : '';
      const revN = (t.reviews || []).length;
      const sub = byp ? `Replaced via ${byp.recoveryTask.name}`
        : `${t.assignee ? `@${t.assignee}` : 'Unclaimed'}${(t.generation || 1) > 1 ? ` · attempt ${t.generation}` : ''}`
          + `${revN ? ` · ${revN} review${revN === 1 ? '' : 's'}` : ''}`;
      return listRow(
        'task', t.name, taskGlyphHtml(bucket, 13), `<span title="${esc(t.name)}">${esc(humanizeTaskTitle(t.name) || t.name)}</span>${hostHtml}`, sub,
        taskPillClass(bucket), stWord, byp ? ' is-bypassed' : '', pTip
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
      S.selectedSwarmItem = { kind: row.dataset.pickKind, id: row.dataset.pickId };
      renderSwarmList(sw);
      renderSwarmDetailInspector();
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
    initDom();
    const sw = S.activeSwarm;
    const [split, panel, head, title, statusPill, hMetrics, body, chatBtn] = [
      qs('sw-workspace-split'), qs('sw-inspector-panel'), qs('sw-inspector-head'), qs('sw-detail-title'),
      qs('sw-detail-status-pill'), qs('sw-detail-hmetrics'), qs('sw-detail-body'), qs('btn-sw-inspector-chat'),
    ];
    const sel = S.selectedSwarmItem;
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
      const { bucket, sup, byp, stWord } = describeTaskLineage(t, Boolean(t.assignee && pendingSet.has(t.assignee)), computeSwarmLineage(sw));
      const am = t.assignee ? (sw.members?.[t.assignee] || null) : null;
      const tel = taskTelemetry(t, sw.status, am);
      const usageIdx = buildUsageIndex(S.swarmUsage);
      const mTok = t.assignee ? (usageIdx.byMember.get(t.assignee) || 0) : 0;
      const statusDisp = sup ? 'Superseded' : byp ? 'Bypassed' : stWord;
      setHeadChrome(stripeClassForBucket(bucket), taskPillClass(bucket), statusDisp, [
        t.assignee ? `<span>@${esc(t.assignee)}</span>` : '<span>Unclaimed</span>',
        mTok > 0 && `<span>${esc(formatTokens(mTok))} tok</span>`,
        tel.durationLabel && `<span>${esc(tel.durationLabel)}</span>`,
        `<span>Gen ${tel.genNum}</span>`,
      ]);
      let calloutHtml = '';
      if (sup || byp) {
        const jumpId = sup ? sup.name : byp.recoveryTask.name;
        const msg = sup
          ? `Superseded — recovered by <strong>${esc(humanizeTaskTitle(sup.name))}</strong> (${esc(formatStatusLabel(sup.status).toLowerCase())}). Not blocking progress.`
          : `Bypassed — replaced by live lane via <strong>${esc(humanizeTaskTitle(byp.recoveryTask.name))}</strong> (supersedes ${esc(byp.supersededTask.name)}).`;
        calloutHtml = tag('div', `inspector-callout ${sup ? 'info-recovery' : 'info-bypassed'}`,
          tag('span', 'inspector-callout-msg', msg)
          + tag('div', 'inspector-callout-actions', btnHtml('btn-secondary btn-sm', `data-jump-task="${esc(jumpId)}" title="${esc(jumpId)}"`, `Open ${esc(humanizeTaskTitle(jumpId))}`)));
      } else if (bucket === 'failed' || bucket === 'blocked') {
        const msg = hasBlockingDissent(t) ? 'Blocking witness dissent recorded.'
          : (t.resolution_reason ? redactPaths(t.resolution_reason) : `Task is ${formatStatusLabel(t.status).toLowerCase()}.`);
        calloutHtml = tag('div', `inspector-callout${bucket === 'blocked' ? ' warn' : ''}`,
          `<span>${esc(msg)}</span>${btnHtml('btn-secondary btn-sm', 'id="btn-sw-diagnose"', 'Ask Antigravity to diagnose')}`);
      }
      const modMeta = am ? resolveModelMeta(S.models, am.model_enum, am.model_label, am.bucket_id) : null;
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
      const extraPrim = [
        sup ? ['Recovered by', `${sup.name} (${formatStatusLabel(sup.status).toLowerCase()})`]
          : byp ? ['Replaced via', `${byp.recoveryTask.name} (supersedes ${byp.supersededTask.name})`] : null,
        t.purpose && ['Purpose', t.purpose],
        t.acceptance_criteria && ['Acceptance', t.acceptance_criteria],
        t.missing_obligations?.length && ['Missing', t.missing_obligations.join(' · ')],
      ].filter(Boolean);
      const extraKv = extraPrim.length ? `<div class="kv-grid" style="margin-bottom:0;">${kvDivs(extraPrim.map(([k, v]) => [k, esc(redactPaths(v))]))}</div>` : '';
      const ownedPathsRow = chipRow('Write Leases', (t.owned_paths || []).map((p) => {
        const u = N.api.resolveOwnedPathUri(p, sw.workspace_uris);
        return u ? btnHtml('path-chip mono', `data-open-file="${esc(u)}" title="Open in native viewer"`, `${esc(p)} ↗`) : pill('mono', p);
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
      body.innerHTML = `${calloutHtml}${metaGridHtml}${extraKv}${ownedPathsRow}${childSwarmsRow}${revHtml}${repHtml}${techDetails(tech, supDiag)}`;
      N.gyro?.scan?.(body);
      body.onclick = (e) => {
        if (e.target.closest('#btn-sw-diagnose')) {
          return handoff(buildTaskDiagnosePrompt(sw, t), sw.coordinator_conversation_id || convId || N.api.currentConvId(), `Diagnose ${t.name}`);
        }
        for (const [s, fn] of [
          ['[data-jump-task]', (el) => selectAndFocusSwarmTask(sw, el.dataset.jumpTask)],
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
    initDom();
    if (!S.selectedSwarmItem) return false;
    S.selectedSwarmItem = null;
    ensureGraph().setSelectedKey(null);
    renderSwarmDetailInspector();
    if (S.overviewMode === 'list') renderSwarmList(S.activeSwarm);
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

  function renderFacetBar(box, sigKey, sig, items, cur, attr, allLbl, fmtItem) {
    if (sig === S[sigKey]) return;
    S[sigKey] = sig;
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
    const [sw, feed] = [S.activeSwarm, qs('board-feed')];
    if (!sw || !feed || !isSubTabVisible('subtab-board')) return;
    const uniqSorted = (arr) => Array.from(new Set(arr.filter(Boolean))).sort();
    const channels = uniqSorted(S.boardEntries.map((e) => e.channel));
    const threads = uniqSorted(S.boardEntries.filter((e) => !S.boardChannel || e.channel === S.boardChannel).map((e) => e.thread_id));
    const [facetBar, chanBox, threadBox] = [qs('board-facet-bar'), qs('board-channel-pills'), qs('board-thread-pills')];
    if (facetBar && chanBox && threadBox) {
      facetBar.classList.toggle('hidden', !channels.length && !threads.length);
      renderFacetBar(chanBox, 'lastBoardChanSig', `${sw.swarm_id}|${S.boardChannel}|${channels.join(',')}`,
        channels, S.boardChannel, 'data-filter-channel', 'All channels', (c) => `#${esc(c)}`);
      renderFacetBar(threadBox, 'lastBoardThreadSig', `${sw.swarm_id}|${S.boardChannel}|${S.boardThread}|${threads.join(',')}`,
        threads, S.boardThread, 'data-filter-thread', 'All threads', (t) => `thread:${esc(trim(t, 16))}`);
    }
    const memberNames = Object.keys(sw.members || {}).sort();
    const dlSig = memberNames.join(',');
    if (dlSig !== S.boardDatalistSig) {
      S.boardDatalistSig = dlSig;
      if (qs('board-members-datalist')) qs('board-members-datalist').innerHTML = memberNames.map((m) => `<option value="@${esc(m)}">`).join('');
    }
    const rawQ = (qs('board-filter-text')?.value || '').trim().toLowerCase();
    const tokens = rawQ ? rawQ.split(/\s+/) : [];
    const authTok = tokens.find((tok) => tok.startsWith('@') && tok.length > 1 && memberNames.some((m) => `@${m.toLowerCase()}` === tok));
    const [authMatch, textMatch] = [authTok ? authTok.slice(1) : '', tokens.filter((tok) => tok !== authTok).join(' ')];
    const filtered = S.boardEntries.filter((e) => {
      if ((S.boardKind === 'commitment' && e.kind !== 'commitment') || (S.boardKind === 'chat' && e.kind !== 'chat')) return false;
      if ((S.boardChannel && e.channel !== S.boardChannel) || (S.boardThread && e.thread_id !== S.boardThread)) return false;
      if (authMatch && String(e.author || '').toLowerCase() !== authMatch) return false;
      return !textMatch || `@${e.author} ${e.action || ''} ${e.channel || ''} ${e.thread_id || ''} `
        .concat(`${e.intent || ''} ${e.task_name || ''} ${e.accord_gate_id || ''} ${e.text || ''}`).toLowerCase().includes(textMatch);
    });
    const [winBar, winInfo, btnAll] = [qs('board-window-bar'), qs('board-window-info'), qs('btn-board-show-all')];
    const filterKey = `${sw.swarm_id}|${S.boardKind}|${S.boardChannel}|${S.boardThread}|${rawQ}|${S.boardShowAll}`;
    if (!filtered.length) {
      winBar?.classList.add('hidden');
      hide('btn-board-jump-latest');
      if (S.boardRenderedKey !== `${filterKey}|empty`) {
        S.boardRenderedKey = `${filterKey}|empty`;
        S.boardRenderedSeq = 0;
        feed.innerHTML = emptyHint('No board entries match this filter.');
      }
      return;
    }
    const winSz = 200;
    const clipped = !S.boardShowAll && filtered.length > winSz;
    const visible = clipped ? filtered.slice(-winSz) : filtered;
    winBar?.classList.toggle('hidden', filtered.length <= winSz);
    if (filtered.length > winSz) {
      if (winInfo) winInfo.textContent = clipped ? `Showing latest ${visible.length} of ${filtered.length} entries` : `Showing all ${filtered.length} entries`;
      if (btnAll) btnAll.textContent = clipped ? `Show all ${filtered.length}` : `Show latest ${winSz}`;
    }
    const tailSeq = visible[visible.length - 1].seq;
    if (filterKey === S.boardRenderedKey && S.boardRenderedSeq > 0) {
      if (tailSeq === S.boardRenderedSeq) return;
      const fresh = visible.filter((e) => e.seq > S.boardRenderedSeq);
      if (fresh.length) {
        const tpl = document.createElement('template');
        tpl.innerHTML = fresh.map(buildBoardEntryHtml).join('');
        feed.appendChild(tpl.content);
        if (clipped) while (feed.children.length > winSz) feed.removeChild(feed.firstElementChild);
        S.boardRenderedSeq = tailSeq;
      }
    } else {
      feed.innerHTML = visible.map(buildBoardEntryHtml).join('');
      S.boardRenderedKey = filterKey;
      S.boardRenderedSeq = tailSeq;
    }
    if (S.boardAutoScroll) {
      feed.scrollTop = feed.scrollHeight;
      hide('btn-board-jump-latest');
    }
  }

  function renderSwarmMembers() {
    ensureUiState();
    const [sw, list, activeEl] = [S.activeSwarm, qs('members-list'), document.activeElement];
    if (!sw || !list || (activeEl && list.contains(activeEl) && activeEl.tagName === 'SELECT') || !isSubTabVisible('subtab-members')) return;
    const rank = { working: 0, waiting: 1, killed: 2 };
    const allM = Object.values(sw.members || {}).sort((a, b) => (a.name === 'coordinator' ? -1 : b.name === 'coordinator' ? 1
      : ((rank[a.state] ?? 1) - (rank[b.state] ?? 1)) || a.name.localeCompare(b.name)));
    const [stF, q] = [S.memberStateFilter, (qs('mem-filter-text')?.value || '').trim().toLowerCase()];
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
    const mSig = S.models.map((x) => [x.model_enum || '', x.bucket_id || '', x.quota_known ? Math.round(x.quota_pct || 0) : '',
      x.frozen ? 1 : 0, x.verifier_reserve_active ? 1 : 0, x.disabled ? 1 : 0, x.congestion_stale ? '' : (x.congestion_bucket || '')].join(':')).join(';');
    const memSig = filtered.map((m) => [m.name, m.state, m.model_enum || '', m.model_label || '', m.bucket_id || '',
      m.fallback_from_3p ? 1 : 0, m.original_model || '', m.horizontal_switches || 0, activeByA[m.name]?.name || '', pendingSet.has(m.name) ? 1 : 0].join(':')).join(',');
    const iconPack = N.ui?.getModelIconPack?.() || 'elements';
    const usageSig = S.swarmUsage?.updated_at_utc || (S.swarmUsage?.total?.input_tokens || 0);
    const sig = `${sw.swarm_id}|${sw.updated_at || ''}|${stF}|${q}|${iconPack}|${usageSig}|${mSig}|${Array.from(S.expandedMembers).sort().join(',')}|${memSig}`;
    if (sig === S.lastMembersRenderSig) {
      N.gyro?.scan?.(list);
      return;
    }
    S.lastMembersRenderSig = sig;
    if (!filtered.length) {
      list.innerHTML = emptyHint('No members match this filter.');
      return;
    }
    const usageIdx = buildUsageIndex(S.swarmUsage);
    list.innerHTML = filtered.map((m) => {
      const [leased, isCoord, isAlive, exp] = [activeByA[m.name], m.name === 'coordinator', m.state !== 'killed', S.expandedMembers.has(m.name)];
      const hasAttn = pendingSet.has(m.name);
      const curM = m.model_label || m.agent || 'Default model';
      const meta = resolveModelMeta(S.models, m.model_enum, m.model_label, m.bucket_id);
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
        if (!isCoord && isAlive && S.models.length) {
          const isCur = (x) => x.label === curM || (m.model_enum && x.model_enum === m.model_enum);
          const opts = [
            ...(!S.models.some(isCur) ? [optTag(curM, mCmp ? `${curM} [${mCmp}]` : curM, true, mTip)] : []),
            ...S.models.map((mod) => optTag(mod.label || mod.model_enum || '',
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
    const sw = S.activeSwarm;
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
          S.lastMembersRenderSig = '';
          await refreshSwarmView();
          N.ui.showToast(`Reverted @${target} to ${shortModelLabel(prev)}.`, { variant: 'ok' });
        },
      });
      S.lastMembersRenderSig = '';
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
    const sw = S.activeSwarm;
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
        S.expandedMembers.delete(target);
        N.ui.showToast(forced ? `Force-removed @${target} and discarded worktree.` : `Removed @${target}.`, { variant: forced ? 'warn' : 'ok' });
        S.lastMembersRenderSig = '';
        await refreshSwarmView();
      },
    });
  }

  async function runOfflineVerify(includeRaw = false, recursive = false) {
    ensureUiState();
    const sw = S.activeSwarm;
    if (!sw) return null;
    const [btn, treeBtn, bar, txt] = [qs('btn-run-verify'), qs('btn-verify-tree'), qs('proofs-bar'), qs('proofs-summary-text')];
    S.proofLoading = true;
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
      Object.assign(S, { proofReport: rep, proofSwarmId: sw.swarm_id, proofHasRaw: includeRaw });
      renderSwarmProofs();
      return rep;
    } catch (err) {
      if (bar) bar.className = 'proofs-bar err';
      if (txt) txt.textContent = `Verification failed: ${redactPaths(err.message)}`;
      return null;
    } finally {
      S.proofLoading = false;
      if (btn) {
        btn.disabled = false;
        btn.textContent = S.proofReport ? 'Re-verify' : 'Verify proofs';
      }
      if (treeBtn) {
        treeBtn.disabled = false;
        treeBtn.textContent = 'Verify Tree';
      }
    }
  }

  async function ensureProofRawJson(idx) {
    const sw = S.activeSwarm;
    if (!sw) return '';
    const cur = S.proofReport?.items?.[idx];
    if (cur?.export_json) return cur.export_json;
    const repRaw = await N.api.verifySwarm(sw.swarm_id, { raw: true, recursive: Boolean(S.proofReport?.children?.length) });
    S.proofReport = repRaw;
    S.proofHasRaw = true;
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
    const sw = S.activeSwarm;
    const rep = sw && S.proofSwarmId === sw.swarm_id ? S.proofReport : null;
    const [bar, txt, btn, list, v3Strip] = [qs('proofs-bar'), qs('proofs-summary-text'), qs('btn-run-verify'), qs('proofs-list'), qs('proofs-v3-strip')];
    if (!bar || !txt || !btn || !list || !isSubTabVisible('subtab-proofs')) return;
    const sig = [
      sw?.swarm_id || '', rep?.verified_at_utc || 'none', rep?.passed ? 1 : 0, (rep?.items || []).length,
      (rep?.child_rollups || []).length, Array.from(S.expandedProofs).sort((a, b) => a - b).join(','),
    ].join('|');
    if (sig === S.lastProofsRenderSig) return;
    S.lastProofsRenderSig = sig;
    hide('btn-verify-tree', !(sw && ((sw.lineage?.child_swarm_ids || []).length > 0 || (sw.lineage?.depth || 0) > 0)));
    if (!rep) {
      bar.className = 'proofs-bar';
      txt.textContent = 'Checks signatures, artifact digests, CausalSoD, streaming reports, EpochChain, and Accord tally proofs from disk.';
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
      const [exp, ok] = [S.expandedProofs.has(idx), it.verified];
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
    const [sw, list, badge, ancBtn] = [S.activeSwarm, qs('blackboard-list'), qs('subtab-blackboard-badge'), qs('btn-bb-ancestors')];
    if (badge) badge.textContent = String((S.bbEntries || []).length);
    if (!sw || !list || !isSubTabVisible('subtab-blackboard')) return;
    const isChild = (sw.lineage?.depth || 0) > 0;
    const ancOn = S.bbIncludeAncestors === null ? isChild : Boolean(S.bbIncludeAncestors);
    if (ancBtn) {
      ancBtn.classList.toggle('hidden', !isChild);
      ancBtn.textContent = ancOn ? 'Ancestors: On' : 'Ancestors: Off';
      ancBtn.setAttribute('aria-pressed', String(ancOn));
    }
    const q = (qs('bb-filter-text')?.value || '').trim().toLowerCase();
    const filtered = (S.bbEntries || []).filter((e) => (!S.bbKind || e.kind === S.bbKind)
      && (!q || `${e.id} ${e.kind} ${e.domain} ${e.title} ${e.body} ${e.author} ${(e.files || []).join(' ')}`.toLowerCase().includes(q)));
    const sig = `${sw.swarm_id}|${ancOn ? 1 : 0}|${S.bbKind || ''}|${q}|${Array.from(S.expandedBlackboard).sort().join(',')}|`
      + filtered.map((e) => `${e.swarm_id}:${e.id}:${e.seq}:${e.status || ''}:${e.entry_sha256 || ''}`).join(';');
    if (sig === S.lastBlackboardRenderSig) return;
    S.lastBlackboardRenderSig = sig;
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
      return `<details class="bb-entry stripe-card ${stripeCls}" data-bb-key="${esc(key)}"${S.expandedBlackboard.has(key) ? ' open' : ''}><summary class="bb-summary">`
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
    const cands = new Set([...(sw.workspace_uris || []), ...(S?.workspaceUris || N.state?.workspaceUris || [])].map(normalizeWsKey).filter(Boolean));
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

  function ensureWorkspacePeersButton() {
    let btn = qs('btn-swarm-peers');
    if (btn) return btn;
    const actions = qs('swarm-hero-actions') || document.querySelector('#swarm-hero-header .header-actions');
    if (!actions) return null;
    btn = Object.assign(document.createElement('button'), {
      id: 'btn-swarm-peers', type: 'button', className: 'btn-ghost btn-sm peers-chip tnum hidden',
    });
    btn.setAttribute('aria-expanded', 'false');
    btn.setAttribute('aria-controls', 'swarm-peers-drawer');
    btn.addEventListener('click', () => {
      ensureUiState();
      N.ui.closeAllPopovers();
      S.wsPeersOpen = !S.wsPeersOpen;
      if (S.wsPeersOpen && S.swarmDetailsOpen) {
        S.swarmDetailsOpen = false;
        hide('swarm-details-drawer');
      }
      renderWorkspacePeersChip();
      renderWorkspacePeersDrawer(true);
      if (S.wsPeersOpen) refreshWorkspacePeers(true);
    });
    actions.insertBefore(btn, qs('btn-swarm-peek-coord') || actions.firstChild || null);
    return btn;
  }

  const PEER_INTENTS = [
    ['fyi', 'FYI'], ['request_reply', 'Request reply'], ['lease_request', 'Lease request'],
    ['lease_yielded', 'Lease yielded'], ['handoff', 'Handoff'],
  ];

  function ensureWorkspacePeersDrawer() {
    let drawer = qs('swarm-peers-drawer');
    if (drawer) return drawer;
    const anchor = qs('swarm-details-drawer') || qs('swarm-hero-header');
    if (!anchor?.parentNode) return null;
    drawer = Object.assign(document.createElement('div'), { id: 'swarm-peers-drawer', className: 'details-drawer peers-drawer hidden' });
    drawer.setAttribute('role', 'region');
    drawer.setAttribute('aria-label', 'Workspace peers');
    drawer.innerHTML = [
      '<div class="inspector-head peers-drawer-head"><div class="peers-drawer-title-wrap"><span class="inspector-title">Workspace peers</span>',
      '<span id="peers-drawer-meta" class="muted-text mono peers-drawer-meta"></span></div><div class="peers-drawer-head-actions">',
      btnHtml('btn-ghost btn-sm', 'id="btn-refresh-swarm-peers" aria-label="Refresh workspace peers"', 'Refresh'),
      btnHtml('btn-ghost btn-icon', 'id="btn-close-swarm-peers" aria-label="Close workspace peers"', '✕'), '</div></div>',
      '<div id="peers-drawer-body" class="peers-drawer-body"></div><form id="peers-composer-form" class="peers-composer" novalidate>',
      '<div class="peers-composer-row"><select id="peers-msg-to" class="peers-select" aria-label="Target workspace peer">',
      `${optTag('all', 'All peers')}</select><select id="peers-msg-intent" class="peers-select peers-select-intent" aria-label="Message intent">`,
      `${PEER_INTENTS.map(([v, l]) => optTag(v, l)).join('')}</select>`,
      '<input id="peers-msg-paths" type="text" class="peers-input peers-input-paths" ',
      'aria-label="Related file paths (optional, comma-separated)" placeholder="Paths (optional)"></div><div class="peers-composer-row">',
      '<input id="peers-msg-text" type="text" class="peers-input peers-input-text" aria-label="Message to workspace peers" ',
      'placeholder="Coordinate edits or hand off context…"><button id="btn-peers-msg-send" type="submit" class="btn-primary btn-sm">Send</button>',
      '</div></form>',
    ].join('');
    anchor.parentNode.insertBefore(drawer, anchor.nextSibling);
    qs('btn-close-swarm-peers')?.addEventListener('click', closeWorkspacePeersDrawer);
    qs('btn-refresh-swarm-peers')?.addEventListener('click', () => refreshWorkspacePeers(true));
    delegateClick(qs('peers-drawer-body'), [
      ['[data-peer-switch-swarm]', (el) => selectSwarm(el.dataset.peerSwitchSwarm)],
      ['[data-peer-open-conv]', (el) => N.api.openConversation(el.dataset.peerOpenConv)],
    ]);
    qs('peers-composer-form')?.addEventListener('submit', async (e) => {
      e.preventDefault();
      ensureUiState();
      const [rep, textEl, pathsEl, sendBtn, formEl] = [
        S.wsActiveReport, qs('peers-msg-text'), qs('peers-msg-paths'), qs('btn-peers-msg-send'), qs('peers-composer-form'),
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
        N.ui.showToast('Sent workspace peer message.', { variant: 'ok', durationMs: 2400 });
        await refreshWorkspacePeers(true);
      } catch (err) {
        N.ui.showToast(`Could not send peer message: ${redactPaths(err.message)}`, { variant: 'err' });
      } finally {
        if (formEl) delete formEl.dataset.sending;
        if (sendBtn) sendBtn.disabled = !S.wsActiveReport?.ws_key;
      }
    });
    return drawer;
  }

  function closeWorkspacePeersDrawer() {
    ensureUiState();
    if (!S.wsPeersOpen) return false;
    S.wsPeersOpen = false;
    hide('swarm-peers-drawer');
    qs('btn-swarm-peers')?.setAttribute('aria-expanded', 'false');
    renderWorkspacePeersChip();
    return true;
  }

  function hideWorkspacePeersUI() {
    ensureUiState();
    Object.assign(S, { wsActiveReport: null, wsPeersOpen: false });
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
    const [sw, btn] = [S.activeSwarm, ensureWorkspacePeersButton()];
    if (!btn) return;
    if (!sw || sw.status !== 'active') {
      btn.classList.add('hidden');
      btn.setAttribute('aria-expanded', 'false');
      return;
    }
    const report = resolveActiveWorkspaceReport(sw, S.wsWorkspaces);
    S.wsActiveReport = report;
    const { total } = partitionWorkspacePeers(sw, report);
    const hasLoaded = Boolean(S.wsPeersAt);
    btn.classList.toggle('hidden', !(total > 0 || S.wsPeersOpen || !hasLoaded));
    btn.textContent = hasLoaded ? `Peers (${total})` : 'Peers';
    btn.title = !hasLoaded ? 'Workspace peers — click to inspect and message'
      : `${total} active workspace peer${total === 1 ? '' : 's'} — click to inspect and message`;
    btn.setAttribute('aria-expanded', String(Boolean(S.wsPeersOpen)));
    btn.classList.toggle('active', Boolean(S.wsPeersOpen));
    btn.classList.toggle('has-overlap', Boolean(report?.dirty_unmerged
      || (report?.ws_key && S.wsEventsWsKey === report.ws_key && S.wsEvents.some((ev) => ev?.kind === 'overlap_notice'))));
    const peersSummaryEl = qs('sw-summary-peers');
    if (peersSummaryEl) {
      peersSummaryEl.textContent = `${total} peer${total === 1 ? '' : 's'}`;
      peersSummaryEl.classList.toggle('hidden', total <= 0);
    }
  }

  function renderWorkspacePeersDrawer(force = false) {
    ensureUiState();
    const sw = S.activeSwarm;
    if (!sw || !S.wsPeersOpen) return hide('swarm-peers-drawer');
    const drawer = ensureWorkspacePeersDrawer();
    if (!drawer) return;
    drawer.classList.remove('hidden');
    const report = S.wsActiveReport || resolveActiveWorkspaceReport(sw, S.wsWorkspaces);
    const peers = partitionWorkspacePeers(sw, report);
    const events = (report && S.wsEventsWsKey === report.ws_key) ? S.wsEvents : [];
    const overlaps = events.filter((ev) => ev?.kind === 'overlap_notice').slice(-5).reverse();
    const feed = events.slice(-30).reverse();
    if (qs('peers-drawer-meta')) {
      const fp = report?.repo_fingerprint ? `fp:${String(report.repo_fingerprint).replace(/^nectere-repo-fp\/v1:/, '').slice(0, 8)}` : '';
      qs('peers-drawer-meta').textContent = [
        report?.ws_key ? shortWorkspaceName(report.ws_key) : '', report?.branch || '', fp,
      ].filter(Boolean).join(' · ');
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
    if (toEl && (force || tSig !== S.wsPeersTargetSig)) {
      const prev = toEl.value || 'all';
      toEl.innerHTML = opts.map((o) => optTag(o.value, o.label)).join('');
      toEl.value = opts.some((o) => o.value === prev) ? prev : 'all';
      S.wsPeersTargetSig = tSig;
    }
    const sendBtn = qs('btn-peers-msg-send');
    if (sendBtn && (!report?.ws_key || !qs('peers-composer-form')?.dataset.sending)) sendBtn.disabled = !report?.ws_key;
    const bSig = JSON.stringify({
      ws: report?.ws_key || '', ver: report?.version || 0, seq: report?.bus_seq || 0,
      evHead: S.wsEventsHeadSeq || 0, evLen: events.length, unmerged: Boolean(report?.dirty_unmerged),
      swarms: peers.swarms.map((p) => [p.swarm_id, p.title, p.branch, p.active_tasks,
        (p.leases || []).map((l) => `${l.mode}:${l.review_pin ? 1 : 0}:${l.path}`)]),
      solos: peers.solos.map((s) => [s.session_id, s.label, s.branch, Object.keys(s.soft_claims || {}).sort()]),
      remotes: peers.remotes.map((r) => [r.full_session_id || r.session_id, r.host_label, r.branch,
        r.lease_seq, r.write_paths || [], r.soft_paths || []]),
    });
    if (!force && bSig === S.wsPeersRenderSig) return;
    S.wsPeersRenderSig = bSig;
    const body = qs('peers-drawer-body');
    if (!body) return;
    const peerCard = (badgeCls, badgeLbl, title, actBtn, meta, goal, chips) =>
      `<div class="peer-card"><div class="peer-card-head"><div class="peer-card-title-row">${pill(badgeCls, badgeLbl)}`
      + `<span class="peer-card-title">${esc(title)}</span></div>${actBtn}</div>`
      + `<div class="peer-card-meta tnum">${esc(meta.filter(Boolean).join(' · '))}</div>`
      + `${goal ? `<div class="peer-card-goal">${esc(redactPaths(goal))}</div>` : ''}`
      + `<div class="path-chips">${renderPeerPathChips(chips)}</div></div>`;
    const cards = [
      ...peers.swarms.map((p) => peerCard('pill-info', 'Swarm', p.title || p.swarm_id,
        btnHtml('btn-ghost btn-sm', `data-peer-switch-swarm="${esc(p.swarm_id)}"`, 'View ↗'),
        [p.branch ? `branch ${p.branch}` : '', p.isolated_worktree ? 'worktree' : 'shared checkout',
          `${p.active_tasks || 0} task${p.active_tasks === 1 ? '' : 's'}`,
          `${p.active_members || 0} member${p.active_members === 1 ? '' : 's'}`],
        p.goal, (p.leases || []).map((l) => ({
          path: l.path, cls: l.mode === 'read' ? '' : (l.review_pin ? 'pill-warn' : 'pill-info'),
          title: `${l.mode || 'write'} lease · ${l.task_name || ''}${l.assignee ? ` (@${l.assignee})` : ''}`.trim(),
        })))),
      ...peers.solos.map((s) => peerCard('pill-warn', 'Solo', s.label || s.session_id,
        s.conv_id ? btnHtml('btn-ghost btn-sm', `data-peer-open-conv="${esc(s.conv_id)}"`, 'Chat ↗') : '',
        [s.session_id, s.branch ? `branch ${s.branch}` : '', s.joined_explicit ? 'joined' : 'auto-tracked'], s.goal,
        Object.keys(s.soft_claims || {}).sort().map((k) => ({
          path: s.soft_claims[k]?.path || k, cls: 'pill-warn',
          title: s.soft_claims[k]?.source === 'post_tool_use' ? 'recent edit (soft touch)' : 'soft claim',
        })))),
      ...peers.remotes.map((r) => peerCard('pill-sealed', 'Remote', r.title || r.session_id, '',
        [r.host_label || r.peer_prefix || 'remote', r.kind || 'peer',
          r.branch ? `branch ${r.branch}` : '', r.head_sha ? r.head_sha.slice(0, 8) : ''],
        r.goal, [
          ...(r.write_paths || []).map((p) => ({ path: p, cls: 'pill-info', title: 'remote write lease' })),
          ...(r.soft_paths || []).map((p) => ({ path: p, cls: 'pill-warn', title: 'remote soft claim' })),
          ...(r.read_paths || []).map((p) => ({ path: p, cls: '', title: 'remote read lease' })),
        ])),
    ];
    const peerEvItem = (cls, head, txt, paths, pCls) => `<div class="${cls}"><div class="peers-event-head tnum">${head}</div>`
      + `${txt ? `<div class="peers-event-body">${esc(redactPaths(txt))}</div>` : ''}`
      + `${(paths || []).length
        ? `<div class="path-chips">${renderPeerPathChips(paths.map((p) => ({ path: p, cls: pCls })), 6)}</div>` : ''}</div>`;
    const ovHtml = overlaps.length ? `<div class="peers-section"><div class="peers-section-label">Overlap notices (${overlaps.length})</div>`
      + '<div class="peers-overlap-list">' + overlaps.map((ev) => peerEvItem('peers-overlap-item',
        `${pill('pill-warn', 'Overlap')}<span class="mono">${esc(ev.from_label || ev.from_session || 'peer')}</span>`
        + `${ev.timestamp ? `<span class="muted-text">${esc(formatShortTime(ev.timestamp))}</span>` : ''}`, ev.body || '', ev.paths, 'pill-warn'
      )).join('') + '</div></div>' : '';
    const busBadgeCls = { overlap_notice: 'pill-warn', lease_request: 'pill-info', lease_yielded: 'pill-ok' };
    const feedBody = feed.length ? `<div class="peers-feed">${feed.map((ev) => {
      const k = ev.kind || 'message';
      const sender = (ev.from_label || ev.from_session || 'peer')
        + (ev.from_host && ev.from_host !== 'local' ? `@${ev.from_host}` : '') + (ev.to_session ? ` → ${ev.to_session}` : '');
      const head = `<span class="mono muted-text">#${esc(ev.seq || 0)}</span>`
        + `${pill(busBadgeCls[k] || '', ev.intent ? sentenceCase(ev.intent) : sentenceCase(k))}`
        + `<span class="peers-event-sender mono">${esc(sender)}</span>`
        + `${ev.timestamp ? `<span class="muted-text peers-event-time">${esc(formatShortTime(ev.timestamp))}</span>` : ''}`;
      return peerEvItem('peers-event', head, ev.title && ev.body ? `${ev.title}: ${ev.body}` : (ev.body || ev.title || ''), ev.paths, '');
    }).join('')}</div>` : emptyHint('No workspace bus events yet.');
    const cardsHtml = cards.length ? `<div class="peers-list">${cards.join('')}</div>` : emptyHint('No other active peers on this workspace.');
    body.innerHTML = `${cardsHtml}${ovHtml}`
      + `<div class="peers-section"><div class="peers-section-label tnum">Workspace bus${feed.length ? ` (${feed.length})` : ''}</div>${feedBody}</div>`;
  }

  async function refreshWorkspaceEvents(wsKey, expectedBusSeq, force = false) {
    ensureUiState();
    if (!wsKey) return;
    const expected = Number(expectedBusSeq) || 0;
    if (S.wsEventsWsKey !== wsKey || expected < S.wsEventsHeadSeq) {
      Object.assign(S, { wsEventsWsKey: wsKey, wsEvents: [], wsEventsHeadSeq: 0, wsEventsLoaded: false });
    }
    if (!force && S.wsEventsLoaded && expected <= S.wsEventsHeadSeq) return;
    const reqId = ++wsEventsReqSeq;
    let fetched = false;
    try {
      let since = S.wsEventsLoaded ? (S.wsEventsHeadSeq || 0) : Math.max(0, expected - 50);
      const seen = new Set(S.wsEvents.map((ev) => ev.seq));
      for (let page = 0; page < 12; page++) {
        const res = await N.api.getWorkspaceEvents(wsKey, since, !S.wsEventsLoaded && page === 0 ? 50 : 100);
        if (reqId !== wsEventsReqSeq || S.wsEventsWsKey !== wsKey) return;
        fetched = true;
        const inc = Array.isArray(res?.events) ? res.events : [];
        for (const ev of inc) {
          if (!seen.has(ev.seq)) {
            seen.add(ev.seq);
            S.wsEvents.push(ev);
          }
        }
        if (S.wsEvents.length > 200) S.wsEvents = S.wsEvents.slice(-200);
        const headSeq = Number(res?.head_seq) || 0;
        const rn = res?.next_since_seq == null ? NaN : Number(res.next_since_seq);
        const nextSince = Number.isFinite(rn) && rn >= since ? rn : (inc.length ? (Number(inc[inc.length - 1]?.seq) || since) : since);
        S.wsEventsHeadSeq = Math.max(S.wsEventsHeadSeq, nextSince);
        S.wsEventsLoaded = true;
        if (nextSince >= headSeq || nextSince <= since) break;
        since = nextSince;
      }
    } catch (_) {}
    finally {
      if (fetched && reqId === wsEventsReqSeq && S.wsEventsWsKey === wsKey) {
        renderWorkspacePeersChip();
        if (S.wsPeersOpen) renderWorkspacePeersDrawer(false);
      }
    }
  }

  async function refreshWorkspacePeers(force = false) {
    ensureUiState();
    const sw = S.activeSwarm;
    if (!sw || sw.status !== 'active') return hideWorkspacePeersUI();
    if (!S.wsPeersOpen || (!force && S.wsPeersAt && (Date.now() - S.wsPeersAt) < 500)) {
      return renderWorkspacePeersChip();
    }
    if (wsPeersInFlight) {
      if (force) wsPeersPending = true;
      return;
    }
    wsPeersInFlight = true;
    const reqId = ++wsPeersReqSeq;
    try {
      const resp = await N.api.listWorkspaces(normalizeWsKey((sw.workspace_uris || [])[0] || S.workspaceUris?.[0] || ''));
      if (reqId !== wsPeersReqSeq) return;
      S.wsWorkspaces = Array.isArray(resp?.workspaces) ? resp.workspaces : [];
      S.wsPeersAt = Date.now();
      renderWorkspacePeersChip();
      if (S.wsPeersOpen) {
        renderWorkspacePeersDrawer(force);
        if (S.wsActiveReport?.ws_key) {
          await refreshWorkspaceEvents(S.wsActiveReport.ws_key, S.wsActiveReport.bus_seq || 0, force);
        }
      }
    } catch (_) {
      renderWorkspacePeersChip();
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
    const sw = S.activeSwarm;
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

  function bindSwarmEvents() {
    initDom();
    const toggleGoal = () => {
      S.goalExpanded = !S.goalExpanded;
      if (S.activeSwarm) syncGoalCaption(S.activeSwarm);
    };
    const onPrune = () => {
      N.ui.closeAllPopovers();
      if (S.activeSwarm) promptPruneSwarm(S.activeSwarm.swarm_id, S.activeSwarm.title, S.activeSwarm.lineage?.parent_swarm_id);
    };
    const rerenderOverview = () => { if (S.activeSwarm) renderSwarmOverview(true); };
    const rerenderMembers = () => {
      S.lastMembersRenderSig = '';
      renderSwarmMembers();
    };
    const setBoardFilter = (ch, th) => {
      if (ch !== null) {
        S.boardChannel = ch;
        S.boardThread = '';
      } else S.boardThread = th;
      renderSwarmBoard();
    };
    const bindings = [
      ['sw-ov-goal', 'click', toggleGoal], ['sw-ov-goal-wide', 'click', toggleGoal],
      ['btn-empty-start-swarm', 'click', () => handoff(
        '/nectere — help me plan and launch a Nexum-backed swarm for the current workspace.',
        N.api.currentConvId(), 'New Nectere swarm'
      )],
      ['btn-follow-chat-inline', 'click', () => {
        S.autoFollowConv = true;
        S.selectedSwarmItem = null;
        refreshSwarmView({ abortInFlight: true, priority: 'high', fastSwitch: true });
      }],
      ['btn-swarm-peek-coord', 'click', () => N.api.openConversation(S.activeSwarm?.coordinator_conversation_id)],
      ['menu-swarm-details', 'click', () => {
        N.ui.closeAllPopovers();
        S.swarmDetailsOpen = !S.swarmDetailsOpen;
        if (S.swarmDetailsOpen) closeWorkspacePeersDrawer();
        renderSwarmDetailsDrawer();
      }],
      ['btn-prune-branch', 'click', onPrune], ['menu-swarm-prune', 'click', onPrune], ['menu-swarm-finish', 'click', promptFinishActiveSwarm],
      ['btn-sw-inspector-close', 'click', closeSwarmInspector],
      ['board-filter-text', 'input', renderSwarmBoard], ['mem-filter-text', 'input', rerenderMembers],
      ['btn-board-show-all', 'click', () => {
        S.boardShowAll = !S.boardShowAll;
        renderSwarmBoard();
      }],
      ['btn-board-jump-latest', 'click', () => {
        const f = qs('board-feed');
        S.boardAutoScroll = true;
        f.scrollTop = f.scrollHeight;
        hide('btn-board-jump-latest');
      }],
      ['btn-run-verify', 'click', () => runOfflineVerify(S.proofHasRaw, false)],
      ['btn-verify-tree', 'click', () => runOfflineVerify(S.proofHasRaw, true)],
      ['subtab-btn-blackboard', 'click', () => refreshSwarmBlackboard(true)],
      ['bb-filter-text', 'input', renderSwarmBlackboard],
      ['btn-bb-ancestors', 'click', () => {
        const cur = S.bbIncludeAncestors === null ? (S.activeSwarm?.lineage?.depth || 0) > 0 : Boolean(S.bbIncludeAncestors);
        S.bbIncludeAncestors = !cur;
        refreshSwarmBlackboard(true);
      }],
    ];
    for (const [id, ev, fn] of bindings) qs(id)?.addEventListener(ev, fn);
    bindSeg('data-ov-mode', 'ovMode', 'overviewMode', rerenderOverview);
    document.querySelectorAll('[data-ov-orient]').forEach((btn) => {
      btn.addEventListener('click', () => {
        if (N.ui?.setGraphOrientation) N.ui.setGraphOrientation(btn.dataset.ovOrient);
        else ensureGraph().setOrientation?.(btn.dataset.ovOrient);
        syncOverviewBoardControls();
      });
    });
    delegateClick(qs('sw-step-bar'), [['[data-step-task]', (el) => {
      const taskName = el.dataset.stepTask;
      if (!taskName || !S.activeSwarm) return;
      const same = S.selectedSwarmItem?.kind === 'task' && S.selectedSwarmItem.id === taskName;
      S.selectedSwarmItem = same ? null : { kind: 'task', id: taskName };
      const k = same ? null : `task:${taskName}`;
      ensureGraph().setSelectedKey(k);
      if (k) ensureGraph().focusNode(k);
      renderSwarmOverview(true);
    }]]);
    bindSeg('data-board-kind', 'boardKind', 'boardKind', renderSwarmBoard);
    bindSeg('data-mem-state', 'memState', 'memberStateFilter', rerenderMembers);
    bindSeg('data-bb-kind', 'bbKind', 'bbKind', renderSwarmBlackboard);
    qs('board-feed')?.addEventListener('scroll', () => {
      const feed = qs('board-feed');
      const near = feed.scrollHeight - feed.scrollTop - feed.clientHeight < 48;
      S.boardAutoScroll = near;
      hide('btn-board-jump-latest', near);
    });
    delegateClick(qs('board-feed'), [
      ['[data-board-pick-channel]', (el) => setBoardFilter(el.dataset.boardPickChannel, null)],
      ['[data-board-pick-thread]', (el) => setBoardFilter(null, el.dataset.boardPickThread)],
      ['[data-board-jump-kind]', (el) => {
        if (!S.activeSwarm) return;
        S.selectedSwarmItem = { kind: el.dataset.boardJumpKind, id: el.dataset.boardJumpId };
        N.switchSubTab('overview');
        renderSwarmOverview(true);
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
        toggleSet(S.expandedMembers, el.dataset.memToggle);
        rerenderMembers();
      }],
    ]);
    qs('members-list')?.addEventListener('change', (e) => {
      const s = e.target.closest('[data-mem-model]');
      if (s) handleModelChange(s);
    });
    delegateClick(qs('blackboard-list'), [['[data-bb-key]', (d) => {
      if (d.open) S.expandedBlackboard.add(d.dataset.bbKey);
      else S.expandedBlackboard.delete(d.dataset.bbKey);
    }]], 'toggle', true);
    delegateClick(qs('proofs-list'), [
      ['[data-proof-diagnose]', (el) => {
        const it = S.activeSwarm && S.proofReport?.items?.[Number(el.dataset.proofDiagnose)];
        if (!it) return;
        handoff(
          `Investigate failed offline Nexum proof "${it.name}" (${it.kind}, outcome ${it.outcome}, head ${(it.head || '').slice(0, 16)}) `
            + `in swarm "${S.activeSwarm.title || S.activeSwarm.swarm_id}". Error: ${redactPaths(it.error || 'verification failed')}.`,
          S.activeSwarm.coordinator_conversation_id || N.api.currentConvId(), `Investigate proof ${it.name}`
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
        if (S.expandedProofs.has(idx)) {
          S.expandedProofs.delete(idx);
          return renderSwarmProofs();
        }
        S.expandedProofs.add(idx);
        renderSwarmProofs();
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
    bindEvents: bindSwarmEvents, refresh: refreshSwarmView, refreshUsage: refreshSwarmUsage,
    refreshBlackboard: refreshSwarmBlackboard, refreshPeers: refreshWorkspacePeers,
    renderSwitcherList: renderSwarmSwitcherList, renderMembers: renderSwarmMembers,
    renderSubTab: (name) => {
      initDom();
      if (!S.activeSwarm) return;
      ({
        overview: () => renderSwarmOverview(false), board: renderSwarmBoard,
        members: renderSwarmMembers, proofs: renderSwarmProofs, blackboard: renderSwarmBlackboard,
      })[name]?.();
    },
    runVerify: runOfflineVerify, closeInspector: closeSwarmInspector, effectiveTaskBucket, computeSwarmLineage,
    closeDetails: () => {
      initDom();
      if (S.swarmDetailsOpen) {
        S.swarmDetailsOpen = false;
        hide('swarm-details-drawer');
        return true;
      }
      return closeWorkspacePeersDrawer();
    },
    updateTabTitle: updateSwarmTabTitle,
    onPrefsChanged: () => {
      initDom();
      S.lastSwarmRenderSig = '';
      if (S.activeSwarm) {
        const { allTasks, pendingSet, lineage } = filteredSwarmItems(S.activeSwarm);
        renderSwarmStepBar(allTasks, pendingSet, lineage);
        syncOverviewBoardControls();
        renderSwarmOverview(true);
        if (isSubTabVisible('subtab-members')) {
          S.lastMembersRenderSig = '';
          renderSwarmMembers();
        }
        if (S.selectedSwarmItem) renderSwarmDetailInspector();
      }
      renderSwarmSwitcherList();
      N.gyro?.scan?.();
    },
    reflow: () => {
      initDom();
      if (qs('tab-swarm')?.classList.contains('active') && S.activeSwarm && S.overviewMode === 'graph') ensureGraph().resize();
    },
  };
})(window);
