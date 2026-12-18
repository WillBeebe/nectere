(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  // Only permission requests and questions surface as UI blockers; autonomous
  // notices (deadlocked accords, exhausted rework) stay with the coordinator.
  const isActionableAttn = (a) => (N.fmt?.isActionableAttention ? N.fmt.isActionableAttention(a)
    : Boolean(a && a.pending && (a.kind === 'pending_permission'
      || (String(a.kind || '').includes('question') && a.kind !== 'question_answered'))));
  const { qs, trim, esc, formatStatusLabel, elapsedBetween, formatTokens, shortModelLabel, resolveModelMeta, resolveModelBadge, shortWorkspaceName, hasBlockingDissent, accordBucket, glyphIdForBucket, toneForBucket, pillClassForBucket, glyphHtml, compactModelTag: fmtCompactModelTag } = N.fmt;
  const { tag, pill, hide, emptyHint, flatRow, syncElapsed, bindActivatedRows } = N.dom || {};
  const C = N._swarmInternals;
  const { isRemoteSwarm, swarmHostLabel, WS_GRAPH_DEBOUNCE_MS, childFetchInFlight, renderedBranchExpanded, isGhostStatus, hasStore, storeState, dispatch, isStoreSubscribed, hasFlag, getEntry, sameDomKey, domKeyCache, usagePayloadSig, ensureUiState, view, toggleSet, handoff, isSubTabVisible, accordVoterCount, accordWinner, isSealedAccordPrivacy, normalizeWsKey, computeSwarmLineage, taskUpstreamDeps, selectSwarm, ensureGraph, effectiveTaskBucket, describeTaskLineage, computeEffectiveProgress, taskGlyphHtml, taskPillClass, pendingMembersSet, findTreeNode, resolveRootOrigin, syncGoalCaption } = C;
  let wsGraphReqSeq = 0;
  let wsGraphTimer = null;

  const STEP_BAR_CAP = 64;
  const LIST_VIEW_CAP = 100;
  const LIST_VIEW_STEP = 100;
  const CHILD_CACHE_FALLBACK_MAX = 16;
  const MEMBER_GYRO_BADGE_CAP = 24;
  const STEP_PRIORITY = ['failed', 'blocked', 'running', 'waiting', 'pending', 'ok'];
  const swarmsByIdCache = new WeakMap();
  const usageIndexCache = new WeakMap();
  const filteredItemsCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const childCacheSigWeak = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const listViewLimitState = new Map();
  const boundListViewEls = typeof WeakSet !== 'undefined' ? new WeakSet() : null;
  let modelTelCache = { modelsRef: null, len: -1, pack: '', map: new Map() };
  let modelsSigCache = { ref: null, len: -1, sig: '' };
  let graphModelCache = null;
  let wsGraphChunkLoading = false;
  let lastOverviewViewKind = '';

  function clearGraphModelCache() {
    graphModelCache = null;
    lastOverviewViewKind = '';
    listViewLimitState.clear();
  }

  function getSwarmsByIdMap(swarms) {
    if (!Array.isArray(swarms)) return new Map();
    let cached = swarmsByIdCache.get(swarms);
    if (!cached || cached.len !== swarms.length) {
      const map = new Map();
      for (let i = 0; i < swarms.length; i += 1) {
        const s = swarms[i];
        if (s?.swarm_id) map.set(s.swarm_id, s);
      }
      cached = { len: swarms.length, map };
      swarmsByIdCache.set(swarms, cached);
    }
    return cached.map;
  }

  function resolveModelTelemetryCached(member, models) {
    if (!member || typeof member !== 'object') return { modelDisplay: '', modelBadge: null, modelTag: '' };
    const mArr = Array.isArray(models) ? models : null;
    const mLen = mArr ? mArr.length : 0;
    const pack = N.ui?.getModelIconPack?.() || 'elements';
    if (modelTelCache.modelsRef !== mArr || modelTelCache.len !== mLen || modelTelCache.pack !== pack) {
      modelTelCache = { modelsRef: mArr, len: mLen, pack, map: new Map() };
    }
    const key = `${member.model_enum || ''}|${member.model_label || ''}|${member.bucket_id || ''}|${member.model_requested || ''}|${member.resolved_model || ''}|${member.agent || ''}`;
    let hit = modelTelCache.map.get(key);
    if (!hit) {
      const modelDisplay = resolveMemberModelDisplay(member);
      const modelBadge = resolveModelBadge(member, models);
      const modelTag = modelBadge?.text || fmtCompactModelTag(modelDisplay || member, models);
      hit = { modelDisplay, modelBadge, modelTag };
      if (modelTelCache.map.size > 256) modelTelCache.map.clear();
      modelTelCache.map.set(key, hit);
    }
    return hit;
  }

  function fnvMixStr(h, s) {
    for (let i = 0; i < s.length; i += 1) {
      h ^= s.charCodeAt(i);
      h = Math.imul(h, 16777619) >>> 0;
    }
    return h;
  }

  function buildGraphLiveHash(sw, tasks, accords, readyList) {
    let h1 = 2166136261;
    let h2 = 2166136261;
    const readySet = Array.isArray(readyList) && readyList.length ? new Set(readyList) : null;
    for (let i = 0; i < tasks.length; i += 1) {
      const t = tasks[i];
      const am = t.assignee ? sw.members?.[t.assignee] : null;
      const revLen = Array.isArray(t.reviews) ? t.reviews.length : 0;
      const cids = Array.isArray(t.child_swarm_ids) ? t.child_swarm_ids.join(',') : '';
      const line = `${t.name}|${t.status || ''}|${t.assignee || ''}|${t.generation || 1}|${revLen}|${hasBlockingDissent(t) ? 1 : 0}|${t.delegated_child_swarm_id || ''}|${cids}|${(t.purpose || '').length}|${t.superseded_by?.length || 0}|${t.bypassed_by_task || ''}|${t.bypassed_by_gate || ''}|${readySet?.has(t.name) ? 1 : 0}|${am?.state || ''}|${am?.model_enum || ''}|${am?.model_label || ''}|${am?.bucket_id || ''}|${am?.transport || ''}|${am?.comlink_peer || ''}`;
      h1 = fnvMixStr(h1, line);
      h2 = fnvMixStr(h2 ^ (i + 1), `${t.name}:${t.status || ''}:${revLen}`);
    }
    for (let i = 0; i < accords.length; i += 1) {
      const a = accords[i];
      h1 = fnvMixStr(h1, `acc|${a.gate_id}|${a.phase || ''}|${accordWinner(a)}|${accordVoterCount(a)}`);
    }
    return `${h1.toString(36)}:${h2.toString(36)}`;
  }

  function filteredSwarmItems(sw) {
    if (sw && typeof sw === 'object' && filteredItemsCache) {
      const tOrder = sw.task_order;
      const aOrder = sw.accord_order;
      const tKeys = sw.tasks && typeof sw.tasks === 'object' ? Object.keys(sw.tasks).length : 0;
      const aKeys = sw.accords && typeof sw.accords === 'object' ? Object.keys(sw.accords).length : 0;
      const linFn = N.graph?.computeTaskRecoveryLineage;
      const hit = filteredItemsCache.get(sw);
      if (
        hit
        && hit.tasksRef === sw.tasks && hit.accordsRef === sw.accords
        && hit.tOrder === tOrder && hit.aOrder === aOrder
        && hit.tOrderLen === (tOrder?.length || 0) && hit.aOrderLen === (aOrder?.length || 0)
        && hit.tKeys === tKeys && hit.aKeys === aKeys
        && hit.attentionRef === sw.attention && hit.boardSeq === (sw.board_seq || 0)
        && hit.updatedAt === (sw.updated_at || '') && hit.status === (sw.status || '')
        && hit.linFn === linFn
      ) return hit.val;
      const pendingSet = pendingMembersSet(sw);
      const lineage = computeSwarmLineage(sw);
      const tasks = (tOrder || []).map((n) => sw.tasks?.[n]).filter(Boolean);
      const accords = (aOrder || []).map((id) => sw.accords?.[id]).filter(Boolean);
      const val = { tasks, accords, allTasks: tasks, allAccords: accords, pendingSet, lineage };
      filteredItemsCache.set(sw, {
        tasksRef: sw.tasks, accordsRef: sw.accords, tOrder, aOrder,
        tOrderLen: tOrder?.length || 0, aOrderLen: aOrder?.length || 0,
        tKeys, aKeys, attentionRef: sw.attention, boardSeq: sw.board_seq || 0,
        updatedAt: sw.updated_at || '', status: sw.status || '', linFn, val,
      });
      return val;
    }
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
  function memberModelBadgeHtml(member, opts = {}) {
    const badge = member ? resolveModelBadge(member, view().models) : null;
    if (!badge || (!badge.fullLabel && !badge.text)) {
      return '<span class="el-badge is-text" data-model-tone="3p" aria-hidden="true">?</span>';
    }
    const pack = badge.pack || 'elements';
    const tone = badge.tone || '3p';
    const tip = badge.fullLabel ? `Model: ${badge.fullLabel}` : String(badge.text || '');
    const rowIndex = Number.isFinite(opts?.index) ? opts.index : -1;
    const gyroCap = Number.isFinite(opts?.gyroCap) ? opts.gyroCap : MEMBER_GYRO_BADGE_CAP;
    const allowCanvas = opts?.allowCanvas !== false && (rowIndex < 0 || rowIndex < gyroCap);
    if (pack === 'physics' && badge.kind !== 'pill' && badge.key && allowCanvas) {
      const gyroKey = N.fmt?.resolveGyroKey ? N.fmt.resolveGyroKey(badge) : ((badge.key === 'flash-next' && tone === 'lite') ? 'flash-lite' : badge.key);
      const seed = String(member?.name || member?.conversation_id || '').trim();
      return `<span class="el-badge is-gyro" data-model-tone="${esc(tone)}" title="${esc(tip)}" aria-hidden="true">`
        + `<canvas class="gyro-atom-canvas" data-gyro-el="${esc(gyroKey)}" data-gyro-size="24"${seed ? ` data-gyro-seed="${esc(seed)}"` : ''} width="0" height="0"></canvas></span>`;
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
    return v.wsActiveReport || C.resolveActiveWorkspaceReport(v.activeSwarm, v.wsWorkspaces) || (v.wsWorkspaces || [])[0] || null;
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
      const taskById = det ? new Map() : null;
      if (det) {
        for (const t of Object.values(tasksObj)) {
          if (t?.task_id && t?.name) taskById.set(t.task_id, t.name);
        }
      }
      const nodes = det ? taskOrder.map((name) => {
        const t = tasksObj[name];
        return {
          name, label: humanizeTaskTitle(name), status: t?.status || 'pending',
          assignee: t?.assignee || '', host: t?.host || '', wave: 0,
          depends_on: taskUpstreamDeps(t, taskById), generation: t?.generation || 1,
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
    else C.S.wsGraphFocus = next;
    if (!isStoreSubscribed() && isSubTabVisible('subtab-overview')) renderSwarmOverview(true);
  }

  function setWsGraphLayout(layout, opts = {}) {
    ensureUiState();
    const next = String(layout || '').toLowerCase() === 'metro' ? 'metro' : 'portals';
    if (hasStore() && typeof N.actions?.wsGraphLayoutSet === 'function') dispatch(N.actions.wsGraphLayoutSet(next, opts));
    else C.S.wsGraphLayout = next;
    syncOverviewBoardControls();
    if (!isStoreSubscribed() && isSubTabVisible('subtab-overview')) renderSwarmOverview(true);
  }

  function openWorkspacePeersFromGraph() {
    ensureUiState();
    const v = view();
    if (!v.activeSwarm || v.activeSwarm.status !== 'active') return;
    N.ui?.closeAllPopovers?.('swarm-peers-drawer');
    if (hasStore()) dispatch(N.actions.workspacePeersOpenSet(true));
    else C.S.wsPeersOpen = true;
    C.renderWorkspacePeersChip();
    C.renderWorkspacePeersDrawer(true);
    C.refreshWorkspacePeers(true);
  }

  function diveIntoSwarmFromWorkspaceGraph(swarmId) {
    if (!swarmId) return;
    ensureUiState();
    if (hasStore()) {
      if (typeof N.actions?.graphScopeSet === 'function') dispatch(N.actions.graphScopeSet('swarm'));
      if (view().wsGraphFocus && typeof N.actions?.wsGraphFocusSet === 'function') dispatch(N.actions.wsGraphFocusSet(''));
    } else {
      C.S.graphScope = 'swarm';
      C.S.wsGraphFocus = '';
    }
    selectSwarm(swarmId);
    if (!isStoreSubscribed()) renderSwarmOverview(true);
  }

  function renderWorkspaceGraphCanvas(v = view()) {
    const box = qs('workspace-graph-box');
    if (!box) return null;
    if (typeof N.wsGraph?.render !== 'function') {
      if (typeof N.chunks?.load === 'function' && !wsGraphChunkLoading) {
        wsGraphChunkLoading = true;
        N.chunks.load('workspace-graph').then((ok) => {
          wsGraphChunkLoading = false;
          const cur = view();
          if (ok && cur.graphScope === 'workspace' && cur.overviewMode === 'graph' && isSubTabVisible('subtab-overview')) {
            renderWorkspaceGraphCanvas(cur);
          }
        }).catch(() => { wsGraphChunkLoading = false; });
      }
      return null;
    }
    const data = (v.wsGraph && typeof v.wsGraph === 'object') ? v.wsGraph : buildFallbackWorkspaceGraph(v);
    const layout = v.wsGraphLayout === 'metro' ? 'metro' : 'portals';
    const focusId = v.wsGraphFocus || '';
    const prevKey = box.dataset?.wsRenderedKey || '';
    const nextKey = `${data.ws_key || ''}|${layout}|${(data.swarms || []).length}`;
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
        Object.assign(C.S, { wsGraph: fb, wsGraphWsKey: wsKey || fb.ws_key, wsGraphAt: Date.now(), wsGraphLoading: false, wsGraphError: '' });
      }
      if (!isStoreSubscribed() && view().graphScope === 'workspace' && isSubTabVisible('subtab-overview')) renderWorkspaceGraphCanvas(view());
      return fb;
    }
    if (hasStore() && typeof N.actions?.workspaceGraphLoading === 'function') {
      dispatch(N.actions.workspaceGraphLoading(wsKey, true));
    } else {
      Object.assign(C.S, { wsGraphWsKey: wsKey, wsGraphLoading: true, wsGraphError: '' });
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
        Object.assign(C.S, { wsGraph: graph, wsGraphWsKey: resolvedKey, wsGraphAt: Date.now(), wsGraphLoading: false, wsGraphError: '' });
      }
      if (!isStoreSubscribed() && view().graphScope === 'workspace' && isSubTabVisible('subtab-overview')) renderWorkspaceGraphCanvas(view());
      return graph;
    } catch (err) {
      if (reqId !== wsGraphReqSeq) return view().wsGraph || null;
      const msg = err?.message || 'Failed to load workspace graph';
      if (hasStore() && typeof N.actions?.workspaceGraphFailed === 'function') {
        dispatch(N.actions.workspaceGraphFailed(wsKey, msg));
      } else {
        Object.assign(C.S, { wsGraphLoading: false, wsGraphError: msg });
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
    else C.S.graphScope = nextScope;
    syncOverviewBoardControls();
    if (nextScope === 'workspace') {
      if (typeof N.wsGraph?.render !== 'function') void N.chunks?.load?.('workspace-graph');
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
    C.closeWorkspacePeersDrawer();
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
      Object.assign(C.S, { wsGraphLayout: normLayout, overviewMode: 'graph', graphScope: 'workspace' });
      if (typeof N.switchSubTab === 'function' && C.S.subtab !== 'overview') N.switchSubTab('overview');
    }
    syncOverviewBoardControls();
    if (typeof N.wsGraph?.render !== 'function') void N.chunks?.load?.('workspace-graph');
    if (!isStoreSubscribed() && isSubTabVisible('subtab-overview')) renderSwarmOverview(true);
    refreshWorkspaceGraph(true);
  }

  function syncOverviewBoardControls(vArg = null) {
    const v = vArg || view();
    const orient = (N.ui?.getGraphOrientation?.() || storeState()?.prefs?.graphOrientation || C.swarmGraph?.getOrientation?.() || 'TD').toUpperCase();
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
    hide('sw-ov-scope-pill', scope !== 'workspace' && activeCount < 2);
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
      domKeyCache?.delete?.(bar);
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
    const swId = view().activeSwarm?.swarm_id || '';
    if (effTasks.length && effTasks.length <= STEP_BAR_CAP) {
      const segData = effTasks.map((t) => {
        const b = prog ? prog.bucketOf(t) : effectiveTaskBucket(t, Boolean(t.assignee && pendingSet?.has?.(t.assignee)), lineage);
        return { t, b, stCls: stepSegClassForBucket(b) };
      });
      const sig = `${swId}|t|${segCount}|${pct}|${selName}|${style}|${segData.map((s) => `${s.t.name}:${s.b}`).join(',')}`;
      if (sameDomKey?.(bar, 'stepbar', sig)) return;
      bar.className = `board-step-bar style-${style}`;
      bar.dataset.progressStyle = style;
      bar.setAttribute('aria-valuenow', String(pct));
      bar.style.gridTemplateColumns = `repeat(${segCount}, minmax(0, 1fr))`;
      bar.innerHTML = segData.map(({ t, stCls }, idx) => {
        const sel = selName === t.name ? ' is-selected' : '';
        const tip = `${humanizeTaskTitle(t.name)} (${t.name})${t.assignee ? ` — @${t.assignee}` : ''} · ${t.status || 'pending'}`;
        return `<button type="button" class="board-step-seg ${stCls}${sel}" data-step-task="${esc(t.name)}" title="${esc(tip)}" aria-label="${esc(tip)}">${buildStepBarInnerHtml(stCls, style, idx)}</button>`;
      }).join('');
      return;
    }
    if (effTasks.length > STEP_BAR_CAP) {
      const cap = STEP_BAR_CAP;
      const groups = [];
      for (let i = 0; i < cap; i += 1) {
        const start = Math.floor((i * effTasks.length) / cap);
        const end = Math.floor(((i + 1) * effTasks.length) / cap);
        if (end <= start) continue;
        const counts = { failed: 0, blocked: 0, running: 0, waiting: 0, pending: 0, ok: 0 };
        let repTask = effTasks[start];
        let repRank = 99;
        let hasSel = false;
        for (let j = start; j < end; j += 1) {
          const t = effTasks[j];
          const b = prog ? prog.bucketOf(t) : effectiveTaskBucket(t, Boolean(t.assignee && pendingSet?.has?.(t.assignee)), lineage);
          const norm = counts[b] !== undefined ? b : 'pending';
          counts[norm] += 1;
          if (selName && t.name === selName) { hasSel = true; repTask = t; }
          const r = STEP_PRIORITY.indexOf(norm);
          if (!hasSel && r >= 0 && r < repRank) { repRank = r; repTask = t; }
        }
        let dominant = 'ok';
        for (const p of STEP_PRIORITY) {
          if (counts[p] > 0) { dominant = p; break; }
        }
        groups.push({ repTask, counts, count: end - start, b: dominant, stCls: stepSegClassForBucket(dominant), hasSel });
      }
      const sig = `${swId}|tg|${segCount}|${pct}|${selName}|${style}|${groups.map((g) => `${g.b}:${g.count}:${g.hasSel ? 1 : 0}`).join(',')}`;
      if (sameDomKey?.(bar, 'stepbar', sig)) return;
      bar.className = `board-step-bar style-${style}`;
      bar.dataset.progressStyle = style;
      bar.setAttribute('aria-valuenow', String(pct));
      bar.style.gridTemplateColumns = `repeat(${groups.length}, minmax(0, 1fr))`;
      bar.innerHTML = groups.map((g, idx) => {
        const parts = STEP_PRIORITY.filter((k) => g.counts[k] > 0).map((k) => `${g.counts[k]} ${k}`);
        const tip = `${g.count} steps (${parts.join(', ')}) — click to inspect ${g.repTask.name}`;
        return `<button type="button" class="board-step-seg ${g.stCls}${g.hasSel ? ' is-selected' : ''}" data-step-task="${esc(g.repTask.name)}" title="${esc(tip)}" aria-label="${esc(tip)}">${buildStepBarInnerHtml(g.stCls, style, idx)}</button>`;
      }).join('');
      return;
    }
    const visBuckets = fallbackBuckets.length <= STEP_BAR_CAP ? fallbackBuckets : (() => {
      const out = [];
      for (let i = 0; i < STEP_BAR_CAP; i += 1) {
        const start = Math.floor((i * fallbackBuckets.length) / STEP_BAR_CAP);
        const end = Math.floor(((i + 1) * fallbackBuckets.length) / STEP_BAR_CAP);
        let best = 'ok';
        let bestR = 99;
        for (let j = start; j < end; j += 1) {
          const b = fallbackBuckets[j] || 'pending';
          const r = STEP_PRIORITY.indexOf(b);
          if (r >= 0 && r < bestR) { bestR = r; best = b; }
        }
        out.push(best);
      }
      return out;
    })();
    const sig = `${swId}|fb|${segCount}|${pct}|${style}|${visBuckets.join(',')}`;
    if (sameDomKey?.(bar, 'stepbar', sig)) return;
    bar.className = `board-step-bar style-${style}`;
    bar.dataset.progressStyle = style;
    bar.setAttribute('aria-valuenow', String(pct));
    bar.style.gridTemplateColumns = `repeat(${visBuckets.length}, minmax(0, 1fr))`;
    bar.innerHTML = visBuckets.map((b, idx) => {
      const stCls = stepSegClassForBucket(b);
      return `<span class="board-step-seg ${stCls}">${buildStepBarInnerHtml(stCls, style, idx)}</span>`;
    }).join('');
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
    const rep = v.wsActiveReport || C.resolveActiveWorkspaceReport(sw, v.wsWorkspaces);
    const { total: peerTotal } = C.partitionWorkspacePeers(sw, rep);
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
    if ((!sw && scope !== 'workspace') || !isSubTabVisible('subtab-overview')) {
      if (!sw && scope !== 'workspace') clearGraphModelCache();
      return;
    }
    if (sw) syncGoalCaption(sw);
    N.outcome?.render(sw, v, scope);
    const { tasks, accords, allTasks, allAccords, pendingSet, lineage } = sw
      ? filteredSwarmItems(sw)
      : { tasks: [], accords: [], allTasks: [], allAccords: [], pendingSet: new Set(), lineage: { supersededBy: new Map(), bypassedBy: new Map() } };
    const issueTs = allTasks.filter((t) => ['failed', 'blocked'].includes(
      effectiveTaskBucket(t, Boolean(t.assignee && pendingSet.has(t.assignee)), lineage)
    ));
    const issueAs = allAccords.filter((a) => accordBucket(a) === 'failed');
    const pendingAttns = sw ? (sw.attention || []).filter(isActionableAttn) : [];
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
              C.S.selectedSwarmItem = target;
            }
            const k = `${target.kind}:${target.id}`;
            ensureGraph().focusNode(k);
            ensureGraph().setSelectedKey(k);
            if (!isStoreSubscribed()) {
              C.renderSwarmDetailInspector();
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
        if (lastOverviewViewKind === 'swarm-graph' || graphModelCache) {
          C.swarmGraph?.clearLayers?.();
          C.swarmGraph?.releaseTransient?.();
          N.livingGrid?.releaseNow?.();
          N.gyro?.releaseBuffers?.();
          graphModelCache = null;
        }
        lastOverviewViewKind = 'ws-graph';
        const occ = C.isOverviewOccluded ? C.isOverviewOccluded() : (N.api?.isHostOccluded?.() || N.visibility?.isHostOccluded?.() || N.visibility?.isHidden?.());
        if (!occ) renderWorkspaceGraphCanvas(v);
      } else {
        N.wsGraph?.clear?.(qs('workspace-graph-box'));
        lastOverviewViewKind = 'swarm-graph';
        if (sw) renderSwarmGraph(sw, tasks, accords, pendingSet, immediate || sw.status !== 'active', lineage);
      }
    } else {
      N.wsGraph?.clear?.(qs('workspace-graph-box'));
      if (lastOverviewViewKind === 'swarm-graph' || graphModelCache) {
        C.swarmGraph?.clearLayers?.();
        graphModelCache = null;
      }
      lastOverviewViewKind = 'list';
      if (sw) renderSwarmList(sw);
    }
    const inspPanel = qs('sw-inspector-panel');
    if (v.selectedSwarmItem || (inspPanel && !inspPanel.classList.contains('hidden'))) {
      C.renderSwarmDetailInspector?.();
    }
  }

  function resolveChildSummary(parentSw, childId) {
    if (!childId) return null;
    const v = view();
    if (v.swarmTree) {
      const n = findTreeNode(v.swarmTree, childId);
      if (n?.summary) return n.summary;
    }
    return getSwarmsByIdMap(v.swarms).get(childId) || null;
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
    const bd = Array.isArray(usage?.breakdown) ? usage.breakdown : null;
    if (usage && typeof usage === 'object') {
      const cached = usageIndexCache.get(usage);
      const bdLen = bd ? bd.length : 0;
      if (cached && cached.bdLen === bdLen) return cached.idx;
    }
    const [byMember, bySwarmDirect, bySwarmMember] = [new Map(), new Map(), new Map()];
    const bump = (m, k, v) => m.set(k, (m.get(k) || 0) + v);
    if (bd) {
      for (let i = 0; i < bd.length; i += 1) {
        const row = bd[i];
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
    }
    const idx = { byMember, bySwarmDirect, bySwarmMember };
    if (usage && typeof usage === 'object') {
      usageIndexCache.set(usage, { bdLen: bd ? bd.length : 0, idx });
    }
    return idx;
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

  function putFallbackChildCache(childId, entry) {
    if (!(C.S.childSwarmCache instanceof Map)) C.S.childSwarmCache = new Map();
    C.S.childSwarmCache.delete(childId);
    C.S.childSwarmCache.set(childId, entry);
    while (C.S.childSwarmCache.size > CHILD_CACHE_FALLBACK_MAX) {
      const oldest = C.S.childSwarmCache.keys().next().value;
      if (oldest === undefined) break;
      C.S.childSwarmCache.delete(oldest);
    }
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
    // Keep childSwarmCache immutable mid-render (childFetchInFlight tracks in-flight state until fetch settles).
    const entry = { swarm: prev?.swarm || null, ready: prev?.ready || [], fetchedAt: prev?.fetchedAt || 0, loading: true };
    N.api.fetch(`/api/swarms/${encodeURIComponent(childId)}?view=ui`, { method: 'GET', etag: true }).then((d) => {
      childFetchInFlight.delete(childId);
      const payload = d?._notModified ? (d.data || null) : d;
      const nextEntry = {
        swarm: payload?.swarm || prev?.swarm || null,
        ready: payload?.ready_tasks || prev?.ready || [],
        fetchedAt: Date.now(),
        loading: false,
      };
      if (hasStore()) {
        dispatch(N.actions.childSwarmCached(childId, nextEntry));
      } else {
        putFallbackChildCache(childId, nextEntry);
        if (C.S.activeSwarm && C.S.overviewMode === 'graph') renderSwarmOverview(true);
      }
    }).catch(() => {
      childFetchInFlight.delete(childId);
      const errEntry = { swarm: prev?.swarm || null, ready: prev?.ready || [], fetchedAt: Date.now(), loading: false };
      if (hasStore()) dispatch(N.actions.childSwarmCached(childId, errEntry));
      else putFallbackChildCache(childId, errEntry);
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
      C.S.subSwarmExpanded.set(childId, next);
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
      toggleSet(C.S.foldedDoneExpanded, taskName);
      renderSwarmOverview(true);
    }
  }

  function collectTaskChildSwarmIds(sw, task, parentTreeNode, treeKidsByTask = null) {
    const out = [];
    const seen = new Set();
    const add = (id) => {
      if (id && id !== sw?.swarm_id && !seen.has(id)) {
        seen.add(id);
        out.push(id);
      }
    };
    if (task?.delegated_child_swarm_id) add(task.delegated_child_swarm_id);
    const cids = task?.child_swarm_ids;
    if (Array.isArray(cids)) for (let i = 0; i < cids.length; i += 1) add(cids[i]);
    if (treeKidsByTask && task?.name) {
      const indexed = treeKidsByTask.get(task.name);
      if (indexed) for (let i = 0; i < indexed.length; i += 1) add(indexed[i]);
    } else if (parentTreeNode?.children) {
      for (const ch of parentTreeNode.children) if (ch?.summary?.parent_task_name === task?.name) add(ch.summary.swarm_id);
    }
    return out;
  }

  function computeSubtreeStats(swarmId, treeNode, fallbackSummary, seen = new Set()) {
    const v = view();
    const node = treeNode || (v.swarmTree ? findTreeNode(v.swarmTree, swarmId) : null);
    const sum = node?.summary || fallbackSummary || getSwarmsByIdMap(v.swarms).get(swarmId) || null;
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
    const ownAttn = (sum?.pending_actions || 0) > 0;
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

  function graphTaskTitle(task) {
    // A short sentence describes the work. Keep long instructions in the tooltip.
    const purpose = String(task.purpose || '').slice(0, 64).split(/\r?\n|\.\s/, 1)[0].trim().replace(/\.$/, '');
    if (purpose.length <= 42 && /^[\p{L}\p{N}].*\s\S/u.test(purpose) && !/[<>`]|:\/\//.test(purpose)) return purpose;
    return N.graph?.humanizeTaskTitle?.(task.name) || humanizeTaskTitle(task.name);
  }

  function graphTaskSubtitle(task, state) {
    // Narrow cards truncate from the right. Keep approvals and review states visible.
    return [state, task.assignee && `@${task.assignee}`].filter(Boolean).join(' · ');
  }

  function taskTelemetry(t, swStatus, member) {
    const models = view().models;
    const genNum = t.generation || 1;
    const { modelDisplay, modelBadge, modelTag } = resolveModelTelemetryCached(member, models);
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
            name: ct.name, title: graphTaskTitle(ct), bucket: cb,
            subtitle: (sup || byp) ? stWord : graphTaskSubtitle(ct, stWord),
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
        t.name, t.title, t.subtitle, t.bucket, t.modelBadge?.sig || t.modelTag || '', t.hostTag || '', t.tokenLabel || '',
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

  function computeChildCacheSig(cache) {
    if (!cache || typeof cache !== 'object') return '';
    const isMap = cache instanceof Map;
    if (!isMap && childCacheSigWeak) {
      const hit = childCacheSigWeak.get(cache);
      if (hit !== undefined) return hit;
    }
    const childEntries = isMap
      ? Array.from(cache.entries()).sort((a, b) => a[0].localeCompare(b[0]))
      : Object.entries(cache).sort((a, b) => a[0].localeCompare(b[0]));
    const sig = childEntries.map(([cid, ce]) => {
      const csw = ce?.swarm;
      return `${cid}:${ce?.loading ? 1 : 0}:${csw?.board_seq || 0}:${csw?.updated_at || ''}:${csw?.status || ''}:${Object.keys(csw?.tasks || {}).length}`;
    }).join(',');
    if (!isMap && childCacheSigWeak) childCacheSigWeak.set(cache, sig);
    return sig;
  }

  function applyCachedGraphModel(selKey, immediate, svgMounted) {
    if (graphModelCache.selKey === selKey && graphModelCache.hasUpdated && svgMounted) return;
    graphModelCache.selKey = selKey;
    if (graphModelCache.hasUpdated && svgMounted && typeof ensureGraph().setSelectedKey === 'function') {
      ensureGraph().setSelectedKey(selKey);
      return;
    }
    graphModelCache.hasUpdated = true;
    ensureGraph().update({ ...graphModelCache.model, selectedKey: selKey }, { immediate });
  }

  function renderSwarmGraph(sw, tasks, accords, pendingSet, immediate, lineageArg) {
    ensureUiState();
    const v = view();
    const graphId = `swarm:${sw.swarm_id}`;
    const selKey = v.selectedSwarmItem ? `${v.selectedSwarmItem.kind}:${v.selectedSwarmItem.id}` : null;
    const progressStyle = N.ui?.getProgressStyle?.() || 'breakout';
    const scope = v.graphScope === 'workspace' ? 'workspace' : 'swarm';
    const orientation = ensureGraph()?.getOrientation?.() || N.ui?.getGraphOrientation?.() || 'TD';
    const iconPack = N.ui?.getModelIconPack?.() || 'elements';
    const uiScale = N.ui?.getUIScale?.() || 'auto';
    const boardSeq = sw.board_seq || 0;
    const updatedAt = sw.updated_at || '';
    const status = sw.status || '';
    const title = sw.title || '';
    const goal = sw.goal_purpose || '';
    const readyLen = Array.isArray(v.activeSwarmReady) ? v.activeSwarmReady.length : 0;
    const modelsLen = Array.isArray(v.models) ? v.models.length : 0;
    const treeKeyRaw = v.swarmTreeKey || '';
    const svgEl = qs('swarm-svg');
    const svgMounted = !svgEl || typeof svgEl.children?.length !== 'number' || svgEl.children.length > 0;
    const gc = graphModelCache;
    let usageSig = null;
    let childSig = null;
    let subExpSig = null;
    let foldExpSig = null;
    const getUsageSig = () => (usageSig === null ? (usageSig = usagePayloadSig ? usagePayloadSig(v.swarmUsage) : '') : usageSig);
    const getChildSig = () => (childSig === null ? (childSig = computeChildCacheSig(v.childSwarmCache)) : childSig);
    const getSubExpSig = () => {
      if (subExpSig !== null) return subExpSig;
      const subExpEntries = v.subSwarmExpanded instanceof Map
        ? Array.from(v.subSwarmExpanded.entries()).sort((a, b) => a[0].localeCompare(b[0]))
        : Object.entries(v.subSwarmExpanded || {}).sort((a, b) => a[0].localeCompare(b[0]));
      return (subExpSig = subExpEntries.map(([k, val]) => `${k}=${val ? 1 : 0}`).join(','));
    };
    const getFoldExpSig = () => (foldExpSig === null ? (foldExpSig = C.sortedKeys?.(v.foldedDoneExpanded)?.join(',') || '') : foldExpSig);
    if (
      gc && gc.graphId === graphId
      && gc.swRef === sw && gc.boardSeq === boardSeq && gc.updatedAt === updatedAt
      && gc.status === status && gc.title === title && gc.goal === goal
      && gc.tasksRef === sw.tasks && gc.tasksLen === tasks.length
      && gc.accordsRef === sw.accords && gc.accordsLen === accords.length
      && gc.membersRef === sw.members && gc.attentionRef === sw.attention
      && gc.readyRef === v.activeSwarmReady && gc.readyLen === readyLen
      && gc.progressStyle === progressStyle && gc.scope === scope && gc.orientation === orientation
      && gc.iconPack === iconPack && gc.uiScale === uiScale
      && gc.treeRef === v.swarmTree && gc.treeKeyRaw === treeKeyRaw
      && gc.swarmsRef === v.swarms && gc.modelsRef === v.models && gc.modelsLen === modelsLen
      && (gc.usageRef === v.swarmUsage || getUsageSig() === gc.usageSig)
      && (!(v.childSwarmCache instanceof Map) ? gc.childRef === v.childSwarmCache : getChildSig() === gc.childSig)
      && (!(v.subSwarmExpanded instanceof Map) ? gc.subExpRef === v.subSwarmExpanded : getSubExpSig() === gc.subExpSig)
      && (!(v.foldedDoneExpanded instanceof Set) ? gc.foldExpRef === v.foldedDoneExpanded : getFoldExpSig() === gc.foldExpSig)
    ) {
      applyCachedGraphModel(selKey, immediate, svgMounted);
      return;
    }
    const readyKey = readyLen ? v.activeSwarmReady.join(',') : '';
    const attnKey = (sw.attention || []).filter((a) => a && a.pending).map((a) => `${a.id}:${a.member_name || ''}`).join(',');
    const parentTreeNode = v.swarmTree ? findTreeNode(v.swarmTree, sw.swarm_id) : null;
    const treeChildrenByTask = new Map();
    if (Array.isArray(parentTreeNode?.children)) {
      for (let i = 0; i < parentTreeNode.children.length; i += 1) {
        const ch = parentTreeNode.children[i];
        const ptn = ch?.summary?.parent_task_name;
        const cid = ch?.summary?.swarm_id;
        if (!ptn || !cid) continue;
        let arr = treeChildrenByTask.get(ptn);
        if (!arr) { arr = []; treeChildrenByTask.set(ptn, arr); }
        arr.push(cid);
      }
    }
    const finalChildSig = getChildSig();
    const finalSubExpSig = getSubExpSig();
    const finalFoldExpSig = getFoldExpSig();
    const finalUsageSig = getUsageSig();
    const treeKey = treeKeyRaw || (v.swarmTree ? `${v.swarmTreeRootId || ''}:${(parentTreeNode?.children || []).length}` : '');
    let modelsSig;
    if (modelsSigCache.ref === v.models && modelsSigCache.len === modelsLen) {
      modelsSig = modelsSigCache.sig;
    } else {
      modelsSig = (v.models || []).map((m) => `${m?.model_enum || ''}:${m?.bucket_id || ''}:${m?.label || ''}:${m?.icon || ''}`).join(',');
      modelsSigCache = { ref: v.models, len: modelsLen, sig: modelsSig };
    }
    const liveHash = buildGraphLiveHash(sw, tasks, accords, v.activeSwarmReady);
    const remoteRun = isRemoteSwarm(sw);
    const remoteHost = swarmHostLabel(sw);
    const coordConv = remoteRun ? '' : String(sw.coordinator_conversation_id || '').trim();
    const coordMember = Object.values(sw.members || {}).find((m) => m?.role === 'coordinator') || null;
    const origin = resolveRootOrigin?.(sw, v) || null;
    const coordSig = `${remoteRun ? 1 : 0}:${remoteHost}:${coordConv}:${coordMember?.name || ''}:${coordMember?.state || ''}:${coordMember?.model_enum || ''}:${coordMember?.model_label || ''}:${sw.lineage?.depth || 0}:${sw.lineage?.parent_swarm_id || ''}:${sw.lineage?.root_swarm_id || ''}:${sw.lineage?.parent_member || ''}`;
    const originSig = origin ? `${origin.swarmId}:${origin.convId}:${origin.title}:${origin.status}` : '';
    const graphKey = [
      sw.swarm_id, boardSeq, updatedAt, status, title, goal,
      coordSig, originSig, progressStyle, scope, orientation, iconPack, uiScale,
      finalUsageSig, readyKey, attnKey, treeKey, finalChildSig, finalSubExpSig, finalFoldExpSig, tasks.length, accords.length,
      modelsSig, liveHash,
    ].join('#');
    const cacheMeta = {
      swRef: sw, boardSeq, updatedAt, status, title, goal,
      tasksRef: sw.tasks, tasksLen: tasks.length, accordsRef: sw.accords, accordsLen: accords.length,
      membersRef: sw.members, attentionRef: sw.attention, readyRef: v.activeSwarmReady, readyLen,
      progressStyle, scope, orientation, iconPack, uiScale,
      treeRef: v.swarmTree, treeKeyRaw, swarmsRef: v.swarms, modelsRef: v.models, modelsLen,
      usageRef: v.swarmUsage, usageSig: finalUsageSig,
      childRef: v.childSwarmCache, childSig: finalChildSig,
      subExpRef: v.subSwarmExpanded, subExpSig: finalSubExpSig,
      foldExpRef: v.foldedDoneExpanded, foldExpSig: finalFoldExpSig,
    };
    if (gc && gc.graphKey === graphKey && gc.graphId === graphId) {
      Object.assign(gc, cacheMeta);
      applyCachedGraphModel(selKey, immediate, svgMounted);
      return;
    }

    const [nodes, edges] = [[], []];
    const pushEdge = (from, to, kind, label, isBranchCondition = false) =>
      edges.push({ key: `${from}->${to}:${kind}`, from, to, kind, label, isBranchCondition });
    const lineage = lineageArg || computeSwarmLineage(sw);
    const taskById = new Map();
    for (const t of Object.values(sw.tasks || {})) if (t?.task_id && t?.name) taskById.set(t.task_id, t.name);
    const usageIdx = buildUsageIndex(v.swarmUsage);
    const memberTaskCounts = new Map();
    for (const t of tasks) if (t.assignee) memberTaskCounts.set(t.assignee, (memberTaskCounts.get(t.assignee) || 0) + 1);
    let hasSubSwarmDock = false;
    for (const t of tasks) {
      const { bucket, sup, byp, supTargets, bypTask, bypGate, bypRec, bypSup, isGhost, stWord } = describeTaskLineage(
        t, Boolean(t.assignee && pendingSet.has(t.assignee)), lineage, { readyList: v.activeSwarmReady }
      );
      const tel = taskTelemetry(t, sw.status, t.assignee ? (sw.members?.[t.assignee] || null) : null);
      const genTag = tel.isRetry ? `${tel.genLabel} · ` : '';
      const childIds = collectTaskChildSwarmIds(sw, t, parentTreeNode, treeChildrenByTask);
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
        : graphTaskSubtitle(t, stWord);
      const lineageTip = sup
        ? `\nRecovered by ${sup.name} (${formatStatusLabel(sup.status).toLowerCase()}); not blocking progress.`
          + (t.assignee ? `\nOriginal assignee: @${t.assignee}` : '')
        : (bucket === 'superseded' && supTargets.length)
          ? `\nSuperseded by ${supTargets.join(', ')}; not blocking progress.`
        : bypRec ? `\nReplaced by live recovery lane via ${bypRec}${bypSup ? ` (supersedes ${bypSup})` : ''}.`
        : (bucket === 'bypassed' && (bypGate || bypTask))
          ? `\nBypassed by ${bypGate ? `Accord ${bypGate}` : bypTask}; not blocking progress.`
        : '';
      const nodeConvId = remoteRun ? '' : tel.convId;
      const tooltip = [
        `${t.name} — ${t.assignee ? `@${t.assignee} · ` : ''}${genTag}${stWord}${lineageTip}`,
        telParts.length ? `\n${telParts.join(' · ')}` : '',
        tel.witnessPips.length ? `\nWitnesses: ${tel.witnessPips.map((p) => `@${p.name} (${p.state})`).join(', ')}` : '',
        displayTok > 0 ? `\nTokens: ${tokenLabel}${tokNotes.length ? ` (${tokNotes.join('; ')})` : ''}` : '',
        childIds.length ? `\nChild swarms: ${childIds.length} (click dock below to expand inline)` : '',
        t.purpose ? `\n${trim(t.purpose, 140)}` : '',
        nodeConvId ? '\nDouble-click to open chat' : '',
      ].join('');
      nodes.push({
        key: `task:${t.name}`, kind: 'task', id: t.name, shape: 'rect', dense: true, title: graphTaskTitle(t), subtitle, tooltip, bucket, status: t.status || '', isGhost,
        convId: nodeConvId, modelTag: tel.modelTag, modelBadge: tel.modelBadge, hostTag: tel.hostTag, hostFull: tel.hostFull,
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
    const coordBadge = coordMember ? resolveModelTelemetryCached(coordMember, v.models).modelBadge : null;
    const coordTok = coordMember?.name ? (usageIdx.byMember.get(coordMember.name) || 0) : (usageIdx.byMember.get('coordinator') || 0);
    const coordTokLabel = coordTok > 0 ? formatTokens(coordTok) : '';
    const isChild = (sw.lineage?.depth || 0) > 0 && Boolean(sw.lineage?.parent_swarm_id || sw.lineage?.root_swarm_id);
    const buildOriginNode = () => {
      const canOpenOrigin = !remoteRun && Boolean(origin.convId);
      return {
        key: `origin:${origin.swarmId}`, kind: 'origin', id: origin.swarmId, shape: 'rect', dense: true,
        title: 'Originating', subtitle: trim(origin.title, 28),
        tooltip: canOpenOrigin ? `Open originating conversation\n${origin.title}` : `Originating swarm (read-only)\n${origin.title}`,
        bucket: origin.status === 'completed' ? 'ok' : (origin.status === 'active' ? 'waiting' : 'pending'),
        status: origin.status === 'completed' ? 'accepted' : 'waiting',
        convId: canOpenOrigin ? origin.convId : '', openChatOnSelect: canOpenOrigin, alwaysShowHop: canOpenOrigin, noCluster: true,
        hopLabel: canOpenOrigin ? `Open originating conversation (${origin.title})` : '',
        tokenLabel: 'Root swarm', durationLabel: canOpenOrigin ? 'Open chat' : (remoteHost || 'Read-only'),
      };
    };
    const buildCoordNode = () => {
      const canOpenCoord = !remoteRun && Boolean(coordConv);
      const bucket = sw.status === 'completed' ? 'ok'
        : (sw.status === 'cancelled' || sw.status === 'pruned') ? 'pending'
        : coordMember?.state === 'working' ? 'running' : 'waiting';
      return {
        key: `coordinator:${sw.swarm_id}`, kind: 'coordinator', id: sw.swarm_id, shape: 'rect', dense: true,
        title: 'Coordinator',
        subtitle: isChild && sw.lineage?.parent_member ? `@${sw.lineage.parent_member}` : 'Orchestrator',
        tooltip: [
          canOpenCoord
            ? `Open coordinator conversation${coordMember?.name ? ` (@${coordMember.name})` : ''}`
            : `Coordinator on ${remoteHost || 'remote machine'} (read-only)${coordMember?.name ? ` · @${coordMember.name}` : ''}`,
          sw.title || '',
          sw.goal_purpose ? trim(sw.goal_purpose, 140) : '',
        ].filter(Boolean).join('\n'),
        bucket,
        status: bucket === 'ok' ? 'accepted' : (bucket === 'running' ? 'active' : 'waiting'),
        convId: canOpenCoord ? coordConv : '', openChatOnSelect: canOpenCoord, alwaysShowHop: canOpenCoord, noCluster: true,
        hopLabel: canOpenCoord ? 'Open coordinator conversation' : '',
        modelBadge: coordBadge, modelTag: coordBadge?.text, tokenLabel: coordTokLabel,
        durationLabel: canOpenCoord ? 'Open chat' : (remoteHost || 'Read-only'),
      };
    };
    let anchorKey = '';
    if (nodes.length > 0 && (coordConv || remoteRun)) {
      const nodeKeys = new Set(nodes.map((n) => n.key));
      const hasIncoming = new Set();
      for (const e of edges) {
        if (nodeKeys.has(e.from) && nodeKeys.has(e.to)) hasIncoming.add(e.to);
      }
      const rootTargets = nodes.filter((n) => !hasIncoming.has(n.key));
      const coordNode = buildCoordNode();
      nodes.unshift(coordNode);
      for (const rt of rootTargets) pushEdge(coordNode.key, rt.key, 'dispatch', '');
      anchorKey = coordNode.key;
    } else if (!nodes.length && sw.status === 'active' && !Object.keys(sw.tasks || {}).length && !Object.keys(sw.accords || {}).length) {
      // Use the real goal while planning, without inventing a task or assignment.
      const goalNode = {
        key: `goal:${sw.swarm_id}`, kind: 'goal', id: sw.swarm_id, shape: 'rect', dense: true,
        title: sw.title || sw.goal_purpose || 'New plan', subtitle: 'Waiting for the first step',
        tooltip: [
          coordConv ? 'Open coordinator conversation' : (sw.title || 'Waiting for the first step'),
          sw.goal_purpose ? trim(sw.goal_purpose, 140) : '',
        ].filter(Boolean).join('\n'),
        status: 'pending', bucket: 'pending',
        convId: coordConv, openChatOnSelect: Boolean(coordConv), alwaysShowHop: Boolean(coordConv), noCluster: true,
        hopLabel: coordConv ? 'Open coordinator conversation' : '',
        modelBadge: coordBadge, modelTag: coordBadge?.text, durationLabel: coordConv ? 'Open chat' : (remoteRun ? (remoteHost || 'Read-only') : ''),
      };
      nodes.push(goalNode);
      anchorKey = goalNode.key;
    } else if (!nodes.length && (coordConv || remoteRun)) {
      const coordNode = buildCoordNode();
      nodes.push(coordNode);
      anchorKey = coordNode.key;
    }
    if (anchorKey && origin && (origin.convId || remoteRun)) {
      const originNode = buildOriginNode();
      nodes.unshift(originNode);
      pushEdge(originNode.key, anchorKey, 'origin', '');
    }
    const model = { graphId, nodes, edges, legend, emptyText: 'No steps to display.' };
    graphModelCache = { graphKey, graphId, selKey, hasUpdated: true, model, ...cacheMeta };
    ensureGraph().update({ ...model, selectedKey: selKey }, { immediate });
  }

  function renderSwarmList(sw) {
    ensureUiState();
    const v = view();
    const box = qs('sw-ov-list-view');
    if (!box || !sw) return;
    const { tasks, accords, pendingSet, lineage } = filteredSwarmItems(sw);
    if (!tasks.length && !accords.length) {
      if (!sameDomKey(box, 'ovlist', `${sw.swarm_id}|empty`)) box.innerHTML = emptyHint('No tasks or Accords declared yet.');
      return;
    }
    const sid = sw.swarm_id || '';
    let lim = listViewLimitState.get(sid);
    if (!lim) {
      if (listViewLimitState.size >= 8) listViewLimitState.delete(listViewLimitState.keys().next().value);
      lim = { tasks: LIST_VIEW_CAP, accords: LIST_VIEW_CAP };
      listViewLimitState.set(sid, lim);
    }
    const shownTasks = tasks.length > lim.tasks ? tasks.slice(0, lim.tasks) : tasks;
    const shownAccords = accords.length > lim.accords ? accords.slice(0, lim.accords) : accords;
    const selKey = v.selectedSwarmItem ? `${v.selectedSwarmItem.kind}:${v.selectedSwarmItem.id}` : '';
    const listSig = `${sid}|${sw.board_seq || 0}|${sw.updated_at || ''}|${selKey}|${shownTasks.length}/${tasks.length}|${shownAccords.length}/${accords.length}|`
      + shownTasks.map((t) => `${t.name}:${t.status || ''}:${t.assignee || ''}:${t.generation || 1}:${(t.reviews || []).length}`).join(',') + '|'
      + shownAccords.map((a) => `${a.gate_id}:${a.phase || ''}:${(a.ballots || []).length}`).join(',');
    if (sameDomKey(box, 'ovlist', listSig)) return;
    const listRow = (kind, id, glyph, titleHtml, sub, pillCls, pillTxt, extra = '', pillTitle = '') => {
      const sel = v.selectedSwarmItem?.kind === kind && v.selectedSwarmItem.id === id;
      return flatRow({
        cls: `${sel ? 'selected' : ''}${extra}`.trim(),
        attrs: `role="button" tabindex="0" aria-pressed="${sel}" data-pick-kind="${kind}" data-pick-id="${esc(id)}"`,
        leadHtml: glyph, titleHtml, sub, right: tag('div', 'flat-row-right', pill(pillCls, pillTxt, pillTitle)),
      });
    };
    const remTasks = tasks.length - shownTasks.length;
    const taskHtml = shownTasks.map((t) => {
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
    }).join('') + (remTasks > 0 ? `<button type="button" class="btn-link list-more-inline" data-list-more="tasks">+${remTasks} more</button>` : '');
    const remAccords = accords.length - shownAccords.length;
    const accHtml = shownAccords.map((a) => {
      const [isS, b, win] = [isSealedAccordPrivacy(a.privacy), accordBucket(a), accordWinner(a)];
      const sub = `${win ? `Winner: ${win}` : `${accordVoterCount(a)}/${(a.voters || []).length} voted`}`
        + `${isS ? (win ? ' · Sealed' : ' · Sealed Paillier') : ''}`;
      return listRow('accord', a.gate_id, glyphHtml(glyphIdForBucket(b, { sealed: isS }), toneForBucket(b, { sealed: isS, accord: true }), 13),
        esc(a.gate_id), sub, pillClassForBucket(b, { sealed: isS, accord: true }), formatStatusLabel(a.phase || 'open'));
    }).join('') + (remAccords > 0 ? `<button type="button" class="btn-link list-more-inline" data-list-more="accords">+${remAccords} more</button>` : '');
    box.innerHTML = (tasks.length && accords.length)
      ? `<div class="list-group-label">Tasks</div>${taskHtml}<div class="list-group-label">Accords</div>${accHtml}`
      : taskHtml + accHtml;
    if (boundListViewEls && !boundListViewEls.has(box)) {
      boundListViewEls.add(box);
      box.addEventListener?.('click', (e) => {
        const moreBtn = e?.target?.closest?.('[data-list-more]');
        if (!moreBtn) return;
        const kind = moreBtn.dataset?.listMore || moreBtn.getAttribute?.('data-list-more');
        const curSw = view().activeSwarm || sw;
        const curSid = curSw?.swarm_id || '';
        const entry = listViewLimitState.get(curSid) || { tasks: LIST_VIEW_CAP, accords: LIST_VIEW_CAP };
        if (kind === 'tasks') entry.tasks += LIST_VIEW_STEP;
        else if (kind === 'accords') entry.accords += LIST_VIEW_STEP;
        listViewLimitState.set(curSid, entry);
        if (curSw) renderSwarmList(curSw);
      });
    }
    bindActivatedRows(box, 'data-pick-kind', (row) => {
      const nextSel = { kind: row.dataset.pickKind, id: row.dataset.pickId };
      if (hasStore()) {
        dispatch(N.actions.itemSelected(nextSel));
      } else {
        C.S.selectedSwarmItem = nextSel;
      }
      if (!isStoreSubscribed()) {
        renderSwarmList(sw);
        C.renderSwarmDetailInspector();
      }
    });
  }


  Object.assign(C, {
    clearGraphModelCache, filteredSwarmItems, humanizeTaskTitle, swarmProgressRingHtml, stripeClassForBucket, hMetricsHtml, shortHexEdge, memberModelBadgeHtml, stepSegClassForBucket, buildStepBarInnerHtml, setWsGraphFocus, setWsGraphLayout, openWorkspaceGraph, refreshWorkspaceGraph, scheduleWorkspaceGraphRefresh, setGraphScope, syncOverviewBoardControls, renderSwarmStepBar, renderBoardHeaderBar, renderSwarmOverview, resolveChildSummary, formatSubSwarmBadge, buildUsageIndex, toggleSubSwarmDock, toggleFoldedDoneDock, validTimestamp, compactHostTag, isReviewDissent, taskDurationLabel, taskTelemetry, renderSwarmList,
  });
})(window);
