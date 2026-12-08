(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const {
    qs, trim, esc, sentenceCase, formatStatusLabel, formatActionLabel,
    formatShortTime, formatDateTime, elapsedBetween, formatTokens, shortModelLabel,
    formatModelMetaCompact, formatModelOptionLabel, formatModelTooltip,
    resolveModelMeta, shortWorkspaceName, redactPaths, highlightMentions,
    hasBlockingDissent, taskBucket, accordBucket, glyphIdForBucket,
    toneForBucket, pillClassForBucket, glyphHtml, renderTokenPopover,
  } = N.fmt;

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

  function ensureUiState() {
    const st = N.state;
    if (!(st.subSwarmExpanded instanceof Map)) st.subSwarmExpanded = new Map();
    if (!(st.foldedDoneExpanded instanceof Set)) st.foldedDoneExpanded = new Set();
    if (!(st.childSwarmCache instanceof Map)) st.childSwarmCache = new Map();
    if (!(st.lastBranchExpanded instanceof Map)) st.lastBranchExpanded = new Map();
    if (!Array.isArray(st.wsWorkspaces)) st.wsWorkspaces = [];
    if (st.wsActiveReport === undefined) st.wsActiveReport = null;
    if (st.wsPeersOpen === undefined) st.wsPeersOpen = false;
    if (st.wsPeersAt === undefined) st.wsPeersAt = 0;
    if (st.wsPeersRenderSig === undefined) st.wsPeersRenderSig = '';
    if (st.wsPeersTargetSig === undefined) st.wsPeersTargetSig = '';
    if (!Array.isArray(st.wsEvents)) st.wsEvents = [];
    if (st.wsEventsWsKey === undefined) st.wsEventsWsKey = '';
    if (st.wsEventsHeadSeq === undefined) st.wsEventsHeadSeq = 0;
    if (st.wsEventsLoaded === undefined) st.wsEventsLoaded = false;
  }

  function selectSwarm(swarmId) {
    if (!swarmId) return;
    ensureUiState();
    N.state.selectedSwarmId = swarmId;
    N.state.autoFollowConv = false;
    N.state.selectedSwarmItem = null;
    N.state.proofReport = null;
    N.state.proofSwarmId = null;
    N.state.proofHasRaw = false;
    N.state.swarmDetailsOpen = false;
    N.state.wsPeersOpen = false;
    N.state.wsPeersAt = 0;
    N.state.wsPeersRenderSig = '';
    N.state.swarmUsage = null;
    N.state.swarmUsageKey = '';
    N.state.subSwarmExpanded.clear();
    N.state.foldedDoneExpanded.clear();
    N.state.lastBranchExpanded.clear();
    renderTokenPopover(qs('btn-sw-tokens'), qs('sw-tokens-popover'), null, 'Agent');
    qs('swarm-details-drawer')?.classList.add('hidden');
    qs('swarm-peers-drawer')?.classList.add('hidden');
    qs('btn-swarm-peers')?.setAttribute('aria-expanded', 'false');
    const picked = N.state.swarms.find((s) => s.swarm_id === swarmId);
    const pendingTitle = picked?.title || swarmId;
    const plainTitle = qs('swarm-title');
    const switchBtn = qs('btn-swarm-switcher');
    const switchTxt = qs('swarm-switcher-text');
    if (plainTitle && switchBtn && switchTxt) {
      plainTitle.textContent = `${pendingTitle} · Switching…`;
      switchTxt.textContent = `${pendingTitle} · Switching…`;
      switchBtn.setAttribute('aria-busy', 'true');
    }
    const canRefollowNow = Boolean(N.state.chatSwarmId && swarmId !== N.state.chatSwarmId);
    qs('swarm-detached-bar')?.classList.toggle('hidden', !canRefollowNow);
    N.ui.closeAllPopovers();
    refreshSwarmView({ abortInFlight: true, priority: 'high', fastSwitch: true });
  }

  function ensureGraph() {
    if (swarmGraph) return swarmGraph;
    swarmGraph = N.graph.createGraphController({
      svg: qs('swarm-svg'),
      viewport: qs('swarm-graph-box'),
      emptyEl: qs('swarm-graph-empty'),
      controlsEl: qs('swarm-graph-controls'),
      legendEl: qs('swarm-graph-legend-popover'),
      prefix: 'sw',
      onSelect: (node) => {
        N.state.selectedSwarmItem = { kind: node.kind, id: node.id };
        swarmGraph.setSelectedKey(node.key);
        renderSwarmDetailInspector();
        renderSwarmList(N.state.activeSwarm);
        requestAnimationFrame(() => swarmGraph.resize());
      },
      onOpenChat: (convId) => N.api.openConversation(convId),
      onOpenSubSwarm: (childId) => selectSwarm(childId),
      onToggleSubSwarm: (childId) => toggleSubSwarmDock(childId),
      onToggleFoldedDone: (taskName) => toggleFoldedDoneDock(taskName),
    });
    return swarmGraph;
  }

  function accordVoterCount(a) {
    return new Set((a?.ballots || []).map((b) => b.voter).filter(Boolean)).size;
  }

  function accordWinner(a) {
    return a?.outcome?.winning_option_id || a?.gate_resolution?.winning_option_id || '';
  }

  function accordOutcomeHash(a) {
    return a?.gate_resolution?.outcome_hash || a?.head || '';
  }

  function taskUpstreamDeps(t) {
    const out = [];
    const seen = new Set();
    for (const d of (t?.pending_deps || [])) {
      if (d?.task_name && !seen.has(d.task_name)) {
        seen.add(d.task_name);
        out.push({ name: d.task_name, outcome: d.outcome || '' });
      }
    }
    for (const d of (t?.pinned_deps || [])) {
      const n = d?.Input || d?.input;
      if (n && !seen.has(n)) {
        seen.add(n);
        out.push({ name: n, outcome: d?.Outcome || d?.outcome || '' });
      }
    }
    return out;
  }

  function pendingMembersSet(sw) {
    const set = new Set();
    for (const a of (sw?.attention || [])) {
      if (a.pending && a.member_name) set.add(a.member_name);
    }
    return set;
  }

  function emitSwarmMilestones(sw) {
    if (!sw) {
      milestoneSwarmId = '';
      seenTaskBuckets.clear();
      seenAccordPhases.clear();
      seenPendingAttn.clear();
      seenSwarmStatus = '';
      return;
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
      if (!seed && !seenPendingAttn.has(a.id)) {
        N.ui.announceMilestone(`Action needed for @${a.member_name || 'worker'}`);
      }
      seenPendingAttn.add(a.id);
    }
    for (const id of Array.from(seenPendingAttn)) {
      if (!(sw.attention || []).some((a) => a.pending && a.id === id)) {
        seenPendingAttn.delete(id);
      }
    }

    for (const name of (sw.task_order || [])) {
      const t = sw.tasks?.[name];
      if (!t) continue;
      const b = taskBucket(t, Boolean(t.assignee && pendingSet.has(t.assignee)));
      const prev = seenTaskBuckets.get(name);
      if (!seed && prev && prev !== b) {
        if (b === 'failed') {
          N.ui.announceMilestone(hasBlockingDissent(t) ? `Witness dissent on ${name}` : `Task ${name} ${formatStatusLabel(t.status).toLowerCase()}`);
        } else if (b === 'blocked') {
          N.ui.announceMilestone(`Task ${name} blocked`);
        } else if (b === 'ok') {
          N.ui.announceMilestone(`Task ${name} accepted`);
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
    if (!qs('tab-swarm')?.classList.contains('active')) return;
    const sw = N.state.activeSwarm;
    if (!sw) {
      N.api.setTabTitle('Nectere');
      return;
    }
    const pendingAttns = (sw.attention || []).filter((a) => a.pending).length;
    if (pendingAttns > 0) {
      N.api.setTabTitle(`Nectere · ${pendingAttns} blocked`);
      return;
    }
    const pendingSet = pendingMembersSet(sw);
    const tasks = (sw.task_order || []).map((n) => sw.tasks?.[n]).filter(Boolean);
    const accords = (sw.accord_order || []).map((id) => sw.accords?.[id]).filter(Boolean);
    const issueCount = tasks.filter((t) => ['failed', 'blocked'].includes(taskBucket(t, Boolean(t.assignee && pendingSet.has(t.assignee))))).length +
      accords.filter((a) => accordBucket(a) === 'failed').length;
    if (issueCount > 0) {
      N.api.setTabTitle(`Nectere · ${issueCount} issue${issueCount === 1 ? '' : 's'}`);
      return;
    }
    if (sw.status === 'completed') {
      N.api.setTabTitle(`Nectere · ${trim(sw.title || 'Swarm', 18)} (done)`);
      return;
    }
    if (sw.status === 'cancelled') {
      N.api.setTabTitle(`Nectere · ${trim(sw.title || 'Swarm', 18)} (cancelled)`);
      return;
    }
    const done = tasks.filter((t) => t.status === 'accepted').length;
    if (tasks.length) {
      N.api.setTabTitle(`Nectere · ${done}/${tasks.length} active`);
      return;
    }
    N.api.setTabTitle(`Nectere · ${trim(sw.title || 'Swarm', 22)}`);
  }

  async function refreshSwarmUsage(force = false) {
    const sw = N.state.activeSwarm;
    const btn = qs('btn-sw-tokens');
    const pop = qs('sw-tokens-popover');
    if (!sw) {
      N.state.swarmUsage = null;
      N.state.swarmUsageKey = '';
      renderTokenPopover(btn, pop, null, 'Agent');
      return;
    }
    const key = `${sw.swarm_id}:${sw.status}`;
    const ttl = sw.status !== 'active' ? 600_000 : 6_000;
    if (!force && N.state.swarmUsageKey === key && (Date.now() - N.state.swarmUsageAt) < ttl) {
      return;
    }
    N.state.swarmUsageKey = key;
    N.state.swarmUsageAt = Date.now();
    try {
      const rep = await N.api.fetch(`/api/swarms/${encodeURIComponent(sw.swarm_id)}/usage`, { method: 'GET' });
      if (N.state.activeSwarm?.swarm_id === sw.swarm_id) {
        N.state.swarmUsage = rep;
        renderTokenPopover(btn, pop, rep, 'Agent');
        if (N.state.overviewMode === 'graph') {
          N.state.lastSwarmRenderSig = '';
          renderSwarmOverview(true);
        }
      }
    } catch (_) {}
  }

  async function refreshSwarmView(opts = {}) {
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
    const fetchOpts = {
      method: 'GET',
      ...(ac ? { signal: ac.signal } : {}),
      ...(opts.priority ? { priority: opts.priority } : {}),
    };
    try {
      const skipSwarmsList = Boolean(
        opts.fastSwitch && N.state.swarmsLoaded && (Date.now() - N.state.lastSyncAt) < 5000
      );
      if (!skipSwarmsList) {
        const listResp = await N.api.fetch('/api/swarms', fetchOpts);
        if (seq !== refreshSeq) return;
        N.state.swarms = listResp.swarms || [];
        N.state.swarmsLoaded = true;
        N.state.lastSyncAt = Date.now();
        N.state.consecutiveErrors = 0;
        N.ui.setOutage('');
      }

      const convId = N.api.currentConvId();
      let matchedConv = false;
      if (!convId) {
        N.state.chatSwarmId = null;
      } else {
        const skipConvCheck = !N.state.autoFollowConv && (
          opts.fastSwitch || (lastConvCheckAt > 0 && (Date.now() - lastConvCheckAt) < 15000)
        );
        if (!skipConvCheck) {
          try {
            const byConv = await N.api.fetch(`/api/conversations/${encodeURIComponent(convId)}/swarm`, fetchOpts);
            if (seq !== refreshSeq) return;
            lastConvCheckAt = Date.now();
            if (byConv?.swarm?.swarm_id) {
              N.state.chatSwarmId = byConv.swarm.swarm_id;
              if (N.state.autoFollowConv) {
                N.state.selectedSwarmId = byConv.swarm.swarm_id;
                N.state.activeSwarm = byConv.swarm;
                N.state.activeSwarmReady = byConv.ready_tasks || [];
                N.state.lastSyncAt = Date.now();
                N.state.consecutiveErrors = 0;
                N.ui.setOutage('');
                matchedConv = true;
              }
            } else {
              N.state.chatSwarmId = null;
            }
          } catch (err) {
            if (seq !== refreshSeq || err?.name === 'AbortError') return;
            if (err.status === 401) throw err;
            if (err.status === 404) {
              N.state.chatSwarmId = null;
              lastConvCheckAt = Date.now();
            }
          }
        }
      }

      if (!matchedConv) {
        if (!N.state.selectedSwarmId && N.state.swarms.length) {
          const activeOne = N.state.swarms.find((s) => s.status === 'active');
          N.state.selectedSwarmId = (activeOne || N.state.swarms[0]).swarm_id;
        }
        const targetSwarmId = N.state.selectedSwarmId;
        if (targetSwarmId) {
          const d = await N.api.fetch(`/api/swarms/${encodeURIComponent(targetSwarmId)}`, fetchOpts);
          if (seq !== refreshSeq) return;
          N.state.activeSwarm = d.swarm;
          N.state.activeSwarmReady = d.ready_tasks || [];
          N.state.lastSyncAt = Date.now();
          N.state.consecutiveErrors = 0;
          N.ui.setOutage('');
        } else {
          N.state.activeSwarm = null;
          N.state.activeSwarmReady = [];
        }
      }

      if (seq !== refreshSeq) return;
      const canRefollow = Boolean(
        N.state.chatSwarmId && (!N.state.autoFollowConv || N.state.selectedSwarmId !== N.state.chatSwarmId)
      );
      qs('swarm-detached-bar')?.classList.toggle('hidden', !canRefollow);

      const activeSwarm = N.state.activeSwarm;
      if (activeSwarm) {
        const sid = activeSwarm.swarm_id;
        if (N.state.boardSwarmId !== sid) {
          const bResp = await N.api.fetch(`/api/swarms/${encodeURIComponent(sid)}/board?tail=true&limit=400`, fetchOpts);
          if (seq !== refreshSeq) return;
          const entries = bResp.entries || [];
          N.state.boardSwarmId = sid;
          N.state.boardEntries = entries;
          N.state.boardHeadSeq = bResp.head_seq || (entries.length ? entries[entries.length - 1].seq : 0);
          N.state.boardShowAll = false;
          N.state.boardAutoScroll = true;
          N.state.boardRenderedKey = '';
          N.state.boardRenderedSeq = 0;
          N.state.boardDatalistSig = '';
          N.state.expandedMembers.clear();
          N.state.expandedProofs.clear();
          N.state.goalExpanded = false;
          N.state.lastSwarmRenderSig = '';
          N.state.lastMembersRenderSig = '';
          N.state.lastBlockerSig = '';
        } else if ((activeSwarm.board_seq || 0) > N.state.boardHeadSeq) {
          const bResp = await N.api.fetch(`/api/swarms/${encodeURIComponent(sid)}/board?since=${N.state.boardHeadSeq}&limit=1000`, fetchOpts);
          if (seq !== refreshSeq) return;
          const delta = bResp.entries || [];
          if (delta.length) {
            const seen = new Set(N.state.boardEntries.map((e) => e.seq));
            for (const e of delta) {
              if (!seen.has(e.seq)) N.state.boardEntries.push(e);
            }
            if (N.state.boardEntries.length > 2000) {
              N.state.boardEntries = N.state.boardEntries.slice(-2000);
              N.state.boardRenderedKey = '';
            }
          }
          N.state.boardHeadSeq = Math.max(N.state.boardHeadSeq, bResp.head_seq || 0);
        }
      } else {
        if (seq !== refreshSeq) return;
        N.state.boardSwarmId = null;
        N.state.boardEntries = [];
        N.state.boardHeadSeq = 0;
      }

      if (seq !== refreshSeq) return;
      emitSwarmMilestones(N.state.activeSwarm);
      updateSwarmTabTitle();
      N.ui.updateFreshnessUI();
      renderSwarm(false);
      refreshWorkspacePeers(false);
    } catch (err) {
      if (seq !== refreshSeq || err?.name === 'AbortError') return;
      N.state.consecutiveErrors += 1;
      N.ui.updateFreshnessUI();
      if (err.status !== 401 && N.state.consecutiveErrors >= 2) {
        N.ui.setOutage(N.state.activeSwarm
          ? 'Reconnecting to sidecar — showing last-known swarm state.'
          : 'Unable to reach the Nectere sidecar. Check that the plugin is running.');
      }
      if (!N.state.swarmsLoaded) {
        N.state.swarmsLoaded = true;
        renderSwarm(true);
      }
    } finally {
      if (refreshAbort === ac) {
        refreshAbort = null;
      }
      if (seq === refreshSeq) {
        qs('btn-swarm-switcher')?.removeAttribute('aria-busy');
        refreshInFlight = false;
        const shouldFollowUp = refreshPending && !document.hidden;
        refreshPending = false;
        if (shouldFollowUp) {
          setTimeout(() => refreshSwarmView({ background: true }), 60);
        }
      }
    }
  }

  function renderSwarmSwitcherList() {
    const list = qs('swarm-switcher-list');
    if (!list) return;
    if (!N.state.swarms.length) {
      list.innerHTML = '<p class="empty-hint" style="padding:8px;">No swarms yet.</p>';
      return;
    }
    const active = N.state.swarms.filter((s) => s.status === 'active');
    const recent = N.state.swarms.filter((s) => s.status !== 'active');

    const renderGroup = (label, items) => {
      if (!items.length) return '';
      return `<div class="list-group-label" style="padding-left:8px;">${esc(label)}</div>` + items.map((sw) => {
        const isCurrent = sw.swarm_id === N.state.selectedSwarmId;
        const tCount = sw.task_count ?? (sw.task_order || []).length;
        const mCount = sw.member_count ?? Object.keys(sw.members || {}).length;
        const bucket = sw.status === 'completed' ? 'ok' : sw.status === 'cancelled' ? 'cancelled' : 'running';
        return `
          <div class="run-picker-item${isCurrent ? ' active' : ''}" role="button" tabindex="0" data-switch-swarm="${esc(sw.swarm_id)}">
            <div class="flat-row-lead">
              ${glyphHtml(glyphIdForBucket(bucket), toneForBucket(bucket), 12)}
              <div class="flat-row-main">
                <div class="flat-row-title">${esc(sw.title || sw.swarm_id)}</div>
                <div class="flat-row-sub tnum">${tCount} task${tCount === 1 ? '' : 's'} · ${mCount} member${mCount === 1 ? '' : 's'}</div>
              </div>
            </div>
            <span class="pill ${pillClassForBucket(bucket)}">${esc(formatStatusLabel(sw.status || 'active'))}</span>
          </div>
        `;
      }).join('');
    };

    list.innerHTML = (active.length && recent.length)
      ? renderGroup('Active', active) + renderGroup('Recent', recent)
      : renderGroup(active.length ? 'Active' : 'Recent', N.state.swarms);

    list.querySelectorAll('[data-switch-swarm]').forEach((row) => {
      const pick = () => selectSwarm(row.dataset.switchSwarm);
      row.addEventListener('click', pick);
      row.addEventListener('keydown', (e) => {
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault();
          pick();
        }
      });
    });
  }

  function renderSwarmDetailsDrawer() {
    const drawer = qs('swarm-details-drawer');
    const sw = N.state.activeSwarm;
    if (!drawer) return;
    if (!N.state.swarmDetailsOpen || !sw) {
      drawer.classList.add('hidden');
      return;
    }
    drawer.classList.remove('hidden');
    const wsShort = shortWorkspaceName((sw.workspace_uris || [])[0] || N.state.workspaceUris[0]);
    const strategy = sw.default_witness_strategy
      ? `${sw.default_witness_strategy}${sw.default_witness_count ? ` ×${sw.default_witness_count}` : ''}`
      : 'manual';
    const rows = [
      ['Status', formatStatusLabel(sw.status || 'active'), false],
      ['Policy', sw.permission_policy || 'yolo', true],
      ['Witnesses', strategy, true],
      ['Created', formatDateTime(sw.created_at), false],
      ['Goal ID', sw.nexum_goal_id || '—', true],
      ['Plan head', sw.nexum_plan_head || '—', true],
      ['Swarm ID', sw.swarm_id, true],
      ['Workspace', wsShort, true],
    ];
    drawer.innerHTML = `
      <div class="inspector-head" style="margin-bottom:8px;">
        <span class="inspector-title">Swarm details</span>
        <button id="btn-close-swarm-details" type="button" class="btn-ghost btn-icon" aria-label="Close swarm details">✕</button>
      </div>
      <div class="kv-grid" style="margin-bottom:0;">
        ${rows.map(([k, v, mono]) => `<div class="kv-k">${esc(k)}</div><div class="kv-v${mono ? ' mono' : ' tnum'}">${esc(v)}</div>`).join('')}
      </div>
    `;
    qs('btn-close-swarm-details')?.addEventListener('click', () => {
      N.state.swarmDetailsOpen = false;
      drawer.classList.add('hidden');
    });
  }

  function renderSwarm(force = true) {
    const loaded = N.state.swarmsLoaded;
    const sw = N.state.activeSwarm;
    const has = Boolean(sw);

    qs('swarm-loading')?.classList.toggle('hidden', loaded);
    qs('swarm-empty')?.classList.toggle('hidden', !loaded || has);
    qs('swarm-workspace')?.classList.toggle('hidden', !loaded || !has);
    qs('swarm-hero-header')?.classList.toggle('hidden', !loaded || !has);

    if (!loaded || !has) {
      qs('swarm-blockers')?.classList.add('hidden');
      qs('swarm-details-drawer')?.classList.add('hidden');
      hideWorkspacePeersUI();
      N.ui.syncSheetBodyPadding();
      return;
    }

    const titleText = sw.title || sw.swarm_id;
    const multi = N.state.swarms.length > 1;
    const plainTitle = qs('swarm-title');
    const switchBtn = qs('btn-swarm-switcher');
    const switchTxt = qs('swarm-switcher-text');
    if (plainTitle && switchBtn && switchTxt) {
      plainTitle.textContent = titleText;
      plainTitle.title = titleText;
      switchTxt.textContent = titleText;
      switchBtn.title = `${titleText} — click to switch swarm`;
      switchBtn.removeAttribute('aria-busy');
      plainTitle.classList.toggle('hidden', multi);
      switchBtn.classList.toggle('hidden', !multi);
    }

    const workingCount = Object.values(sw.members || {}).filter((m) => m.state === 'working').length;
    const pendingAttns = (sw.attention || []).filter((a) => a.pending).length;
    const headerBucket = sw.status === 'completed'
      ? 'ok'
      : sw.status === 'cancelled'
        ? 'cancelled'
        : pendingAttns > 0
          ? 'blocked'
          : workingCount > 0 ? 'running' : 'waiting';
    const glyphSlot = qs('swarm-status-glyph');
    if (glyphSlot) {
      glyphSlot.innerHTML = glyphHtml(glyphIdForBucket(headerBucket), toneForBucket(headerBucket), 14);
    }

    qs('menu-swarm-finish')?.classList.toggle('hidden', sw.status !== 'active');
    const coordConv = sw.coordinator_conversation_id;
    const alreadyInCoord = Boolean(N.api.isAuxView && coordConv && coordConv === N.api.currentConvId());
    qs('btn-swarm-peek-coord')?.classList.toggle('hidden', !coordConv || alreadyInCoord);
    renderWorkspacePeersChip();

    renderSwarmBlockers(sw);

    const sig = [
      sw.swarm_id,
      sw.updated_at || '',
      sw.board_seq || 0,
      N.state.boardEntries.length,
      N.state.activeSwarmReady.length,
      sw.status,
      N.state.overviewMode,
      N.state.overviewScope,
      N.state.selectedSwarmItem ? `${N.state.selectedSwarmItem.kind}:${N.state.selectedSwarmItem.id}` : '',
      N.state.proofReport?.verified_at_utc || '',
    ].join('|');

    if (!force && sig === N.state.lastSwarmRenderSig) return;
    N.state.lastSwarmRenderSig = sig;

    const boardBadge = qs('subtab-board-badge');
    const memBadge = qs('subtab-members-badge');
    if (boardBadge) boardBadge.textContent = String(sw.board_seq || N.state.boardEntries.length);
    if (memBadge) memBadge.textContent = String(Object.keys(sw.members || {}).length);

    if (N.state.swarmDetailsOpen) renderSwarmDetailsDrawer();
    renderSwarmOverview(force);
    renderSwarmBoard();
    renderSwarmMembers();
    renderSwarmProofs();
    refreshSwarmUsage(false);
  }

  function normalizeQuestionEntries(rawList) {
    return rawList
      .filter((q) => q && typeof q === 'object')
      .map((q) => {
        const opts = Array.isArray(q.options)
          ? q.options.map((o, idx) => {
            if (typeof o === 'string') return { id: o || `opt_${idx}`, text: o || `Option ${idx + 1}` };
            const text = String(o?.text || o?.label || o?.id || `Option ${idx + 1}`).trim();
            const id = String(o?.id || text || `opt_${idx}`).trim();
            return { id, text };
          })
          : [];
        return {
          question: String(q.question || '').trim() || 'Provide a response',
          isMultiSelect: Boolean(q.isMultiSelect || q.is_multi_select),
          options: opts,
        };
      });
  }

  function parseAttentionQuestions(ev) {
    if (Array.isArray(ev?.questions) && ev.questions.length) {
      const parsed = normalizeQuestionEntries(ev.questions);
      if (parsed.length) return parsed;
    }
    const raw = String(ev?.detail || '').trim();
    if (raw.startsWith('[')) {
      try {
        const arr = JSON.parse(raw);
        if (Array.isArray(arr) && arr.length) {
          const parsed = normalizeQuestionEntries(arr);
          if (parsed.length) return parsed;
        }
      } catch (_) {}
    }
    return [{
      question: raw ? redactPaths(raw) : redactPaths(ev?.summary || 'Provide a response'),
      isMultiSelect: false,
      options: [],
    }];
  }

  function ensureQuestionDraft(eventId, count) {
    const existing = N.state.attentionDrafts[eventId];
    if (existing && typeof existing === 'object' && Array.isArray(existing.answers) && existing.answers.length === count) {
      existing.step = Math.max(0, Math.min(count - 1, existing.step || 0));
      return existing;
    }
    const fresh = {
      step: 0,
      error: '',
      answers: Array.from({ length: count }, () => ({
        selected: [],
        otherChecked: false,
        writeIn: '',
        skipped: false,
      })),
    };
    N.state.attentionDrafts[eventId] = fresh;
    return fresh;
  }

  function isQuestionAnswered(ans) {
    return Boolean(ans && (ans.skipped || ans.selected.length > 0 || (ans.writeIn || '').trim().length > 0));
  }

  function buildQuestionCardInner(ev, qsList, draft) {
    const total = qsList.length;
    const step = draft.step;
    const q = qsList[step];
    const ans = draft.answers[step];
    const isMulti = q.isMultiSelect;
    const hasOptions = q.options.length > 0;
    const member = ev.member_name || 'worker';
    const pagerHtml = total > 1 ? `
      <div class="q-pager-meta tnum">
        <div class="q-dots" role="tablist" aria-label="Questions">
          ${qsList.map((_, i) => {
            const a = draft.answers[i];
            const cls = i === step ? 'is-current' : a.skipped ? 'is-skipped' : isQuestionAnswered(a) ? 'is-answered' : '';
            const stateWord = a.skipped ? 'skipped' : isQuestionAnswered(a) ? 'answered' : 'unanswered';
            return `<button type="button" class="q-dot ${cls}" data-q-step="${i}" aria-label="Question ${i + 1} of ${total} (${stateWord})" aria-current="${i === step ? 'step' : 'false'}"><span class="q-dot-pip" aria-hidden="true"></span></button>`;
          }).join('')}
        </div>
        <span>${step + 1} of ${total}</span>
      </div>
    ` : '';

    const indMark = (selected) => {
      if (!selected) return '';
      return isMulti ? glyphHtml('g-ok', '', 10) : '<span class="q-ind-mark" aria-hidden="true"></span>';
    };
    const roleGroup = isMulti ? 'group' : 'radiogroup';
    const roleItem = isMulti ? 'checkbox' : 'radio';
    const indKind = isMulti ? 'check' : 'radio';

    let bodyHtml;
    if (hasOptions) {
      const otherNum = q.options.length + 1;
      const presetHtml = q.options.map((opt, idx) => {
        const selected = ans.selected.includes(opt.id);
        return `
          <div class="q-opt-wrap">
            <button type="button" class="q-opt${selected ? ' is-selected' : ''}" role="${roleItem}" aria-checked="${selected}" data-q-opt="${esc(opt.id)}">
              <span class="q-indicator ${indKind}" aria-hidden="true">${indMark(selected)}</span>
              <span class="q-num tnum">${idx + 1}</span>
              <span class="q-opt-text">${esc(redactPaths(opt.text))}</span>
            </button>
          </div>
        `;
      }).join('');
      const otherSelected = Boolean(ans.otherChecked);
      const otherHtml = `
        <div class="q-opt-wrap">
          <button type="button" class="q-opt${otherSelected ? ' is-selected' : ''}" role="${roleItem}" aria-checked="${otherSelected}" data-q-other="1">
            <span class="q-indicator ${indKind}" aria-hidden="true">${indMark(otherSelected)}</span>
            <span class="q-num tnum">${otherNum}</span>
            <span class="q-opt-text">Other</span>
          </button>
          ${otherSelected ? `
            <div class="q-other-box">
              <input type="text" class="q-other-input" data-attn-input="${esc(ev.id)}:${step}" aria-label="Custom response for question ${step + 1}" placeholder="Type your response…" value="${esc(ans.writeIn)}">
            </div>
          ` : ''}
        </div>
      `;
      bodyHtml = `
        <div class="q-list" role="${roleGroup}" aria-label="${esc(q.question)}">
          ${presetHtml}
          ${otherHtml}
        </div>
      `;
    } else {
      bodyHtml = `
        <input type="text" class="q-free-input" data-attn-input="${esc(ev.id)}:${step}" aria-label="${esc(q.question)}" placeholder="Reply to @${esc(member)}…" value="${esc(ans.writeIn)}">
      `;
    }

    const isLast = step === total - 1;
    const submitLabel = total > 1 ? 'Submit answers' : 'Send answer';
    return `
      <div class="blocker-head">
        <span class="blocker-head-main">
          ${glyphHtml('g-warn', 'tone-warn', 14)}
          <span>@${esc(member)} needs ${total > 1 ? 'input' : 'an answer'}</span>
        </span>
        ${pagerHtml}
      </div>
      <fieldset class="q-fieldset">
        <legend class="q-prompt">${esc(redactPaths(q.question))}</legend>
        ${hasOptions && isMulti ? '<span class="q-hint">Select all that apply</span>' : ''}
        ${ans.skipped ? '<span class="q-hint">Marked skipped</span>' : ''}
        ${bodyHtml}
      </fieldset>
      <div class="blocker-validation${draft.error ? '' : ' hidden'}" data-attn-err="${esc(ev.id)}" role="alert">${esc(draft.error || '')}</div>
      <div class="q-foot">
        <button type="button" class="btn-ghost btn-sm" data-q-skip="1">Skip</button>
        <div class="q-foot-nav">
          ${total > 1 && step > 0 ? '<button type="button" class="btn-secondary btn-sm" data-q-prev="1">← Back</button>' : ''}
          ${isLast
            ? `<button type="button" class="btn-primary btn-sm" data-q-submit="1">${submitLabel}</button>`
            : '<button type="button" class="btn-primary btn-sm" data-q-next="1">Next →</button>'}
        </div>
      </div>
    `;
  }

  function mountQuestionCard(card, ev, focusSelector = '') {
    const qsList = parseAttentionQuestions(ev);
    const draft = ensureQuestionDraft(ev.id, qsList.length);
    card.innerHTML = buildQuestionCardInner(ev, qsList, draft);

    const step = draft.step;
    const q = qsList[step];
    const ans = draft.answers[step];

    card.querySelectorAll('[data-q-step]').forEach((btn) => {
      btn.addEventListener('click', () => {
        draft.step = Number(btn.dataset.qStep);
        draft.error = '';
        mountQuestionCard(card, ev);
      });
    });

    card.querySelectorAll('[data-q-opt]').forEach((btn) => {
      btn.addEventListener('click', () => {
        const optId = btn.dataset.qOpt;
        if (q.isMultiSelect) {
          const idx = ans.selected.indexOf(optId);
          if (idx >= 0) ans.selected.splice(idx, 1);
          else ans.selected.push(optId);
        } else {
          ans.selected = [optId];
          ans.otherChecked = false;
          ans.writeIn = '';
        }
        ans.skipped = false;
        draft.error = '';
        mountQuestionCard(card, ev, `[data-q-opt="${CSS.escape(optId)}"]`);
      });
    });

    card.querySelector('[data-q-other]')?.addEventListener('click', () => {
      if (q.isMultiSelect) {
        ans.otherChecked = !ans.otherChecked;
        if (!ans.otherChecked) ans.writeIn = '';
      } else {
        ans.selected = [];
        ans.otherChecked = true;
      }
      ans.skipped = false;
      draft.error = '';
      mountQuestionCard(card, ev, ans.otherChecked ? '.q-other-input' : '[data-q-other]');
    });

    const inp = card.querySelector('.q-other-input, .q-free-input');
    if (inp) {
      inp.addEventListener('input', () => {
        ans.writeIn = inp.value;
        ans.skipped = false;
        draft.error = '';
        card.querySelector(`[data-attn-err="${CSS.escape(ev.id)}"]`)?.classList.add('hidden');
      });
      inp.addEventListener('keydown', (e) => {
        if (e.key === 'Enter' && !e.shiftKey) {
          e.preventDefault();
          if (draft.step < qsList.length - 1) {
            draft.step += 1;
            draft.error = '';
            mountQuestionCard(card, ev, '.q-other-input, .q-free-input, .q-opt');
          } else {
            submitQuestionCard(card, ev, qsList, draft, card.querySelector('[data-q-submit]'));
          }
        }
      });
    }

    card.querySelector('[data-q-prev]')?.addEventListener('click', () => {
      draft.step = Math.max(0, draft.step - 1);
      draft.error = '';
      mountQuestionCard(card, ev);
    });

    card.querySelector('[data-q-next]')?.addEventListener('click', () => {
      draft.step = Math.min(qsList.length - 1, draft.step + 1);
      draft.error = '';
      mountQuestionCard(card, ev);
    });

    card.querySelector('[data-q-skip]')?.addEventListener('click', () => {
      ans.selected = [];
      ans.otherChecked = false;
      ans.writeIn = '';
      ans.skipped = true;
      draft.error = '';
      if (draft.step < qsList.length - 1) {
        draft.step += 1;
        mountQuestionCard(card, ev);
        return;
      }
      const missing = draft.answers.findIndex((a) => !isQuestionAnswered(a));
      if (missing >= 0) {
        draft.step = missing;
        draft.error = 'Answer or skip this question before submitting.';
        mountQuestionCard(card, ev);
        return;
      }
      submitQuestionCard(card, ev, qsList, draft, card.querySelector('[data-q-submit]'));
    });

    card.querySelector('[data-q-submit]')?.addEventListener('click', (e) => {
      submitQuestionCard(card, ev, qsList, draft, e.currentTarget);
    });

    card.onkeydown = (e) => {
      if (e.ctrlKey || e.metaKey || e.altKey) return;
      if (e.target.closest('input, textarea')) return;
      if (q.options.length > 0 && e.key >= '1' && e.key <= '9') {
        const idx = Number(e.key) - 1;
        if (idx < q.options.length) {
          e.preventDefault();
          card.querySelector(`[data-q-opt="${CSS.escape(q.options[idx].id)}"]`)?.click();
        } else if (idx === q.options.length) {
          e.preventDefault();
          card.querySelector('[data-q-other]')?.click();
        }
      }
    };

    if (focusSelector) {
      const target = card.querySelector(focusSelector);
      target?.focus();
    }
  }

  function submitQuestionCard(card, ev, qsList, draft, triggerBtn) {
    const missing = draft.answers.findIndex((a) => !isQuestionAnswered(a));
    if (missing >= 0) {
      draft.step = missing;
      draft.error = qsList.length > 1
        ? 'Answer or skip this question before submitting.'
        : (qsList[0].options.length ? 'Choose an option, type a response, or click Skip.' : 'Enter a response or click Skip.');
      mountQuestionCard(card, ev, '.q-other-input, .q-free-input');
      return;
    }
    const answers = draft.answers.map((a, i) => ({
      question_index: i,
      selected_option_ids: a.skipped ? [] : a.selected.slice(),
      write_in_response: a.skipped ? '' : (a.writeIn || '').trim(),
      skipped: Boolean(a.skipped),
    }));
    const toastMsg = qsList.length > 1 ? 'Answers sent.' : 'Answer sent.';
    resolveAttention(ev.id, { allow: true, answers }, triggerBtn, toastMsg);
  }

  function renderSwarmBlockers(sw) {
    const region = qs('swarm-blockers');
    if (!region) return;
    const pending = (sw.attention || []).filter((a) => Boolean(a.pending));
    const pendingIds = new Set(pending.map((ev) => ev.id));
    for (const key of Object.keys(N.state.attentionDrafts)) {
      if (!pendingIds.has(key)) delete N.state.attentionDrafts[key];
    }

    if (!pending.length) {
      N.state.lastBlockerSig = '';
      region.classList.add('hidden');
      region.innerHTML = '';
      return;
    }

    region.classList.remove('hidden');
    const sig = pending.map((ev) => `${ev.id}:${ev.kind}:${ev.summary}:${ev.detail || ''}:${JSON.stringify(ev.questions || [])}`).join('|');
    if (sig === N.state.lastBlockerSig) return;

    const prevFocus = document.activeElement?.dataset?.attnInput || null;
    const prevStart = typeof document.activeElement?.selectionStart === 'number' ? document.activeElement.selectionStart : null;
    const prevEnd = typeof document.activeElement?.selectionEnd === 'number' ? document.activeElement.selectionEnd : null;
    N.state.lastBlockerSig = sig;
    region.innerHTML = '';

    for (const ev of pending) {
      const card = document.createElement('div');
      card.className = 'blocker-card';
      card.dataset.attnId = ev.id;
      const isQ = (ev.kind || '').includes('question');
      if (isQ) {
        mountQuestionCard(card, ev);
      } else {
        const detail = ev.detail ? `\n${redactPaths(ev.detail)}` : '';
        card.innerHTML = `
          <div class="blocker-head">
            <span class="blocker-head-main">
              ${glyphHtml('g-warn', 'tone-warn', 14)}
              <span>@${esc(ev.member_name || 'worker')} needs permission</span>
            </span>
          </div>
          <div class="blocker-detail">${esc(redactPaths(ev.summary))}${esc(detail)}</div>
          <div class="blocker-controls">
            <button type="button" class="btn-ok-soft btn-sm" data-attn-allow="${esc(ev.id)}">Allow</button>
            <button type="button" class="btn-danger-soft btn-sm" data-attn-deny="${esc(ev.id)}">Deny</button>
          </div>
        `;
        card.querySelector('[data-attn-allow]')?.addEventListener('click', (e) => {
          resolveAttention(ev.id, { allow: true, answer: '' }, e.currentTarget, 'Permission granted.');
        });
        card.querySelector('[data-attn-deny]')?.addEventListener('click', (e) => {
          resolveAttention(ev.id, { allow: false, answer: '' }, e.currentTarget, 'Permission denied.');
        });
      }
      region.appendChild(card);
    }

    if (prevFocus) {
      const restored = region.querySelector(`[data-attn-input="${CSS.escape(prevFocus)}"]`);
      if (restored) {
        restored.focus();
        if (prevStart !== null && prevEnd !== null) {
          try { restored.setSelectionRange(prevStart, prevEnd); } catch (_) {}
        }
      }
    }
  }

  async function resolveAttention(eventId, payload, triggerBtn, okMessage) {
    if (!N.state.activeSwarm) return;
    const card = triggerBtn?.closest('.blocker-card');
    const controls = card ? Array.from(card.querySelectorAll('button, input')) : [];
    const prevLabel = triggerBtn?.textContent;
    controls.forEach((el) => { el.disabled = true; });
    if (triggerBtn) triggerBtn.textContent = 'Sending…';
    try {
      await N.api.fetch(`/api/swarms/${encodeURIComponent(N.state.activeSwarm.swarm_id)}/attention/${encodeURIComponent(eventId)}`, {
        method: 'POST',
        body: JSON.stringify(payload),
      });
      delete N.state.attentionDrafts[eventId];
      N.state.lastBlockerSig = '';
      N.ui.showToast(okMessage || 'Submitted.', { variant: 'ok' });
      await refreshSwarmView();
    } catch (err) {
      controls.forEach((el) => { el.disabled = false; });
      if (triggerBtn && prevLabel) triggerBtn.textContent = prevLabel;
      N.ui.showToast(`Could not resolve request: ${redactPaths(err.message)}`, { variant: 'err' });
    }
  }

  function syncGoalCaption(sw) {
    const narrowBtn = qs('sw-ov-goal');
    const wideBtn = qs('sw-ov-goal-wide');
    const exp = qs('sw-ov-goal-expanded');
    const goal = (sw?.goal_purpose || '').trim();
    const cons = (sw?.constraints || '').trim();
    if (!goal && !cons) {
      narrowBtn?.classList.add('hidden');
      wideBtn?.classList.add('hidden');
      exp?.classList.add('hidden');
      return;
    }
    const text = goal || `Constraints: ${cons}`;
    if (narrowBtn) {
      narrowBtn.textContent = text;
      narrowBtn.classList.remove('hidden');
      narrowBtn.classList.add('has-inline-mirror');
      narrowBtn.setAttribute('aria-expanded', String(N.state.goalExpanded));
    }
    if (wideBtn) {
      wideBtn.textContent = `— ${text}`;
      wideBtn.title = text;
      wideBtn.classList.remove('hidden');
      wideBtn.setAttribute('aria-expanded', String(N.state.goalExpanded));
    }
    if (exp) {
      if (N.state.goalExpanded) {
        exp.innerHTML = `${goal ? `<div>${esc(goal)}</div>` : ''}${cons ? `<div class="goal-constraints">Constraints: ${esc(cons)}</div>` : ''}`;
        exp.classList.remove('hidden');
      } else {
        exp.classList.add('hidden');
      }
    }
  }

  function filteredSwarmItems(sw) {
    const pendingSet = pendingMembersSet(sw);
    const tasks = (sw.task_order || []).map((n) => sw.tasks?.[n]).filter(Boolean);
    const accords = (sw.accord_order || []).map((id) => sw.accords?.[id]).filter(Boolean);
    const q = (qs('ov-task-filter-text')?.value || '').trim().toLowerCase();
    const scope = N.state.overviewScope;
    const hasIssues = tasks.some((t) => ['failed', 'blocked'].includes(taskBucket(t, Boolean(t.assignee && pendingSet.has(t.assignee))))) ||
      accords.some((a) => accordBucket(a) === 'failed');

    const fTasks = tasks.filter((t) => {
      const b = taskBucket(t, Boolean(t.assignee && pendingSet.has(t.assignee)));
      if (scope === 'issues') {
        if (hasIssues ? !['blocked', 'failed'].includes(b) : !['running', 'waiting'].includes(b)) return false;
      }
      if (q) {
        const hay = `${t.name} @${t.assignee || ''} ${t.status || ''} ${t.purpose || ''}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });

    const fAccords = accords.filter((a) => {
      const b = accordBucket(a);
      if (scope === 'issues') {
        if (hasIssues ? b !== 'failed' : b !== 'waiting') return false;
      }
      if (q) {
        const hay = `${a.gate_id} ${a.purpose || ''} ${a.phase || ''} ${accordWinner(a)}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });

    return { tasks: fTasks, accords: fAccords, allTasks: tasks, allAccords: accords, pendingSet };
  }

  function renderSwarmOverview(immediate = false) {
    const sw = N.state.activeSwarm;
    if (!sw) return;

    syncGoalCaption(sw);

    const { tasks, accords, allTasks, allAccords, pendingSet } = filteredSwarmItems(sw);
    const doneTasks = allTasks.filter((t) => t.status === 'accepted').length;
    const runningTasks = allTasks.filter((t) => t.status === 'active').length;
    const reviewTasks = allTasks.filter((t) => t.status === 'reported' || t.status === 'reviewed').length;
    const firstIssueTask = allTasks.find((t) => ['failed', 'blocked'].includes(taskBucket(t, Boolean(t.assignee && pendingSet.has(t.assignee)))));
    const firstIssueAccord = allAccords.find((a) => accordBucket(a) === 'failed');
    const issueCount = allTasks.filter((t) => ['failed', 'blocked'].includes(taskBucket(t, Boolean(t.assignee && pendingSet.has(t.assignee))))).length +
      allAccords.filter((a) => accordBucket(a) === 'failed').length;
    const sealedCount = allAccords.filter((a) => a.privacy === 'sealed_paillier').length;
    const pendingAttns = (sw.attention || []).filter((a) => a.pending);
    const resolvedAttns = (sw.attention || []).filter((a) => !a.pending);

    const summaryParts = [];
    if (allTasks.length) summaryParts.push(`${doneTasks}/${allTasks.length} done`);
    else summaryParts.push(formatStatusLabel(sw.status || 'active'));
    if (runningTasks) summaryParts.push(`${runningTasks} active`);
    else if (reviewTasks) summaryParts.push(`${reviewTasks} in review`);
    if (N.state.activeSwarmReady.length) summaryParts.push(`${N.state.activeSwarmReady.length} ready`);
    if (issueCount) summaryParts.push(`${issueCount} issue${issueCount === 1 ? '' : 's'}`);
    if (allAccords.length) summaryParts.push(`${allAccords.length} Accord${allAccords.length === 1 ? '' : 's'}${sealedCount ? ` (${sealedCount} sealed)` : ''}`);
    qs('sw-summary-text').textContent = summaryParts.join(' · ');

    const elapsedEl = qs('sw-summary-elapsed');
    if (elapsedEl && sw.created_at) {
      const endTs = sw.status === 'active' ? '' : (sw.updated_at || '');
      elapsedEl.dataset.elapsedSince = sw.created_at;
      elapsedEl.dataset.elapsedEnd = endTs;
      elapsedEl.textContent = elapsedBetween(sw.created_at, endTs);
      elapsedEl.classList.remove('hidden');
    } else {
      elapsedEl?.classList.add('hidden');
    }

    // Disclose inline search strictly for larger graphs (> 8 nodes).
    const searchEl = qs('ov-task-filter-text');
    const showSearch = (allTasks.length + allAccords.length) > 8 || Boolean(searchEl?.value);
    searchEl?.classList.toggle('hidden', !showSearch);

    const scopeBtn = qs('btn-ov-scope-issues');
    if (scopeBtn) scopeBtn.textContent = issueCount > 0 ? `Issues (${issueCount})` : 'Active';

    // Single prioritized contextual CTA.
    const cta = qs('btn-sw-contextual');
    if (cta) {
      if (pendingAttns.length) {
        cta.textContent = 'Jump to blocker';
        cta.className = 'btn-secondary btn-sm';
        cta.onclick = () => {
          const region = qs('swarm-blockers');
          region?.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
          region?.querySelector('input, button')?.focus();
        };
      } else if (firstIssueTask || firstIssueAccord) {
        const target = firstIssueTask
          ? { kind: 'task', id: firstIssueTask.name }
          : { kind: 'accord', id: firstIssueAccord.gate_id };
        cta.textContent = 'Inspect issue';
        cta.className = 'btn-danger-soft btn-sm';
        cta.onclick = () => {
          N.state.selectedSwarmItem = target;
          const key = `${target.kind}:${target.id}`;
          ensureGraph().focusNode(key);
          ensureGraph().setSelectedKey(key);
          renderSwarmDetailInspector();
          renderSwarmList(sw);
        };
      } else if (sw.status === 'completed' && N.state.proofSwarmId !== sw.swarm_id) {
        cta.textContent = 'Verify proofs';
        cta.className = 'btn-primary btn-sm';
        cta.onclick = () => {
          N.switchSubTab('proofs');
          runOfflineVerify(false);
        };
      } else {
        cta.className = 'btn-secondary btn-sm hidden';
        cta.onclick = null;
      }
    }

    const isGraph = N.state.overviewMode === 'graph';
    qs('sw-ov-graph-view')?.classList.toggle('hidden', !isGraph);
    qs('sw-ov-list-view')?.classList.toggle('hidden', isGraph);

    if (isGraph) {
      renderSwarmGraph(sw, tasks, accords, pendingSet, immediate || sw.status !== 'active');
    } else {
      renderSwarmList(sw);
    }

    renderSwarmDetailInspector();

    const wdDetails = qs('sw-watchdog-details');
    if (wdDetails) {
      wdDetails.classList.toggle('hidden', resolvedAttns.length === 0);
      qs('sw-ov-attn-count').textContent = String(resolvedAttns.length);
      qs('sw-ov-attention').innerHTML = resolvedAttns.slice().reverse().map((ev) => `
        <div class="event-row">
          <div class="event-head">
            <span>@${esc(ev.member_name || 'system')} · ${esc(redactPaths(ev.summary))}</span>
            <span class="muted-text tnum">${esc(formatShortTime(ev.timestamp))}</span>
          </div>
          ${ev.detail ? `<div class="event-detail">${esc(redactPaths(ev.detail))}</div>` : ''}
        </div>
      `).join('');
    }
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

  function resolveChildSummary(parentSw, childId) {
    if (!childId) return null;
    const fromList = (N.state.swarms || []).find((s) => s.swarm_id === childId);
    if (fromList) return fromList;
    const cached = N.state.childSwarmCache?.get(childId)?.swarm || null;
    if (cached) {
      const taskVals = Object.values(cached.tasks || {});
      return {
        swarm_id: cached.swarm_id || childId,
        title: cached.title || '',
        status: cached.status || 'active',
        depth: cached.depth || ((parentSw?.depth || 0) + 1),
        task_count: taskVals.length,
        accepted_tasks: taskVals.filter((t) => t?.status === 'accepted').length,
        created_at: cached.created_at || '',
        updated_at: cached.updated_at || '',
      };
    }
    return null;
  }

  function formatSubSwarmBadge(parentSw, childId) {
    const sum = resolveChildSummary(parentSw, childId);
    if (!sum) return 'Sub';
    const d = sum.depth ? `d${sum.depth}` : 'Sub';
    const tot = sum.task_count || 0;
    const acc = sum.accepted_tasks || 0;
    return tot > 0 ? `${d} ${acc}/${tot}` : d;
  }

  function usageRowTotal(row) {
    if (!row) return 0;
    return (row.input_tokens || 0) + (row.cache_read_tokens || 0) + (row.output_tokens || 0);
  }

  function buildUsageIndex(usage) {
    const byMember = new Map();
    const bySwarmDirect = new Map();
    const bySwarmMember = new Map();
    for (const row of (usage?.breakdown || [])) {
      const lbl = String(row.label || '').trim();
      const tot = usageRowTotal(row);
      if (!lbl || tot <= 0) continue;
      if (lbl.startsWith('@')) {
        const m = lbl.slice(1);
        byMember.set(m, (byMember.get(m) || 0) + tot);
        continue;
      }
      const sep = lbl.indexOf(':');
      if (sep > 0) {
        const sid = lbl.slice(0, sep);
        const rest = lbl.slice(sep + 1);
        bySwarmDirect.set(sid, (bySwarmDirect.get(sid) || 0) + tot);
        if (rest.startsWith('@')) {
          const key = `${sid}:${rest.slice(1)}`;
          bySwarmMember.set(key, (bySwarmMember.get(key) || 0) + tot);
        }
      }
    }
    return { byMember, bySwarmDirect, bySwarmMember };
  }

  function subtreeTokenTotal(swarmId, treeNode, usageIdx, seen = new Set()) {
    if (!swarmId || seen.has(swarmId) || !usageIdx) return 0;
    seen.add(swarmId);
    let tot = usageIdx.bySwarmDirect.get(swarmId) || 0;
    const node = treeNode || (N.state.swarmTree ? findTreeNode(N.state.swarmTree, swarmId) : null);
    for (const ch of (node?.children || [])) {
      const cid = ch?.summary?.swarm_id;
      if (cid) tot += subtreeTokenTotal(cid, ch, usageIdx, seen);
    }
    if (!node) {
      for (const s of (N.state.swarms || [])) {
        if (s?.parent_swarm_id === swarmId && s.swarm_id) {
          tot += subtreeTokenTotal(s.swarm_id, null, usageIdx, seen);
        }
      }
    }
    return tot;
  }

  function ensureChildSwarmLoaded(childId, isActive = false) {
    if (!childId) return null;
    ensureUiState();
    const cache = N.state.childSwarmCache;
    const prev = cache.get(childId);
    const now = Date.now();
    if (prev?.loading) return prev;
    if (prev?.swarm) {
      const terminal = prev.swarm.status && prev.swarm.status !== 'active';
      if (terminal || (!isActive && (now - prev.fetchedAt) < 30_000) || (now - prev.fetchedAt) < 6_000) {
        return prev;
      }
    }
    const entry = { swarm: prev?.swarm || null, ready: prev?.ready || [], fetchedAt: prev?.fetchedAt || 0, loading: true };
    cache.set(childId, entry);
    N.api.fetch(`/api/swarms/${encodeURIComponent(childId)}`, { method: 'GET' })
      .then((d) => {
        cache.set(childId, {
          swarm: d?.swarm || null,
          ready: d?.ready_tasks || [],
          fetchedAt: Date.now(),
          loading: false,
        });
        if (N.state.activeSwarm && N.state.overviewMode === 'graph') {
          N.state.lastSwarmRenderSig = '';
          renderSwarmOverview(true);
        }
      })
      .catch(() => {
        cache.set(childId, { swarm: prev?.swarm || null, ready: prev?.ready || [], fetchedAt: Date.now(), loading: false });
      });
    return entry;
  }

  function toggleSubSwarmDock(childId) {
    if (!childId) return;
    ensureUiState();
    const wasOpen = N.state.lastBranchExpanded.get(childId) === true;
    const next = !wasOpen;
    N.state.subSwarmExpanded.set(childId, next);
    if (next) ensureChildSwarmLoaded(childId, true);
    N.state.lastSwarmRenderSig = '';
    renderSwarmOverview(true);
  }

  function toggleFoldedDoneDock(taskName) {
    if (!taskName) return;
    ensureUiState();
    if (N.state.foldedDoneExpanded.has(taskName)) N.state.foldedDoneExpanded.delete(taskName);
    else N.state.foldedDoneExpanded.add(taskName);
    N.state.lastSwarmRenderSig = '';
    renderSwarmOverview(true);
  }

  function collectTaskChildSwarmIds(sw, task, parentTreeNode) {
    const out = [];
    const add = (id) => {
      if (id && id !== sw?.swarm_id && !out.includes(id)) out.push(id);
    };
    if (task?.delegated_child_swarm_id) add(task.delegated_child_swarm_id);
    for (const cid of (task?.child_swarm_ids || [])) add(cid);
    for (const ch of (parentTreeNode?.children || [])) {
      if (ch?.summary?.parent_task_name === task?.name) add(ch.summary.swarm_id);
    }
    if (sw?.swarm_id && task?.name) {
      for (const s of (N.state.swarms || [])) {
        if (s?.parent_swarm_id === sw.swarm_id && s.parent_task_name === task.name) add(s.swarm_id);
      }
    }
    return out;
  }

  function computeSubtreeStats(swarmId, treeNode, fallbackSummary, seen = new Set()) {
    const node = treeNode || (N.state.swarmTree ? findTreeNode(N.state.swarmTree, swarmId) : null);
    const sum = node?.summary || fallbackSummary || N.state.swarms.find((s) => s.swarm_id === swarmId) || null;
    const baseDepth = sum?.depth || 1;
    if (seen.has(swarmId)) {
      return {
        sum,
        node,
        depth: baseDepth,
        maxDepth: baseDepth,
        descendantCount: 1,
        taskCount: sum?.task_count || 0,
        acceptedTasks: sum?.accepted_tasks || 0,
        subtreeTaskCount: sum?.task_count || 0,
        subtreeAcceptedTasks: sum?.accepted_tasks || 0,
        isHot: false,
        hasIssue: false,
        bucket: 'ok',
      };
    }
    seen.add(swarmId);
    const st = sum?.status || 'active';
    const cached = N.state.childSwarmCache?.get(swarmId)?.swarm || null;
    let hasDissent = false;
    let hasFailed = false;
    if (cached?.tasks) {
      for (const ct of Object.values(cached.tasks)) {
        if (!ct) continue;
        if (hasBlockingDissent(ct) && (ct.status === 'reported' || ct.status === 'reviewed')) hasDissent = true;
        if (ct.status === 'incomplete') hasFailed = true;
      }
    }
    const ownAttn = (sum?.pending_attention || 0) > 0;
    const ownActive = st === 'active';
    let maxDepth = baseDepth;
    let descendantCount = 1;
    let subtreeTaskCount = sum?.task_count ?? (cached ? Object.keys(cached.tasks || {}).length : 0);
    let subtreeAcceptedTasks = sum?.accepted_tasks ?? (cached ? Object.values(cached.tasks || {}).filter((x) => x?.status === 'accepted').length : 0);
    let childHot = false;
    let childIssue = false;

    const childEntries = (node?.children && node.children.length)
      ? node.children.map((ch) => ({ id: ch?.summary?.swarm_id, node: ch, summary: ch?.summary }))
      : (N.state.swarms || [])
          .filter((s) => s?.parent_swarm_id === swarmId && s.swarm_id)
          .map((s) => ({ id: s.swarm_id, node: null, summary: s }));

    for (const ch of childEntries) {
      if (!ch.id) continue;
      const cs = computeSubtreeStats(ch.id, ch.node, ch.summary, seen);
      if (cs.maxDepth > maxDepth) maxDepth = cs.maxDepth;
      descendantCount += cs.descendantCount;
      subtreeTaskCount += cs.subtreeTaskCount;
      subtreeAcceptedTasks += cs.subtreeAcceptedTasks;
      if (cs.isHot) childHot = true;
      if (cs.hasIssue) childIssue = true;
    }

    const hasIssue = hasDissent || hasFailed || ownAttn || childIssue;
    const isHot = ownActive || hasIssue || childHot;
    const bucket = (hasDissent || hasFailed)
      ? 'failed'
      : ownAttn
        ? 'blocked'
        : isHot
          ? 'running'
          : (st === 'cancelled' || st === 'pruned')
            ? 'cancelled'
            : 'ok';

    return {
      sum,
      node,
      depth: baseDepth,
      maxDepth,
      descendantCount,
      taskCount: sum?.task_count || 0,
      acceptedTasks: sum?.accepted_tasks || 0,
      subtreeTaskCount,
      subtreeAcceptedTasks,
      isHot,
      hasIssue,
      bucket,
    };
  }

  function validTimestamp(ts) {
    if (!ts) return '';
    const s = String(ts).trim();
    if (!s || s.startsWith('0001-01-01')) return '';
    if (Number.isNaN(Date.parse(s))) return '';
    return s;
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
    const meta = resolveModelMeta(N.state.models, member.model_enum, member.model_label, member.bucket_id);
    const candidates = [
      member.model_label,
      meta?.label,
      member.model_requested,
      member.model,
      member.resolved_model,
    ];
    for (const c of candidates) {
      const s = String(c || '').trim();
      if (!s) continue;
      const lower = s.toLowerCase();
      if (lower === 'default' || lower === 'default model' || lower === 'agent default' || lower === 'unknown') continue;
      return s;
    }
    const rawEnum = String(member.model_enum || '').trim();
    if (rawEnum) {
      return rawEnum;
    }
    return '';
  }

  function compactModelTag(model) {
    if (model && typeof model === 'object') {
      model = resolveMemberModelDisplay(model);
    }
    const raw = String(model || '').trim();
    if (!raw) return '';
    const lower = raw.toLowerCase();
    if (lower === 'default' || lower === 'default model' || lower === 'agent default' || lower === 'unknown') {
      return '';
    }
    const norm = lower.replace(/[_-]+/g, ' ');
    if (/\bopus\b/.test(norm)) return 'opus';
    if (/\bhydrogen\b|\bhydro\b/.test(norm)) return 'hydro';
    if (/\bneon\b/.test(norm)) return 'neon';
    if (/\b(?:flash\s*)?lite\b/.test(norm)) return 'lite';
    if (/\bflash\b/.test(norm)) return 'flash';
    if (/\bfable\b/.test(norm)) return 'fable';
    if (/\bpro\b/.test(norm)) return 'pro';
    const short = shortModelLabel(raw).replace(/\s*\([^)]*\)\s*/g, ' ').replace(/\s+/g, ' ').trim();
    if (!short || short.toLowerCase() === 'default') return '';
    return short.length > 7 ? trim(short, 7) : short;
  }

  function buildWitnessPips(task) {
    if (!task || typeof task !== 'object') return [];
    const byName = new Map();
    const addWitness = (w) => {
      const raw = typeof w === 'object' && w ? (w.name || w.witness || '') : w;
      const name = String(raw || '').trim().replace(/^@+/, '');
      if (name && !byName.has(name)) {
        byName.set(name, { state: 'pending', ts: NaN });
      }
    };
    if (Array.isArray(task.required_witnesses)) {
      for (const w of task.required_witnesses) addWitness(w);
    }
    if (Array.isArray(task.witnesses)) {
      for (const w of task.witnesses) addWitness(w);
    }
    if (Array.isArray(task.reviews)) {
      for (const r of task.reviews) {
        if (!r || typeof r !== 'object') continue;
        const name = String(r.witness || r.reviewer || r.name || '').trim().replace(/^@+/, '');
        if (!name) continue;
        const isDissent = typeof r.dissent === 'boolean'
          ? r.dissent
          : String(r.verdict || '').toLowerCase() === 'dissent';
        const state = isDissent ? 'dissent' : 'approve';
        const tsStr = validTimestamp(r.timestamp);
        const curTs = tsStr ? Date.parse(tsStr) : NaN;
        const prev = byName.get(name);
        if (prev && Number.isFinite(prev.ts) && Number.isFinite(curTs) && curTs < prev.ts) {
          continue;
        }
        byName.set(name, { state, ts: curTs });
      }
    }
    return Array.from(byName.entries(), ([name, info]) => ({ name, state: info.state }));
  }

  function taskDurationLabel(task, swarmStatus) {
    if (!task || typeof task !== 'object') return '';
    const st = String(task.status || '').toLowerCase();
    const claimedAt = validTimestamp(task.claimed_at);
    const isPreClaim = st === 'unclaimed' || st === 'waiting_deps' || st === 'waiting_gate' || st === 'waiting_paths';
    if (isPreClaim && !claimedAt) return '';
    const startTs = claimedAt || validTimestamp(task.created_at);
    if (!startTs) return '';
    const isTerminal = st === 'accepted' || st === 'rejected' || st === 'incomplete';
    const swarmEnded = Boolean(swarmStatus && String(swarmStatus).toLowerCase() !== 'active');
    let endTs = '';
    if (isTerminal || swarmEnded) {
      endTs = validTimestamp(task.resolved_at) ||
        validTimestamp(task.updated_at) ||
        validTimestamp(task.reported_at) ||
        validTimestamp(task.phase_entered_at);
      if (!endTs) return '';
    }
    return compactElapsed(startTs, endTs);
  }

  function summarizeChildWitnesses(childSnap) {
    if (!childSnap?.tasks) return '';
    let approve = 0;
    let dissent = 0;
    let total = 0;
    for (const ct of Object.values(childSnap.tasks)) {
      if (!ct) continue;
      for (const pip of buildWitnessPips(ct)) {
        total += 1;
        if (pip.state === 'approve') approve += 1;
        else if (pip.state === 'dissent') dissent += 1;
      }
    }
    if (!total) return '';
    return dissent > 0 ? `w:${approve}/${total}✓ ${dissent}!` : `w:${approve}/${total}✓`;
  }

  function buildBranchDescriptor(childId, parentSw, parentTreeNode, usageIdx, depthBudget, autoExpandHot, seenIds) {
    const childNode = (parentTreeNode?.children || []).find((c) => c?.summary?.swarm_id === childId) || (N.state.swarmTree ? findTreeNode(N.state.swarmTree, childId) : null);
    const stats = computeSubtreeStats(childId, childNode, resolveChildSummary(parentSw, childId));
    const explicit = N.state.subSwarmExpanded.has(childId) ? N.state.subSwarmExpanded.get(childId) : null;
    const expanded = explicit !== null ? explicit : Boolean(autoExpandHot && stats.isHot && depthBudget > 0);
    N.state.lastBranchExpanded.set(childId, expanded);

    const depthLabel = stats.maxDepth > stats.depth ? `d=${stats.depth}..${stats.maxDepth}` : `d=${stats.depth}`;
    const acc = stats.subtreeAcceptedTasks;
    const tot = stats.subtreeTaskCount;
    const glyphMark = stats.bucket === 'ok' ? ' ✓' : stats.bucket === 'failed' ? ' !' : stats.bucket === 'running' ? ' ●' : '';
    const statLabel = tot > 0 ? `${acc}/${tot}${glyphMark}` : (stats.sum?.status === 'pruned' ? 'Pruned' : formatStatusLabel(stats.sum?.status || 'active'));
    const tokNum = subtreeTokenTotal(childId, childNode, usageIdx);
    const tokenLabel = tokNum > 0 ? formatTokens(tokNum) : '';

    const prevCached = N.state.childSwarmCache?.get(childId)?.swarm || null;
    const brCreatedAt = stats.sum?.created_at || prevCached?.created_at || '';
    const brStatus = stats.sum?.status || prevCached?.status || 'active';
    const brUpdatedAt = stats.sum?.updated_at || prevCached?.updated_at || '';
    const brEndTs = brStatus === 'active' ? '' : brUpdatedAt;
    const durationLabel = (brStatus !== 'active' && !validTimestamp(brEndTs))
      ? ''
      : compactElapsed(brCreatedAt, brEndTs);

    const br = {
      swarmId: childId,
      title: stats.sum?.title || trim(childId, 14),
      depth: stats.depth,
      maxDepth: stats.maxDepth,
      depthLabel,
      descendantCount: stats.descendantCount,
      taskCount: stats.taskCount,
      acceptedTasks: stats.acceptedTasks,
      subtreeTaskCount: tot,
      subtreeAcceptedTasks: acc,
      isHot: stats.isHot,
      bucket: stats.bucket,
      statLabel,
      tokenTotal: tokNum,
      tokenLabel,
      durationLabel,
      witnessSummary: summarizeChildWitnesses(prevCached),
      expanded,
      loading: false,
      tasks: [],
      orphanDock: null,
    };

    if (expanded && depthBudget > 0 && !seenIds.has(childId)) {
      const nextSeen = new Set(seenIds);
      nextSeen.add(childId);
      const cachedEntry = ensureChildSwarmLoaded(childId, stats.isHot);
      const childSnap = cachedEntry?.swarm || null;
      br.loading = Boolean(cachedEntry?.loading && !childSnap);
      const claimedChildIds = new Set();

      if (childSnap) {
        if (!br.durationLabel && childSnap.created_at) {
          const cs = childSnap.status || 'active';
          const ce = cs === 'active' ? '' : (childSnap.updated_at || '');
          if (cs === 'active' || validTimestamp(ce)) {
            br.durationLabel = compactElapsed(childSnap.created_at, ce);
          }
        }
        br.witnessSummary = summarizeChildWitnesses(childSnap);
        const order = (childSnap.task_order && childSnap.task_order.length)
          ? childSnap.task_order
          : Object.keys(childSnap.tasks || {});
        const pendingAttn = new Set((childSnap.attention || []).filter((e) => e.pending && e.member_name).map((e) => e.member_name));
        for (const tName of order) {
          const ct = childSnap.tasks?.[tName];
          if (!ct) continue;
          const hasAttn = Boolean(ct.assignee && pendingAttn.has(ct.assignee));
          const cBucket = taskBucket(ct, hasAttn);
          const dissent = hasBlockingDissent(ct);
          const stWord = hasAttn
            ? 'Approval'
            : (dissent && (ct.status === 'reported' || ct.status === 'reviewed'))
              ? 'Dissent'
              : formatStatusLabel(ct.status);
          const mTok = ct.assignee ? (usageIdx.bySwarmMember.get(`${childId}:${ct.assignee}`) || 0) : 0;
          const cMember = ct.assignee ? (childSnap.members?.[ct.assignee] || null) : null;
          const cModelTag = compactModelTag(resolveMemberModelDisplay(cMember));
          const cWitnessPips = buildWitnessPips(ct);
          const cDurationLabel = taskDurationLabel(ct, childSnap.status);
          const cGenNum = ct.generation || 1;
          const cGenLabel = `g${cGenNum}`;
          const cIsRetry = cGenNum > 1;
          const grandKids = collectTaskChildSwarmIds(childSnap, ct, childNode);
          grandKids.forEach((gk) => claimedChildIds.add(gk));
          const subDock = grandKids.length
            ? buildDockFromChildIds(`${childId}:${ct.name}`, grandKids, childSnap, childNode, usageIdx, depthBudget - 1, nextSeen)
            : null;
          br.tasks.push({
            name: ct.name,
            title: ct.name,
            subtitle: ct.assignee ? `@${ct.assignee} · ${stWord}` : stWord,
            bucket: cBucket,
            modelTag: cModelTag,
            witnessPips: cWitnessPips,
            tokenLabel: mTok > 0 ? formatTokens(mTok) : '',
            durationLabel: cDurationLabel,
            genLabel: cGenLabel,
            isRetry: cIsRetry,
            dock: subDock,
          });
        }
      }

      const orphanIds = (childNode?.children && childNode.children.length)
        ? childNode.children.map((c) => c?.summary?.swarm_id).filter((cid) => cid && !claimedChildIds.has(cid))
        : (N.state.swarms || [])
            .filter((s) => s?.parent_swarm_id === childId && s.swarm_id && !claimedChildIds.has(s.swarm_id))
            .map((s) => s.swarm_id);
      if (orphanIds.length) {
        br.orphanDock = buildDockFromChildIds(`${childId}:__orphans`, orphanIds, childSnap || parentSw, childNode, usageIdx, depthBudget - 1, nextSeen);
      }
    }
    return br;
  }

  function buildDockSig(dock) {
    if (!dock) return '';
    const brSig = (b) => [
      b.swarmId,
      b.expanded ? 1 : 0,
      b.loading ? 1 : 0,
      b.bucket,
      b.statLabel,
      b.tokenLabel,
      b.durationLabel || '',
      b.witnessSummary || '',
      (b.tasks || []).map((t) => {
        const pipsSig = (t.witnessPips || []).map((p) => `${p.name}=${p.state}`).join(';');
        return `${t.name}:${t.bucket}:${t.modelTag || ''}:${t.tokenLabel || ''}:${t.durationLabel || ''}:${t.genLabel || ''}:${t.isRetry ? 1 : 0}:${pipsSig}:${buildDockSig(t.dock)}`;
      }).join(','),
      buildDockSig(b.orphanDock),
    ].join('~');
    return [
      dock.bucket,
      dock.foldedExpanded ? 1 : 0,
      (dock.branches || []).map(brSig).join('+'),
      (dock.foldedDone || []).map((f) => `${f.swarmId}:${f.statLabel}:${f.tokenLabel}:${f.durationLabel || ''}:${f.witnessSummary || ''}`).join('+'),
    ].join('#');
  }

  // Option K (Smart Adaptive F+H):
  // - 1 child swarm -> compact single stacked dock (collapses green when done; auto-expands when hot).
  // - N child swarms -> hot or explicitly expanded branches on top; completed siblings folded into
  //   a single green stacked card at the bottom.
  function buildDockFromChildIds(dockKey, childIds, parentSw, parentTreeNode, usageIdx, depthBudget, seenIds = new Set()) {
    if (!childIds || !childIds.length) return null;
    const isMulti = childIds.length >= 2;
    const all = childIds.map((cid) =>
      buildBranchDescriptor(cid, parentSw, parentTreeNode, usageIdx, depthBudget, true, seenIds)
    );

    let branches = [];
    let foldedDone = [];
    if (!isMulti) {
      branches = all;
    } else {
      for (const br of all) {
        const userOpened = N.state.subSwarmExpanded.get(br.swarmId) === true;
        if (br.isHot || userOpened) branches.push(br);
        else foldedDone.push(br);
      }
    }

    const foldedAcc = foldedDone.reduce((s, b) => s + (b.subtreeAcceptedTasks || 0), 0);
    const foldedTot = foldedDone.reduce((s, b) => s + (b.subtreeTaskCount || 0), 0);
    const foldedTok = foldedDone.reduce((s, b) => s + (b.tokenTotal || 0), 0);
    const hasFailed = all.some((b) => b.bucket === 'failed');
    const hasBlocked = all.some((b) => b.bucket === 'blocked');
    const hasRunning = all.some((b) => b.bucket === 'running');
    const dockBucket = hasFailed ? 'failed' : hasBlocked ? 'blocked' : hasRunning ? 'running' : 'ok';

    const dock = {
      taskName: dockKey,
      bucket: dockBucket,
      branches,
      foldedDone,
      foldedExpanded: N.state.foldedDoneExpanded.has(dockKey),
      foldedStatLabel: foldedTot > 0 ? `${foldedAcc}/${foldedTot} ✓` : `${foldedDone.length} done ✓`,
      foldedTokenLabel: foldedTok > 0 ? formatTokens(foldedTok) : '',
    };
    dock.sig = buildDockSig(dock);
    return dock;
  }

  function renderSwarmGraph(sw, tasks, accords, pendingSet, immediate) {
    ensureUiState();
    const nodes = [];
    const edges = [];
    const usageIdx = buildUsageIndex(N.state.swarmUsage);
    const parentTreeNode = N.state.swarmTree ? findTreeNode(N.state.swarmTree, sw.swarm_id) : null;
    const memberTaskCounts = new Map();
    for (const t of tasks) {
      if (t.assignee) memberTaskCounts.set(t.assignee, (memberTaskCounts.get(t.assignee) || 0) + 1);
    }
    let hasSubSwarmDock = false;

    for (const t of tasks) {
      const hasAttn = Boolean(t.assignee && pendingSet.has(t.assignee));
      const bucket = taskBucket(t, hasAttn);
      const dissent = hasBlockingDissent(t);
      const genNum = t.generation || 1;
      const genLabel = `g${genNum}`;
      const isRetry = genNum > 1;
      const genTag = isRetry ? `${genLabel} · ` : '';
      const isReady = N.state.activeSwarmReady.includes(t.name);
      const statusWord = hasAttn
        ? 'Needs approval'
        : dissent && (t.status === 'reported' || t.status === 'reviewed')
          ? 'Dissent'
          : (!t.assignee && isReady)
            ? 'Ready'
            : formatStatusLabel(t.status);
      const member = t.assignee ? (sw.members?.[t.assignee] || null) : null;
      const modelDisplay = resolveMemberModelDisplay(member);
      const modelTag = compactModelTag(modelDisplay);
      const witnessPips = buildWitnessPips(t);
      const durationLabel = taskDurationLabel(t, sw.status);
      const convId = member?.conversation_id || '';
      const childIds = collectTaskChildSwarmIds(sw, t, parentTreeNode);
      const dock = childIds.length
        ? buildDockFromChildIds(t.name, childIds, sw, parentTreeNode, usageIdx, 4, new Set([sw.swarm_id]))
        : null;
      if (dock) hasSubSwarmDock = true;
      const childId = childIds.length ? childIds[childIds.length - 1] : '';
      const subSwarmBadge = (!dock && childId) ? formatSubSwarmBadge(sw, childId) : '';
      const memberTok = t.assignee ? (usageIdx.byMember.get(t.assignee) || 0) : 0;
      const sharedCount = t.assignee ? (memberTaskCounts.get(t.assignee) || 1) : 1;
      const childTokSum = childIds.reduce((s, cid) => s + subtreeTokenTotal(cid, null, usageIdx), 0);
      const displayTok = memberTok + childTokSum;
      const tokenLabel = displayTok > 0 ? formatTokens(displayTok) : '';
      let tokTip = '';
      if (displayTok > 0) {
        const tokNotes = [];
        if (childTokSum > 0) tokNotes.push(`worker ${formatTokens(memberTok)} + sub-swarms ${formatTokens(childTokSum)}`);
        if (sharedCount > 1) tokNotes.push(`shared across ${sharedCount} @${t.assignee} tasks`);
        tokTip = `\nTokens: ${formatTokens(displayTok)}${tokNotes.length ? ` (${tokNotes.join('; ')})` : ''}`;
      }
      const telParts = [];
      if (modelDisplay || modelTag) telParts.push(`Model: ${modelDisplay || modelTag}`);
      if (durationLabel) telParts.push(`Duration: ${durationLabel}`);
      telParts.push(`Gen: ${genLabel}${isRetry ? ' (retry)' : ''}`);
      const telTip = telParts.length ? `\n${telParts.join(' · ')}` : '';
      const witTip = witnessPips.length
        ? `\nWitnesses: ${witnessPips.map((p) => `@${p.name} (${p.state})`).join(', ')}`
        : '';
      const subtitle = t.assignee
        ? `@${t.assignee} · ${genTag}${statusWord}`
        : `${genTag}${statusWord}`;
      nodes.push({
        key: `task:${t.name}`,
        kind: 'task',
        id: t.name,
        shape: 'rect',
        dense: true,
        title: t.name,
        subtitle,
        tooltip: `${t.name} — ${subtitle}${telTip}${witTip}${tokTip}${childIds.length ? `\nChild swarms: ${childIds.length} (click dock below to expand inline)` : ''}${t.purpose ? `\n${trim(t.purpose, 140)}` : ''}${convId ? '\nDouble-click to open chat' : ''}`,
        bucket,
        convId,
        modelTag,
        witnessPips,
        tokenLabel,
        durationLabel,
        genLabel,
        isRetry,
        subSwarmId: dock ? '' : childId,
        subSwarmBadge,
        dock,
      });
    }

    for (const a of accords) {
      const isSealed = a.privacy === 'sealed_paillier';
      const win = accordWinner(a);
      const bucket = accordBucket(a);
      const subtitle = win
        ? `Winner: ${win}`
        : `${accordVoterCount(a)}/${(a.voters || []).length} voted`;
      nodes.push({
        key: `accord:${a.gate_id}`,
        kind: 'accord',
        id: a.gate_id,
        shape: 'hex',
        accordType: isSealed ? 'sealed' : 'public',
        title: a.gate_id,
        subtitle,
        tooltip: `Accord ${a.gate_id} (${isSealed ? 'Sealed Paillier' : 'Public'}) — ${subtitle}`,
        bucket,
      });
    }

    let hasHandoff = false;
    let hasEvidence = false;
    let hasGate = false;

    for (const a of accords) {
      for (const evTask of (a.evidence_tasks || [])) {
        hasEvidence = true;
        edges.push({
          key: `task:${evTask}->accord:${a.gate_id}:evidence`,
          from: `task:${evTask}`,
          to: `accord:${a.gate_id}`,
          kind: 'evidence',
          label: 'evidence',
          isBranchCondition: false,
        });
      }
    }
    for (const t of tasks) {
      for (const dep of taskUpstreamDeps(t)) {
        hasHandoff = true;
        const branch = Boolean(dep.outcome && dep.outcome !== 'accepted');
        edges.push({
          key: `task:${dep.name}->task:${t.name}:handoff`,
          from: `task:${dep.name}`,
          to: `task:${t.name}`,
          kind: 'handoff',
          label: branch ? dep.outcome : '',
          isBranchCondition: branch,
        });
      }
      for (const gd of (t.gate_deps || [])) {
        hasGate = true;
        const lbl = gd.option_id || '';
        edges.push({
          key: `accord:${gd.gate_id}->task:${t.name}:gate`,
          from: `accord:${gd.gate_id}`,
          to: `task:${t.name}`,
          kind: 'gate',
          label: lbl || 'gate',
          isBranchCondition: Boolean(lbl),
        });
      }
    }

    const legend = [];
    if (hasHandoff) legend.push({ swatch: '<span class="leg-line"></span>', label: 'Task handoff' });
    if (hasEvidence) legend.push({ swatch: '<span class="leg-line dot"></span>', label: 'Evidence attestation' });
    if (hasGate || accords.length) legend.push({ swatch: '<span class="leg-hex"></span>', label: 'Accord gate' });
    if (hasSubSwarmDock) legend.push({ swatch: '<span class="leg-line dot"></span>', label: 'Child swarm dock' });

    const filtered = N.state.overviewScope === 'issues' || Boolean(qs('ov-task-filter-text')?.value);
    ensureGraph().update({
      graphId: `swarm:${sw.swarm_id}`,
      nodes,
      edges,
      legend,
      selectedKey: N.state.selectedSwarmItem ? `${N.state.selectedSwarmItem.kind}:${N.state.selectedSwarmItem.id}` : null,
      emptyText: filtered ? 'No tasks or Accords match this view.' : 'No tasks or Accords declared yet.',
    }, { immediate });
  }

  function renderSwarmList(sw) {
    const box = qs('sw-ov-list-view');
    if (!box || !sw) return;
    const { tasks, accords, pendingSet } = filteredSwarmItems(sw);
    const filtered = N.state.overviewScope === 'issues' || Boolean(qs('ov-task-filter-text')?.value);
    if (!tasks.length && !accords.length) {
      box.innerHTML = `<p class="empty-hint">${filtered ? 'No tasks or Accords match this view.' : 'No tasks or Accords declared yet.'}</p>`;
      return;
    }

    let html = '';
    if (tasks.length) {
      if (accords.length) html += '<div class="list-group-label">Tasks</div>';
      html += tasks.map((t) => {
        const hasAttn = Boolean(t.assignee && pendingSet.has(t.assignee));
        const bucket = taskBucket(t, hasAttn);
        const sel = N.state.selectedSwarmItem?.kind === 'task' && N.state.selectedSwarmItem.id === t.name;
        const gen = (t.generation || 1) > 1 ? ` · attempt ${t.generation}` : '';
        const rev = (t.reviews || []).length ? ` · ${t.reviews.length} review${t.reviews.length === 1 ? '' : 's'}` : '';
        const statusTxt = hasAttn ? 'Needs approval' : (hasBlockingDissent(t) && ['reported', 'reviewed'].includes(t.status) ? 'Dissent' : formatStatusLabel(t.status));
        return `
          <div class="flat-row${sel ? ' selected' : ''}" role="button" tabindex="0" aria-pressed="${sel}" data-pick-kind="task" data-pick-id="${esc(t.name)}">
            <div class="flat-row-lead">
              ${glyphHtml(glyphIdForBucket(bucket), toneForBucket(bucket), 13)}
              <div class="flat-row-main">
                <div class="flat-row-title">${esc(t.name)}</div>
                <div class="flat-row-sub tnum">${t.assignee ? '@' + esc(t.assignee) : 'Unclaimed'}${gen}${rev}</div>
              </div>
            </div>
            <div class="flat-row-right">
              <span class="pill ${pillClassForBucket(bucket)}">${esc(statusTxt)}</span>
            </div>
          </div>
        `;
      }).join('');
    }
    if (accords.length) {
      if (tasks.length) html += '<div class="list-group-label">Accords</div>';
      html += accords.map((a) => {
        const isSealed = a.privacy === 'sealed_paillier';
        const bucket = accordBucket(a);
        const sel = N.state.selectedSwarmItem?.kind === 'accord' && N.state.selectedSwarmItem.id === a.gate_id;
        const win = accordWinner(a);
        const sub = win
          ? `Winner: ${win}${isSealed ? ' · Sealed' : ''}`
          : `${accordVoterCount(a)}/${(a.voters || []).length} voted${isSealed ? ' · Sealed Paillier' : ''}`;
        return `
          <div class="flat-row${sel ? ' selected' : ''}" role="button" tabindex="0" aria-pressed="${sel}" data-pick-kind="accord" data-pick-id="${esc(a.gate_id)}">
            <div class="flat-row-lead">
              ${glyphHtml(glyphIdForBucket(bucket, { sealed: isSealed }), toneForBucket(bucket, { sealed: isSealed, accord: true }), 13)}
              <div class="flat-row-main">
                <div class="flat-row-title">${esc(a.gate_id)}</div>
                <div class="flat-row-sub tnum">${esc(sub)}</div>
              </div>
            </div>
            <div class="flat-row-right">
              <span class="pill ${pillClassForBucket(bucket, { sealed: isSealed, accord: true })}">${esc(formatStatusLabel(a.phase || 'open'))}</span>
            </div>
          </div>
        `;
      }).join('');
    }

    box.innerHTML = html;
    box.querySelectorAll('[data-pick-kind]').forEach((row) => {
      const pick = () => {
        N.state.selectedSwarmItem = { kind: row.dataset.pickKind, id: row.dataset.pickId };
        renderSwarmList(sw);
        renderSwarmDetailInspector();
      };
      row.addEventListener('click', pick);
      row.addEventListener('keydown', (e) => {
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault();
          pick();
        }
      });
    });
  }

  function buildTaskDiagnosePrompt(sw, t) {
    const dissents = (t.reviews || [])
      .filter((r) => (typeof r.dissent === 'boolean' ? r.dissent : String(r.verdict || '').toLowerCase() === 'dissent'))
      .map((r) => `- @${r.witness}: ${trim(redactPaths(r.assessment || r.rationale || 'dissented'), 260)}`);
    const lines = [
      `Diagnose Nectere task "${t.name}" in swarm "${sw.title || sw.swarm_id}".`,
      `- Status: ${t.status} (generation ${t.generation || 1})`,
      `- Assignee: ${t.assignee ? '@' + t.assignee : 'unclaimed'}`,
    ];
    if (t.resolution_reason) lines.push(`- Resolution reason: ${redactPaths(t.resolution_reason)}`);
    if (t.missing_obligations?.length) lines.push(`- Missing obligations: ${t.missing_obligations.join('; ')}`);
    if (dissents.length) lines.push(`- Blocking witness dissents:\n${dissents.join('\n')}`);
    if (t.result_hash) lines.push(`- Result hash: ${t.result_hash.slice(0, 16)}`);
    lines.push('Inspect the root cause and recommend (or execute, if coordinator) the minimal next step to unblock or resolve it.');
    return lines.join('\n');
  }

  function renderSwarmDetailInspector() {
    const sw = N.state.activeSwarm;
    const split = qs('sw-workspace-split');
    const panel = qs('sw-inspector-panel');
    const title = qs('sw-detail-title');
    const body = qs('sw-detail-body');
    const chatBtn = qs('btn-sw-inspector-chat');
    const sel = N.state.selectedSwarmItem;

    const close = () => {
      panel?.classList.add('hidden');
      chatBtn?.classList.add('hidden');
      split?.classList.remove('has-inspector');
      N.ui.syncSheetBodyPadding();
    };

    if (!sel || !sw || !panel || !body) {
      close();
      return;
    }

    if (sel.kind === 'task') {
      const t = sw.tasks?.[sel.id];
      if (!t) {
        close();
        return;
      }
      panel.classList.remove('hidden');
      split?.classList.add('has-inspector');
      N.ui.syncSheetBodyPadding();
      title.textContent = t.name;

      const convId = t.assignee ? sw.members?.[t.assignee]?.conversation_id : '';
      if (convId) {
        chatBtn.classList.remove('hidden');
        chatBtn.textContent = `Open @${t.assignee} ↗`;
        chatBtn.onclick = () => N.api.openConversation(convId);
      } else {
        chatBtn.classList.add('hidden');
      }

      const pendingSet = pendingMembersSet(sw);
      const bucket = taskBucket(t, Boolean(t.assignee && pendingSet.has(t.assignee)));
      let calloutHtml = '';
      if (bucket === 'failed' || bucket === 'blocked') {
        const msg = hasBlockingDissent(t)
          ? 'Blocking witness dissent recorded.'
          : t.resolution_reason
            ? redactPaths(t.resolution_reason)
            : `Task is ${formatStatusLabel(t.status).toLowerCase()}.`;
        calloutHtml = `
          <div class="inspector-callout${bucket === 'blocked' ? ' warn' : ''}">
            <span>${esc(msg)}</span>
            <button type="button" class="btn-secondary btn-sm" id="btn-sw-diagnose">Ask Antigravity to diagnose</button>
          </div>
        `;
      }

      const primaryRows = [
        ['Status', `${formatStatusLabel(t.status)}${(t.generation || 1) > 1 ? ` (attempt ${t.generation})` : ''}`],
        ['Assignee', t.assignee ? `@${t.assignee}` : 'Unclaimed'],
        ['Witnesses', (t.required_witnesses || []).map((w) => `@${w}`).join(', ') || 'None'],
      ];
      if (t.purpose) primaryRows.push(['Purpose', t.purpose]);
      if (t.acceptance_criteria) primaryRows.push(['Acceptance', t.acceptance_criteria]);
      if (t.missing_obligations?.length) primaryRows.push(['Missing', t.missing_obligations.join(' · ')]);

      let ownedPathsRow = '';
      if (t.owned_paths?.length) {
        const chips = t.owned_paths.map((p) => {
          const uri = N.api.resolveOwnedPathUri(p, sw.workspace_uris);
          return uri
            ? `<button type="button" class="path-chip mono" data-open-file="${esc(uri)}" title="Open in native viewer">${esc(p)} ↗</button>`
            : `<span class="pill mono">${esc(p)}</span>`;
        }).join('');
        ownedPathsRow = `<div class="kv-k">Paths</div><div class="kv-v"><div class="path-chips">${chips}</div></div>`;
      }

      const artDigests = Object.entries(t.artifacts || {})
        .map(([slot, ref]) => `${slot}: ${(ref.Digest || ref.digest || '').slice(0, 14)}`)
        .join(', ');
      const techRows = [
        ['Dissent policy', t.dissent_policy || 'block'],
        ['Cost tier', t.cost_tier || 'default'],
        ['Protocol ID', t.protocol_id || '—'],
        ['Protocol head', t.protocol_head || '—'],
        ['Result hash', t.result_hash || '—'],
        ['Artifacts', artDigests || '—'],
      ];

      let html = calloutHtml + '<div class="kv-grid">' + primaryRows.map(([k, v]) =>
        `<div class="kv-k">${esc(k)}</div><div class="kv-v">${esc(redactPaths(v))}</div>`
      ).join('') + ownedPathsRow + '</div>';

      if (t.reviews?.length) {
        html += '<div class="sub-heading">Witness reviews</div>';
        html += t.reviews.map((r) => {
          const isDissent = typeof r.dissent === 'boolean' ? r.dissent : String(r.verdict || '').toLowerCase() === 'dissent';
          const hash = r.receipt_hash || r.review_hash || '';
          const note = r.assessment || r.rationale || '';
          return `
            <div class="event-row">
              <div class="event-head">
                <span>@${esc(r.witness)} <span class="pill ${isDissent ? 'pill-err' : 'pill-ok'}">${isDissent ? 'Dissent' : 'Approved'}</span></span>
                ${hash ? `<span class="muted-text mono">${esc(hash.slice(0, 10))}</span>` : ''}
              </div>
              ${note ? `<div class="event-detail">${esc(redactPaths(note))}</div>` : ''}
            </div>
          `;
        }).join('');
      }

      if (t.report_summary) {
        html += `<div class="sub-heading">Work report</div><pre class="output-pre">${esc(redactPaths(t.report_summary))}</pre>`;
      }

      html += `
        <details class="disclosure-inline">
          <summary class="disclosure-link">Technical details</summary>
          <div class="kv-grid" style="margin-top:8px;margin-bottom:0;">
            ${techRows.map(([k, v]) => `<div class="kv-k">${esc(k)}</div><div class="kv-v mono">${esc(String(v))}</div>`).join('')}
          </div>
        </details>
      `;

      body.innerHTML = html;
      qs('btn-sw-diagnose')?.addEventListener('click', () => {
        N.api.handoffToChat({
          prompt: buildTaskDiagnosePrompt(sw, t),
          targetConvId: sw.coordinator_conversation_id || convId || N.api.currentConvId(),
          title: `Diagnose ${t.name}`,
        });
      });
      body.querySelectorAll('[data-open-file]').forEach((btn) => {
        btn.addEventListener('click', () => N.api.openWorkspaceFile(btn.dataset.openFile));
      });
      return;
    }

    if (sel.kind === 'accord') {
      chatBtn.classList.add('hidden');
      const a = sw.accords?.[sel.id];
      if (!a) {
        close();
        return;
      }
      panel.classList.remove('hidden');
      split?.classList.add('has-inspector');
      N.ui.syncSheetBodyPadding();

      const isSealed = a.privacy === 'sealed_paillier';
      const win = accordWinner(a);
      const outHash = accordOutcomeHash(a);
      const bucket = accordBucket(a);
      title.textContent = a.gate_id;

      let calloutHtml = '';
      if (bucket === 'failed') {
        calloutHtml = `
          <div class="inspector-callout">
            <span>Accord ${esc(formatStatusLabel(a.phase).toLowerCase())}.</span>
            <button type="button" class="btn-secondary btn-sm" id="btn-sw-accord-diagnose">Ask Antigravity to diagnose</button>
          </div>
        `;
      }

      const primaryRows = [
        ['Status', formatStatusLabel(a.phase || 'open')],
        ['Privacy', isSealed ? 'Sealed Paillier' : 'Public'],
        ['Voters', (a.voters || []).map((v) => `@${v}`).join(', ') || '—'],
      ];
      if (win) primaryRows.splice(1, 0, ['Winner', win]);
      if (a.purpose) primaryRows.push(['Purpose', a.purpose]);

      let html = calloutHtml + '<div class="kv-grid">' + primaryRows.map(([k, v]) =>
        `<div class="kv-k">${esc(k)}</div><div class="kv-v">${esc(String(v))}</div>`
      ).join('') + '</div>';

      if (a.options?.length) {
        html += '<div class="sub-heading">Options &amp; tally</div>';
        const tallyByOpt = {};
        for (const t of (a.outcome?.tallies || [])) tallyByOpt[t.option_id] = t;
        html += a.options.map((o) => {
          const t = tallyByOpt[o.id];
          const isWin = win === o.id;
          const dq = t?.disqualification_reasons?.length ? `Disqualified: ${t.disqualification_reasons.join(', ')}` : '';
          const guardNote = o.require_evidence_tasks?.length
            ? `Requires ${o.require_evidence_tasks.join(', ')}${t ? ` (${t.guard_passed ? 'passed' : 'failed'})` : ''}`
            : '';
          const detailLine = [guardNote, dq].filter(Boolean).join(' · ');
          return `
            <div class="event-row">
              <div class="event-head">
                <span><strong>${esc(o.id)}</strong>${o.title && o.title !== o.id ? ` — ${esc(o.title)}` : ''}</span>
                ${t ? `<span class="pill tnum ${isWin ? 'pill-ok' : (dq || t.veto_effective) ? 'pill-err' : ''}">${t.approve_count} vote${t.approve_count === 1 ? '' : 's'}${t.veto_effective ? ' · Vetoed' : ''}</span>` : ''}
              </div>
              ${detailLine ? `<div class="event-detail">${esc(detailLine)}</div>` : ''}
            </div>
          `;
        }).join('');
      }

      if (a.ballots?.length) {
        html += '<div class="sub-heading">Cast ballots</div>';
        html += a.ballots.map((b) => `
          <div class="event-row">
            <div class="event-head">
              <span>@${esc(b.voter)} ${b.sealed ? '<span class="pill pill-sealed">Sealed ballot</span>' : `<span class="pill pill-info">${esc(b.option_id || '')}</span>`}</span>
              <span class="muted-text mono">${esc((b.receipt_hash || '').slice(0, 10))}</span>
            </div>
            ${b.rationale ? `<div class="event-detail">${esc(b.rationale)}</div>` : ''}
          </div>
        `).join('');
      }

      if (a.vetoes?.length) {
        html += '<div class="sub-heading">Vetoes</div>';
        html += a.vetoes.map((v) => `
          <div class="event-row">
            <div class="event-head">
              <span>@${esc(v.voter)} vetoed <strong>${esc(v.option_id)}</strong></span>
              <span class="muted-text mono">${esc((v.receipt_hash || '').slice(0, 10))}</span>
            </div>
            ${v.reason ? `<div class="event-detail">${esc(v.reason)}</div>` : ''}
          </div>
        `).join('');
      }

      html += `
        <details class="disclosure-inline">
          <summary class="disclosure-link">Technical details</summary>
          <div class="kv-grid" style="margin-top:8px;margin-bottom:0;">
            <div class="kv-k">Outcome hash</div><div class="kv-v mono">${esc(outHash || '—')}</div>
            <div class="kv-k">Rules</div><div class="kv-v mono">veto=${Boolean(a.allow_veto)} · proposals=${Boolean(a.allow_proposals)}${isSealed ? ` · proof_ok=${Boolean(a.sealed_proof_ok)}` : ''}</div>
          </div>
        </details>
      `;

      body.innerHTML = html;
      qs('btn-sw-accord-diagnose')?.addEventListener('click', () => {
        N.api.handoffToChat({
          prompt: `Diagnose ${a.phase} Accord "${a.gate_id}" in swarm "${sw.title || sw.swarm_id}" (${a.purpose || 'decision gate'}). Summarize ballot/veto conflicts and suggest how to resolve.`,
          targetConvId: sw.coordinator_conversation_id || N.api.currentConvId(),
          title: `Diagnose Accord ${a.gate_id}`,
        });
      });
    }
  }

  function closeSwarmInspector() {
    if (!N.state.selectedSwarmItem) return false;
    N.state.selectedSwarmItem = null;
    ensureGraph().setSelectedKey(null);
    renderSwarmDetailInspector();
    if (N.state.activeSwarm && N.state.overviewMode === 'list') {
      renderSwarmList(N.state.activeSwarm);
    }
    requestAnimationFrame(() => ensureGraph().resize());
    return true;
  }

  // ==================== TWO-PLANE BOARD (INCREMENTAL APPEND) ====================

  function buildBoardEntryHtml(e) {
    if (e.kind === 'system') {
      return `
        <article class="board-entry system-line" data-seq="${e.seq}">
          <span>${esc(redactPaths(e.text || formatActionLabel(e.action || 'system')))}</span>
          <span class="board-time tnum">#${e.seq} · ${esc(formatShortTime(e.timestamp))}</span>
        </article>
      `;
    }
    const isCommit = e.kind === 'commitment';
    let extraClass = '';
    if (isCommit) {
      const act = (e.action || '').toLowerCase();
      const txt = (e.text || '').toLowerCase();
      if (act.includes('accept') || act.includes('resolved') || (act.includes('witness') && txt.includes('approved'))) extraClass = 'verdict-ok';
      else if (act.includes('reject') || act.includes('dissent') || act.includes('veto') || (act.includes('witness') && txt.includes('dissented'))) extraClass = 'verdict-err';
      else if (act.includes('sealed')) extraClass = 'verdict-sealed';
    }
    const pillCls = extraClass === 'verdict-ok' ? 'pill-ok' : extraClass === 'verdict-err' ? 'pill-err' : extraClass === 'verdict-sealed' ? 'pill-sealed' : 'pill-info';
    const badge = isCommit ? `<span class="pill ${pillCls}">${esc(formatActionLabel(e.action))}</span>` : '';
    const refs = [
      e.task_name ? `<button type="button" class="board-ref-btn mono" data-board-jump-kind="task" data-board-jump-id="${esc(e.task_name)}">${esc(e.task_name)}</button>` : '',
      e.accord_gate_id ? `<button type="button" class="board-ref-btn mono" data-board-jump-kind="accord" data-board-jump-id="${esc(e.accord_gate_id)}">${esc(e.accord_gate_id)}</button>` : '',
    ].filter(Boolean).join(' ');

    const metaParts = [];
    if (e.receipt_hash) metaParts.push(`receipt ${e.receipt_hash.slice(0, 14)}`);
    if (e.head) metaParts.push(`head ${e.head.slice(0, 14)}`);
    if (e.digest) metaParts.push(`sha256 ${e.digest.slice(0, 14)}`);
    if (metaParts.length && e.mentions?.length) metaParts.push(`to ${e.mentions.map((m) => `@${m}`).join(', ')}`);

    return `
      <article class="board-entry${isCommit ? ' commitment ' + extraClass : ''}" data-seq="${e.seq}">
        <div class="board-head">
          <div class="board-head-left">
            <span class="board-author">@${esc(e.author)}</span>
            ${badge}
            ${refs}
          </div>
          <span class="board-time tnum">#${e.seq} · ${esc(formatShortTime(e.timestamp))}</span>
        </div>
        <div class="board-body">${highlightMentions(esc(redactPaths(e.text || '')))}</div>
        ${metaParts.length ? `
          <details class="board-meta-details">
            <summary>Metadata</summary>
            <div class="board-meta-line mono">${esc(metaParts.join(' · '))}</div>
          </details>` : ''}
      </article>
    `;
  }

  function renderSwarmBoard() {
    const sw = N.state.activeSwarm;
    const feed = qs('board-feed');
    if (!sw || !feed) return;

    const memberNames = Object.keys(sw.members || {}).sort();
    const dlSig = memberNames.join(',');
    if (dlSig !== N.state.boardDatalistSig) {
      N.state.boardDatalistSig = dlSig;
      const dl = qs('board-members-datalist');
      if (dl) dl.innerHTML = memberNames.map((m) => `<option value="@${esc(m)}">`).join('');
    }

    const rawQ = (qs('board-filter-text')?.value || '').trim().toLowerCase();
    const tokens = rawQ ? rawQ.split(/\s+/) : [];
    const authorToken = tokens.find((tok) => tok.startsWith('@') && tok.length > 1 && memberNames.some((m) => `@${m.toLowerCase()}` === tok));
    const authorMatch = authorToken ? authorToken.slice(1) : '';
    const textMatch = tokens.filter((tok) => tok !== authorToken).join(' ');

    const filtered = N.state.boardEntries.filter((e) => {
      if (N.state.boardKind === 'commitment' && e.kind !== 'commitment') return false;
      if (N.state.boardKind === 'chat' && e.kind !== 'chat') return false;
      if (authorMatch && String(e.author || '').toLowerCase() !== authorMatch) return false;
      if (textMatch) {
        const hay = `@${e.author} ${e.action || ''} ${e.task_name || ''} ${e.accord_gate_id || ''} ${e.text || ''}`.toLowerCase();
        if (!hay.includes(textMatch)) return false;
      }
      return true;
    });

    const winBar = qs('board-window-bar');
    const winInfo = qs('board-window-info');
    const btnShowAll = qs('btn-board-show-all');

    if (!filtered.length) {
      N.state.boardRenderedKey = '';
      N.state.boardRenderedSeq = 0;
      winBar?.classList.add('hidden');
      qs('btn-board-jump-latest')?.classList.add('hidden');
      feed.innerHTML = '<p class="empty-hint">No board entries match this filter.</p>';
      return;
    }

    const windowSize = 200;
    const clipped = !N.state.boardShowAll && filtered.length > windowSize;
    const visible = clipped ? filtered.slice(-windowSize) : filtered;
    if (filtered.length > windowSize) {
      winBar?.classList.remove('hidden');
      if (winInfo) {
        winInfo.textContent = clipped
          ? `Showing latest ${visible.length} of ${filtered.length} entries`
          : `Showing all ${filtered.length} entries`;
      }
      if (btnShowAll) {
        btnShowAll.textContent = clipped ? `Show all ${filtered.length}` : `Show latest ${windowSize}`;
      }
    } else {
      winBar?.classList.add('hidden');
    }

    const filterKey = `${sw.swarm_id}|${N.state.boardKind}|${rawQ}|${N.state.boardShowAll}`;
    const tailSeq = visible[visible.length - 1].seq;

    if (filterKey === N.state.boardRenderedKey && N.state.boardRenderedSeq > 0) {
      if (tailSeq === N.state.boardRenderedSeq) return;
      const fresh = visible.filter((e) => e.seq > N.state.boardRenderedSeq);
      if (fresh.length) {
        const tpl = document.createElement('template');
        tpl.innerHTML = fresh.map(buildBoardEntryHtml).join('');
        feed.appendChild(tpl.content);
        if (clipped) {
          while (feed.children.length > windowSize) feed.removeChild(feed.firstElementChild);
        }
        N.state.boardRenderedSeq = tailSeq;
      }
    } else {
      feed.innerHTML = visible.map(buildBoardEntryHtml).join('');
      N.state.boardRenderedKey = filterKey;
      N.state.boardRenderedSeq = tailSeq;
    }

    if (N.state.boardAutoScroll) {
      feed.scrollTop = feed.scrollHeight;
      qs('btn-board-jump-latest')?.classList.add('hidden');
    }
  }

  // ==================== MEMBERS (COMPACT EXPANDABLE ROWS) ====================

  function isInteractingWithMemberSelect() {
    const list = qs('members-list');
    const active = document.activeElement;
    return Boolean(list && active && list.contains(active) && active.tagName === 'SELECT');
  }

  function renderSwarmMembers() {
    const sw = N.state.activeSwarm;
    const list = qs('members-list');
    if (!sw || !list || isInteractingWithMemberSelect()) return;

    const orderRank = { working: 0, waiting: 1, killed: 2 };
    const allMembers = Object.values(sw.members || {}).sort((a, b) => {
      if (a.name === 'coordinator') return -1;
      if (b.name === 'coordinator') return 1;
      const ra = orderRank[a.state] ?? 1;
      const rb = orderRank[b.state] ?? 1;
      return ra !== rb ? ra - rb : a.name.localeCompare(b.name);
    });

    const stFilter = N.state.memberStateFilter;
    const q = (qs('mem-filter-text')?.value || '').trim().toLowerCase();
    const filterActive = stFilter !== 'all' || Boolean(q);
    qs('members-toolbar')?.classList.toggle('hidden', allMembers.length <= 4 && !filterActive);

    const activeTasksByAssignee = {};
    for (const t of Object.values(sw.tasks || {})) {
      if (t.assignee && (t.status === 'active' || t.status === 'reported')) {
        activeTasksByAssignee[t.assignee] = t;
      }
    }

    const filtered = allMembers.filter((m) => {
      if (stFilter === 'working' && m.state !== 'working') return false;
      if (q) {
        const leased = activeTasksByAssignee[m.name]?.name || '';
        const hay = `@${m.name} ${m.role} ${m.model_label || ''} ${m.bucket_id || ''} ${m.original_model || ''} ${leased} ${m.state || ''}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });

    const expandedKey = Array.from(N.state.expandedMembers).sort().join(',');
    const modelsSig = N.state.models.map((x) => `${x.model_enum || ''}:${x.bucket_id || ''}:${x.unit || ''}:${x.quota_known ? Math.round(x.quota_pct || 0) : ''}:${x.frozen ? 1 : 0}:${x.verifier_reserve_active ? 1 : 0}:${x.disabled ? 1 : 0}:${x.serving_pool || ''}:${x.congestion_stale ? '' : (x.congestion_bucket || '')}`).join(';');
    const memberSig = filtered.map((m) => `${m.name}:${m.state}:${m.model_enum || ''}:${m.model_label || ''}:${m.bucket_id || ''}:${m.fallback_from_3p ? 1 : 0}:${m.original_model || ''}:${m.horizontal_switches || 0}:${activeTasksByAssignee[m.name]?.name || ''}`).join(',');
    const sig = `${sw.swarm_id}|${sw.updated_at || ''}|${stFilter}|${q}|${modelsSig}|${expandedKey}|${memberSig}`;
    if (sig === N.state.lastMembersRenderSig) return;
    N.state.lastMembersRenderSig = sig;

    if (!filtered.length) {
      list.innerHTML = '<p class="empty-hint">No members match this filter.</p>';
      return;
    }

    list.innerHTML = filtered.map((m) => {
      const leased = activeTasksByAssignee[m.name];
      const isCoord = m.name === 'coordinator';
      const isAlive = m.state !== 'killed';
      const expanded = N.state.expandedMembers.has(m.name);
      const bucket = m.state === 'working' ? 'running' : m.state === 'waiting' ? 'waiting' : 'cancelled';
      const curModel = m.model_label || m.agent || 'Default model';
      const modelMeta = resolveModelMeta(N.state.models, m.model_enum, m.model_label, m.bucket_id);
      const modelTip = formatModelTooltip(modelMeta);
      const modelCompact = modelMeta ? formatModelMetaCompact(modelMeta) : '';
      const modelShort = shortModelLabel(curModel);
      const modelDisplay = modelCompact ? `${modelShort} [${modelCompact}]` : modelShort;
      const modelSpanHtml = modelTip
        ? `<span class="member-model-label" title="${esc(modelTip)}">${esc(modelDisplay)}</span>`
        : esc(modelDisplay);

      const subRest = [];
      if (leased) subRest.push(leased.name);
      else subRest.push(formatStatusLabel(m.state || 'waiting'));
      if (m.transport === 'comlink') subRest.push('Comlink');
      const subLineHtml = `${modelSpanHtml}${subRest.length ? esc(` · ${subRest.join(' · ')}`) : ''}`;

      const fallbackTip = m.original_model
        ? `Fallback from ${m.original_model} to Google (${curModel}) due to 3P quota exhaustion`
        : `Fallback from 3P to Google (${curModel}) due to 3P quota exhaustion`;
      const fallbackBadgeHtml = m.fallback_from_3p
        ? `<span class="pill pill-warn" title="${esc(fallbackTip)}">3P→G</span>`
        : '';

      let drawerHtml = '';
      if (expanded) {
        let modelCtrl = `<span class="muted-text"${modelTip ? ` title="${esc(modelTip)}"` : ''}>${esc(curModel)}${modelCompact ? ` [${esc(modelCompact)}]` : ''}</span>`;
        if (!isCoord && isAlive && N.state.models.length) {
          const isCurOption = (x) => x.label === curModel || (m.model_enum && x.model_enum === m.model_enum);
          const prevModelVal = modelMeta ? (modelMeta.label || modelMeta.model_enum || curModel) : curModel;
          const opts = [];
          if (!N.state.models.some(isCurOption)) {
            const curOptLabel = modelCompact ? `${curModel} [${modelCompact}]` : curModel;
            opts.push(`<option value="${esc(curModel)}" selected${modelTip ? ` title="${esc(modelTip)}"` : ''}>${esc(curOptLabel)}</option>`);
          }
          for (const mod of N.state.models) {
            const optVal = mod.label || mod.model_enum || '';
            const optText = formatModelOptionLabel(mod) || optVal;
            const optTip = formatModelTooltip(mod);
            opts.push(`<option value="${esc(optVal)}"${isCurOption(mod) ? ' selected' : ''}${optTip ? ` title="${esc(optTip)}"` : ''}>${esc(optText)}</option>`);
          }
          modelCtrl = `
            <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;">
              <label for="mod-sel-${esc(m.name)}">Model</label>
              <select id="mod-sel-${esc(m.name)}" class="model-select" data-mem-model="${esc(m.name)}" data-prev-model="${esc(prevModelVal)}"${modelTip ? ` title="${esc(modelTip)}"` : ''}>${opts.join('')}</select>
            </div>
          `;
        }
        const metaRows = [
          ['State', formatStatusLabel(m.state || 'waiting'), false],
          ['Workspace', m.worktree?.branch ? `worktree (${m.worktree.branch})` : (m.workspace_mode || 'inherit'), true],
          ['Wake mode', m.wake_mode || 'mentions', true],
          ['Public ID', m.public_id ? `${m.public_id.slice(0, 18)}…` : '—', true],
        ];
        const effBucket = m.bucket_id || modelMeta?.bucket_id || '';
        if (effBucket) metaRows.push(['Bucket', effBucket, true]);
        if (m.fallback_from_3p) {
          metaRows.push(['3P fallback', m.original_model ? `from ${m.original_model}` : 'active', true]);
        }
        if (m.horizontal_switches) {
          const swAt = m.last_model_switch_at && !String(m.last_model_switch_at).startsWith('0001-01-01')
            ? ` · ${formatShortTime(m.last_model_switch_at)}`
            : '';
          metaRows.push(['Model switches', `${m.horizontal_switches}${swAt}`, false]);
        }
        if (m.cost_tier) metaRows.push(['Cost tier', m.cost_tier, true]);
        if (m.escalation_rung) metaRows.push(['Escalation', `rung ${m.escalation_rung}`, false]);
        if (m.transport === 'comlink') metaRows.push(['Comlink peer', m.comlink_peer || 'connected', true]);
        if (m.questions_answered || m.permissions_solved) {
          metaRows.push(['Zero-HITL', `${m.questions_answered || 0} Q&A · ${m.permissions_solved || 0} perms`, false]);
        }

        drawerHtml = `
          <div class="member-drawer">
            ${!isCoord && isAlive ? `
              <div class="member-actions-row">
                ${modelCtrl}
                <button type="button" class="btn-danger-soft btn-sm" data-mem-kill="${esc(m.name)}">Remove member…</button>
              </div>
            ` : ''}
            <div class="kv-grid" style="margin-bottom:0;">
              ${metaRows.map(([k, v, mono]) => `<div class="kv-k">${esc(k)}</div><div class="kv-v${mono ? ' mono' : ' tnum'}">${esc(v)}</div>`).join('')}
            </div>
          </div>
        `;
      }

      return `
        <div class="member-item state-${esc(m.state || 'waiting')}">
          <div class="member-summary">
            <button type="button" class="member-toggle" data-mem-toggle="${esc(m.name)}" aria-expanded="${expanded}">
              ${glyphHtml(glyphIdForBucket(bucket), toneForBucket(bucket), 12)}
              <div class="member-summary-main">
                <div class="member-top-line">
                  <span class="member-name">@${esc(m.name)}</span>
                  <span class="member-role${m.role === 'verifier' ? ' is-verifier' : ''}">${esc(sentenceCase(m.role))}</span>
                  ${fallbackBadgeHtml}
                </div>
                <div class="member-sub-line">${subLineHtml}</div>
              </div>
            </button>
            ${m.conversation_id ? `<button type="button" class="btn-ghost btn-icon member-hop-btn" data-mem-open="${esc(m.conversation_id)}" aria-label="Open @${esc(m.name)} chat" title="Open @${esc(m.name)} chat">↗</button>` : ''}
          </div>
          ${drawerHtml}
        </div>
      `;
    }).join('');
  }

  async function handleModelChange(sel) {
    const sw = N.state.activeSwarm;
    if (!sw) return;
    const target = sel.dataset.memModel;
    const prevModel = sel.dataset.prevModel;
    const nextModel = sel.value;
    if (!nextModel || nextModel === prevModel) return;
    sel.disabled = true;
    try {
      await N.api.fetch(`/api/swarms/${encodeURIComponent(sw.swarm_id)}/members/${encodeURIComponent(target)}/model`, {
        method: 'POST',
        body: JSON.stringify({ model: nextModel }),
      });
      sel.dataset.prevModel = nextModel;
      sel.disabled = false;
      N.ui.showToast(`Switched @${target} to ${shortModelLabel(nextModel)}.`, {
        variant: 'ok',
        undoLabel: 'Undo',
        durationMs: 6000,
        onUndo: async () => {
          await N.api.fetch(`/api/swarms/${encodeURIComponent(sw.swarm_id)}/members/${encodeURIComponent(target)}/model`, {
            method: 'POST',
            body: JSON.stringify({ model: prevModel }),
          });
          N.state.lastMembersRenderSig = '';
          await refreshSwarmView();
          N.ui.showToast(`Reverted @${target} to ${shortModelLabel(prevModel)}.`, { variant: 'ok' });
        },
      });
      N.state.lastMembersRenderSig = '';
      await refreshSwarmView();
    } catch (err) {
      sel.value = prevModel;
      sel.disabled = false;
      N.ui.showToast(`Could not switch @${target}: ${redactPaths(err.message)}`, { variant: 'err' });
    }
  }

  function promptKillMember(target) {
    const sw = N.state.activeSwarm;
    if (!sw) return;
    const mem = sw.members?.[target];
    const leased = Object.values(sw.tasks || {}).find((t) => t.assignee === target && (t.status === 'active' || t.status === 'reported'));
    const notes = [`Cancels @${target}'s conversation permanently.`];
    if (leased) notes.push(`Active lease on "${leased.name}" will remain unresolved.`);
    if (mem?.worktree?.branch) notes.push(`Cleans up worktree branch "${mem.worktree.branch}" (unmerged commits are protected).`);

    N.ui.openConfirmDialog({
      title: `Remove @${target}?`,
      body: notes.join(' '),
      confirmLabel: `Remove @${target}`,
      danger: true,
      onConfirm: async (dlg) => {
        try {
          await N.api.fetch(`/api/swarms/${encodeURIComponent(sw.swarm_id)}/members/${encodeURIComponent(target)}/kill`, {
            method: 'POST',
            body: JSON.stringify({ force: false }),
          });
          dlg.close();
          N.state.expandedMembers.delete(target);
          N.ui.showToast(`Removed @${target}.`, { variant: 'ok' });
          N.state.lastMembersRenderSig = '';
          await refreshSwarmView();
        } catch (err) {
          const msg = String(err.message || '');
          if (msg.toLowerCase().includes('unmerged') || msg.toLowerCase().includes('uncommitted')) {
            dlg.escalate({
              title: `Discard worktree changes for @${target}?`,
              body: `Worktree "${mem?.worktree?.branch || target}" contains uncommitted or unmerged commits. Force removing will permanently delete those changes.`,
              error: msg,
              confirmLabel: 'Force remove & discard',
              danger: true,
              onConfirm: async (dlg2) => {
                await N.api.fetch(`/api/swarms/${encodeURIComponent(sw.swarm_id)}/members/${encodeURIComponent(target)}/kill`, {
                  method: 'POST',
                  body: JSON.stringify({ force: true }),
                });
                dlg2.close();
                N.state.expandedMembers.delete(target);
                N.ui.showToast(`Force-removed @${target} and discarded worktree.`, { variant: 'warn' });
                N.state.lastMembersRenderSig = '';
                await refreshSwarmView();
              },
            });
          } else {
            dlg.setError(msg || `Could not remove @${target}.`);
          }
        }
      },
    });
  }

  // ==================== PROOFS (AUTO-VERIFY + LAZY EXPAND) ====================

  async function runOfflineVerify(includeRaw = false) {
    const sw = N.state.activeSwarm;
    if (!sw) return null;
    const btn = qs('btn-run-verify');
    const bar = qs('proofs-bar');
    const txt = qs('proofs-summary-text');
    N.state.proofLoading = true;
    if (btn) {
      btn.disabled = true;
      btn.textContent = 'Verifying…';
    }
    if (bar) bar.className = 'proofs-bar';
    if (txt) txt.textContent = 'Verifying signatures, SHA-256 digests, and Accord tally proofs…';

    try {
      const rep = await N.api.fetch(`/api/swarms/${encodeURIComponent(sw.swarm_id)}/verify`, {
        method: 'POST',
        body: JSON.stringify({ raw: includeRaw }),
      });
      N.state.proofReport = rep;
      N.state.proofSwarmId = sw.swarm_id;
      N.state.proofHasRaw = includeRaw;
      renderSwarmProofs();
      return rep;
    } catch (err) {
      if (bar) bar.className = 'proofs-bar err';
      if (txt) txt.textContent = `Verification failed: ${redactPaths(err.message)}`;
      return null;
    } finally {
      N.state.proofLoading = false;
      if (btn) {
        btn.disabled = false;
        btn.textContent = N.state.proofReport ? 'Re-verify' : 'Verify proofs';
      }
    }
  }

  async function ensureProofRawJson(idx) {
    const sw = N.state.activeSwarm;
    if (!sw) return '';
    const cur = N.state.proofReport?.items?.[idx];
    if (cur?.export_json) return cur.export_json;
    const repRaw = await N.api.fetch(`/api/swarms/${encodeURIComponent(sw.swarm_id)}/verify`, {
      method: 'POST',
      body: JSON.stringify({ raw: true }),
    });
    N.state.proofReport = repRaw;
    N.state.proofHasRaw = true;
    return repRaw.items?.[idx]?.export_json || '';
  }

  function renderSwarmProofs() {
    const sw = N.state.activeSwarm;
    const rep = sw && N.state.proofSwarmId === sw.swarm_id ? N.state.proofReport : null;
    const bar = qs('proofs-bar');
    const txt = qs('proofs-summary-text');
    const btn = qs('btn-run-verify');
    const list = qs('proofs-list');
    if (!bar || !txt || !btn || !list) return;

    if (!rep) {
      bar.className = 'proofs-bar';
      txt.textContent = 'Checks signatures, artifact digests, and Accord tally proofs from disk.';
      btn.textContent = 'Verify proofs';
      list.innerHTML = '';
      return;
    }

    btn.textContent = 'Re-verify';
    const stamp = rep.verified_at_utc ? ` · ${formatShortTime(rep.verified_at_utc)}` : '';
    if (rep.total_checked === 0) {
      bar.className = 'proofs-bar';
      txt.textContent = 'No finalized tasks or resolved Accords yet.';
      list.innerHTML = '';
      return;
    }
    bar.className = `proofs-bar ${rep.all_verified ? 'ok' : 'err'}`;
    txt.innerHTML = rep.all_verified
      ? `${glyphHtml('g-ok', 'tone-ok', 12)} <span>${rep.total_checked} proof${rep.total_checked === 1 ? '' : 's'} verified${esc(stamp)}</span>`
      : `${glyphHtml('g-err', 'tone-err', 12)} <span>Verification failed${esc(stamp)}</span>`;

    list.innerHTML = (rep.items || []).map((it, idx) => {
      const expanded = N.state.expandedProofs.has(idx);
      const kindLabel = it.kind === 'accord_bundle' ? 'Accord bundle' : 'Task handoff';
      const subParts = [kindLabel, it.outcome, (it.head || '').slice(0, 12)];
      if (it.artifacts_verified) subParts.push(`${it.artifacts_verified} artifact${it.artifacts_verified === 1 ? '' : 's'}`);
      if (it.sealed) subParts.push('Sealed Paillier');

      let bodyHtml = '';
      if (expanded) {
        const jsonText = it.export_json || '';
        bodyHtml = `
          <div class="proof-body">
            ${it.error ? `<div class="inline-banner err" style="margin-bottom:0;">${esc(redactPaths(it.error))}</div>` : ''}
            <div class="proof-body-actions">
              <span class="muted-text mono">head ${(esc(it.head || '—'))}</span>
              <div class="header-actions">
                ${!it.verified ? `<button type="button" class="btn-danger-soft btn-sm" data-proof-diagnose="${idx}">Ask Antigravity to investigate</button>` : ''}
                <button type="button" class="btn-secondary btn-sm" data-copy-proof="${idx}">Copy JSON</button>
              </div>
            </div>
            <pre class="output-pre" id="proof-json-${idx}">${jsonText ? esc(jsonText) : 'Loading bundle JSON…'}</pre>
          </div>
        `;
      }

      return `
        <div class="proof-item ${it.verified ? 'ok' : 'err'}">
          <button type="button" class="proof-toggle" data-proof-toggle="${idx}" aria-expanded="${expanded}">
            <div class="flat-row-lead">
              ${glyphHtml(it.verified ? 'g-ok' : 'g-err', it.verified ? 'tone-ok' : 'tone-err', 12)}
              <div class="flat-row-main">
                <div class="flat-row-title">${esc(it.name)}</div>
                <div class="flat-row-sub tnum">${esc(subParts.filter(Boolean).join(' · '))}</div>
              </div>
            </div>
            <span class="muted-text">${expanded ? '▾' : '▸'}</span>
          </button>
          ${bodyHtml}
        </div>
      `;
    }).join('');
  }

  // ==================== WORKSPACE PEERS DRAWER ====================

  function normalizeWsKey(raw) {
    let s = String(raw || '').trim();
    if (!s) return '';
    if (/^file:\/\//i.test(s)) {
      try {
        const u = new URL(s);
        s = decodeURIComponent(u.pathname || s.slice(7));
      } catch (_) {
        s = s.slice(7);
      }
    }
    s = s.replace(/\\/g, '/').replace(/\/+/g, '/');
    if (s.length > 1) s = s.replace(/\/+$/, '');
    return s;
  }

  function resolveActiveWorkspaceReport(sw, workspaces) {
    if (!sw || !Array.isArray(workspaces) || !workspaces.length) return null;
    const byMembership = workspaces.find((rep) => Array.isArray(rep?.swarms) && rep.swarms.some((p) => p?.swarm_id === sw.swarm_id));
    if (byMembership) return byMembership;
    const candidates = new Set(
      [...(sw.workspace_uris || []), ...(N.state.workspaceUris || [])]
        .map(normalizeWsKey)
        .filter(Boolean)
    );
    if (!candidates.size) return null;
    return workspaces.find((rep) => candidates.has(normalizeWsKey(rep?.ws_key))) || null;
  }

  function partitionWorkspacePeers(sw, report) {
    if (!sw || !report) return { swarms: [], solos: [], remotes: [], total: 0 };
    const myRootId = sw.lineage?.root_swarm_id || sw.swarm_id;
    const familySwarmIds = new Set([sw.swarm_id, myRootId].filter(Boolean));
    for (const p of (report.swarms || [])) {
      if (!p || !p.swarm_id) continue;
      const pRoot = p.root_swarm_id || p.swarm_id;
      if (pRoot === myRootId) familySwarmIds.add(p.swarm_id);
    }
    const familyConvIds = new Set(
      [sw.coordinator_conversation_id, ...Object.values(sw.members || {}).map((m) => m?.conversation_id)]
        .filter(Boolean)
    );
    const swarms = (report.swarms || []).filter((p) => p && p.swarm_id && !familySwarmIds.has(p.swarm_id));
    const solos = (report.solos || []).filter((s) => {
      if (!s || !s.session_id) return false;
      if (s.conv_id && familyConvIds.has(s.conv_id)) return false;
      const lbl = String(s.label || '');
      const slash = lbl.indexOf('/');
      if (slash > 0 && familySwarmIds.has(lbl.slice(0, slash))) return false;
      return true;
    });
    const remotes = (report.remotes || []).filter((r) => r && (r.full_session_id || r.session_id));
    return { swarms, solos, remotes, total: swarms.length + solos.length + remotes.length };
  }

  function ensureWorkspacePeersButton() {
    let btn = qs('btn-swarm-peers');
    if (btn) return btn;
    const actions = document.querySelector('#swarm-hero-header .header-actions');
    if (!actions) return null;
    btn = document.createElement('button');
    btn.id = 'btn-swarm-peers';
    btn.type = 'button';
    btn.className = 'btn-ghost btn-sm peers-chip tnum hidden';
    btn.setAttribute('aria-expanded', 'false');
    btn.setAttribute('aria-controls', 'swarm-peers-drawer');
    btn.addEventListener('click', () => {
      ensureUiState();
      N.ui.closeAllPopovers();
      N.state.wsPeersOpen = !N.state.wsPeersOpen;
      if (N.state.wsPeersOpen && N.state.swarmDetailsOpen) {
        N.state.swarmDetailsOpen = false;
        qs('swarm-details-drawer')?.classList.add('hidden');
      }
      renderWorkspacePeersChip();
      renderWorkspacePeersDrawer(true);
      if (N.state.wsPeersOpen) {
        refreshWorkspacePeers(true);
      }
    });
    const anchor = qs('btn-swarm-peek-coord') || actions.firstChild;
    actions.insertBefore(btn, anchor || null);
    return btn;
  }

  function ensureWorkspacePeersDrawer() {
    let drawer = qs('swarm-peers-drawer');
    if (drawer) return drawer;
    const detailsDrawer = qs('swarm-details-drawer') || qs('swarm-hero-header');
    if (!detailsDrawer || !detailsDrawer.parentNode) return null;
    drawer = document.createElement('div');
    drawer.id = 'swarm-peers-drawer';
    drawer.className = 'details-drawer peers-drawer hidden';
    drawer.setAttribute('role', 'region');
    drawer.setAttribute('aria-label', 'Workspace peers');
    drawer.innerHTML = `
      <div class="inspector-head peers-drawer-head">
        <div class="peers-drawer-title-wrap">
          <span class="inspector-title">Workspace peers</span>
          <span id="peers-drawer-meta" class="muted-text mono peers-drawer-meta"></span>
        </div>
        <div class="peers-drawer-head-actions">
          <button id="btn-refresh-swarm-peers" type="button" class="btn-ghost btn-sm" aria-label="Refresh workspace peers">Refresh</button>
          <button id="btn-close-swarm-peers" type="button" class="btn-ghost btn-icon" aria-label="Close workspace peers">✕</button>
        </div>
      </div>
      <div id="peers-drawer-body" class="peers-drawer-body"></div>
      <form id="peers-composer-form" class="peers-composer" novalidate>
        <div class="peers-composer-row">
          <select id="peers-msg-to" class="peers-select" aria-label="Target workspace peer">
            <option value="all">All peers</option>
          </select>
          <select id="peers-msg-intent" class="peers-select peers-select-intent" aria-label="Message intent">
            <option value="fyi">FYI</option>
            <option value="request_reply">Request reply</option>
            <option value="lease_request">Lease request</option>
            <option value="lease_yielded">Lease yielded</option>
            <option value="handoff">Handoff</option>
          </select>
          <input id="peers-msg-paths" type="text" class="peers-input peers-input-paths" aria-label="Related file paths (optional, comma-separated)" placeholder="Paths (optional)">
        </div>
        <div class="peers-composer-row">
          <input id="peers-msg-text" type="text" class="peers-input peers-input-text" aria-label="Message to workspace peers" placeholder="Coordinate edits or hand off context…">
          <button id="btn-peers-msg-send" type="submit" class="btn-primary btn-sm">Send</button>
        </div>
      </form>
    `;
    detailsDrawer.parentNode.insertBefore(drawer, detailsDrawer.nextSibling);

    qs('btn-close-swarm-peers')?.addEventListener('click', () => {
      closeWorkspacePeersDrawer();
    });
    qs('btn-refresh-swarm-peers')?.addEventListener('click', () => {
      refreshWorkspacePeers(true);
    });
    qs('peers-drawer-body')?.addEventListener('click', (e) => {
      const swBtn = e.target.closest('[data-peer-switch-swarm]');
      if (swBtn) {
        selectSwarm(swBtn.dataset.peerSwitchSwarm);
        return;
      }
      const convBtn = e.target.closest('[data-peer-open-conv]');
      if (convBtn) {
        N.api.openConversation(convBtn.dataset.peerOpenConv);
      }
    });
    qs('peers-composer-form')?.addEventListener('submit', async (e) => {
      e.preventDefault();
      ensureUiState();
      const report = N.state.wsActiveReport;
      const textEl = qs('peers-msg-text');
      const pathsEl = qs('peers-msg-paths');
      const toEl = qs('peers-msg-to');
      const intentEl = qs('peers-msg-intent');
      const sendBtn = qs('btn-peers-msg-send');
      const text = String(textEl?.value || '').trim();
      if (!report?.ws_key) {
        N.ui.showToast('No active workspace room selected.', { variant: 'warn' });
        return;
      }
      if (!text) {
        textEl?.focus();
        return;
      }
      const paths = String(pathsEl?.value || '')
        .split(',')
        .map((p) => p.trim())
        .filter(Boolean);
      const payload = {
        ws_key: report.ws_key,
        to: toEl?.value || 'all',
        intent: intentEl?.value || 'fyi',
        text,
        from_label: 'ui',
      };
      if (paths.length) payload.paths = paths;
      const formEl = qs('peers-composer-form');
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
        if (sendBtn) sendBtn.disabled = !N.state.wsActiveReport?.ws_key;
      }
    });
    return drawer;
  }

  function closeWorkspacePeersDrawer() {
    ensureUiState();
    if (!N.state.wsPeersOpen) return false;
    N.state.wsPeersOpen = false;
    qs('swarm-peers-drawer')?.classList.add('hidden');
    qs('btn-swarm-peers')?.setAttribute('aria-expanded', 'false');
    renderWorkspacePeersChip();
    return true;
  }

  function hideWorkspacePeersUI() {
    ensureUiState();
    N.state.wsActiveReport = null;
    N.state.wsPeersOpen = false;
    const btn = qs('btn-swarm-peers');
    if (btn) {
      btn.classList.add('hidden');
      btn.setAttribute('aria-expanded', 'false');
    }
    qs('swarm-peers-drawer')?.classList.add('hidden');
  }

  function renderPeerPathChips(items, maxVisible = 8) {
    if (!items.length) return '<span class="muted-text peers-none-inline">No leased paths</span>';
    const shown = items.slice(0, maxVisible);
    const extra = items.length - shown.length;
    const chips = shown.map(({ path, cls, title }) =>
      `<span class="pill mono ${cls}"${title ? ` title="${esc(title)}"` : ''}>${esc(path)}</span>`
    ).join('');
    return chips + (extra > 0 ? `<span class="pill tnum">+${extra} more</span>` : '');
  }

  function renderWorkspacePeersChip() {
    ensureUiState();
    const sw = N.state.activeSwarm;
    const btn = ensureWorkspacePeersButton();
    if (!btn) return;
    if (!sw) {
      btn.classList.add('hidden');
      btn.setAttribute('aria-expanded', 'false');
      return;
    }
    const report = resolveActiveWorkspaceReport(sw, N.state.wsWorkspaces);
    N.state.wsActiveReport = report;
    const { total } = partitionWorkspacePeers(sw, report);
    const visible = total > 0 || N.state.wsPeersOpen;
    btn.classList.toggle('hidden', !visible);
    btn.textContent = `Peers (${total})`;
    btn.title = total === 1
      ? '1 active workspace peer — click to inspect and message'
      : `${total} active workspace peers — click to inspect and message`;
    btn.setAttribute('aria-expanded', String(Boolean(N.state.wsPeersOpen)));
    btn.classList.toggle('active', Boolean(N.state.wsPeersOpen));
    const hasOverlap = Boolean(
      report?.dirty_unmerged ||
      (report?.ws_key && N.state.wsEventsWsKey === report.ws_key && N.state.wsEvents.some((ev) => ev?.kind === 'overlap_notice'))
    );
    btn.classList.toggle('has-overlap', hasOverlap);
  }

  function renderWorkspacePeersDrawer(force = false) {
    ensureUiState();
    const sw = N.state.activeSwarm;
    if (!sw || !N.state.wsPeersOpen) {
      qs('swarm-peers-drawer')?.classList.add('hidden');
      return;
    }
    const drawer = ensureWorkspacePeersDrawer();
    if (!drawer) return;
    drawer.classList.remove('hidden');

    const report = N.state.wsActiveReport || resolveActiveWorkspaceReport(sw, N.state.wsWorkspaces);
    const peers = partitionWorkspacePeers(sw, report);
    const events = (report && N.state.wsEventsWsKey === report.ws_key) ? N.state.wsEvents : [];
    const overlaps = events.filter((ev) => ev?.kind === 'overlap_notice').slice(-5).reverse();
    const feed = events.slice(-30).reverse();

    const metaEl = qs('peers-drawer-meta');
    if (metaEl) {
      const parts = [];
      if (report?.ws_key) parts.push(shortWorkspaceName(report.ws_key));
      if (report?.branch) parts.push(report.branch);
      if (report?.repo_fingerprint) parts.push(`fp:${String(report.repo_fingerprint).replace(/^nectere-repo-fp\/v1:/, '').slice(0, 8)}`);
      metaEl.textContent = parts.join(' · ');
    }

    // Update target selector only when peer membership changes so selection stays intact.
    const toEl = qs('peers-msg-to');
    const targetOpts = [{ value: 'all', label: 'All peers' }];
    for (const p of peers.swarms) {
      targetOpts.push({ value: p.swarm_id, label: `Swarm: ${p.title || p.swarm_id}` });
    }
    for (const s of peers.solos) {
      targetOpts.push({ value: s.session_id, label: `Solo: ${s.label || s.session_id}` });
    }
    for (const r of peers.remotes) {
      const fullId = r.full_session_id || `peer:${r.peer_prefix}:${r.session_id}`;
      targetOpts.push({ value: fullId, label: `Remote (${r.host_label || r.peer_prefix}): ${r.title || r.session_id}` });
    }
    const targetSig = JSON.stringify(targetOpts);
    if (toEl && (force || targetSig !== N.state.wsPeersTargetSig)) {
      const prevVal = toEl.value || 'all';
      toEl.innerHTML = targetOpts.map((o) => `<option value="${esc(o.value)}">${esc(o.label)}</option>`).join('');
      toEl.value = targetOpts.some((o) => o.value === prevVal) ? prevVal : 'all';
      N.state.wsPeersTargetSig = targetSig;
    }

    const sendBtn = qs('btn-peers-msg-send');
    if (sendBtn && !report?.ws_key) sendBtn.disabled = true;
    else if (sendBtn && report?.ws_key && !qs('peers-composer-form')?.dataset.sending) sendBtn.disabled = false;

    const bodySig = JSON.stringify({
      ws: report?.ws_key || '',
      ver: report?.version || 0,
      seq: report?.bus_seq || 0,
      evHead: N.state.wsEventsHeadSeq || 0,
      evLen: events.length,
      swarms: peers.swarms.map((p) => [p.swarm_id, p.title, p.branch, p.active_tasks, (p.leases || []).map((l) => `${l.mode}:${l.review_pin ? 1 : 0}:${l.path}`)]),
      solos: peers.solos.map((s) => [s.session_id, s.label, s.branch, Object.keys(s.soft_claims || {}).sort()]),
      remotes: peers.remotes.map((r) => [r.full_session_id || r.session_id, r.host_label, r.branch, r.lease_seq, r.write_paths || [], r.soft_paths || []]),
      unmerged: Boolean(report?.dirty_unmerged),
    });
    if (!force && bodySig === N.state.wsPeersRenderSig) return;
    N.state.wsPeersRenderSig = bodySig;

    const body = qs('peers-drawer-body');
    if (!body) return;

    const cards = [];
    for (const p of peers.swarms) {
      const chips = (p.leases || []).map((l) => ({
        path: l.path,
        cls: l.mode === 'read' ? '' : (l.review_pin ? 'pill-warn' : 'pill-info'),
        title: `${l.mode || 'write'} lease · ${l.task_name || ''}${l.assignee ? ` (@${l.assignee})` : ''}`.trim(),
      }));
      const meta = [
        p.branch ? `branch ${p.branch}` : '',
        p.isolated_worktree ? 'worktree' : 'shared checkout',
        `${p.active_tasks || 0} task${p.active_tasks === 1 ? '' : 's'}`,
        `${p.active_members || 0} member${p.active_members === 1 ? '' : 's'}`,
      ].filter(Boolean).join(' · ');
      cards.push(`
        <div class="peer-card">
          <div class="peer-card-head">
            <div class="peer-card-title-row">
              <span class="pill pill-info">Swarm</span>
              <span class="peer-card-title">${esc(p.title || p.swarm_id)}</span>
            </div>
            <button type="button" class="btn-ghost btn-sm" data-peer-switch-swarm="${esc(p.swarm_id)}">View ↗</button>
          </div>
          <div class="peer-card-meta tnum">${esc(meta)}</div>
          ${p.goal ? `<div class="peer-card-goal">${esc(redactPaths(p.goal))}</div>` : ''}
          <div class="path-chips">${renderPeerPathChips(chips)}</div>
        </div>
      `);
    }
    for (const s of peers.solos) {
      const claimKeys = Object.keys(s.soft_claims || {}).sort();
      const chips = claimKeys.map((k) => {
        const c = s.soft_claims[k];
        return {
          path: c?.path || k,
          cls: 'pill-warn',
          title: c?.source === 'post_tool_use' ? 'recent edit (soft touch)' : 'soft claim',
        };
      });
      const meta = [
        s.session_id,
        s.branch ? `branch ${s.branch}` : '',
        s.joined_explicit ? 'joined' : 'auto-tracked',
      ].filter(Boolean).join(' · ');
      cards.push(`
        <div class="peer-card">
          <div class="peer-card-head">
            <div class="peer-card-title-row">
              <span class="pill pill-warn">Solo</span>
              <span class="peer-card-title">${esc(s.label || s.session_id)}</span>
            </div>
            ${s.conv_id ? `<button type="button" class="btn-ghost btn-sm" data-peer-open-conv="${esc(s.conv_id)}">Chat ↗</button>` : ''}
          </div>
          <div class="peer-card-meta tnum">${esc(meta)}</div>
          ${s.goal ? `<div class="peer-card-goal">${esc(redactPaths(s.goal))}</div>` : ''}
          <div class="path-chips">${renderPeerPathChips(chips)}</div>
        </div>
      `);
    }
    for (const r of peers.remotes) {
      const chips = [
        ...(r.write_paths || []).map((p) => ({ path: p, cls: 'pill-info', title: 'remote write lease' })),
        ...(r.soft_paths || []).map((p) => ({ path: p, cls: 'pill-warn', title: 'remote soft claim' })),
        ...(r.read_paths || []).map((p) => ({ path: p, cls: '', title: 'remote read lease' })),
      ];
      const host = r.host_label || r.peer_prefix || 'remote';
      const meta = [
        host,
        r.kind || 'peer',
        r.branch ? `branch ${r.branch}` : '',
        r.head_sha ? r.head_sha.slice(0, 8) : '',
      ].filter(Boolean).join(' · ');
      cards.push(`
        <div class="peer-card">
          <div class="peer-card-head">
            <div class="peer-card-title-row">
              <span class="pill pill-sealed">Remote</span>
              <span class="peer-card-title">${esc(r.title || r.session_id)}</span>
            </div>
          </div>
          <div class="peer-card-meta tnum">${esc(meta)}</div>
          ${r.goal ? `<div class="peer-card-goal">${esc(redactPaths(r.goal))}</div>` : ''}
          <div class="path-chips">${renderPeerPathChips(chips)}</div>
        </div>
      `);
    }

    const peersHtml = cards.length
      ? `<div class="peers-list">${cards.join('')}</div>`
      : '<p class="empty-hint">No other active peers on this workspace.</p>';

    const overlapsHtml = overlaps.length
      ? `
        <div class="peers-section">
          <div class="peers-section-label">Overlap notices (${overlaps.length})</div>
          <div class="peers-overlap-list">
            ${overlaps.map((ev) => `
              <div class="peers-overlap-item">
                <div class="peers-event-head tnum">
                  <span class="pill pill-warn">Overlap</span>
                  <span class="mono">${esc(ev.from_label || ev.from_session || 'peer')}</span>
                  ${ev.timestamp ? `<span class="muted-text">${esc(formatShortTime(ev.timestamp))}</span>` : ''}
                </div>
                <div class="peers-event-body">${esc(redactPaths(ev.body || ''))}</div>
                ${(ev.paths || []).length ? `<div class="path-chips">${renderPeerPathChips(ev.paths.map((p) => ({ path: p, cls: 'pill-warn' })), 6)}</div>` : ''}
              </div>
            `).join('')}
          </div>
        </div>
      `
      : '';

    const feedHtml = `
      <div class="peers-section">
        <div class="peers-section-label tnum">Workspace bus${feed.length ? ` (${feed.length})` : ''}</div>
        ${feed.length ? `
          <div class="peers-feed">
            ${feed.map((ev) => {
              const kind = ev.kind || 'message';
              const badgeCls = kind === 'overlap_notice'
                ? 'pill-warn'
                : (kind === 'lease_request' ? 'pill-info' : (kind === 'lease_yielded' ? 'pill-ok' : ''));
              const badgeTxt = ev.intent ? sentenceCase(ev.intent) : sentenceCase(kind);
              const sender = ev.from_label || ev.from_session || 'peer';
              const hostTag = ev.from_host && ev.from_host !== 'local' ? `@${ev.from_host}` : '';
              const targetTag = ev.to_session ? ` → ${ev.to_session}` : '';
              const text = ev.title && ev.body ? `${ev.title}: ${ev.body}` : (ev.body || ev.title || '');
              return `
                <div class="peers-event">
                  <div class="peers-event-head tnum">
                    <span class="mono muted-text">#${esc(ev.seq || 0)}</span>
                    <span class="pill ${badgeCls}">${esc(badgeTxt)}</span>
                    <span class="peers-event-sender mono">${esc(sender + hostTag + targetTag)}</span>
                    ${ev.timestamp ? `<span class="muted-text peers-event-time">${esc(formatShortTime(ev.timestamp))}</span>` : ''}
                  </div>
                  ${text ? `<div class="peers-event-body">${esc(redactPaths(text))}</div>` : ''}
                  ${(ev.paths || []).length ? `<div class="path-chips">${renderPeerPathChips(ev.paths.map((p) => ({ path: p, cls: '' })), 6)}</div>` : ''}
                </div>
              `;
            }).join('')}
          </div>
        ` : '<p class="empty-hint">No workspace bus events yet.</p>'}
      </div>
    `;

    body.innerHTML = peersHtml + overlapsHtml + feedHtml;
  }

  async function refreshWorkspaceEvents(wsKey, expectedBusSeq, force = false) {
    ensureUiState();
    if (!wsKey) return;
    const expected = Number(expectedBusSeq) || 0;
    if (N.state.wsEventsWsKey !== wsKey || expected < N.state.wsEventsHeadSeq) {
      N.state.wsEventsWsKey = wsKey;
      N.state.wsEvents = [];
      N.state.wsEventsHeadSeq = 0;
      N.state.wsEventsLoaded = false;
    }
    if (!force && N.state.wsEventsLoaded && expected <= N.state.wsEventsHeadSeq) {
      return;
    }
    const reqId = ++wsEventsReqSeq;
    const initialTailWindow = 50;
    const pageLimit = 100;
    const maxPages = 12;
    let fetchedAnyPage = false;
    try {
      let since = N.state.wsEventsLoaded
        ? (N.state.wsEventsHeadSeq || 0)
        : Math.max(0, expected - initialTailWindow);
      const seen = new Set(N.state.wsEvents.map((ev) => ev.seq));

      for (let page = 0; page < maxPages; page++) {
        const limit = !N.state.wsEventsLoaded && page === 0 ? initialTailWindow : pageLimit;
        const res = await N.api.getWorkspaceEvents(wsKey, since, limit);
        if (reqId !== wsEventsReqSeq || N.state.wsEventsWsKey !== wsKey) return;
        fetchedAnyPage = true;
        const incoming = Array.isArray(res?.events) ? res.events : [];
        for (const ev of incoming) {
          if (!seen.has(ev.seq)) {
            seen.add(ev.seq);
            N.state.wsEvents.push(ev);
          }
        }
        if (N.state.wsEvents.length > 200) {
          N.state.wsEvents = N.state.wsEvents.slice(-200);
        }
        const headSeq = Number(res?.head_seq) || 0;
        const rawNext = res?.next_since_seq == null ? NaN : Number(res.next_since_seq);
        const nextSince = Number.isFinite(rawNext) && rawNext >= since
          ? rawNext
          : (incoming.length ? (Number(incoming[incoming.length - 1]?.seq) || since) : since);
        N.state.wsEventsHeadSeq = Math.max(N.state.wsEventsHeadSeq, nextSince);
        N.state.wsEventsLoaded = true;
        if (nextSince >= headSeq || nextSince <= since) {
          break;
        }
        since = nextSince;
      }
    } catch (_) {
    } finally {
      if (fetchedAnyPage && reqId === wsEventsReqSeq && N.state.wsEventsWsKey === wsKey) {
        renderWorkspacePeersChip();
        if (N.state.wsPeersOpen) renderWorkspacePeersDrawer(false);
      }
    }
  }

  async function refreshWorkspacePeers(force = false) {
    ensureUiState();
    const sw = N.state.activeSwarm;
    if (!sw) {
      hideWorkspacePeersUI();
      return;
    }
    const minIntervalMs = N.state.wsPeersOpen ? 500 : 3000;
    if (!force && N.state.wsPeersAt && (Date.now() - N.state.wsPeersAt) < minIntervalMs) {
      renderWorkspacePeersChip();
      return;
    }
    if (wsPeersInFlight) {
      if (force) wsPeersPending = true;
      return;
    }
    wsPeersInFlight = true;
    const reqId = ++wsPeersReqSeq;
    try {
      const resp = await N.api.listWorkspaces();
      if (reqId !== wsPeersReqSeq) return;
      N.state.wsWorkspaces = Array.isArray(resp?.workspaces) ? resp.workspaces : [];
      N.state.wsPeersAt = Date.now();
      renderWorkspacePeersChip();
      const report = N.state.wsActiveReport;
      if (N.state.wsPeersOpen) {
        renderWorkspacePeersDrawer(force);
        if (report?.ws_key) {
          await refreshWorkspaceEvents(report.ws_key, report.bus_seq || 0, force);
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

  function bindSwarmEvents() {
    const toggleGoal = () => {
      N.state.goalExpanded = !N.state.goalExpanded;
      if (N.state.activeSwarm) syncGoalCaption(N.state.activeSwarm);
    };
    qs('sw-ov-goal')?.addEventListener('click', toggleGoal);
    qs('sw-ov-goal-wide')?.addEventListener('click', toggleGoal);

    qs('btn-empty-start-swarm')?.addEventListener('click', () => {
      N.api.handoffToChat({
        prompt: '/nectere — help me plan and launch a Nexum-backed swarm for the current workspace.',
        targetConvId: N.api.currentConvId(),
        title: 'New Nectere swarm',
      });
    });

    qs('btn-follow-chat-inline')?.addEventListener('click', () => {
      N.state.autoFollowConv = true;
      N.state.selectedSwarmItem = null;
      refreshSwarmView({ abortInFlight: true, priority: 'high', fastSwitch: true });
    });

    qs('btn-swarm-peek-coord')?.addEventListener('click', () => {
      N.api.openConversation(N.state.activeSwarm?.coordinator_conversation_id);
    });

    qs('menu-swarm-details')?.addEventListener('click', () => {
      N.ui.closeAllPopovers();
      N.state.swarmDetailsOpen = !N.state.swarmDetailsOpen;
      if (N.state.swarmDetailsOpen) closeWorkspacePeersDrawer();
      renderSwarmDetailsDrawer();
    });

    qs('menu-swarm-finish')?.addEventListener('click', () => {
      N.ui.closeAllPopovers();
      const sw = N.state.activeSwarm;
      if (!sw) return;
      const activeMembers = Object.values(sw.members || {}).filter((m) => m.state !== 'killed' && m.name !== 'coordinator').length;
      const openTasks = (sw.task_order || []).filter((n) => !['accepted', 'rejected', 'incomplete'].includes(sw.tasks?.[n]?.status)).length;
      const notes = [];
      if (activeMembers) notes.push(`${activeMembers} active member${activeMembers === 1 ? '' : 's'} will stop receiving wakes`);
      if (openTasks) notes.push(`${openTasks} open task${openTasks === 1 ? '' : 's'} remain in their current state`);
      const body = `Marks "${sw.title || sw.swarm_id}" completed and detaches it from live chat hooks${notes.length ? ` (${notes.join('; ')})` : ''}. Proofs and history stay readable.`;

      N.ui.openConfirmDialog({
        title: 'Complete swarm?',
        body,
        confirmLabel: 'Complete swarm',
        danger: true,
        onConfirm: async (dlg) => {
          await N.api.fetch(`/api/swarms/${encodeURIComponent(sw.swarm_id)}/finish`, {
            method: 'POST',
            body: JSON.stringify({ status: 'completed' }),
          });
          dlg.close();
          N.ui.showToast(`Completed "${sw.title || sw.swarm_id}".`, { variant: 'ok' });
          await refreshSwarmView();
        },
      });
    });

    document.querySelectorAll('[data-ov-mode]').forEach((btn) => {
      btn.addEventListener('click', () => {
        N.state.overviewMode = btn.dataset.ovMode;
        document.querySelectorAll('[data-ov-mode]').forEach((b) => {
          const active = b.dataset.ovMode === N.state.overviewMode;
          b.classList.toggle('active', active);
          b.setAttribute('aria-pressed', String(active));
        });
        if (N.state.activeSwarm) renderSwarmOverview(true);
      });
    });

    document.querySelectorAll('[data-ov-scope]').forEach((btn) => {
      btn.addEventListener('click', () => {
        N.state.overviewScope = btn.dataset.ovScope;
        document.querySelectorAll('[data-ov-scope]').forEach((b) => {
          const active = b.dataset.ovScope === N.state.overviewScope;
          b.classList.toggle('active', active);
          b.setAttribute('aria-pressed', String(active));
        });
        if (N.state.activeSwarm) renderSwarmOverview(true);
      });
    });

    qs('ov-task-filter-text')?.addEventListener('input', () => {
      if (N.state.activeSwarm) renderSwarmOverview(true);
    });

    qs('btn-sw-inspector-close')?.addEventListener('click', closeSwarmInspector);

    // Board controls & delegated jump links.
    document.querySelectorAll('[data-board-kind]').forEach((btn) => {
      btn.addEventListener('click', () => {
        N.state.boardKind = btn.dataset.boardKind;
        document.querySelectorAll('[data-board-kind]').forEach((b) => {
          const active = b.dataset.boardKind === N.state.boardKind;
          b.classList.toggle('active', active);
          b.setAttribute('aria-pressed', String(active));
        });
        renderSwarmBoard();
      });
    });
    qs('board-filter-text')?.addEventListener('input', renderSwarmBoard);
    qs('btn-board-show-all')?.addEventListener('click', () => {
      N.state.boardShowAll = !N.state.boardShowAll;
      renderSwarmBoard();
    });
    qs('board-feed')?.addEventListener('scroll', () => {
      const feed = qs('board-feed');
      const nearBottom = feed.scrollHeight - feed.scrollTop - feed.clientHeight < 48;
      N.state.boardAutoScroll = nearBottom;
      qs('btn-board-jump-latest')?.classList.toggle('hidden', nearBottom);
    });
    qs('board-feed')?.addEventListener('click', (e) => {
      const btn = e.target.closest('[data-board-jump-kind]');
      if (!btn || !N.state.activeSwarm) return;
      N.state.selectedSwarmItem = { kind: btn.dataset.boardJumpKind, id: btn.dataset.boardJumpId };
      N.switchSubTab('overview');
      renderSwarmOverview(true);
    });
    qs('btn-board-jump-latest')?.addEventListener('click', () => {
      const feed = qs('board-feed');
      N.state.boardAutoScroll = true;
      feed.scrollTop = feed.scrollHeight;
      qs('btn-board-jump-latest')?.classList.add('hidden');
    });

    // Members delegated controls.
    document.querySelectorAll('[data-mem-state]').forEach((btn) => {
      btn.addEventListener('click', () => {
        N.state.memberStateFilter = btn.dataset.memState;
        document.querySelectorAll('[data-mem-state]').forEach((b) => {
          const active = b.dataset.memState === N.state.memberStateFilter;
          b.classList.toggle('active', active);
          b.setAttribute('aria-pressed', String(active));
        });
        N.state.lastMembersRenderSig = '';
        renderSwarmMembers();
      });
    });
    qs('mem-filter-text')?.addEventListener('input', () => {
      N.state.lastMembersRenderSig = '';
      renderSwarmMembers();
    });
    qs('members-list')?.addEventListener('click', (e) => {
      const openBtn = e.target.closest('[data-mem-open]');
      if (openBtn) {
        N.api.openConversation(openBtn.dataset.memOpen);
        return;
      }
      const killBtn = e.target.closest('[data-mem-kill]');
      if (killBtn) {
        promptKillMember(killBtn.dataset.memKill);
        return;
      }
      const toggle = e.target.closest('[data-mem-toggle]');
      if (toggle) {
        const name = toggle.dataset.memToggle;
        if (N.state.expandedMembers.has(name)) N.state.expandedMembers.delete(name);
        else N.state.expandedMembers.add(name);
        N.state.lastMembersRenderSig = '';
        renderSwarmMembers();
      }
    });
    qs('members-list')?.addEventListener('change', (e) => {
      const sel = e.target.closest('[data-mem-model]');
      if (sel) handleModelChange(sel);
    });

    // Proofs delegated controls.
    qs('btn-run-verify')?.addEventListener('click', () => runOfflineVerify(N.state.proofHasRaw));
    qs('proofs-list')?.addEventListener('click', async (e) => {
      const diagBtn = e.target.closest('[data-proof-diagnose]');
      if (diagBtn && N.state.activeSwarm) {
        const it = N.state.proofReport?.items?.[Number(diagBtn.dataset.proofDiagnose)];
        if (!it) return;
        N.api.handoffToChat({
          prompt: `Investigate failed offline Nexum proof "${it.name}" (${it.kind}, outcome ${it.outcome}, head ${(it.head || '').slice(0, 16)}) in swarm "${N.state.activeSwarm.title || N.state.activeSwarm.swarm_id}". Error: ${redactPaths(it.error || 'verification failed')}.`,
          targetConvId: N.state.activeSwarm.coordinator_conversation_id || N.api.currentConvId(),
          title: `Investigate proof ${it.name}`,
        });
        return;
      }
      const copyBtn = e.target.closest('[data-copy-proof]');
      if (copyBtn) {
        const idx = Number(copyBtn.dataset.copyProof);
        copyBtn.disabled = true;
        try {
          const json = await ensureProofRawJson(idx);
          if (json) {
            await navigator.clipboard.writeText(json);
            N.ui.showToast('Copied proof JSON.', { variant: 'ok', durationMs: 2400 });
          }
        } catch (_) {
          N.ui.showToast('Clipboard unavailable in this frame — select directly from the preview.', { variant: 'warn' });
        } finally {
          copyBtn.disabled = false;
        }
        return;
      }
      const toggle = e.target.closest('[data-proof-toggle]');
      if (toggle) {
        const idx = Number(toggle.dataset.proofToggle);
        if (N.state.expandedProofs.has(idx)) {
          N.state.expandedProofs.delete(idx);
          renderSwarmProofs();
          return;
        }
        N.state.expandedProofs.add(idx);
        renderSwarmProofs();
        try {
          const json = await ensureProofRawJson(idx);
          const pre = qs(`proof-json-${idx}`);
          if (pre) pre.textContent = json || 'No export payload available.';
        } catch (err) {
          const pre = qs(`proof-json-${idx}`);
          if (pre) pre.textContent = `Could not load proof JSON: ${redactPaths(err.message)}`;
        }
      }
    });
  }

  N.swarm = {
    bindEvents: bindSwarmEvents,
    refresh: refreshSwarmView,
    refreshUsage: refreshSwarmUsage,
    refreshPeers: refreshWorkspacePeers,
    renderSwitcherList: renderSwarmSwitcherList,
    renderMembers: renderSwarmMembers,
    runVerify: runOfflineVerify,
    closeInspector: closeSwarmInspector,
    closeDetails: () => {
      if (N.state.swarmDetailsOpen) {
        N.state.swarmDetailsOpen = false;
        qs('swarm-details-drawer')?.classList.add('hidden');
        return true;
      }
      return closeWorkspacePeersDrawer();
    },
    updateTabTitle: updateSwarmTabTitle,
    reflow: () => {
      if (qs('tab-swarm')?.classList.contains('active') && N.state.activeSwarm && N.state.overviewMode === 'graph') {
        ensureGraph().resize();
      }
    },
  };
})(window);
