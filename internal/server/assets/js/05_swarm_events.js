(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  // Only permission requests and questions surface as UI blockers; autonomous
  // notices (deadlocked accords, exhausted rework) stay with the coordinator.
  const isActionableAttn = (a) => (N.fmt?.isActionableAttention ? N.fmt.isActionableAttention(a)
    : Boolean(a && a.pending && (a.kind === 'pending_permission'
      || (String(a.kind || '').includes('question') && a.kind !== 'question_answered'))));
  const isOverviewOccluded = () => Boolean(N.api?.isHostOccluded?.() || N.visibility?.isHostOccluded?.() || N.visibility?.isHidden?.());
  const { qs, redactPaths, hasBlockingDissent, renderTokenPopover } = N.fmt;
  const { hide, delegateClick, bindSeg } = N.dom || {};
  const C = N._swarmInternals;
  const { isRemoteSwarm, getHistoryMeta, domKeyCache, isGhostStatus, hasStore, dispatch, isStoreSubscribed, hasFlag, getEntry, sortedKeys, subscribeKeyed, ensureUiState, view, toggleSet, handoff, isSubTabVisible, accordVoterCount, accordWinner, computeSwarmLineage, usagePayloadSig, ensureGraph, getActiveOrphanHints, effectiveTaskBucket, computeEffectiveProgress, pendingMembersSet, updateSwarmTabTitle, refreshSwarmUsage, resolveRootOrigin, refreshSwarmBlackboard, refreshSwarmView, getSwarmScaleCount, adaptiveRefreshDelayMs, cacheInspectedDetail, preserveInspectedDetail, bindVisibilityRefresh, resolveSwitcherTaskBuckets, summarizeSwarmSwitcher, renderSwarmSwitcherList, promptPruneSwarm, renderSwarmDetailsDrawer, renderSubtabBadges, syncSegActiveDom, syncFilterControlsDom, renderSwarmChrome, renderSwarm, blockerContentSig, renderSwarmBlockers, syncGoalCaption, setWsGraphFocus, setWsGraphLayout, openWorkspaceGraph, refreshWorkspaceGraph, scheduleWorkspaceGraphRefresh, setGraphScope, syncOverviewBoardControls, renderSwarmStepBar, renderBoardHeaderBar, renderSwarmOverview } = C;
  const renderSwarmDetailInspector = (...a) => C.renderSwarmDetailInspector?.(...a);
  const closeSwarmInspector = (...a) => C.closeSwarmInspector?.(...a);
  const renderSwarmBoard = (...a) => C.renderSwarmBoard?.(...a);
  const renderSwarmMembers = (...a) => C.renderSwarmMembers?.(...a);
  const resetDetailWindows = (...a) => C.resetDetailWindows?.(...a);
  const handleModelChange = (...a) => C.handleModelChange?.(...a);
  const confirmWithEscalation = (...a) => C.confirmWithEscalation?.(...a);
  const promptKillMember = (...a) => C.promptKillMember?.(...a);
  const runOfflineVerify = (...a) => C.runOfflineVerify?.(...a);
  const ensureProofRawJson = (...a) => C.ensureProofRawJson?.(...a);
  const renderSwarmProofs = (...a) => C.renderSwarmProofs?.(...a);
  const renderSwarmBlackboard = (...a) => C.renderSwarmBlackboard?.(...a);
  const resolveActiveWorkspaceReport = (...a) => C.resolveActiveWorkspaceReport?.(...a) || null;
  const partitionWorkspacePeers = (...a) => C.partitionWorkspacePeers?.(...a) || { total: 0 };
  const closeWorkspacePeersDrawer = (...a) => C.closeWorkspacePeersDrawer?.(...a) || false;
  const renderWorkspacePeersChip = (...a) => C.renderWorkspacePeersChip?.(...a);
  const renderWorkspacePeersDrawer = (...a) => C.renderWorkspacePeersDrawer?.(...a);
  const refreshWorkspacePeers = (...a) => C.refreshWorkspacePeers?.(...a);

  function promptFinishActiveSwarm() {
    N.ui.closeAllPopovers();
    const sw = view().activeSwarm;
    if (!sw || isRemoteSwarm(sw)) return;
    const actM = Object.values(sw.members || {}).filter((m) => m.state !== 'killed' && m.name !== 'coordinator').length;
    const openT = Object.values(sw.tasks || {}).filter((t) => t && !['accepted', 'incomplete', 'blocked'].includes(t.status)).length;
    const openA = Object.values(sw.accords || {}).filter((a) => a?.phase === 'open').length;
    const notes = [
      actM && `${actM} active member${actM === 1 ? '' : 's'} will stop receiving wakes`,
      openT && `${openT} non-terminal task${openT === 1 ? '' : 's'} remain`,
      openA && `${openA} open accord${openA === 1 ? '' : 's'} remain`,
    ].filter(Boolean);
    const url = `/api/swarms/${encodeURIComponent(sw.swarm_id)}/finish?view=ui`;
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

  const childCacheSigMap = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  function childCacheRenderSig(cache, ids = null) {
    if (!cache || typeof cache !== 'object') return '';
    const canMemo = !ids && childCacheSigMap && !(cache instanceof Map);
    if (canMemo) {
      const hit = childCacheSigMap.get(cache);
      if (hit !== undefined) return hit;
    }
    const keys = ids ? ids : (cache instanceof Map ? Array.from(cache.keys()).sort() : Object.keys(cache).sort());
    const sig = keys.map((cid) => {
      const e = getEntry(cache, cid);
      const sw = e?.swarm;
      return `${cid}:${e?.loading ? 1 : 0}:${sw?.updated_at || ''}:${sw?.status || ''}:${Object.keys(sw?.tasks || {}).length}`;
    }).join(',');
    if (canMemo) childCacheSigMap.set(cache, sig);
    return sig;
  }

  function renderSwarmTokenPopover(usageArg = undefined, forceOpen = false) {
    const btn = qs('btn-sw-tokens');
    const pop = qs('sw-tokens-popover');
    if (!btn || !pop) return;
    const usage = usageArg !== undefined ? usageArg : (hasStore() ? (N.selectors.selectActiveUsage(N.store.getState()) || null) : (view().swarmUsage || null));
    const t = usage?.total;
    const sum = (t?.input_tokens || 0) + (t?.output_tokens || 0);
    if (!t || (!sum && !t.cache_read_tokens && !t.model_calls)) {
      btn.classList.add('hidden');
      pop.classList.add('hidden');
      pop.innerHTML = '';
      return;
    }
    btn.textContent = `${N.fmt.formatTokens(sum + (t.cache_read_tokens || 0))} tok${usage.partial ? '…' : ''}`;
    btn.title = 'Inspect token breakdown';
    btn.classList.remove('hidden');
    if (!forceOpen && pop.classList.contains('hidden')) {
      pop.innerHTML = '';
      return;
    }
    renderTokenPopover(btn, pop, usage, 'Agent');
  }

  function bindSwarmStoreSubscriptions() {
    if (!hasStore()) return;
    if (C.boundStore === N.store && C.storeUnsubscribes.length) return;
    for (const unsub of C.storeUnsubscribes) try { unsub(); } catch (_) {}
    C.storeUnsubscribes = [];
    C.boundStore = N.store;
    const {
      selectSubtabCounts, selectActiveSwarm, selectActiveSwarmId, selectActiveSwarmReady,
      selectSwarmsSlice, selectSelection, selectActiveBoard, selectActiveBlackboard,
      selectActiveUsage, selectActiveProofs, selectActiveTree, selectRootSwarmId,
      selectModels, selectWorkspaceUris, selectWorkspace, selectUI,
      selectGraphScope, selectWsGraphLayout, selectWsGraphFocus,
      selectSwarmChromeSig, selectSwarmOverviewSig, selectSwarmMembersSig,
      selectSortedMemberNamesKey, selectSwarmListChromeSig, selectSwarmActiveCount,
    } = N.selectors;

    C.storeUnsubscribes.push(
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
        const swSig = selectSwarmChromeSig(st);
        const listChromeSig = selectSwarmListChromeSig(st);
        const selKey = sel.selectedItem ? `${sel.selectedItem.kind}:${sel.selectedItem.id}` : '';
        const origin = resolveRootOrigin?.(sw, { swarmTree: selectActiveTree(st), swarms: sws.list }) || null;
        const originSig = origin ? `${origin.swarmId}:${origin.convId}:${origin.title}:${origin.status}` : '';
        return {
          key: [
            sws.loaded ? 1 : 0, (sws.list || []).length > 1 ? 1 : 0, getHistoryMeta?.()?.configured ? 1 : 0, listChromeSig,
            sel.selectedSwarmId || '', sel.chatSwarmId || '', sel.autoFollowConv ? 1 : 0,
            ui.swarmDetailsOpen ? 1 : 0, style, selKey, (brd?.entries || []).length,
            treeKey, originSig, (selectWorkspaceUris(st) || []).join(','), peersTot, swSig,
          ].join('#'),
        };
      }, () => renderSwarmChrome()),
      subscribeKeyed((st) => {
        const sw = selectActiveSwarm(st);
        const usage = selectActiveUsage(st) || null;
        return { key: `${sw?.swarm_id || ''}|${usagePayloadSig(usage)}` };
      }, () => renderSwarmTokenPopover(selectActiveUsage(N.store.getState()) || null, false)),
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
      subscribeKeyed((st) => ({
        key: blockerContentSig(selectActiveSwarm(st)),
      }), () => renderSwarmBlockers(selectActiveSwarm(N.store.getState()))),
      subscribeKeyed((st) => {
        const p = st.prefs || {};
        const orient = p.graphOrientation || N.ui?.getGraphOrientation?.() || 'TD';
        const scale = p.uiScale || N.ui?.getUIScale?.() || 'auto';
        const visualEpoch = (p.epoch || 0) - (p.meshEpoch || 0) - (p.brightnessEpoch || 0) - (p.bgEpoch || 0);
        return { key: `${orient}|${scale}|${visualEpoch}` };
      }, (slice, prevSlice) => {
        if (!prevSlice) return;
        const [orient, scale, visualEpoch] = String(slice.key || '').split('|');
        const [prevOrient, prevScale, prevVisualEpoch] = String(prevSlice.key || '').split('|');
        const orientChanged = orient !== prevOrient;
        const scaleChanged = scale !== prevScale;
        const visualEdit = visualEpoch !== prevVisualEpoch;
        if (!orientChanged && !scaleChanged && !visualEdit) return;
        if (orientChanged || visualEdit) {
          C.swarmGraph?.clearManualOrientation?.();
          syncOverviewBoardControls();
        }
        if (isOverviewOccluded()) return;
        const v = view();
        if (v.activeSwarm && v.overviewMode === 'graph' && isSubTabVisible('subtab-overview')) {
          renderSwarmOverview(true);
          requestAnimationFrame(() => C.swarmGraph?.resize?.());
        } else if (C.swarmGraph && (orientChanged || scaleChanged)) {
          C.swarmGraph.reflow?.({ clearManualOrientation: orientChanged, resetViewport: true });
        }
      }),
      subscribeKeyed((st) => {
        const sw = selectActiveSwarm(st);
        const ui = selectUI(st);
        const scope = (selectGraphScope ? selectGraphScope(st) : ui.graphScope) || 'swarm';
        if ((!sw && scope !== 'workspace') || !isSubTabVisible('subtab-overview') || isOverviewOccluded()) return { key: 'hidden' };
        const sel = selectSelection(st);
        const ws = selectWorkspace(st);
        const proofs = selectActiveProofs(st);
        const usage = selectActiveUsage(st) || null;
        const rootId = selectRootSwarmId(st);
        const treeKey = (rootId && st.treeByRoot?.[rootId]?.key) || '';
        const sws = selectSwarmsSlice(st);
        const childSig = childCacheRenderSig(sws.childById);
        let hasSubExp = false;
        for (const _k in (ui.subSwarmExpanded || {})) { hasSubExp = true; break; }
        const subExpSig = hasSubExp ? Object.entries(ui.subSwarmExpanded).map(([k, v]) => `${k}=${v ? 1 : 0}`).sort().join(',') : '';
        const foldExpSig = ui.foldedDoneExpanded?.length ? sortedKeys(ui.foldedDoneExpanded).join(',') : '';
        const wsLayout = (selectWsGraphLayout ? selectWsGraphLayout(st) : ui.wsGraphLayout) || 'portals';
        const wsFocus = (selectWsGraphFocus ? selectWsGraphFocus(st) : ui.wsGraphFocus) || '';
        const wsRep = ws.activeReport || resolveActiveWorkspaceReport(sw, ws.workspaces);
        const wsScopeSig = `${(ws.workspaces || []).map((r) => `${r.ws_key}:${(r.swarms || []).length}:${r.version || 0}`).join(';')}|${wsRep?.ws_key || ''}:${(wsRep?.swarms || []).length}|${selectSwarmActiveCount(st)}`;
        const wsGraphSig = `${ws.graphAt || 0}:${ws.graphWsKey || ''}:${ws.graphLoading ? 1 : 0}:${ws.graphError || ''}:${(ws.graph?.swarms || []).length}`;
        const swKey = selectSwarmOverviewSig(st);
        const origin = resolveRootOrigin?.(sw, { swarmTree: selectActiveTree(st), swarms: sws.list }) || null;
        const originSig = origin ? `${origin.swarmId}:${origin.convId}:${origin.title}:${origin.status}` : '';
        return {
          key: [
            ui.activeSubTab || '', ui.overviewMode || 'graph', scope, wsLayout, wsFocus, wsScopeSig, wsGraphSig, ui.goalExpanded ? 1 : 0,
            sel.selectedItem ? `${sel.selectedItem.kind}:${sel.selectedItem.id}` : '',
            (selectActiveSwarmReady(st) || []).join(','), proofs?.report ? sw?.swarm_id || '' : '', proofs?.report?.verified_at_utc || '',
            treeKey, originSig, usagePayloadSig(usage), childSig, subExpSig, foldExpSig,
            N.ui?.getModelIconPack?.() || 'elements',
            st.prefs?.graphOrientation || N.ui?.getGraphOrientation?.() || 'TD',
            st.prefs?.uiScale || N.ui?.getUIScale?.() || 'auto',
            N.ui?.getProgressStyle?.() || 'breakout',
            swKey,
          ].join('#'),
        };
      }, ({ key }) => {
        if (key !== 'hidden' && !isOverviewOccluded()) {
          const sw = selectActiveSwarm(N.store.getState());
          renderSwarmOverview(Boolean(!sw || sw.status !== 'active'));
        }
      }),
      subscribeKeyed((st) => {
        const ui = selectUI(st);
        const scope = (selectGraphScope ? selectGraphScope(st) : ui.graphScope) || 'swarm';
        if (scope !== 'workspace') return { key: 'swarm' };
        const sw = selectActiveSwarm(st);
        const sws = selectSwarmsSlice(st);
        const ws = selectWorkspace(st);
        const rep = ws.activeReport || resolveActiveWorkspaceReport(sw, ws.workspaces);
        const wsSig = (ws.workspaces || []).map((r) => `${r.ws_key}:${r.version || 0}:${r.bus_seq || 0}:${(r.swarms || []).length}:${(r.solos || []).length}:${(r.remotes || []).length}:${r.dirty_unmerged ? 1 : 0}`).join(';');
        const listSig = (sws.list || []).map((s) => `${s.swarm_id}:${s.status || ''}:${s.updated_at || ''}:${s.accepted_tasks || 0}/${s.effective_task_count ?? s.task_count ?? 0}`).join(',');
        return {
          key: [
            'workspace',
            sw?.swarm_id || '', sw?.updated_at || '', sw?.board_seq || 0,
            rep?.ws_key || '', rep?.version || 0, rep?.bus_seq || 0,
            ws.eventsHeadSeq || 0, wsSig, listSig,
          ].join('|'),
        };
      }, (val, prev) => {
        if (val.key === 'swarm') return;
        if (!prev || prev.key === 'swarm') refreshWorkspaceGraph(false);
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
        const memberNames = selectSortedMemberNamesKey(st);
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
        const { taskAssignSig, memSig } = selectSwarmMembersSig(st);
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
        const listSig = (sws.list || []).map((s) => `${s.swarm_id}:${s.status}:${s.archived ? 1 : 0}:${s.paused ? 1 : 0}:${s.is_remote ? 1 : 0}:${s.origin_host || ''}:${s.synced_at || ''}:${s.updated_at || ''}:${s.accepted_tasks || 0}/${s.effective_task_count ?? s.task_count ?? 0}:${s.skipped_tasks || 0}:${s.issue_count ?? ''}:${s.pending_attention || 0}:${(s.task_buckets || []).join(',')}`).join(';');
        const usageSig = Object.entries(st.usageBySwarm?.byId || {}).map(([id, u]) => `${id}:${u?.data?.total?.input_tokens || 0}`).sort().join(',');
        return {
          key: [
            listSig, sel.selectedSwarmId || '', ui.switcherFilter || 'all', getHistoryMeta?.()?.syncing ? 1 : 0,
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
        };
      }, () => {
        const open = Boolean(selectWorkspace(N.store.getState()).peersOpen);
        renderWorkspacePeersChip();
        if (open) renderWorkspacePeersDrawer(false);
        else {
          hide('swarm-peers-drawer');
          C.clearWorkspacePeersDrawerBody?.();
        }
      })
    );
    if (selectSwarmsSlice(N.store.getState()).loaded) renderSwarm(false);
  }

  function bindSwarmEvents() {
    ensureUiState();
    bindVisibilityRefresh?.();
    const toggleGoal = () => {
      const next = !view().goalExpanded;
      if (hasStore()) {
        dispatch(N.actions.uiUpdated({ goalExpanded: next }));
        if (!isStoreSubscribed() && view().activeSwarm) syncGoalCaption(view().activeSwarm);
      } else {
        C.S.goalExpanded = next;
        if (C.S.activeSwarm) syncGoalCaption(C.S.activeSwarm);
      }
    };
    const onPrune = () => {
      N.ui.closeAllPopovers();
      const sw = view().activeSwarm;
      if (sw && !isRemoteSwarm(sw)) promptPruneSwarm(sw.swarm_id, sw.title, sw.lineage?.parent_swarm_id);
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
          C.S.boardChannel = ch;
          C.S.boardThread = '';
        } else C.S.boardThread = th;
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
    N.outcome?.bindStart?.();
    const bindings = [
      ['sw-ov-goal', 'click', toggleGoal], ['sw-ov-goal-wide', 'click', toggleGoal],
      ['btn-follow-chat-inline', 'click', () => {
        if (hasStore()) {
          dispatch(N.actions.autoFollowConvSet(true));
          dispatch(N.actions.itemSelected(null));
        } else {
          C.S.autoFollowConv = true;
          C.S.selectedSwarmItem = null;
        }
        refreshSwarmView({ abortInFlight: true, priority: 'high', fastSwitch: true });
      }],
      ['btn-swarm-peek-coord', 'click', () => {
        const sw = view().activeSwarm;
        if (sw && !isRemoteSwarm(sw) && sw.coordinator_conversation_id) N.api.openConversation(sw.coordinator_conversation_id);
      }],
      ['btn-swarm-peek-origin', 'click', () => {
        const v = view();
        if (isRemoteSwarm(v.activeSwarm)) return;
        const origin = resolveRootOrigin?.(v.activeSwarm, v) || null;
        if (origin?.convId) N.api.openConversation(origin.convId);
      }],
      ['menu-swarm-details', 'click', () => {
        N.ui.closeAllPopovers();
        const nextOpen = !view().swarmDetailsOpen;
        if (hasStore()) {
          dispatch(N.actions.uiUpdated({ swarmDetailsOpen: nextOpen }));
          if (nextOpen) closeWorkspacePeersDrawer();
          if (!isStoreSubscribed()) renderSwarmDetailsDrawer();
        } else {
          C.S.swarmDetailsOpen = nextOpen;
          if (C.S.swarmDetailsOpen) closeWorkspacePeersDrawer();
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
          C.S.boardShowAll = !C.S.boardShowAll;
          renderSwarmBoard();
        }
      }],
      ['btn-board-jump-latest', 'click', () => {
        const f = qs('board-feed');
        const sid = view().activeSwarm?.swarm_id;
        if (hasStore()) {
          if (sid) dispatch(N.actions.boardFilterChanged(sid, { autoScroll: true }));
        } else C.S.boardAutoScroll = true;
        if (f) f.scrollTop = f.scrollHeight;
        hide('btn-board-jump-latest');
      }],
      ['btn-run-verify', 'click', () => runOfflineVerify(view().proofHasRaw, false)],
      ['btn-verify-tree', 'click', () => runOfflineVerify(view().proofHasRaw, true)],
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
        } else C.S.bbIncludeAncestors = !cur;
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
        C.swarmGraph?.clearManualOrientation?.();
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
      else C.S.selectedSwarmItem = nextSel;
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
        } else C.S.boardAutoScroll = near;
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
        else C.S.selectedSwarmItem = nextSel;
        N.switchSubTab('overview');
        if (!isStoreSubscribed()) renderSwarmOverview(true);
      }],
    ]);
    delegateClick(qs('board-facet-bar'), [
      ['[data-filter-channel]', (el) => setBoardFilter(el.dataset.filterChannel, null)],
      ['[data-filter-thread]', (el) => setBoardFilter(null, el.dataset.filterThread)],
    ]);
    delegateClick(qs('members-list'), [
      ['[data-mem-open]', (el) => { if (!isRemoteSwarm(view().activeSwarm)) N.api.openConversation(el.dataset.memOpen); }],
      ['[data-mem-kill]', (el) => { if (!isRemoteSwarm(view().activeSwarm)) promptKillMember(el.dataset.memKill); }],
      ['[data-mem-toggle]', (el) => {
        const mName = el.dataset.memToggle;
        if (hasStore()) {
          dispatch(N.actions.memberExpandedToggled(mName));
          if (!isStoreSubscribed()) rerenderMembers();
        } else {
          toggleSet(C.S.expandedMembers, mName);
          rerenderMembers();
        }
      }],
    ]);
    qs('members-list')?.addEventListener('change', (e) => {
      if (isRemoteSwarm(view().activeSwarm)) return;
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
        if (d.open) C.S.expandedBlackboard.add(bbKey);
        else C.S.expandedBlackboard.delete(bbKey);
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
          C.S.expandedProofs.delete(idx);
          return renderSwarmProofs();
        }
        if (hasStore()) {
          if (sid) dispatch(N.actions.proofExpandedToggled(sid, idx, true));
          if (!isStoreSubscribed()) renderSwarmProofs();
        } else {
          C.S.expandedProofs.add(idx);
          renderSwarmProofs();
        }
        try {
          const j = await ensureProofRawJson(idx, { forPreview: true });
          const pre = qs(`proof-json-${idx}`);
          if (pre) pre.textContent = j || 'No export payload available.';
        } catch (err) {
          const pre = qs(`proof-json-${idx}`);
          if (pre) pre.textContent = `Could not load proof JSON: ${redactPaths(err.message)}`;
        }
      }],
    ]);
  }

  bindVisibilityRefresh?.();

  N.swarm = {
    bindEvents: bindSwarmEvents, bindStoreSubscriptions: bindSwarmStoreSubscriptions,
    refresh: refreshSwarmView, scheduleRefresh: (opts = {}) => refreshSwarmView({ ...opts, background: true }),
    adaptiveRefreshDelayMs, getSwarmScaleCount,
    cacheInspectedDetail, preserveInspectedDetail,
    refreshUsage: refreshSwarmUsage,
    refreshBlackboard: refreshSwarmBlackboard, refreshPeers: refreshWorkspacePeers,
    openWorkspaceGraph, refreshWorkspaceGraph,
    renderSwitcherList: renderSwarmSwitcherList, renderMembers: renderSwarmMembers,
    renderSubTab: (name) => {
      ensureUiState();
      const sw = view().activeSwarm;
      if (!sw) return;
      ({
        overview: () => renderSwarmOverview(false),
        board: () => {
          void C.syncBoardForActiveSwarm?.(sw)?.then?.(() => {
            if (!isStoreSubscribed()) renderSwarmBoard?.();
          })?.catch?.(() => {});
          renderSwarmBoard?.();
        },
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
        else C.S.swarmDetailsOpen = false;
        hide('swarm-details-drawer');
        C.clearSwarmDetailsDrawer?.();
        return true;
      }
      return closeWorkspacePeersDrawer();
    },
    updateTabTitle: updateSwarmTabTitle,
    onPrefsChanged: () => {
      ensureUiState();
      const v = view();
      domKeyCache?.delete(qs('members-list'));
      C.swarmGraph?.clearManualOrientation?.();
      if (v.activeSwarm) {
        const prog = computeEffectiveProgress(v.activeSwarm);
        renderSwarmStepBar(prog.allTasks, prog.pendingSet, prog.lineage, prog);
        syncOverviewBoardControls();
        renderSwarmOverview(true);
        if (v.overviewMode === 'graph' && isSubTabVisible('subtab-overview')) {
          requestAnimationFrame(() => C.swarmGraph?.resize?.());
        }
        if (isSubTabVisible('subtab-members')) renderSwarmMembers();
        if (v.selectedSwarmItem) renderSwarmDetailInspector();
      } else if (C.swarmGraph) {
        C.swarmGraph.reflow?.({ clearManualOrientation: true });
      }
      if (!qs('swarm-switcher-popover')?.classList.contains('hidden')) renderSwarmSwitcherList();
      N.gyro?.scan?.();
    },
    reflow: () => {
      ensureUiState();
      const v = view();
      if (qs('tab-swarm')?.classList.contains('active') && v.activeSwarm && v.overviewMode === 'graph' && !isOverviewOccluded()) ensureGraph().resize();
    },
    resetDetailWindows,
    onOverlayClosed: (...a) => C.onOverlayClosed?.(...a),
    onColdCachePrune: C.onColdCachePrune,
    onOutcomeClosed: () => N.outcome?.onOutcomeClosed?.(),
    renderTokenPopover: (forceOpen = false) => renderSwarmTokenPopover(undefined, forceOpen),
    clearSwitcherDom: () => {
      if (typeof C.clearSwarmSwitcherList === 'function') {
        C.clearSwarmSwitcherList();
        return;
      }
      const list = qs('swarm-switcher-list');
      if (list) {
        domKeyCache?.delete(list);
        list.innerHTML = '';
      }
    },
  };

  C.bindSwarmStoreSubscriptions = bindSwarmStoreSubscriptions;
})(window);
