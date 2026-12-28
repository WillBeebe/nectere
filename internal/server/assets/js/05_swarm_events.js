(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  // Only permission requests and questions surface as UI blockers; autonomous
  // notices (deadlocked accords, exhausted rework) stay with the coordinator.
  const isActionableAttn = (a) => (N.fmt?.isActionableAttention ? N.fmt.isActionableAttention(a)
    : Boolean(a && a.pending && (a.kind === 'pending_permission'
      || (String(a.kind || '').includes('question') && a.kind !== 'question_answered'))));
  const isPlanDetailModalOpen = () => (typeof N.graph?.isPlanDetailOpen === 'function'
    ? Boolean(N.graph.isPlanDetailOpen())
    : Boolean(N._graphInternals?.isPlanDetailOpen?.()));
  const isOverviewOccluded = () => Boolean(
    N.api?.isHostOccluded?.() || N.visibility?.isHostOccluded?.() || N.visibility?.isHidden?.() || isPlanDetailModalOpen()
  );
  const HIDDEN_KEY = Object.freeze({ key: 'hidden' });
  const NONE_KEY = Object.freeze({ key: 'none' });
  const MODAL_DIALOG_IDS = ['sw-outcome', 'confirm-dialog', 'replay'];
  const boundDialogCloseEls = typeof WeakSet !== 'undefined' ? new WeakSet() : null;
  const modelsSigCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const wsListSigCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const selectorCacheResets = [];
  let overviewFlushNeeded = false;
  const dcPanel = {
    open: false,
    swarmId: '',
    lastSyncKey: '',
    ctrl: null,
    ctrlEl: null,
    inflightAbort: null,
    inflightPromise: null,
    inflightSwarmId: '',
    detailAbort: null,
  };
  function setElHidden(id, hidden) {
    if (typeof hide === 'function') { hide(id, hidden); return; }
    qs(id)?.classList?.toggle?.('hidden', Boolean(hidden));
  }
  function syncDecisionCardsToggleDom(visible, open) {
    setElHidden('sw-decision-cards-toggle', !visible);
    qs('sw-decision-cards-toggle')?.setAttribute?.('aria-expanded', String(Boolean(visible && open)));
  }
  function abortDecisionCardsInFlight() {
    if (dcPanel.inflightAbort) {
      try { dcPanel.inflightAbort.abort(); } catch (_) {}
      dcPanel.inflightAbort = null;
    }
    if (dcPanel.detailAbort) {
      try { dcPanel.detailAbort.abort(); } catch (_) {}
      dcPanel.detailAbort = null;
    }
    dcPanel.inflightPromise = null;
    dcPanel.inflightSwarmId = '';
  }
  function teardownDecisionCards(keepOpen = false) {
    abortDecisionCardsInFlight();
    if (!keepOpen) dcPanel.open = false;
    dcPanel.swarmId = '';
    dcPanel.lastSyncKey = '';
    dcPanel.ctrl?.clear?.();
    const el = qs('sw-decision-cards');
    const wasVisible = Boolean(el && !el.classList?.contains?.('hidden'));
    setElHidden('sw-decision-cards', true);
    if (wasVisible) {
      N.ui?.syncRightRail?.();
      N.ui?.syncSheetBodyPadding?.();
    }
    syncDecisionCardsToggleDom(false, false);
  }
  function unwrapDecisionCardsRes(res) {
    return (res && res._notModified) ? (res.data ?? null) : res;
  }
  function fetchDecisionCardsOverview(swarmId, sinceSeq, signal) {
    const sid = String(swarmId || '').trim();
    if (!sid) return Promise.resolve(null);
    if (typeof N.api?.getSwarmDecisionCards === 'function') {
      return N.api.getSwarmDecisionCards(sid, { sinceSeq, limit: 50, signal });
    }
    const qsPart = sinceSeq > 0 ? `?since_seq=${encodeURIComponent(sinceSeq)}&limit=50` : '?limit=50';
    return Promise.resolve(N.api?.fetch?.(`/api/swarms/${encodeURIComponent(sid)}/decision-cards${qsPart}`, { etag: true, signal })).then(unwrapDecisionCardsRes);
  }
  function fetchDecisionCardDetail(swarmId, decisionId) {
    const sid = String(swarmId || '').trim();
    const did = String(decisionId || '').trim();
    if (!sid || !did) return Promise.resolve(null);
    if (dcPanel.detailAbort) {
      try { dcPanel.detailAbort.abort(); } catch (_) {}
      dcPanel.detailAbort = null;
    }
    const ac = typeof root.AbortController === 'function' ? new root.AbortController() : null;
    dcPanel.detailAbort = ac;
    const req = typeof N.api?.getSwarmDecisionCardDetail === 'function'
      ? N.api.getSwarmDecisionCardDetail(sid, did, { signal: ac?.signal })
      : Promise.resolve(N.api?.fetch?.(`/api/swarms/${encodeURIComponent(sid)}/decision-cards/${encodeURIComponent(did)}`, { etag: true, signal: ac?.signal })).then(unwrapDecisionCardsRes);
    return Promise.resolve(req).finally(() => {
      if (dcPanel.detailAbort === ac) dcPanel.detailAbort = null;
    });
  }
  function ensureDecisionCardsCtrl(el, swarmId) {
    if (!el || typeof N.decisionCards?.attach !== 'function') return null;
    if (!dcPanel.ctrl || dcPanel.ctrlEl !== el) {
      dcPanel.ctrl = N.decisionCards.attach(el, {
        swarmId,
        fetchOverview: ({ swarmId: sid, sinceSeq }) => fetchDecisionCardsOverview(sid, sinceSeq, dcPanel.inflightAbort?.signal),
        fetchDetail: (did, sid) => fetchDecisionCardDetail(sid, did),
        onClose: () => closeDecisionCards({ restoreFocus: true }),
      });
      dcPanel.ctrlEl = el;
    }
    return dcPanel.ctrl;
  }
  function decisionCardsSyncKey(sw) {
    return `${sw?.swarm_id || ''}|${sw?.board_seq || 0}|${sw?.updated_at || ''}|${sw?.status || ''}`;
  }
  function refreshDecisionCards(opts = {}) {
    if (!dcPanel.open) return Promise.resolve(null);
    const sw = opts.swarm || view().activeSwarm;
    if (!sw || isRemoteSwarm(sw) || !sw.swarm_id) {
      teardownDecisionCards(false);
      return Promise.resolve(null);
    }
    if (!opts.force && isOverviewOccluded()) return Promise.resolve(null);
    const el = qs('sw-decision-cards');
    const ctrl = ensureDecisionCardsCtrl(el, sw.swarm_id);
    if (!ctrl) return Promise.resolve(null);
    const sid = String(sw.swarm_id);
    const syncKey = opts.syncKey || decisionCardsSyncKey(sw);
    if (!opts.full && !opts.force && dcPanel.inflightPromise && dcPanel.inflightSwarmId === sid) {
      return dcPanel.inflightPromise;
    }
    if (opts.full || (dcPanel.inflightAbort && dcPanel.inflightSwarmId !== sid)) {
      abortDecisionCardsInFlight();
    }
    const ac = typeof root.AbortController === 'function' ? new root.AbortController() : null;
    dcPanel.inflightAbort = ac;
    dcPanel.inflightSwarmId = sid;
    let p = null;
    p = Promise.resolve(ctrl.refresh({ full: Boolean(opts.full) })).then((res) => {
      if (dcPanel.inflightPromise === p) {
        dcPanel.inflightAbort = null;
        dcPanel.inflightPromise = null;
        dcPanel.inflightSwarmId = '';
        if (res?.committed && dcPanel.open && dcPanel.swarmId === sid) {
          dcPanel.lastSyncKey = syncKey;
        }
      }
      return res;
    }).catch(() => {
      if (dcPanel.inflightPromise === p) {
        dcPanel.inflightAbort = null;
        dcPanel.inflightPromise = null;
        dcPanel.inflightSwarmId = '';
      }
      return null;
    });
    dcPanel.inflightPromise = p;
    return p;
  }
  function syncDecisionCardsPanel(sw, scope, forceRefresh = false) {
    const isLocal = Boolean(sw && scope === 'swarm' && !isRemoteSwarm(sw) && sw.swarm_id);
    if (!isLocal) {
      teardownDecisionCards(false);
      return;
    }
    syncDecisionCardsToggleDom(true, dcPanel.open);
    if (!dcPanel.open) {
      const hiddenEl = qs('sw-decision-cards');
      const wasVisible = Boolean(hiddenEl && !hiddenEl.classList?.contains?.('hidden'));
      setElHidden('sw-decision-cards', true);
      if (wasVisible) {
        N.ui?.syncRightRail?.();
        N.ui?.syncSheetBodyPadding?.();
      }
      if (dcPanel.swarmId && dcPanel.swarmId !== sw.swarm_id) {
        abortDecisionCardsInFlight();
        dcPanel.ctrl?.clear?.();
        dcPanel.swarmId = '';
        dcPanel.lastSyncKey = '';
      }
      return;
    }
    const el = qs('sw-decision-cards');
    if (el?.classList?.contains?.('hidden') && typeof N.ui?.openRightRail === 'function') {
      N.ui.openRightRail('sw-decision-cards');
    } else {
      setElHidden('sw-decision-cards', false);
    }
    const ctrl = ensureDecisionCardsCtrl(el, sw.swarm_id);
    if (!ctrl) return;
    const syncKey = decisionCardsSyncKey(sw);
    if (dcPanel.swarmId !== sw.swarm_id) {
      abortDecisionCardsInFlight();
      dcPanel.swarmId = sw.swarm_id;
      dcPanel.lastSyncKey = '';
      ctrl.setScope(sw.swarm_id);
      void refreshDecisionCards({ swarm: sw, full: true, force: forceRefresh, syncKey });
      return;
    }
    if (!forceRefresh && dcPanel.lastSyncKey === syncKey) return;
    if (!forceRefresh && isOverviewOccluded()) return;
    void refreshDecisionCards({ swarm: sw, full: false, force: forceRefresh, syncKey });
  }
  function openDecisionCards() {
    ensureUiState();
    const v = view();
    const sw = v.activeSwarm;
    const scope = v.graphScope === 'workspace' ? 'workspace' : 'swarm';
    if (!sw || isRemoteSwarm(sw) || scope !== 'swarm') return false;
    dcPanel.open = true;
    syncDecisionCardsPanel(sw, scope, true);
    return true;
  }
  function closeDecisionCards(opts = {}) {
    abortDecisionCardsInFlight();
    dcPanel.open = false;
    dcPanel.swarmId = '';
    dcPanel.lastSyncKey = '';
    dcPanel.ctrl?.clear?.();
    const el = qs('sw-decision-cards');
    const wasVisible = Boolean(el && !el.classList?.contains?.('hidden'));
    setElHidden('sw-decision-cards', true);
    if (wasVisible) {
      N.ui?.syncRightRail?.();
      N.ui?.syncSheetBodyPadding?.();
    }
    const v = view();
    const sw = v.activeSwarm;
    const isLocal = Boolean(sw && !isRemoteSwarm(sw) && (v.graphScope || 'swarm') === 'swarm');
    syncDecisionCardsToggleDom(isLocal, false);
    if (opts.restoreFocus) qs('sw-decision-cards-toggle')?.focus?.();
    if (wasVisible && typeof requestAnimationFrame === 'function') {
      requestAnimationFrame(() => C.swarmGraph?.resize?.());
    }
    return true;
  }
  function toggleDecisionCards() {
    return dcPanel.open ? closeDecisionCards({ restoreFocus: false }) : openDecisionCards();
  }
  function clearEventSelectorCaches() {
    for (let i = 0; i < selectorCacheResets.length; i += 1) selectorCacheResets[i]();
    teardownDecisionCards(false);
  }
  function memoizeSelectorOnRefs(fillDeps, compute) {
    let prevDeps = null;
    let nextDeps = [];
    let prevRes = null;
    selectorCacheResets.push(() => { prevDeps = null; prevRes = null; nextDeps.length = 0; });
    return (st) => {
      nextDeps.length = 0;
      fillDeps(st, nextDeps);
      if (prevDeps && nextDeps.length === prevDeps.length) {
        let same = true;
        for (let i = 0; i < nextDeps.length; i += 1) {
          if (nextDeps[i] !== prevDeps[i]) { same = false; break; }
        }
        if (same) {
          nextDeps.length = 0;
          return prevRes;
        }
      }
      const tmp = prevDeps || [];
      prevDeps = nextDeps;
      nextDeps = tmp;
      nextDeps.length = 0;
      prevRes = compute(st);
      return prevRes;
    };
  }
  const { qs, renderTokenPopover } = N.fmt;
  const { hide, delegateClick, bindSeg } = N.dom || {};
  const C = N._swarmInternals;
  const { isRemoteSwarm, getHistoryMeta, domKeyCache, isGhostStatus, hasStore, dispatch, isStoreSubscribed, getEntry, sortedKeys, subscribeKeyed, ensureUiState, view, toggleSet, isSubTabVisible, accordVoterCount, accordWinner, computeSwarmLineage, usagePayloadSig, ensureGraph, getActiveOrphanHints, effectiveTaskBucket, computeEffectiveProgress, pendingMembersSet, updateSwarmTabTitle, refreshSwarmUsage, resolveRootOrigin, refreshSwarmView, getSwarmScaleCount, adaptiveRefreshDelayMs, cacheInspectedDetail, preserveInspectedDetail, bindVisibilityRefresh, resolveSwitcherTaskBuckets, summarizeSwarmSwitcher, renderSwarmSwitcherList, toggleActiveSwarmArchive, promptPruneSwarm, renderSwarmDetailsDrawer, renderSubtabBadges, syncSegActiveDom, syncFilterControlsDom, renderSwarmChrome, renderSwarm, blockerContentSig, renderSwarmBlockers, syncGoalCaption, setWsGraphFocus, setWsGraphLayout, openWorkspaceGraph, refreshWorkspaceGraph, scheduleWorkspaceGraphRefresh, setGraphScope, syncOverviewBoardControls, renderSwarmStepBar, renderBoardHeaderBar, renderSwarmOverview } = C;
  const renderSwarmDetailInspector = (...a) => C.renderSwarmDetailInspector?.(...a);
  const closeSwarmInspector = (...a) => C.closeSwarmInspector?.(...a);
  const renderSwarmMembers = (...a) => C.renderSwarmMembers?.(...a);
  const resetDetailWindows = (...a) => C.resetDetailWindows?.(...a);
  const handleModelChange = (...a) => C.handleModelChange?.(...a);
  const confirmWithEscalation = (...a) => C.confirmWithEscalation?.(...a);
  const promptKillMember = (...a) => C.promptKillMember?.(...a);
  const resolveActiveWorkspaceReport = (...a) => C.resolveActiveWorkspaceReport?.(...a) || null;
  const partitionWorkspacePeers = (...a) => C.partitionWorkspacePeers?.(...a) || { total: 0 };
  const openWorkspacePeersDrawer = (...a) => C.openWorkspacePeersDrawer?.(...a) || false;
  const toggleWorkspacePeersDrawer = (...a) => C.toggleWorkspacePeersDrawer?.(...a) || false;
  const closeWorkspacePeersDrawer = (...a) => C.closeWorkspacePeersDrawer?.(...a) || false;
  const renderWorkspacePeersChip = (...a) => C.renderWorkspacePeersChip?.(...a);
  const renderWorkspacePeersDrawer = (...a) => C.renderWorkspacePeersDrawer?.(...a);
  const refreshWorkspacePeers = (...a) => C.refreshWorkspacePeers?.(...a);

  function promptFinishActiveSwarm() {
    N.ui.closeAllPopovers();
    const sw = view().activeSwarm;
    if (!sw || isRemoteSwarm(sw)) return;
    const openFinishConfirm = (targetSw) => {
      if (!targetSw || isRemoteSwarm(targetSw)) return;
      const actM = Object.values(targetSw.members || {}).filter((m) => m.state !== 'killed' && m.name !== 'coordinator').length;
      const openT = Object.values(targetSw.tasks || {}).filter((t) => t && !['accepted', 'incomplete', 'blocked'].includes(t.status)).length;
      const openA = Object.values(targetSw.accords || {}).filter((a) => a?.phase === 'open').length;
      const notes = [
        actM && `${actM} active member${actM === 1 ? '' : 's'} will stop receiving wakes`,
        openT && `${openT} non-terminal task${openT === 1 ? '' : 's'} remain`,
        openA && `${openA} open accord${openA === 1 ? '' : 's'} remain`,
      ].filter(Boolean);
      const url = `/api/swarms/${encodeURIComponent(targetSw.swarm_id)}/finish?view=ui`;
      const name = targetSw.title || targetSw.swarm_id;
      confirmWithEscalation({
        title: 'Complete swarm?', confirmLabel: 'Complete swarm',
        body: `Marks "${name}" completed and detaches it from live chat hooks${notes.length ? ` (${notes.join('; ')})` : ''}. `
          + 'History stays readable.',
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
    };
    if (N.chunks && !N.chunks.isLoaded('panels')) {
      const targetId = sw.swarm_id;
      return N.chunks.load('panels').then((ok) => {
        if (!ok) {
          N.ui?.showToast?.('Could not load confirmation dialog.', { variant: 'err' });
          return;
        }
        const cur = view().activeSwarm;
        if (cur && cur.swarm_id === targetId) openFinishConfirm(cur);
      });
    }
    openFinishConfirm(sw);
  }

  function modelsContentSig(models) {
    if (!Array.isArray(models) || !models.length) return '';
    const cached = modelsSigCache?.get(models);
    if (cached && cached.len === models.length) return cached.sig;
    const sig = models.map((x) => [x.model_enum || '', x.bucket_id || '', x.quota_known ? Math.round(x.quota_pct || 0) : '',
      x.frozen ? 1 : 0, x.verifier_reserve_active ? 1 : 0, x.disabled ? 1 : 0, x.congestion_stale ? '' : (x.congestion_bucket || '')].join(':')).join(';');
    modelsSigCache?.set(models, { len: models.length, sig });
    return sig;
  }
  function wsWorkspacesSig(list, full) {
    if (!Array.isArray(list) || !list.length) return '';
    let cached = wsListSigCache?.get(list);
    if (!cached || cached.len !== list.length) {
      cached = { len: list.length, short: null, full: null };
      wsListSigCache?.set(list, cached);
    }
    if (full) {
      if (cached.full === null) {
        cached.full = list.map((r) => `${r.ws_key}:${r.version || 0}:${r.bus_seq || 0}:${r.dirty_unmerged ? 1 : 0}:${(r.swarms || []).length}:${(r.solos || []).length}:${(r.remotes || []).length}`).join(';');
      }
      return cached.full;
    }
    if (cached.short === null) {
      cached.short = list.map((r) => `${r.ws_key}:${(r.swarms || []).length}:${r.version || 0}`).join(';');
    }
    return cached.short;
  }
  function flushOverviewIfVisible() {
    if (!overviewFlushNeeded || isOverviewOccluded() || !isSubTabVisible('subtab-overview')) return;
    ensureUiState();
    const st = hasStore() ? N.store.getState() : null;
    const sw = st ? N.selectors?.selectActiveSwarm?.(st) : view().activeSwarm;
    const scope = st
      ? ((N.selectors?.selectGraphScope ? N.selectors.selectGraphScope(st) : N.selectors?.selectUI?.(st)?.graphScope) || 'swarm')
      : (view().graphScope || 'swarm');
    overviewFlushNeeded = false;
    if (!sw && scope !== 'workspace') return;
    renderSwarmOverview(Boolean(!sw || sw.status !== 'active'));
    const mode = st ? (N.selectors?.selectUI?.(st)?.overviewMode || 'graph') : (view().overviewMode || 'graph');
    if (scope === 'swarm' && mode === 'graph') requestAnimationFrame(() => C.swarmGraph?.resize?.());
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

  // Shared effects. The Fari strip supplies a completed transition, while
  // the fallback renderer chooses its own next selection below.
  C.applyStepSelection = function (nextSel) {
    if (hasStore()) dispatch(N.actions.itemSelected(nextSel));
    else C.S.selectedSwarmItem = nextSel;
    const k = nextSel ? `task:${nextSel.id}` : null;
    ensureGraph().setSelectedKey(k);
    if (k) ensureGraph().focusNode(k);
    if (!isStoreSubscribed()) renderSwarmOverview(true);
  };

  C.toggleStepTask = function (taskName) {
    const v = view();
    if (!taskName || !v.activeSwarm) return;
    const same = v.selectedSwarmItem?.kind === 'task' && v.selectedSwarmItem.id === taskName;
    C.applyStepSelection(same ? null : { kind: 'task', id: taskName });
  };

  function bindSwarmStoreSubscriptions() {
    if (!hasStore()) return;
    if (C.boundStore === N.store && C.storeUnsubscribes.length) return;
    for (const unsub of C.storeUnsubscribes) try { unsub(); } catch (_) {}
    C.storeUnsubscribes = [];
    selectorCacheResets.length = 0;
    C.boundStore = N.store;
    const subDetail = N.graph?.subscribeDetail || N._graphInternals?.subscribeDetail;
    if (typeof subDetail === 'function') {
      C.storeUnsubscribes.push(subDetail((open) => { if (!open) flushOverviewIfVisible(); }));
    }
    const {
      selectSwarmMemberCount, selectActiveSwarm, selectActiveSwarmId, selectActiveSwarmReady,
      selectSwarmsSlice, selectSelection,
      selectActiveUsage, selectActiveTree, selectRootSwarmId,
      selectModels, selectWorkspaceUris, selectWorkspace, selectUI,
      selectGraphScope, selectWsGraphLayout, selectWsGraphFocus,
      selectSwarmChromeSig, selectSwarmOverviewSig, selectSwarmMembersSig,
      selectSortedMemberNamesKey, selectSwarmListChromeSig, selectSwarmActiveCount,
    } = N.selectors;

    C.storeUnsubscribes.push(
      N.store.subscribe(
        (st) => ({ sid: selectActiveSwarmId(st) || '', members: selectSwarmMemberCount(st) }),
        (counts) => renderSubtabBadges(counts),
        N.shallowEqual
      ),
      subscribeKeyed(memoizeSelectorOnRefs((st, d) => {
        const sw = selectActiveSwarm(st);
        const sws = selectSwarmsSlice(st);
        const sel = selectSelection(st);
        const ui = selectUI(st);
        const ws = selectWorkspace(st);
        const rootId = selectRootSwarmId(st);
        const h = st.health;
        const needErr = !sws.loaded || !sw;
        d.push(
          sws.loaded, sws.list, sel.selectedSwarmId, sel.chatSwarmId, sel.autoFollowConv,
          sel.selectedItem, ui.swarmDetailsOpen, N.ui?.getProgressStyle?.() || 'breakout',
          (rootId && st.treeByRoot?.[rootId]?.key) || '',
          selectActiveTree(st), selectWorkspaceUris(st), ws.activeReport, ws.workspaces,
          sw, sw?.board_seq || 0, sw?.updated_at || '', sw?.status || '', sw?.archived ? 1 : 0, sw?.members, sw?.tasks, sw?.accords,
          st.active?.readyTasks, st.active?.orphanHints, st.active?.effectiveStats,
          needErr ? (h?.consecutiveErrors || 0) : 0,
          needErr ? (h?.authExpired ? 1 : 0) : 0,
          needErr ? (h?.outageMessage || '') : ''
        );
      }, (st) => {
        const sw = selectActiveSwarm(st);
        const sws = selectSwarmsSlice(st);
        const sel = selectSelection(st);
        const ui = selectUI(st);
        const ws = selectWorkspace(st);
        const rootId = selectRootSwarmId(st);
        const h = st.health;
        const errSig = (!sws.loaded || !sw)
          ? `${h?.consecutiveErrors || 0}:${h?.authExpired ? 1 : 0}:${h?.outageMessage || ''}`
          : '';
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
            ui.swarmDetailsOpen ? 1 : 0, style, selKey,
            treeKey, originSig, (selectWorkspaceUris(st) || []).join(','), peersTot, swSig, errSig,
          ].join('#'),
        };
      }), () => renderSwarmChrome()),
      subscribeKeyed((st) => {
        const sw = selectActiveSwarm(st);
        const usage = selectActiveUsage(st) || null;
        return { key: `${sw?.swarm_id || ''}|${usagePayloadSig(usage)}` };
      }, () => renderSwarmTokenPopover(selectActiveUsage(N.store.getState()) || null, false)),
      subscribeKeyed((st) => {
        const sid = selectActiveSwarmId(st) || '';
        const ui = selectUI(st);
        return {
          key: [
            sid, ui.overviewMode || 'graph',
            ui.memberStateFilter || 'all', ui.memberFilterText || '',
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
        if (isOverviewOccluded()) { overviewFlushNeeded = true; return; }
        const v = view();
        if (v.activeSwarm && v.overviewMode === 'graph' && isSubTabVisible('subtab-overview')) {
          renderSwarmOverview(true);
          requestAnimationFrame(() => C.swarmGraph?.resize?.());
        } else if (C.swarmGraph && (orientChanged || scaleChanged)) {
          C.swarmGraph.reflow?.({ clearManualOrientation: orientChanged, resetViewport: true });
        }
      }),
      subscribeKeyed(memoizeSelectorOnRefs((st, d) => {
        const sw = selectActiveSwarm(st);
        const ui = selectUI(st);
        const scope = (selectGraphScope ? selectGraphScope(st) : ui.graphScope) || 'swarm';
        const visible = isSubTabVisible('subtab-overview');
        const occluded = isOverviewOccluded();
        if ((!sw && scope !== 'workspace') || !visible || occluded) {
          if (occluded && visible && (sw || scope === 'workspace')) overviewFlushNeeded = true;
          d.push('hidden');
          return;
        }
        const sel = selectSelection(st);
        const ws = selectWorkspace(st);
        const sws = selectSwarmsSlice(st);
        const rootId = selectRootSwarmId(st);
        d.push(
          sw, sw?.board_seq || 0, sw?.updated_at || '', sw?.status || '',
          ui.activeSubTab, ui.overviewMode, scope, ui.goalExpanded,
          (selectWsGraphLayout ? selectWsGraphLayout(st) : ui.wsGraphLayout) || 'portals',
          (selectWsGraphFocus ? selectWsGraphFocus(st) : ui.wsGraphFocus) || '',
          sel.selectedItem, ws.activeReport, ws.workspaces,
          ws.graphAt, ws.graphWsKey, ws.graphLoading, ws.graphError, ws.graph,
          selectActiveUsage(st) || null,
          (rootId && st.treeByRoot?.[rootId]?.key) || '', selectActiveTree(st),
          sws.list, sws.childById, ui.subSwarmExpanded, ui.foldedDoneExpanded,
          selectActiveSwarmReady(st), selectSwarmActiveCount(st),
          st.active?.orphanHints, st.active?.effectiveStats,
          N.ui?.getModelIconPack?.() || 'elements',
          st.prefs?.graphOrientation || N.ui?.getGraphOrientation?.() || 'TD',
          st.prefs?.uiScale || N.ui?.getUIScale?.() || 'auto',
          N.ui?.getProgressStyle?.() || 'breakout'
        );
      }, (st) => {
        const sw = selectActiveSwarm(st);
        const ui = selectUI(st);
        const scope = (selectGraphScope ? selectGraphScope(st) : ui.graphScope) || 'swarm';
        if ((!sw && scope !== 'workspace') || !isSubTabVisible('subtab-overview') || isOverviewOccluded()) return HIDDEN_KEY;
        const sel = selectSelection(st);
        const ws = selectWorkspace(st);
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
        const wsScopeSig = `${wsWorkspacesSig(ws.workspaces, false)}|${wsRep?.ws_key || ''}:${(wsRep?.swarms || []).length}|${selectSwarmActiveCount(st)}`;
        const wsGraphSig = `${ws.graphAt || 0}:${ws.graphWsKey || ''}:${ws.graphLoading ? 1 : 0}:${ws.graphError || ''}:${(ws.graph?.swarms || []).length}`;
        const swKey = selectSwarmOverviewSig(st);
        const origin = resolveRootOrigin?.(sw, { swarmTree: selectActiveTree(st), swarms: sws.list }) || null;
        const originSig = origin ? `${origin.swarmId}:${origin.convId}:${origin.title}:${origin.status}` : '';
        return {
          key: [
            ui.activeSubTab || '', ui.overviewMode || 'graph', scope, wsLayout, wsFocus, wsScopeSig, wsGraphSig, ui.goalExpanded ? 1 : 0,
            sel.selectedItem ? `${sel.selectedItem.kind}:${sel.selectedItem.id}` : '',
            (selectActiveSwarmReady(st) || []).join(','),
            treeKey, originSig, usagePayloadSig(usage), childSig, subExpSig, foldExpSig,
            N.ui?.getModelIconPack?.() || 'elements',
            st.prefs?.graphOrientation || N.ui?.getGraphOrientation?.() || 'TD',
            st.prefs?.uiScale || N.ui?.getUIScale?.() || 'auto',
            N.ui?.getProgressStyle?.() || 'breakout',
            swKey,
          ].join('#'),
        };
      }), ({ key }) => {
        if (key === 'hidden') {
          if (!selectActiveSwarm(N.store.getState())) teardownDecisionCards(false);
          else abortDecisionCardsInFlight();
          return;
        }
        if (!isOverviewOccluded()) {
          overviewFlushNeeded = false;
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
      subscribeKeyed(memoizeSelectorOnRefs((st, d) => {
        const sw = selectActiveSwarm(st);
        const sel = selectSelection(st).selectedItem;
        if (!sw || !sel) { d.push('none'); return; }
        const item = sel.kind === 'task' ? sw.tasks?.[sel.id] : sel.kind === 'accord' ? sw.accords?.[sel.id] : null;
        const am = sel.kind === 'task' && item?.assignee ? (sw.members?.[item.assignee] || null) : null;
        const rootId = selectRootSwarmId(st);
        d.push(
          sw.swarm_id, sel.kind, sel.id, item, am,
          sw.board_seq || 0, sw.updated_at || '', sw.archived ? 1 : 0, sw.attention,
          st.active?.orphanHints, selectActiveUsage(st) || null,
          selectSwarmsSlice(st).childById, selectModels(st),
          N.ui?.getModelIconPack?.() || 'elements',
          (rootId && st.treeByRoot?.[rootId]?.key) || ''
        );
      }, (st) => {
        const sw = selectActiveSwarm(st);
        const sel = selectSelection(st).selectedItem;
        if (!sw || !sel) return NONE_KEY;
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
          : [item.phase, accordWinner(item), accordVoterCount(item), (item.vetoes || []).length, (item.released_rationales || []).length].join(':');
        return {
          key: [sw.swarm_id, sw.archived ? 1 : 0, sel.kind, sel.id, extra, usagePayloadSig(usage), modelsContentSig(selectModels(st)),
            N.ui?.getModelIconPack?.() || 'elements', treeKey].join('|'),
        };
      }), () => renderSwarmDetailInspector()),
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
        if (!qs('swarm-switcher-popover') || qs('swarm-switcher-popover').classList.contains('hidden')) return { key: 'closed' };
        const sws = selectSwarmsSlice(st);
        const sel = selectSelection(st);
        const ui = selectUI(st);
        const rootId = selectRootSwarmId(st);
        const treeKey = (rootId && st.treeByRoot?.[rootId]?.key) || '';
        const listSig = (sws.list || []).map((s) => `${s.swarm_id}:${s.status}:${s.archived ? 1 : 0}:${s.paused ? 1 : 0}:${s.is_remote ? 1 : 0}:${s.origin_host || ''}:${s.synced_at || ''}:${s.updated_at || ''}:${s.accepted_tasks || 0}/${s.effective_task_count ?? s.task_count ?? 0}:${s.skipped_tasks || 0}:${s.issue_count ?? ''}:${s.pending_actions || 0}:${(s.task_buckets || []).join(',')}`).join(';');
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
      subscribeKeyed(memoizeSelectorOnRefs((st, d) => {
        const sw = selectActiveSwarm(st);
        const ws = selectWorkspace(st);
        d.push(
          sw?.swarm_id || '', sw?.status || '', ws.peersOpen, ws.peersAt,
          ws.activeReport, ws.workspaces, ws.eventsWsKey, ws.eventsHeadSeq, ws.events?.length || 0
        );
      }, (st) => {
        const sw = selectActiveSwarm(st);
        const ws = selectWorkspace(st);
        const rep = ws.activeReport || resolveActiveWorkspaceReport(sw, ws.workspaces);
        const wsListSig = wsWorkspacesSig(ws.workspaces, true);
        return {
          key: [
            sw?.swarm_id || '', sw?.status || '', ws.peersOpen ? 1 : 0, ws.peersAt || 0,
            rep?.ws_key || '', rep?.version || 0, rep?.bus_seq || 0,
            wsListSig, ws.eventsWsKey || '', ws.eventsHeadSeq || 0, (ws.events || []).length,
          ].join('|'),
        };
      }), () => {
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

  function setGoalExpanded(next) {
    ensureUiState();
    const want = Boolean(next);
    if (Boolean(view().goalExpanded) === want) {
      if (!want) {
        qs('sw-ov-goal-expanded')?.classList?.add?.('hidden');
        qs('sw-ov-goal')?.setAttribute?.('aria-expanded', 'false');
        N.ui?.syncNoticeSlot?.();
      }
      return;
    }
    if (want) N.ui?.closeAllPopovers?.('sw-ov-goal-expanded');
    if (hasStore()) {
      dispatch(N.actions.uiUpdated({ goalExpanded: want }));
      if (!isStoreSubscribed() && view().activeSwarm) syncGoalCaption(view().activeSwarm);
    } else {
      C.S.goalExpanded = want;
      if (C.S.activeSwarm) syncGoalCaption(C.S.activeSwarm);
    }
  }

  function bindSwarmEvents() {
    ensureUiState();
    bindVisibilityRefresh?.();
    const toggleGoal = () => setGoalExpanded(!view().goalExpanded);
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
      ['sw-ov-goal', 'click', toggleGoal],
      ['sw-decision-cards-toggle', 'click', toggleDecisionCards],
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
        N.ui?.closeAllPopovers?.();
        const sw = view().activeSwarm;
        if (sw && !isRemoteSwarm(sw) && sw.coordinator_conversation_id) N.api.openConversation(sw.coordinator_conversation_id);
      }],
      ['btn-swarm-peek-origin', 'click', () => {
        N.ui?.closeAllPopovers?.();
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
      ['menu-swarm-archive', 'click', toggleActiveSwarmArchive], ['btn-prune-branch', 'click', onPrune], ['menu-swarm-prune', 'click', onPrune], ['menu-swarm-finish', 'click', promptFinishActiveSwarm],
      ['btn-sw-inspector-close', 'click', closeSwarmInspector],
      ['mem-filter-text', 'input', (e) => {
        const val = e?.target?.value ?? qs('mem-filter-text')?.value ?? '';
        if (hasStore()) {
          dispatch(N.actions.uiUpdated({ memberFilterText: val }));
          if (!isStoreSubscribed()) renderSwarmMembers();
        } else rerenderMembers();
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
    const stepBar = qs('sw-step-bar');
    delegateClick(stepBar, [['[data-step-task]', el => {
      if (!C.fariSteps?.mounted()) C.toggleStepTask(el.dataset.stepTask);
    }]]);
    if (stepBar) {
      let pointedTask = '';
      const setPointedTask = (taskName) => {
        const next = taskName || '';
        if (next === pointedTask) return;
        pointedTask = next;
        C.swarmGraph?.setPointedKey?.(next ? `task:${next}` : null);
      };
      stepBar.addEventListener('pointerover', (e) => {
        if (e.pointerType === 'touch') return;
        const seg = e.target?.closest?.('.board-step-seg');
        if (!seg || (typeof stepBar.contains === 'function' && !stepBar.contains(seg))) {
          setPointedTask('');
          return;
        }
        setPointedTask(C.resolveTaskFromStepSegment?.(seg) || seg.dataset?.stepTask || seg.getAttribute?.('data-step-task') || '');
      });
      stepBar.addEventListener('pointerout', (e) => {
        if (e.pointerType === 'touch') return;
        const rel = e.relatedTarget || null;
        const nextSeg = rel?.closest?.('.board-step-seg');
        if (nextSeg && (typeof stepBar.contains !== 'function' || stepBar.contains(nextSeg))) {
          setPointedTask(C.resolveTaskFromStepSegment?.(nextSeg) || nextSeg.dataset?.stepTask || nextSeg.getAttribute?.('data-step-task') || '');
          return;
        }
        setPointedTask('');
      });
      stepBar.addEventListener('pointerleave', () => setPointedTask(''));
    }
    for (let i = 0; i < MODAL_DIALOG_IDS.length; i += 1) {
      const dlg = qs(MODAL_DIALOG_IDS[i]);
      if (dlg && boundDialogCloseEls && !boundDialogCloseEls.has(dlg)) {
        boundDialogCloseEls.add(dlg);
        dlg.addEventListener?.('close', flushOverviewIfVisible);
      }
    }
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
  }

  bindVisibilityRefresh?.();

  N.swarm = {
    bindEvents: bindSwarmEvents, bindStoreSubscriptions: bindSwarmStoreSubscriptions,
    refresh: refreshSwarmView, scheduleRefresh: (opts = {}) => refreshSwarmView({ ...opts, background: true }),
    adaptiveRefreshDelayMs, getSwarmScaleCount,
    cacheInspectedDetail, preserveInspectedDetail,
    refreshUsage: refreshSwarmUsage,
    refreshPeers: refreshWorkspacePeers,
    syncBoardForActiveSwarm: (activeSwarm, fetchOpts, seq) => {
      const sw = activeSwarm === undefined ? view().activeSwarm : activeSwarm;
      return seq === undefined
        ? C.syncBoardForActiveSwarm?.(sw, fetchOpts)
        : C.syncBoardForActiveSwarm?.(sw, fetchOpts, seq);
    },
    openWorkspaceGraph, refreshWorkspaceGraph,
    renderSwitcherList: renderSwarmSwitcherList, renderMembers: renderSwarmMembers,
    renderSubTab: (name) => {
      ensureUiState();
      const sw = view().activeSwarm;
      if (!sw) return;
      ({
        overview: () => renderSwarmOverview(false),
        members: renderSwarmMembers,
      })[name]?.();
    },
    closeInspector: closeSwarmInspector, closeGoalExpanded: () => setGoalExpanded(false), openWorkspacePeersDrawer, toggleWorkspacePeersDrawer, closeWorkspacePeersDrawer,
    effectiveTaskBucket, computeSwarmLineage,
    computeEffectiveProgress, isGhostStatus, summarizeSwarmSwitcher, resolveSwitcherTaskBuckets,
    renderDetailInspector: renderSwarmDetailInspector, renderBoardHeaderBar, renderChrome: renderSwarmChrome,
    onRailPaneClosed: (paneId) => {
      ensureUiState();
      if (paneId === 'sw-inspector-panel') {
        closeSwarmInspector();
      } else if (paneId === 'plan-detail') {
        const v = view();
        hide('plan-detail', true);
        qs('subtab-members')?.classList?.remove?.('active');
        if (hasStore() && typeof N.actions?.uiSubtabSet === 'function') {
          if (v.subtab === 'members' || v.activeSubTab === 'members') {
            dispatch(N.actions.uiSubtabSet('overview'));
          }
        } else if (C.S) {
          C.S.subtab = 'overview';
          C.S.activeSubTab = 'overview';
        }
        C.onOverlayClosed?.('plan-detail');
        if (typeof requestAnimationFrame === 'function') requestAnimationFrame(() => C.swarmGraph?.resize?.());
      } else if (paneId === 'sw-decision-cards') {
        if (dcPanel.open) closeDecisionCards({ restoreFocus: false });
      } else if (paneId === 'swarm-details-drawer') {
        if (view().swarmDetailsOpen) {
          if (hasStore()) dispatch(N.actions.uiUpdated({ swarmDetailsOpen: false }));
          else C.S.swarmDetailsOpen = false;
        }
        C.clearSwarmDetailsDrawer?.();
      } else if (paneId === 'swarm-telemetry-drawer') {
        if (N.telemetryDrawer?.isOpen?.()) N.telemetryDrawer.close();
      }
      flushOverviewIfVisible();
    },
    closeDetails: () => {
      ensureUiState();
      if (dcPanel.open && dcPanel.ctrl?.getState?.()?.selectedDecisionId) return false;
      if (typeof N.ui?.hasOpenRightRail === 'function' && N.ui.hasOpenRightRail()) {
        N.ui.closeRightRail();
        return true;
      }
      const v = view();
      if (v.swarmDetailsOpen) {
        if (hasStore()) dispatch(N.actions.uiUpdated({ swarmDetailsOpen: false }));
        else C.S.swarmDetailsOpen = false;
        hide('swarm-details-drawer');
        C.clearSwarmDetailsDrawer?.();
        return true;
      }
      if (dcPanel.open) {
        return closeDecisionCards({ restoreFocus: true });
      }
      return closeWorkspacePeersDrawer();
    },
    openDecisionCards,
    closeDecisionCards,
    toggleDecisionCards,
    refreshDecisionCards,
    isDecisionCardsOpen: () => dcPanel.open,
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
    onOverlayClosed: (...a) => { C.onOverlayClosed?.(...a); flushOverviewIfVisible(); },
    onColdCachePrune: C.onColdCachePrune,
    onOutcomeClosed: () => { N.outcome?.onOutcomeClosed?.(); flushOverviewIfVisible(); },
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

  C.syncDecisionCardsPanel = syncDecisionCardsPanel;
  C.bindSwarmStoreSubscriptions = bindSwarmStoreSubscriptions;
  C.isOverviewOccluded = isOverviewOccluded;
  C.clearEventSelectorCaches = clearEventSelectorCaches;
  C.flushOverviewIfVisible = flushOverviewIfVisible;
})(window);
