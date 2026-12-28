(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  // Only permission requests and questions surface as UI blockers; autonomous
  // notices (deadlocked accords, exhausted rework) stay with the coordinator.
  const isActionableAttn = (a) => (N.fmt?.isActionableAttention ? N.fmt.isActionableAttention(a)
    : Boolean(a && a.pending && (a.kind === 'pending_permission'
      || (String(a.kind || '').includes('question') && a.kind !== 'question_answered'))));
  const { qs, trim, esc, formatStatusLabel, formatShortTime, formatDateTime, formatTokens, shortWorkspaceName, redactPaths, glyphIdForBucket, toneForBucket, glyphHtml } = N.fmt;
  const { tag, pill, btnHtml, hide, emptyHint, kvGrid, delegateClick } = N.dom || {};
  const C = N._swarmInternals;
  const { isRemoteSwarm, swarmHostLabel, getHistoryMeta, updateDetachedBar, domKeyCache, isGhostStatus, collectActionableAttention, apiArchiveSwarm, hasStore, storeState, dispatch, isStoreSubscribed, hasFlag, getEntry, sortedKeys, sameDomKey, ensureUiState, view, toggleSet, insertBeforeFirstChild, isSubTabVisible, selectSwarm, computeEffectiveProgress, updateSwarmTabTitle, buildTreePath, resolveRootOrigin, refreshSwarmView, isCancelStackExpanded, toggleCancelStackExpanded, applySwarmSummaryPatch, initDom } = C;

  const SWITCHER_BUCKET_CAP = 48;
  const SWITCHER_ROW_H = 68;
  const SWITCHER_OVERSCAN = 8;
  const SWITCHER_DEFAULT_WIN = 32;
  const SWITCHER_MAX_WIN = 60;
  const BLOCKER_CAP = 15;
  const BLOCKER_PAGE_STEP = 25;
  const SWARM_DETAILS_CACHE_MAX = 8;
  const SWARM_DETAILS_PAGE_STEP = 25;
  const SWARM_DETAILS_TEXT_LIMIT = 8 * 1024;
  const BUCKET_ORDER = ['ok', 'running', 'blocked', 'failed', 'waiting', 'pending'];
  const BUCKET_PRIORITY = ['failed', 'blocked', 'running', 'waiting', 'ok', 'pending'];

  let switcherQuery = '';
  let switcherWinKey = '';
  let switcherScrollRaf = 0;
  let switcherCancelRev = 0;
  let switcherListCache = null;
  let lastSwitcherWin = null;
  let lastCollapsedRef = null;
  let lastCollapsedKey = '';
  const blockersLimitState = new Map();
  const blockerSigCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const attnQuestionsSigCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const questionCardState = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const boundQuestionCards = typeof WeakSet !== 'undefined' ? new WeakSet() : null;
  const boundChromeEls = new WeakSet();
  const swarmDetailsCache = new Map();
  const swarmDetailsInFlight = new Set();
  const swarmDetailsUnavailable = new Set();
  const swarmDetailsPageState = new Map();
  const swarmDetailsTextExp = new Set();
  let swarmDetailsRev = 0;
  let swarmLoadingWasError = false;

  function normalizeBucketName(b) {
    const lo = String(b || '').toLowerCase();
    return (lo === 'ok' || lo === 'running' || lo === 'blocked' || lo === 'failed' || lo === 'waiting') ? lo : 'pending';
  }

  function analyzeRawSwitcherBuckets(sw) {
    if (!Array.isArray(sw?.task_buckets) || !sw.task_buckets.length) return null;
    const counts = { ok: 0, running: 0, blocked: 0, failed: 0, waiting: 0, pending: 0 };
    const normalized = [];
    for (let i = 0; i < sw.task_buckets.length; i += 1) {
      const rawLo = String(sw.task_buckets[i] || '').toLowerCase();
      if (isGhostStatus(rawLo)) continue;
      const nb = normalizeBucketName(rawLo);
      counts[nb] += 1;
      if (normalized.length <= SWITCHER_BUCKET_CAP) normalized.push(nb);
    }
    const total = counts.ok + counts.running + counts.blocked + counts.failed + counts.waiting + counts.pending;
    return { counts, total, small: total <= SWITCHER_BUCKET_CAP ? normalized : null };
  }

  function downsampleBucketCounts(counts, total, cap) {
    if (total <= 0) return [];
    const target = Math.min(total, cap);
    const alloc = { ok: 0, running: 0, blocked: 0, failed: 0, waiting: 0, pending: 0 };
    const rem = {};
    let used = 0;
    for (const k of BUCKET_ORDER) {
      const prod = (counts[k] || 0) * target;
      const floored = Math.floor(prod / total);
      alloc[k] = floored;
      rem[k] = prod - floored * total;
      used += floored;
    }
    let left = target - used;
    while (left > 0) {
      let bestK = '';
      let bestR = -1;
      for (const k of BUCKET_PRIORITY) {
        if ((counts[k] || 0) > alloc[k] && alloc[k] === 0) { bestK = k; break; }
      }
      if (!bestK) {
        for (const k of BUCKET_PRIORITY) {
          if ((counts[k] || 0) > alloc[k] && rem[k] > bestR) { bestK = k; bestR = rem[k]; }
        }
      }
      if (!bestK) break;
      alloc[bestK] += 1;
      rem[bestK] = -1;
      left -= 1;
    }
    // Guarantee visible representation for nonzero critical statuses (failed/blocked/running).
    for (const k of BUCKET_PRIORITY) {
      if ((counts[k] || 0) > 0 && alloc[k] === 0) {
        let donor = '';
        let donorN = 1;
        for (const d of BUCKET_ORDER) {
          if (alloc[d] > donorN) { donor = d; donorN = alloc[d]; }
        }
        if (donor) { alloc[donor] -= 1; alloc[k] = 1; }
      }
    }
    const out = [];
    for (const k of BUCKET_ORDER) {
      for (let i = 0; i < alloc[k] && out.length < target; i += 1) out.push(k);
    }
    return out;
  }

  function resolveSwitcherTaskBuckets(sw, rawStatsArg = null) {
    const rawStats = rawStatsArg || analyzeRawSwitcherBuckets(sw);
    if (rawStats) {
      return rawStats.small || downsampleBucketCounts(rawStats.counts, rawStats.total, SWITCHER_BUCKET_CAP);
    }
    if (sw?.tasks && typeof sw.tasks === 'object' && Object.keys(sw.tasks).length) {
      const full = computeEffectiveProgress(sw).taskBuckets || [];
      if (full.length <= SWITCHER_BUCKET_CAP) return full;
      const counts = { ok: 0, running: 0, blocked: 0, failed: 0, waiting: 0, pending: 0 };
      for (let i = 0; i < full.length; i += 1) counts[normalizeBucketName(full[i])] += 1;
      return downsampleBucketCounts(counts, full.length, SWITCHER_BUCKET_CAP);
    }
    const rawTotal = Number(sw?.task_count || 0);
    const skipped = Number(sw?.skipped_tasks || 0);
    const total = typeof sw?.effective_task_count === 'number'
      ? Math.max(0, sw.effective_task_count)
      : Math.max(0, rawTotal - skipped);
    if (total <= 0) return [];
    const cap = Math.min(total, SWITCHER_BUCKET_CAP);
    const acc = Math.max(0, Number(sw.accepted_tasks || 0));
    const fail = Math.max(0, Number(sw.failed_tasks || 0));
    const blk = Math.max(0, Number(sw.blocked_tasks || 0));
    const activeRaw = sw.active_tasks !== undefined ? Number(sw.active_tasks || 0)
      : (sw.status === 'active' ? Math.min(Number(sw.active_members || 0), Math.max(0, total - acc)) : 0);
    const run = Math.max(0, activeRaw);
    const pend = Math.max(0, total - acc - fail - blk - run);
    return downsampleBucketCounts({ ok: acc, failed: fail, blocked: blk, running: run, waiting: 0, pending: pend }, total, cap);
  }

  function summarizeSwarmSwitcher(sw, opts = {}) {
    const includeBuckets = opts?.includeBuckets !== false;
    const hasNumericCounts = typeof sw?.task_count === 'number' && typeof sw?.accepted_tasks === 'number'
      && typeof sw?.failed_tasks === 'number' && typeof sw?.blocked_tasks === 'number';
    const rawBucketStats = (includeBuckets || !hasNumericCounts) ? analyzeRawSwitcherBuckets(sw) : null;
    const buckets = includeBuckets ? resolveSwitcherTaskBuckets(sw, rawBucketStats) : null;
    const hasTasksObj = Boolean(sw?.tasks && typeof sw.tasks === 'object' && Object.keys(sw.tasks).length);
    const localProg = hasTasksObj ? computeEffectiveProgress(sw) : null;
    const skippedCount = typeof sw.skipped_tasks === 'number'
      ? Math.max(0, sw.skipped_tasks)
      : (localProg ? localProg.skipped : 0);
    const rawTotal = typeof sw.task_count === 'number'
      ? Math.max(0, sw.task_count)
      : (localProg ? localProg.totalTasks : (rawBucketStats ? rawBucketStats.total : (buckets ? buckets.length : 0)));
    const tCount = typeof sw.effective_task_count === 'number'
      ? Math.max(0, sw.effective_task_count)
      : (localProg ? localProg.effectiveTotal
        : (typeof sw.skipped_tasks === 'number' ? Math.max(0, rawTotal - skippedCount)
          : (rawBucketStats ? rawBucketStats.total : ((buckets ? buckets.length : 0) || rawTotal))));
    const accCount = typeof sw.accepted_tasks === 'number'
      ? Math.max(0, sw.accepted_tasks)
      : (localProg ? localProg.accepted : (rawBucketStats ? rawBucketStats.counts.ok : (buckets ? buckets.filter((b) => b === 'ok').length : 0)));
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
      : (localProg ? localProg.failed : (rawBucketStats ? rawBucketStats.counts.failed : (buckets ? buckets.filter((b) => b === 'failed').length : 0)));
    const blockedCount = typeof sw.blocked_tasks === 'number'
      ? Math.max(0, sw.blocked_tasks)
      : (localProg ? localProg.blocked : (rawBucketStats ? rawBucketStats.counts.blocked : (buckets ? buckets.filter((b) => b === 'blocked').length : 0)));
    const attnCount = Number(sw.pending_actions || 0);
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
      sw, buckets, rawBucketStats, tCount, rawTotal, skippedCount, accCount, mCount,
      liveCount, hasLiveCount, workingCount, hasWorkingCount, killedCount,
      failedCount, blockedCount, attnCount, issueCount, hasErr, hasWarn, hasIssue, isDone, isArchived,
    };
  }

  function clearSwarmSwitcherList() {
    switcherQuery = '';
    switcherWinKey = '';
    switcherListCache = null;
    lastSwitcherWin = null;
    const inp = qs('switcher-filter-text');
    if (inp && inp.value) inp.value = '';
    const list = qs('swarm-switcher-list');
    if (list) {
      domKeyCache?.delete(list);
      if (list.innerHTML) list.innerHTML = '';
    }
    const bar = qs('swarm-switcher-bar');
    if (bar) {
      domKeyCache?.delete(bar);
    }
  }

  function observeSwitcherPopoverClose() {
    const pop = qs('swarm-switcher-popover');
    if (!pop || boundChromeEls.has(pop)) return;
    boundChromeEls.add(pop);
    if (typeof MutationObserver !== 'undefined') {
      let wasHidden = Boolean(pop.classList?.contains?.('hidden'));
      new MutationObserver(() => {
        const isHidden = Boolean(pop.classList?.contains?.('hidden'));
        if (isHidden === wasHidden) return;
        wasHidden = isHidden;
        if (isHidden) clearSwarmSwitcherList();
      }).observe(pop, { attributes: true, attributeFilter: ['class'] });
    }
  }

  function computeSwitcherWindow(total, scrollTop, clientHeight) {
    if (total <= 0) return { start: 0, end: 0, topPx: 0, bottomPx: 0, virtualized: false };
    const vh = Math.max(0, Number(clientHeight) || 0);
    const visRows = vh > 0 ? Math.max(1, Math.ceil(vh / SWITCHER_ROW_H)) : Math.max(1, SWITCHER_DEFAULT_WIN - SWITCHER_OVERSCAN * 2);
    const winLen = Math.min(total, Math.min(SWITCHER_MAX_WIN, Math.max(SWITCHER_DEFAULT_WIN, visRows + SWITCHER_OVERSCAN * 2)));
    if (total <= winLen) return { start: 0, end: total, topPx: 0, bottomPx: 0, virtualized: false };
    const st = Math.max(0, Number(scrollTop) || 0);
    const firstVis = Math.floor(st / SWITCHER_ROW_H);
    let start = Math.max(0, firstVis - SWITCHER_OVERSCAN);
    if (start + winLen > total) start = Math.max(0, total - winLen);
    const end = Math.min(total, start + winLen);
    return {
      start,
      end,
      topPx: start * SWITCHER_ROW_H,
      bottomPx: Math.max(0, total - end) * SWITCHER_ROW_H,
      virtualized: true,
    };
  }

  function isNodeBefore(parent, node, ref) {
    if (!node || !parent || node.parentNode !== parent) return false;
    if (!ref || node === ref) return true;
    if (typeof node.compareDocumentPosition === 'function') {
      return (node.compareDocumentPosition(ref) & 4) !== 0;
    }
    if (parent.children && typeof parent.children.indexOf === 'function') {
      const ni = parent.children.indexOf(node);
      const ri = parent.children.indexOf(ref);
      if (ni >= 0 && ri >= 0) return ni < ri;
    }
    if (typeof node.nextElementSibling !== 'undefined') {
      let cur = node.nextElementSibling;
      while (cur) {
        if (cur === ref) return true;
        cur = cur.nextElementSibling;
      }
      return false;
    }
    return true;
  }

  function ensureSwitcherSearchInput(list, totalCount, multiMachine = false) {
    let inp = qs('switcher-filter-text');
    let wrap = qs('swarm-switcher-search-wrap');
    const bar = qs('swarm-switcher-bar');
    const parent = (bar && bar.parentNode) || list?.parentNode || null;
    if (!wrap && !inp && parent && typeof document?.createElement === 'function') {
      wrap = document.createElement('div');
      wrap.id = 'swarm-switcher-search-wrap';
      wrap.className = 'switcher-search-wrap';
    }
    if (!inp && wrap && typeof document?.createElement === 'function') {
      inp = document.createElement('input');
      inp.id = 'switcher-filter-text';
      inp.type = 'search';
      inp.className = 'compact-search switcher-search-input';
      inp.placeholder = 'Filter swarms by title or ID…';
      inp.setAttribute?.('aria-label', 'Filter swarms by title or ID');
      wrap.appendChild(inp);
    }
    if (wrap && parent && typeof parent.insertBefore === 'function') {
      const ref = (bar && bar.parentNode === parent) ? bar : (list && list.parentNode === parent ? list : null);
      if (!isNodeBefore(parent, wrap, ref)) {
        if (wrap.parentNode && typeof wrap.parentNode.removeChild === 'function') {
          wrap.parentNode.removeChild(wrap);
        }
        if (typeof insertBeforeFirstChild === 'function') {
          insertBeforeFirstChild(parent, wrap, bar, list);
        } else {
          parent.insertBefore(wrap, ref);
        }
      }
    }
    if (inp) {
      const ph = multiMachine ? 'Filter by title, ID, or machine…' : 'Filter swarms by title or ID…';
      if (inp.placeholder !== ph) {
        inp.placeholder = ph;
        inp.setAttribute?.('aria-label', multiMachine ? 'Filter swarms by title, ID, or machine' : 'Filter swarms by title or ID');
      }
    }
    if (wrap) {
      const wantHidden = totalCount <= 1;
      if (wrap.classList.contains('hidden') !== wantHidden) wrap.classList.toggle('hidden', wantHidden);
    }
    if (inp && !boundChromeEls.has(inp)) {
      boundChromeEls.add(inp);
      inp.addEventListener('click', (e) => e.stopPropagation());
      inp.addEventListener('keydown', (e) => { if (e.key !== 'Escape') e.stopPropagation(); });
      inp.addEventListener('input', () => {
        switcherQuery = inp.value || '';
        if (list) list.scrollTop = 0;
        renderSwarmSwitcherList();
      });
    }
    return inp;
  }

  function bindSwitcherBarControls(bar) {
    if (!bar || boundChromeEls.has(bar)) return;
    boundChromeEls.add(bar);
    bar._stopClickBound = true;
    bar.onclick = (e) => {
      e?.stopPropagation?.();
      const btn = e?.target?.closest?.('[data-switcher-filter]');
      if (!btn) return;
      const next = btn.dataset?.switcherFilter || 'all';
      if (view().switcherFilter !== next) {
        const list = qs('swarm-switcher-list');
        if (list) list.scrollTop = 0;
        if (hasStore()) {
          dispatch(N.actions.uiUpdated({ switcherFilter: next }));
          renderSwarmSwitcherList();
        } else {
          C.S.switcherFilter = next;
          renderSwarmSwitcherList();
        }
      }
    };
  }

  const archiveInFlight = new Set();
  async function setSwarmArchived(swarmId, archived, opts = {}) {
    const sid = String(swarmId || '').trim();
    const nextArch = Boolean(archived);
    if (!sid || archiveInFlight.has(sid)) return false;
    archiveInFlight.add(sid);
    const syncArchiveBtn = () => {
      const btn = qs('menu-swarm-archive');
      if (btn) btn.disabled = archiveInFlight.has(view().activeSwarm?.swarm_id || '');
    };
    syncArchiveBtn();
    try {
      const resp = await apiArchiveSwarm(sid, nextArch);
      const archivedNow = typeof resp?.archived === 'boolean' ? resp.archived : nextArch;
      const stActive = hasStore() ? storeState().active : null;
      const curActive = view().activeSwarm;
      const baseSw = (curActive?.swarm_id === sid ? curActive : null) || stActive?.byId?.[sid] || null;
      if (baseSw && Boolean(baseSw.archived) !== archivedNow) {
        const patched = { ...baseSw, archived: archivedNow };
        if (hasStore()) {
          const isCurrent = curActive?.swarm_id === sid || view().selectedSwarmId === sid;
          const readyForSid = stActive?.readyById?.[sid] || (curActive?.swarm_id === sid ? stActive?.readyTasks : []) || [];
          dispatch(N.actions.swarmDetailLoaded(patched, readyForSid, { activate: isCurrent }));
        } else {
          C.S.activeSwarm = patched;
        }
      }
      applySwarmSummaryPatch(sid, { archived: archivedNow });
      const swTitle = (view().swarms || []).find((s) => s.swarm_id === sid)?.title
        || (curActive?.swarm_id === sid ? curActive.title : '')
        || sid;
      const toastOpts = { variant: 'ok' };
      if (opts.allowUndo !== false) {
        toastOpts.undoLabel = 'Undo';
        toastOpts.onUndo = () => setSwarmArchived(sid, !archivedNow, { allowUndo: false, throwOnError: true });
      }
      N.ui?.showToast?.(`${archivedNow ? 'Archived' : 'Restored'} "${swTitle}".`, toastOpts);
      if (!hasStore() || !isStoreSubscribed()) {
        renderSwarmChrome();
        if (view().selectedSwarmItem && view().activeSwarm?.swarm_id === sid) C.renderSwarmDetailInspector?.();
      }
      if (!qs('swarm-switcher-popover')?.classList?.contains?.('hidden')) renderSwarmSwitcherList();
      return true;
    } catch (err) {
      if (opts.throwOnError) throw err;
      N.ui?.showToast?.(redactPaths(err?.message || `Could not ${nextArch ? 'archive' : 'restore'} swarm.`), { variant: 'err' });
      return false;
    } finally {
      archiveInFlight.delete(sid);
      syncArchiveBtn();
    }
  }

  function toggleActiveSwarmArchive() {
    N.ui?.closeAllPopovers?.();
    const sw = view().activeSwarm;
    if (!sw || isRemoteSwarm(sw)) return Promise.resolve(false);
    return setSwarmArchived(sw.swarm_id, !Boolean(sw.archived));
  }

  function bindSwitcherListControls(list) {
    if (!list || boundChromeEls.has(list)) return;
    boundChromeEls.add(list);
    list.onclick = (e) => {
      const wsBtn = e?.target?.closest?.('[data-open-ws-graph]');
      if (wsBtn) {
        e.stopPropagation?.();
        const layout = wsBtn.dataset?.openWsGraph || 'portals';
        N.ui?.closeAllPopovers?.();
        C.openWorkspaceGraph(layout);
        return;
      }
      const togBtn = e?.target?.closest?.('[data-tree-toggle]');
      if (togBtn) {
        e.stopPropagation?.();
        const tid = togBtn.dataset?.treeToggle;
        if (!tid) return;
        if (hasStore()) {
          dispatch(N.actions.treeNodeCollapsedToggled(tid));
          if (!isStoreSubscribed()) renderSwarmSwitcherList();
        } else {
          toggleSet(C.S.collapsedTreeNodes, tid);
          renderSwarmSwitcherList();
        }
        return;
      }
      const stackRow = e?.target?.closest?.('[data-cancel-stack]');
      if (stackRow) {
        const sk = stackRow.dataset?.cancelStack;
        if (!sk) return;
        toggleCancelStackExpanded(sk);
        switcherCancelRev += 1;
        renderSwarmSwitcherList();
        return;
      }
      const swRow = e?.target?.closest?.('[data-switch-swarm]');
      if (swRow) {
        selectSwarm(swRow.dataset?.switchSwarm);
      }
    };
    list.addEventListener?.('keydown', (e) => {
      if (e?.target?.closest?.('[data-open-ws-graph], [data-tree-toggle]')) {
        e.stopPropagation?.();
        return;
      }
      if (e.key !== 'Enter' && e.key !== ' ') return;
      const stackRow = e?.target?.closest?.('[data-cancel-stack]');
      if (stackRow) {
        e.preventDefault?.();
        const sk = stackRow.dataset?.cancelStack;
        if (!sk) return;
        toggleCancelStackExpanded(sk);
        switcherCancelRev += 1;
        renderSwarmSwitcherList();
        return;
      }
      const swRow = e?.target?.closest?.('[data-switch-swarm]');
      if (swRow) {
        e.preventDefault?.();
        selectSwarm(swRow.dataset?.switchSwarm);
      }
    });
    list.addEventListener?.('scroll', () => {
      if (switcherScrollRaf) return;
      switcherScrollRaf = 1;
      requestAnimationFrame(() => {
        switcherScrollRaf = 0;
        renderSwarmSwitcherList();
      });
    }, { passive: true });
  }

  function renderSwarmSwitcherList() {
    ensureUiState();
    observeSwitcherPopoverClose();
    const v = view();
    const [bar, list] = [qs('swarm-switcher-bar'), qs('swarm-switcher-list')];
    if (!list) return;
    if (qs('swarm-switcher-popover')?.classList?.contains?.('hidden')) {
      clearSwarmSwitcherList();
      return;
    }
    // Read scroll geometry before any DOM writes (search input insertion, bar.innerHTML, scrollTop reset).
    const prevScrollTop = Number(list.scrollTop) || 0;
    const clientHeight = Number(list.clientHeight) || 0;
    const hist = getHistoryMeta?.() || null;
    const hasRemote = v.swarms.some((s) => isRemoteSwarm(s));
    const showHosts = hasRemote || Boolean(hist?.configured);
    const allowedFilters = hasRemote ? ['all', 'local', 'issues', 'done', 'archived'] : ['all', 'issues', 'done', 'archived'];
    const filter = allowedFilters.includes(v.switcherFilter) ? v.switcherFilter : 'all';
    if (!hasStore()) C.S.switcherFilter = filter;
    const searchInp = ensureSwitcherSearchInput(list, v.swarms.length, showHosts);
    const rawSq = (searchInp?.value ?? switcherQuery ?? '').trim().toLowerCase();
    const nextWinKey = `${filter}|${rawSq}`;
    const resetScroll = switcherWinKey !== nextWinKey;
    if (resetScroll) switcherWinKey = nextWinKey;
    const effScrollTop = resetScroll ? 0 : prevScrollTop;
    const colNodes = v.collapsedTreeNodes;
    let collapsedKey;
    if (colNodes && !(colNodes instanceof Set) && colNodes === lastCollapsedRef) {
      collapsedKey = lastCollapsedKey;
    } else {
      collapsedKey = sortedKeys(colNodes).join(',');
      if (colNodes && !(colNodes instanceof Set)) {
        lastCollapsedRef = colNodes;
        lastCollapsedKey = collapsedKey;
      }
    }
    const swarms = v.swarms;
    let cached = switcherListCache;
    let cacheHit = Boolean(
      cached
      && cached.swarmsRef === swarms
      && cached.swarmsLen === swarms.length
      && cached.filter === filter
      && cached.rawSq === rawSq
      && cached.collapsedKey === collapsedKey
      && cached.cancelRev === switcherCancelRev
    );
    if (cacheHit && !hasStore()) {
      for (let i = 0; i < swarms.length; i += 1) {
        if (swarms[i] !== cached.itemRefs[i]) { cacheHit = false; break; }
      }
    }
    if (!cacheHit) {
      const summaries = swarms.map((sw) => summarizeSwarmSwitcher(sw, { includeBuckets: false }));
      const metaById = new Map(summaries.map((m) => [m.sw.swarm_id, m]));
      const liveSummaries = summaries.filter((m) => !m.isArchived);
      const archivedSummaries = summaries.filter((m) => m.isArchived);
      const localCount = liveSummaries.filter((m) => !isRemoteSwarm(m.sw)).length;
      const issueCount = liveSummaries.filter((m) => m.hasIssue).length;
      const doneCount = liveSummaries.filter((m) => m.isDone).length;
      const activeSummaries = liveSummaries.filter((m) => m.sw.status === 'active');
      const activeRosterAgents = activeSummaries.reduce((sum, m) => sum + Number(m.mCount || 0), 0);
      const activeLiveAgents = activeSummaries.reduce((sum, m) => sum + Number(m.liveCount || 0), 0);
      const activeWorkingAgents = activeSummaries.reduce((sum, m) => sum + Number(m.workingCount || 0), 0);
      const activeKilledAgents = activeSummaries.reduce((sum, m) => sum + Number(m.killedCount || 0), 0);
      const activeHasWorking = activeSummaries.length > 0 && activeSummaries.every((m) => m.hasWorkingCount);
      const activeHasLive = activeSummaries.length > 0 && activeSummaries.every((m) => m.hasLiveCount);
      const tabFiltered = filter === 'archived'
        ? archivedSummaries
        : liveSummaries.filter((m) => (filter === 'local' ? !isRemoteSwarm(m.sw) : filter === 'issues' ? m.hasIssue : filter === 'done' ? m.isDone : true));
      const visible = !rawSq
        ? tabFiltered
        : tabFiltered.filter((m) => {
          const s = m.sw;
          const remoteTag = isRemoteSwarm(s) ? 'remote' : 'local';
          return `${s.title || ''} ${s.swarm_id || ''} ${s.goal_purpose || ''} ${s.parent_task_name || ''} ${s.status || ''} ${s.origin_host || ''} ${s.origin_host_kind || ''} ${remoteTag}`
            .toLowerCase().includes(rawSq);
        });
      const visibleAgents = visible.reduce((sum, m) => sum + Number((m.sw.status === 'active' && m.hasLiveCount) ? m.liveCount : (m.mCount || 0)), 0);
      let fleetLabel = `${visibleAgents === 1 ? '1 agent' : `${visibleAgents} agents`}`;
      let fleetTip = `${activeRosterAgents} agents across ${activeSummaries.length} active swarm${activeSummaries.length === 1 ? '' : 's'} · ${liveSummaries.reduce((sum, m) => sum + Number(m.mCount || 0), 0)} total across ${liveSummaries.length} swarms`;
      if (filter === 'all' && !rawSq && activeSummaries.length > 0) {
        if (activeHasWorking) {
          fleetLabel = `${activeWorkingAgents} running`;
          const parked = Math.max(0, activeLiveAgents - activeWorkingAgents);
          fleetTip = `${activeWorkingAgents} running · ${parked} parked${activeKilledAgents > 0 ? ` · ${activeKilledAgents} killed` : ''} across ${activeSummaries.length} active swarm${activeSummaries.length === 1 ? '' : 's'} (${activeRosterAgents} roster across ${liveSummaries.length} swarms)`;
        } else if (activeHasLive) {
          fleetLabel = `${activeLiveAgents} live`;
          fleetTip = `${activeLiveAgents} live (non-killed)${activeKilledAgents > 0 ? ` · ${activeKilledAgents} killed` : ''} across ${activeSummaries.length} active swarm${activeSummaries.length === 1 ? '' : 's'} (${activeRosterAgents} roster)`;
        } else if (activeRosterAgents > 0) {
          fleetLabel = activeRosterAgents === 1 ? '1 active agent' : `${activeRosterAgents} active`;
        }
      }
      const barSig = `${filter}|${liveSummaries.length}:${issueCount}:${doneCount}:${archivedSummaries.length}|${fleetLabel}|${fleetTip}`;
      const barCounts = { live: liveSummaries.length, local: localCount, issue: issueCount, done: doneCount, archived: archivedSummaries.length, fleetLabel, fleetTip };
      let emptySig = '';
      let emptyMsg = '';
      let flatUnits = [];
      const kidsMap = new Map();
      let activeRootsLen = 0;
      let restRootsLen = 0;
      if (!swarms.length) {
        emptySig = 'empty:none';
        emptyMsg = emptyHint('No swarms yet.', 'padding:8px;');
      } else if (!visible.length) {
        const msg = rawSq ? `No swarms matching "${esc(rawSq)}".`
          : filter === 'local' ? 'No local swarms.'
          : filter === 'issues' ? 'No swarms with active issues.'
          : filter === 'done' ? 'No completed swarms yet.'
          : filter === 'archived' ? 'No archived swarms.'
          : 'All swarms are archived.';
        emptySig = `empty:${filter}:${rawSq}`;
        emptyMsg = emptyHint(msg, 'padding:12px;');
      } else {
        const recencyMs = (sw) => {
          const raw = sw?.updated_at || sw?.created_at || '';
          const parsed = raw ? Date.parse(raw) : 0;
          return Number.isFinite(parsed) ? parsed : 0;
        };
        const byRecentDesc = (a, b) => recencyMs(b) - recencyMs(a) || String(b.swarm_id || '').localeCompare(String(a.swarm_id || ''));
        const visById = new Map(visible.map((m) => [m.sw.swarm_id, m.sw]));
        const roots = [];
        for (const { sw } of visible) {
          const pid = sw.parent_swarm_id || '';
          if (pid && visById.has(pid) && pid !== sw.swarm_id) (kidsMap.get(pid) || kidsMap.set(pid, []).get(pid)).push(sw);
          else roots.push(sw);
        }
        for (const kids of kidsMap.values()) kids.sort(byRecentDesc);
        const activeRoots = roots.filter((sw) => sw.status === 'active').sort(byRecentDesc);
        const restRoots = roots.filter((sw) => sw.status !== 'active').sort(byRecentDesc);
        activeRootsLen = activeRoots.length;
        restRootsLen = restRoots.length;
        const pushNodeUnits = (sw, depth, seen, targetArr) => {
          if (!sw || seen.has(sw.swarm_id)) return;
          seen.add(sw.swarm_id);
          targetArr.push({ kind: 'node', sw, depth });
          const children = kidsMap.get(sw.swarm_id) || [];
          if (children.length && !hasFlag(colNodes, sw.swarm_id)) {
            for (const ch of children) pushNodeUnits(ch, depth + 1, seen, targetArr);
          }
        };
        const activeUnits = [];
        for (const sw of activeRoots) pushNodeUnits(sw, 0, new Set(), activeUnits);
        const isFoldableCancelled = (sw) => (sw?.status === 'cancelled' || sw?.status === 'pruned') && !(kidsMap.get(sw.swarm_id)?.length);
        const normStackTitle = (sw) => String(sw?.title || sw?.swarm_id || '').trim().toLowerCase();
        const restUnits = [];
        for (let i = 0; i < restRoots.length; ) {
          const first = restRoots[i];
          if (!isFoldableCancelled(first)) {
            pushNodeUnits(first, 0, new Set(), restUnits);
            i += 1;
            continue;
          }
          const keyTitle = normStackTitle(first);
          let j = i + 1;
          while (j < restRoots.length && isFoldableCancelled(restRoots[j]) && normStackTitle(restRoots[j]) === keyTitle) j += 1;
          const group = restRoots.slice(i, j);
          i = j;
          if (group.length < 2) {
            pushNodeUnits(first, 0, new Set(), restUnits);
            continue;
          }
          const stackKey = `cancel-stack:${first.swarm_id}:${group.length}`;
          const expanded = isCancelStackExpanded(stackKey);
          restUnits.push({ kind: 'cancel-stack', first, group, stackKey, expanded });
          if (expanded) {
            for (const sw of group) restUnits.push({ kind: 'node', sw, depth: 0, inStack: true });
          }
        }
        const activeGroupMetas = activeRoots.map((sw) => metaById.get(sw.swarm_id) || summarizeSwarmSwitcher(sw, { includeBuckets: false }));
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
        if (activeUnits.length) {
          flatUnits.push({ kind: 'divider', active: true, count: activeRootsLen, label: activeGroupLabel, tip: activeGroupTip });
          for (let i = 0; i < activeUnits.length; i += 1) flatUnits.push(activeUnits[i]);
        }
        if (restUnits.length) {
          if (activeUnits.length) flatUnits.push({ kind: 'divider', active: false, count: restRootsLen });
          for (let i = 0; i < restUnits.length; i += 1) flatUnits.push(restUnits[i]);
        }
      }
      cached = {
        swarmsRef: swarms, swarmsLen: swarms.length, itemRefs: hasStore() ? null : swarms.slice(),
        filter, rawSq, collapsedKey, cancelRev: switcherCancelRev,
        metaById, kidsMap, flatUnits, activeRootsLen, restRootsLen, barSig, barCounts, emptySig, emptyMsg,
      };
      switcherListCache = cached;
      lastSwitcherWin = null;
    }
    const { metaById, kidsMap, flatUnits, activeRootsLen, restRootsLen, barSig, barCounts, emptySig, emptyMsg } = cached;
    if (resetScroll && prevScrollTop !== 0) list.scrollTop = 0;
    if (bar) {
      bindSwitcherBarControls(bar);
      const syncNote = [hist?.syncing && 'Syncing…', hist?.truncated && 'Showing limited peer history'].filter(Boolean).join(' · ');
      const fullBarSig = `${barSig}|${hasRemote ? 1 : 0}:${barCounts.local}|${syncNote}`;
      if (!sameDomKey(bar, 'swbar', fullBarSig)) {
        const localChip = hasRemote
          ? `<button type="button" class="filter-chip${filter === 'local' ? ' active' : ''}" data-switcher-filter="local" aria-pressed="${filter === 'local'}">Local ${barCounts.local}</button>`
          : '';
        const syncHtml = syncNote ? `<span class="switcher-sync-note muted-text" role="status">${esc(syncNote)}</span>` : '';
        bar.innerHTML = `<div class="switcher-chips" role="tablist" aria-label="Filter swarms">`
          + `<button type="button" class="filter-chip${filter === 'all' ? ' active' : ''}" data-switcher-filter="all" aria-pressed="${filter === 'all'}">All ${barCounts.live}</button>`
          + localChip
          + `<button type="button" class="filter-chip${filter === 'issues' ? ' active' : ''}" data-switcher-filter="issues" aria-pressed="${filter === 'issues'}"><span class="chip-issue-dot" aria-hidden="true">●</span> Issues ${barCounts.issue}</button>`
          + `<button type="button" class="filter-chip${filter === 'done' ? ' active' : ''}" data-switcher-filter="done" aria-pressed="${filter === 'done'}">Done ${barCounts.done}</button>`
          + `<button type="button" class="filter-chip${filter === 'archived' ? ' active' : ''}" data-switcher-filter="archived" aria-pressed="${filter === 'archived'}">Archived (${barCounts.archived})</button>`
          + `</div>`
          + `${syncHtml}<span class="switcher-fleet-agents tnum" title="${esc(barCounts.fleetTip)}">${esc(barCounts.fleetLabel)}</span>`;
      }
    }
    bindSwitcherListControls(list);
    if (emptySig) {
      lastSwitcherWin = null;
      if (!sameDomKey(list, 'switcher', emptySig)) list.innerHTML = emptyMsg;
      return;
    }
    const style = N.ui?.getProgressStyle?.() || 'breakout';
    const selId = v.selectedSwarmId || '';
    const win = computeSwitcherWindow(flatUnits.length, effScrollTop, clientHeight);
    if (
      cacheHit
      && hasStore()
      && lastSwitcherWin
      && lastSwitcherWin.list === list
      && lastSwitcherWin.cache === cached
      && lastSwitcherWin.style === style
      && lastSwitcherWin.showHosts === showHosts
      && lastSwitcherWin.selId === selId
      && lastSwitcherWin.start === win.start
      && lastSwitcherWin.end === win.end
      && lastSwitcherWin.total === flatUnits.length
      && lastSwitcherWin.usageCache === v.swarmUsageCache
      && lastSwitcherWin.activeUsage === v.swarmUsage
      && domKeyCache?.get?.(list)?.switcher !== undefined
    ) return;
    const shownUnits = flatUnits.slice(win.start, win.end);

    // Downsample task buckets ONLY for the mounted sliding window.
    const winBucketsById = new Map();
    for (let i = 0; i < shownUnits.length; i += 1) {
      const u = shownUnits[i];
      if (u.kind !== 'node' || !u.sw) continue;
      const m = metaById.get(u.sw.swarm_id);
      winBucketsById.set(u.sw.swarm_id, resolveSwitcherTaskBuckets(u.sw, m?.rawBucketStats || null));
    }

    const unitSig = (u) => {
      if (u.kind === 'divider') return u.active ? `da:${u.count}:${u.label}:${u.tip}` : `dr:${u.count}`;
      if (u.kind === 'cancel-stack') return `cs:${u.stackKey}:${u.expanded ? 1 : 0}`;
      const m = metaById.get(u.sw.swarm_id) || summarizeSwarmSwitcher(u.sw, { includeBuckets: false });
      const buckets = winBucketsById.get(u.sw.swarm_id) || [];
      const cachedUsage = (u.sw.swarm_id === v.activeSwarm?.swarm_id && v.swarmUsage)
        ? v.swarmUsage
        : (hasStore()
          ? (getEntry(v.swarmUsageCache, u.sw.swarm_id)?.data || null)
          : (N.api?.lruGetUsage?.(v.swarmUsageCache, u.sw.swarm_id)?.data || getEntry(v.swarmUsageCache, u.sw.swarm_id)?.data || null));
      const tokNum = cachedUsage?.total
        ? (cachedUsage.total.input_tokens || 0) + (cachedUsage.total.cache_read_tokens || 0) + (cachedUsage.total.output_tokens || 0)
        : Number(u.sw.total_tokens || u.sw.tokens || 0);
      return `n:${u.sw.swarm_id}:${u.sw.title || ''}:${u.depth}:${u.sw.status}:${u.sw.updated_at || ''}:${u.sw.paused ? 1 : 0}:${u.sw.archived ? 1 : 0}:${isRemoteSwarm(u.sw) ? 1 : 0}:${u.sw.origin_host || ''}:${u.sw.synced_at || ''}:${hasFlag(v.collapsedTreeNodes, u.sw.swarm_id) ? 1 : 0}:${m.mCount}:${m.liveCount}:${m.attnCount}:${tokNum}:${m.accCount}/${m.tCount}:${m.skippedCount}:${m.failedCount}:${m.blockedCount}:${m.workingCount}:${buckets.join('')}`;
    };
    const listSig = [
      filter, rawSq, style, showHosts ? 1 : 0, v.selectedSwarmId || '',
      flatUnits.length, win.start, win.end, win.topPx, win.bottomPx,
      activeRootsLen, restRootsLen,
      shownUnits.map(unitSig).join(','),
    ].join('|');
    lastSwitcherWin = {
      list, cache: cached, style, showHosts, selId, start: win.start, end: win.end,
      total: flatUnits.length, usageCache: v.swarmUsageCache, activeUsage: v.swarmUsage,
    };
    if (sameDomKey(list, 'switcher', listSig)) return;
    const renderCardHtml = (sw, depth) => {
      if (!sw) return '';
      const {
        tCount, skippedCount, accCount, mCount, liveCount, hasLiveCount, workingCount, hasWorkingCount, killedCount,
        failedCount, blockedCount, attnCount, issueCount: swIssueCount,
        hasErr, hasWarn, isDone, isArchived,
      } = metaById.get(sw.swarm_id) || summarizeSwarmSwitcher(sw, { includeBuckets: false });
      const buckets = winBucketsById.get(sw.swarm_id) || [];
      const isCancelled = sw.status === 'cancelled' || sw.status === 'pruned';
      const isPaused = sw.status !== 'active' || Boolean(sw.paused);
      const pct = tCount > 0 ? Math.min(100, Math.round((accCount / tCount) * 100)) : (isDone ? 100 : 0);
      const ringTone = isCancelled ? 'muted'
        : hasErr ? 'err' : hasWarn ? 'warn'
        : (isDone || (tCount > 0 && accCount >= tCount)) ? 'ok' : 'active';
      const children = kidsMap.get(sw.swarm_id) || [];
      const collapsed = hasFlag(v.collapsedTreeNodes, sw.swarm_id);
      const ctxTag = sw.parent_task_name ? `d=${sw.depth || depth} · ${C.humanizeTaskTitle(sw.parent_task_name)} · ` : (depth > 0 ? `d=${sw.depth || depth} · ` : '');
      const tog = children.length
        ? btnHtml('tree-toggle', `data-tree-toggle="${esc(sw.swarm_id)}" aria-expanded="${!collapsed}" `
            + `aria-label="${collapsed ? 'Expand' : 'Collapse'} child swarms"`, collapsed ? '▸' : '▾')
        : (depth > 0 ? '<span class="tree-branch-mark" aria-hidden="true">└</span>' : '');
      const ringPct = tCount > 0 ? pct : (isDone ? 100 : (isCancelled ? 0 : 25));
      const ringTitle = tCount > 0
        ? `${accCount}/${tCount} accepted${skippedCount > 0 ? ` · ${skippedCount} skipped` : ''}`
        : (isDone ? 'Completed' : formatStatusLabel(sw.status || 'active'));
      const leadRing = C.swarmProgressRingHtml(ringPct, 20, ringTone, ringTitle);
      let rightPillCls = (isDone || (!isCancelled && tCount > 0 && accCount >= tCount)) ? 'pill-ok' : (isCancelled ? 'pill-cancelled' : 'pill-active');
      let stLbl = isDone ? 'Done'
        : sw.status === 'pruned' ? 'Pruned'
        : sw.status === 'cancelled' ? 'Cancelled'
        : (tCount > 0 && accCount >= tCount ? 'Done'
          : (tCount > 0 ? `${accCount}/${tCount}` : formatStatusLabel(sw.status || 'active')));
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
      const crowdedCls = buckets.length > 24 ? ' crowded' : '';
      const barHtml = buckets.length > 0
        ? `<div class="board-step-bar is-mini style-${esc(style)}${crowdedCls}${isPaused ? ' is-paused' : ''}${isCancelled ? ' is-cancelled' : ''}" data-progress-style="${esc(style)}" style="grid-template-columns:repeat(${buckets.length}, minmax(0, 1fr));" aria-hidden="true">`
          + buckets.map((b, idx) => {
            const stCls = C.stepSegClassForBucket(b);
            return C.stepSegHtml('span', `board-step-seg ${stCls}`, '', stCls, style, idx, buckets.length);
          }).join('') + '</div>'
        : '';
      const titleText = sw.title || sw.swarm_id;
      const remote = isRemoteSwarm(sw);
      const hostLbl = swarmHostLabel(sw);
      const hostTipParts = [
        hostLbl ? `Machine: ${hostLbl}` : '',
        remote ? 'remote · read-only' : 'this machine',
        sw.origin_host_kind || '',
        remote && sw.synced_at ? `synced ${formatShortTime(sw.synced_at)}` : '',
      ].filter(Boolean);
      const hostPill = (showHosts && hostLbl)
        ? pill(`pill-host switcher-host-pill${remote ? ' is-remote' : ' is-local'}`, hostLbl, hostTipParts.join(' · '))
        : '';
      const cardCls = `run-picker-item${depth > 0 || children.length ? ' tree-row' : ''}${sw.swarm_id === v.selectedSwarmId ? ' active' : ''}${!isCancelled && hasErr ? ' is-err' : ''}${isPaused ? ' is-paused' : ''}${isCancelled ? ' is-cancelled' : ''}${isArchived ? ' is-archived' : ''}${remote ? ' is-remote' : ''}`;
      const indentAttr = depth > 0 ? ` style="margin-left:${Math.min(depth, 5) * 14}px;"` : '';
      return `<div class="${cardCls}" role="button" tabindex="0" data-switch-swarm="${esc(sw.swarm_id)}"${indentAttr}>`
        + `<div class="switcher-card-top">`
        + `<div class="switcher-card-left">${tog}${leadRing}<div class="switcher-card-info">`
        + `<div class="switcher-card-title" title="${esc(titleText)}">${esc(titleText)}</div>`
        + `<div class="switcher-card-sub tnum"${agentTip ? ` title="${esc(agentTip)}"` : ''}>${esc(metaLine)}</div>`
        + `</div></div>`
        + `<div class="switcher-card-right">${hostPill}${pill(`${rightPillCls} switcher-status-pill tnum`, stLbl)}</div>`
        + `</div>${barHtml}</div>`;
    };
    const renderUnitHtml = (u) => {
      if (u.kind === 'divider') {
        if (u.active) {
          return `<div class="switcher-sec-divider is-active">`
            + `<span class="switcher-sec-dot" aria-hidden="true"></span>`
            + `<span>Active · ${u.count}</span>`
            + `<span class="switcher-sec-line" aria-hidden="true"></span>`
            + `<span class="switcher-sec-meta tnum"${u.tip ? ` title="${esc(u.tip)}"` : ''}>${esc(u.label)}</span>`
            + `<button type="button" class="switcher-ws-graph-btn" data-open-ws-graph="portals" title="Open Workspace Graph">⬡ Graph ↗</button>`
            + `</div>`;
        }
        return `<div class="switcher-sec-divider">`
          + `<span>Recent · ${u.count}</span>`
          + `<span class="switcher-sec-line" aria-hidden="true"></span>`
          + `</div>`;
      }
      if (u.kind === 'node') return renderCardHtml(u.sw, u.depth);
      const stackTitle = u.first.title || u.first.swarm_id;
      const latestWhen = u.first.updated_at || u.first.created_at;
      const subTxt = `${u.group.length} consecutive cancelled runs${latestWhen ? ` · latest ${formatShortTime(latestWhen)}` : ''}`;
      return `<div class="run-picker-item is-cancelled switcher-cancel-stack${u.expanded ? ' is-expanded' : ''}" role="button" tabindex="0" data-cancel-stack="${esc(u.stackKey)}" aria-expanded="${u.expanded}">`
        + `<div class="switcher-card-top">`
        + `<div class="switcher-card-left"><span class="tree-toggle" aria-hidden="true">${u.expanded ? '▾' : '▸'}</span>`
        + `${C.swarmProgressRingHtml(0, 20, 'muted', `${u.group.length} cancelled runs`)}`
        + `<div class="switcher-card-info">`
        + `<div class="switcher-card-title" title="${esc(stackTitle)}">${esc(stackTitle)}</div>`
        + `<div class="switcher-card-sub tnum">${esc(subTxt)}</div>`
        + `</div></div>`
        + `<div class="switcher-card-right">${pill('switcher-cancel-stack-pill switcher-status-pill tnum', `×${u.group.length} cancelled`)}</div>`
        + `</div></div>`;
    };
    const topSpacer = win.virtualized ? `<div class="sw-virtual-spacer" data-spacer="top" style="height:${win.topPx}px;" aria-hidden="true"></div>` : '';
    const bottomSpacer = win.virtualized ? `<div class="sw-virtual-spacer" data-spacer="bottom" style="height:${win.bottomPx}px;" aria-hidden="true"></div>` : '';
    list.innerHTML = `${topSpacer}${shownUnits.map(renderUnitHtml).join('')}${bottomSpacer}`;
  }

  function renderSwarmBreadcrumb(sw) {
    ensureUiState();
    const v = view();
    const [bar, nav] = [qs('swarm-lineage-bar'), qs('swarm-breadcrumb')];
    if (!bar || !nav) return;
    const isChild = (sw?.lineage?.depth || 0) > 0 && Boolean(sw?.lineage?.parent_swarm_id);
    const hasKids = (sw?.lineage?.child_swarm_ids || []).length > 0;
    const canPrune = Boolean(sw && !isRemoteSwarm(sw) && isChild && sw.status === 'active');
    hide('btn-prune-branch', !canPrune);
    hide('menu-swarm-prune', !canPrune);
    if (!sw || (!isChild && !hasKids)) {
      bar.classList.add('hidden');
      nav.innerHTML = '';
      N.ui?.syncNoticeSlot?.();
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
    N.ui?.syncNoticeSlot?.();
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
          else if (!hasStore()) C.S.swarmTreeKey = '';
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

  function clearSwarmDetailsDrawer() {
    swarmDetailsPageState.clear();
    swarmDetailsTextExp.clear();
    const drawer = qs('swarm-details-drawer');
    if (!drawer) return;
    const wasVisible = !drawer.classList?.contains?.('hidden');
    drawer.classList.add('hidden');
    domKeyCache?.delete(drawer);
    if (drawer.innerHTML) drawer.innerHTML = '';
    if (wasVisible) {
      N.ui?.syncRightRail?.();
      N.ui?.syncSheetBodyPadding?.();
    }
  }

  function swarmNeedsDetailsHydration(sw) {
    if (isRemoteSwarm(sw)) return false;
    return Boolean(sw && (sw.constitutional_l0_omitted || sw.steering_directives_omitted));
  }

  function resolveSwarmDetails(sw) {
    if (!sw || !swarmNeedsDetailsHydration(sw)) return { details: null, loading: false };
    const sid = sw.swarm_id || '';
    const stamp = `${sid}|${sw.status || ''}|${sw.updated_at || ''}|${sw.nexum_plan_head || ''}`;
    const cached = swarmDetailsCache.get(sid);
    if (cached && cached.stamp === stamp) {
      swarmDetailsCache.delete(sid);
      swarmDetailsCache.set(sid, cached);
      return { details: cached.data, loading: false };
    }
    const flightKey = `${sid}|${stamp}`;
    const fetchFn = N.api?.getSwarmDetails;
    if (typeof fetchFn !== 'function' || swarmDetailsUnavailable.has(flightKey)) {
      return { details: null, loading: false };
    }
    if (!swarmDetailsInFlight.has(flightKey)) {
      swarmDetailsInFlight.add(flightKey);
      Promise.resolve().then(() => fetchFn(sid)).then((raw) => {
        if (raw && typeof raw === 'object') {
          swarmDetailsCache.delete(sid);
          swarmDetailsCache.set(sid, { stamp, data: raw });
          while (swarmDetailsCache.size > SWARM_DETAILS_CACHE_MAX) {
            swarmDetailsCache.delete(swarmDetailsCache.keys().next().value);
          }
          swarmDetailsRev += 1;
        } else {
          swarmDetailsUnavailable.add(flightKey);
          if (swarmDetailsUnavailable.size > 64) swarmDetailsUnavailable.delete(swarmDetailsUnavailable.values().next().value);
          swarmDetailsRev += 1;
        }
      }, () => {
        swarmDetailsUnavailable.add(flightKey);
        if (swarmDetailsUnavailable.size > 64) swarmDetailsUnavailable.delete(swarmDetailsUnavailable.values().next().value);
        swarmDetailsRev += 1;
      }).then(() => {
        swarmDetailsInFlight.delete(flightKey);
        const cur = view();
        if (cur.swarmDetailsOpen && cur.activeSwarm?.swarm_id === sid) renderSwarmDetailsDrawer();
      });
    }
    return { details: null, loading: true };
  }

  function renderSwarmDetailsDrawer() {
    ensureUiState();
    const v = view();
    const drawer = qs('swarm-details-drawer');
    const sw = v.activeSwarm;
    if (!drawer) return;
    if (!v.swarmDetailsOpen || !sw) {
      clearSwarmDetailsDrawer();
      return;
    }
    if (drawer.classList.contains('hidden')) {
      if (typeof N.ui?.openRightRail === 'function') N.ui.openRightRail('swarm-details-drawer');
      else drawer.classList.remove('hidden');
    }
    const { details, loading } = resolveSwarmDetails(sw);
    const l0 = details?.constitutional_l0 ?? sw.constitutional_l0 ?? '';
    const directives = Array.isArray(details?.steering_directives)
      ? details.steering_directives
      : (Array.isArray(sw.steering_directives) ? sw.steering_directives : []);
    const dirKey = `${sw.swarm_id}|dir`;
    const l0Key = `${sw.swarm_id}|l0`;
    const dirLim = swarmDetailsPageState.get(dirKey) || SWARM_DETAILS_PAGE_STEP;
    const l0Exp = swarmDetailsTextExp.has(l0Key);
    const remote = isRemoteSwarm(sw);
    const hostLbl = swarmHostLabel(sw);
    const sig = `${sw.swarm_id}|${sw.status || ''}|${sw.archived ? 1 : 0}|${sw.updated_at || ''}|${sw.nexum_plan_head || ''}|${remote ? 1 : 0}|${hostLbl}|${sw.synced_at || ''}|${swarmDetailsRev}|${loading ? 1 : 0}|${dirLim}|${l0Exp ? 1 : 0}`;
    if (sameDomKey(drawer, 'swdetails', sig)) return;
    const strategy = sw.default_witness_strategy
      ? `${sw.default_witness_strategy}${sw.default_witness_count ? ` ×${sw.default_witness_count}` : ''}` : 'manual';
    const showV3 = (sw.protocol_version || 0) >= 3 || sw.goal_store_mode || (sw.consensus_mode && sw.consensus_mode !== 'single');
    const hostMeta = [remote ? 'remote · read-only' : 'local', sw.origin_host_kind || ''].filter(Boolean).join(' · ');
    const statusText = sw.archived ? `${formatStatusLabel(sw.status || 'active')} · archived` : formatStatusLabel(sw.status || 'active');
    const rows = [
      ['Status', statusText, false],
      hostLbl && ['Machine', hostMeta ? `${hostLbl} (${hostMeta})` : hostLbl, true],
      remote && sw.synced_at && ['Synced', `${formatDateTime(sw.synced_at)}${sw.history_source ? ` (${sw.history_source})` : ''}`, false],
      ['Policy', sw.permission_policy || 'yolo', true],
      ['Witnesses', strategy, true], ['Created', formatDateTime(sw.created_at), false],
      ['Goal ID', sw.nexum_goal_id || '—', true], ['Plan head', sw.nexum_plan_head || '—', true], ['Swarm ID', sw.swarm_id, true],
      ['Workspace', shortWorkspaceName((sw.workspace_uris || [])[0] || v.workspaceUris[0]), true],
      ...(showV3 ? [
        ['Protocol', `v${sw.protocol_version || 2}`, true], ['Goal store', sw.goal_store_mode || 'default', true],
        ['Consensus', `${sw.consensus_mode || 'single'}${sw.epoch_height ? ` (epoch #${sw.epoch_height})` : ''}`, true],
        sw.state_root && ['State root', sw.state_root, true],
      ].filter(Boolean) : []),
    ].filter(Boolean);
    const extraParts = [];
    if (loading) extraParts.push('<div class="inspector-loading-hint" role="status">Loading full details...</div>');
    const l0Str = typeof l0 === 'string' ? l0 : (l0 ? JSON.stringify(l0, null, 2) : '');
    if (l0Str) {
      const trunc = !l0Exp && l0Str.length > SWARM_DETAILS_TEXT_LIMIT;
      const bodyTxt = trunc ? `${redactPaths(l0Str, SWARM_DETAILS_TEXT_LIMIT)}…` : redactPaths(l0Str);
      const moreBtn = l0Str.length > SWARM_DETAILS_TEXT_LIMIT
        ? `<div class="list-window-foot"><span class="muted-text tnum">${trunc ? `Showing 8 KiB of ${Math.max(9, Math.round(l0Str.length / 1024))} KiB` : `${Math.max(1, Math.round(l0Str.length / 1024))} KiB`}</span>`
          + `${btnHtml('btn-link list-more-inline', `data-swdet-text="${esc(l0Key)}"`, trunc ? 'Show more' : 'Show less')}</div>`
        : '';
      extraParts.push(`<div class="inspector-section"><div class="inspector-label">Constitutional L0</div><pre class="output-pre">${esc(bodyTxt)}</pre>${moreBtn}</div>`);
    }
    if (directives.length) {
      const shownD = directives.slice(0, dirLim);
      const remD = Math.max(0, directives.length - shownD.length);
      const footD = directives.length > SWARM_DETAILS_PAGE_STEP
        ? `<div class="list-window-foot"><span class="muted-text tnum">Showing ${shownD.length} of ${directives.length} directives</span>`
          + `${remD > 0 ? btnHtml('btn-link list-more-inline', `data-swdet-more="${esc(dirKey)}"`, `+${Math.min(SWARM_DETAILS_PAGE_STEP, remD)} more`) : btnHtml('btn-link list-more-inline', `data-swdet-less="${esc(dirKey)}"`, 'Show fewer')}</div>`
        : '';
      extraParts.push(`<div class="inspector-section"><div class="inspector-label">Steering directives (${directives.length})</div>`
        + shownD.map((d) => `<div class="muted-text">${esc(redactPaths(typeof d === 'string' ? d : (d?.text || d?.directive || JSON.stringify(d)), 512))}</div>`).join('') + `${footD}</div>`);
    }
    drawer.innerHTML = tag('div', 'inspector-head', tag('span', 'inspector-title', 'Swarm details')
      + btnHtml('btn-ghost btn-icon', 'id="btn-close-swarm-details" aria-label="Close swarm details"', '✕'), 'style="margin-bottom:8px;"')
      + kvGrid(rows, '', 'margin-bottom:0;') + extraParts.join('');
    drawer.onclick = (e) => {
      if (e?.target?.closest?.('#btn-close-swarm-details')) {
        if (hasStore()) {
          dispatch(N.actions.uiUpdated({ swarmDetailsOpen: false }));
        } else {
          C.S.swarmDetailsOpen = false;
        }
        clearSwarmDetailsDrawer();
        return;
      }
      const moreBtn = e?.target?.closest?.('[data-swdet-more]');
      if (moreBtn) {
        const k = moreBtn.dataset.swdetMore;
        swarmDetailsPageState.set(k, (swarmDetailsPageState.get(k) || SWARM_DETAILS_PAGE_STEP) + SWARM_DETAILS_PAGE_STEP);
        renderSwarmDetailsDrawer();
        return;
      }
      const lessBtn = e?.target?.closest?.('[data-swdet-less]');
      if (lessBtn) {
        swarmDetailsPageState.delete(lessBtn.dataset.swdetLess);
        renderSwarmDetailsDrawer();
        return;
      }
      const txtBtn = e?.target?.closest?.('[data-swdet-text]');
      if (txtBtn) {
        const k = txtBtn.dataset.swdetText;
        if (swarmDetailsTextExp.has(k)) swarmDetailsTextExp.delete(k);
        else swarmDetailsTextExp.add(k);
        renderSwarmDetailsDrawer();
      }
    };
  }

  function syncFreshnessPlacement(swarmActive) {
    hide('swarm-identity', !swarmActive);
    const topbar = qs('app-topbar');
    if (topbar) topbar.classList.remove('hidden');
  }

  function renderSubtabBadges(countsOverride = null) {
    const c = countsOverride || { members: Object.keys(view().activeSwarm?.members || {}).length };
    if (qs('subtab-members-badge')) qs('subtab-members-badge').textContent = String(c.members ?? 0);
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
    const syncInput = (id, val) => {
      const el = qs(id);
      if (el && document.activeElement !== el && el.value !== val) el.value = val;
    };
    syncInput('mem-filter-text', v.memberFilterText || '');
  }

  function renderSwarmChrome() {
    ensureUiState();
    const v = view();
    const [loaded, sw] = [v.swarmsLoaded, v.activeSwarm];
    const has = Boolean(sw);
    syncFreshnessPlacement(loaded && has);
    const firstVisit = loaded && !has && !v.selectedSwarmId && !v.swarms?.length;
    const healthSt = hasStore() ? (v.st?.health || {}) : null;
    const authExpired = Boolean(healthSt?.authExpired);
    const outageMsg = String(healthSt?.outageMessage || '').trim();
    const loadFailed = Boolean(!has && !firstVisit && ((v.consecutiveErrors || 0) > 0 || authExpired || outageMsg));
    const loadingEl = qs('swarm-loading');
    if (loadingEl) {
      const errMsg = authExpired
        ? 'Session credentials expired. Refresh credentials or retry.'
        : (outageMsg ? redactPaths(outageMsg) : 'Could not load swarms. Check connection and retry.');
      const loadKey = (has || firstVisit) ? 'hidden' : (loadFailed ? `err:${errMsg}` : 'loading');
      if (!sameDomKey(loadingEl, 'loadState', loadKey)) {
        loadingEl.classList?.toggle?.('is-error', loadFailed);
        loadingEl.setAttribute?.('role', loadFailed ? 'alert' : 'status');
        if (loadFailed) {
          swarmLoadingWasError = true;
          const icon = typeof glyphHtml === 'function' ? glyphHtml('g-failed', 'tone-err', 14) : '';
          const retryBtnHtml = typeof btnHtml === 'function'
            ? btnHtml('btn-secondary btn-sm', 'id="btn-swarm-load-retry"', 'Retry')
            : '<button id="btn-swarm-load-retry" type="button" class="btn-secondary btn-sm">Retry</button>';
          loadingEl.innerHTML = `${icon}<span>${esc(errMsg)}</span>${retryBtnHtml}`;
          const retryBtn = loadingEl.querySelector?.('#btn-swarm-load-retry') || qs('btn-swarm-load-retry');
          if (retryBtn) retryBtn.onclick = () => refreshSwarmView({ priority: 'high', abortInFlight: true });
        } else if (swarmLoadingWasError) {
          swarmLoadingWasError = false;
          loadingEl.innerHTML = '<svg class="glyph tone-active is-spinning" width="14" height="14" aria-hidden="true"><use href="#g-running"/></svg><span>Loading swarms…</span>';
        }
      }
    }
    hide('swarm-loading', has || firstVisit);
    hide('swarm-empty', !firstVisit);
    hide('swarm-workspace', !loaded || !has);
    hide('swarm-hero-header', !loaded || !has);
    N.examplePlan?.show?.(firstVisit);
    updateDetachedBar(sw, v.chatSwarmId, v.selectedSwarmId);
    const hostBadge = qs('swarm-host-badge');
    if (hostBadge) {
      const remote = isRemoteSwarm(sw);
      const hostLbl = swarmHostLabel(sw);
      const showBadge = Boolean(loaded && has && hostLbl && (remote || v.swarms.some((s) => isRemoteSwarm(s)) || getHistoryMeta?.()?.configured));
      hostBadge.classList.toggle('hidden', !showBadge);
      hostBadge.classList.toggle('is-remote', remote);
      hostBadge.classList.toggle('is-local', !remote);
      if (showBadge) {
        hostBadge.textContent = remote ? `${hostLbl} · read-only` : hostLbl;
        hostBadge.title = [
          `Machine: ${hostLbl}`,
          remote ? 'remote run · read-only view' : 'local run on this machine',
          sw.origin_host_kind || '',
          remote && sw.synced_at ? `synced ${formatDateTime(sw.synced_at)}` : '',
        ].filter(Boolean).join(' · ');
      }
    }
    if (!loaded || !has) {
      if (loaded && !v.selectedSwarmId) {
        if (qs('sw-outcome')?.open) qs('sw-outcome').close();
      }
      if (typeof N.ui?.closeRightRail === 'function') {
        N.ui.closeRightRail(has ? 'sw-inspector-panel' : null);
      } else {
        const pd = qs('plan-detail');
        const wasOpen = Boolean(pd && !pd.classList?.contains?.('hidden'));
        hide('plan-detail', true);
        qs('subtab-members')?.classList?.remove?.('active');
        qs('btn-swarm-team')?.setAttribute?.('aria-expanded', 'false');
        if (wasOpen) N.swarm?.onRailPaneClosed?.('plan-detail');
      }
      hide('sw-ov-scope-pill');
      hide('swarm-blockers');
      hide('swarm-input-bar');
      lastBlockersSwarmId = '';
      N.ui?.setBlockersPanelOpen?.(false, { restoreFocus: false });
      hide('swarm-failed-bar');
      hide('sw-ov-goal-bar');
      hide('menu-swarm-archive');
      hide('menu-swarm-finish');
      clearSwarmDetailsDrawer();
      C.hideWorkspacePeersUI();
      renderSwarmBreadcrumb(null);
      renderSubtabBadges({ members: 0 });
      N.ui?.syncNoticeSlot?.();
      return N.ui?.syncSheetBodyPadding?.();
    }
    renderSwarmBreadcrumb(sw);
    renderSwarmHeaderV3Badges(sw);
    const remote = isRemoteSwarm(sw);
    const titleText = sw.title || sw.swarm_id;
    const multi = v.swarms.length > 1 || Boolean(getHistoryMeta?.()?.configured);
    const [plain, swBtn, swTxt] = [qs('swarm-title'), qs('btn-swarm-switcher'), qs('swarm-switcher-text')];
    if (plain && swBtn && swTxt) {
      plain.textContent = plain.title = swTxt.textContent = titleText;
      swBtn.title = `${titleText} — click to switch swarm`;
      swBtn.removeAttribute('aria-busy');
      plain.classList.toggle('hidden', multi);
      swBtn.classList.toggle('hidden', !multi);
    }
    const workingCount = Object.values(sw.members || {}).filter((m) => m.state === 'working').length;
    const pendingAttns = (sw.attention || []).filter(isActionableAttn).length;
    const prog = computeEffectiveProgress(sw);
    const hasFailed = prog.failed > 0;
    const hasBlocked = prog.blocked > 0;
    const isCancelled = sw.status === 'cancelled' || sw.status === 'pruned';
    const hb = sw.status === 'completed' ? 'ok' : isCancelled ? 'cancelled'
      : hasFailed ? 'failed' : (pendingAttns > 0 || hasBlocked) ? 'blocked' : (workingCount > 0 || prog.runningOnly > 0) ? 'running' : 'waiting';
    if (qs('swarm-status-glyph')) {
      if (prog.effectiveTotal > 0 || prog.totalTasks > 0) {
        const ringTone = isCancelled ? 'muted'
          : hasFailed ? 'err'
          : (pendingAttns > 0 || hasBlocked) ? 'warn'
          : (sw.status === 'completed' || (prog.effectiveTotal > 0 && prog.accepted >= prog.effectiveTotal)) ? 'ok'
          : prog.effectiveTotal === 0 ? 'muted'
          : 'active';
        const ringTitle = prog.effectiveTotal > 0
          ? `${prog.accepted}/${prog.effectiveTotal} accepted${prog.skipped > 0 ? ` · ${prog.skipped} skipped` : ''}`
          : `${prog.skipped} skipped`;
        qs('swarm-status-glyph').innerHTML = C.swarmProgressRingHtml(prog.pct, 28, ringTone, ringTitle);
      } else {
        qs('swarm-status-glyph').innerHTML = glyphHtml(glyphIdForBucket(hb), toneForBucket(hb), 14);
      }
    }
    const archiveBtn = qs('menu-swarm-archive');
    hide('menu-swarm-archive', remote);
    if (archiveBtn && !remote) {
      const isArchived = Boolean(sw.archived);
      archiveBtn.textContent = isArchived ? 'Unarchive swarm' : 'Archive swarm';
      archiveBtn.disabled = archiveInFlight.has(sw.swarm_id);
      archiveBtn.setAttribute('aria-label', `${isArchived ? 'Unarchive' : 'Archive'} ${titleText}`);
    }
    hide('menu-swarm-finish', remote || sw.status !== 'active');
    const coordConv = remote ? '' : String(sw.coordinator_conversation_id || '').trim();
    const coordBtn = qs('btn-swarm-peek-coord');
    hide('btn-swarm-peek-coord', remote || !coordConv);
    if (coordBtn && coordConv) coordBtn.title = `Open coordinator conversation (${titleText})`;
    const origin = resolveRootOrigin?.(sw, v) || null;
    const originBtn = qs('btn-swarm-peek-origin');
    hide('btn-swarm-peek-origin', remote || !origin?.convId);
    if (originBtn && origin?.convId) originBtn.title = `Open originating conversation (${origin.title})`;
    C.renderWorkspacePeersChip();
    renderSubtabBadges();
    syncFilterControlsDom(v);
    C.syncOverviewBoardControls?.(v);
    if (v.swarmDetailsOpen) renderSwarmDetailsDrawer();
    else clearSwarmDetailsDrawer();
    C.renderBoardHeaderBar(sw);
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
      ['subtab-overview', () => C.renderSwarmOverview(force)],
      ['subtab-members', C.renderSwarmMembers],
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

  function ensureQuestionDraft(key, count) {
    const drafts = view().attentionDrafts || {};
    const ex = drafts[key];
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
      if (!hasStore()) C.S.attentionDrafts[key] = cloned;
      return cloned;
    }
    const fresh = {
      step: 0, error: '', answers: Array.from({ length: count }, () => ({ selected: [], otherChecked: false, writeIn: '', skipped: false })),
    };
    if (hasStore()) dispatch(N.actions.attentionDraftSet(key, fresh));
    else C.S.attentionDrafts[key] = fresh;
    return fresh;
  }

  function saveQuestionDraft(key, draft) {
    if (hasStore()) {
      dispatch(N.actions.attentionDraftSet(key, {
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
      C.S.attentionDrafts[key] = draft;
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
    return `<div class="blocker-head"><span class="blocker-head-main">${blockerGlyphHtml('input')}`
      + `<span>@${esc(member)} needs ${total > 1 ? 'input' : 'an answer'}</span></span>${pager}</div>`
      + `<fieldset class="q-fieldset"><legend class="q-prompt">${esc(redactPaths(q.question))}</legend>`
      + `${hasOpts && isMulti ? '<span class="q-hint">Select all that apply</span>' : ''}`
      + `${ans.skipped ? '<span class="q-hint">Marked skipped</span>' : ''}${bodyHtml}</fieldset>`
      + `<div class="${errCls}" data-attn-err="${esc(ev.id)}" role="alert">${esc(draft.error || '')}</div>`
      + `<div class="q-foot">${btnHtml('btn-ghost btn-sm', 'data-q-skip="1"', 'Skip')}<div class="q-foot-nav">${backBtn}${nextBtn}</div></div>`;
  }

  function mountQuestionCard(card, ev, focusSelector = '') {
    const qsList = parseAttentionQuestions(ev);
    const draft = ensureQuestionDraft(card.dataset.draftKey, qsList.length);
    const stateObj = { ev, qsList, draft };
    questionCardState?.set(card, stateObj);
    card.innerHTML = buildQuestionCardInner(ev, qsList, draft);
    const getCur = () => questionCardState?.get(card) || stateObj;
    const redraw = (focus = '') => {
      const cur = getCur();
      cur.draft.error = '';
      saveQuestionDraft(card.dataset.draftKey, cur.draft);
      mountQuestionCard(card, cur.ev, focus);
    };
    const setStep = (s) => {
      const cur = getCur();
      cur.draft.step = s;
      redraw();
    };
    if (!boundQuestionCards || !boundQuestionCards.has(card)) {
      boundQuestionCards?.add(card);
      delegateClick(card, [
        ['[data-q-step]', (el) => setStep(Number(el.dataset.qStep))],
        ['[data-q-prev]', () => setStep(Math.max(0, getCur().draft.step - 1))],
        ['[data-q-next]', () => {
          const cur = getCur();
          setStep(Math.min(cur.qsList.length - 1, cur.draft.step + 1));
        }],
        ['[data-q-opt]', (el) => {
          const cur = getCur();
          const q = cur.qsList[cur.draft.step];
          const ans = cur.draft.answers[cur.draft.step];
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
          const cur = getCur();
          const q = cur.qsList[cur.draft.step];
          const ans = cur.draft.answers[cur.draft.step];
          ans.otherChecked = q.isMultiSelect ? !ans.otherChecked : true;
          if (q.isMultiSelect && !ans.otherChecked) ans.writeIn = '';
          if (!q.isMultiSelect) ans.selected = [];
          ans.skipped = false;
          redraw(ans.otherChecked ? '.q-other-input' : '[data-q-other]');
        }],
        ['[data-q-skip]', () => {
          const cur = getCur();
          const ans = cur.draft.answers[cur.draft.step];
          Object.assign(ans, { selected: [], otherChecked: false, writeIn: '', skipped: true });
          if (cur.draft.step < cur.qsList.length - 1) return setStep(cur.draft.step + 1);
          const miss = cur.draft.answers.findIndex((a) => !isQuestionAnswered(a));
          if (miss >= 0) {
            cur.draft.step = miss;
            cur.draft.error = 'Answer or skip this question before submitting.';
            saveQuestionDraft(card.dataset.draftKey, cur.draft);
            return mountQuestionCard(card, cur.ev);
          }
          submitQuestionCard(card, cur.ev, cur.qsList, cur.draft, card.querySelector('[data-q-submit]'));
        }],
        ['[data-q-submit]', (el) => {
          const cur = getCur();
          submitQuestionCard(card, cur.ev, cur.qsList, cur.draft, el);
        }],
      ]);
      card.onkeydown = (e) => {
        const cur = getCur();
        const q = cur.qsList[cur.draft.step];
        if (e.ctrlKey || e.metaKey || e.altKey || e.target.closest('input, textarea') || !q?.options?.length || e.key < '1' || e.key > '9') return;
        const idx = Number(e.key) - 1;
        const sel = idx < q.options.length ? `[data-q-opt="${CSS.escape(q.options[idx].id)}"]`
          : idx === q.options.length ? '[data-q-other]' : '';
        if (!sel) return;
        e.preventDefault();
        card.querySelector(sel)?.click();
      };
    }
    const inp = card.querySelector('.q-other-input, .q-free-input');
    if (inp) {
      inp.addEventListener('input', () => {
        const cur = getCur();
        const ans = cur.draft.answers[cur.draft.step];
        ans.writeIn = inp.value;
        ans.skipped = false;
        cur.draft.error = '';
        saveQuestionDraft(card.dataset.draftKey, cur.draft);
        card.querySelector(`[data-attn-err="${CSS.escape(cur.ev.id)}"]`)?.classList.add('hidden');
      });
      inp.addEventListener('keydown', (e) => {
        if (e.key !== 'Enter' || e.shiftKey) return;
        e.preventDefault();
        const cur = getCur();
        if (cur.draft.step < cur.qsList.length - 1) {
          cur.draft.step += 1;
          saveQuestionDraft(card.dataset.draftKey, cur.draft);
          redraw('.q-other-input, .q-free-input, .q-opt');
        } else submitQuestionCard(card, cur.ev, cur.qsList, cur.draft, card.querySelector('[data-q-submit]'));
      });
    }
    if (focusSelector) card.querySelector(focusSelector)?.focus();
  }

  function submitQuestionCard(card, ev, qsList, draft, triggerBtn) {
    const missing = draft.answers.findIndex((a) => !isQuestionAnswered(a));
    if (missing >= 0) {
      draft.step = missing;
      draft.error = qsList.length > 1 ? 'Answer or skip this question before submitting.'
        : (qsList[0].options.length ? 'Choose an option, type a response, or click Skip.' : 'Enter a response or click Skip.');
      saveQuestionDraft(card.dataset.draftKey, draft);
      return mountQuestionCard(card, ev, '.q-other-input, .q-free-input');
    }
    const answers = draft.answers.map((a, i) => ({
      question_index: i, selected_option_ids: a.skipped ? [] : a.selected.slice(),
      write_in_response: a.skipped ? '' : (a.writeIn || '').trim(), skipped: Boolean(a.skipped),
    }));
    resolveAttention(ev.id, { allow: true, answers }, triggerBtn, qsList.length > 1 ? 'Answers sent.' : 'Answer sent.');
  }

  const blockerGlyphHtml = (tone = 'input') => {
    if (N.dom?.calloutGlyphHtml) return N.dom.calloutGlyphHtml(tone, 14);
    const gid = tone === 'waiting' ? 'g-waiting' : (tone === 'warn' ? 'g-warn' : 'g-input');
    const tCls = tone === 'waiting' ? 'tone-waiting' : (tone === 'warn' ? 'tone-warn' : 'tone-input');
    return `<span class="callout-glyph" aria-hidden="true">${glyphHtml(gid, tCls, 14)}</span>`;
  };

  const blockerShell = (heading, summary, detail, controlsHtml, tone = 'input') =>
    `<div class="blocker-head"><span class="blocker-head-main">${blockerGlyphHtml(tone)}`
    + `<span>${esc(heading)}</span></span></div>`
    + (summary || detail ? `<div class="blocker-detail">${esc(redactPaths(summary || ''))}${detail ? esc(`\n${redactPaths(detail)}`) : ''}</div>` : '')
    + (controlsHtml ? `<div class="blocker-controls">${controlsHtml}</div>` : '');

  function getBlockerLimit(swarmId) {
    return Math.max(BLOCKER_CAP, Number(blockersLimitState.get(swarmId) || BLOCKER_CAP));
  }

  function setBlockerLimit(swarmId, limit) {
    if (!swarmId) return;
    if (limit <= BLOCKER_CAP) {
      blockersLimitState.delete(swarmId);
      return;
    }
    blockersLimitState.delete(swarmId);
    blockersLimitState.set(swarmId, limit);
    if (blockersLimitState.size > 32) {
      blockersLimitState.delete(blockersLimitState.keys().next().value);
    }
  }

  function questionsSig(qs) {
    if (!Array.isArray(qs) || !qs.length) return '';
    if (attnQuestionsSigCache) {
      const hit = attnQuestionsSigCache.get(qs);
      if (hit !== undefined) return hit;
    }
    const sig = JSON.stringify(qs);
    attnQuestionsSigCache?.set(qs, sig);
    return sig;
  }

  function blockerContentSig(sw, pendingArg = null) {
    if (!sw) return '';
    const allAttn = sw.attention || [];
    const cap = getBlockerLimit(sw.swarm_id);
    const status = sw.status || '';
    let explicitTaskSig = '';
    if (!Array.isArray(pendingArg)) {
      const seenNames = new Set();
      const parts = [];
      for (let i = 0; i < allAttn.length; i += 1) {
        const n = String(allAttn[i]?.task_name || '').trim();
        if (!n || seenNames.has(n)) continue;
        seenNames.add(n);
        const t = sw.tasks?.[n];
        parts.push(`${n}:${t?.status || ''}:${t?.superseded_by?.length || 0}:${t?.bypassed_by_task || ''}:${t?.bypassed_by_gate || ''}`);
      }
      if (parts.length) {
        const tKeys = sw.tasks && typeof sw.tasks === 'object' ? Object.keys(sw.tasks).length : 0;
        explicitTaskSig = `${tKeys}|${parts.join(',')}|${sw.board_seq || 0}`;
      }
      if (blockerSigCache) {
        const cached = blockerSigCache.get(sw);
        if (cached && cached.attnRef === allAttn && cached.attnLen === allAttn.length
          && cached.tasksRef === sw.tasks && cached.status === status && cached.total === (sw.attention_total || 0)
          && cached.cap === cap && cached.explicitTaskSig === explicitTaskSig) {
          return cached.sig;
        }
      }
    }
    const pending = Array.isArray(pendingArg) ? pendingArg : collectActionableAttention(sw);
    let sig = '';
    if (pending.length) {
      const visCap = Math.min(pending.length, cap);
      const visSig = pending.slice(0, visCap).map(
        (ev) => `${ev.id}:${ev.revision}:${ev.decision_state}:${ev.kind}:${ev.member_name || ''}:${ev.task_name || ''}:${ev.summary}:${ev.detail || ''}:${questionsSig(ev.questions)}`
      ).join('|');
      const tailSig = pending.length > visCap ? `|more:${pending.length}:${pending.slice(visCap).map((ev) => `${ev.id}:${ev.revision}:${ev.decision_state}`).join(',')}` : '';
      sig = `${sw.swarm_id || ''}|${status}|${cap}|${allAttn.length}|${sw.attention_total || 0}|${visSig}${tailSig}`;
    }
    if (!Array.isArray(pendingArg)) {
      blockerSigCache?.set(sw, {
        attnRef: allAttn,
        attnLen: allAttn.length,
        tasksRef: sw.tasks,
        status,
        total: sw.attention_total || 0,
        cap,
        explicitTaskSig,
        sig,
      });
    }
    return sig;
  }

  let lastBlockersSwarmId = '';
  function syncInputNoticeBar(pendingList, remote, swObj) {
    const bar = qs('swarm-input-bar');
    if (!bar) return;
    const txt = qs('swarm-input-text');
    const btn = qs('btn-review-input');
    if (!pendingList.length) {
      bar.classList.add('hidden');
      if (txt) { txt.textContent = ''; txt.title = ''; }
      N.ui?.setBlockersPanelOpen?.(false, { restoreFocus: false });
      return;
    }
    const first = pendingList[0] || {};
    const who = first.member_name ? `@${first.member_name}` : '';
    const rawSum = redactPaths(String(first.summary || '').trim().replace(/\s+/g, ' '));
    const host = remote ? (swarmHostLabel(swObj) || 'remote') : '';
    const detail = [who, rawSum].filter(Boolean).join(': ');
    const msg = `${pendingList.length} needs input${detail ? ` — ${detail}` : ''}${host ? ` (${host})` : ''}`;
    if (txt && txt.textContent !== msg) txt.textContent = msg;
    if (txt) txt.title = msg;
    if (btn) {
      const closedLabel = remote ? 'View' : 'Review';
      if (btn.dataset) btn.dataset.closedLabel = closedLabel;
      const panel = qs('swarm-blockers-panel');
      const panelOpen = Boolean(panel && !panel.classList?.contains?.('hidden') && !panel.classList?.contains?.('notice-suppressed'));
      btn.textContent = panelOpen ? 'Hide' : closedLabel;
    }
    bar.classList.remove('hidden');
  }

  function renderSwarmBlockers(sw) {
    ensureUiState();
    const region = qs('swarm-blockers');
    if (!region) return;
    const curSwId = sw?.swarm_id || '';
    if (lastBlockersSwarmId && curSwId !== lastBlockersSwarmId) {
      N.ui?.setBlockersPanelOpen?.(false, { restoreFocus: false });
    }
    lastBlockersSwarmId = curSwId;
    const pending = collectActionableAttention(sw);
    if (!hasStore()) {
      const ids = new Set(pending.map((ev) => C.attentionKey(sw.swarm_id, ev)));
      for (const k of Object.keys(C.S.attentionDrafts || {})) if (!ids.has(k)) delete C.S.attentionDrafts[k];
    }
    if (!pending.length) {
      domKeyCache?.delete(region);
      region.classList.add('hidden');
      region.innerHTML = '';
      syncInputNoticeBar([], false, sw);
      N.ui?.syncNoticeSlot?.();
      return;
    }
    region.classList.remove('hidden');
    const remote = isRemoteSwarm(sw);
    syncInputNoticeBar(pending, remote, sw);
    const sig = `${blockerContentSig(sw, pending)}|${remote ? 1 : 0}|${swarmHostLabel(sw)}`;
    if (sameDomKey(region, 'blockers', sig)) {
      N.ui?.syncNoticeSlot?.();
      return;
    }
    const curLimit = getBlockerLimit(sw.swarm_id);
    const visiblePending = pending.slice(0, curLimit);
    const activeEl = document.activeElement;
    const priorDraft = activeEl?.closest?.('.blocker-card')?.dataset.draftKey;
    const [prevFocus, ps, pe] = [activeEl?.dataset?.attnInput || null, activeEl?.selectionStart, activeEl?.selectionEnd];
    region.innerHTML = '';
    for (const ev of visiblePending) {
      const card = document.createElement('div');
      card.className = 'blocker-card callout callout-input';
      card.dataset.attnId = ev.id;
      card.dataset.draftKey = C.attentionKey(sw.swarm_id, ev);
      card.dataset.revision = ev.revision || '';
      card.dataset.swarmId = sw.swarm_id;
      if (remote) {
        const host = swarmHostLabel(sw) || 'origin machine';
        card.innerHTML = blockerShell(
          `@${ev.member_name || 'worker'} needs input on ${host}`,
          ev.summary,
          ev.detail,
          `<span class="muted-text">Waiting on ${esc(host)} — resolve on that machine.</span>`
        );
        region.appendChild(card);
        continue;
      }
      if (!ev.revision || ev.decision_state === 'submitting') {
        const submitting = ev.decision_state === 'submitting';
        const tone = submitting ? 'waiting' : 'warn';
        card.className = `blocker-card callout callout-${tone}`;
        card.innerHTML = blockerShell(
          submitting ? 'Submitting response' : 'Refresh required',
          submitting
            ? 'Waiting for confirmation. This action will not be sent twice.'
            : 'Refresh this request or answer in the originating chat.',
          '',
          '',
          tone
        );
        region.appendChild(card);
        continue;
      }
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
      } else {
        card.innerHTML = blockerShell(
          `@${ev.member_name || 'worker'} needs input`,
          ev.summary || 'Review this request in the originating chat.',
          ev.detail,
          ''
        );
      }
      region.appendChild(card);
    }
    const hiddenCount = Math.max(0, pending.length - visiblePending.length);
    const totalLoadedAttn = (sw.attention || []).length;
    const hasPartialAttn = typeof sw.attention_total === 'number' && sw.attention_total > totalLoadedAttn;
    if ((pending.length > BLOCKER_CAP || hasPartialAttn) && typeof document?.createElement === 'function') {
      const foot = document.createElement('div');
      foot.className = 'list-window-foot blocker-window-foot';
      const msg = document.createElement('span');
      msg.className = 'muted-text tnum';
      const partialNote = hasPartialAttn ? ` · latest ${totalLoadedAttn} of ${sw.attention_total} attention events` : '';
      msg.textContent = pending.length > BLOCKER_CAP
        ? `Showing ${visiblePending.length} of ${pending.length} blockers${partialNote}`
        : `${pending.length} pending blocker${pending.length === 1 ? '' : 's'}${partialNote}`;
      foot.appendChild(msg);
      if (pending.length > BLOCKER_CAP) {
        const moreBtn = document.createElement('button');
        moreBtn.type = 'button';
        moreBtn.className = 'btn-secondary btn-sm blocker-more-btn';
        moreBtn.dataset.blockersMore = sw.swarm_id;
        moreBtn.setAttribute('data-blockers-more', sw.swarm_id);
        moreBtn.setAttribute('aria-expanded', String(hiddenCount === 0));
        if (hiddenCount > 0) {
          const step = Math.min(BLOCKER_PAGE_STEP, hiddenCount);
          moreBtn.textContent = `+${step} more`;
          moreBtn.addEventListener('click', () => {
            setBlockerLimit(sw.swarm_id, curLimit + BLOCKER_PAGE_STEP);
            renderSwarmBlockers(view().activeSwarm || sw);
          });
        } else {
          moreBtn.textContent = 'Show fewer';
          moreBtn.addEventListener('click', () => {
            setBlockerLimit(sw.swarm_id, BLOCKER_CAP);
            renderSwarmBlockers(view().activeSwarm || sw);
          });
        }
        foot.appendChild(moreBtn);
        if (hiddenCount > 0 && curLimit > BLOCKER_CAP) {
          const lessBtn = document.createElement('button');
          lessBtn.type = 'button';
          lessBtn.className = 'btn-ghost btn-sm blocker-less-btn';
          lessBtn.dataset.blockersLess = sw.swarm_id;
          lessBtn.setAttribute('data-blockers-less', sw.swarm_id);
          lessBtn.textContent = 'Show fewer';
          lessBtn.addEventListener('click', () => {
            setBlockerLimit(sw.swarm_id, BLOCKER_CAP);
            renderSwarmBlockers(view().activeSwarm || sw);
          });
          foot.appendChild(lessBtn);
        }
      }
      region.appendChild(foot);
    }
    if (prevFocus) {
      const r = region.querySelector(`[data-attn-input="${CSS.escape(prevFocus)}"]`);
      if (r && priorDraft && r.closest('.blocker-card')?.dataset.draftKey === priorDraft) {
        r.focus();
        if (typeof ps === 'number' && typeof pe === 'number') try { r.setSelectionRange(ps, pe); } catch (_) {}
      }
    }
    N.ui?.syncNoticeSlot?.();
  }

  const submissionIds = new WeakMap();
  async function resolveAttention(eventId, payload, triggerBtn, okMessage) {
    const sw = view().activeSwarm;
    if (!sw) return;
    const card = triggerBtn?.closest('.blocker-card');
    const event = sw.attention?.find(a => a.pending && a.id === eventId);
    if (!event?.revision || event.revision !== card?.dataset.revision ||
        sw.swarm_id !== card.dataset.swarmId || event.decision_state === 'submitting' || !navigator.onLine) {
      N.ui.showToast('Refresh the decision before answering.', { variant: 'warn' });
      return refreshSwarmView();
    }
    const signature = JSON.stringify(payload);
    let request = submissionIds.get(card);
    if (request?.signature !== signature) {
      const id = Array.from(crypto.getRandomValues(new Uint8Array(16)), b => b.toString(16).padStart(2, '0')).join('');
      request = { signature, id };
      submissionIds.set(card, request);
    }
    payload = { ...payload, expected_revision: event.revision, request_id: request.id };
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
      if (hasStore()) dispatch(N.actions.attentionDraftDeleted(card.dataset.draftKey));
      else delete C.S.attentionDrafts[card.dataset.draftKey];
      domKeyCache?.delete(qs('swarm-blockers'));
      N.ui.showToast(okMessage || 'Submitted.', { variant: 'ok' });
      await refreshSwarmView();
    } catch (err) {
      if (err.status === 409) {
        N.ui.showToast('This decision changed. Refreshing the latest answer.', { variant: 'warn' });
        domKeyCache?.delete(qs('swarm-blockers'));
        return refreshSwarmView({ abortInFlight: true });
      }
      for (const el of controls) el.disabled = Boolean(prevDis.get(el));
      if (isBtn && prevLbl) triggerBtn.textContent = prevLbl;
      N.ui.showToast(`Could not resolve request: ${redactPaths(err.message)}`, { variant: 'err' });
    }
  }

  function syncGoalCaption(sw) {
    const v = view();
    const [bar, nBtn, exp] = [qs('sw-ov-goal-bar'), qs('sw-ov-goal'), qs('sw-ov-goal-expanded')];
    const [goal, cons] = [(sw?.goal_purpose || '').trim(), (sw?.constraints || '').trim()];
    if (!goal && !cons) {
      [bar, nBtn, exp].forEach((el) => el?.classList.add('hidden'));
      N.ui?.syncNoticeSlot?.();
      return;
    }
    const text = goal || `Constraints: ${cons}`;
    if (bar) bar.classList.remove('hidden');
    if (nBtn) {
      nBtn.textContent = text;
      nBtn.title = text;
      nBtn.classList.remove('hidden');
      nBtn.setAttribute('aria-expanded', String(v.goalExpanded));
    }
    if (exp) {
      exp.classList.toggle('hidden', !v.goalExpanded);
      if (v.goalExpanded) {
        exp.innerHTML = `${goal ? `<div>${esc(goal)}</div>` : ''}${cons ? `<div class="goal-constraints">Constraints: ${esc(cons)}</div>` : ''}`;
      }
    }
    N.ui?.syncNoticeSlot?.();
  }


  Object.assign(C, {
    resolveSwitcherTaskBuckets, summarizeSwarmSwitcher, clearSwarmSwitcherList, renderSwarmSwitcherList, setSwarmArchived, toggleActiveSwarmArchive, renderSwarmBreadcrumb, promptPruneSwarm, renderSwarmHeaderV3Badges, clearSwarmDetailsDrawer, renderSwarmDetailsDrawer, renderSubtabBadges, syncSegActiveDom, syncFilterControlsDom, renderSwarmChrome, renderSwarm, blockerContentSig, renderSwarmBlockers, syncGoalCaption,
  });
})(window);
