(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const { qs, trim, esc, sentenceCase, formatStatusLabel, formatActionLabel, formatShortTime, formatTokens, shortModelLabel, formatModelMetaCompact, formatModelOptionLabel, formatModelTooltip, resolveModelMeta, redactPaths, highlightMentions, hasBlockingDissent, accordBucket, pillClassForBucket } = N.fmt;
  const { tag, pill, btnHtml, hide, emptyHint, kvGrid, evRow, subList, disclosure } = N.dom || {};
  const C = N._swarmInternals;
  const { isRemoteSwarm, swarmHostLabel, domKeyCache, apiSkipTask, apiCancelTask, apiHoldTask, apiResumeTask, hasStore, dispatch, isStoreSubscribed, hasFlag, sortedKeys, sameDomKey, ensureUiState, view, handoff, optTag, kvDivs, isSubTabVisible, accordVoterCount, accordWinner, accordOutcomeHash, isSealedAccordPrivacy, computeSwarmLineage, usagePayloadSig, selectSwarm, ensureGraph, getActiveOrphanHints, describeTaskLineage, taskPillClass, selectAndFocusSwarmTask, selectAndFocusSwarmAccord, pendingMembersSet, refreshSwarmView, applySurgeryResponse, promptPruneSwarm, renderSubtabBadges, humanizeTaskTitle, stripeClassForBucket, hMetricsHtml, shortHexEdge, memberModelBadgeHtml, resolveChildSummary, formatSubSwarmBadge, buildUsageIndex, validTimestamp, compactHostTag, isReviewDissent, taskDurationLabel, taskTelemetry, renderSwarmList } = C;

  const DATALIST_CAP = 100;
  const FACET_CAP = 18;
  const REV_CAP = 25;
  const INSPECTOR_PAGE_STEP = 25;
  const INSPECTOR_TEXT_LIMIT = 8 * 1024;
  const DETAIL_CACHE_MAX = 16;
  const DETAIL_CACHE_MAX_BYTES = 1024 * 1024;
  const PIN_REPLAY_MAX = 64;
  const PROOF_RAW_CACHE_MAX = 4;
  const PROOF_RAW_CACHE_MAX_BYTES = 512 * 1024;
  const PROOF_PREVIEW_MAX_CHARS = 64 * 1024;
  const BB_FILE_CHIP_CAP = 20;
  const MEM_WIN_CFG = { rowHeight: 64, overscan: 10, defaultWindow: 40, maxWindow: 80 };
  const BOARD_WIN_CFG = { rowHeight: 84, overscan: 8, defaultWindow: 48, maxWindow: 80 };
  const PROOF_WIN_CFG = { rowHeight: 66, overscan: 8, defaultWindow: 36, maxWindow: 72 };
  const BB_WIN_CFG = { rowHeight: 76, overscan: 8, defaultWindow: 32, maxWindow: 64 };

  const memWinState = new Map();
  const boardWinState = new Map();
  const proofWinState = new Map();
  const bbWinState = new Map();
  const facetExpState = new Map();
  const revExpState = new Map();
  const inspectorPageState = new Map();
  const textExpState = new Set();
  const bbFilesExpState = new Map();
  const bbEntryByKey = new Map();
  const boardFacetCache = new WeakMap();
  const detailHydrateCache = new Map();
  let detailHydrateBytes = 0;
  const proofRawCache = new Map();
  let proofRawCacheBytes = 0;
  const pinReplays = new Map();
  const detailInFlight = new Set();
  const detailUnavailable = new Set();
  const latestFlightSeq = new Map();
  const boundPanelEls = new WeakSet();
  const panelScrollRafs = new WeakMap();
  const boardPinTokens = new WeakMap();
  const DETAIL_TRACK_MAX = 256;
  let detailReqSeq = 0;
  let detailCacheRev = 0;
  let membersListCache = null;
  let membersTaskStatsCache = null;
  let membersModelsSigCache = null;
  let lastMemWin = null;
  let boardListCache = null;
  let boardMemberKeysCache = null;
  let proofsListCache = null;
  let bbListCache = null;
  let lastBbWin = null;

  function computePanelWindow(total, scrollTop, clientHeight, cfg, anchorBottom = false) {
    if (total <= 0) return { start: 0, end: 0, topPx: 0, bottomPx: 0, virtualized: false };
    const rowH = cfg.rowHeight || 68;
    const overscan = cfg.overscan ?? 8;
    const defWin = cfg.defaultWindow || 40;
    const maxWin = cfg.maxWindow || 80;
    const vh = Math.max(0, Number(clientHeight) || 0);
    const visCount = vh > 0 ? Math.max(1, Math.ceil(vh / rowH)) : Math.max(1, defWin - overscan * 2);
    const winLen = Math.min(total, Math.min(maxWin, Math.max(defWin, visCount + overscan * 2)));
    if (total <= winLen) return { start: 0, end: total, topPx: 0, bottomPx: 0, virtualized: false };
    let start;
    if (anchorBottom) {
      start = Math.max(0, total - winLen);
    } else {
      const st = Math.max(0, Number(scrollTop) || 0);
      const firstVis = Math.floor(st / rowH);
      start = Math.max(0, firstVis - overscan);
      if (start + winLen > total) start = Math.max(0, total - winLen);
    }
    const end = Math.min(total, start + winLen);
    return {
      start,
      end,
      topPx: start * rowH,
      bottomPx: Math.max(0, total - end) * rowH,
      virtualized: true,
    };
  }

  function spacerHtml(win, pos) {
    if (!win?.virtualized) return '';
    const px = pos === 'top' ? win.topPx : win.bottomPx;
    return `<div class="sw-virtual-spacer" data-spacer="${pos}" style="height:${px}px;" aria-hidden="true"></div>`;
  }

  function bindPassiveWindowScroll(el, renderFn) {
    if (!el) return;
    el.addEventListener?.('scroll', () => {
      if (panelScrollRafs.get(el)) return;
      panelScrollRafs.set(el, true);
      requestAnimationFrame(() => {
        panelScrollRafs.delete(el);
        renderFn();
      });
    }, { passive: true });
  }

  function estimateDetailBytes(val) {
    if (typeof N.api?.estimatePayloadBytes === 'function') {
      const est = Number(N.api.estimatePayloadBytes(val));
      if (Number.isFinite(est) && est > 0) return est;
    }
    try { return JSON.stringify(val || '').length * 2; } catch (_) { return 4096; }
  }

  function markDetailUnavailable(flightKey) {
    if (detailUnavailable.has(flightKey)) detailUnavailable.delete(flightKey);
    detailUnavailable.add(flightKey);
    if (detailUnavailable.size > DETAIL_TRACK_MAX) {
      const oldest = detailUnavailable.values().next().value;
      if (oldest !== undefined) detailUnavailable.delete(oldest);
    }
    detailCacheRev += 1;
  }

  function recordLatestFlight(flightKey, seq) {
    if (latestFlightSeq.has(flightKey)) latestFlightSeq.delete(flightKey);
    latestFlightSeq.set(flightKey, seq);
    if (latestFlightSeq.size > DETAIL_TRACK_MAX) {
      const oldest = latestFlightSeq.keys().next().value;
      if (oldest !== undefined) latestFlightSeq.delete(oldest);
    }
  }

  function getHydratedDetail(key) {
    const entry = detailHydrateCache.get(key);
    if (!entry) return null;
    detailHydrateCache.delete(key);
    detailHydrateCache.set(key, entry);
    return entry;
  }

  function deleteHydratedDetail(key) {
    const prev = detailHydrateCache.get(key);
    if (!prev) return;
    detailHydrateBytes = Math.max(0, detailHydrateBytes - (prev.bytes || 0));
    detailHydrateCache.delete(key);
  }

  function putHydratedDetail(key, entry) {
    deleteHydratedDetail(key);
    const bytes = estimateDetailBytes(entry?.data);
    const rec = { ...entry, bytes };
    detailHydrateCache.set(key, rec);
    detailHydrateBytes += bytes;
    while (detailHydrateCache.size > DETAIL_CACHE_MAX || (detailHydrateBytes > DETAIL_CACHE_MAX_BYTES && detailHydrateCache.size > 1)) {
      const oldest = detailHydrateCache.keys().next().value;
      if (oldest === undefined) break;
      deleteHydratedDetail(oldest);
    }
    detailCacheRev += 1;
  }

  function taskHydrateStamp(sw, t) {
    return `${sw?.swarm_id || ''}|${t?.generation || 1}|${t?.status || ''}|${t?.assignee || ''}|${t?.updated_at || ''}|${t?.result_hash || ''}|${(t?.reviews || []).length}`;
  }

  function memberHydrateStamp(sw, m) {
    return `${sw?.swarm_id || ''}|${m?.public_id || ''}|${m?.state || ''}|${m?.last_active_at || ''}|${m?.model_enum || ''}|${m?.current_task || ''}|${m?.tasks_completed || 0}|${m?.reviews_completed || 0}`;
  }

  function accordHydrateStamp(sw, a) {
    return `${sw?.swarm_id || ''}|${a?.phase || ''}|${(a?.ballots || []).length}|${(a?.vetoes || []).length}|${a?.head || ''}|${accordWinner(a)}`;
  }

  function taskNeedsHydration(t) {
    return Boolean(t && (
      t.detail_omitted
      || (typeof t.owned_paths_count === 'number' && t.owned_paths_count > (t.owned_paths || []).length)
      || (t.reviews || []).some((r) => r && r.assessment_omitted)
    ));
  }

  function accordNeedsHydration(a) {
    return Boolean(a && (
      a.detail_omitted
      || (a.ballots || []).some((b) => b && b.rationale_omitted)
      || (a.vetoes || []).some((v) => v && v.reason_omitted)
    ));
  }

  function unwrapDetailPayload(raw, kind) {
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null;
    if (kind === 'task' && raw.task && typeof raw.task === 'object') return raw.task;
    if (kind === 'member' && raw.member && typeof raw.member === 'object') return raw.member;
    if (kind === 'accord' && raw.accord && typeof raw.accord === 'object') return raw.accord;
    return raw;
  }

  function resolveTaskForInspector(sw, t) {
    if (!sw || !t || !taskNeedsHydration(t)) return { task: t, loading: false, rev: '' };
    const swId = sw.swarm_id || '';
    const tName = t.name || '';
    const stamp = taskHydrateStamp(sw, t);
    const cacheKey = `${swId}|task|${tName}`;
    const cached = getHydratedDetail(cacheKey);
    if (cached && cached.stamp === stamp && cached.data) {
      return { task: { ...t, ...cached.data, detail_omitted: false }, loading: false, rev: cached.rev };
    }
    const flightKey = `${cacheKey}|${stamp}`;
    const fetchFn = N.api?.fetchSwarmTaskDetail;
    if (typeof fetchFn !== 'function' || detailUnavailable.has(flightKey)) {
      return { task: t, loading: false, rev: 'fallback' };
    }
    if (!detailInFlight.has(flightKey)) {
      const reqSeq = ++detailReqSeq;
      recordLatestFlight(flightKey, reqSeq);
      detailInFlight.add(flightKey);
      let reqPromise;
      try { reqPromise = Promise.resolve(fetchFn(swId, tName)); }
      catch (err) { reqPromise = Promise.reject(err); }
      reqPromise.then((raw) => {
        const full = unwrapDetailPayload(raw, 'task');
        if (full) putHydratedDetail(cacheKey, { stamp, data: full, rev: String(reqSeq) });
        else markDetailUnavailable(flightKey);
      }, () => {
        markDetailUnavailable(flightKey);
      }).then(() => {
        detailInFlight.delete(flightKey);
        if (latestFlightSeq.get(flightKey) !== reqSeq) return;
        const cur = view();
        if (cur.activeSwarm?.swarm_id !== swId) return;
        if (cur.selectedSwarmItem?.kind !== 'task' || cur.selectedSwarmItem?.id !== tName) return;
        renderSwarmDetailInspector();
      });
    }
    return { task: t, loading: true, rev: '' };
  }

  function resolveMemberDetail(sw, m) {
    if (!sw || !m || !C.memberNeedsHydration(m)) return { member: m, loading: false, rev: '' };
    const swId = sw.swarm_id || '';
    const mName = m.name || '';
    const stamp = memberHydrateStamp(sw, m);
    const cacheKey = `${swId}|member|${mName}`;
    const cached = getHydratedDetail(cacheKey);
    if (cached && cached.stamp === stamp && cached.data) {
      return {
        member: { ...m, ...cached.data, brief_omitted: false, subscriptions_omitted: false, pin_decision_omitted: false, detail_omitted: false },
        loading: false,
        rev: cached.rev,
      };
    }
    const flightKey = `${cacheKey}|${stamp}`;
    const fetchFn = N.api?.fetchSwarmMemberDetail;
    if (typeof fetchFn !== 'function' || detailUnavailable.has(flightKey)) {
      return { member: m, loading: false, rev: 'fallback' };
    }
    if (!detailInFlight.has(flightKey)) {
      const reqSeq = ++detailReqSeq;
      recordLatestFlight(flightKey, reqSeq);
      detailInFlight.add(flightKey);
      let reqPromise;
      try { reqPromise = Promise.resolve(fetchFn(swId, mName)); }
      catch (err) { reqPromise = Promise.reject(err); }
      reqPromise.then((raw) => {
        const full = unwrapDetailPayload(raw, 'member');
        if (full) putHydratedDetail(cacheKey, { stamp, data: full, rev: String(reqSeq) });
        else markDetailUnavailable(flightKey);
      }, () => {
        markDetailUnavailable(flightKey);
      }).then(() => {
        detailInFlight.delete(flightKey);
        if (latestFlightSeq.get(flightKey) !== reqSeq) return;
        const v = view();
        if (v.activeSwarm?.swarm_id !== swId) return;
        if (v.selectedSwarmItem?.kind === 'member' && v.selectedSwarmItem.id === mName) renderSwarmDetailInspector();
        if (hasFlag(v.expandedMembers, mName)) renderSwarmMembers();
      });
    }
    return { member: m, loading: true, rev: '' };
  }

  function resolveAccordForInspector(sw, a) {
    if (!sw || !a || !accordNeedsHydration(a)) return { accord: a, loading: false, rev: '' };
    const swId = sw.swarm_id || '';
    const gateId = a.gate_id || '';
    const stamp = accordHydrateStamp(sw, a);
    const cacheKey = `${swId}|accord|${gateId}`;
    const cached = getHydratedDetail(cacheKey);
    if (cached && cached.stamp === stamp && cached.data) {
      return { accord: { ...a, ...cached.data, detail_omitted: false }, loading: false, rev: cached.rev };
    }
    const flightKey = `${cacheKey}|${stamp}`;
    const fetchFn = N.api?.getSwarmAccordDetail || N.api?.fetchSwarmAccordDetail;
    if (typeof fetchFn !== 'function' || detailUnavailable.has(flightKey)) {
      return { accord: a, loading: false, rev: 'fallback' };
    }
    if (!detailInFlight.has(flightKey)) {
      const reqSeq = ++detailReqSeq;
      recordLatestFlight(flightKey, reqSeq);
      detailInFlight.add(flightKey);
      let reqPromise;
      try { reqPromise = Promise.resolve(fetchFn(swId, gateId)); }
      catch (err) { reqPromise = Promise.reject(err); }
      reqPromise.then((raw) => {
        const full = unwrapDetailPayload(raw, 'accord');
        if (full) putHydratedDetail(cacheKey, { stamp, data: full, rev: String(reqSeq) });
        else markDetailUnavailable(flightKey);
      }, () => {
        markDetailUnavailable(flightKey);
      }).then(() => {
        detailInFlight.delete(flightKey);
        if (latestFlightSeq.get(flightKey) !== reqSeq) return;
        const cur = view();
        if (cur.activeSwarm?.swarm_id !== swId) return;
        if (cur.selectedSwarmItem?.kind !== 'accord' || cur.selectedSwarmItem?.id !== gateId) return;
        renderSwarmDetailInspector();
      });
    }
    return { accord: a, loading: true, rev: '' };
  }

  // A name may be reused. Keep replay feedback bound to this enrollment
  // across inspector redraws and while a request is in flight.
  const pinReplayKey = (sw, m) => `${sw.swarm_id}|${m.name}|${m.public_id || m.conversation_id || ''}`;
  const pinReplayLabels = new Map([
    ['pending', 'Replaying…'],
    ['match', 'Replay matches the recorded decision.'],
    ['changed', 'Replay differs from the recorded decision.'],
    ['different_source', 'Policy source changed. Replay skipped.'],
    ['unavailable', 'No recorded decision to replay.'],
    ['error', 'Replay failed. Try again.'],
  ]);

  function pinDecisionHtml(sw, m, loading) {
    const d = m.pin_decision;
    if (!d) return !loading && m.pin_decision_omitted ? tag('div', 'muted-text', 'Initial model pin unavailable.') : '';
    const key = pinReplayKey(sw, m);
    const status = pinReplays.get(key);
    const attrs = `data-pin-replay="${esc(m.name)}" data-pin-key="${esc(key)}" aria-label="Replay initial model pin for @${esc(m.name)}"`;
    return tag('div', 'inspector-section',
      tag('div', 'inspector-label', 'Initial model pin')
      + tag('div', 'inspector-val', esc(d.reason))
      + `<div class="mono muted-text">${esc(d.rule)} · <span title="Policy SHA-256: ${esc(d.source_sha256)}">${esc(shortHexEdge(d.source_sha256))}</span></div>`
      + tag('div', 'member-actions-row',
        btnHtml('btn-secondary btn-sm', attrs + (status === 'pending' ? ' disabled' : ''), 'Replay')
        + `<span role="status">${pinReplayLabels.get(status) || ''}</span>`));
  }

  function showPinReplay(key, status) {
    pinReplays.delete(key);
    pinReplays.set(key, status);
    if (pinReplays.size > PIN_REPLAY_MAX) pinReplays.delete(pinReplays.keys().next().value);
    for (const panel of [qs('sw-detail-body'), qs('members-list')]) {
      for (const btn of panel?.querySelectorAll('[data-pin-replay]') || []) {
        if (btn.dataset.pinKey !== key) continue;
        btn.disabled = status === 'pending';
        btn.parentNode.querySelector('[role="status"]').textContent = pinReplayLabels.get(status);
      }
    }
  }

  async function replayMemberPin(btn) {
    const sw = view().activeSwarm;
    const m = sw?.members?.[btn.dataset.pinReplay];
    const key = btn.dataset.pinKey;
    if (!m || key !== pinReplayKey(sw, m) || pinReplays.get(key) === 'pending') return;
    showPinReplay(key, 'pending');
    try {
      const url = `/api/swarms/${encodeURIComponent(sw.swarm_id)}/members/${encodeURIComponent(m.name)}/pin-replay`;
      const res = await N.api.fetch(url, { priority: 'high' });
      const ok = res.public_id === m.public_id && res.status !== 'pending' && pinReplayLabels.has(res.status);
      showPinReplay(key, ok ? res.status : 'error');
    } catch (_) {
      showPinReplay(key, 'error');
    }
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

  function getInspPageLimit(pageKey, init = INSPECTOR_PAGE_STEP) {
    return Math.max(init, Number(inspectorPageState.get(pageKey) || init));
  }

  function bumpInspPageLimit(pageKey, step = INSPECTOR_PAGE_STEP, reset = false) {
    if (!pageKey) return;
    if (reset) {
      inspectorPageState.delete(pageKey);
      return;
    }
    const next = getInspPageLimit(pageKey, step) + step;
    inspectorPageState.delete(pageKey);
    inspectorPageState.set(pageKey, next);
    if (inspectorPageState.size > 64) inspectorPageState.delete(inspectorPageState.keys().next().value);
  }

  function renderPagedFoot(pageKey, shown, total, noun, step = INSPECTOR_PAGE_STEP, customAttr = '') {
    if (total <= step) return '';
    const rem = Math.max(0, total - shown);
    const attrName = customAttr || 'data-insp-more';
    if (rem > 0) {
      const inc = Math.min(step, rem);
      const lessBtn = (!customAttr && shown > step)
        ? btnHtml('btn-link list-more-inline', `data-insp-less="${esc(pageKey)}"`, 'Show fewer')
        : '';
      return `<div class="list-window-foot"><span class="muted-text tnum">Showing ${shown} of ${total} ${esc(noun)}</span>`
        + `${btnHtml('btn-link list-more-inline', `${attrName}="${esc(pageKey)}"`, `+${inc} more`)}${lessBtn}</div>`;
    }
    return `<div class="list-window-foot"><span class="muted-text tnum">Showing ${shown} of ${total} ${esc(noun)}</span>`
      + `${btnHtml('btn-link list-more-inline', `${customAttr || 'data-insp-less'}="${esc(pageKey)}"`, 'Show fewer')}</div>`;
  }

  function renderTruncatedText(textKey, rawText, asPre = true) {
    const s = String(rawText || '');
    if (!s) return '';
    const isExp = textExpState.has(textKey);
    const isLong = s.length > INSPECTOR_TEXT_LIMIT;
    const bodyStr = (!isExp && isLong)
      ? `${redactPaths(s, INSPECTOR_TEXT_LIMIT)}…`
      : redactPaths(s);
    const content = asPre ? tag('pre', 'output-pre', esc(bodyStr)) : `<span>${esc(bodyStr)}</span>`;
    if (!isLong) return content;
    const moreFoot = `<div class="list-window-foot"><span class="muted-text tnum">${
      isExp ? `${Math.max(1, Math.round(s.length / 1024))} KiB` : `Showing 8 KiB of ${Math.max(9, Math.round(s.length / 1024))} KiB`
    }</span>${btnHtml('btn-link list-more-inline', `data-text-more="${esc(textKey)}"`, isExp ? 'Show less' : 'Show more')}</div>`;
    return `${content}${moreFoot}`;
  }

  function handleInspectorCommonClick(e) {
    const moreBtn = e.target?.closest?.('[data-insp-more]');
    if (moreBtn) {
      bumpInspPageLimit(moreBtn.dataset.inspMore, INSPECTOR_PAGE_STEP, false);
      renderSwarmDetailInspector();
      return true;
    }
    const lessBtn = e.target?.closest?.('[data-insp-less]');
    if (lessBtn) {
      bumpInspPageLimit(lessBtn.dataset.inspLess, INSPECTOR_PAGE_STEP, true);
      renderSwarmDetailInspector();
      return true;
    }
    const txtBtn = e.target?.closest?.('[data-text-more]');
    if (txtBtn) {
      const k = txtBtn.dataset.textMore;
      if (textExpState.has(k)) textExpState.delete(k);
      else {
        textExpState.add(k);
        if (textExpState.size > 32) textExpState.delete(textExpState.values().next().value);
      }
      renderSwarmDetailInspector();
      return true;
    }
    return false;
  }

  function inspectorAuxSig(prefix) {
    const parts = [];
    for (const [k, lim] of inspectorPageState.entries()) {
      if (k.startsWith(prefix)) parts.push(`${k}=${lim}`);
    }
    for (const k of textExpState) {
      if (k.startsWith(prefix)) parts.push(`t:${k}`);
    }
    return parts.join(',');
  }

  // Resolve the same pending and pinned references as the graph. A compact
  // snapshot may omit some tasks, so only link to targets we can actually open.
  function relatedTasks(sw, task) {
    if (!N.fariTaskLinksPlan || !N.fariSurface || !C.taskUpstreamDeps) return null;
    const tasks = Object.values(sw.tasks || {}).filter(t => t?.name);
    const ids = new Map();
    for (const t of tasks) if (t.task_id) ids.set(t.task_id, t.name);
    const before = C.taskUpstreamDeps(task, ids).map(dep => dep.name);
    const after = tasks.filter(t => C.taskUpstreamDeps(t, ids).some(dep => dep.name === task.name)).map(t => t.name);
    const rows = names => names.filter(name => name !== task.name && Object.hasOwn(sw.tasks, name) && sw.tasks[name])
      .map(name => [name, sw.tasks[name].status]);
    return {before:rows(before), after:rows(after)};
  }

  const linkHandles = [];
  function detachTaskLinks() {
    for (const handle of linkHandles) handle.detach();
    linkHandles.length = 0;
  }
  C.detachTaskLinks = detachTaskLinks;

  function mountTaskLinks(swarmId, taskName, prefix, related) {
    const host = qs('sw-task-links');
    if (!host || !related) return;
    for (const [key, title] of [['before', 'Depends on'], ['after', 'Unlocks']]) {
      const rows = related[key];
      if (!rows.length) continue;
      const page = prefix + key;
      const visible = rows.slice(0, getInspPageLimit(page));
      const section = document.createElement('div');
      section.className = 'inspector-section';
      section.innerHTML = tag('div', 'inspector-label', title);
      host.appendChild(section);
      // Keep each keyed Fari window bounded even when the user asks for more.
      for (let base = 0; base < visible.length; base += INSPECTOR_PAGE_STEP) {
        const group = document.createElement('div');
        section.appendChild(group);
        const chunk = visible.slice(base, base + INSPECTOR_PAGE_STEP);
        const handle = N.fariSurface.mount(group, N.fariTaskLinksPlan, {
          entry:'task_links',
          onIntent(intent) {
            const v = view(), current = v.activeSwarm;
            if (intent.tag !== 'OpenTask' || !host.isConnected || current?.swarm_id !== swarmId ||
                v.selectedSwarmItem?.kind !== 'task' || v.selectedSwarmItem.id !== taskName) return;
            const target = chunk[Number(intent.key)]?.[0];
            if (target && current.tasks && Object.hasOwn(current.tasks, target)) selectAndFocusSwarmTask(current, target);
          },
        });
        linkHandles.push(handle);
        handle.stage({links:chunk.map(([name, status], i) => ({
          key:String(i), label:Array.from(humanizeTaskTitle(name) || name).slice(0, 64).join(''),
          done:status === 'accepted', active:status === 'active' || status === 'leased',
        }))});
      }
      const foot = renderPagedFoot(page, visible.length, rows.length, 'tasks');
      if (foot) section.insertAdjacentHTML('beforeend', foot);
    }
  }

  function clearInspectorDom() {
    detachTaskLinks();
    const body = qs('sw-detail-body');
    if (body) {
      domKeyCache?.delete(body);
      body.onclick = null;
      if (body.innerHTML) body.innerHTML = '';
    }
    const hMetrics = qs('sw-detail-hmetrics');
    if (hMetrics) {
      hMetrics.classList.add('hidden');
      if (hMetrics.innerHTML) hMetrics.innerHTML = '';
    }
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
    const item = sel && sw ? (sel.kind === 'task' ? sw.tasks?.[sel.id] : sel.kind === 'accord' ? sw.accords?.[sel.id] : sel.kind === 'member' ? sw.members?.[sel.id] : null) : null;
    if (!item || !panel || !body) {
      panel?.classList.add('hidden');
      chatBtn?.classList.add('hidden');
      split?.classList.remove('has-inspector');
      clearInspectorDom();
      return N.ui.syncSheetBodyPadding();
    }
    panel.classList.remove('hidden');
    if (sel.kind !== 'task') detachTaskLinks();
    split?.classList.add('has-inspector');
    N.ui.syncSheetBodyPadding();
    const techDetails = (rows, extra = '') => disclosure('Technical details', kvGrid(rows, 'mono', 'margin-top:8px;margin-bottom:0;'), extra);
    const chipRow = (lbl, html, foot = '') => (html ? `<div class="inspector-section"><div class="inspector-label">${esc(lbl)}</div><div class="path-chips">${html}</div>${foot}</div>` : '');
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
    const itemPrefix = `${sw.swarm_id}|${sel.kind}|${sel.id}|`;
    const remoteRun = isRemoteSwarm(sw);

    if (sel.kind === 'member') {
      const { member: m, loading: memLoading, rev: memRev } = resolveMemberDetail(sw, item);
      const pinSt = pinReplays.get(pinReplayKey(sw, m)) || '';
      const memSig = [
        itemPrefix, detailCacheRev, memRev, memLoading ? 1 : 0, remoteRun ? 1 : 0, swarmHostLabel(sw),
        m.public_id || '', m.state || '', m.role || '', m.model_label || '', m.cost_tier || '',
        m.wake_mode || '', m.tasks_completed || 0, m.reviews_completed || 0, m.current_task || '',
        m.conversation_id || '', m.brief ? m.brief.length : 0, (m.subscriptions || []).length,
        m.pin_decision?.source_sha256 || '', m.pin_decision_omitted ? 1 : 0, pinSt,
        inspectorAuxSig(itemPrefix),
      ].join('|');
      if (sameDomKey(body, 'inspector', memSig)) return;
      title.textContent = `@${m.name}`;
      title.title = m.name;
      const canOpenMemChat = !remoteRun && Boolean(m.conversation_id);
      chatBtn.classList.toggle('hidden', !canOpenMemChat);
      if (canOpenMemChat) {
        chatBtn.textContent = 'Chat ↗';
        chatBtn.title = `Open @${m.name} chat`;
        chatBtn.onclick = () => N.api.openConversation(m.conversation_id);
      } else {
        chatBtn.onclick = null;
      }
      const isWorking = m.state === 'working';
      const isKilled = m.state === 'killed';
      setHeadChrome(isKilled ? 'stripe-muted' : isWorking ? 'stripe-active' : 'stripe-muted',
        isWorking ? 'pill-info' : m.role === 'verifier' ? 'pill-ok' : '',
        formatStatusLabel(m.state || 'waiting'), [
          `<span>${esc(sentenceCase(m.role || 'worker'))}</span>`,
          m.model_label && `<span>${esc(shortModelLabel(m.model_label))}</span>`,
          m.cost_tier && `<span>${esc(m.cost_tier)}</span>`,
        ]);
      const memRows = [
        ['Role', sentenceCase(m.role || 'worker')],
        ['Model', m.model_label || m.agent || 'Default'],
        ['Wake mode', m.wake_mode || 'mentions'],
        ['Tasks completed', String(m.tasks_completed || 0)],
        ['Reviews signed', String(m.reviews_completed || 0)],
        m.current_task && ['Current task', m.current_task],
      ].filter(Boolean);
      const loadingHint = memLoading ? '<div class="inspector-loading-hint" role="status">Loading full details...</div>' : '';
      const briefHtml = m.brief ? subList('Member brief', renderTruncatedText(`${itemPrefix}brief`, m.brief, true)) : '';
      const subsList = Array.isArray(m.subscriptions) ? m.subscriptions : [];
      const subsKey = `${itemPrefix}subs`;
      const subsLim = getInspPageLimit(subsKey, INSPECTOR_PAGE_STEP);
      const visSubs = subsList.slice(0, subsLim);
      const subsHtml = subsList.length
        ? chipRow('Subscriptions', visSubs.map((s) => pill('mono', s)).join(''), renderPagedFoot(subsKey, visSubs.length, subsList.length, 'subscriptions'))
        : (m.subscriptions_omitted && !memLoading ? '<div class="muted-text" style="margin-top:6px;">Subscriptions summarized.</div>' : '');
      body.innerHTML = `${loadingHint}${kvGrid(memRows, '', 'margin-bottom:0;')}${pinDecisionHtml(sw, m, memLoading)}${briefHtml}${subsHtml}`;
      body.onclick = (e) => {
        if (handleInspectorCommonClick(e)) return;
        const btn = e.target.closest('[data-pin-replay]');
        if (btn) replayMemberPin(btn);
      };
      return;
    }

    if (sel.kind === 'task') {
      const { task: t, loading: taskLoading, rev: taskRev } = resolveTaskForInspector(sw, item);
      const pendingSet = pendingMembersSet(sw);
      const stLower = String(t.status || '').toLowerCase();
      const { bucket, sup, byp, supTargets, bypTask, bypGate, bypRec, bypSup, isGhost, stWord } = describeTaskLineage(
        t, Boolean(t.assignee && pendingSet.has(t.assignee)), computeSwarmLineage(sw)
      );
      const am = t.assignee ? (sw.members?.[t.assignee] || null) : null;
      const usageIdx = buildUsageIndex(v.swarmUsage);
      const mTok = t.assignee ? (usageIdx.byMember.get(t.assignee) || 0) : 0;
      const orphanHint = !isGhost ? getActiveOrphanHints(sw).find((h) => h && h.task_name === t.name) : null;
      const revKey = `${sw.swarm_id}:${t.name}`;
      const revLimit = Math.max(REV_CAP, Number(revExpState.get(revKey) || REV_CAP));
      const childIds = Array.from(new Set([...(t.delegated_child_swarm_id ? [t.delegated_child_swarm_id] : []), ...(t.child_swarm_ids || [])]));
      const related = relatedTasks(sw, t);
      const taskSig = [
        JSON.stringify(related),
        itemPrefix, detailCacheRev, taskRev, taskLoading ? 1 : 0, remoteRun ? 1 : 0, swarmHostLabel(sw),
        t.status || '', t.assignee || '', t.generation || 1, t.updated_at || '',
        (t.reviews || []).length, revLimit, (t.owned_paths || []).length, t.owned_paths_count || 0,
        (t.read_paths || []).length, (t.context_refs || []).length, childIds.length,
        Object.keys(t.artifacts || {}).length, t.result_hash || '', t.report_summary ? t.report_summary.length : 0,
        t.resolution_reason || '', t.hold_reason || '', (t.missing_obligations || []).length,
        t.lifecycle_receipt?.signature || '', bucket, orphanHint ? (orphanHint.covered_paths || []).length : 0,
        am?.state || '', am?.model_enum || '', am?.model_label || '', mTok,
        N.ui?.getModelIconPack?.() || 'elements', inspectorAuxSig(itemPrefix),
      ].join('|');
      if (sameDomKey(body, 'inspector', taskSig)) return;
      const humanTitle = humanizeTaskTitle(t.name) || t.name;
      title.textContent = humanTitle;
      title.title = t.name;
      const convId = remoteRun ? '' : (t.assignee ? sw.members?.[t.assignee]?.conversation_id : '');
      chatBtn.classList.toggle('hidden', !convId);
      if (convId) {
        chatBtn.textContent = 'Chat ↗';
        chatBtn.title = `Open @${t.assignee} chat`;
        chatBtn.onclick = () => N.api.openConversation(convId);
      } else {
        chatBtn.onclick = null;
      }
      const tel = taskTelemetry(t, sw.status, am);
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
        const reasonTxt = t.resolution_reason ? redactPaths(t.resolution_reason, 1024) : `Task was ${bucket}.`;
        calloutHtml = tag('div', 'inspector-callout info-bypassed',
          tag('span', 'inspector-callout-msg', `${esc(formatStatusLabel(bucket))} — ${esc(reasonTxt)} Not blocking progress.`));
      } else if (bucket === 'failed' || bucket === 'blocked') {
        const msg = hasBlockingDissent(t) ? 'Blocking witness dissent recorded.'
          : (t.resolution_reason ? redactPaths(t.resolution_reason, 1024) : `Task is ${formatStatusLabel(t.status).toLowerCase()}.`);
        calloutHtml = tag('div', `inspector-callout${bucket === 'blocked' ? ' warn' : ''}`,
          `<span>${esc(msg)}</span>${remoteRun ? '' : btnHtml('btn-secondary btn-sm', 'id="btn-sw-diagnose"', 'Ask Antigravity to diagnose')}`);
      }
      let orphanBannerHtml = '';
      if (orphanHint) {
        const covTasks = Array.isArray(orphanHint.covered_by_tasks) ? orphanHint.covered_by_tasks.filter(Boolean) : [];
        const covPaths = Array.isArray(orphanHint.covered_paths) ? orphanHint.covered_paths.filter(Boolean) : [];
        const covKey = `${itemPrefix}covpaths`;
        const covLim = getInspPageLimit(covKey, INSPECTOR_PAGE_STEP);
        const visCovPaths = covPaths.slice(0, covLim);
        const covTasksHtml = covTasks.map(renderTaskJumpLink).join(', ') || 'accepted tasks';
        const covPathsHtml = visCovPaths.length
          ? ` (${visCovPaths.map((p) => `<code class="mono">${esc(p)}</code>`).join(', ')}${covPaths.length > visCovPaths.length ? `, +${covPaths.length - visCovPaths.length} more` : ''})`
          : '';
        const covFoot = renderPagedFoot(covKey, visCovPaths.length, covPaths.length, 'covered paths');
        orphanBannerHtml = tag('div', 'inspector-callout info-recovery inspector-orphan-banner',
          tag('span', 'inspector-callout-msg', `Owned paths already covered by ${covTasksHtml}${covPathsHtml}.`)
          + covFoot
          + (remoteRun ? '' : tag('div', 'inspector-callout-actions', btnHtml('btn-primary btn-sm',
            `id="btn-sw-skip-superseded" data-task-action="skip-superseded" data-superseded-by="${esc(covTasks.join(','))}"`,
            'Skip as superseded'))),
          'id="sw-orphan-hint-banner"');
      }
      const canMutateTask = !remoteRun && !sw.archived && sw.status !== 'completed' && sw.status !== 'cancelled' && sw.status !== 'pruned';
      const isHeld = stLower === 'waiting_hold';
      const isSkipHoldEligible = ['unclaimed', 'waiting_deps', 'waiting_gate', 'waiting_paths', 'waiting_hold'].includes(stLower);
      const isCancelEligible = ['active', 'leased', 'reported', 'reviewed'].includes(stLower);
      let surgeryHtml = '';
      if (canMutateTask && isSkipHoldEligible) {
        const holdNote = isHeld && t.hold_reason
          ? `<div class="muted-text inspector-hold-note">Held: ${esc(redactPaths(t.hold_reason, 1024))}</div>` : '';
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
      const hostVal = am?.transport === 'comlink' ? esc(am.comlink_peer || 'connected') : esc(remoteRun ? (swarmHostLabel(sw) || 'Remote') : 'Local');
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
        sup ? ['Recovered by', `${sup.name} (${formatStatusLabel(sup.status).toLowerCase()})`, 'rec']
          : bypRec ? ['Replaced via', `${bypRec}${bypSup ? ` (supersedes ${bypSup})` : ''}`, 'rep'] : null,
        isHeld && t.hold_reason && ['Hold reason', t.hold_reason, 'hold'],
        t.scope && ['Scope', t.scope, 'scope'],
        t.purpose && ['Purpose', t.purpose, 'purpose'],
        t.acceptance_criteria && ['Acceptance', t.acceptance_criteria, 'accept'],
        t.missing_obligations?.length && ['Missing', t.missing_obligations.join(' · '), 'missing'],
      ].filter(Boolean);
      const extraRowsHtml = [
        ...ghostLinksRows,
        ...extraPrim.map(([k, val, tk]) => [k, renderTruncatedText(`${itemPrefix}${tk}`, val, false)]),
      ];
      const extraKv = extraRowsHtml.length ? `<div class="kv-grid" style="margin-bottom:0;">${kvDivs(extraRowsHtml)}</div>` : '';
      const allOwned = Array.isArray(t.owned_paths) ? t.owned_paths : [];
      const ownedKey = `${itemPrefix}owned`;
      const ownedLim = getInspPageLimit(ownedKey, INSPECTOR_PAGE_STEP);
      const visOwned = allOwned.slice(0, ownedLim);
      const ownedPathsRow = allOwned.length
        ? chipRow('Write Leases', visOwned.map((p) => {
          const u = remoteRun ? '' : N.api.resolveOwnedPathUri(p, sw.workspace_uris);
          return u && window.sidecar?.ui?.toggleAuxPane ? btnHtml('path-chip mono', `data-open-file="${esc(u)}" title="Open in native viewer"`, `${esc(p)} ↗`) : pill('mono', p);
        }).join(''), renderPagedFoot(ownedKey, visOwned.length, allOwned.length, 'paths'))
        : (t.owned_paths_count > 0 && !taskLoading
          ? chipRow('Write Leases', pill('mono', `${t.owned_paths_count} paths (compact view)`))
          : '');
      const allReadPaths = Array.isArray(t.read_paths) ? t.read_paths : [];
      const readKey = `${itemPrefix}readpaths`;
      const readLim = getInspPageLimit(readKey, INSPECTOR_PAGE_STEP);
      const visReadPaths = allReadPaths.slice(0, readLim);
      const readPathsRow = allReadPaths.length
        ? chipRow('Read Paths', visReadPaths.map((p) => pill('mono', p)).join(''), renderPagedFoot(readKey, visReadPaths.length, allReadPaths.length, 'paths'))
        : '';
      const allCtxRefs = Array.isArray(t.context_refs) ? t.context_refs : [];
      const ctxKey = `${itemPrefix}ctxrefs`;
      const ctxLim = getInspPageLimit(ctxKey, INSPECTOR_PAGE_STEP);
      const visCtxRefs = allCtxRefs.slice(0, ctxLim);
      const ctxRefsRow = allCtxRefs.length
        ? chipRow('Context Refs', visCtxRefs.map((r) => pill('mono', typeof r === 'string' ? r : (r?.task_name || r?.id || r?.ref || JSON.stringify(r)))).join(''), renderPagedFoot(ctxKey, visCtxRefs.length, allCtxRefs.length, 'refs'))
        : '';
      const childKey = `${itemPrefix}children`;
      const childLim = getInspPageLimit(childKey, INSPECTOR_PAGE_STEP);
      const visChildren = childIds.slice(0, childLim);
      const childSwarmsRow = chipRow('Sub-swarms', visChildren.map((cid, idx) => {
        const sum = resolveChildSummary(sw, cid);
        const badgeTxt = `${formatSubSwarmBadge(sw, cid, idx + 1)}${sum?.status ? ` · ${sum.status}` : ''} ↗`;
        const pBtn = (!remoteRun && sum?.status === 'active') ? btnHtml('btn-danger-soft btn-sm',
          `data-prune-child-swarm="${esc(cid)}" data-prune-child-title="${esc(sum?.title || cid)}"`, 'Prune Branch') : '';
        return tag('span', 'child-swarm-chip-wrap', btnHtml('path-chip tnum', `data-open-child-swarm="${esc(cid)}"`, esc(badgeTxt)) + pBtn);
      }).join(''), renderPagedFoot(childKey, visChildren.length, childIds.length, 'sub-swarms'));
      const allArtEntries = Object.entries(t.artifacts || {});
      const artKey = `${itemPrefix}artifacts`;
      const artLim = getInspPageLimit(artKey, INSPECTOR_PAGE_STEP);
      const visArts = allArtEntries.slice(0, artLim);
      const artStr = visArts.map(([s, ref]) => `${s}: ${(ref?.Digest || ref?.digest || '').slice(0, 14)}`).join(', ')
        + (allArtEntries.length > visArts.length ? ` (+${allArtEntries.length - visArts.length} more)` : '') || '—';
      const artFoot = renderPagedFoot(artKey, visArts.length, allArtEntries.length, 'artifacts');
      const tech = [
        ['Task name', t.name],
        ['Dissent policy', t.dissent_policy || 'block'], ['Cost tier', t.cost_tier || 'default'],
        ['Protocol ID', t.protocol_id || '—'], ['Protocol head', t.protocol_head || '—'],
        ['Result hash', t.result_hash || '—'], ['Artifacts', artStr],
      ];
      if (sup && t.resolution_reason) tech.unshift(['Closeout note', redactPaths(t.resolution_reason, 1024)]);
      if (receipt && typeof receipt === 'object') {
        if (receipt.authority_pub_id) tech.push(['Receipt authority', receipt.authority_pub_id]);
        if (receipt.signature) tech.push(['Receipt signature', receipt.signature]);
      }
      const allRevs = Array.isArray(t.reviews) ? t.reviews : [];
      let visRevs = allRevs;
      if (allRevs.length > revLimit) {
        const dissents = allRevs.filter(isReviewDissent);
        const rest = allRevs.filter((r) => !isReviewDissent(r));
        visRevs = [...dissents, ...rest].slice(0, revLimit);
      }
      const revMoreHtml = renderPagedFoot(revKey, visRevs.length, allRevs.length, 'reviews', REV_CAP, 'data-rev-expand');
      const revTitle = allRevs.length > REV_CAP ? `Witness reviews (${allRevs.length})` : 'Witness reviews';
      const revHtml = subList(revTitle, visRevs.map((r, rIdx) => {
        const d = isReviewDissent(r);
        const h = r.receipt_hash || r.review_hash || '';
        const n = r.assessment || r.rationale || (r.assessment_omitted && !taskLoading ? 'Full assessment omitted in compact view.' : '');
        return `<div class="stripe-card ${d ? 'stripe-err' : 'stripe-ok'}" style="margin-bottom:6px;">`
          + `<div class="board-head"><div class="board-head-left"><span class="board-author">@${esc(r.witness)}</span>`
          + `${pill(d ? 'pill-err' : 'pill-ok', d ? 'Dissent' : 'Approved')}</div>`
          + `${h ? `<span class="board-time mono" title="${esc(h)}">${esc(shortHexEdge(h))}</span>` : ''}</div>`
          + `${n ? `<div class="event-detail">${renderTruncatedText(`${itemPrefix}rev:${rIdx}`, n, false)}</div>` : ''}</div>`;
      }).join('') + revMoreHtml);
      const loadingHintHtml = taskLoading ? '<div class="inspector-loading-hint" role="status">Loading full details...</div>' : '';
      const repHtml = t.report_summary ? subList('Work report', renderTruncatedText(`${itemPrefix}report`, t.report_summary, true)) : '';
      const diagBtn = remoteRun ? '' : btnHtml('btn-ghost btn-sm', 'id="btn-sw-diagnose"', 'Ask Antigravity to diagnose');
      const supDiag = (sup && diagBtn) ? tag('div', 'inspector-tech-actions', diagBtn) : '';
      detachTaskLinks();
      const links = related && (related.before.length || related.after.length) ? '<div id="sw-task-links"></div>' : '';
      body.innerHTML = `${calloutHtml}${orphanBannerHtml}${loadingHintHtml}${extraKv}${repHtml}${metaGridHtml}${links}${revHtml}${ownedPathsRow}${readPathsRow}${ctxRefsRow}${childSwarmsRow}${surgeryHtml}${techDetails(tech, `${artFoot}${supDiag}`)}`;
      if (links) mountTaskLinks(sw.swarm_id, t.name, itemPrefix, related);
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
        if (handleInspectorCommonClick(e)) return;
        const revBtn = e.target.closest('[data-rev-expand]');
        if (revBtn) {
          const rk = revBtn.dataset.revExpand;
          const curLim = Math.max(REV_CAP, Number(revExpState.get(rk) || REV_CAP));
          if (curLim >= allRevs.length) revExpState.delete(rk);
          else revExpState.set(rk, curLim + REV_CAP);
          return renderSwarmDetailInspector();
        }
        if (e.target.closest('#btn-sw-diagnose')) {
          if (remoteRun) return;
          return handoff(buildTaskDiagnosePrompt(sw, t), sw.coordinator_conversation_id || convId || N.api.currentConvId(), `Diagnose ${t.name}`);
        }
        const actBtn = e.target.closest('[data-task-action]');
        if (actBtn) {
          if (remoteRun) return;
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
          ['[data-open-file]', (el) => { if (!remoteRun) N.api.openWorkspaceFile(el.dataset.openFile); }],
          ['[data-open-child-swarm]', (el) => selectSwarm(el.dataset.openChildSwarm)],
          ['[data-prune-child-swarm]', (el) => { if (!remoteRun) promptPruneSwarm(el.dataset.pruneChildSwarm, el.dataset.pruneChildTitle, sw.swarm_id); }],
        ]) {
          const hit = e.target.closest(s);
          if (hit) return fn(hit);
        }
      };
      return;
    }

    chatBtn.classList.add('hidden');
    const { accord: a, loading: accLoading, rev: accRev } = resolveAccordForInspector(sw, item);
    const [isS, win, b] = [isSealedAccordPrivacy(a.privacy), accordWinner(a), accordBucket(a)];
    const accSig = [
      itemPrefix, detailCacheRev, accRev, accLoading ? 1 : 0,
      a.phase || '', win, a.privacy || '', (a.voters || []).length,
      (a.options || []).length, (a.ballots || []).length, (a.vetoes || []).length,
      (a.released_rationales || []).length, a.sealed_proof_ok ? 1 : 0, accordOutcomeHash(a),
      inspectorAuxSig(itemPrefix),
    ].join('|');
    if (sameDomKey(body, 'inspector', accSig)) return;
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
    const allVoters = Array.isArray(a.voters) ? a.voters : [];
    const votersKey = `${itemPrefix}voters`;
    const votersLim = getInspPageLimit(votersKey, INSPECTOR_PAGE_STEP);
    const visVoters = allVoters.slice(0, votersLim);
    const votersStr = visVoters.map((vn) => `@${vn}`).join(', ')
      + (allVoters.length > visVoters.length ? ` (+${allVoters.length - visVoters.length} more)` : '') || '—';
    const prim = [
      ['Gate ID', a.gate_id],
      ['Status', formatStatusLabel(a.phase || 'open')], win && ['Winner', win],
      ['Privacy', privLbl], ['Voters', votersStr],
    ].filter(Boolean);
    const votersFoot = renderPagedFoot(votersKey, visVoters.length, allVoters.length, 'voters');
    const purposeHtml = a.purpose ? subList('Purpose', renderTruncatedText(`${itemPrefix}purpose`, a.purpose, false)) : '';
    const tMap = Object.fromEntries((a.outcome?.tallies || []).map((t) => [t.option_id, t]));
    const allOpts = Array.isArray(a.options) ? a.options : [];
    const optsKey = `${itemPrefix}options`;
    const optsLim = getInspPageLimit(optsKey, INSPECTOR_PAGE_STEP);
    const visOpts = allOpts.slice(0, optsLim);
    const optHtml = subList('Options &amp; tally', visOpts.map((o) => {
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
    }).join('') + renderPagedFoot(optsKey, visOpts.length, allOpts.length, 'options'));
    const allBallots = Array.isArray(a.ballots) ? a.ballots : [];
    const balKey = `${itemPrefix}ballots`;
    const balLim = getInspPageLimit(balKey, INSPECTOR_PAGE_STEP);
    const visBallots = allBallots.slice(0, balLim);
    const balHtml = subList('Cast ballots', visBallots.map((bl, bIdx) => evRow(
      `@${esc(bl.voter)} ${bl.sealed ? pill('pill-sealed', 'Sealed ballot') : pill('pill-info', bl.option_id || '')}`,
      esc((bl.receipt_hash || '').slice(0, 10)), bl.rationale ? renderTruncatedText(`${itemPrefix}bal:${bIdx}`, bl.rationale, false) : '', 'muted-text mono'
    )).join('') + renderPagedFoot(balKey, visBallots.length, allBallots.length, 'ballots'));
    const allVetoes = Array.isArray(a.vetoes) ? a.vetoes : [];
    const vetoKey = `${itemPrefix}vetoes`;
    const vetoLim = getInspPageLimit(vetoKey, INSPECTOR_PAGE_STEP);
    const visVetoes = allVetoes.slice(0, vetoLim);
    const vetoHtml = subList('Vetoes', visVetoes.map((vt, vIdx) => evRow(
      `@${esc(vt.voter)} vetoed <strong>${esc(vt.option_id)}</strong>`,
      esc((vt.receipt_hash || '').slice(0, 10)), vt.reason ? renderTruncatedText(`${itemPrefix}veto:${vIdx}`, vt.reason, false) : '', 'muted-text mono'
    )).join('') + renderPagedFoot(vetoKey, visVetoes.length, allVetoes.length, 'vetoes'));
    const tampMsg = a.tampered_rationales > 0
      ? `${a.tampered_rationales} tampered rationale${a.tampered_rationales === 1 ? '' : 's'} discarded during post-tally check.` : '';
    const allRats = Array.isArray(a.released_rationales) ? a.released_rationales : [];
    const ratKey = `${itemPrefix}rationales`;
    const ratLim = getInspPageLimit(ratKey, INSPECTOR_PAGE_STEP);
    const visRats = allRats.slice(0, ratLim);
    const ratItems = [
      a.rationale_release_suppressed_reason ? tag('div', 'muted-text', esc(a.rationale_release_suppressed_reason)) : '',
      tampMsg ? tag('div', 'inline-banner err', tampMsg, 'style="margin:6px 0;"') : '',
      ...visRats.map((r, i) => evRow(
        r.author ? `@${esc(r.author)}` : `Voter #${i + 1}`, r.verified ? 'Hash verified' : 'Unverified',
        renderTruncatedText(`${itemPrefix}rat:${i}`, r.text || '', false), `pill ${r.verified ? 'pill-ok' : 'pill-err'}`
      )),
      renderPagedFoot(ratKey, visRats.length, allRats.length, 'rationales'),
    ].join('');
    const rulesStr = [
      `veto=${Boolean(a.allow_veto)}`, `proposals=${Boolean(a.allow_proposals)}`, isS && `proof_ok=${Boolean(a.sealed_proof_ok)}`,
    ].filter(Boolean).join(' · ');
    const loadingHint = accLoading ? '<div class="inspector-loading-hint" role="status">Loading full details...</div>' : '';
    const callout = b === 'failed' ? tag('div', 'inspector-callout',
      `<span>Accord ${esc(formatStatusLabel(a.phase).toLowerCase())}.</span>`
      + btnHtml('btn-secondary btn-sm', 'id="btn-sw-accord-diagnose"', 'Ask Antigravity to diagnose')) : '';
    body.innerHTML = callout + loadingHint + kvGrid(prim, '') + votersFoot + purposeHtml + optHtml + balHtml + vetoHtml + subList('Verified rationales', ratItems)
      + techDetails([['Gate ID', a.gate_id], ['Outcome hash', accordOutcomeHash(a) || '—'], ['Rules', rulesStr]]);
    body.onclick = (e) => {
      if (handleInspectorCommonClick(e)) return;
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
    clearInspectorDom();
    if (!v.selectedSwarmItem) return false;
    if (!C.fariSteps?.clearSelection()) {
      if (hasStore()) dispatch(N.actions.itemSelected(null));
      else C.S.selectedSwarmItem = null;
      ensureGraph().setSelectedKey(null);
    }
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

  function bindFacetControls(facetBar) {
    if (!facetBar || boundPanelEls.has(facetBar)) return;
    boundPanelEls.add(facetBar);
    facetBar.addEventListener?.('click', (e) => {
      const btn = e.target?.closest?.('[data-facet-expand]');
      if (!btn) return;
      const key = btn.dataset?.facetExpand || btn.getAttribute?.('data-facet-expand');
      if (!key) return;
      facetExpState.set(key, !facetExpState.get(key));
      renderSwarmBoard();
    });
  }

  function isBoardNearBottom(feed) {
    if (!feed) return true;
    const sh = Number(feed.scrollHeight) || 0;
    const ch = Number(feed.clientHeight) || 0;
    const st = Number(feed.scrollTop) || 0;
    if (sh <= 0) return false;
    return (sh - st - ch) < 48;
  }

  function setBoardAutoScroll(sid, near) {
    const v = view();
    const next = Boolean(near);
    if (next !== Boolean(v.boardAutoScroll)) {
      if (hasStore()) {
        if (sid) dispatch(N.actions.boardFilterChanged(sid, { autoScroll: next }));
      } else {
        C.S.boardAutoScroll = next;
      }
    }
    hide('btn-board-jump-latest', next);
  }

  function pinBoardToBottom(feed, bw, metrics = null) {
    if (!feed) return;
    const sh = metrics ? metrics.scrollHeight : (Number(feed.scrollHeight) || 0);
    const ch = metrics ? metrics.clientHeight : (Number(feed.clientHeight) || 0);
    const curTop = metrics ? metrics.scrollTop : (Number(feed.scrollTop) || 0);
    const targetTop = Math.max(0, sh - ch);
    if (Math.abs(curTop - targetTop) > 1) {
      if (bw) {
        bw.pinnedPending = true;
        bw.lastPinnedTop = targetTop;
      }
      feed.scrollTop = targetTop;
    }
    hide('btn-board-jump-latest');
  }

  function cancelPinBoardToBottom(feed) {
    if (!feed) return;
    const next = (boardPinTokens.get(feed) || 0) + 1;
    boardPinTokens.set(feed, next);
  }

  function schedulePinBoardToBottom(feed, bw, sid) {
    if (!feed) return;
    const token = (boardPinTokens.get(feed) || 0) + 1;
    boardPinTokens.set(feed, token);
    const run = () => {
      if (boardPinTokens.get(feed) !== token || feed.isConnected === false) return;
      const curV = view();
      if (curV.activeSwarm?.swarm_id !== sid || !curV.boardAutoScroll) return;
      pinBoardToBottom(feed, bw);
    };
    if (typeof requestAnimationFrame === 'function') requestAnimationFrame(run);
    else run();
  }

  function bindBoardWindowControls(winBar, btnAll) {
    if (!winBar) return;
    if (!qs('btn-board-load-older') && btnAll && btnAll.parentNode && typeof document?.createElement === 'function') {
      const loadBtn = document.createElement('button');
      loadBtn.id = 'btn-board-load-older';
      loadBtn.type = 'button';
      loadBtn.className = 'btn-link board-load-older-btn';
      loadBtn.textContent = 'Load older';
      btnAll.parentNode.insertBefore(loadBtn, btnAll);
    }
    if (boundPanelEls.has(winBar)) return;
    boundPanelEls.add(winBar);
    winBar.addEventListener?.('click', (e) => {
      const olderBtn = e.target?.closest?.('#btn-board-load-older');
      if (!olderBtn) return;
      const v = view();
      const sid = v.activeSwarm?.swarm_id;
      const feed = qs('board-feed');
      if (!sid || !feed) return;
      const bw = boardWinState.get(sid);
      if (bw) bw.pinnedPending = false;
      setBoardAutoScroll(sid, false);
      const curStart = bw?.lastStart ?? 0;
      const stepRows = Math.max(12, Math.floor((BOARD_WIN_CFG.defaultWindow || 48) * 0.75));
      const nextStart = Math.max(0, curStart - stepRows);
      feed.scrollTop = nextStart * BOARD_WIN_CFG.rowHeight;
      renderSwarmBoard();
    });
  }

  function bindBoardFeedControls(feed) {
    if (feed && !boundPanelEls.has(feed)) {
      boundPanelEls.add(feed);
      bindPassiveWindowScroll(feed, () => {
        const v = view();
        const sid = v.activeSwarm?.swarm_id;
        if (!sid) return;
        const bw = boardWinState.get(sid);
        const curTop = Number(feed.scrollTop) || 0;
        if (bw?.pinnedPending) {
          const isOwnPin = Math.abs(curTop - bw.lastPinnedTop) <= 2;
          bw.pinnedPending = false;
          if (isOwnPin) {
            if (!v.boardAutoScroll && isBoardNearBottom(feed)) setBoardAutoScroll(sid, true);
            return;
          }
        }
        const near = isBoardNearBottom(feed);
        if (!near) cancelPinBoardToBottom(feed);
        setBoardAutoScroll(sid, near);
        renderSwarmBoard();
      });
    }
    const jumpBtn = qs('btn-board-jump-latest');
    if (jumpBtn && !boundPanelEls.has(jumpBtn)) {
      boundPanelEls.add(jumpBtn);
      jumpBtn.addEventListener?.('click', () => {
        const sid = view().activeSwarm?.swarm_id;
        if (!sid) return;
        const bw = boardWinState.get(sid);
        if (bw) bw.pinnedPending = false;
        setBoardAutoScroll(sid, true);
        renderSwarmBoard();
      });
    }
  }

  function renderFacetBar(box, slot, sig, items, cur, attr, allLbl, fmtItem, expKey) {
    const isExp = Boolean(expKey && facetExpState.get(expKey));
    const fullSig = `${sig}|${isExp ? 1 : 0}`;
    if (sameDomKey(box, slot, fullSig)) return;
    box.classList.toggle('hidden', !items.length);
    if (!items.length) {
      box.innerHTML = '';
      return;
    }
    let visItems = items;
    if (!isExp && items.length > FACET_CAP) {
      visItems = items.slice(0, FACET_CAP);
      if (cur && !visItems.includes(cur)) visItems = [...items.slice(0, FACET_CAP - 1), cur];
    }
    const remaining = Math.max(0, items.length - visItems.length);
    const moreBtn = items.length > FACET_CAP && expKey
      ? btnHtml('btn-link facet-more-btn', `data-facet-expand="${esc(expKey)}" aria-expanded="${isExp}"`,
          isExp ? 'Show fewer' : `+${remaining} more`)
      : '';
    box.innerHTML = [
      btnHtml(`facet-pill${!cur ? ' active' : ''}`, `${attr}="" aria-pressed="${!cur}"`, allLbl),
      ...visItems.map((val) => btnHtml(`facet-pill mono${cur === val ? ' active' : ''}`, `${attr}="${esc(val)}" aria-pressed="${cur === val}"`, fmtItem(val))),
      moreBtn,
    ].filter(Boolean).join('');
  }

  function getCachedBoardFacets(entries, boardChannel) {
    const len = entries.length;
    const firstSeq = len ? (entries[0]?.seq || 0) : 0;
    const lastSeq = len ? (entries[len - 1]?.seq || 0) : 0;
    let cached = boardFacetCache.get(entries);
    if (!cached || cached.len !== len || cached.firstSeq !== firstSeq || cached.lastSeq !== lastSeq) {
      const chanSet = new Set();
      const threadsAll = new Set();
      const threadsByChan = new Map();
      for (let i = 0; i < len; i += 1) {
        const e = entries[i];
        if (!e) continue;
        if (e.channel) chanSet.add(e.channel);
        if (e.thread_id) {
          threadsAll.add(e.thread_id);
          if (e.channel) {
            let s = threadsByChan.get(e.channel);
            if (!s) { s = new Set(); threadsByChan.set(e.channel, s); }
            s.add(e.thread_id);
          }
        }
      }
      const channels = Array.from(chanSet).sort();
      cached = {
        len, firstSeq, lastSeq, channels,
        chanKey: `${channels.length}:${channels[0] || ''}:${channels[channels.length - 1] || ''}`,
        threadsAll: Array.from(threadsAll).sort(),
        threadsByChan,
        threadArrCache: new Map(),
      };
      boardFacetCache.set(entries, cached);
    }
    const tcKey = boardChannel || '';
    let threads = cached.threadArrCache.get(tcKey);
    if (!threads) {
      threads = boardChannel ? Array.from(cached.threadsByChan.get(boardChannel) || []).sort() : cached.threadsAll;
      cached.threadArrCache.set(tcKey, threads);
    }
    const threadKey = `${threads.length}:${threads[0] || ''}:${threads[threads.length - 1] || ''}`;
    return { channels: cached.channels, chanKey: cached.chanKey, threads, threadKey, firstSeq, headSeq: lastSeq };
  }

  function renderSwarmBoard() {
    ensureUiState();
    const v = view();
    const [sw, feed] = [v.activeSwarm, qs('board-feed')];
    if (!sw || !feed || !isSubTabVisible('subtab-board')) return;
    // Batch DOM layout reads before any writes (facet bar, datalist, window bar, feed innerHTML).
    const feedScrollTop = Number(feed.scrollTop) || 0;
    const feedClientHeight = Number(feed.clientHeight) || 0;
    const feedScrollHeight = Number(feed.scrollHeight) || 0;
    const entries = v.boardEntries || [];
    const { channels, chanKey, threads, threadKey, firstSeq, headSeq } = getCachedBoardFacets(entries, v.boardChannel);
    const rawQ = (qs('board-filter-text')?.value ?? v.boardFilterText ?? '').trim().toLowerCase();
    const tokens = rawQ ? rawQ.split(/\s+/) : [];
    const memberMap = sw.members || {};
    let memberKeys;
    if (boardMemberKeysCache && boardMemberKeysCache.ref === memberMap && hasStore()) {
      memberKeys = boardMemberKeysCache.keys;
    } else {
      memberKeys = Object.keys(memberMap);
      boardMemberKeysCache = { ref: memberMap, keys: memberKeys };
    }
    const dlTok = tokens.find((tok) => tok.startsWith('@')) || '';
    const dlQuery = dlTok ? dlTok.slice(1) : rawQ;
    let authTok = '';
    let authMatch = '';
    for (const tok of tokens) {
      if (tok.startsWith('@') && tok.length > 1) {
        const bare = tok.slice(1);
        if (memberMap[bare]) { authTok = tok; authMatch = bare.toLowerCase(); break; }
        const found = memberKeys.find((m) => m.toLowerCase() === bare);
        if (found) { authTok = tok; authMatch = found.toLowerCase(); break; }
      }
    }
    const textMatch = tokens.filter((tok) => tok !== authTok).join(' ');
    const bwFilterKey = `${sw.swarm_id}|${v.boardKind}|${v.boardChannel}|${v.boardThread}|${rawQ}`;
    let bw = boardWinState.get(sw.swarm_id);
    if (!bw || bw.filterKey !== bwFilterKey) {
      bw = { filterKey: bwFilterKey, lastStart: 0, pinnedPending: false, lastPinnedTop: 0 };
      boardWinState.set(sw.swarm_id, bw);
    }
    let filtered;
    if (
      boardListCache
      && boardListCache.rawRef === entries && boardListCache.len === entries.length
      && boardListCache.firstSeq === firstSeq && boardListCache.headSeq === headSeq
      && boardListCache.kind === v.boardKind && boardListCache.channel === v.boardChannel
      && boardListCache.thread === v.boardThread && boardListCache.authMatch === authMatch
      && boardListCache.textMatch === textMatch
    ) {
      filtered = boardListCache.filtered;
    } else {
      filtered = (!authMatch && !textMatch && !v.boardChannel && !v.boardThread && v.boardKind !== 'commitment' && v.boardKind !== 'chat')
        ? entries
        : entries.filter((e) => {
          if ((v.boardKind === 'commitment' && e.kind !== 'commitment') || (v.boardKind === 'chat' && e.kind !== 'chat')) return false;
          if ((v.boardChannel && e.channel !== v.boardChannel) || (v.boardThread && e.thread_id !== v.boardThread)) return false;
          if (authMatch && String(e.author || '').toLowerCase() !== authMatch) return false;
          return !textMatch || `@${e.author} ${e.action || ''} ${e.channel || ''} ${e.thread_id || ''} `
            .concat(`${e.intent || ''} ${e.task_name || ''} ${e.accord_gate_id || ''} ${e.text || ''}`).toLowerCase().includes(textMatch);
        });
      boardListCache = {
        rawRef: entries, len: entries.length, firstSeq, headSeq,
        kind: v.boardKind, channel: v.boardChannel, thread: v.boardThread, authMatch, textMatch, filtered,
      };
    }
    const anchorBottom = Boolean(v.boardAutoScroll);
    const win = computePanelWindow(filtered.length, feedScrollTop, feedClientHeight, BOARD_WIN_CFG, anchorBottom);
    bw.lastStart = win.start;
    const [facetBar, chanBox, threadBox] = [qs('board-facet-bar'), qs('board-channel-pills'), qs('board-thread-pills')];
    if (facetBar && chanBox && threadBox) {
      bindFacetControls(facetBar);
      const wantHidden = !channels.length && !threads.length;
      if (facetBar.classList.contains('hidden') !== wantHidden) facetBar.classList.toggle('hidden', wantHidden);
      renderFacetBar(chanBox, 'chan', `${sw.swarm_id}|${v.boardChannel}|${chanKey}`,
        channels, v.boardChannel, 'data-filter-channel', 'All channels', (c) => `#${esc(c)}`, `${sw.swarm_id}|chan`);
      renderFacetBar(threadBox, 'thread', `${sw.swarm_id}|${v.boardChannel}|${v.boardThread}|${threadKey}`,
        threads, v.boardThread, 'data-filter-thread', 'All threads', (t) => `thread:${esc(trim(t, 16))}`, `${sw.swarm_id}|thread`);
    }
    const dlEl = qs('board-members-datalist');
    const dlSig = `${sw.swarm_id}|${memberKeys.length}|${dlQuery}`;
    if (dlEl && !sameDomKey(dlEl, 'dl', dlSig)) {
      const dlList = [];
      for (const name of memberKeys) {
        if (!dlQuery || name.toLowerCase().includes(dlQuery)) {
          const st = memberMap[name]?.state;
          const rank = st === 'working' ? 0 : name === 'coordinator' ? 1 : st === 'waiting' ? 2 : 3;
          dlList.push({ name, rank });
        }
      }
      dlList.sort((a, b) => (a.rank - b.rank) || a.name.localeCompare(b.name));
      dlEl.innerHTML = dlList.slice(0, DATALIST_CAP).map((item) => `<option value="@${esc(item.name)}">`).join('');
    }
    bindBoardFeedControls(feed);
    const [winBar, winInfo, btnAll] = [qs('board-window-bar'), qs('board-window-info'), qs('btn-board-show-all')];
    if (!filtered.length) {
      cancelPinBoardToBottom(feed);
      winBar?.classList.add('hidden');
      hide('btn-board-jump-latest');
      if (!sameDomKey(feed, 'board', `${bwFilterKey}|empty`)) {
        feed.innerHTML = emptyHint('No board entries match this filter.');
      }
      return;
    }
    const olderRem = win.start;
    if (winBar) {
      bindBoardWindowControls(winBar, btnAll);
      const winBarSig = `${filtered.length}|${win.virtualized ? 1 : 0}|${win.start}:${win.end}|${v.boardShowAll ? 1 : 0}`;
      if (!sameDomKey(winBar, 'bwin', winBarSig)) {
        winBar.classList.toggle('hidden', filtered.length <= BOARD_WIN_CFG.defaultWindow);
        const loadBtn = qs('btn-board-load-older');
        if (loadBtn) {
          loadBtn.classList.toggle('hidden', olderRem <= 0);
          const step = Math.min(BOARD_WIN_CFG.defaultWindow, olderRem);
          loadBtn.textContent = step > 0 ? `Load older (+${step})` : 'Load older';
        }
        if (winInfo) {
          winInfo.textContent = win.virtualized
            ? `Showing ${win.start + 1}–${win.end} of ${filtered.length} entries`
            : `Showing all ${filtered.length} entries`;
        }
        if (btnAll) btnAll.textContent = v.boardShowAll ? `Show latest ${BOARD_WIN_CFG.defaultWindow}` : `Show all ${filtered.length}`;
      }
    }
    const visFirstSeq = filtered[win.start]?.seq || 0;
    const visLastSeq = filtered[win.end - 1]?.seq || 0;
    const boardSig = `${bwFilterKey}|${firstSeq}:${headSeq}|${filtered.length}|${win.start}:${win.end}:${win.topPx}:${win.bottomPx}|${visFirstSeq}:${visLastSeq}`;
    if (sameDomKey(feed, 'board', boardSig)) {
      if (anchorBottom) pinBoardToBottom(feed, bw, { scrollHeight: feedScrollHeight, clientHeight: feedClientHeight, scrollTop: feedScrollTop });
      else cancelPinBoardToBottom(feed);
      return;
    }
    const visible = filtered.slice(win.start, win.end);
    feed.innerHTML = `${spacerHtml(win, 'top')}${visible.map(buildBoardEntryHtml).join('')}${spacerHtml(win, 'bottom')}`;
    if (anchorBottom) schedulePinBoardToBottom(feed, bw, sw.swarm_id);
    else cancelPinBoardToBottom(feed);
  }

  function bindMembersListControls(list) {
    if (!list || boundPanelEls.has(list)) return;
    boundPanelEls.add(list);
    list.addEventListener?.('click', (e) => {
      const replay = e.target?.closest?.('[data-pin-replay]');
      if (replay) return replayMemberPin(replay);
    });
    bindPassiveWindowScroll(list, () => renderSwarmMembers());
  }

  function renderSwarmMembers() {
    ensureUiState();
    const v = view();
    const [sw, list, activeEl] = [v.activeSwarm, qs('members-list'), document.activeElement];
    if (!sw || !list || (activeEl && list.contains(activeEl) && activeEl.tagName === 'SELECT') || !isSubTabVisible('subtab-members')) return;
    bindMembersListControls(list);
    // Read scroll geometry before any DOM writes (toolbar text/appendChild, scrollTop reset).
    const prevScrollTop = Number(list.scrollTop) || 0;
    const clientHeight = Number(list.clientHeight) || 0;
    const rawMembers = sw.members || {};
    const rawTasks = sw.tasks || {};
    const inStore = hasStore();
    let taskStatsHit = Boolean(membersTaskStatsCache && membersTaskStatsCache.tasksRef === rawTasks && inStore);
    if (!taskStatsHit) {
      const activeByA = {};
      const doneByA = {};
      const reviewsByW = {};
      for (const t of Object.values(rawTasks)) {
        if (t.assignee && (t.status === 'active' || t.status === 'reported')) activeByA[t.assignee] = t;
        if (t.assignee && t.status === 'accepted') doneByA[t.assignee] = (doneByA[t.assignee] || 0) + 1;
        for (const r of (t.reviews || [])) if (r?.witness) reviewsByW[r.witness] = (reviewsByW[r.witness] || 0) + 1;
      }
      membersTaskStatsCache = { tasksRef: rawTasks, activeByA, doneByA, reviewsByW };
    }
    const { activeByA, doneByA, reviewsByW } = membersTaskStatsCache;
    const [stF, q] = [v.memberStateFilter || 'all', (qs('mem-filter-text')?.value ?? v.memberFilterText ?? '').trim().toLowerCase()];
    let mc = membersListCache;
    let baseHit = Boolean(mc && mc.rawRef === rawMembers);
    if (baseHit && !inStore) {
      const keyLen = Object.keys(rawMembers).length;
      if (keyLen !== mc.allM.length) baseHit = false;
      else {
        for (let i = 0; i < mc.allM.length; i += 1) {
          const cm = mc.allM[i];
          if (rawMembers[cm.name] !== cm || cm.state !== mc.states[i]) { baseHit = false; break; }
        }
      }
    }
    let allM, workingCount, workerCount, verifierCount, states;
    if (baseHit) {
      ({ allM, workingCount, workerCount, verifierCount, states } = mc);
    } else {
      const rank = { working: 0, waiting: 1, killed: 2 };
      allM = Object.values(rawMembers).sort((a, b) => (a.name === 'coordinator' ? -1 : b.name === 'coordinator' ? 1
        : ((rank[a.state] ?? 1) - (rank[b.state] ?? 1)) || a.name.localeCompare(b.name)));
      workingCount = 0;
      workerCount = 0;
      verifierCount = 0;
      states = inStore ? null : new Array(allM.length);
      for (let i = 0; i < allM.length; i += 1) {
        const itemM = allM[i];
        if (itemM.state === 'working') workingCount += 1;
        if (itemM.role === 'verifier') verifierCount += 1;
        else if (itemM.name !== 'coordinator' && itemM.role !== 'coordinator') workerCount += 1;
        if (states) states[i] = itemM.state;
      }
    }
    const filterHit = Boolean(baseHit && mc.stF === stF && mc.q === q && (!q || (mc.tasksRef === rawTasks && inStore)));
    const filtered = filterHit
      ? mc.filtered
      : (stF !== 'working' && !q)
        ? allM
        : allM.filter((m) => (stF !== 'working' || m.state === 'working') && (!q
          || `@${m.name} ${m.role} ${m.model_label || ''} ${m.bucket_id || ''} ${m.original_model || ''} ${activeByA[m.name]?.name || ''} ${m.state || ''}`.toLowerCase().includes(q)));
    if (!filterHit) {
      membersListCache = {
        rawRef: rawMembers, tasksRef: rawTasks, stF, q,
        allM, workingCount, workerCount, verifierCount, states, filtered,
      };
      lastMemWin = null;
    }
    const mFilterKey = `${sw.swarm_id}|${stF}|${q}`;
    let mw = memWinState.get(sw.swarm_id);
    const resetScroll = !mw || mw.filterKey !== mFilterKey;
    if (resetScroll) {
      mw = { filterKey: mFilterKey };
      memWinState.set(sw.swarm_id, mw);
    }
    const effScrollTop = resetScroll ? 0 : prevScrollTop;
    const win = computePanelWindow(filtered.length, effScrollTop, clientHeight, MEM_WIN_CFG, false);
    if (resetScroll && prevScrollTop !== 0) list.scrollTop = 0;
    const toolbar = qs('members-toolbar');
    const tbKey = `${allM.length}:${workingCount}:${workerCount}:${verifierCount}:${stF}:${q}`;
    // A control may have remounted even if the toolbar itself is unchanged.
    N.fariControls?.setMemberCounts(allM.length, workingCount);
    if (!sameDomKey(toolbar || list, 'membar', tbKey)) {
      hide('members-toolbar', allM.length <= 4 && stF === 'all' && !q);
      if (toolbar && allM.length > 4 && typeof document?.createElement === 'function') {
        let roleEl = qs('members-role-summary');
        if (!roleEl) {
          roleEl = document.createElement('span');
          roleEl.id = 'members-role-summary';
          roleEl.className = 'muted-text tnum members-role-summary';
          toolbar.appendChild(roleEl);
        }
        roleEl.textContent = `${workerCount} worker${workerCount === 1 ? '' : 's'} · ${verifierCount} verifier${verifierCount === 1 ? '' : 's'}`;
      } else if (qs('members-role-summary')) {
        qs('members-role-summary').textContent = '';
      }
    }
    const iconPack = N.ui?.getModelIconPack?.() || 'elements';
    const remoteRun = isRemoteSwarm(sw);
    const remoteHost = swarmHostLabel(sw);
    if (
      inStore && filterHit && taskStatsHit && lastMemWin
      && lastMemWin.list === list && lastMemWin.sid === sw.swarm_id
      && lastMemWin.remoteRun === remoteRun && lastMemWin.remoteHost === remoteHost
      && lastMemWin.filterKey === mFilterKey && lastMemWin.total === filtered.length
      && lastMemWin.start === win.start && lastMemWin.end === win.end
      && lastMemWin.detailCacheRev === detailCacheRev && lastMemWin.iconPack === iconPack
      && lastMemWin.usage === v.swarmUsage && lastMemWin.models === v.models
      && lastMemWin.expanded === v.expandedMembers && lastMemWin.attention === sw.attention
      && domKeyCache?.get?.(list)?.members !== undefined
    ) return;
    const pendingSet = pendingMembersSet(sw);
    const visibleM = filtered.slice(win.start, win.end);
    const modelsArr = v.models || [];
    let mSig;
    if (membersModelsSigCache && membersModelsSigCache.ref === modelsArr && membersModelsSigCache.len === modelsArr.length) {
      mSig = membersModelsSigCache.sig;
    } else {
      mSig = modelsArr.map((x) => [x.model_enum || '', x.bucket_id || '', x.quota_known ? Math.round(x.quota_pct || 0) : '',
        x.frozen ? 1 : 0, x.verifier_reserve_active ? 1 : 0, x.disabled ? 1 : 0, x.congestion_stale ? '' : (x.congestion_bucket || '')].join(':')).join(';');
      membersModelsSigCache = { ref: modelsArr, len: modelsArr.length, sig: mSig };
    }
    const visSig = visibleM.map((m) => [m.name, m.state, m.model_enum || '', m.model_label || '', m.bucket_id || '',
      m.fallback_from_3p ? 1 : 0, m.original_model || '', m.horizontal_switches || 0, activeByA[m.name]?.name || '',
      pendingSet.has(m.name) ? 1 : 0, doneByA[m.name] || 0, reviewsByW[m.name] || 0].join(':')).join(',');
    const usageSig = usagePayloadSig(v.swarmUsage);
    const baseSig = `${sw.swarm_id}|${remoteRun ? 1 : 0}|${remoteHost}|${allM.length}:${workingCount}:${filtered.length}:${detailCacheRev}|${stF}|${q}|${iconPack}|${usageSig}|${mSig}|${sortedKeys(v.expandedMembers).join(',')}`;
    const sig = `${baseSig}|${win.start}:${win.end}:${win.topPx}:${win.bottomPx}|${visSig}`;
    lastMemWin = inStore ? {
      list, sid: sw.swarm_id, remoteRun, remoteHost, filterKey: mFilterKey, total: filtered.length,
      start: win.start, end: win.end, detailCacheRev, iconPack,
      usage: v.swarmUsage, models: v.models, expanded: v.expandedMembers, attention: sw.attention,
    } : null;
    if (sameDomKey(list, 'members', sig)) return;
    if (!filtered.length) {
      list.innerHTML = emptyHint('No members match this filter.');
      return;
    }
    const usageIdx = buildUsageIndex(v.swarmUsage);
    const renderMemberRow = (mRaw) => {
      const exp = hasFlag(v.expandedMembers, mRaw.name);
      const { member: m, loading: memLoading } = exp
        ? resolveMemberDetail(sw, mRaw)
        : { member: mRaw, loading: false };
      const [leased, isCoord, isAlive] = [activeByA[m.name], m.name === 'coordinator', m.state !== 'killed'];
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
        if (!remoteRun && !isCoord && isAlive && v.models.length) {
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
          m.transport === 'comlink' ? ['Comlink peer', m.comlink_peer || 'connected', true] : (remoteRun && ['Host', swarmHostLabel(sw) || 'remote', true]),
          (m.questions_answered || m.permissions_solved) && ['Zero-HITL', `${m.questions_answered || 0} Q&A · ${m.permissions_solved || 0} perms`, false],
          m.brief && ['Brief', trim(redactPaths(m.brief), 220), false],
          Array.isArray(m.subscriptions) && m.subscriptions.length && ['Subscriptions', m.subscriptions.slice(0, 12).join(', ') + (m.subscriptions.length > 12 ? ` (+${m.subscriptions.length - 12} more)` : ''), true],
        ].filter(Boolean);
        const loadingHint = memLoading ? '<div class="member-loading-hint" role="status">Loading full details...</div>' : '';
        const act = !remoteRun && !isCoord && isAlive
          ? tag('div', 'member-actions-row', `${modelCtrl}${btnHtml('btn-danger-soft btn-sm', `data-mem-kill="${esc(m.name)}"`, 'Remove member…')}`)
          : '';
        drawerHtml = tag('div', 'member-drawer', `${loadingHint}${act}${pinDecisionHtml(sw, m, memLoading)}${kvGrid(mr, '', 'margin-bottom:0;')}`);
      }
      const hopBtn = (!remoteRun && m.conversation_id)
        ? btnHtml('btn-secondary btn-sm member-hop-btn', `data-mem-open="${esc(m.conversation_id)}" aria-label="Open @${esc(m.name)} chat" `
            + `title="Open @${esc(m.name)} chat"`, 'Chat ↗') : '';
      return `<div class="member-item stripe-card ${stripeCls} state-${esc(m.state || 'waiting')}"><div class="member-summary">`
        + btnHtml('member-toggle', `data-mem-toggle="${esc(m.name)}" aria-expanded="${exp}"`,
            `${memberModelBadgeHtml(m)}<div class="member-summary-main"><div class="member-top-line">`
            + `<span class="member-name">@${esc(m.name)}</span>${statePill}${!isCoord && m.role !== 'verifier' ? `<span class="member-role">${esc(sentenceCase(m.role))}</span>` : ''}${fbBadge}</div>`
            + `${hMetricsHtml(metricItems)}</div>`)
        + `${hopBtn}</div>${drawerHtml}</div>`;
    };
    const rowsHtml = visibleM.map(renderMemberRow).join('');
    list.innerHTML = `${spacerHtml(win, 'top')}${rowsHtml}${spacerHtml(win, 'bottom')}`;
    N.gyro?.scan?.(list);
  }

  function clearElDom(id) {
    const el = qs(id);
    if (!el) return;
    domKeyCache?.delete(el);
    if (el.innerHTML) el.innerHTML = '';
  }

  function resetDetailWindows() {
    memWinState.clear();
    boardWinState.clear();
    proofWinState.clear();
    bbWinState.clear();
    facetExpState.clear();
    revExpState.clear();
    inspectorPageState.clear();
    textExpState.clear();
    bbFilesExpState.clear();
    bbEntryByKey.clear();
    proofRawCache.clear();
    proofRawCacheBytes = 0;
    membersListCache = null;
    membersTaskStatsCache = null;
    membersModelsSigCache = null;
    lastMemWin = null;
    boardListCache = null;
    boardMemberKeysCache = null;
    proofsListCache = null;
    bbListCache = null;
    lastBbWin = null;
    cancelPinBoardToBottom(qs('board-feed'));
    for (const id of [
      'members-list', 'board-feed', 'proofs-list', 'blackboard-list',
      'board-members-datalist', 'board-channel-pills', 'board-thread-pills',
    ]) clearElDom(id);
  }

  function onOverlayClosed(id) {
    if (!id || id === 'plan-detail') resetDetailWindows();
    if (!id || id === 'swarm-switcher-popover') C.clearSwarmSwitcherList?.();
    if (!id || id === 'swarm-details-drawer') C.clearSwarmDetailsDrawer?.();
    if (!id || id === 'swarm-peers-drawer') C.clearWorkspacePeersDrawerBody?.();
    if (!id || id === 'sw-tokens-popover') clearElDom('sw-tokens-popover');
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
          C.S.expandedMembers.delete(target);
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
    if (!sw || isRemoteSwarm(sw)) return null;
    const [btn, treeBtn, bar, txt] = [qs('btn-run-verify'), qs('btn-verify-tree'), qs('proofs-bar'), qs('proofs-summary-text')];
    if (hasStore()) dispatch(N.actions.proofsLoadingSet(sw.swarm_id, true));
    else C.S.proofLoading = true;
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
        Object.assign(C.S, { proofReport: rep, proofSwarmId: sw.swarm_id, proofHasRaw: includeRaw });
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
      else C.S.proofLoading = false;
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

  function proofRawKey(swarmId, idx, item) {
    return `${swarmId || ''}|${idx}|${item?.name || item?.id || ''}|${item?.head || ''}`;
  }

  function formatProofPreview(rawText) {
    const s = String(rawText || '');
    if (s.length <= PROOF_PREVIEW_MAX_CHARS) return s;
    return `${s.slice(0, PROOF_PREVIEW_MAX_CHARS)}\n… (truncated at 64 KiB for preview — use Copy JSON for full ${Math.round(s.length / 1024)} KiB payload)`;
  }

  function getProofRawCached(swarmId, idx, item) {
    const key = proofRawKey(swarmId, idx, item);
    const hit = proofRawCache.get(key);
    if (!hit) return '';
    proofRawCache.delete(key);
    proofRawCache.set(key, hit);
    return hit.text;
  }

  function putProofRawCached(key, text) {
    const prev = proofRawCache.get(key);
    if (prev) {
      proofRawCacheBytes = Math.max(0, proofRawCacheBytes - prev.bytes);
      proofRawCache.delete(key);
    }
    const str = String(text || '');
    const bytes = str.length;
    if (!str || bytes > PROOF_RAW_CACHE_MAX_BYTES) return;
    proofRawCache.set(key, { text: str, bytes });
    proofRawCacheBytes += bytes;
    while (proofRawCache.size > PROOF_RAW_CACHE_MAX || (proofRawCacheBytes > PROOF_RAW_CACHE_MAX_BYTES && proofRawCache.size > 0)) {
      const oldestKey = proofRawCache.keys().next().value;
      if (oldestKey === undefined) break;
      const old = proofRawCache.get(oldestKey);
      proofRawCacheBytes = Math.max(0, proofRawCacheBytes - (old?.bytes || 0));
      proofRawCache.delete(oldestKey);
    }
  }

  function scheduleClampProofPre(swarmId, idx, rawText) {
    if (!rawText || rawText.length <= PROOF_PREVIEW_MAX_CHARS) return;
    Promise.resolve().then(() => Promise.resolve().then(() => {
      if (swarmId && view().activeSwarm?.swarm_id !== swarmId) return;
      const pre = qs(`proof-json-${idx}`);
      if (pre && pre.textContent && pre.textContent.length > PROOF_PREVIEW_MAX_CHARS) {
        pre.textContent = formatProofPreview(rawText);
      }
    }));
  }

  async function ensureProofRawJson(idx, opts = {}) {
    const v = view();
    const sw = v.activeSwarm;
    if (!sw) return '';
    const swId = sw.swarm_id;
    const cur = v.proofReport?.items?.[idx];
    if (!cur) return '';
    if (cur.export_json) {
      if (opts?.forPreview) return formatProofPreview(cur.export_json);
      scheduleClampProofPre(swId, idx, cur.export_json);
      return cur.export_json;
    }
    const cached = getProofRawCached(swId, idx, cur);
    if (cached) {
      if (opts?.forPreview) return formatProofPreview(cached);
      scheduleClampProofPre(swId, idx, cached);
      return cached;
    }
    let rawText = '';
    if (typeof N.api?.getProofItemRaw === 'function') {
      const res = await N.api.getProofItemRaw(swId, idx, cur);
      rawText = typeof res === 'string'
        ? res
        : (res?.export_json || res?.item?.export_json || res?.items?.[0]?.export_json || '');
    } else {
      const res = await N.api.fetch(`/api/swarms/${encodeURIComponent(swId)}/verify`, {
        method: 'POST',
        priority: 'high',
        body: JSON.stringify({
          raw: true,
          recursive: false,
          item_index: idx,
          item_key: cur?.id || cur?.task_name || cur?.gate_id || cur?.name || '',
        }),
      });
      rawText = res?.export_json || res?.item?.export_json || res?.items?.[idx]?.export_json || res?.items?.[0]?.export_json || '';
    }
    if (rawText) putProofRawCached(proofRawKey(swId, idx, cur), rawText);
    if (opts?.forPreview) return formatProofPreview(rawText);
    scheduleClampProofPre(swId, idx, rawText);
    return rawText;
  }

  function bindProofsListControls(list) {
    if (!list || boundPanelEls.has(list)) return;
    boundPanelEls.add(list);
    bindPassiveWindowScroll(list, () => renderSwarmProofs());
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
    bindProofsListControls(list);
    const prevScrollTop = Number(list.scrollTop) || 0;
    const clientHeight = Number(list.clientHeight) || 0;
    const items = rep?.items || [];
    const pKey = `${sw?.swarm_id || ''}|${rep?.verified_at_utc || 'none'}`;
    const resetScroll = proofWinState.get(sw?.swarm_id) !== pKey;
    if (resetScroll) proofWinState.set(sw?.swarm_id, pKey);
    const win = computePanelWindow(items.length, resetScroll ? 0 : prevScrollTop, clientHeight, PROOF_WIN_CFG, false);
    if (resetScroll && prevScrollTop !== 0) list.scrollTop = 0;
    const remoteRun = isRemoteSwarm(sw);
    const sig = [
      sw?.swarm_id || '', remoteRun ? 1 : 0, (sw?.lineage?.child_swarm_ids || []).length, sw?.lineage?.depth || 0,
      v.proofLoading ? 1 : 0, v.proofError || '',
      rep?.verified_at_utc || 'none', rep?.passed ? 1 : 0, items.length,
      (rep?.child_rollups || []).length, sortedKeys(v.expandedProofs).join(','),
      win.start, win.end, win.topPx, win.bottomPx,
    ].join('|');
    if (sameDomKey(list, 'proofs', sig)) return;
    hide('btn-run-verify', remoteRun);
    hide('btn-verify-tree', remoteRun || !(sw && ((sw.lineage?.child_swarm_ids || []).length > 0 || (sw.lineage?.depth || 0) > 0)));
    if (!rep) {
      bar.className = v.proofError ? 'proofs-bar err' : 'proofs-bar';
      txt.textContent = v.proofError ? `Verification failed: ${v.proofError}`
        : (remoteRun
          ? `Proof verification runs on ${swarmHostLabel(sw) || 'the origin machine'}.`
          : 'Checks signatures, artifact digests, CausalSoD, streaming reports, EpochChain, and Accord tally proofs from disk.');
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
    if (!proofsListCache || proofsListCache.rawRef !== items || proofsListCache.len !== items.length) {
      let verifiedCount = 0;
      let handoffCount = 0;
      let accordCount = 0;
      for (let i = 0; i < items.length; i += 1) {
        const it = items[i];
        if (it?.verified) verifiedCount += 1;
        if (!it?.kind || it.kind === 'task_handoff' || it.kind === 'streaming_work_report') handoffCount += 1;
        if (String(it?.kind || '').includes('accord')) accordCount += 1;
      }
      proofsListCache = { rawRef: items, len: items.length, verifiedCount, handoffCount, accordCount };
    }
    const { verifiedCount, handoffCount, accordCount } = proofsListCache;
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
    const visibleItems = items.slice(win.start, win.end);
    const rowsHtml = visibleItems.map((it, localIdx) => {
      const idx = win.start + localIdx;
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
      const errHtml = it.error ? tag('div', 'inline-banner err', esc(redactPaths(it.error, 2048)), 'style="margin-bottom:0;"') : '';
      const diagBtn = !ok ? btnHtml('btn-danger-soft btn-sm', `data-proof-diagnose="${idx}"`, 'Ask Antigravity to investigate') : '';
      const rawPayload = exp ? (it.export_json || getProofRawCached(sw.swarm_id, idx, it)) : '';
      const body = exp ? `<div class="proof-body">${errHtml}<div class="proof-body-actions"><span class="muted-text mono">`
        + `${esc(it.name)} · head ${esc(it.head || '—')}</span><div class="header-actions">${diagBtn}`
        + `${btnHtml('btn-secondary btn-sm', `data-copy-proof="${idx}"`, 'Copy JSON')}</div></div>`
        + `<pre class="output-pre" id="proof-json-${idx}">${rawPayload ? esc(formatProofPreview(rawPayload)) : 'Loading bundle JSON…'}</pre></div>` : '';
      const displayName = humanizeTaskTitle(it.name) || it.name;
      return tag('div', `proof-item stripe-card ${ok ? 'ok' : 'err'} ${stripeCls}`,
        btnHtml('proof-toggle', `data-proof-toggle="${idx}" aria-expanded="${exp}" title="${esc(it.name)}"`,
          `<div class="proof-head-main"><div class="proof-title-row"><span class="flat-row-title">${esc(displayName)}</span>`
          + `${statusBadge}</div>${hMetricsHtml(metrics)}</div>`
          + tag('span', 'muted-text proof-caret', exp ? '▾' : '▸')) + body);
    }).join('');
    const childHtml = (rep.children?.length && win.end >= items.length)
      ? `<div class="list-group-label" style="padding-left:8px;">Child Swarm Tree</div>${renderProofTreeChildren(rep.children)}`
      : '';
    list.innerHTML = `${spacerHtml(win, 'top')}${rowsHtml}${spacerHtml(win, 'bottom')}${childHtml}`;
  }

  function buildBlackboardBodyHtml(e, key) {
    const filesList = e.files || [];
    const fileCap = Math.max(BB_FILE_CHIP_CAP, Number(bbFilesExpState.get(key) || BB_FILE_CHIP_CAP));
    const shownChips = filesList.slice(0, fileCap);
    const remChips = Math.max(0, filesList.length - shownChips.length);
    const chipsHtml = shownChips.map((f) => pill('mono', f)).join('')
      + (remChips > 0 ? btnHtml('btn-link list-more-inline', `data-bb-files-more="${esc(key)}"`, `+${remChips} more`) : '');
    const files = filesList.length ? tag('div', 'path-chips', chipsHtml, 'style="margin-top:6px;"') : '';
    const metaParts = [
      `id=${esc(e.id)}`, e.supersedes_id && `supersedes=${esc(e.supersedes_id)}`,
      e.evidence_ref && `ref=${esc(e.evidence_ref)}`, `sha256=${esc((e.entry_sha256 || '').slice(0, 14))}`,
    ].filter(Boolean).join(' · ');
    return `<div class="bb-body"><pre class="output-pre" style="margin-top:0;">${esc(redactPaths(e.body || '', 65536))}</pre>${files}`
      + `<div class="board-meta-line mono" style="margin-top:6px;">${metaParts}</div></div>`;
  }

  function bindBlackboardListControls(list) {
    if (!list || boundPanelEls.has(list)) return;
    boundPanelEls.add(list);
    bindPassiveWindowScroll(list, () => renderSwarmBlackboard());
    list.addEventListener?.('toggle', (ev) => {
      const d = ev?.target?.closest?.('[data-bb-key]');
      if (!d) return;
      const key = d.dataset?.bbKey;
      if (!key) return;
      const existing = d.querySelector?.('.bb-body');
      if (d.open) {
        if (!existing) {
          const entry = bbEntryByKey.get(key);
          if (entry && typeof document?.createElement === 'function') {
            const tmp = document.createElement('div');
            tmp.innerHTML = buildBlackboardBodyHtml(entry, key);
            const bodyNode = tmp.firstElementChild;
            if (bodyNode) d.appendChild(bodyNode);
          }
        }
      } else if (existing) {
        existing.parentNode?.removeChild?.(existing);
      }
    }, true);
    list.addEventListener?.('click', (ev) => {
      const moreBtn = ev?.target?.closest?.('[data-bb-files-more]');
      if (!moreBtn) return;
      ev.stopPropagation?.();
      const key = moreBtn.dataset?.bbFilesMore;
      if (!key) return;
      const next = Math.max(BB_FILE_CHIP_CAP, Number(bbFilesExpState.get(key) || BB_FILE_CHIP_CAP)) + BB_FILE_CHIP_CAP;
      bbFilesExpState.set(key, next);
      const d = moreBtn.closest?.('[data-bb-key]');
      const entry = bbEntryByKey.get(key);
      if (d && entry && typeof document?.createElement === 'function') {
        const oldBody = d.querySelector?.('.bb-body');
        if (oldBody) oldBody.parentNode?.removeChild?.(oldBody);
        const tmp = document.createElement('div');
        tmp.innerHTML = buildBlackboardBodyHtml(entry, key);
        if (tmp.firstElementChild) d.appendChild(tmp.firstElementChild);
      } else {
        domKeyCache?.delete(list);
        renderSwarmBlackboard();
      }
    });
  }

  function renderSwarmBlackboard() {
    ensureUiState();
    const v = view();
    const [sw, list, ancBtn] = [v.activeSwarm, qs('blackboard-list'), qs('btn-bb-ancestors')];
    const canRender = Boolean(sw && list && isSubTabVisible('subtab-blackboard'));
    const prevScrollTop = canRender ? (Number(list.scrollTop) || 0) : 0;
    const clientHeight = canRender ? (Number(list.clientHeight) || 0) : 0;
    renderSubtabBadges();
    if (!canRender) return;
    bindBlackboardListControls(list);
    const isChild = (sw.lineage?.depth || 0) > 0;
    const ancOn = v.bbIncludeAncestors === null ? isChild : Boolean(v.bbIncludeAncestors);
    if (ancBtn && !sameDomKey(ancBtn, 'bbanc', `${isChild ? 1 : 0}:${ancOn ? 1 : 0}`)) {
      ancBtn.classList.toggle('hidden', !isChild);
      ancBtn.textContent = ancOn ? 'Ancestors: On' : 'Ancestors: Off';
      ancBtn.setAttribute('aria-pressed', String(ancOn));
    }
    const q = (qs('bb-filter-text')?.value ?? v.bbFilterText ?? '').trim().toLowerCase();
    const bbKind = v.bbKind || '';
    const bbEntries = v.bbEntries || [];
    const bbFirst = bbEntries.length ? `${bbEntries[0]?.id || ''}:${bbEntries[0]?.seq || 0}` : '';
    const bbLast = bbEntries.length ? `${bbEntries[bbEntries.length - 1]?.id || ''}:${bbEntries[bbEntries.length - 1]?.seq || 0}` : '';
    const bbCacheHit = Boolean(
      bbListCache && bbListCache.rawRef === bbEntries && bbListCache.len === bbEntries.length
      && bbListCache.firstKey === bbFirst && bbListCache.lastKey === bbLast
      && bbListCache.kind === bbKind && bbListCache.q === q
    );
    const filtered = bbCacheHit
      ? bbListCache.filtered
      : (!bbKind && !q)
        ? bbEntries
        : bbEntries.filter((e) => (!bbKind || e.kind === bbKind)
          && (!q || `${e.id} ${e.kind} ${e.domain} ${e.title} ${e.body} ${e.author} ${(e.files || []).join(' ')}`.toLowerCase().includes(q)));
    if (!bbCacheHit) {
      bbListCache = { rawRef: bbEntries, len: bbEntries.length, firstKey: bbFirst, lastKey: bbLast, kind: bbKind, q, filtered };
      lastBbWin = null;
    }
    const bbFKey = `${sw.swarm_id}|${ancOn ? 1 : 0}|${bbKind}|${q}`;
    const resetScroll = bbWinState.get(sw.swarm_id) !== bbFKey;
    if (resetScroll) bbWinState.set(sw.swarm_id, bbFKey);
    const win = computePanelWindow(filtered.length, resetScroll ? 0 : prevScrollTop, clientHeight, BB_WIN_CFG, false);
    if (resetScroll && prevScrollTop !== 0) list.scrollTop = 0;
    const expBb = v.expandedBlackboard;
    const inStore = hasStore();
    if (
      inStore && bbCacheHit && lastBbWin
      && lastBbWin.list === list && lastBbWin.fKey === bbFKey
      && lastBbWin.total === filtered.length && lastBbWin.start === win.start
      && lastBbWin.end === win.end && lastBbWin.expBb === expBb
      && domKeyCache?.get?.(list)?.blackboard !== undefined
    ) return;
    const visibleBb = filtered.slice(win.start, win.end);
    const sig = `${bbFKey}|${filtered.length}|${win.start}:${win.end}:${win.topPx}:${win.bottomPx}|${sortedKeys(expBb).join(',')}|`
      + visibleBb.map((e) => `${e.swarm_id}:${e.id}:${e.seq}:${e.status || ''}:${e.entry_sha256 || ''}`).join(';');
    lastBbWin = inStore ? { list, fKey: bbFKey, total: filtered.length, start: win.start, end: win.end, expBb } : null;
    if (sameDomKey(list, 'blackboard', sig)) return;
    bbEntryByKey.clear();
    if (!filtered.length) {
      list.innerHTML = emptyHint('No blackboard entries match this filter.');
      return;
    }
    const kindPill = { hazard: 'pill-warn', contract: 'pill-info', interface_reservation: 'pill-sealed', finding: 'pill-ok' };
    const rowsHtml = visibleBb.map((e) => {
      const key = `${e.swarm_id}:${e.id}`;
      bbEntryByKey.set(key, e);
      const isOpen = hasFlag(expBb, key);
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
      const bodyHtml = isOpen ? buildBlackboardBodyHtml(e, key) : '';
      return `<details class="bb-entry stripe-card ${stripeCls}" data-bb-key="${esc(key)}"${isOpen ? ' open' : ''}><summary class="bb-summary">`
        + `<div class="flat-row-main"><div class="bb-head-top"><div class="bb-title-row">${pill(kindPill[e.kind] || '', sentenceCase(e.kind))}`
        + `<span class="flat-row-title">${esc(e.title)}</span></div><div class="bb-head-right"><span class="muted-text tnum">@${esc(e.author)}</span>`
        + `${st !== 'open' ? pill(sPill, formatStatusLabel(st)) : ''}</div></div>`
        + `${hMetricsHtml(metricItems)}</div></summary>${bodyHtml}</details>`;
    }).join('');
    list.innerHTML = `${spacerHtml(win, 'top')}${rowsHtml}${spacerHtml(win, 'bottom')}`;
  }


  Object.assign(C, {
    renderSwarmDetailInspector, closeSwarmInspector, renderSwarmBoard, renderSwarmMembers, resetDetailWindows, onOverlayClosed, handleModelChange, confirmWithEscalation, promptKillMember, runOfflineVerify, ensureProofRawJson, formatProofPreview, renderSwarmProofs, renderSwarmBlackboard,
  });
  if (N.swarm) {
    Object.assign(N.swarm, {
      renderDetailInspector: renderSwarmDetailInspector,
      closeInspector: closeSwarmInspector,
      renderMembers: renderSwarmMembers,
      runVerify: runOfflineVerify,
      resetDetailWindows,
      onOverlayClosed,
      ensureProofRawJson,
      formatProofPreview,
    });
  }
  N._panelsLoaded = true;
})(window);
