(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  // Only permission requests and questions surface as UI blockers; autonomous
  // notices (deadlocked accords, exhausted rework) stay with the coordinator.
  const isActionableAttn = (a) => (N.fmt?.isActionableAttention ? N.fmt.isActionableAttention(a)
    : Boolean(a && a.pending && (a.kind === 'pending_permission'
      || (String(a.kind || '').includes('question') && a.kind !== 'question_answered'))));
  const { qs, trim, esc, formatStatusLabel, elapsedBetween, formatTokens, shortModelLabel, resolveModelMeta, isArtworkIconKey, resolveModelBadge, providerChitSvg, hasKnownQuota, shortWorkspaceName, hasBlockingDissent, accordBucket, glyphIdForBucket, toneForBucket, pillClassForBucket, glyphHtml, compactModelTag: fmtCompactModelTag, redactPaths } = N.fmt;
  const { tag, pill, hide, emptyHint, flatRow, syncElapsed, bindActivatedRows } = N.dom || {};
  const C = N._swarmInternals;
  const { isRemoteSwarm, swarmHostLabel, WS_GRAPH_DEBOUNCE_MS, childFetchInFlight, renderedBranchExpanded, isGhostStatus, isGhostOrRecoveredTask, collectActionableAttention, hasStore, storeState, dispatch, isStoreSubscribed, hasFlag, getEntry, sameDomKey, domKeyCache, usagePayloadSig, ensureUiState, view, toggleSet, handoff, isSubTabVisible, accordVoterCount, accordWinner, isSealedAccordPrivacy, normalizeWsKey, computeSwarmLineage, taskUpstreamDeps, selectSwarm, ensureGraph, effectiveTaskBucket, describeTaskLineage, computeEffectiveProgress, taskGlyphHtml, taskPillClass, pendingMembersSet, findTreeNode, resolveRootOrigin, syncGoalCaption } = C;
  let wsGraphReqSeq = 0;
  let wsGraphTimer = null;

  const STEP_BAR_CAP = 64;
  const LIST_VIEW_CAP = 100;
  const LIST_VIEW_STEP = 100;
  const CHILD_CACHE_FALLBACK_MAX = 16;
  const MEMBER_GYRO_BADGE_CAP = 24;
  const STEP_PRIORITY = ['failed', 'blocked', 'running', 'waiting', 'pending', 'ok'];
  const STEP_STYLES = new Set(['breakout', 'studio', 'pulse', 'equalizer', 'hatch', 'charge']);
  const STEP_EQ_PEAKS = [0.57, 0.98, 0.74, 0.48, 0.86, 0.98, 0.61, 0.85, 0.36, 0.81, 0.55, 0.97, 0.46];
  const STEP_TONE_CLASSES = ['is-ok', 'is-work', 'is-recover', 'is-recovering', 'is-review', 'is-input', 'is-needs_input', 'is-hold', 'is-waiting_hold', 'is-issue', 'is-blocked', 'is-failed', 'is-skipped', 'is-cancelled', 'is-superseded', 'is-wait'];
  const SWARM_PHASE_CACHE_MAX = 64;
  const swarmsByIdCache = new WeakMap();
  const usageIndexCache = new WeakMap();
  const filteredItemsCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const childCacheSigWeak = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const listViewLimitState = new Map();
  const swarmPhaseById = new Map();
  const sweptSwarmIds = new Set();
  const boundListViewEls = typeof WeakSet !== 'undefined' ? new WeakSet() : null;
  let modelTelCache = { modelsRef: null, len: -1, pack: '', map: new Map() };
  let modelsSigCache = { ref: null, len: -1, sig: '' };
  let graphModelCache = null;
  let wsGraphChunkLoading = false;
  let lastOverviewViewKind = '';
  let activeSweepSwarmId = '';
  let activeSweepTimer = 0;
  let stepReconnectBaselinePending = false;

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
    if (!member || typeof member !== 'object') return { modelDisplay: '', modelBadge: null, modelTag: '', quotaText: '' };
    const mArr = Array.isArray(models) ? models : null;
    const mLen = mArr ? mArr.length : 0;
    const pack = N.ui?.getModelIconPack?.() || 'physics';
    if (modelTelCache.modelsRef !== mArr || modelTelCache.len !== mLen || modelTelCache.pack !== pack) {
      modelTelCache = { modelsRef: mArr, len: mLen, pack, map: new Map() };
    }
    const key = `${member.model_enum || ''}|${member.model_label || ''}|${member.bucket_id || ''}|${member.provider_family || ''}|${member.model_family || ''}|${member.model_requested || ''}|${member.resolved_model || ''}|${member.agent || ''}`;
    let hit = modelTelCache.map.get(key);
    if (!hit) {
      const modelDisplay = resolveMemberModelDisplay(member);
      const modelBadge = resolveModelBadge(member, models);
      const modelTag = modelBadge?.text || fmtCompactModelTag(modelDisplay || member, models);
      const meta = resolveModelMeta(models, member.model_enum, member.model_label, member.bucket_id);
      const quotaText = (meta && typeof hasKnownQuota === 'function' && hasKnownQuota(meta) && meta.quota_pct !== undefined && meta.quota_pct !== null)
        ? `${Math.max(0, Math.min(100, Math.round(Number(meta.quota_pct))))}% left` : '';
      hit = { modelDisplay, modelBadge, modelTag, quotaText };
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
      const revVerdicts = revLen ? t.reviews.map((r) => `${r?.generation ?? ''}:${r?.verdict || ''}:${r?.dissent ? 1 : 0}`).join(',') : '';
      const cids = Array.isArray(t.child_swarm_ids) ? t.child_swarm_ids.join(',') : '';
      const line = `${t.name}|${t.status || ''}|${t.assignee || ''}|${t.generation || 1}|${revLen}|${revVerdicts}|${hasBlockingDissent(t) ? 1 : 0}|${t.delegated_child_swarm_id || ''}|${cids}|${(t.purpose || '').length}|${t.superseded_by?.length || 0}|${t.superseded_from || ''}|${t.bypassed_by_task || ''}|${t.bypassed_by_gate || ''}|${readySet?.has(t.name) ? 1 : 0}|${t.claimed_at || ''}|${t.completed_at || ''}|${t.last_step_summary || ''}|${t.resolution_reason || ''}|${t.hold_reason || ''}|${t.detail_omitted ? 1 : 0}|${am?.state || ''}|${am?.model_enum || ''}|${am?.model_label || ''}|${am?.bucket_id || ''}|${am?.provider_family || ''}|${am?.model_family || ''}|${am?.last_step_summary || ''}|${am?.transport || ''}|${am?.comlink_peer || ''}`;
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
    ok: 'var(--stripe-ok)', active: 'var(--stripe-active)', info: 'var(--info-fg)',
    review: 'var(--review-fg)', input: 'var(--input-fg)', recover: 'var(--recover-fg)',
    warn: 'var(--stripe-warn)', err: 'var(--stripe-err)', muted: 'var(--ink-muted)',
  };
  function swarmProgressRingHtml(pct, size = 26, tone = 'ok', titleOverride = '') {
    const clamped = Math.max(0, Math.min(100, Number(pct) || 0));
    const strokeColor = RING_TONE_COLORS[tone] || RING_TONE_COLORS.ok;
    const c = size / 2, sw = size <= 20 ? 2.2 : 2.6, r = c - sw - 0.8, circ = 2 * Math.PI * r, off = circ * (1 - clamped / 100);
    return `<span class="swarm-progress-ring" title="${esc(titleOverride || 'Swarm progress')}"><svg width="${size}" height="${size}" viewBox="0 0 ${size} ${size}" aria-hidden="true">`
      + `<circle cx="${c}" cy="${c}" r="${r}" fill="none" stroke="color-mix(in srgb, var(--ink-fg) 16%, transparent)" stroke-width="${sw}"></circle>`
      + `<circle cx="${c}" cy="${c}" r="${r}" fill="none" stroke="${strokeColor}" stroke-width="${sw}" stroke-linecap="round"`
      + ` stroke-dasharray="${circ.toFixed(1)}" stroke-dashoffset="${off.toFixed(1)}" transform="rotate(-90 ${c} ${c})"></circle></svg></span>`;
  }

  function stripeClassForBucket(b, opts = {}) {
    if (opts.sealed && (b === 'waiting' || b === 'ok' || b === 'running')) return 'stripe-sealed';
    if (b === 'ok') return 'stripe-ok';
    if (b === 'running') return 'stripe-active';
    if (b === 'review') return 'stripe-review';
    if (b === 'waiting') return 'stripe-waiting';
    if (b === 'waiting_hold' || b === 'hold') return 'stripe-hold';
    if (b === 'needs_input' || b === 'input') return 'stripe-input';
    if (b === 'recovering' || b === 'recover') return 'stripe-recover';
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
    const pack = badge.pack || 'physics';
    const tone = badge.tone || '3p';
    const tip = badge.fullLabel ? `Model: ${badge.fullLabel}` : String(badge.text || '');
    const rowIndex = Number.isFinite(opts?.index) ? opts.index : -1;
    const gyroCap = Number.isFinite(opts?.gyroCap) ? opts.gyroCap : MEMBER_GYRO_BADGE_CAP;
    const allowCanvas = opts?.allowCanvas !== false && (rowIndex < 0 || rowIndex < gyroCap);
    const chitHtml = (pack !== 'text' && badge.provider && typeof providerChitSvg === 'function')
      ? `<span class="provider-chit" data-provider="${esc(badge.provider)}" aria-hidden="true">${providerChitSvg(badge.provider, 9)}</span>` : '';
    if (pack === 'physics' && badge.kind !== 'pill' && badge.key && allowCanvas) {
      const gyroKey = N.fmt?.resolveGyroKey ? N.fmt.resolveGyroKey(badge) : ((badge.key === 'flash-next' && tone === 'lite') ? 'flash-lite' : badge.key);
      const seed = String(member?.name || member?.conversation_id || '').trim();
      return `<span class="el-badge is-gyro" data-model-tone="${esc(tone)}"${badge.provider ? ` data-provider="${esc(badge.provider)}"` : ''} title="${esc(tip)}" aria-hidden="true">`
        + `<canvas class="gyro-atom-canvas" data-gyro-el="${esc(gyroKey)}" data-gyro-size="24"${seed ? ` data-gyro-seed="${esc(seed)}"` : ''} width="0" height="0"></canvas>${chitHtml}</span>`;
    }
    const isArtworkSym = badge.symbol === 'Oc' || badge.symbol === 'La';
    const sym = (pack === 'text' || !badge.symbol || isArtworkSym)
      ? trim(badge.text || shortModelLabel(badge.fullLabel) || '3P', isArtworkSym ? 7 : 4)
      : badge.symbol;
    const cls = (pack === 'text' || sym.length > 2) ? 'el-badge is-text' : 'el-badge';
    return `<span class="${cls}" data-model-tone="${esc(tone)}"${badge.provider ? ` data-provider="${esc(badge.provider)}"` : ''} title="${esc(tip)}" aria-hidden="true">${esc(sym)}${chitHtml}</span>`;
  }

  function stepSegClassForBucket(b) {
    if (b === 'ok') return 'is-ok';
    if (b === 'running' || b === 'waiting') return 'is-work';
    if (b === 'blocked') return 'is-issue';
    if (b === 'failed') return 'is-failed';
    if (b === 'skipped' || b === 'cancelled' || b === 'superseded' || b === 'bypassed') return 'is-skipped';
    return 'is-wait';
  }

  function normalizeStepStyle(raw) {
    const s = String(raw || '').trim().toLowerCase();
    return STEP_STYLES.has(s) ? s : 'breakout';
  }

  function stepCapacityForCount(count) {
    const n = Math.max(0, Number(count) || 0);
    return n > 48 ? 3 : n > 22 ? 5 : n > 10 ? 8 : n > 3 ? 13 : 23;
  }

  function stepToneKeyFromClass(stCls) {
    const s = String(stCls || '');
    if (s === 'is-work' || s === 'running' || s === 'waiting') return 'work';
    if (s === 'is-recover' || s === 'is-recovering' || s === 'recovering' || s === 'recover') return 'recover';
    if (s === 'is-ok' || s === 'ok') return 'ok';
    if (s === 'is-review' || s === 'review') return 'review';
    if (s === 'is-input' || s === 'is-needs_input' || s === 'needs_input' || s === 'input') return 'input';
    if (s === 'is-hold' || s === 'is-waiting_hold' || s === 'waiting_hold' || s === 'hold') return 'hold';
    if (s === 'is-issue' || s === 'is-blocked' || s === 'blocked') return 'issue';
    if (s === 'is-failed' || s === 'failed') return 'failed';
    if (s === 'is-skipped' || s === 'is-cancelled' || s === 'is-superseded' || s === 'skipped' || s === 'cancelled' || s === 'superseded' || s === 'bypassed') return 'skipped';
    return 'wait';
  }

  function stepSegDecorationSpec(stCls, style, idx, count = 1) {
    const st = normalizeStepStyle(style);
    const tone = stepToneKeyFromClass(stCls);
    const live = tone === 'work' || tone === 'recover';
    const cap = stepCapacityForCount(count);
    const phase = `${-(idx * 173)}ms`;
    let html = '';
    if (st === 'equalizer') {
      const bars = [];
      for (let i = 0; i < cap; i += 1) {
        const k = (i * 7 + idx * 11) % 23;
        const peak = STEP_EQ_PEAKS[k % STEP_EQ_PEAKS.length];
        const h = live ? peak : tone === 'ok' ? 0.68 : tone === 'wait' ? 0.16 : tone === 'review' ? (i % 2 ? 0.43 : 0.78) : 0.84;
        const period = 440 + ((k * 89) % 630);
        const offset = -(k * 191);
        bars.push(`<span class="ps-eq-bar" style="--ps-high:${h};--ps-period:${period}ms;--ps-offset:${offset}ms;"></span>`);
      }
      html = bars.join('');
    } else if (st === 'charge') {
      const num = Math.min(9, cap);
      const cells = [];
      for (let i = 0; i < num; i += 1) {
        const delay = Math.round(-735 + 720 * (i + 1) / num);
        const lit = !live || i < num * 0.62 ? 1 : 0.2;
        cells.push(`<span class="ps-cell" style="--ps-delay:${delay}ms;--ps-lit:${lit};"></span>`);
      }
      html = cells.join('');
    } else if (st === 'pulse') {
      html = '<svg class="ps-heartbeat" viewBox="0 0 100 18" preserveAspectRatio="none"><path d="M0 10H29L34 6L39 12L45 1L52 17L59 6L64 10H100" vector-effect="non-scaling-stroke"/></svg>';
    } else if (st === 'hatch') {
      html = '<span class="ps-stripes"></span>';
    } else if (st === 'studio') {
      html = '<span class="ps-wave"></span>';
    } else if (live) {
      html = '<span class="ps-ball"></span>';
    }
    const eqStamp = st === 'equalizer' ? `|${idx}` : '';
    return { style: st, tone, cap, phase, html, stamp: `${st}|${tone}|${cap}${eqStamp}` };
  }

  function stepSegHtml(tagName, cls, extraAttrs, stCls, style, idx, count = 1) {
    const { phase, html, stamp } = stepSegDecorationSpec(stCls, style, idx, count);
    const tail = extraAttrs ? ` ${extraAttrs}` : '';
    return `<${tagName} class="${cls}" style="--ps-phase:${phase};" data-ps-decorated="${esc(stamp)}"${tail}>${html}</${tagName}>`;
  }

  function setSegPhaseVar(seg, phase) {
    if (!seg) return;
    if (seg.style && typeof seg.style.setProperty === 'function') {
      if (seg.style.getPropertyValue('--ps-phase') !== phase) {
        seg.style.setProperty('--ps-phase', phase);
      }
      return;
    }
    if (seg.style) seg.style['--ps-phase'] = phase;
  }

  function decorateStepSegment(seg, style, stCls, idx, count = 1) {
    const spec = stepSegDecorationSpec(stCls, style, idx, count);
    if (!seg) return spec;
    setSegPhaseVar(seg, spec.phase);
    const prevStamp = seg.getAttribute?.('data-ps-decorated') || seg.dataset?.psDecorated || '';
    if (prevStamp === spec.stamp && (!spec.html || (seg.children && seg.children.length > 0))) {
      return spec;
    }
    if (typeof seg.setAttribute === 'function') seg.setAttribute('data-ps-decorated', spec.stamp);
    else if (seg.dataset) seg.dataset.psDecorated = spec.stamp;
    seg.innerHTML = spec.html;
    return spec;
  }

  const stepSegIndexByTask = new Map();
  let stepSegTaskByIndex = [];

  function stepBarInnerEl(hostEl) {
    if (!hostEl) return null;
    if (hostEl.classList?.contains?.('board-step-bar')) return hostEl;
    return hostEl.querySelector?.('.board-step-bar')
      || Array.from(hostEl.children || []).find((c) => c.classList?.contains?.('board-step-bar'))
      || null;
  }

  function stepBarSegEls(barEl) {
    return barEl ? Array.from(barEl.children || []).filter((c) => c.classList?.contains?.('board-step-seg')) : [];
  }

  function clearStepMarks(hostEl) {
    const barEl = stepBarInnerEl(hostEl || qs('sw-step-bar'));
    if (!barEl) return;
    const prev = Array.from(barEl.children || []).filter((c) => c.classList?.contains?.('step-mark'));
    for (let i = 0; i < prev.length; i += 1) {
      if (typeof prev[i].remove === 'function') prev[i].remove();
      else prev[i].parentNode?.removeChild?.(prev[i]);
    }
  }

  function findStepSegmentForTask(hostEl, taskName) {
    if (!hostEl || !taskName) return null;
    if (C.fariSteps?.mounted?.()) {
      return C.fariSteps.segmentFor?.(taskName) || null;
    }
    const segs = stepBarSegEls(stepBarInnerEl(hostEl));
    const direct = segs.find((s) => (s.dataset?.stepTask || s.getAttribute?.('data-step-task') || '') === taskName);
    if (direct) return direct;
    const idx = stepSegIndexByTask.get(taskName);
    return (typeof idx === 'number' && idx >= 0 && idx < segs.length) ? segs[idx] : null;
  }

  function resolveTaskFromStepSegment(segEl) {
    if (!segEl) return '';
    if (C.fariSteps?.mounted?.()) {
      return C.fariSteps.taskForSegment?.(segEl) || '';
    }
    const direct = segEl.dataset?.stepTask || segEl.getAttribute?.('data-step-task') || '';
    if (direct) return direct;
    const idx = stepBarSegEls(segEl.parentNode).indexOf(segEl);
    return (idx >= 0 && idx < stepSegTaskByIndex.length) ? (stepSegTaskByIndex[idx] || '') : '';
  }

  function markStepSegment(taskName) {
    const host = qs('sw-step-bar');
    if (!host) return;
    const barEl = stepBarInnerEl(host);
    if (!barEl) return;
    clearStepMarks(host);
    if (!taskName) return;
    const seg = findStepSegmentForTask(host, taskName);
    if (!seg) return;
    const mark = document.createElement('span');
    mark.className = 'step-mark';
    mark.setAttribute('aria-hidden', 'true');
    const bw = Number(barEl.clientWidth) || Number(barEl.scrollWidth) || 0;
    const sw = Number(seg.offsetWidth) || 0;
    const sl = Number(seg.offsetLeft) || 0;
    if (bw > 0 && sw > 0) {
      mark.style.left = `${((sl / bw) * 100).toFixed(4)}%`;
      mark.style.width = `${((sw / bw) * 100).toFixed(4)}%`;
    } else {
      const segs = stepBarSegEls(barEl);
      const idx = segs.indexOf(seg);
      const n = Math.max(1, segs.length);
      mark.style.left = `${((Math.max(0, idx) / n) * 100).toFixed(4)}%`;
      mark.style.width = `${(100 / n).toFixed(4)}%`;
    }
    barEl.appendChild(mark);
  }

  function stepToneFromElement(el) {
    for (let i = 0; i < STEP_TONE_CLASSES.length; i += 1) {
      if (el.classList?.contains?.(STEP_TONE_CLASSES[i])) return STEP_TONE_CLASSES[i];
    }
    const raw = String(el.className || '');
    return STEP_TONE_CLASSES.find((c) => raw.includes(c)) || 'is-wait';
  }

  function stepStyleFromBar(barEl, styleHint = '') {
    const dStyle = barEl?.dataset?.progressStyle || barEl?.getAttribute?.('data-progress-style');
    if (dStyle) return normalizeStepStyle(dStyle);
    const cls = String(barEl?.className || '');
    for (const s of STEP_STYLES) {
      if (cls.includes(`style-${s}`)) return s;
    }
    return normalizeStepStyle(styleHint || N.ui?.getProgressStyle?.() || 'breakout');
  }

  function decorateStepBar(hostEl, styleHint = '') {
    if (!hostEl) return;
    const barEl = hostEl.classList?.contains?.('board-step-bar')
      ? hostEl
      : (hostEl.querySelector?.('.board-step-bar')
        || Array.from(hostEl.children || []).find((c) => c.classList?.contains?.('board-step-bar')));
    if (!barEl) return;
    const style = stepStyleFromBar(barEl, styleHint);
    const segs = Array.from(barEl.children || []).filter((c) => c.classList?.contains?.('board-step-seg'));
    barEl.classList?.toggle?.('crowded', segs.length > 24);
    for (let i = 0; i < segs.length; i += 1) {
      decorateStepSegment(segs[i], style, stepToneFromElement(segs[i]), i, segs.length);
    }
  }

  function isStepMotionDisabled() {
    const docEl = typeof document !== 'undefined' ? document.documentElement : null;
    if (docEl?.getAttribute?.('data-ui-paused') === '1'
      || docEl?.getAttribute?.('data-host-occluded') === '1'
      || docEl?.getAttribute?.('data-low-power') === '1') return true;
    return typeof root.matchMedia === 'function'
      && Boolean(root.matchMedia('(prefers-reduced-motion: reduce)')?.matches);
  }

  function stepSwarmPhase(sw, prog) {
    if (!sw) return '';
    const st = String(sw.status || '').toLowerCase();
    if (st === 'cancelled' || st === 'pruned') return 'cancelled';
    const hasIssues = (prog?.failed || 0) > 0 || (prog?.blocked || 0) > 0;
    const isComplete = !hasIssues && (st === 'completed' || (prog?.effectiveTotal > 0 && prog.accepted >= prog.effectiveTotal));
    return isComplete ? 'complete' : 'active';
  }

  function clearStepSweepTimer() {
    if (activeSweepTimer && typeof root.clearTimeout === 'function') root.clearTimeout(activeSweepTimer);
    activeSweepTimer = 0;
  }

  function lruSetSwarmPhase(sid, phase) {
    if (!sid) return;
    if (swarmPhaseById.has(sid)) swarmPhaseById.delete(sid);
    else if (swarmPhaseById.size >= SWARM_PHASE_CACHE_MAX) {
      swarmPhaseById.delete(swarmPhaseById.keys().next().value);
    }
    swarmPhaseById.set(sid, phase);
  }

  function syncStepBarSweep(bar, sw, prog, style = '') {
    const sid = sw?.swarm_id || '';
    const healthObj = hasStore() ? storeState()?.health : N.state?.health;
    if (Number(healthObj?.consecutiveErrors || 0) > 0) stepReconnectBaselinePending = true;
    if (!sid || !bar) {
      if (activeSweepSwarmId) {
        activeSweepSwarmId = '';
        clearStepSweepTimer();
      }
      return false;
    }
    if (activeSweepSwarmId && activeSweepSwarmId !== sid) {
      activeSweepSwarmId = '';
      clearStepSweepTimer();
      bar.classList?.remove?.('is-sweeping');
    } else if (activeSweepSwarmId === sid && !bar.classList?.contains?.('is-sweeping')) {
      activeSweepSwarmId = '';
      clearStepSweepTimer();
    } else if (activeSweepSwarmId === sid && style && bar.dataset?.psSweepStyle && bar.dataset.psSweepStyle !== style) {
      activeSweepSwarmId = '';
      clearStepSweepTimer();
      bar.classList?.remove?.('is-sweeping');
    }
    const nextPhase = stepSwarmPhase(sw, prog);
    const prevPhase = swarmPhaseById.get(sid);
    const baselineOnly = stepReconnectBaselinePending;
    if (baselineOnly && Number(healthObj?.consecutiveErrors || 0) === 0) {
      stepReconnectBaselinePending = false;
    }
    lruSetSwarmPhase(sid, nextPhase);
    const sweptAttr = bar.getAttribute?.('data-swept-swarm') || bar.dataset?.sweptSwarm || '';
    const shouldSweep = !baselineOnly
      && prevPhase === 'active'
      && nextPhase === 'complete'
      && !sweptSwarmIds.has(sid)
      && sweptAttr !== sid;
    if (shouldSweep) {
      sweptSwarmIds.add(sid);
      if (typeof bar.setAttribute === 'function') bar.setAttribute('data-swept-swarm', sid);
      if (bar.dataset) bar.dataset.sweptSwarm = sid;
      if (!isStepMotionDisabled() && !bar.classList?.contains?.('is-paused')) {
        activeSweepSwarmId = sid;
        if (bar.dataset && style) bar.dataset.psSweepStyle = style;
        clearStepSweepTimer();
        if (typeof root.setTimeout === 'function') {
          activeSweepTimer = root.setTimeout(() => {
            activeSweepTimer = 0;
            if (activeSweepSwarmId === sid) {
              activeSweepSwarmId = '';
              bar.classList?.remove?.('is-sweeping');
            }
          }, 1650);
          if (typeof process !== 'undefined' && process?.versions?.node && typeof activeSweepTimer?.unref === 'function') {
            activeSweepTimer.unref();
          }
        }
      }
    }
    const isSweeping = activeSweepSwarmId === sid;
    bar.classList?.toggle?.('is-sweeping', isSweeping);
    return isSweeping;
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

  const setOrStore = (act, args, patch) => ((hasStore() && typeof N.actions?.[act] === 'function')
    ? dispatch(N.actions[act](...args)) : Object.assign(C.S, patch));
  const rerenderWsIfUnsub = (needWs) => {
    if (!isStoreSubscribed() && isSubTabVisible('subtab-overview') && (!needWs || view().graphScope === 'workspace')) renderSwarmOverview(true);
  };
  const normPath = (p) => String(p || '').trim().replace(/\\/g, '/').replace(/^\/+|\/+$/g, '');
  const pathsOverlap = (a, b) => {
    const [x, y] = [normPath(a), normPath(b)];
    return Boolean(x && y) && (x === y || x === '.' || y === '.' || x.startsWith(`${y}/`) || y.startsWith(`${x}/`));
  };

  function buildFallbackWorkspaceGraph(v = view()) {
    const [rep, wsKey, byId, activeSw] = [activeWorkspaceReport(v), activeWorkspaceKey(v), new Map(), v.activeSwarm];
    const sumById = new Map((v.swarms || []).map((s) => [s?.swarm_id, s]));
    const upsertSwarm = (raw) => {
      if (!raw?.swarm_id) return;
      const sum = sumById.get(raw.swarm_id) || {};
      const det = activeSw?.swarm_id === raw.swarm_id ? activeSw : null;
      const prog = det ? computeEffectiveProgress(det) : null;
      const tasksObj = det?.tasks || {};
      const taskOrder = det?.task_order?.length ? det.task_order : Object.keys(tasksObj);
      const taskById = det ? new Map(Object.values(tasksObj).filter((t) => t?.task_id && t?.name).map((t) => [t.task_id, t.name])) : null;
      const nodes = det ? taskOrder.map((name) => {
        const t = tasksObj[name];
        return {
          name, label: humanizeTaskTitle(name), status: t?.status || 'pending', assignee: t?.assignee || '', host: t?.host || '',
          wave: 0, depends_on: taskUpstreamDeps(t, taskById).map((d) => (d && typeof d === 'object' ? (d.name || d.task_name || '') : String(d ?? ''))).filter(Boolean), generation: t?.generation || 1,
          owned_paths: Array.isArray(t?.owned_paths) ? t.owned_paths : [],
        };
      }) : [];
      const edges = nodes.flatMap((n) => n.depends_on.map((dep) => ({ from: dep, to: n.name })));
      const totalTasks = prog ? prog.effectiveTotal : Number(raw.total_tasks ?? sum.effective_task_count ?? sum.task_count ?? 0);
      const doneTasks = prog ? prog.accepted : Number(raw.done_tasks ?? sum.accepted_tasks ?? 0);
      const totalAgents = det ? Object.keys(det.members || {}).length : Number(raw.total_agents ?? sum.member_count ?? raw.active_members ?? 0);
      const activeAgents = det ? Object.values(det.members || {}).filter((m) => m && m.state !== 'killed').length
        : Number(raw.active_agents ?? raw.active_members ?? sum.active_agent_count ?? 0);
      byId.set(raw.swarm_id, {
        swarm_id: raw.swarm_id, parent_swarm_id: raw.parent_swarm_id || sum.parent_swarm_id || det?.lineage?.parent_swarm_id || '',
        title: raw.title || sum.title || det?.title || raw.swarm_id, goal: raw.goal || det?.goal_purpose || sum.goal_purpose || '',
        status: raw.status || det?.status || sum.status || 'active', branch: raw.branch || '', isolated_worktree: Boolean(raw.isolated_worktree),
        active_agents: activeAgents, total_agents: totalAgents, done_tasks: doneTasks, total_tasks: totalTasks,
        effective_pct: totalTasks > 0 ? Math.min(100, Math.round((doneTasks / totalTasks) * 100)) : ((raw.status || sum.status) === 'completed' ? 100 : 0),
        total_tokens: Number(raw.total_tokens ?? sum.total_tokens ?? 0), dominant_model: raw.dominant_model || sum.dominant_model || '',
        element_key: raw.element_key || sum.element_key || '', nodes, edges,
      });
    };
    for (const ps of (rep?.swarms || [])) upsertSwarm(ps);
    if (!byId.size) for (const s of (v.swarms || [])) if (s?.status === 'active' && !s.archived) upsertSwarm(s);
    if (activeSw?.swarm_id) upsertSwarm(activeSw);
    const swarms = Array.from(byId.values()), swarmSet = new Set(swarms.map((s) => s.swarm_id));
    const links = swarms.filter((s) => s.parent_swarm_id && swarmSet.has(s.parent_swarm_id)).map((s) => ({ from: s.parent_swarm_id, to: s.swarm_id, kind: 'lineage' }));
    let overlaps = (Array.isArray(rep?.overlaps) ? rep.overlaps : [])
      .map((o) => ({ path: o.path || '', owners: Array.isArray(o.owners) ? o.owners : [], seq: Number(o.seq || 0), body: o.body || '' }));
    if (!overlaps.length) overlaps = (v.wsEvents || []).filter((ev) => (ev?.kind === 'overlap' || ev?.kind === 'overlap_notice') && (ev.paths?.length || ev.body))
      .map((ev) => ({ path: ev.paths?.[0] || '', owners: [ev.from_session, ev.to_session].filter(Boolean), seq: Number(ev.seq || 0), body: ev.body || '' }));
    return {
      ws_key: wsKey, repo_name: rep?.repo_name || (wsKey ? shortWorkspaceName(wsKey) : 'Workspace'),
      branch: rep?.branch || '', dirty_unmerged: Boolean(rep?.dirty_unmerged), bus_seq: Number(rep?.bus_seq || 0),
      swarms, solos: Array.isArray(rep?.solos) ? rep.solos : [], remotes: Array.isArray(rep?.remotes) ? rep.remotes : [], links, overlaps,
    };
  }

  function setWsGraphFocus(focusId) {
    ensureUiState();
    const next = String(focusId || '').trim();
    setOrStore('wsGraphFocusSet', [next], { wsGraphFocus: next });
    rerenderWsIfUnsub(false);
  }

  function setWsGraphLayout(layout, opts = {}) {
    ensureUiState();
    const next = String(layout || '').toLowerCase() === 'metro' ? 'metro' : 'portals';
    setOrStore('wsGraphLayoutSet', [next, opts], { wsGraphLayout: next });
    syncOverviewBoardControls();
    rerenderWsIfUnsub(false);
  }

  function openWorkspacePeersFromGraph() {
    ensureUiState();
    const v = view();
    if (!v.activeSwarm || v.activeSwarm.status !== 'active') return;
    N.ui?.closeAllPopovers?.('swarm-peers-drawer');
    setOrStore('workspacePeersOpenSet', [true], { wsPeersOpen: true });
    C.renderWorkspacePeersChip();
    C.renderWorkspacePeersDrawer(true);
    C.refreshWorkspacePeers(true);
  }

  function diveIntoSwarmFromWorkspaceGraph(swarmId) {
    if (!swarmId) return;
    ensureUiState();
    setOrStore('graphScopeSet', ['swarm'], { graphScope: 'swarm' });
    if (view().wsGraphFocus) setOrStore('wsGraphFocusSet', [''], { wsGraphFocus: '' });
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
          if (ok && cur.graphScope === 'workspace' && cur.overviewMode === 'graph' && isSubTabVisible('subtab-overview')) renderWorkspaceGraphCanvas(cur);
        }).catch(() => { wsGraphChunkLoading = false; });
      }
      return null;
    }
    const data = (v.wsGraph && typeof v.wsGraph === 'object') ? v.wsGraph : buildFallbackWorkspaceGraph(v);
    const [layout, focusId, prevKey] = [v.wsGraphLayout === 'metro' ? 'metro' : 'portals', v.wsGraphFocus || '', box.dataset?.wsRenderedKey || ''];
    const nextKey = `${data.ws_key || ''}|${layout}|${(data.swarms || []).length}`;
    if (box.dataset) box.dataset.wsRenderedKey = nextKey;
    return N.wsGraph.render(box, data, {
      layout, focusId, preserveView: prevKey === nextKey && Boolean(v.wsGraphAt),
      onDiveSwarm: diveIntoSwarmFromWorkspaceGraph, onFocusChange: setWsGraphFocus,
      onSelectSolo: (solo) => { if (solo?.conv_id) N.api?.openConversation?.(solo.conv_id); },
      onSelectRemote: openWorkspacePeersFromGraph,
    });
  }

  async function refreshWorkspaceGraph(force = false) {
    ensureUiState();
    clearTimeout(wsGraphTimer);
    wsGraphTimer = null;
    const [v0, wsKey] = [view(), activeWorkspaceKey(view())];
    if (!force && v0.wsGraphLoading) return v0.wsGraph || null;
    if (!force && v0.wsGraph && v0.wsGraphWsKey === wsKey && v0.wsGraphAt && (Date.now() - v0.wsGraphAt) < 800) return v0.wsGraph;
    const reqId = ++wsGraphReqSeq;
    const paintIfWs = () => { if (!isStoreSubscribed() && view().graphScope === 'workspace' && isSubTabVisible('subtab-overview')) renderWorkspaceGraphCanvas(view()); };
    const commitGraph = (key, graph) => {
      setOrStore('workspaceGraphLoaded', [key, graph, { graphAt: Date.now() }], { wsGraph: graph, wsGraphWsKey: key, wsGraphAt: Date.now(), wsGraphLoading: false, wsGraphError: '' });
      paintIfWs();
      return graph;
    };
    if (typeof N.api?.getWorkspaceGraph !== 'function') {
      const fb = buildFallbackWorkspaceGraph(v0);
      return commitGraph(wsKey || fb.ws_key, fb);
    }
    setOrStore('workspaceGraphLoading', [wsKey, true], { wsGraphWsKey: wsKey, wsGraphLoading: true, wsGraphError: '' });
    try {
      const resp = await N.api.getWorkspaceGraph(wsKey);
      if (reqId !== wsGraphReqSeq) return view().wsGraph || null;
      const graph = (resp && typeof resp === 'object') ? resp : buildFallbackWorkspaceGraph(view());
      return commitGraph(graph.ws_key || wsKey || '', graph);
    } catch (err) {
      if (reqId !== wsGraphReqSeq) return view().wsGraph || null;
      const msg = err?.message || 'Failed to load workspace graph';
      setOrStore('workspaceGraphFailed', [wsKey, msg], { wsGraphLoading: false, wsGraphError: msg });
      paintIfWs();
      return view().wsGraph || null;
    }
  }

  function scheduleWorkspaceGraphRefresh(force = false) {
    if (force) return refreshWorkspaceGraph(true);
    clearTimeout(wsGraphTimer);
    wsGraphTimer = setTimeout(() => { wsGraphTimer = null; if (view().graphScope === 'workspace') refreshWorkspaceGraph(true); }, WS_GRAPH_DEBOUNCE_MS);
  }

  function setGraphScope(scope) {
    ensureUiState();
    const [nextScope, prevScope] = [String(scope || '').toLowerCase() === 'workspace' ? 'workspace' : 'swarm', view().graphScope];
    setOrStore('graphScopeSet', [nextScope], { graphScope: nextScope });
    syncOverviewBoardControls();
    if (nextScope === 'workspace') {
      if (typeof N.wsGraph?.render !== 'function') void N.chunks?.load?.('workspace-graph');
      rerenderWsIfUnsub(false);
      if (!view().wsGraphLoading && (prevScope !== 'workspace' || !view().wsGraph)) refreshWorkspaceGraph(prevScope !== 'workspace');
    } else rerenderWsIfUnsub(false);
  }

  function openWorkspaceGraph(layout = 'portals') {
    ensureUiState();
    const normLayout = String(layout || '').toLowerCase() === 'metro' ? 'metro' : 'portals';
    N.ui?.closeAllPopovers?.();
    C.closeWorkspacePeersDrawer();
    setOrStore('wsGraphLayoutSet', [normLayout], { wsGraphLayout: normLayout });
    if (view().overviewMode !== 'graph') setOrStore('uiUpdated', [{ overviewMode: 'graph' }], { overviewMode: 'graph' });
    if (typeof N.switchSubTab === 'function') { if (view().subtab !== 'overview') N.switchSubTab('overview'); }
    else if (hasStore() && typeof N.actions?.uiSubtabSet === 'function') dispatch(N.actions.uiSubtabSet('overview'));
    setOrStore('graphScopeSet', ['workspace'], { graphScope: 'workspace' });
    syncOverviewBoardControls();
    if (typeof N.wsGraph?.render !== 'function') void N.chunks?.load?.('workspace-graph');
    rerenderWsIfUnsub(false);
    refreshWorkspaceGraph(true);
  }

  function syncOverviewBoardControls(vArg = null) {
    const v = vArg || view();
    const orient = (N.ui?.getGraphOrientation?.() || storeState()?.prefs?.graphOrientation || C.swarmGraph?.getOrientation?.() || 'TD').toUpperCase();
    const [scope, layout] = [v.graphScope === 'workspace' ? 'workspace' : 'swarm', v.wsGraphLayout === 'metro' ? 'metro' : 'portals'];
    for (const [a, b, attr, attrKey, val] of [
      ['btn-ov-orient-td', 'btn-ov-orient-lr', 'data-ov-orient', 'ovOrient', orient],
      ['btn-graph-scope-swarm', 'btn-graph-scope-workspace', 'data-graph-scope', 'graphScope', scope],
      ['btn-ws-layout-portals', 'btn-ws-layout-metro', 'data-ws-layout', 'wsLayout', layout],
    ]) {
      new Set([qs(a), qs(b), ...(document.querySelectorAll?.(`[${attr}]`) || [])].filter(Boolean)).forEach((el) => {
        const on = (el.dataset?.[attrKey] || el.getAttribute?.(attr)) === val;
        el.classList?.toggle('active', on);
        el.setAttribute?.('aria-pressed', String(on));
      });
    }
    const activeCount = activeWorkspaceSwarmCount(v);
    if (qs('ws-scope-count')) qs('ws-scope-count').textContent = String(activeCount);
    hide('sw-ov-scope-pill', scope !== 'workspace' && activeCount < 2);
    hide('sw-ov-orient-pill', scope === 'workspace');
    hide('sw-ov-ws-layout-pill', scope !== 'workspace');
  }

  // Both renderers consume the same bounded projection. Group priority and
  // attention/lineage policy belong to the dashboard, not the HTML host.
  function stepRows(tasks, fallback, bucketOf, selected) {
    const count = tasks.length || fallback.length;
    const size = Math.min(STEP_BAR_CAP, count);
    const rows = [];
    for (let i = 0; i < size; i++) {
      const start = Math.floor(i * count / size);
      const end = Math.floor((i + 1) * count / size);
      if (size === count) {
        const task = tasks[i];
        const bucket = task ? bucketOf(task) : fallback[i];
        const label = task
          ? `${humanizeTaskTitle(task.name)} (${task.name})${task.assignee ? ` — @${task.assignee}` : ''} · ${task.status || 'pending'}`
          : `Step ${i + 1} · ${bucket}`;
        rows.push({ task, bucket, label, selected: Boolean(task && selected === task.name) });
        continue;
      }
      const counts = { failed: 0, blocked: 0, running: 0, waiting: 0, pending: 0, ok: 0 };
      const groupNames = [];
      let representative, picked, best = STEP_PRIORITY.length;
      for (let j = start; j < end; j++) {
        const t = tasks[j];
        if (t?.name) groupNames.push(t.name);
        const raw = t ? bucketOf(t) : fallback[j];
        const bucket = Object.prototype.hasOwnProperty.call(counts, raw) ? raw : 'pending';
        counts[bucket]++;
        if (t && selected === t.name) picked = t;
        const rank = STEP_PRIORITY.indexOf(bucket);
        if (rank < best) { best = rank; representative = t; }
      }
      const task = picked || representative;
      const parts = STEP_PRIORITY.filter(k => counts[k]).map(k => `${counts[k]} ${k}`);
      const label = `${end - start} steps (${parts.join(', ')})` + (task ? ` — click to inspect ${task.name}` : '');
      rows.push({ task, bucket: STEP_PRIORITY[best], label, selected: Boolean(picked), grouped: true, groupNames });
    }
    return rows;
  }

  function renderSwarmStepBar(allTasks, pendingSet, lineage, progArg = null) {
    const bar = qs('sw-step-bar');
    if (!bar) return;
    const { activeSwarm: sw, selectedSwarmItem: sel } = view();
    const prog = progArg || (sw ? computeEffectiveProgress(sw) : null);
    const hasAttention = t => Boolean(t?.assignee && pendingSet?.has?.(t.assignee));
    const tasks = prog ? prog.effectiveTasks : (allTasks || []).filter(t =>
      hasAttention(t) || (!isGhostStatus(t?.status) && !isGhostStatus(effectiveTaskBucket(t, false, lineage))));
    const bucketOf = prog ? prog.bucketOf : t => effectiveTaskBucket(t, hasAttention(t), lineage);
    const pct = prog ? prog.pct : Math.round(100 * tasks.filter(t => t.status === 'accepted').length / (tasks.length || 1));
    const style = N.ui?.getProgressStyle?.() || 'breakout';
    const rows = stepRows(tasks, prog?.taskBuckets || [], bucketOf, sel?.kind === 'task' ? sel.id : '');
    stepSegIndexByTask.clear();
    stepSegTaskByIndex = [];
    for (let i = 0; i < rows.length; i += 1) {
      const r = rows[i];
      stepSegTaskByIndex.push(r.task?.name || '');
      if (r.task?.name) stepSegIndexByTask.set(r.task.name, i);
      if (r.grouped && Array.isArray(r.groupNames)) {
        for (const gn of r.groupNames) {
          if (gn && !stepSegIndexByTask.has(gn)) stepSegIndexByTask.set(gn, i);
        }
      }
    }
    const sid = sw?.swarm_id || '';
    const isSweeping = syncStepBarSweep(bar, sw, prog, style);
    if (C.fariSteps?.render(bar, sw, style, pct, rows)) {
      bar.classList?.toggle?.('is-sweeping', isSweeping);
      return;
    }
    if (!rows.length) {
      domKeyCache?.delete?.(bar);
      clearStepMarks(bar);
      bar.classList.add('hidden');
      bar.classList.remove('is-sweeping');
      bar.innerHTML = '';
      bar.setAttribute('aria-valuenow', String(pct));
      return;
    }
    const sig = JSON.stringify([sid, sw?.status, pct, style, isSweeping, rows.map(r => [r.task?.name, r.bucket, r.selected, r.label])]);
    if (sameDomKey?.(bar, 'stepbar', sig)) return;
    const crowdedCls = rows.length > 24 ? ' crowded' : '';
    const sweepCls = isSweeping ? ' is-sweeping' : '';
    const nextBarCls = `board-step-bar style-${style}${crowdedCls}${sweepCls}`;
    const kids = stepBarSegEls(bar);
    const canPatch = Boolean(
      kids && kids.length === rows.length && rows.length > 0
      && rows.every((r, idx) => {
        const el = kids[idx];
        const wantTag = r.task ? 'BUTTON' : 'SPAN';
        return el && String(el.tagName || '').toUpperCase() === wantTag
          && el.classList?.contains?.('board-step-seg');
      })
    );
    if (bar.className !== nextBarCls) bar.className = nextBarCls;
    bar.dataset.progressStyle = style;
    bar.setAttribute('aria-valuenow', String(pct));
    bar.style.gridTemplateColumns = `repeat(${rows.length}, minmax(0, 1fr))`;
    if (canPatch) {
      for (let idx = 0; idx < rows.length; idx += 1) {
        const { task, bucket, label, selected } = rows[idx];
        const seg = kids[idx];
        const stCls = stepSegClassForBucket(bucket);
        const nextSegCls = `board-step-seg ${stCls}${selected ? ' is-selected' : ''}`;
        if (seg.className !== nextSegCls) {
          seg.className = nextSegCls;
          if (seg.getAttribute?.('class') !== nextSegCls) seg.setAttribute?.('class', nextSegCls);
        }
        if (task) {
          if (seg.getAttribute?.('data-step-task') !== task.name) seg.setAttribute?.('data-step-task', task.name);
          if (seg.title !== label) seg.title = label;
          if (seg.getAttribute?.('title') !== label) seg.setAttribute?.('title', label);
          if (seg.getAttribute?.('aria-label') !== label) seg.setAttribute?.('aria-label', label);
        }
        decorateStepSegment(seg, style, stCls, idx, rows.length);
      }
      return;
    }
    bar.innerHTML = rows.map(({ task, bucket, label, selected }, idx) => {
      const stCls = stepSegClassForBucket(bucket);
      if (!task) return stepSegHtml('span', `board-step-seg ${stCls}`, '', stCls, style, idx, rows.length);
      const attrs = `data-step-task="${esc(task.name)}" title="${esc(label)}" aria-label="${esc(label)}"`;
      return stepSegHtml('button', `board-step-seg ${stCls}${selected ? ' is-selected' : ''}`, `type="button" ${attrs}`, stCls, style, idx, rows.length);
    }).join('');
  }

  const boundHeaderAttnEls = typeof WeakSet === 'function' ? new WeakSet() : null;

  function collectRecoveringTaskNames(lineage) {
    const names = new Set();
    if (lineage?.supersededBy) {
      for (const rec of lineage.supersededBy.values()) if (rec?.name) names.add(rec.name);
    }
    if (lineage?.bypassedBy) {
      for (const byp of lineage.bypassedBy.values()) {
        const recName = byp?.recoveryTask?.name || '';
        if (recName) names.add(recName);
      }
    }
    return names;
  }

  function resolveHeaderAttention(sw, prog) {
    const isCancelled = sw.status === 'cancelled' || sw.status === 'pruned';
    const filteredAttn = isCancelled ? [] : collectActionableAttention(sw, prog.lineage);
    const byTask = new Map();
    const unscopedByMember = new Map();
    for (let i = 0; i < filteredAttn.length; i += 1) {
      const ev = filteredAttn[i];
      const tName = String(ev.task_name || '').trim();
      if (tName) {
        if (!byTask.has(tName)) byTask.set(tName, ev);
      } else {
        const mName = String(ev.member_name || '').trim();
        if (mName && !unscopedByMember.has(mName)) unscopedByMember.set(mName, ev);
      }
    }
    const liveRankByMember = new Map();
    const attnIndex = { byTask, unscopedByMember, liveRankByMember };
    const unscopedTaskByAttn = new Map();
    if (unscopedByMember.size > 0) {
      for (let i = 0; i < prog.allTasks.length; i += 1) {
        const t = prog.allTasks[i];
        const mName = t?.assignee ? String(t.assignee).trim() : '';
        if (!mName || !unscopedByMember.has(mName)) continue;
        const r = LIVE_ATTN_STATUS_RANK[String(t.status || '').trim().toLowerCase()] || 0;
        if (r > (liveRankByMember.get(mName) || 0)) liveRankByMember.set(mName, r);
      }
      if (liveRankByMember.size > 0) {
        for (let i = 0; i < prog.allTasks.length; i += 1) {
          const t = prog.allTasks[i];
          const mName = t?.assignee ? String(t.assignee).trim() : '';
          if (!mName || !unscopedByMember.has(mName)) continue;
          if (isGhostOrRecoveredTask(t, prog.lineage)) continue;
          const hit = resolveTaskAttention(t, attnIndex, prog.lineage);
          if (hit && !unscopedTaskByAttn.has(hit)) unscopedTaskByAttn.set(hit, t.name);
        }
      }
    }
    const actionable = [];
    for (let i = 0; i < filteredAttn.length; i += 1) {
      const ev = filteredAttn[i];
      const explicitName = String(ev.task_name || '').trim();
      const explicitTask = explicitName ? (sw.tasks?.[explicitName] || null) : null;
      const targetTask = explicitTask
        ? explicitTask.name
        : (!explicitName ? (unscopedTaskByAttn.get(ev) || '') : '');
      actionable.push({ ev, targetTask });
    }
    const firstInputTarget = actionable.find((entry) => entry.targetTask)?.targetTask || '';
    const failedTs = prog.effectiveTasks.filter((t) => {
      const b = prog.bucketOf(t);
      if (b === 'failed') return true;
      return b === 'blocked' && Boolean(t?.assignee && prog.pendingSet.has(t.assignee))
        && effectiveTaskBucket(t, false, prog.lineage) === 'failed';
    });
    const failedAs = prog.allAccords.filter((a) => accordBucket(a) === 'failed');
    const failedCount = Math.max(prog.failed, failedTs.length + failedAs.length);
    const failedTarget = (failedTs.length || failedAs.length)
      ? (prog.allTasks.length <= 64
        ? pickRootBlockerIssueTarget(sw, prog.allTasks, prog.allAccords, failedTs, failedAs, attnIndex, prog.lineage)
        : (failedTs[0] ? { kind: 'task', id: failedTs[0].name } : { kind: 'accord', id: failedAs[0].gate_id }))
      : null;

    let itemHtml = '';
    if (!isCancelled && actionable.length > 0) {
      const attrs = firstInputTarget
        ? `data-header-attn="input" data-attn-kind="task" data-attn-target="${esc(firstInputTarget)}"`
        : 'data-header-attn="input"';
      itemHtml = `<button type="button" class="m-attn m-input" ${attrs}>${actionable.length} needs input</button>`;
    } else if (!isCancelled && failedCount > 0) {
      if (failedTarget?.kind && failedTarget?.id) {
        itemHtml = `<button type="button" class="m-attn m-err" data-header-attn="failed" data-attn-kind="${esc(failedTarget.kind)}" data-attn-target="${esc(failedTarget.id)}">${failedCount} failed</button>`;
      } else {
        itemHtml = `<span class="m-err">${failedCount} failed</span>`;
      }
    } else {
      const recoveringNames = collectRecoveringTaskNames(prog.lineage);
      const recoveringCount = prog.effectiveTasks.filter((t) => {
        if (!t) return false;
        const b = prog.bucketOf(t);
        return Boolean((recoveringNames.has(t.name) || t.superseded_from) && (b === 'running' || b === 'pending'));
      }).length;
      const leasedCount = prog.effectiveTasks.filter((t) => String(t?.status || '').toLowerCase() === 'leased').length;
      const runningCount = prog.runningOnly > 0 ? prog.runningOnly : (leasedCount > 0 ? leasedCount : (prog.allTasks.length === 0 ? prog.active : 0));
      if (recoveringCount > 0) itemHtml = `<span class="m-recover">${recoveringCount} recovering</span>`;
      else if (runningCount > 0) itemHtml = `<span class="m-active">${runningCount} running</span>`;
      else if (prog.inReview > 0) itemHtml = `<span class="m-review">${prog.inReview} in review</span>`;
    }
    return { isCancelled, actionableCount: actionable.length, firstInputTarget, failedCount, failedTarget, itemHtml };
  }

  function activateHeaderAttentionTarget(el) {
    if (!el) return false;
    const curSw = view().activeSwarm;
    const kind = el.dataset?.attnKind || el.getAttribute?.('data-attn-kind') || '';
    const target = el.dataset?.attnTarget || el.getAttribute?.('data-attn-target') || '';
    if (curSw && kind === 'task' && target && curSw.tasks?.[target]) {
      C.selectAndFocusSwarmTask?.(curSw, target);
      return false;
    }
    if (curSw && kind === 'accord' && target && curSw.accords?.[target]) {
      C.selectAndFocusSwarmAccord?.(curSw, target);
      return false;
    }
    const attnType = el.dataset?.headerAttn || el.getAttribute?.('data-header-attn') || '';
    if (attnType === 'input') {
      if (typeof N.ui?.setBlockersPanelOpen === 'function') {
        return Boolean(N.ui.setBlockersPanelOpen(true, { focus: true }));
      }
      const r = qs('swarm-blockers');
      r?.scrollIntoView?.({ behavior: 'smooth', block: 'nearest' });
      r?.querySelector?.('input, button')?.focus?.();
    }
    return false;
  }

  function syncFailedNoticeBar(sw, prog, attn) {
    const bar = qs('swarm-failed-bar');
    const txt = qs('swarm-failed-text');
    const btn = qs('btn-inspect-failed');
    if (!bar) {
      N.ui?.syncNoticeSlot?.();
      return;
    }
    const show = Boolean(sw && !attn.isCancelled && attn.failedCount > 0);
    if (!show) {
      bar.classList?.add?.('hidden');
      if (txt) { txt.textContent = ''; txt.title = ''; }
      if (btn) btn.classList?.add?.('hidden');
      N.ui?.syncNoticeSlot?.();
      return;
    }
    const ft = attn.failedTarget;
    const msg = attn.failedCount === 1 && ft?.id
      ? `1 failed — ${ft.kind === 'task' ? humanizeTaskTitle(ft.id) : ft.id}`
      : `${attn.failedCount} failed`;
    if (txt && txt.textContent !== msg) txt.textContent = msg;
    if (txt) txt.title = msg;
    if (btn) {
      const hasTarget = Boolean(ft?.kind && ft?.id);
      btn.classList?.toggle?.('hidden', !hasTarget);
      if (hasTarget) {
        if (btn.dataset) { btn.dataset.attnKind = ft.kind; btn.dataset.attnTarget = ft.id; }
        btn.setAttribute?.('data-attn-kind', ft.kind);
        btn.setAttribute?.('data-attn-target', ft.id);
      } else {
        if (btn.dataset) { delete btn.dataset.attnKind; delete btn.dataset.attnTarget; }
        btn.removeAttribute?.('data-attn-kind');
        btn.removeAttribute?.('data-attn-target');
      }
      if (boundHeaderAttnEls && !boundHeaderAttnEls.has(btn) && typeof btn.addEventListener === 'function') {
        boundHeaderAttnEls.add(btn);
        btn.addEventListener('click', () => activateHeaderAttentionTarget(btn));
      }
    }
    bar.classList?.remove?.('hidden');
    N.ui?.syncNoticeSlot?.();
  }

  function renderBoardHeaderBar(sw) {
    if (!sw) return;
    const prog = computeEffectiveProgress(sw);
    const attn = resolveHeaderAttention(sw, prog);
    const summarySegs = [
      prog.effectiveTotal > 0
        ? (prog.skipped > 0
          ? `<span class="m-ok">${prog.accepted}/${prog.effectiveTotal} · ${prog.skipped} skipped</span>`
          : `<span class="m-ok">${prog.accepted}/${prog.effectiveTotal} accepted</span>`)
        : (prog.skipped > 0
          ? `<span class="m-muted">0/0 · ${prog.skipped} skipped</span>`
          : `<span class="m-active">${esc(formatStatusLabel(sw.status || 'active'))}</span>`),
      attn.itemHtml,
    ].filter(Boolean);
    const sumEl = qs('sw-summary-text');
    if (sumEl) {
      const nextHtml = summarySegs.join('<span class="v-sep" aria-hidden="true"></span>');
      if (sumEl.innerHTML !== nextHtml) sumEl.innerHTML = nextHtml;
      if (boundHeaderAttnEls && !boundHeaderAttnEls.has(sumEl) && typeof sumEl.addEventListener === 'function') {
        boundHeaderAttnEls.add(sumEl);
        sumEl.addEventListener('click', (e) => {
          const btn = e.target?.closest?.('[data-header-attn]');
          if (btn && activateHeaderAttentionTarget(btn)) e?.stopPropagation?.();
        });
      }
    }
    syncFailedNoticeBar(sw, prog, attn);
    syncElapsed('sw-summary-elapsed', sw.created_at, sw.status === 'active' ? '' : (sw.updated_at || ''));
    renderSwarmStepBar(prog.allTasks, prog.pendingSet, prog.lineage, prog);
  }

  function renderSwarmOverview(immediate = false) {
    ensureUiState();
    const v = view();
    const sw = v.activeSwarm;
    const scope = v.graphScope === 'workspace' ? 'workspace' : 'swarm';
    if ((!sw && scope !== 'workspace') || !isSubTabVisible('subtab-overview')) {
      if (!sw && scope !== 'workspace') {
        clearGraphModelCache();
        C.syncDecisionCardsPanel?.(null, scope, false);
      }
      return;
    }
    if (sw) syncGoalCaption(sw);
    N.outcome?.render(sw, v, scope);
    C.syncDecisionCardsPanel?.(sw, scope, false);
    const { tasks, accords, allTasks, allAccords, pendingSet, lineage } = sw
      ? filteredSwarmItems(sw)
      : { tasks: [], accords: [], allTasks: [], allAccords: [], pendingSet: new Set(), lineage: { supersededBy: new Map(), bypassedBy: new Map() } };
    const ovAttnIndex = buildAttentionIndex(sw, allTasks);
    const issueTs = allTasks.filter((t) => ['failed', 'blocked'].includes(
      effectiveTaskBucket(t, Boolean(resolveTaskAttention(t, ovAttnIndex, lineage)), lineage)
    ));
    const issueAs = allAccords.filter((a) => accordBucket(a) === 'failed');
    const pendingAttns = sw ? collectActionableAttention(sw, lineage) : [];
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
          setCta('Jump to blocker', 'btn-secondary btn-sm', (e) => {
            if (typeof N.ui?.setBlockersPanelOpen === 'function') {
              if (N.ui.setBlockersPanelOpen(true, { focus: true })) e?.stopPropagation?.();
            } else {
              const r = qs('swarm-blockers');
              r?.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
              r?.querySelector('input, button')?.focus();
            }
          });
        } else if (issueTs.length || issueAs.length) {
          const target = pickRootBlockerIssueTarget(sw, allTasks, allAccords, issueTs, issueAs, ovAttnIndex, lineage);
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

  function pickRootBlockerIssueTarget(sw, allTasks, allAccords, issueTs, issueAs, attnIndexOrPendingSet, lineage) {
    const attnIndex = attnIndexOrPendingSet && typeof attnIndexOrPendingSet.byTask === 'object'
      ? attnIndexOrPendingSet
      : buildAttentionIndex(sw, allTasks);
    const [taskByName, taskById, taskOrderIdx, bucketOf] = [new Map(), new Map(), new Map(), new Map()];
    allTasks.forEach((t, idx) => {
      if (!t?.name) return;
      taskByName.set(t.name, t);
      taskOrderIdx.set(t.name, idx);
      if (t.task_id) taskById.set(t.task_id, t.name);
      bucketOf.set(t.name, effectiveTaskBucket(t, Boolean(resolveTaskAttention(t, attnIndex, lineage)), lineage));
    });
    const [accordById, accordOrderIdx, upBlockers, downCount] = [new Map(), new Map(), new Map(), new Map()];
    allAccords.forEach((a, idx) => { if (a?.gate_id) { accordById.set(a.gate_id, a); accordOrderIdx.set(a.gate_id, idx); } });
    for (const t of allTasks) {
      if (!t?.name) continue;
      const blockers = [], seenB = new Set();
      const addB = (kind, id) => { const k = `${kind}:${id}`; if (id && !seenB.has(k)) { seenB.add(k); blockers.push({ kind, id }); } };
      for (const d of taskUpstreamDeps(t, taskById)) {
        const up = taskByName.get(d.name), upSt = String(up?.status || '').toLowerCase(), want = d.outcome || 'accepted';
        if (!up || up.name === t.name || (d.onSkip === 'continue' && isGhostStatus(upSt))) continue;
        if (want === 'accepted' ? upSt !== 'accepted' : (upSt !== want && String(up.outcome || '').toLowerCase() !== want)) addB('task', up.name);
      }
      for (const gd of (t.gate_deps || [])) {
        const acc = gd?.gate_id ? accordById.get(gd.gate_id) : null;
        if (acc && (String(acc.phase || 'open').toLowerCase() !== String(gd.required_phase || 'decided').toLowerCase() || (gd.option_id && accordWinner(acc) !== gd.option_id))) addB('accord', acc.gate_id);
      }
      const [stL, bk] = [String(t.status || '').toLowerCase(), bucketOf.get(t.name)];
      if (stL === 'waiting_paths' || bk === 'blocked' || t.pending_reclaim || /path|lease/i.test(t.resolution_reason || '')) {
        const [tW, tR] = [Array.isArray(t.owned_paths) ? t.owned_paths : [], Array.isArray(t.read_paths) ? t.read_paths : []];
        for (const o of allTasks) {
          if (!o || o.name === t.name || !['active', 'leased', 'reported', 'reviewed'].includes(String(o.status || '').toLowerCase())) continue;
          const [oW, oR] = [Array.isArray(o.owned_paths) ? o.owned_paths : [], Array.isArray(o.read_paths) ? o.read_paths : []];
          if (tW.some((p) => oW.some((q) => pathsOverlap(p, q)) || oR.some((q) => pathsOverlap(p, q))) || tR.some((p) => oW.some((q) => pathsOverlap(p, q)))) addB('task', o.name);
        }
      }
      upBlockers.set(t.name, blockers);
    }
    const candMap = new Map(), q = [];
    for (const t of issueTs) if (t?.name && !candMap.has(`task:${t.name}`)) { candMap.set(`task:${t.name}`, { kind: 'task', id: t.name, item: t }); q.push(t.name); }
    for (const a of issueAs) if (a?.gate_id) candMap.set(`accord:${a.gate_id}`, { kind: 'accord', id: a.gate_id, item: a });
    for (let qi = 0; qi < q.length; qi += 1) {
      for (const b of (upBlockers.get(q[qi]) || [])) {
        const k = `${b.kind}:${b.id}`;
        downCount.set(k, (downCount.get(k) || 0) + 1);
        const obj = b.kind === 'task' ? taskByName.get(b.id) : accordById.get(b.id);
        if (obj && !candMap.has(k)) { candMap.set(k, { kind: b.kind, id: b.id, item: obj }); if (b.kind === 'task') q.push(b.id); }
      }
    }
    const tsMs = (o) => { const ms = Date.parse(validTimestamp(o?.created_at) || validTimestamp(o?.phase_entered_at) || validTimestamp(o?.updated_at) || ''); return Number.isFinite(ms) ? ms : Number.MAX_SAFE_INTEGER; };
    const score = (c) => {
      if (c.kind === 'accord') return [accordBucket(c.item) === 'failed' ? 1 : 3, -(downCount.get(`accord:${c.id}`) || 0), tsMs(c.item), accordOrderIdx.get(c.id) ?? 0];
      const [t, bk, st, hasUp] = [c.item, bucketOf.get(c.id), String(c.item.status || '').toLowerCase(), (upBlockers.get(c.id) || []).length > 0];
      const isAct = ['active', 'leased', 'reported', 'reviewed'].includes(st);
      const tier = (bk === 'failed' && !hasUp) ? 0 : (isAct && !hasUp) ? 2 : (bk === 'failed') ? 4 : (!hasUp && (bk === 'blocked' || ['waiting_deps', 'waiting_gate', 'waiting_paths', 'unclaimed'].includes(st))) ? 5 : isAct ? 6 : 7;
      return [tier, -(downCount.get(`task:${c.id}`) || 0), tsMs(t), taskOrderIdx.get(c.id) ?? 0];
    };
    let best = null, bestS = null;
    for (const c of candMap.values()) {
      const s = score(c);
      if (!best || s[0] < bestS[0] || (s[0] === bestS[0] && (s[1] < bestS[1] || (s[1] === bestS[1] && (s[2] < bestS[2] || (s[2] === bestS[2] && s[3] < bestS[3])))))) { best = c; bestS = s; }
    }
    return best ? { kind: best.kind, id: best.id } : (issueTs[0] ? { kind: 'task', id: issueTs[0].name } : { kind: 'accord', id: issueAs[0].gate_id });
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
    const base = { sum, node, depth: baseDepth, maxDepth: baseDepth, descendantCount: 1, taskCount: sum?.task_count || 0, acceptedTasks: sum?.accepted_tasks || 0, subtreeTaskCount: sum?.task_count || 0, subtreeAcceptedTasks: sum?.accepted_tasks || 0, isHot: false, hasIssue: false, bucket: 'ok' };
    if (seen.has(swarmId)) return base;
    seen.add(swarmId);
    const st = sum?.status || 'active', cached = getEntry(v.childSwarmCache, swarmId)?.swarm || null;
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
      maxDepth = Math.max(maxDepth, cs.maxDepth); descCount += cs.descendantCount;
      subTasks += cs.subtreeTaskCount; subAcc += cs.subtreeAcceptedTasks;
      if (cs.isHot) childHot = true; if (cs.hasIssue) childIssue = true;
    }
    const hasIssue = hasDissent || hasFailed || ownAttn || childIssue, isHot = st === 'active' || hasIssue || childHot;
    const bucket = (hasDissent || hasFailed) ? 'failed' : ownAttn ? 'blocked' : isHot ? 'running' : (st === 'cancelled' || st === 'pruned') ? 'cancelled' : 'ok';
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
      if (s && !['default', 'default model', 'agent default', 'unknown'].includes(lo) && !lo.startsWith('model_') && !isArtworkIconKey?.(lo)) return s;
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
    const taskGen = Number(task.generation);
    const addW = (w) => {
      const n = String(typeof w === 'object' && w ? (w.name || w.witness || '') : w || '').trim().replace(/^@+/, '');
      if (n && !byName.has(n)) byName.set(n, { state: 'pending', ts: NaN });
    };
    (task.required_witnesses || []).forEach(addW);
    (task.witnesses || []).forEach(addW);
    for (const r of (task.reviews || [])) {
      if (!r || typeof r !== 'object') continue;
      if (Number.isFinite(taskGen) && taskGen > 0 && r.generation != null && Number(r.generation) !== taskGen) continue;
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
    // A short sentence describes the work (wraps to 2 lines on dense cards). Keep long instructions in the tooltip.
    const firstSentence = String(task.purpose || '').trim().split(/\r?\n|\.\s/, 1)[0].trim().replace(/\.$/, '');
    const name = N.graph?.humanizeTaskTitle?.(task.name) || humanizeTaskTitle(task.name);
    if (firstSentence.length <= 54 && /^[\p{L}\p{N}].*\s\S/u.test(firstSentence) && !/[<>`]|:\/\//.test(firstSentence)) {
      return firstSentence;
    }
    return name;
  }

  const LIVE_ATTN_STATUS_RANK = Object.freeze({
    active: 2,
    leased: 2,
    blocked: 1,
    waiting_hold: 1,
  });

  function buildAttentionIndex(sw, tasksList) {
    const byTask = new Map();
    const unscopedByMember = new Map();
    for (const a of (sw?.attention || [])) {
      if (!isActionableAttn(a)) continue;
      const tName = String(a.task_name || '').trim();
      if (tName) {
        if (!byTask.has(tName)) byTask.set(tName, a);
      } else {
        const mName = String(a.member_name || '').trim();
        if (mName && !unscopedByMember.has(mName)) unscopedByMember.set(mName, a);
      }
    }
    const liveRankByMember = new Map();
    const list = Array.isArray(tasksList) ? tasksList : Object.values(sw?.tasks || {});
    for (let i = 0; i < list.length; i += 1) {
      const t = list[i];
      if (!t || !t.assignee) continue;
      const st = String(t.status || '').trim().toLowerCase();
      const r = LIVE_ATTN_STATUS_RANK[st] || 0;
      if (r > (liveRankByMember.get(t.assignee) || 0)) liveRankByMember.set(t.assignee, r);
    }
    return { byTask, unscopedByMember, liveRankByMember };
  }

  function resolveTaskAttention(t, attnIndex, lineage) {
    if (!t || typeof t !== 'object' || !attnIndex) return null;
    if (t.name && attnIndex.byTask.has(t.name)) return attnIndex.byTask.get(t.name);
    const mName = String(t.assignee || '').trim();
    if (!mName || !attnIndex.unscopedByMember.has(mName)) return null;
    const st = String(t.status || '').trim().toLowerCase();
    const rank = LIVE_ATTN_STATUS_RANK[st] || 0;
    if (rank <= 0) return null;
    if (isGhostStatus?.(st) || lineage?.supersededBy?.has(t.name) || lineage?.bypassedBy?.has(t.name)) return null;
    if (rank < (attnIndex.liveRankByMember.get(mName) || 0)) return null;
    return attnIndex.unscopedByMember.get(mName);
  }

  function taskActivityText(t, _member, bucket, _stWord, hasPendingAttn, _witnessPips, sw, _readySet, _bypGate, _bypTask, isRecovering, attnEntry) {
    const st = String(t?.status || '').trim().toLowerCase();
    if (bucket === 'superseded') return 'Superseded';
    if (bucket === 'bypassed') return 'Bypassed';
    if (bucket === 'skipped') return 'Skipped';
    if (bucket === 'cancelled') return 'Cancelled';
    if (hasPendingAttn || attnEntry) {
      const hit = attnEntry || resolveTaskAttention(t, buildAttentionIndex(sw));
      return hit?.kind === 'pending_permission' ? 'Needs approval' : 'Needs input';
    }
    if (bucket === 'waiting_hold') return 'On hold';
    if (bucket === 'failed') return 'Failed';
    if (bucket === 'blocked') return 'Blocked';
    if (bucket === 'ok') return 'Accepted';
    if (isRecovering) return 'Recovering';
    if (bucket === 'waiting') {
      if (st === 'reported' || st === 'reviewed') return 'In review';
      if (st === 'waiting_gate') return 'Waiting';
      return 'In review';
    }
    if (bucket === 'running') return 'Running';
    return 'Queued';
  }

  function cleanWhyText(raw) {
    const src = typeof redactPaths === 'function' ? redactPaths(String(raw || ''), 240) : String(raw || '');
    const single = src.replace(/\s+/g, ' ').trim();
    return single ? trim(single, 96) : '';
  }

  function computeTaskWhyText(t, sw, bucket, hasPendingAttn, lineage, taskById, readySet, attnIndex, attnEntry) {
    const st = String(t?.status || '').trim().toLowerCase();
    if (attnEntry || hasPendingAttn || bucket === 'needs_input' || bucket === 'input') {
      const hit = attnEntry || resolveTaskAttention(t, attnIndex, lineage);
      if (hit) {
        const q = hit.questions?.[0]?.question || hit.questions?.[0]?.header || '';
        const clean = cleanWhyText(hit.summary || hit.detail || q);
        if (clean) return clean;
      }
      return '';
    }
    if (bucket === 'failed') {
      if (hasBlockingDissent(t)) return 'Witness dissent';
      return t?.resolution_reason ? cleanWhyText(t.resolution_reason) : '';
    }
    if (bucket === 'waiting_hold' || st === 'waiting_hold') {
      return t?.hold_reason ? cleanWhyText(t.hold_reason) : '';
    }
    if (bucket === 'pending') {
      const deps = typeof taskUpstreamDeps === 'function' ? taskUpstreamDeps(t, taskById) : [];
      const open = [];
      for (const dep of deps) {
        const up = sw?.tasks?.[dep.name] || null;
        const upAttn = Boolean(resolveTaskAttention(up, attnIndex, lineage));
        const upBk = up ? effectiveTaskBucket(up, upAttn, lineage) : 'pending';
        if (upBk !== 'ok') open.push({ name: dep.name, up });
      }
      if (open.length === 1) {
        const upTitle = open[0].up ? graphTaskTitle(open[0].up) : (N.graph?.humanizeTaskTitle?.(open[0].name) || humanizeTaskTitle(open[0].name));
        return `Waits on ${upTitle}`;
      }
      if (open.length > 1) return `Waits on ${open.length} tasks`;
      if (readySet?.has(t?.name)) return 'Ready to start';
      return '';
    }
    return '';
  }

  function graphTaskSubtitle(task, state) {
    // Narrow cards truncate from the right. Keep approvals and review states visible.
    return [state, task.assignee && `@${task.assignee}`].filter(Boolean).join(' · ');
  }

  function taskTelemetry(t, swStatus, member) {
    const models = view().models;
    const genNum = t.generation || 1;
    const { modelDisplay, modelBadge, modelTag, quotaText } = resolveModelTelemetryCached(member, models);
    return {
      genNum, genLabel: `g${genNum}`, isRetry: genNum > 1,
      modelDisplay, modelBadge, modelTag, quotaText, hostTag: compactHostTag(member),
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
    const childNode = (parentTreeNode?.children || []).find((c) => c?.summary?.swarm_id === childId) || (v.swarmTree ? findTreeNode(v.swarmTree, childId) : null);
    const stats = computeSubtreeStats(childId, childNode, resolveChildSummary(parentSw, childId));
    const explicitVal = getEntry(v.subSwarmExpanded, childId);
    const expanded = typeof explicitVal === 'boolean' ? explicitVal : Boolean(autoExpandHot && stats.isHot && depthBudget > 0);
    renderedBranchExpanded.set(childId, expanded);
    const [acc, tot] = [stats.subtreeAcceptedTasks, stats.subtreeTaskCount];
    const mark = stats.bucket === 'ok' ? ' ✓' : stats.bucket === 'failed' ? ' !' : stats.bucket === 'running' ? ' ●' : '';
    const statLabel = tot > 0 ? `${acc}/${tot}${mark}` : (stats.sum?.status === 'pruned' ? 'Pruned' : formatStatusLabel(stats.sum?.status || 'active'));
    const tokNum = subtreeTokenTotal(childId, childNode, usageIdx), prevCached = getEntry(v.childSwarmCache, childId)?.swarm || null;
    const brSt = stats.sum?.status || prevCached?.status || 'active', brEnd = brSt === 'active' ? '' : (stats.sum?.updated_at || prevCached?.updated_at || '');
    const br = {
      swarmId: childId, title: stats.sum?.title || trim(childId, 14), depth: stats.depth, maxDepth: stats.maxDepth,
      depthLabel: stats.maxDepth > stats.depth ? `d=${stats.depth}..${stats.maxDepth}` : `d=${stats.depth}`,
      descendantCount: stats.descendantCount, taskCount: stats.taskCount, acceptedTasks: stats.acceptedTasks,
      subtreeTaskCount: tot, subtreeAcceptedTasks: acc, isHot: stats.isHot, bucket: stats.bucket, statLabel,
      tokenTotal: tokNum, tokenLabel: tokNum > 0 ? formatTokens(tokNum) : '',
      durationLabel: (brSt === 'active' || validTimestamp(brEnd)) ? compactElapsed(stats.sum?.created_at || prevCached?.created_at || '', brEnd) : '',
      witnessSummary: summarizeChildWitnesses(prevCached), expanded, loading: false, tasks: [], orphanDock: null,
    };
    if (expanded && depthBudget > 0 && !seenIds.has(childId)) {
      const nextSeen = new Set(seenIds).add(childId), ce = ensureChildSwarmLoaded(childId, stats.isHot), childSnap = ce?.swarm || null;
      br.loading = Boolean(ce?.loading && !childSnap);
      const claimedChildIds = new Set();
      if (childSnap) {
        if (!br.durationLabel && childSnap.created_at) {
          const [cs, cEnd] = [childSnap.status || 'active', (childSnap.status || 'active') === 'active' ? '' : (childSnap.updated_at || '')];
          if (cs === 'active' || validTimestamp(cEnd)) br.durationLabel = compactElapsed(childSnap.created_at, cEnd);
        }
        br.witnessSummary = summarizeChildWitnesses(childSnap);
        const order = childSnap.task_order?.length ? childSnap.task_order : Object.keys(childSnap.tasks || {});
        const [pendingAttn, childLineage] = [pendingMembersSet(childSnap), computeSwarmLineage(childSnap)];
        for (const tName of order) {
          const ct = childSnap.tasks?.[tName];
          if (!ct) continue;
          const { bucket: cb, sup, byp, stWord } = describeTaskLineage(ct, Boolean(ct.assignee && pendingAttn.has(ct.assignee)), childLineage, { shortAttn: true });
          const mTok = ct.assignee ? (usageIdx.bySwarmMember.get(`${childId}:${ct.assignee}`) || 0) : 0;
          const tel = taskTelemetry(ct, childSnap.status, ct.assignee ? (childSnap.members?.[ct.assignee] || null) : null);
          const gk = collectTaskChildSwarmIds(childSnap, ct, childNode);
          gk.forEach((id) => claimedChildIds.add(id));
          br.tasks.push({
            name: ct.name, title: graphTaskTitle(ct), bucket: cb, subtitle: (sup || byp) ? stWord : graphTaskSubtitle(ct, stWord),
            modelTag: tel.modelTag, modelBadge: tel.modelBadge, hostTag: tel.hostTag, hostFull: tel.hostFull,
            witnessPips: tel.witnessPips, tokenLabel: mTok > 0 ? formatTokens(mTok) : '',
            durationLabel: tel.durationLabel, genLabel: tel.genLabel, isRetry: tel.isRetry,
            dock: gk.length ? buildDockFromChildIds(`${childId}:${ct.name}`, gk, childSnap, childNode, usageIdx, depthBudget - 1, nextSeen) : null,
          });
        }
      }
      const orphanIds = (childNode?.children || []).map((c) => c?.summary?.swarm_id).filter((cid) => cid && !claimedChildIds.has(cid));
      if (orphanIds.length) br.orphanDock = buildDockFromChildIds(`${childId}:__orphans`, orphanIds, childSnap || parentSw, childNode, usageIdx, depthBudget - 1, nextSeen);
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
    const v = view(), graphId = `swarm:${sw.swarm_id}`;
    const selKey = v.selectedSwarmItem ? `${v.selectedSwarmItem.kind}:${v.selectedSwarmItem.id}` : null;
    const [progressStyle, scope] = [N.ui?.getProgressStyle?.() || 'breakout', v.graphScope === 'workspace' ? 'workspace' : 'swarm'];
    const [orientation, iconPack, uiScale] = [ensureGraph()?.getOrientation?.() || N.ui?.getGraphOrientation?.() || 'TD', N.ui?.getModelIconPack?.() || 'physics', N.ui?.getUIScale?.() || 'auto'];
    const [remoteRun, awaitingTasks] = [isRemoteSwarm(sw), (sw.status || '') === 'active' && !tasks.length && !Object.keys(sw.tasks || {}).length];
    const localPlan = awaitingTasks && !remoteRun && sw.planner === 'cogitamus';
    const proposal = localPlan && Array.isArray(sw.plan_preview) ? sw.plan_preview : [];
    const previewKey = localPlan ? JSON.stringify(proposal) : '';
    const [readyLen, modelsLen, treeKeyRaw] = [Array.isArray(v.activeSwarmReady) ? v.activeSwarmReady.length : 0, Array.isArray(v.models) ? v.models.length : 0, v.swarmTreeKey || ''];
    const svgEl = qs('swarm-svg'), svgMounted = !svgEl || typeof svgEl.children?.length !== 'number' || svgEl.children.length > 0;
    const gc = graphModelCache;
    let [usageSig, childSig, subExpSig, foldExpSig] = [null, null, null, null];
    const getUsageSig = () => (usageSig === null ? (usageSig = usagePayloadSig ? usagePayloadSig(v.swarmUsage) : '') : usageSig);
    const getChildSig = () => (childSig === null ? (childSig = computeChildCacheSig(v.childSwarmCache)) : childSig);
    const getSubExpSig = () => {
      if (subExpSig !== null) return subExpSig;
      const entries = v.subSwarmExpanded instanceof Map ? Array.from(v.subSwarmExpanded.entries()) : Object.entries(v.subSwarmExpanded || {});
      return (subExpSig = entries.sort((a, b) => a[0].localeCompare(b[0])).map(([k, val]) => `${k}=${val ? 1 : 0}`).join(','));
    };
    const getFoldExpSig = () => (foldExpSig === null ? (foldExpSig = C.sortedKeys?.(v.foldedDoneExpanded)?.join(',') || '') : foldExpSig);
    const scalarMeta = {
      graphId, swRef: sw, boardSeq: sw.board_seq || 0, updatedAt: sw.updated_at || '', status: sw.status || '',
      title: sw.title || '', goal: sw.goal_purpose || '', previewKey, tasksRef: sw.tasks, tasksLen: tasks.length,
      accordsRef: sw.accords, accordsLen: accords.length, membersRef: sw.members, attentionRef: sw.attention,
      readyRef: v.activeSwarmReady, readyLen, progressStyle, scope, orientation, iconPack, uiScale,
      treeRef: v.swarmTree, treeKeyRaw, swarmsRef: v.swarms, modelsRef: v.models, modelsLen,
    };
    if (
      gc && Object.keys(scalarMeta).every((k) => gc[k] === scalarMeta[k])
      && (gc.usageRef === v.swarmUsage || getUsageSig() === gc.usageSig)
      && (!(v.childSwarmCache instanceof Map) ? gc.childRef === v.childSwarmCache : getChildSig() === gc.childSig)
      && (!(v.subSwarmExpanded instanceof Map) ? gc.subExpRef === v.subSwarmExpanded : getSubExpSig() === gc.subExpSig)
      && (!(v.foldedDoneExpanded instanceof Set) ? gc.foldExpRef === v.foldedDoneExpanded : getFoldExpSig() === gc.foldExpSig)
    ) return applyCachedGraphModel(selKey, immediate, svgMounted);
    const readyKey = readyLen ? v.activeSwarmReady.join(',') : '';
    const attnKey = (sw.attention || []).filter((a) => a && a.pending).map((a) => `${a.id}:${a.kind || ''}:${a.task_name || ''}:${a.member_name || ''}:${a.summary || ''}:${a.detail || ''}:${a.questions?.[0]?.question || ''}`).join(',');
    const parentTreeNode = v.swarmTree ? findTreeNode(v.swarmTree, sw.swarm_id) : null;
    const treeChildrenByTask = new Map();
    for (const ch of (Array.isArray(parentTreeNode?.children) ? parentTreeNode.children : [])) {
      const [ptn, cid] = [ch?.summary?.parent_task_name, ch?.summary?.swarm_id];
      if (!ptn || !cid) continue;
      if (!treeChildrenByTask.has(ptn)) treeChildrenByTask.set(ptn, []);
      treeChildrenByTask.get(ptn).push(cid);
    }
    const [finalChildSig, finalSubExpSig, finalFoldExpSig, finalUsageSig] = [getChildSig(), getSubExpSig(), getFoldExpSig(), getUsageSig()];
    const treeKey = treeKeyRaw || (v.swarmTree ? `${v.swarmTreeRootId || ''}:${(parentTreeNode?.children || []).length}` : '');
    const modelsSig = (modelsSigCache.ref === v.models && modelsSigCache.len === modelsLen) ? modelsSigCache.sig
      : (modelsSigCache = { ref: v.models, len: modelsLen, sig: (v.models || []).map((m) => `${m?.model_enum || ''}:${m?.bucket_id || ''}:${m?.label || ''}:${m?.icon || ''}:${m?.provider_family || ''}:${m?.quota_pct ?? ''}`).join(',') }).sig;
    const [liveHash, remoteHost] = [buildGraphLiveHash(sw, tasks, accords, v.activeSwarmReady), swarmHostLabel(sw)];
    const coordConv = remoteRun ? '' : String(sw.coordinator_conversation_id || '').trim();
    const coordMember = Object.values(sw.members || {}).find((m) => m?.role === 'coordinator') || null;
    const origin = resolveRootOrigin?.(sw, v) || null;
    const coordSig = `${remoteRun ? 1 : 0}:${remoteHost}:${coordConv}:${coordMember?.name || ''}:${coordMember?.state || ''}:${coordMember?.model_enum || ''}:${coordMember?.model_label || ''}:${sw.lineage?.depth || 0}:${sw.lineage?.parent_swarm_id || ''}:${sw.lineage?.root_swarm_id || ''}:${sw.lineage?.parent_member || ''}`;
    const originSig = origin ? `${origin.swarmId}:${origin.convId}:${origin.title}:${origin.status}` : '';
    const graphKey = [scalarMeta.graphId, scalarMeta.boardSeq, scalarMeta.updatedAt, scalarMeta.status, scalarMeta.title, scalarMeta.goal, previewKey, coordSig, originSig, progressStyle, scope, orientation, iconPack, uiScale, finalUsageSig, readyKey, attnKey, treeKey, finalChildSig, finalSubExpSig, finalFoldExpSig, tasks.length, accords.length, modelsSig, liveHash].join('#');
    const cacheMeta = { ...scalarMeta, usageRef: v.swarmUsage, usageSig: finalUsageSig, childRef: v.childSwarmCache, childSig: finalChildSig, subExpRef: v.subSwarmExpanded, subExpSig: finalSubExpSig, foldExpRef: v.foldedDoneExpanded, foldExpSig: finalFoldExpSig };
    if (gc && gc.graphKey === graphKey && gc.graphId === graphId) { Object.assign(gc, cacheMeta); return applyCachedGraphModel(selKey, immediate, svgMounted); }

    const [nodes, edges] = [[], []];
    const pushEdge = (from, to, kind, label, isBranchCondition = false) => edges.push({ key: `${from}->${to}:${kind}`, from, to, kind, label, isBranchCondition });
    const [lineage, usageIdx] = [lineageArg || computeSwarmLineage(sw), buildUsageIndex(v.swarmUsage)];
    const recoveringNames = collectRecoveringTaskNames(lineage);
    const taskById = new Map(Object.values(sw.tasks || {}).filter((t) => t?.task_id && t?.name).map((t) => [t.task_id, t.name]));
    const memberTaskCounts = new Map();
    for (const t of tasks) if (t.assignee) memberTaskCounts.set(t.assignee, (memberTaskCounts.get(t.assignee) || 0) + 1);
    let hasSubSwarmDock = false;
    const readySet = readyLen ? new Set(v.activeSwarmReady) : null;
    const attnIndex = buildAttentionIndex(sw, tasks);
    for (const t of tasks) {
      const taskAttn = resolveTaskAttention(t, attnIndex, lineage);
      const hasPendingAttn = Boolean(taskAttn);
      const { bucket, sup, byp, supTargets, bypTask, bypGate, bypRec, bypSup, isGhost, stWord } = describeTaskLineage(
        t, hasPendingAttn, lineage, { readyList: v.activeSwarmReady }
      );
      const assigneeMember = t.assignee ? (sw.members?.[t.assignee] || null) : null;
      const tel = taskTelemetry(t, sw.status, assigneeMember);
      const isRecovering = Boolean((recoveringNames.has(t.name) || t.superseded_from) && (bucket === 'running' || bucket === 'pending'));
      const activityText = taskActivityText(t, assigneeMember, bucket, stWord, hasPendingAttn, tel.witnessPips, sw, readySet, bypGate, bypTask, isRecovering, taskAttn);
      const whyText = isGhost ? '' : computeTaskWhyText(t, sw, bucket, hasPendingAttn, lineage, taskById, readySet, attnIndex, taskAttn);
      const childIds = collectTaskChildSwarmIds(sw, t, parentTreeNode, treeChildrenByTask);
      const dock = childIds.length ? buildDockFromChildIds(t.name, childIds, sw, parentTreeNode, usageIdx, 4, new Set([sw.swarm_id])) : null;
      if (dock) hasSubSwarmDock = true;
      const childId = childIds[childIds.length - 1] || '', subSwarmBadge = (!dock && childId) ? formatSubSwarmBadge(sw, childId) : '';
      const memberTok = t.assignee ? (usageIdx.byMember.get(t.assignee) || 0) : 0, childTokSum = childIds.reduce((s, cid) => s + subtreeTokenTotal(cid, null, usageIdx), 0);
      const displayTok = memberTok + childTokSum, tokenLabel = displayTok > 0 ? formatTokens(displayTok) : '';
      const sharedCount = t.assignee ? (memberTaskCounts.get(t.assignee) || 1) : 1;
      const tokNotes = [childTokSum > 0 ? `worker ${formatTokens(memberTok)} + sub-swarms ${formatTokens(childTokSum)}` : '', sharedCount > 1 ? `shared across ${sharedCount} @${t.assignee} tasks` : ''].filter(Boolean);
      const modMetaName = tel.modelDisplay || tel.modelBadge?.fullLabel || tel.modelTag;
      const telParts = [tel.hostTag ? `Host: ${tel.hostFull || tel.hostTag} (Comlink)` : '', modMetaName ? `Model: ${modMetaName}` : '', tel.durationLabel ? `Duration: ${tel.durationLabel}` : '', `Gen: ${tel.genLabel} (${tel.isRetry ? 'retry ' : ''}attempt ${tel.genNum})`].filter(Boolean);
      const subtitle = (sup || (bucket === 'superseded' && supTargets.length)) ? stWord : (byp || bucket === 'bypassed') ? (bypGate ? `Bypassed · ${bypGate}` : bypTask ? `Bypassed · ${bypTask}` : 'Bypassed') : isGhost ? stWord : graphTaskSubtitle(t, stWord);
      const lineageTip = sup ? `\nRecovered by ${sup.name} (${formatStatusLabel(sup.status).toLowerCase()}); not blocking progress.${t.assignee ? `\nOriginal assignee: @${t.assignee}` : ''}`
        : (bucket === 'superseded' && supTargets.length) ? `\nSuperseded by ${supTargets.join(', ')}; not blocking progress.`
        : bypRec ? `\nReplaced by live recovery lane via ${bypRec}${bypSup ? ` (supersedes ${bypSup})` : ''}.`
        : (bucket === 'bypassed' && (bypGate || bypTask)) ? `\nBypassed by ${bypGate ? `Accord ${bypGate}` : bypTask}; not blocking progress.` : '';
      const nodeConvId = remoteRun ? '' : tel.convId;
      const tooltip = [`${t.name} — ${t.assignee ? `@${t.assignee} · ` : ''}${tel.isRetry ? `${tel.genLabel} · ` : ''}${stWord}${lineageTip}`, telParts.length ? `\n${telParts.join(' · ')}` : '', tel.witnessPips.length ? `\nWitnesses: ${tel.witnessPips.map((p) => `@${p.name} (${p.state})`).join(', ')}` : '', displayTok > 0 ? `\nTokens: ${tokenLabel}${tokNotes.length ? ` (${tokNotes.join('; ')})` : ''}` : '', childIds.length ? `\nChild swarms: ${childIds.length} (click dock below to expand inline)` : '', t.purpose ? `\n${trim(t.purpose, 140)}` : '', nodeConvId ? '\nDouble-click to open chat' : ''].join('');
      nodes.push({ key: `task:${t.name}`, kind: 'task', id: t.name, shape: 'rect', dense: true, title: graphTaskTitle(t), subtitle, activityText, whyText, assigneeLabel: t.assignee ? `@${t.assignee}` : '', tooltip, bucket, status: t.status || '', isGhost, needsInput: hasPendingAttn, isRecovering, convId: nodeConvId, modelTag: tel.modelTag, modelBadge: tel.modelBadge, modelQuotaText: tel.quotaText, hostTag: tel.hostTag, hostFull: tel.hostFull, witnessPips: tel.witnessPips, tokenLabel, durationLabel: tel.durationLabel, genLabel: tel.genLabel, isRetry: tel.isRetry, subSwarmId: dock ? '' : childId, subSwarmBadge, dock });
    }
    for (const a of accords) {
      const [isSealed, win] = [isSealedAccordPrivacy(a.privacy), accordWinner(a)];
      const sub = win ? `Winner: ${win}` : `${accordVoterCount(a)}/${(a.voters || []).length} voted`;
      nodes.push({ key: `accord:${a.gate_id}`, kind: 'accord', id: a.gate_id, shape: 'hex', accordType: isSealed ? 'sealed' : 'public', title: a.gate_id, subtitle: sub, bucket: accordBucket(a), tooltip: `Accord ${a.gate_id} (${isSealed ? 'Sealed Paillier' : 'Public'}) — ${sub}` });
    }
    let [hasHandoff, hasEvidence, hasGate] = [false, false, false];
    for (const a of accords) for (const evTask of (a.evidence_tasks || [])) { hasEvidence = true; pushEdge(`task:${evTask}`, `accord:${a.gate_id}`, 'evidence', 'evidence'); }
    for (const t of tasks) {
      for (const dep of taskUpstreamDeps(t, taskById)) { hasHandoff = true; const b = Boolean(dep.outcome && dep.outcome !== 'accepted'); pushEdge(`task:${dep.name}`, `task:${t.name}`, 'handoff', b ? dep.outcome : '', b); }
      for (const gd of (t.gate_deps || [])) { hasGate = true; const l = gd.option_id || ''; pushEdge(`accord:${gd.gate_id}`, `task:${t.name}`, 'gate', l || 'gate', Boolean(l)); }
    }
    const legend = [hasHandoff && { swatch: '<span class="leg-line"></span>', label: 'Task handoff' }, hasEvidence && { swatch: '<span class="leg-line dot"></span>', label: 'Evidence attestation' }, (hasGate || accords.length) && { swatch: '<span class="leg-hex"></span>', label: 'Accord gate' }, hasSubSwarmDock && { swatch: '<span class="leg-line dot"></span>', label: 'Child swarm dock' }].filter(Boolean);
    const coordTel = coordMember ? resolveModelTelemetryCached(coordMember, v.models) : null;
    const coordBadge = coordTel?.modelBadge || null;
    const coordQuota = coordTel?.quotaText || '';
    const coordTok = coordMember?.name ? (usageIdx.byMember.get(coordMember.name) || 0) : (usageIdx.byMember.get('coordinator') || 0);
    const isChild = (sw.lineage?.depth || 0) > 0 && Boolean(sw.lineage?.parent_swarm_id || sw.lineage?.root_swarm_id);
    const mkSpecialNode = (key, kind, id, extra) => ({ key, kind, id, shape: 'rect', dense: true, noCluster: true, ...extra });
    const buildOriginNode = () => {
      const canOpen = !remoteRun && Boolean(origin.convId);
      return mkSpecialNode(`origin:${origin.swarmId}`, 'origin', origin.swarmId, {
        title: 'Originating', subtitle: trim(origin.title, 28), bucket: origin.status === 'completed' ? 'ok' : (origin.status === 'active' ? 'waiting' : 'pending'),
        status: origin.status === 'completed' ? 'accepted' : 'waiting', convId: canOpen ? origin.convId : '', openChatOnSelect: canOpen, alwaysShowHop: canOpen,
        tooltip: canOpen ? `Open originating conversation\n${origin.title}` : `Originating swarm (read-only)\n${origin.title}`,
        hopLabel: canOpen ? `Open originating conversation (${origin.title})` : '', tokenLabel: 'Root swarm', durationLabel: canOpen ? 'Open chat' : (remoteHost || 'Read-only'),
      });
    };
    const buildCoordNode = () => {
      const canOpen = !remoteRun && Boolean(coordConv), bucket = sw.status === 'completed' ? 'ok' : (sw.status === 'cancelled' || sw.status === 'pruned') ? 'pending' : coordMember?.state === 'working' ? 'running' : 'waiting';
      return mkSpecialNode(`coordinator:${sw.swarm_id}`, 'coordinator', sw.swarm_id, {
        title: 'Coordinator', subtitle: isChild && sw.lineage?.parent_member ? `@${sw.lineage.parent_member}` : 'Orchestrator',
        tooltip: [canOpen ? `Open coordinator conversation${coordMember?.name ? ` (@${coordMember.name})` : ''}` : `Coordinator on ${remoteHost || 'remote machine'} (read-only)${coordMember?.name ? ` · @${coordMember.name}` : ''}`, sw.title || '', sw.goal_purpose ? trim(sw.goal_purpose, 140) : ''].filter(Boolean).join('\n'),
        bucket, status: bucket === 'ok' ? 'accepted' : (bucket === 'running' ? 'active' : 'waiting'), convId: canOpen ? coordConv : '', openChatOnSelect: canOpen, alwaysShowHop: canOpen,
        hopLabel: canOpen ? 'Open coordinator conversation' : '', modelBadge: coordBadge, modelTag: coordBadge?.text, modelQuotaText: coordQuota, tokenLabel: coordTok > 0 ? formatTokens(coordTok) : '', durationLabel: canOpen ? 'Open chat' : (remoteHost || 'Read-only'),
      });
    };
    let anchorKey = '';
    if (nodes.length > 0 && !awaitingTasks && (coordConv || remoteRun)) {
      const nodeKeys = new Set(nodes.map((n) => n.key)), hasIncoming = new Set(edges.filter((e) => nodeKeys.has(e.from) && nodeKeys.has(e.to)).map((e) => e.to));
      const rootTargets = nodes.filter((n) => !hasIncoming.has(n.key)), coordNode = buildCoordNode();
      nodes.unshift(coordNode);
      for (const rt of rootTargets) pushEdge(coordNode.key, rt.key, 'dispatch', '');
      anchorKey = coordNode.key;
    } else if (awaitingTasks) {
      // Local sketch is never inserted into the swarm's authoritative tasks.
      const goalNode = mkSpecialNode(`goal:${sw.swarm_id}`, 'goal', sw.swarm_id, {
        title: sw.title || sw.goal_purpose || 'New plan', subtitle: 'Provisional · planning', status: 'pending', bucket: 'pending',
        tooltip: [coordConv ? 'Open coordinator conversation' : (sw.title || 'Waiting for the first step'), sw.goal_purpose ? trim(sw.goal_purpose, 140) : ''].filter(Boolean).join('\n'),
        convId: coordConv, openChatOnSelect: Boolean(coordConv), alwaysShowHop: Boolean(coordConv), hopLabel: coordConv ? 'Open coordinator conversation' : '',
        modelBadge: coordBadge, modelTag: coordBadge?.text, modelQuotaText: coordQuota, durationLabel: coordConv ? 'Open chat' : (remoteRun ? (remoteHost || 'Read-only') : ''),
      });
      nodes.push(goalNode);
      const steps = localPlan ? proposal : String(sw.goal_purpose || sw.title || '').split(/\s*(?:[.;\n]+|\band\b)\s*/i).map((p) => p.trim()).filter(Boolean).slice(0, 4).map((purpose) => ({ purpose }));
      const keys = new Map();
      steps.forEach((step, idx) => {
        const key = `preview:${idx}`, purpose = localPlan ? step.purpose.replace(/^Read only\.\s*/i, '') : step.purpose;
        nodes.push({ key, kind: 'preview', shape: 'rect', dense: true, title: trim(purpose, 80), subtitle: localPlan ? 'Provisional · Cogitamus' : 'Provisional', tooltip: [step.purpose, step.acceptance].filter(Boolean).join('\n'), status: 'pending', bucket: 'pending', noCluster: true });
        const parents = (step.depends_on || []).map((name) => keys.get(name)).filter(Boolean);
        if (!parents.length) pushEdge(goalNode.key, key, 'preview', '');
        for (const parent of parents) pushEdge(parent, key, 'preview', '');
        if (step.name) keys.set(step.name, key);
      });
      anchorKey = goalNode.key;
    } else if (!nodes.length && (coordConv || remoteRun)) {
      const coordNode = buildCoordNode(); nodes.push(coordNode); anchorKey = coordNode.key;
    }
    if (anchorKey && origin && (origin.convId || remoteRun)) { const originNode = buildOriginNode(); nodes.unshift(originNode); pushEdge(originNode.key, anchorKey, 'origin', ''); }
    const provisional = nodes.some((node) => node.kind === 'preview') || nodes.some((node) => node.kind === 'goal');
    const model = { graphId, nodes, edges, legend, emptyText: 'No steps to display.',
      graphPaint: provisional || tasks.length ? { swarmId: sw.swarm_id, kind: provisional ? 'provisional' : 'authoritative' } : null };
    graphModelCache = { graphKey, graphId, selKey, hasUpdated: true, model, ...cacheMeta };
    ensureGraph().update({ ...model, selectedKey: selKey }, { immediate: immediate || provisional || Boolean(gc?.model?.graphPaint?.kind === 'provisional') });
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
    const listAttnIndex = buildAttentionIndex(sw, tasks);
    const taskHtml = shownTasks.map((t) => {
      const { bucket, sup, byp, supTargets, bypTask, bypGate, bypRec, isGhost, stWord } = describeTaskLineage(t, Boolean(resolveTaskAttention(t, listAttnIndex, lineage)), lineage, { trimSup: 22 });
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
    clearGraphModelCache, filteredSwarmItems, humanizeTaskTitle, swarmProgressRingHtml, stripeClassForBucket, hMetricsHtml, shortHexEdge, memberModelBadgeHtml, stepSegClassForBucket, stepSegHtml, decorateStepSegment, decorateStepBar, findStepSegmentForTask, resolveTaskFromStepSegment, markStepSegment, clearStepMarks, setWsGraphFocus, setWsGraphLayout, openWorkspaceGraph, refreshWorkspaceGraph, scheduleWorkspaceGraphRefresh, setGraphScope, syncOverviewBoardControls, renderSwarmStepBar, renderBoardHeaderBar, renderSwarmOverview, resolveChildSummary, formatSubSwarmBadge, buildUsageIndex, toggleSubSwarmDock, toggleFoldedDoneDock, validTimestamp, compactHostTag, isReviewDissent, taskDurationLabel, taskTelemetry, renderSwarmList,
  });
})(window);
