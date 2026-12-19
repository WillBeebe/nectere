// Health & Telemetry drawer: strictly lazy-fetched when expanded (zero polling when collapsed).
(function (root) {
  'use strict';
  const N = root.__nectere;
  if (!N) return;
  const C = N._swarmInternals;
  if (!C) return;

  const esc = (s) => (N.fmt?.esc ? N.fmt.esc(s) : String(s ?? '').replace(/[&<>"']/g, (ch) => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
  }[ch])));
  const domQs = (id) => {
    if (typeof document === 'undefined' && !root.document) return null;
    return N.fmt?.qs ? N.fmt.qs(id) : root.document?.getElementById?.(id) || null;
  };
  const hideEl = (id, hidden = true) => {
    if (typeof id === 'string' && N.dom?.hide) { N.dom.hide(id, hidden); return; }
    const el = typeof id === 'string' ? domQs(id) : id;
    if (el?.classList) el.classList.toggle('hidden', Boolean(hidden));
  };
  const tag = N.dom?.tag || ((t, cls, html = '', attrs = '') => `<${t}${cls ? ` class="${cls}"` : ''}${attrs ? ` ${attrs}` : ''}>${html}</${t}>`);
  const pill = N.dom?.pill || ((cls, txt, tip = '') => `<span class="pill ${cls}"${tip ? ` title="${esc(tip)}"` : ''}>${esc(txt)}</span>`);
  const kvGrid = N.dom?.kvGrid || ((rows, vCls = 'tnum', style = '') => tag('div', 'kv-grid', rows.map(([k, v, mono]) => {
    const cls = typeof mono === 'boolean' ? (mono ? ' mono' : ' tnum') : (vCls ? ` ${vCls}` : '');
    return `<div class="kv-k">${esc(k)}</div><div class="kv-v${cls}">${esc(String(v))}</div>`;
  }).join(''), style ? `style="${style}"` : ''));

  const POLL_MS = 15000;
  const DUR_BUCKETS = ['<=1ms', '<=5ms', '<=25ms', '<=100ms', '<=500ms', '<=2s', '<=10s', '<=60s', '>60s'];

  const state = {
    open: false,
    timer: null,
    inflight: null,
    fetching: false,
    reqSeq: 0,
    swarmId: '',
    swarmData: null,
    swarmErr: '',
    globalData: null,
    globalErr: '',
    lastUpdatedAt: 0,
  };

  const boundMenus = typeof WeakSet === 'function' ? new WeakSet() : null;
  let globalListenersBound = false;

  function syncSwarmNs() {
    if (!N.swarm || typeof N.swarm !== 'object') return;
    if (typeof N.swarm.openTelemetryDrawer !== 'function') {
      N.swarm.openTelemetryDrawer = openDrawer;
      N.swarm.closeTelemetryDrawer = closeDrawer;
      N.swarm.toggleTelemetryDrawer = toggleDrawer;
      N.swarm.refreshTelemetryDrawer = refreshNow;
      N.swarm.isTelemetryDrawerOpen = () => state.open;
    }
  }

  function isOccluded() {
    if (root.document?.hidden) return true;
    if (typeof N.api?.isHostOccluded === 'function' && N.api.isHostOccluded()) return true;
    return false;
  }

  function currentLocalSwarmId() {
    const v = C.view?.();
    const sw = v?.activeSwarm || null;
    const id = sw?.swarm_id || v?.selectedSwarmId || '';
    if (!id) return '';
    if (typeof C.isRemoteSwarm === 'function' && C.isRemoteSwarm(sw)) return '';
    return String(id);
  }

  function fmtLatencyMs(ms) {
    const n = Number(ms);
    if (!Number.isFinite(n) || n <= 0) return '0ms';
    if (n < 1) return '<1ms';
    if (n < 1000) return `${Math.round(n)}ms`;
    if (n < 60000) return `${(n / 1000).toFixed(2).replace(/\.?0+$/, '')}s`;
    const totalSec = Math.floor(n / 1000);
    const min = Math.floor(totalSec / 60);
    const sec = totalSec % 60;
    return `${min}m ${sec < 10 ? '0' : ''}${sec}s`;
  }

  function computeHistP95(hist) {
    if (!hist || !Number(hist.count)) return '—';
    const total = Number(hist.count);
    const target = Math.ceil(total * 0.95);
    const buckets = hist.buckets || {};
    let cum = 0;
    for (let i = 0; i < DUR_BUCKETS.length; i++) {
      const lbl = DUR_BUCKETS[i];
      cum += Number(buckets[lbl] || 0);
      if (cum >= target) return lbl;
    }
    if (Number(hist.max_ns) > 0) return fmtLatencyMs(Number(hist.max_ns) / 1e6);
    return '—';
  }

  function computeHistAvgMs(hist) {
    const cnt = Number(hist?.count || 0);
    const sumNs = Number(hist?.sum_ns || 0);
    return cnt > 0 ? (sumNs / cnt) / 1e6 : 0;
  }

  function topSlowestPhases(swTel) {
    if (!swTel || typeof swTel !== 'object') return [];
    const sumMap = swTel.task_phase_durations_sum_ms || {};
    const maxMap = swTel.task_phase_durations_max_ms || {};
    const keys = new Set([...Object.keys(sumMap), ...Object.keys(maxMap)]);
    const items = [];
    for (const k of keys) {
      const sumMs = Number(sumMap[k] || 0);
      const maxMs = Number(maxMap[k] || 0);
      if (sumMs > 0 || maxMs > 0) items.push({ phase: k, sumMs, maxMs });
    }
    items.sort((a, b) => (b.sumMs - a.sumMs) || (b.maxMs - a.maxMs) || a.phase.localeCompare(b.phase));
    return items.slice(0, 3);
  }

  function stopPoll() {
    if (state.timer !== null) {
      root.clearInterval?.(state.timer);
      state.timer = null;
    }
    if (state.inflight) {
      try { state.inflight.abort(); } catch (_) {}
      state.inflight = null;
    }
  }

  function startPoll() {
    stopPoll();
    if (!state.open || typeof root.setInterval !== 'function') return;
    state.timer = root.setInterval(() => {
      if (!state.open) {
        stopPoll();
        return;
      }
      if (isOccluded() || state.fetching) return;
      refreshNow({ background: true });
    }, POLL_MS);
  }

  async function fetchJsonEndpoint(url, signal) {
    if (typeof N.api?.fetch === 'function') {
      return N.api.fetch(url, { signal, timeoutMs: 10000 });
    }
    if (typeof root.fetch !== 'function') {
      throw new Error('fetch unavailable');
    }
    const resp = await root.fetch(url, signal ? { signal } : undefined);
    if (!resp || (resp.ok === false)) {
      throw new Error(`HTTP ${resp?.status || 500}`);
    }
    return resp.json();
  }

  async function refreshNow(_opts = {}) {
    if (!state.open) return null;
    const seq = ++state.reqSeq;
    if (state.inflight) {
      try { state.inflight.abort(); } catch (_) {}
      state.inflight = null;
    }
    const ctrl = typeof root.AbortController === 'function' ? new root.AbortController() : null;
    state.inflight = ctrl;
    state.fetching = true;
    const sid = currentLocalSwarmId();
    state.swarmId = sid;
    renderDrawer();

    const sig = ctrl?.signal;
    const globalReq = fetchJsonEndpoint('/api/telemetry', sig);
    const swarmReq = sid
      ? fetchJsonEndpoint(`/api/swarms/${encodeURIComponent(sid)}/telemetry`, sig)
      : Promise.resolve(null);

    const [globalRes, swarmRes] = await Promise.allSettled([globalReq, swarmReq]);
    if (!state.open || seq !== state.reqSeq) return null;

    state.inflight = null;
    state.fetching = false;
    state.lastUpdatedAt = Date.now();

    if (globalRes.status === 'fulfilled') {
      state.globalData = globalRes.value;
      state.globalErr = '';
    } else {
      state.globalErr = String(globalRes.reason?.message || globalRes.reason || 'Unavailable');
    }

    if (!sid) {
      state.swarmData = null;
      state.swarmErr = '';
    } else if (swarmRes.status === 'fulfilled') {
      state.swarmData = swarmRes.value;
      state.swarmErr = '';
    } else {
      state.swarmData = null;
      state.swarmErr = String(swarmRes.reason?.message || swarmRes.reason || 'Unavailable');
    }

    renderDrawer();
    return { global: state.globalData, swarm: state.swarmData };
  }

  function renderDrawer() {
    const drawer = domQs('swarm-telemetry-drawer');
    if (!drawer) return;
    if (!state.open) {
      hideEl(drawer, true);
      drawer.innerHTML = '';
      return;
    }
    drawer.classList.remove('hidden');

    const sid = state.swarmId || currentLocalSwarmId();
    const sw = state.swarmData;
    const gl = state.globalData;

    const topPhases = topSlowestPhases(sw);
    const phasesVal = !sid
      ? 'No local swarm selected'
      : state.swarmErr
        ? `Error: ${state.swarmErr}`
        : !sw
          ? (state.fetching ? 'Loading…' : '—')
          : topPhases.length
            ? topPhases.map((p, idx) => `#${idx + 1} ${p.phase}: ${fmtLatencyMs(p.sumMs)} (max ${fmtLatencyMs(p.maxMs)})`).join(' · ')
            : 'None recorded';

    const reclaimVal = !sid
      ? '—'
      : state.swarmErr
        ? `Error: ${state.swarmErr}`
        : !sw
          ? (state.fetching ? 'Loading…' : '—')
          : String(Number(sw.pending_reclaim_count ?? 0));

    const wd = gl?.watchdog || {};
    const wdVal = state.globalErr
      ? `Error: ${state.globalErr}`
      : !gl
        ? (state.fetching ? 'Loading…' : '—')
        : `${Number(wd.witness_rewokes ?? 0)} rewokes · ${Number(wd.witness_escalations ?? 0)} escalations`
          + ((wd.active_recoveries || wd.active_escalations)
            ? ` (${Number(wd.active_recoveries || 0)} rec / ${Number(wd.active_escalations || 0)} esc active)`
            : '');

    const wake = gl?.wake || {};
    const w2s = wake.wake_to_step || {};
    const w2sCount = Number(w2s.count || 0);
    const w2sP95 = computeHistP95(w2s);
    const wakeVal = state.globalErr
      ? `Error: ${state.globalErr}`
      : !gl
        ? (state.fetching ? 'Loading…' : '—')
        : w2sCount > 0
          ? `${w2sP95} (n=${w2sCount}, avg ${fmtLatencyMs(computeHistAvgMs(w2s))}, max ${fmtLatencyMs(Number(w2s.max_ns || 0) / 1e6)})`
          : '— (0 samples)';

    const nexum = gl?.nexum || {};
    const fd = nexum.flush_dirty || {};
    const fdCnt = Number(fd.count || 0);
    const fdErrs = Number(nexum.flush_dirty_errors || 0);
    const wal = nexum.wal_flush || {};
    const walCnt = Number(wal.count || 0);
    let flushVal = '—';
    if (state.globalErr) {
      flushVal = `Error: ${state.globalErr}`;
    } else if (!gl) {
      flushVal = state.fetching ? 'Loading…' : '—';
    } else {
      const fdText = fdCnt > 0
        ? `${fdCnt} flushes · p95 ${computeHistP95(fd)} · max ${fmtLatencyMs(Number(fd.max_ns || 0) / 1e6)}${fdErrs ? ` · ${fdErrs} err` : ''}`
        : `0 explicit${fdErrs ? ` (${fdErrs} err)` : ''}`;
      const walText = walCnt > 0
        ? ` · wal_flush ${walCnt} ops (p95 ${computeHistP95(wal)}, max ${fmtLatencyMs(Number(wal.max_ns || 0) / 1e6)})`
        : '';
      flushVal = `${fdText}${walText}`;
    }

    const updatedStr = state.lastUpdatedAt && N.fmt?.formatShortTime
      ? `Updated ${N.fmt.formatShortTime(new Date(state.lastUpdatedAt).toISOString())}`
      : (state.fetching ? 'Fetching…' : '15s poll');

    const headHtml = '<div style="display:flex;align-items:center;justify-content:space-between;gap:8px;margin-bottom:8px;flex-wrap:wrap;">'
      + `<div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;">`
      + `<span class="sub-heading" style="margin:0;">Health &amp; Telemetry</span>`
      + (sid ? pill('mono', sid) : pill('', 'global'))
      + `<span class="muted-text tnum" style="font-size:12px;">15s slow poll · ${esc(updatedStr)}</span>`
      + '</div>'
      + '<div style="display:flex;align-items:center;gap:6px;">'
      + `<button id="btn-telemetry-refresh" type="button" class="btn-ghost btn-sm" data-tel-action="refresh"${state.fetching ? ' disabled' : ''}>${state.fetching ? 'Refreshing…' : 'Refresh'}</button>`
      + '<button id="btn-telemetry-close" type="button" class="btn-ghost btn-sm" data-tel-action="close" aria-label="Close health and telemetry drawer">Close ×</button>'
      + '</div></div>';

    const rows = [
      ['Top slowest phases', phasesVal, false],
      ['PendingReclaimCount', reclaimVal, false],
      ['Watchdog rewokes / escalations', wdVal, false],
      ['WakeToStep p95', wakeVal, false],
      ['flushDirty', flushVal, false],
    ];
    drawer.innerHTML = headHtml + kvGrid(rows, 'tnum', 'margin-bottom:0;');
    drawer.onclick = (e) => {
      const btn = e?.target?.closest?.('[data-tel-action]') || (e?.target?.dataset?.telAction ? e.target : null);
      if (!btn) return;
      const act = btn.dataset?.telAction || btn.getAttribute?.('data-tel-action');
      if (act === 'close') closeDrawer();
      else if (act === 'refresh') refreshNow();
    };
  }

  function closeSwarmDetailsDrawerIfOpen() {
    const v = C.view?.();
    if (!v?.swarmDetailsOpen) return;
    if (C.hasStore?.()) C.dispatch?.(N.actions.uiUpdated({ swarmDetailsOpen: false }));
    else if (C.S) C.S.swarmDetailsOpen = false;
    hideEl('swarm-details-drawer', true);
    C.clearSwarmDetailsDrawer?.();
  }

  function openDrawer() {
    syncSwarmNs();
    N.ui?.closeAllPopovers?.();
    closeSwarmDetailsDrawerIfOpen();
    state.open = true;
    const menuBtn = domQs('menu-swarm-telemetry');
    if (menuBtn?.setAttribute) menuBtn.setAttribute('aria-expanded', 'true');
    startPoll();
    refreshNow();
    return true;
  }

  function closeDrawer() {
    syncSwarmNs();
    const wasOpen = state.open;
    state.open = false;
    state.reqSeq += 1;
    state.fetching = false;
    state.swarmData = null;
    state.swarmErr = '';
    state.globalData = null;
    state.globalErr = '';
    state.lastUpdatedAt = 0;
    stopPoll();
    const menuBtn = domQs('menu-swarm-telemetry');
    if (menuBtn?.setAttribute) menuBtn.setAttribute('aria-expanded', 'false');
    renderDrawer();
    return wasOpen;
  }

  function toggleDrawer(force) {
    const next = force === undefined ? !state.open : Boolean(force);
    return next ? openDrawer() : closeDrawer();
  }

  function syncTelemetryDrawerChrome() {
    syncSwarmNs();
    if (!state.open) {
      stopPoll();
      return;
    }
    const nextSid = currentLocalSwarmId();
    if (nextSid !== state.swarmId) {
      state.swarmId = nextSid;
      state.swarmData = null;
      state.swarmErr = '';
      refreshNow();
    } else {
      renderDrawer();
    }
  }

  function bindGlobalListeners() {
    if (globalListenersBound) return;
    globalListenersBound = true;
    const doc = root.document;
    if (doc && typeof doc.addEventListener === 'function') {
      doc.addEventListener('visibilitychange', () => {
        if (!state.open || isOccluded()) return;
        if (!state.lastUpdatedAt || Date.now() - state.lastUpdatedAt >= POLL_MS) {
          refreshNow({ background: true });
        }
      });
      doc.addEventListener('keydown', (e) => {
        if (state.open && e?.key === 'Escape') closeDrawer();
      });
    }
    if (typeof root.addEventListener === 'function') {
      root.addEventListener('pagehide', () => stopPoll());
    }
  }

  function bindTelemetryControls() {
    syncSwarmNs();
    bindGlobalListeners();
    const bindOnce = (id, handler) => {
      const el = domQs(id);
      if (!el || typeof el.addEventListener !== 'function') return;
      if (boundMenus) {
        if (boundMenus.has(el)) return;
        boundMenus.add(el);
      } else if (el.__telBound) {
        return;
      } else {
        el.__telBound = true;
      }
      el.addEventListener('click', handler);
    };
    bindOnce('menu-swarm-telemetry', () => toggleDrawer());
    bindOnce('menu-swarm-details', () => { if (state.open) closeDrawer(); });
  }

  const origRenderSwarmChrome = C.renderSwarmChrome;
  if (typeof origRenderSwarmChrome === 'function') {
    C.renderSwarmChrome = function renderSwarmChromeWithTelemetry(...args) {
      if (root.document || typeof document !== 'undefined') bindTelemetryControls();
      const res = origRenderSwarmChrome.apply(this, args);
      syncTelemetryDrawerChrome();
      return res;
    };
  }

  const api = {
    open: openDrawer,
    close: closeDrawer,
    toggle: toggleDrawer,
    refresh: refreshNow,
    isOpen: () => state.open,
    bind: bindTelemetryControls,
    computeHistP95,
    topSlowestPhases,
  };
  N.telemetryDrawer = api;
  Object.assign(C, {
    openTelemetryDrawer: openDrawer,
    closeTelemetryDrawer: closeDrawer,
    toggleTelemetryDrawer: toggleDrawer,
    refreshTelemetryDrawer: refreshNow,
    isTelemetryDrawerOpen: () => state.open,
    bindTelemetryControls,
    syncTelemetryDrawerChrome,
  });

  if (root.document || typeof document !== 'undefined') bindTelemetryControls();
})(window);
