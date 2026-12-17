(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const sr = (typeof window.__ANTIGRAVITY_SIDECAR_SEARCH__ === 'string' && window.__ANTIGRAVITY_SIDECAR_SEARCH__) || window.location.search || '';
  const parseQueryParams = (raw) => {
    const clean = String(raw || '');
    if (typeof URLSearchParams === 'function') {
      return new URLSearchParams(clean && !clean.startsWith('?') ? `?${clean}` : clean);
    }
    const map = Object.create(null);
    for (const kv of clean.replace(/^\?/, '').split('&')) {
      if (!kv) continue;
      const idx = kv.indexOf('=');
      let k = idx >= 0 ? kv.slice(0, idx) : kv;
      let v = idx >= 0 ? kv.slice(idx + 1) : '';
      try { k = decodeURIComponent(k); } catch (_) {}
      try { v = decodeURIComponent(v); } catch (_) {}
      if (k) map[k] = v;
    }
    return {
      get: (k) => (Object.prototype.hasOwnProperty.call(map, k) ? map[k] : null),
      set: (k, v) => { map[k] = String(v); },
      toString: () => Object.keys(map).map((k) => `${encodeURIComponent(k)}=${encodeURIComponent(map[k])}`).join('&'),
    };
  };
  const urlParams = parseQueryParams(sr);
  const isAuxView = urlParams.get('view') === 'aux';
  const initialSwarmId = (urlParams.get('swarm') || urlParams.get('swarm_id') || '').trim();
  const initialSubTab = (urlParams.get('subtab') || urlParams.get('tab') || '').trim().toLowerCase();
  const initialTaskName = (urlParams.get('task') || '').trim();
  const currentConvId = () => window.sidecar?.conversationId || urlParams.get('conversationId') || '';

  async function rawFetch(path, opts = {}) {
    if (window.sidecar?.fetch) return window.sidecar.fetch(path, opts);
    const headers = { ...(opts.headers || {}) };
    if (opts.body !== undefined && !headers['Content-Type']) headers['Content-Type'] = 'application/json';
    const tok = urlParams.get('token');
    if (tok) headers['X-Sidecar-Token'] = tok;
    return fetch(path, { ...opts, headers });
  }

  const MAX_BG_CONCURRENT = 3;
  let bgInFlight = 0;
  const bgQueue = [];
  const abortErr = () => (typeof DOMException !== 'undefined'
    ? new DOMException('The operation was aborted.', 'AbortError')
    : Object.assign(new Error('The operation was aborted.'), { name: 'AbortError' }));
  function drainBgQueue() {
    while (bgInFlight < MAX_BG_CONCURRENT && bgQueue.length) {
      const next = bgQueue.shift();
      if (!next.cancelled) next.start();
    }
  }
  function scheduleBg(fn, signal) {
    if (signal?.aborted) return Promise.reject(abortErr());
    return new Promise((resolve, reject) => {
      const entry = { cancelled: false, start: null };
      const onAbort = () => {
        entry.cancelled = true;
        const idx = bgQueue.indexOf(entry);
        if (idx >= 0) bgQueue.splice(idx, 1);
        reject(abortErr());
      };
      entry.start = () => {
        signal?.removeEventListener('abort', onAbort);
        if (entry.cancelled || signal?.aborted) {
          reject(abortErr());
          return drainBgQueue();
        }
        bgInFlight += 1;
        Promise.resolve().then(fn).then(resolve, reject).finally(() => {
          bgInFlight = Math.max(0, bgInFlight - 1);
          drainBgQueue();
        });
      };
      if (bgInFlight < MAX_BG_CONCURRENT) return entry.start();
      signal?.addEventListener('abort', onAbort, { once: true });
      bgQueue.push(entry);
    });
  }
  function createTimeoutSignal(callerSignal, timeoutMs) {
    if (typeof AbortController === 'undefined') return { signal: callerSignal, cleanup: () => {}, timedOut: () => false };
    const ac = new AbortController();
    let [didTimeout, timer] = [false, null];
    const onAbort = () => ac.abort();
    if (callerSignal?.aborted) {
      ac.abort();
      return { signal: ac.signal, cleanup: () => {}, timedOut: () => false };
    }
    callerSignal?.addEventListener('abort', onAbort, { once: true });
    if (timeoutMs > 0) timer = setTimeout(() => { didTimeout = true; ac.abort(); }, timeoutMs);
    return {
      signal: ac.signal, timedOut: () => didTimeout,
      cleanup: () => {
        if (timer) clearTimeout(timer);
        timer = null;
        callerSignal?.removeEventListener('abort', onAbort);
      },
    };
  }
  const ETAG_CACHE_MAX = 64;
  const ETAG_CACHE_MAX_BYTES = 16 * 1024 * 1024;
  const DETAIL_CACHE_MAX = 32;
  const etagCache = new Map();
  let etagCacheBytes = 0;
  const detailCache = new Map();
  const detailInFlight = new Map();
  const swarmBoardSeqs = new Map();

  function estimatePayloadBytes(val, headers) {
    const cl = headers ? Number(readRespHeader(headers, 'Content-Length')) : 0;
    if (Number.isFinite(cl) && cl > 0) return cl;
    if (val === null || val === undefined) return 8;
    if (typeof val === 'string') return val.length * 2 + 16;
    if (typeof val !== 'object') return 16;
    let bytes = 0;
    let visited = 0;
    const stack = [val];
    while (stack.length && visited < 2000) {
      const cur = stack.pop();
      visited += 1;
      if (cur === null || cur === undefined) { bytes += 8; continue; }
      if (typeof cur === 'string') { bytes += cur.length * 2 + 16; continue; }
      if (typeof cur !== 'object') { bytes += 16; continue; }
      if (Array.isArray(cur)) {
        bytes += 32 + cur.length * 8;
        const cap = Math.min(cur.length, 64);
        for (let i = 0; i < cap; i += 1) stack.push(cur[i]);
      } else {
        const keys = Object.keys(cur);
        bytes += 48 + keys.length * 24;
        const cap = Math.min(keys.length, 64);
        for (let i = 0; i < cap; i += 1) stack.push(cur[keys[i]]);
      }
    }
    return bytes;
  }
  function etagCacheDelete(key) {
    const prev = etagCache.get(key);
    if (!prev) return false;
    etagCacheBytes = Math.max(0, etagCacheBytes - (prev.bytes || 0));
    return etagCache.delete(key);
  }
  function etagCacheSet(key, entry) {
    if (!key || !entry) return entry;
    etagCacheDelete(key);
    const bytes = Number(entry.bytes || 0);
    if (bytes > ETAG_CACHE_MAX_BYTES) return entry;
    etagCache.set(key, entry);
    etagCacheBytes += bytes;
    while (etagCache.size > ETAG_CACHE_MAX || (etagCacheBytes > ETAG_CACHE_MAX_BYTES && etagCache.size > 1)) {
      const oldestKey = etagCache.keys().next().value;
      if (oldestKey === undefined) break;
      etagCacheDelete(oldestKey);
    }
    return entry;
  }
  function lruMapGet(cacheMap, key) {
    if (!(cacheMap instanceof Map) || !key) return null;
    const entry = cacheMap.get(key);
    if (!entry) return null;
    if (typeof cacheMap.touch === 'function') {
      cacheMap.touch(key);
    } else {
      cacheMap.delete(key);
      cacheMap.set(key, entry);
    }
    return entry;
  }
  function lruMapSet(cacheMap, key, entry, maxEntries) {
    if (!(cacheMap instanceof Map) || !key) return entry;
    cacheMap.delete(key);
    cacheMap.set(key, entry);
    while (cacheMap.size > maxEntries) cacheMap.delete(cacheMap.keys().next().value);
    return entry;
  }
  function readRespHeader(headers, name) {
    if (!headers) return '';
    if (typeof headers.get === 'function') {
      return String(headers.get(name) || headers.get(name.toLowerCase()) || '');
    }
    const lo = name.toLowerCase();
    for (const k of Object.keys(headers)) {
      if (k.toLowerCase() === lo) return String(headers[k] || '');
    }
    return '';
  }
  function getKnownSwarmBoardSeq(sid) {
    let seq = swarmBoardSeqs.has(sid) ? swarmBoardSeqs.get(sid) : -1;
    const st = N.store?.getState?.();
    if (st) {
      const act = st.active?.swarm?.swarm_id === sid ? st.active.swarm : st.active?.byId?.[sid];
      if (act && act.board_seq !== undefined) seq = Math.max(seq, Number(act.board_seq || 0));
      const sum = st.swarms?.summaryById?.[sid];
      if (sum && sum.board_seq !== undefined) seq = Math.max(seq, Number(sum.board_seq || 0));
    } else if (N.state?.activeSwarm?.swarm_id === sid && N.state.activeSwarm.board_seq !== undefined) {
      seq = Math.max(seq, Number(N.state.activeSwarm.board_seq || 0));
    }
    return seq;
  }
  function invalidateDetailCacheForSwarm(sid, newBoardSeq) {
    if (!sid) return;
    for (const [k, entry] of detailCache.entries()) {
      if (entry && entry.swarmId === sid && (newBoardSeq === undefined || entry.boardSeq < newBoardSeq)) {
        detailCache.delete(k);
      }
    }
  }
  function noteSwarmBoardSeq(sid, nextSeq) {
    if (!sid || nextSeq === undefined || nextSeq === null) return;
    const num = Number(nextSeq);
    if (!Number.isFinite(num)) return;
    const prev = swarmBoardSeqs.get(sid);
    if (prev !== undefined && num > prev) {
      invalidateDetailCacheForSwarm(sid, num);
    }
    if (prev === undefined || num > prev) {
      lruMapSet(swarmBoardSeqs, sid, num, 256);
    }
  }

  async function api(path, opts = {}) {
    const isHigh = opts.priority === 'high' || String(opts.method || 'GET').toUpperCase() !== 'GET';
    const timeoutMs = opts.timeoutMs !== undefined ? Number(opts.timeoutMs) : 15000;
    const { priority: _p, timeoutMs: _t, signal: callerSignal, etag: useEtagOpt, ...forwardOpts } = opts;
    const useEtag = Boolean(useEtagOpt) && String(opts.method || 'GET').toUpperCase() === 'GET';
    const urlKey = String(path || '');
    const exec = async () => {
      const { signal, cleanup, timedOut } = createTimeoutSignal(callerSignal, timeoutMs);
      try {
        const cachedEntry = useEtag ? lruMapGet(etagCache, urlKey) : null;
        let fetchOpts = forwardOpts;
        if (cachedEntry?.etag) {
          const headers = forwardOpts.headers ? { ...forwardOpts.headers } : {};
          if (!headers['If-None-Match'] && !headers['if-none-match']) {
            headers['If-None-Match'] = cachedEntry.etag;
          }
          fetchOpts = { ...forwardOpts, headers };
        }
        const resp = await rawFetch(path, { ...fetchOpts, ...(signal ? { signal } : {}) });
        if (useEtag && resp.status === 304) {
          N.ui?.setAuthExpired?.(false);
          if (cachedEntry) {
            const respEtag = readRespHeader(resp.headers, 'ETag') || cachedEntry.etag;
            etagCacheSet(urlKey, { etag: respEtag, data: cachedEntry.data, bytes: cachedEntry.bytes || 0 });
            return { _notModified: true, data: cachedEntry.data };
          }
          return { _notModified: true, data: null };
        }
        const data = await resp.json().catch(() => ({}));
        if (!resp.ok) {
          const msg = resp.status === 401
            ? 'Sidecar session credentials expired.' : N.fmt.redactPaths(data.error || `Request failed (${resp.status})`);
          if (resp.status === 401) N.ui?.setAuthExpired?.(true);
          throw Object.assign(new Error(msg), { status: resp.status });
        }
        N.ui?.setAuthExpired?.(false);
        if (useEtag) {
          const respEtag = readRespHeader(resp.headers, 'ETag');
          if (respEtag) etagCacheSet(urlKey, { etag: respEtag, data, bytes: estimatePayloadBytes(data, resp.headers) });
          else etagCacheDelete(urlKey);
        }
        if (data?.swarm?.swarm_id && data.swarm.board_seq !== undefined) {
          noteSwarmBoardSeq(data.swarm.swarm_id, data.swarm.board_seq);
        }
        return data;
      } catch (err) {
        if (timedOut() && !callerSignal?.aborted) throw Object.assign(new Error('Request timed out'), { name: 'TimeoutError' });
        throw err;
      } finally { cleanup(); }
    };
    return isHigh ? exec() : scheduleBg(exec, callerSignal);
  }
  async function fetchSwarmDetailItem(kind, swarmId, itemName, opts = {}) {
    const sid = String(swarmId || '').trim();
    const name = String(itemName || '').trim();
    if (!sid || !name) return null;
    const curSeq = opts?.boardSeq !== undefined && opts.boardSeq !== null
      ? Number(opts.boardSeq)
      : getKnownSwarmBoardSeq(sid);
    if (Number.isFinite(curSeq) && curSeq >= 0) noteSwarmBoardSeq(sid, curSeq);
    const effectiveSeq = Number.isFinite(curSeq) && curSeq >= 0 ? curSeq : -1;
    const cacheKey = `${kind}\0${sid}\0${name}`;
    if (!opts?.force) {
      const cached = lruMapGet(detailCache, cacheKey);
      if (cached) {
        if (effectiveSeq > cached.boardSeq) {
          invalidateDetailCacheForSwarm(sid, effectiveSeq);
        } else {
          return cached.value;
        }
      }
    }
    const flightKey = `${cacheKey}\0${effectiveSeq}`;
    if (!opts?.signal && !opts?.force && detailInFlight.has(flightKey)) {
      return detailInFlight.get(flightKey);
    }
    const seg = kind === 'task' ? 'tasks' : 'members';
    const url = `/api/swarms/${encodeURIComponent(sid)}/${seg}/${encodeURIComponent(name)}`;
    const reqPromise = (async () => {
      try {
        const resp = await (N.api?.fetch || api)(url, {
          priority: 'high',
          ...(opts?.signal ? { signal: opts.signal } : {}),
        });
        const item = resp && typeof resp === 'object' ? (resp[kind] ?? null) : null;
        if (item && typeof item === 'object') {
          const curKnown = getKnownSwarmBoardSeq(sid);
          if (curKnown <= effectiveSeq) {
            lruMapSet(detailCache, cacheKey, { swarmId: sid, boardSeq: effectiveSeq, value: item }, DETAIL_CACHE_MAX);
          }
          return item;
        }
        return null;
      } catch (_) {
        return null;
      } finally {
        if (detailInFlight.get(flightKey) === reqPromise) detailInFlight.delete(flightKey);
      }
    })();
    if (!opts?.signal && !opts?.force) detailInFlight.set(flightKey, reqPromise);
    return reqPromise;
  }
  const fetchSwarmTaskDetail = (swarmId, taskName, opts = {}) => fetchSwarmDetailItem('task', swarmId, taskName, opts);
  const fetchSwarmMemberDetail = (swarmId, memberName, opts = {}) => fetchSwarmDetailItem('member', swarmId, memberName, opts);
  const postJson = (path, body = {}) => (N.api?.fetch || api)(path, { method: 'POST', body: JSON.stringify(body) });
  let cachedDriver = null;
  let driverPromise = null;
  function isSidecarHosted() {
    const sc = window.sidecar;
    if (!sc) return false;
    if (sc.isHosted === false) return false;
    if (cachedDriver?.capabilities?.supports_aux_pane === false) return false;
    return typeof sc.isHosted === 'boolean' ? sc.isHosted : true;
  }
  async function getDriver(opts = {}) {
    const force = Boolean(opts && opts.force);
    if (!force && cachedDriver) return cachedDriver;
    if (!force && driverPromise) return driverPromise;
    driverPromise = (N.api?.fetch || api)('/api/driver', { priority: 'high', signal: opts?.signal })
      .then((d) => {
        if (d && typeof d === 'object') cachedDriver = d;
        return d;
      })
      .finally(() => { driverPromise = null; });
    return driverPromise;
  }
  function getTranscript(convId, opts = {}) {
    const clean = String(convId || '').trim();
    if (!clean) return Promise.reject(new Error('conversationId is required'));
    const qsStr = buildQS([['limit', opts?.limit]]);
    return (N.api?.fetch || api)(`/api/transcripts/${encodeURIComponent(clean)}${qsStr}`, {
      priority: 'high',
      signal: opts?.signal,
    });
  }

  const TX_STYLE_ID = 'nectere-transcript-viewer-styles';
  const TX_DIALOG_ID = 'nectere-transcript-dialog';
  const txState = {
    convId: '',
    reqSeq: 0,
    ac: null,
    pollTimer: null,
    autoRefresh: true,
    loading: false,
    error: '',
    data: null,
    driver: null,
  };

  function ensureTranscriptViewerStyles() {
    if (typeof document === 'undefined' || !document.head || typeof document.createElement !== 'function') return;
    if (document.getElementById(TX_STYLE_ID)) return;
    const style = document.createElement('style');
    style.id = TX_STYLE_ID;
    style.textContent = [
      '.tx-dialog { width: min(840px, 94vw); max-height: 86vh; padding: 0; border: 1px solid var(--line-card, #30363d); background: var(--surface-card, #161b22); color: var(--ink-fg, #e6edf3); }',
      '.tx-shell { display: flex; flex-direction: column; max-height: 86vh; min-height: 260px; }',
      '.tx-head { display: flex; align-items: flex-start; justify-content: space-between; gap: 12px; padding: 14px 16px; border-bottom: 1px solid var(--line, #30363d); background: var(--surface-secondary, #1c2128); }',
      '.tx-head-main { min-width: 0; flex: 1 1 auto; display: flex; flex-direction: column; gap: 4px; }',
      '.tx-title-row { display: flex; align-items: center; flex-wrap: wrap; gap: 8px; min-width: 0; }',
      '.tx-title { margin: 0; font-size: var(--text-lg, 15px); font-weight: 650; color: var(--ink-fg, #e6edf3); word-break: break-word; }',
      '.tx-sub { font-size: var(--text-xs, 12px); color: var(--ink-muted, #8b949e); display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }',
      '.tx-actions { display: flex; align-items: center; flex-wrap: wrap; gap: 6px; flex-shrink: 0; }',
      '.tx-body { flex: 1 1 auto; overflow-y: auto; padding: 14px 16px; display: flex; flex-direction: column; gap: 10px; background: var(--surface-content, #0d1117); }',
      '.tx-item { border: 1px solid var(--line-card, #30363d); border-left: 3px solid var(--accent-primary, #58a6ff); border-radius: var(--radius-sm, 6px); padding: 10px 12px; background: var(--surface-card, #161b22); display: flex; flex-direction: column; gap: 6px; }',
      '.tx-item.role-user { border-left-color: var(--info-fg, #58a6ff); }',
      '.tx-item.role-assistant { border-left-color: var(--ok-hue, #3fb950); }',
      '.tx-item.role-tool { border-left-color: var(--warn-hue, #d29922); }',
      '.tx-item.role-system { border-left-color: var(--err-hue, #f85149); }',
      '.tx-item-head { display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 6px; font-size: var(--text-xs, 12px); color: var(--ink-secondary, #adbac7); }',
      '.tx-item-tags { display: flex; align-items: center; flex-wrap: wrap; gap: 6px; }',
      '.tx-item-text { margin: 0; font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: var(--text-xs, 12px); line-height: 1.5; white-space: pre-wrap; word-break: break-word; color: var(--ink-fg, #e6edf3); }',
      '.tx-empty { padding: 24px 12px; text-align: center; font-size: var(--text-sm, 13px); color: var(--ink-muted, #8b949e); }',
      '.tx-err { padding: 10px 12px; border-radius: var(--radius-sm, 6px); border-left: 3px solid var(--err-hue, #f85149); background: var(--err-tint, rgba(248, 81, 73, 0.12)); color: var(--err-fg, #ffa198); font-size: var(--text-xs, 12px); display: flex; align-items: center; justify-content: space-between; gap: 8px; }',
    ].join('\n');
    document.head.appendChild(style);
  }

  function stopTranscriptPolling() {
    if (txState.pollTimer) {
      clearInterval(txState.pollTimer);
      txState.pollTimer = null;
    }
    if (txState.ac) {
      try { txState.ac.abort(); } catch (_) {}
      txState.ac = null;
    }
  }

  function isTranscriptDialogOpen(dlg) {
    return Boolean(dlg && (dlg.open || (typeof dlg.getAttribute === 'function' && dlg.getAttribute('open') !== null)));
  }

  function closeTranscriptViewer() {
    stopTranscriptPolling();
    txState.data = null;
    txState.error = '';
    const bodyEl = typeof document !== 'undefined' ? document.getElementById('tx-viewer-body') : null;
    if (bodyEl) bodyEl.innerHTML = '';
    const dlg = typeof document !== 'undefined' ? document.getElementById(TX_DIALOG_ID) : null;
    if (dlg) {
      if (dlg.open && typeof dlg.close === 'function') dlg.close();
      else if (typeof dlg.removeAttribute === 'function') dlg.removeAttribute('open');
    }
  }

  function copyTranscriptText() {
    const data = txState.data;
    if (!data) return;
    const header = `${data.title || data.conversation_id} (${data.driver || 'driver'} · ${data.status || 'unknown'})`;
    const body = (Array.isArray(data.items) ? data.items : []).map((it) => {
      const label = [it.role || 'event', it.kind, it.tool_name, it.status].filter(Boolean).join(' · ');
      return `[${label}]${it.timestamp ? ` (${it.timestamp})` : ''}\n${it.text || ''}`;
    }).join('\n\n');
    const full = `${header}\n${'='.repeat(Math.min(header.length, 60))}\n\n${body || '(no transcript items)'}`;
    if (typeof navigator !== 'undefined' && navigator.clipboard?.writeText) {
      Promise.resolve(navigator.clipboard.writeText(full)).then(
        () => N.ui?.showToast?.('Transcript copied to clipboard.', { variant: 'ok', durationMs: 2200 }),
        () => N.ui?.showToast?.('Could not copy transcript to clipboard.', { variant: 'warn' })
      );
    } else {
      N.ui?.showToast?.('Clipboard unavailable in this browser context.', { variant: 'warn' });
    }
  }

  function renderTranscriptViewer() {
    const dlg = typeof document !== 'undefined' ? document.getElementById(TX_DIALOG_ID) : null;
    if (!dlg) return;
    const tr = txState.data;
    const safeFmt = N.fmt || {};
    const safeEsc = typeof safeFmt.esc === 'function' ? safeFmt.esc : (s) => String(s || '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
    const safeRedact = typeof safeFmt.redactPaths === 'function' ? safeFmt.redactPaths : (s) => String(s || '');
    const escClean = (v) => safeEsc(safeRedact(v));

    const titleEl = document.getElementById('tx-viewer-title');
    const pillsEl = document.getElementById('tx-viewer-pills');
    const subEl = document.getElementById('tx-viewer-sub');
    const bodyEl = document.getElementById('tx-viewer-body');
    const autoBtn = document.getElementById('btn-tx-autorefresh');
    const copyBtn = document.getElementById('btn-tx-copy');

    const convId = tr?.conversation_id || txState.convId;
    const driver = txState.driver;
    const driverName = tr?.driver && tr.driver !== driver?.name
      ? tr.driver
      : driver?.display_name || driver?.name || 'driver';
    const titleText = tr?.title ? safeRedact(tr.title) : safeRedact(convId);
    if (titleEl) {
      titleEl.textContent = titleText || 'Conversation Transcript';
      titleEl.title = convId || '';
    }
    if (pillsEl) {
      const pills = [pill('pill-info', driverName)];
      if (tr?.status) pills.push(pill('', tr.status));
      pillsEl.innerHTML = pills.join('');
    }
    if (subEl) {
      const items = Array.isArray(tr?.items) ? tr.items : [];
      const parts = [
        `<span class="mono">${escClean(convId)}</span>`,
        `<span class="tnum">${items.length} item${items.length === 1 ? '' : 's'}</span>`,
      ];
      if (tr?.updated_at && typeof safeFmt.formatShortTime === 'function') {
        parts.push(`<span class="tnum">Updated ${safeEsc(safeFmt.formatShortTime(tr.updated_at))}</span>`);
      }
      subEl.innerHTML = parts.join('');
    }
    if (autoBtn) {
      autoBtn.setAttribute('aria-pressed', String(txState.autoRefresh));
      autoBtn.classList.toggle('active', txState.autoRefresh);
      autoBtn.textContent = txState.autoRefresh ? 'Auto: On' : 'Auto: Off';
    }
    if (copyBtn) copyBtn.disabled = !tr;
    if (!bodyEl) return;

    const errBanner = txState.error
      ? `<div class="tx-err" role="alert"><span>${escClean(txState.error)}</span>${btnHtml('btn-secondary btn-sm', 'id="btn-tx-retry"', 'Retry')}</div>`
      : '';
    if (txState.loading && !tr) {
      bodyEl.innerHTML = `${errBanner}<div class="tx-empty">Loading transcript…</div>`;
    } else {
      const items = Array.isArray(tr?.items) ? tr.items : [];
      if (!items.length) {
        bodyEl.innerHTML = `${errBanner}<div class="tx-empty">No transcript items recorded yet${tr?.status ? ` (${escClean(tr.status)})` : ''}.</div>`;
      } else {
        const prevAtBottom = (bodyEl.scrollHeight - bodyEl.scrollTop - bodyEl.clientHeight) < 48;
        bodyEl.innerHTML = errBanner + items.map((it) => {
          const role = String(it?.role || 'system').toLowerCase();
          const roleCls = (role === 'user' || role === 'assistant' || role === 'tool' || role === 'system')
            ? `role-${role}` : 'role-system';
          const tags = [
            pill('', it?.role || 'event'),
            it?.kind ? pill('', it.kind) : '',
            it?.tool_name ? pill('pill-warn', it.tool_name) : '',
            it?.status ? pill('', it.status) : '',
          ].filter(Boolean).join('');
          const tsRaw = it?.timestamp || '';
          const tsLabel = tsRaw && typeof safeFmt.formatShortTime === 'function' ? safeFmt.formatShortTime(tsRaw) : tsRaw;
          const tsHtml = tsLabel ? `<span class="tnum" title="${safeEsc(tsRaw)}">${safeEsc(tsLabel)}</span>` : '';
          const txt = String(it?.text || '').trim();
          const bodyHtml = txt ? `<pre class="tx-item-text">${escClean(txt)}</pre>` : '';
          return `<article class="tx-item ${roleCls}"><div class="tx-item-head"><div class="tx-item-tags">${tags}</div>${tsHtml}</div>${bodyHtml}</article>`;
        }).join('');
        if (prevAtBottom) bodyEl.scrollTop = bodyEl.scrollHeight;
      }
    }
    document.getElementById('btn-tx-retry')?.addEventListener('click', () => loadTranscriptIntoViewer(txState.convId, { manual: true }));
  }

  async function loadTranscriptIntoViewer(convId, opts = {}) {
    const clean = String(convId || '').trim();
    if (!clean) return;
    if (txState.ac) {
      try { txState.ac.abort(); } catch (_) {}
    }
    const ac = typeof AbortController !== 'undefined' ? new AbortController() : null;
    txState.ac = ac;
    const reqSeq = ++txState.reqSeq;
    if (!txState.data || txState.data.conversation_id !== clean || opts.manual) {
      txState.loading = true;
      txState.error = '';
      renderTranscriptViewer();
    }
    try {
      const [tr, drv] = await Promise.all([
        getTranscript(clean, { signal: ac?.signal }),
        txState.driver ? Promise.resolve(txState.driver) : getDriver({ signal: ac?.signal }).catch(() => null),
      ]);
      if (reqSeq !== txState.reqSeq) return;
      txState.data = tr || { conversation_id: clean, items: [] };
      if (drv) txState.driver = drv;
      txState.error = '';
    } catch (err) {
      if (err?.name === 'AbortError' || reqSeq !== txState.reqSeq) return;
      txState.error = err?.message || 'Failed to load conversation transcript.';
    } finally {
      if (reqSeq === txState.reqSeq) {
        txState.loading = false;
        if (txState.ac === ac) txState.ac = null;
        renderTranscriptViewer();
      }
    }
  }

  function ensureTranscriptDialog() {
    if (typeof document === 'undefined' || !document.body || typeof document.createElement !== 'function') return null;
    ensureTranscriptViewerStyles();
    let dlg = document.getElementById(TX_DIALOG_ID);
    if (dlg) return dlg;
    dlg = document.createElement('dialog');
    dlg.id = TX_DIALOG_ID;
    dlg.className = 'modal-dialog tx-dialog';
    dlg.setAttribute('aria-labelledby', 'tx-viewer-title');
    dlg.innerHTML = [
      '<div class="tx-shell">',
      '  <header class="tx-head">',
      '    <div class="tx-head-main">',
      '      <div class="tx-title-row"><h2 id="tx-viewer-title" class="tx-title">Transcript</h2><span id="tx-viewer-pills" class="tx-item-tags"></span></div>',
      '      <div id="tx-viewer-sub" class="tx-sub"></div>',
      '    </div>',
      '    <div class="tx-actions">',
      '      <button id="btn-tx-autorefresh" type="button" class="btn-secondary btn-sm active" aria-pressed="true">Auto: On</button>',
      '      <button id="btn-tx-refresh" type="button" class="btn-secondary btn-sm">Refresh</button>',
      '      <button id="btn-tx-copy" type="button" class="btn-secondary btn-sm">Copy</button>',
      '      <button id="btn-tx-close" type="button" class="btn-ghost btn-icon" aria-label="Close transcript viewer">✕</button>',
      '    </div>',
      '  </header>',
      '  <div id="tx-viewer-body" class="tx-body"></div>',
      '</div>',
    ].join('');
    document.body.appendChild(dlg);
    dlg.addEventListener('click', (e) => {
      if (e.target === dlg) closeTranscriptViewer();
    });
    dlg.addEventListener('cancel', (e) => {
      e.preventDefault();
      closeTranscriptViewer();
    });
    document.getElementById('btn-tx-close')?.addEventListener('click', closeTranscriptViewer);
    document.getElementById('btn-tx-refresh')?.addEventListener('click', () => loadTranscriptIntoViewer(txState.convId, { manual: true }));
    document.getElementById('btn-tx-copy')?.addEventListener('click', copyTranscriptText);
    document.getElementById('btn-tx-autorefresh')?.addEventListener('click', () => {
      txState.autoRefresh = !txState.autoRefresh;
      renderTranscriptViewer();
    });
    return dlg;
  }

  function openTranscriptViewer(convId, opts = {}) {
    const clean = String(convId || '').trim();
    if (!clean) return false;
    const dlg = ensureTranscriptDialog();
    if (!dlg) return false;
    stopTranscriptPolling();
    const sameConv = txState.convId === clean;
    txState.convId = clean;
    if (!sameConv) {
      txState.data = null;
      txState.error = '';
    }
    if (opts && typeof opts.autoRefresh === 'boolean') txState.autoRefresh = opts.autoRefresh;
    if (!isTranscriptDialogOpen(dlg)) {
      if (typeof dlg.showModal === 'function') dlg.showModal();
      else if (typeof dlg.setAttribute === 'function') dlg.setAttribute('open', 'open');
    }
    renderTranscriptViewer();
    void loadTranscriptIntoViewer(clean, { manual: true });
    txState.pollTimer = setInterval(() => {
      if (!isTranscriptDialogOpen(dlg)) return stopTranscriptPolling();
      const paused = Boolean(
        N.visibility?.isPaused?.() ||
        (typeof document !== 'undefined' && (
          document.hidden ||
          document.documentElement?.getAttribute?.('data-ui-paused') === '1' ||
          document.documentElement?.getAttribute?.('data-host-occluded') === '1'
        ))
      );
      if (!txState.autoRefresh || paused || txState.loading) return;
      void loadTranscriptIntoViewer(txState.convId);
    }, 3000);
    return true;
  }

  function openConversation(convId, opts = {}) {
    const clean = String(convId || '').trim();
    if (!clean) return;
    if (isSidecarHosted() && window.sidecar?.ui?.toggleConversation && !opts?.forceViewer) {
      return window.sidecar.ui.toggleConversation(clean, isAuxView ? { split: 'left' } : { split: 'right', replace: true });
    }
    if (openTranscriptViewer(clean, opts)) return;
    N.ui?.showToast('Open Nectere inside Antigravity or a browser to inspect conversations.', { variant: 'warn' });
  }
  function openWorkspaceFile(pathOrUri) {
    if (!pathOrUri) return false;
    const raw = String(pathOrUri).trim();
    const uri = raw.startsWith('file://') ? raw : `file://${raw}`;
    if (isSidecarHosted() && window.sidecar?.ui?.toggleAuxPane) {
      window.sidecar.ui.toggleAuxPane({ tabType: 'fileView', uri });
      return true;
    }
    let filePath = uri.replace(/^file:\/\//i, '');
    try { filePath = decodeURIComponent(filePath); } catch (_) {}
    filePath = filePath.replace(/\\/g, '/');
    if (/^\/[A-Za-z]:\//.test(filePath)) filePath = filePath.slice(1);
    const drv = String(cachedDriver?.name || cachedDriver?.capabilities?.model_profile || '').toLowerCase();
    const scheme = drv === 'cursor' ? 'cursor' : 'vscode';
    const deepUrl = `${scheme}://file/${encodeURI(filePath)}`;
    let opened = false;
    if (typeof window.open === 'function') {
      try {
        window.open(deepUrl, '_blank', 'noopener');
        opened = true;
      } catch (_) {}
    }
    if (typeof navigator !== 'undefined' && navigator.clipboard?.writeText) {
      Promise.resolve(navigator.clipboard.writeText(filePath)).catch(() => {});
    }
    const label = scheme === 'cursor' ? 'Cursor' : 'VS Code';
    N.ui?.showToast?.(
      opened ? `Opening in ${label}: ${N.fmt.redactPaths(filePath)}` : `Copied path: ${N.fmt.redactPaths(filePath)}`,
      { variant: 'info', durationMs: 2800 }
    );
    return opened;
  }
  function resolveOwnedPathUri(relPath, workspaceUris) {
    const clean = String(relPath || '').trim();
    if (!clean || /[*?[\]{}]/.test(clean)) return '';
    if (clean.startsWith('file://')) return clean;
    if (clean.startsWith('/')) return `file://${clean}`;
    const base = workspaceUris?.[0] || N.store?.getState?.().workspace?.uris?.[0] || N.state?.workspaceUris?.[0] || '';
    if (!base) return '';
    const trimmed = base.replace(/\/+$/, '');
    return `${trimmed.startsWith('file://') ? trimmed : `file://${trimmed}`}/${clean.replace(/^\.\/+/, '')}`;
  }
  function copyTextWithToast(text, okMsg, warnMsg) {
    if (typeof navigator !== 'undefined' && navigator.clipboard?.writeText) {
      return Promise.resolve(navigator.clipboard.writeText(text)).then(
        () => {
          N.ui?.showToast?.(okMsg, { variant: 'ok', durationMs: 2800 });
          return true;
        },
        () => {
          N.ui?.showToast?.(warnMsg, { variant: 'warn', durationMs: 3500 });
          return false;
        }
      );
    }
    N.ui?.showToast?.(warnMsg, { variant: 'warn', durationMs: 3500 });
    return Promise.resolve(false);
  }
  async function handoffToChat({ prompt, targetConvId = '', title = 'Nectere follow-up' }) {
    const cleanPrompt = String(prompt || '').trim();
    if (!cleanPrompt) return;
    if (!isSidecarHosted()) {
      return copyTextWithToast(
        cleanPrompt,
        'Copied prompt to clipboard — paste into your chat.',
        'Clipboard unavailable — copy the prompt manually.'
      );
    }
    const destConv = targetConvId || currentConvId();
    try {
      if (destConv) {
        if (window.sidecar?.agent?.sendMessage) await window.sidecar.agent.sendMessage(cleanPrompt, destConv);
        else await postJson('/_sidecar/send-message', { conversationId: destConv, message: cleanPrompt });
        openConversation(destConv);
        return N.ui?.showToast('Sent prompt to chat.', { variant: 'ok', durationMs: 2800 });
      }
      const created = window.sidecar?.agent?.startConversation
        ? await window.sidecar.agent.startConversation(cleanPrompt, title)
        : await postJson('/_sidecar/new-conversation', { message: cleanPrompt, title, workspaceUris: N.store?.getState?.().workspace?.uris || N.state?.workspaceUris || [] });
      const newId = created?.conversationId || created?.cascadeId || '';
      if (newId) openConversation(newId);
      N.ui?.showToast('Started conversation in chat.', { variant: 'ok', durationMs: 2800 });
    } catch (err) {
      if (isSidecarHosted() && window.sidecar?.ui?.addArtifactComment) {
        window.sidecar.ui.addArtifactComment({
          uri: 'sidecar://nectere/dag_runner/', comment: cleanPrompt, pageTitle: title, fallbackConversationId: destConv || undefined,
        });
        return N.ui?.showToast('Staged prompt as a note in your chat composer.', { variant: 'info', durationMs: 4000 });
      }
      return copyTextWithToast(
        cleanPrompt,
        'Copied prompt to clipboard — paste into your chat.',
        `Could not reach chat: ${N.fmt.redactPaths(err.message)}`
      );
    }
  }
  let lastTabTitle = '';
  function setTabTitle(title) {
    const next = title || 'Nectere';
    if (next === lastTabTitle) return;
    lastTabTitle = next;
    if (typeof document !== 'undefined') document.title = next;
    if (isSidecarHosted()) window.sidecar?.ui?.setTabTitle?.(next);
  }
  function requestCredentialRefresh() {
    if (isSidecarHosted() && window.sidecar?.auth?.requestCredentialRefresh) {
      window.sidecar.auth.requestCredentialRefresh();
      N.ui?.showToast('Requested credential refresh from Antigravity.', { variant: 'info', durationMs: 3500 });
    } else N.ui?.showToast('Reload the Nectere panel to refresh session credentials.', { variant: 'warn' });
  }
  const safeTry = (fn) => { try { fn(); } catch (_) {} };
  const safeDecode = (v) => { try { return decodeURIComponent(v); } catch (_) { return v; } };
  // Byte-for-byte mirror of Go internal/activeconv/workspace.go:NormalizeWorkspaceKey.
  function normalizeWorkspaceKey(raw) {
    let s = String(raw || '').trim();
    if (!s) return '';
    if (/^file:\/\//i.test(s)) {
      const rawPath = s.slice(7);
      try { s = new URL(s).pathname ? decodeURIComponent(new URL(s).pathname) : rawPath; }
      catch (_) { s = safeDecode(rawPath); }
      if (!String(s).trim()) return '';
    }
    s = s.replace(/\\/g, '/').replace(/\/+/g, '/');
    const [rooted, stack] = [s.startsWith('/'), []];
    for (const p of s.split('/')) {
      if (!p || p === '.') continue;
      if (p === '..') {
        if (stack.length && stack[stack.length - 1] !== '..') stack.pop();
        else if (!rooted) stack.push('..');
      } else stack.push(p);
    }
    s = (rooted ? '/' : '') + stack.join('/') || (rooted ? '/' : '.');
    return s !== '/' ? s.replace(/\/+$/, '') : s;
  }
  const genTabId = (p) => (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function')
    ? crypto.randomUUID() : `${p}-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;

  function createEventStream({ onEvent, onStatus, getSwarmId, getStreamFilter, onReconnect }) {
    const tabId = genTabId('tab');
    const normalizeFilter = (raw) => {
      if (!raw) return { query: '', key: '*' };
      const rawList = typeof raw === 'string'
        ? raw.split(',') : (Array.isArray(raw.swarmIds) ? raw.swarmIds : String(raw.swarmId || '').split(','));
      const ids = Array.from(new Set(rawList.map((v) => String(v || '').trim()).filter(Boolean))).sort();
      if (ids.length > 64) return { query: '', key: '*' };
      const rawWs = typeof raw === 'object' ? String(raw.ws ?? raw.rawWs ?? '').trim() : '';
      const ws = rawWs === '*' ? '*' : normalizeWorkspaceKey(rawWs);
      if (!ids.length && !ws) return { query: '', key: '*' };
      const query = [
        ids.length && `swarm_id=${ids.map(encodeURIComponent).join(',')}`,
        ws && `ws=${ws === '*' ? '*' : encodeURIComponent(ws)}`,
        raw.runId && `run_id=${encodeURIComponent(raw.runId)}`,
        (ids.length && typeof raw === 'object' && raw.includeNew) && 'include_new=1',
      ].filter(Boolean).join('&');
      return { query, key: query || '*' };
    };
    const readInitFilter = () => normalizeFilter(typeof getStreamFilter === 'function' ? getStreamFilter() : getSwarmId?.());
    const initF = readInitFilter();
    const st = {
      filter: initF, desired: initF, bc: null, ac: null, reader: null, stopped: true, paused: false,
      retryMs: 1500, leader: false, lid: '', lTs: 0, myTs: 0, lastSeen: 0, gap: false, status: 'polling',
    };
    const timers = { retry: null, disc: null, takeover: null, hb: null, wd: null, filter: null };
    const isLive = () => !st.stopped && !st.paused && !document.hidden;
    const isHigher = (tA, iA, tB, iB) => (tA !== tB ? tA < tB : String(iA) < String(iB));
    const postMsg = (msg) => safeTry(() => st.bc?.postMessage({ ...msg, from: tabId }));
    const postClaim = (type) => postMsg({ type, claimTs: st.myTs, mode: st.status, ts: Date.now() });
    const safeCancel = (r) => safeTry(() => r?.cancel?.()?.catch?.(() => {}));
    const clearLid = () => Object.assign(st, { lid: '', lTs: 0 });
    const clearT = (k) => {
      if (timers[k]) (k === 'hb' || k === 'wd' ? clearInterval : clearTimeout)(timers[k]);
      timers[k] = null;
    };
    const setLater = (k, ms, fn) => {
      clearT(k);
      timers[k] = setTimeout(() => { timers[k] = null; fn(); }, ms);
    };
    const flushGap = () => {
      if (!st.gap) return;
      st.gap = false;
      safeTry(() => onReconnect?.(st.filter));
    };
    const syncStatus = (mode, broadcast = false) => {
      st.status = mode;
      onStatus(mode);
      if (broadcast && st.leader && st.bc) postMsg({ type: 'status', mode, ts: Date.now() });
      else if (mode === 'sse') flushGap();
    };
    const abortConn = () => {
      clearT('retry');
      safeCancel(st.reader);
      st.reader = null;
      const c = st.ac;
      st.ac = null;
      if (c) safeTry(() => c.abort());
    };
    const resignLeader = () => {
      const was = st.leader;
      st.leader = false;
      clearLid();
      ['disc', 'takeover', 'hb', 'wd'].forEach(clearT);
      abortConn();
      if (was && st.bc) postMsg({ type: 'resign', ts: Date.now() });
    };
    const scheduleTakeover = (minMs, jitterMs) => {
      if (!timers.takeover) setLater('takeover', minMs + Math.floor(Math.random() * jitterMs), () => {
        if (isLive() && !st.leader && !st.lid) becomeLeader(Date.now());
      });
    };
    const scheduleReconnect = (overrideMs = null) => {
      if (st.stopped || st.paused || !st.leader || timers.retry) return;
      syncStatus('polling', true);
      const hasOverride = typeof overrideMs === 'number' && overrideMs >= 0;
      const delay = hasOverride ? overrideMs : st.retryMs;
      st.retryMs = hasOverride ? 1500 : Math.min(12000, Math.floor(st.retryMs * 1.6));
      setLater('retry', delay, () => { if (isLive() && st.leader) connect(); });
    };
    const connect = async () => {
      if (!isLive() || !st.leader || st.ac) return;
      if (typeof AbortController === 'undefined') return syncStatus('polling', true);
      const ac = st.ac = new AbortController();
      let [localReader, customReconnectMs] = [null, null];
      try {
        const resp = await rawFetch(st.filter.query ? `/api/events?${st.filter.query}` : '/api/events', {
          method: 'GET', headers: { Accept: 'text/event-stream' }, signal: ac.signal,
        });
        if (!isLive() || !st.leader || st.ac !== ac) return;
        if (resp.status === 401) return N.ui?.setAuthExpired(true);
        const ct = String(resp.headers.get('content-type') || '').toLowerCase();
        if (!resp.ok || !ct.includes('text/event-stream') || !resp.body?.getReader) return;
        st.retryMs = 1500;
        syncStatus('sse', true);
        flushGap();
        localReader = st.reader = resp.body.getReader();
        const decoder = new TextDecoder();
        let decodeStream = true;
        const decodeChunk = (v) => {
          if (!decodeStream) return decoder.decode(v);
          try { return decoder.decode(v, { stream: true }); }
          catch (_) { decodeStream = false; return decoder.decode(v); }
        };
        let [buf, breakStream] = ['', false];
        while (isLive() && st.leader && st.ac === ac && !breakStream) {
          const { value, done } = await localReader.read();
          if (done) break;
          buf += decodeChunk(value);
          const frames = buf.split(/\r?\n\r?\n/);
          buf = frames.pop() || '';
          for (const frame of frames) {
            if (!frame) continue;
            let eventName = 'message';
            const dataLines = [];
            for (const line of frame.split(/\r?\n/)) {
              if (!line || line.startsWith(':')) continue;
              if (line.startsWith('event:')) eventName = line.slice(6).trim();
              else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim());
            }
            if (!dataLines.length) continue;
            let payload = {};
            try {
              const parsed = JSON.parse(dataLines.join('\n'));
              if (parsed && typeof parsed === 'object') payload = parsed;
            } catch (_) {}
            if (eventName === 'evicted' || eventName === 'recycle') {
              customReconnectMs = eventName === 'evicted'
                ? 15000 + Math.floor(Math.random() * 5000) : 300 + Math.floor(Math.random() * 400);
              breakStream = true;
              safeCancel(localReader);
              break;
            }
            if (st.bc && st.leader) postMsg({ type: 'event', eventName, payload });
            onEvent(eventName, payload);
          }
        }
      } catch (_) {
      } finally {
        if (st.reader === localReader) st.reader = null;
        safeCancel(localReader);
        if (st.ac === ac) st.ac = null;
        if (isLive() && st.leader) scheduleReconnect(customReconnectMs);
      }
    };
    const becomeLeader = (claimTs) => {
      if (!isLive()) return;
      ['disc', 'takeover', 'wd'].forEach(clearT);
      Object.assign(st, { leader: true, lid: tabId, myTs: claimTs || Date.now(), lTs: claimTs || Date.now(), lastSeen: Date.now() });
      if (st.bc) {
        postClaim('claim');
        timers.hb ||= setInterval(() => { if (isLive() && st.leader && st.bc) postClaim('heartbeat'); }, 4000);
      }
      connect();
    };
    const becomeFollower = (newLid, newTs, mode) => {
      ['disc', 'takeover', 'hb'].forEach(clearT);
      const wasLeader = st.leader;
      Object.assign(st, { leader: false, lid: newLid, lTs: newTs || 0, lastSeen: Date.now() });
      if (wasLeader) abortConn();
      if (mode) syncStatus(mode, false);
      if (!timers.wd && st.bc && !st.stopped && !st.paused) {
        timers.wd = setInterval(() => {
          if (!isLive() || st.leader || !st.bc || (Date.now() - st.lastSeen) <= 10500) return;
          clearLid();
          scheduleTakeover(150, 250);
        }, 3500);
      }
    };
    const beginDiscovery = () => {
      if (!isLive()) return;
      if (!st.bc) return becomeLeader(Date.now());
      if (timers.disc) return;
      clearLid();
      st.lastSeen = Date.now();
      postMsg({ type: 'hello', ts: Date.now() });
      setLater('disc', 180, () => { if (isLive() && !st.leader && !st.lid) becomeLeader(Date.now()); });
    };
    const onMsg = {
      hello: () => { if (st.leader && !st.paused && !document.hidden) postClaim('heartbeat'); },
      claim: (msg) => {
        if (st.paused || document.hidden) return;
        const ts = Number(msg.claimTs || msg.ts || 0);
        if (!st.leader || isHigher(ts, msg.from, st.myTs, tabId)) becomeFollower(msg.from, ts, msg.mode);
        else postClaim('claim');
      },
      event: (msg) => {
        if (st.leader || st.paused || document.hidden) return;
        st.lastSeen = Date.now();
        if (!msg?.eventName) return;
        onEvent(msg.eventName, msg.payload || {});
      },
      status: (msg) => {
        if (st.leader || st.paused) return;
        st.lastSeen = Date.now();
        syncStatus(msg.mode || 'polling', false);
      },
      resign: (msg) => {
        if (st.leader || st.paused || document.hidden || (st.lid && st.lid !== msg.from)) return;
        clearLid();
        scheduleTakeover(80, 180);
      },
      nudge: () => {
        if (!isLive() || !st.leader || st.ac) return;
        st.retryMs = 1500;
        clearT('retry');
        connect();
      },
    };
    onMsg.heartbeat = onMsg.claim;
    const toggleChannel = (open) => {
      if (!open) {
        safeTry(() => st.bc?.close());
        return (st.bc = null);
      }
      if (st.bc || typeof BroadcastChannel === 'undefined') return st.bc;
      safeTry(() => {
        st.bc = new BroadcastChannel(`nectere-sse-v1:${window.location?.pathname || '/'}:${st.filter.key || '*'}`);
        st.bc.onmessage = (ev) => { if (ev.data && ev.data.from !== tabId && !st.stopped) onMsg[ev.data.type]?.(ev.data); };
      });
      return st.bc;
    };
    const applyFilterSwap = () => {
      if (st.stopped || st.desired.key === st.filter.key) return;
      Object.assign(st, { filter: st.desired, gap: true });
      resignLeader();
      toggleChannel(false);
      if (st.paused || document.hidden) return;
      st.retryMs = 1500;
      toggleChannel(true);
      beginDiscovery();
    };
    const setFilter = (nextFilter, opts = {}) => {
      const next = normalizeFilter(nextFilter);
      if (next.key === st.desired.key) return;
      st.desired = next;
      if (st.stopped) return (st.filter = next);
      clearT('filter');
      if (next.key === st.filter.key) return;
      if (opts?.immediate) return applyFilterSwap();
      setLater('filter', 350, applyFilterSwap);
    };
    return {
      start() {
        Object.assign(st, { stopped: false, paused: false, retryMs: 1500, filter: readInitFilter() });
        st.desired = st.filter;
        clearT('filter');
        toggleChannel(true);
        if (document.hidden) return (st.paused = true);
        if (st.leader) { if (!st.ac) connect(); }
        else beginDiscovery();
      },
      pause() {
        st.paused = true;
        clearT('filter');
        resignLeader();
        st.status = 'polling';
        onStatus('polling');
      },
      resume() {
        if (st.stopped) return this.start();
        if (!st.paused && (st.leader || st.lid)) return;
        Object.assign(st, { paused: false, retryMs: 1500 });
        if (st.desired.key !== st.filter.key) {
          Object.assign(st, { filter: st.desired, gap: true });
          toggleChannel(false);
        }
        toggleChannel(true);
        if (!document.hidden) beginDiscovery();
      },
      stop() {
        Object.assign(st, { stopped: true, paused: true, gap: false });
        clearT('filter');
        resignLeader();
        toggleChannel(false);
      },
      nudge() {
        if (!isLive()) return;
        if (st.leader) return onMsg.nudge();
        if (!st.bc) return becomeLeader(Date.now());
        if (st.lid) postMsg({ type: 'nudge', ts: Date.now() });
        else if (!timers.disc) beginDiscovery();
      },
      setFilter, setSwarmId: setFilter,
    };
  }

  function buildQS(entries) {
    const p = parseQueryParams('');
    for (const [k, v] of entries) if (v !== undefined && v !== null && v !== '' && v !== 0) p.set(k, String(v));
    const s = p.toString();
    return s ? `?${s}` : '';
  }

  const USAGE_MAX = N._storeInternals?.USAGE_CACHE_MAX || 64;
  const USAGE_INTERVAL_MS = 15_000;
  const usageTabId = genTabId('utab');
  const [usageInFlight, usageListeners] = [new Map(), new Set()];
  let [usageBc, usageBcAttempted] = [null, false];
  function getUsageChannel() {
    if (usageBc || usageBcAttempted || typeof BroadcastChannel === 'undefined') return usageBc;
    usageBcAttempted = true;
    safeTry(() => {
      usageBc = new BroadcastChannel(`nectere-usage-v1:${window.location?.pathname || '/'}`);
      usageBc.onmessage = (ev) => {
        const msg = ev?.data;
        if (!msg || msg.from === usageTabId || msg.type !== 'usage' || !msg.id || !msg.data) return;
        usageListeners.forEach((fn) => safeTry(() => fn(msg)));
      };
    });
    return usageBc;
  }
  function onUsageShare(fn) {
    if (typeof fn !== 'function') return () => {};
    getUsageChannel();
    usageListeners.add(fn);
    return () => usageListeners.delete(fn);
  }
  const lruGetUsage = lruMapGet;
  function lruSetUsage(cacheMap, id, entry, maxEntries = USAGE_MAX) {
    return lruMapSet(cacheMap, id, entry, maxEntries);
  }
  async function fetchUsageCached({
    cacheMap, kind, id, key, watermark = '', terminal = false, force = false, minActiveIntervalMs = USAGE_INTERVAL_MS, fetcher,
  }) {
    if (!id || typeof fetcher !== 'function') return { data: null, fromCache: false, fetched: false };
    getUsageChannel();
    const cached = lruGetUsage(cacheMap, id);
    if (!force && cached?.data) {
      const freshTerm = terminal && cached.key === key;
      const freshActive = !terminal && ((Boolean(watermark) && cached.watermark === watermark) || (Date.now() - Number(cached.at || 0)) < minActiveIntervalMs);
      if (freshTerm || freshActive) return { data: cached.data, fromCache: true, fetched: false };
    }
    const flightKey = `${kind}:${id}:${key}`;
    let p = usageInFlight.get(flightKey);
    if (!p) {
      p = (async () => {
        const data = await fetcher();
        const entry = { key, watermark: String(watermark || ''), data, at: Date.now() };
        if (data) {
          lruSetUsage(cacheMap, id, entry);
          safeTry(() => getUsageChannel()?.postMessage({ type: 'usage', from: usageTabId, kind, id, key, watermark: entry.watermark, data, at: entry.at }));
        }
        return data;
      })().finally(() => { if (usageInFlight.get(flightKey) === p) usageInFlight.delete(flightKey); });
      usageInFlight.set(flightKey, p);
    }
    return { data: await p, fromCache: false, fetched: true };
  }
  function createUsageSync({ kind, cacheKey, btnId, popId, colLabel, defaultKeySuffix = '', fetcher, onApply }) {
    let bound = false;
    const getCache = () => (N.state[cacheKey] instanceof Map ? N.state[cacheKey] : (N.state[cacheKey] = new Map()));
    return async ({ id, key, watermark, terminal, force = false }) => {
      if (!bound) {
        bound = true;
        onUsageShare((msg) => {
          if (msg?.kind !== kind || !msg.id || !msg.data) return;
          lruSetUsage(getCache(), msg.id, {
            key: msg.key || `${msg.id}${defaultKeySuffix}`, watermark: msg.watermark || '', data: msg.data, at: msg.at || Date.now(),
          });
          onApply(msg.id, msg.data, true);
        });
      }
      const cacheMap = getCache();
      if (!id) {
        onApply('', null, false);
        return N.fmt.renderTokenPopover(N.fmt.qs(btnId), N.fmt.qs(popId), null, colLabel);
      }
      const cached = lruGetUsage(cacheMap, id) || cacheMap.get(id);
      if (cached?.data) onApply(id, cached.data, false);
      try {
        const rep = (await fetchUsageCached({ cacheMap, kind, id, key, watermark, terminal, force, fetcher: () => fetcher(id) }))?.data;
        if (rep) onApply(id, rep, true);
      } catch (_) {}
    };
  }

  // Shared SVG/DOM utilities reused by 04_graph.js, 05_swarm.js, 07_boot.js.
  const esc = (s) => N.fmt.esc(s);
  const er = (v) => esc(N.fmt.redactPaths(v));
  const toggleSet = (set, key) => (set.has(key) ? set.delete(key) : set.add(key));
  const setAttrs = (el, attrs = {}) => {
    for (const [k, v] of Object.entries(attrs)) if (v !== undefined && v !== null) el.setAttribute(k, String(v));
    return el;
  };
  const svgEl = (tagName, attrs = {}, text = '') => {
    const el = setAttrs(document.createElementNS('http://www.w3.org/2000/svg', tagName), attrs);
    if (text) el.textContent = text;
    return el;
  };
  const tag = (name, cls, inner, attrs = '') => `<${name}${cls ? ` class="${cls}"` : ''}${attrs ? ` ${attrs}` : ''}>${inner}</${name}>`;
  const pill = (cls, txt, title = '') => tag('span', `pill${cls ? ` ${cls}` : ''}`, esc(txt), title ? `title="${esc(title)}"` : '');
  const btnHtml = (cls, attrs, label) => `<button type="button" class="${cls}"${attrs ? ` ${attrs}` : ''}>${label}</button>`;
  const optTag = (v, lbl, sel = false, tip = '') => `<option value="${esc(v)}"${sel ? ' selected' : ''}${tip ? ` title="${esc(tip)}"` : ''}>${esc(lbl)}</option>`;
  const hide = (id, hidden = true) => N.fmt.qs(id)?.classList.toggle('hidden', Boolean(hidden));
  const emptyHint = (msg, style = '') => tag('p', 'empty-hint', msg, style ? `style="${style}"` : '');
  const kvRows = (rows) => rows.filter(([, v]) => v !== undefined && v !== null && v !== '')
    .map(([k, v, cls]) => `<div class="kv-row"><span class="kv-k">${esc(k)}</span><span class="kv-v${cls ? ` ${cls}` : ''}">${v}</span></div>`).join('');
  const kvGrid = (rows, vCls = 'tnum', style = '') => tag('div', 'kv-grid', rows.map(([k, v, mono]) => {
    const cls = typeof mono === 'boolean' ? (mono ? ' mono' : ' tnum') : (vCls ? ` ${vCls}` : '');
    return `<div class="kv-k">${esc(k)}</div><div class="kv-v${cls}">${esc(String(v))}</div>`;
  }).join(''), style ? `style="${style}"` : '');
  const evRow = (left, right, detail, rCls = 'muted-text tnum') => tag('div', 'event-row',
    tag('div', 'event-head', `<span>${left}</span>${right ? tag('span', rCls, right) : ''}`) + (detail ? tag('div', 'event-detail', detail) : ''));
  const subList = (heading, html) => (html ? `${tag('div', 'sub-heading', heading)}${html}` : '');
  const flatRow = ({
    baseCls = 'flat-row', cls = '', attrs = '', leadHtml = '', title = '', titleHtml = '', sub = '', subHtml = '', subAttr = '', right = '',
  }) => tag('div', `${baseCls}${cls ? ` ${cls}` : ''}`,
    tag('div', 'flat-row-lead', `${leadHtml}${tag('div', 'flat-row-main',
      tag('div', 'flat-row-title', titleHtml || esc(title))
      + (subHtml ? tag('div', 'flat-row-sub tnum', subHtml, subAttr) : (sub ? tag('div', 'flat-row-sub tnum', esc(sub), subAttr) : ''))
    )}`) + right, attrs);
  const disclosure = (summary, innerHtml, extraHtml = '') => tag('details', 'disclosure-inline', `${tag('summary', 'disclosure-link', summary)}${innerHtml}${extraHtml}`);
  const diagCallout = (id, msgHtml, cls = '') => tag('div', `inspector-callout${cls ? ` ${cls}` : ''}`,
    `${msgHtml}${btnHtml('btn-secondary btn-sm', `id="${id}"`, 'Ask Antigravity to diagnose')}`);
  const syncElapsed = (id, startTs, endTs) => {
    const el = N.fmt.qs(id);
    if (!el) return;
    if (!startTs) return el.classList.add('hidden');
    Object.assign(el.dataset, { elapsedSince: startTs, elapsedEnd: endTs });
    el.textContent = N.fmt.elapsedBetween(startTs, endTs);
    el.classList.remove('hidden');
  };
  const delegateClick = (rootEl, routes, eventName = 'click', capture = false) => rootEl?.addEventListener(eventName, (e) => {
    for (const [sel, fn] of routes) {
      const hit = e.target?.closest?.(sel);
      if (hit) return fn(hit, e);
    }
  }, capture);
  function bindActivatedRows(rootEl, attr, onPick) {
    rootEl.querySelectorAll(`[${attr}]`).forEach((row) => {
      row.addEventListener('click', () => onPick(row));
      row.addEventListener('keydown', (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); onPick(row); } });
    });
  }
  function bindSeg(attr, dataKey, stateKey, onChange) {
    document.querySelectorAll(`[${attr}]`).forEach((btn) => btn.addEventListener('click', () => {
      N.state[stateKey] = btn.dataset[dataKey];
      document.querySelectorAll(`[${attr}]`).forEach((b) => {
        const active = b.dataset[dataKey] === N.state[stateKey];
        b.classList.toggle('active', active);
        b.setAttribute('aria-pressed', String(active));
      });
      onChange();
    }));
  }

  N.dom = {
    svgEl, setAttrs, kvRows, tag, pill, btnHtml, optTag, hide, emptyHint, kvGrid, evRow,
    subList, flatRow, disclosure, diagCallout, er, toggleSet, syncElapsed, delegateClick, bindActivatedRows, bindSeg,
  };
  N.api = {
    urlParams, isAuxView, initialSwarmId, initialSubTab, initialTaskName, currentConvId, isSidecarHosted,
    getCachedDriver: () => cachedDriver,
    fetch: api, postJson, getDriver, getTranscript, openTranscriptViewer, closeTranscriptViewer,
    openConversation, openWorkspaceFile, resolveOwnedPathUri, handoffToChat, setTabTitle,
    requestCredentialRefresh, createEventStream, normalizeWorkspaceKey, createUsageSync,
    getSwarmTree: (id) => api(`/api/swarms/${encodeURIComponent(id)}/tree`),
    fetchSwarmTaskDetail,
    fetchSwarmMemberDetail,
    invalidateSwarmDetailCache: (swarmId, boardSeq) => invalidateDetailCacheForSwarm(String(swarmId || '').trim(), boardSeq),
    clearEtagCache: () => { etagCache.clear(); etagCacheBytes = 0; },
    pruneSwarm: (id, { reason = '', keepPartial = true } = {}) => postJson(`/api/swarms/${encodeURIComponent(id)}/prune`, { reason, keep_partial: keepPartial }),
    verifySwarm: (id, { raw = false, recursive = false } = {}) => postJson(`/api/swarms/${encodeURIComponent(id)}/verify`, { raw, recursive }),
    skipTask: (swarmId, taskName, body = {}) => {
      const payload = { ...(body || {}) };
      if (payload.superseded_by === undefined && payload.supersededBy !== undefined) {
        payload.superseded_by = payload.supersededBy;
        delete payload.supersededBy;
      }
      return postJson(`/api/swarms/${encodeURIComponent(swarmId)}/tasks/${encodeURIComponent(taskName)}/skip`, payload);
    },
    cancelTask: (swarmId, taskName, body = {}) =>
      postJson(`/api/swarms/${encodeURIComponent(swarmId)}/tasks/${encodeURIComponent(taskName)}/cancel`, body || {}),
    holdTask: (swarmId, taskName, body = {}) =>
      postJson(`/api/swarms/${encodeURIComponent(swarmId)}/tasks/${encodeURIComponent(taskName)}/hold`, body || {}),
    resumeTask: (swarmId, taskName, body = {}) =>
      postJson(`/api/swarms/${encodeURIComponent(swarmId)}/tasks/${encodeURIComponent(taskName)}/resume`, body || {}),
    archiveSwarm: (swarmId, body = {}) => {
      const payload = typeof body === 'boolean' ? { archived: body } : { ...(body || {}) };
      return postJson(`/api/swarms/${encodeURIComponent(swarmId)}/archive`, payload);
    },
    getSwarmBlackboard: (id, o = {}) => api(`/api/swarms/${encodeURIComponent(id)}/blackboard${buildQS([
      ['kind', o.kind], ['domain', o.domain], ['status', o.status], ['file', o.file], ['since_seq', o.sinceSeq],
      ['limit', o.limit], ['include_ancestors', typeof o.includeAncestors === 'boolean' ? String(o.includeAncestors) : ''],
    ])}`),
    getSwarmUsage: (id, inc = true) => api(`/api/swarms/${encodeURIComponent(id)}/usage${inc ? '?include_children=true' : ''}`),
    fetchUsageCached, lruGetUsage, lruSetUsage, onUsageShare,
    listWorkspaces: (ws = '') => api(`/api/workspaces${buildQS([['ws', ws]])}`),
    getWorkspaceGraph: (ws = '') => api('/api/workspaces/graph' + buildQS([['ws', ws]])),
    getWorkspaceEvents: (ws, sinceSeq = 0, limit = 50, o = {}) => api(`/api/workspaces/events${buildQS([
      ['ws', ws], ['since_seq', sinceSeq], ['limit', limit], ['kind', o.kind], ['path', o.path], ['from', o.from],
    ])}`),
    sendWorkspaceMessage: (payload = {}) => postJson('/api/workspaces/message', payload),
    getPrefs: () => api('/api/prefs'),
    savePrefs: (prefs = {}) => {
      const p = { ...(prefs || {}) };
      if (p.model_icon_pack === undefined && p.modelIconPack !== undefined) {
        p.model_icon_pack = p.modelIconPack;
        delete p.modelIconPack;
      }
      if (p.graph_orientation === undefined && p.graphOrientation !== undefined) {
        p.graph_orientation = p.graphOrientation;
        delete p.graphOrientation;
      }
      if (p.progress_style === undefined && p.progressStyle !== undefined) {
        p.progress_style = p.progressStyle;
        delete p.progressStyle;
      }
      if (p.mesh_placement_policy === undefined && p.meshPlacementPolicy !== undefined) {
        p.mesh_placement_policy = p.meshPlacementPolicy;
        delete p.meshPlacementPolicy;
      }
      if (p.ui_scale === undefined && p.uiScale !== undefined) {
        p.ui_scale = p.uiScale;
        delete p.uiScale;
      }
      return postJson('/api/prefs', p);
    },
  };
})(window);
