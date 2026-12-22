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
  const ETAG_CACHE_MAX = 16;
  const ETAG_CACHE_MAX_BYTES = 4 * 1024 * 1024;
  const ETAG_CACHE_WORKER_MAX_BYTES = 512 * 1024;
  const DETAIL_CACHE_MAX = 32;
  const DETAIL_CACHE_MAX_BYTES = 2 * 1024 * 1024;
  const SSE_BUF_MAX = 512 * 1024;
  const etagCache = new Map();
  const detailCache = new Map();
  const detailInFlight = new Map();
  const swarmBoardSeqs = new Map();
  let authOkEpoch = 0;

  const approxBytesMap = (N._approxBytesMap = N._approxBytesMap || (typeof WeakMap !== 'undefined' ? new WeakMap() : null));
  function setApproxBytes(obj, bytes) {
    const n = Number(bytes);
    if (!approxBytesMap || !obj || typeof obj !== 'object' || !Number.isFinite(n) || n <= 0) return;
    approxBytesMap.set(obj, Math.round(n));
  }
  function getApproxBytes(obj) {
    if (!approxBytesMap || !obj || typeof obj !== 'object') return 0;
    return approxBytesMap.get(obj) || 0;
  }
  if (!N.setApproxBytes) N.setApproxBytes = setApproxBytes;
  if (!N.getApproxBytes) N.getApproxBytes = getApproxBytes;

  function isHostOccluded() {
    if (typeof document !== 'undefined' && document.hidden) return true;
    if (root.sidecar?.isHostOccluded?.()) return true;
    if (typeof document !== 'undefined' && document.documentElement?.getAttribute?.('data-host-occluded') === '1') return true;
    return false;
  }

  function estimateObjectBytes(val) {
    if (typeof N._estimateObjectBytes === 'function') return N._estimateObjectBytes(val);
    if (val === null || val === undefined) return 8;
    if (typeof val === 'string') return val.length * 2 + 16;
    if (typeof val !== 'object') return 16;
    const budget = { left: 4096 };
    const visiting = new Set();
    const measure = (node, depth) => {
      if (node === null || node === undefined) return 8;
      if (typeof node === 'string') return node.length * 2 + 16;
      if (typeof node !== 'object') return 16;
      if (ArrayBuffer.isView(node) || node instanceof ArrayBuffer) return node.byteLength + 32;
      if (depth > 0) { const c = getApproxBytes(node); if (c > 0) return c; }
      if (visiting.has(node)) return 16;
      if (depth >= 10) return Array.isArray(node) ? (32 + node.length * 64) : (48 + Object.keys(node).length * 64);
      budget.left -= 1;
      visiting.add(node);
      try {
        const isArr = Array.isArray(node);
        const keys = isArr ? null : Object.keys(node);
        const len = isArr ? node.length : keys.length;
        const overhead = isArr ? (32 + len * 8) : (48 + len * 24);
        if (!len) return overhead;
        const k = Math.min(len, !isArr && depth === 0 ? 64 : (depth <= 3 ? 32 : 16));
        let [sum, actual] = [0, 0];
        for (let i = 0; i < k; i += 1) {
          if (i > 0 && budget.left <= 0) break;
          const idx = len <= k ? i : (k === 1 ? 0 : Math.floor((i * (len - 1)) / (k - 1)));
          sum += isArr ? measure(node[idx], depth + 1) : (keys[idx].length * 2 + measure(node[keys[idx]], depth + 1));
          actual += 1;
        }
        return overhead + (actual > 0 ? Math.round((sum / actual) * len) : 0);
      } finally { visiting.delete(node); }
    };
    return measure(val, 0);
  }

  function estimatePayloadBytes(val, headers) {
    const uncomp = headers ? Number(readRespHeader(headers, 'X-Uncompressed-Bytes')) : 0;
    if (Number.isFinite(uncomp) && uncomp > 0) return Math.round(uncomp * 3);
    if (headers) {
      const ce = String(readRespHeader(headers, 'Content-Encoding') || '').trim().toLowerCase();
      if (!ce || ce === 'identity') {
        const cl = Number(readRespHeader(headers, 'Content-Length'));
        if (Number.isFinite(cl) && cl > 0) return Math.round(cl * 3);
      }
    }
    return estimateObjectBytes(val);
  }

  // Lazy JS asset chunk loader (singleflight, zero-overhead when full /app.js is loaded).
  const VALID_CHUNKS = new Set(['backdrop', 'celestial', 'workspace-graph', 'panels', 'playback', 'audio', 'example', 'fari']);
  const loadedChunks = new Set();
  const chunkInFlight = new Map();
  function isChunkLoaded(name) {
    const clean = String(name || '').trim();
    if (!VALID_CHUNKS.has(clean)) return false;
    if (loadedChunks.has(clean)) return true;
    let present = false;
    if (clean === 'backdrop') {
      present = Boolean(N._graphInternals?.createLivingAsciiGrid || N._backdropLoaded
        || typeof N.graph?.createLivingAsciiGrid === 'function'
        || (N.livingGrid && typeof N.livingGrid.setTheme === 'function'));
    } else if (clean === 'celestial') {
      present = Boolean((N.celestial && typeof N.celestial.draw === 'function') || N._celestialLoaded);
    } else if (clean === 'workspace-graph') {
      present = Boolean(N.wsGraph && typeof N.wsGraph.render === 'function');
    } else if (clean === 'panels') {
      present = Boolean(N._panelsLoaded || typeof N.swarm?.renderSwarmDetailInspector === 'function'
        || (typeof N.swarm?.renderDetailInspector === 'function' && typeof N.outcome?.render === 'function'));
    } else if (clean === 'fari') {
      present = Boolean(N.fariSurface && N.fariControls && N._swarmInternals?.fariSteps);
    } else if (clean === 'audio') {
      present = Boolean(N.handoffs && N.listenAudio && N.soundPicker && N.narration && N.symphony);
    } else if (clean === 'playback') {
      present = Boolean(N.runPlayback && typeof N.runPlayback.bind === 'function' && N.playbackTimeline);
    } else if (clean === 'example') {
      present = Boolean(N.examplePlan && typeof N.examplePlan.show === 'function');
    }
    if (present) loadedChunks.add(clean);
    return present;
  }
  function loadChunk(name) {
    const clean = String(name || '').trim();
    if (!VALID_CHUNKS.has(clean)) return Promise.resolve(false);
    if (isChunkLoaded(clean)) return Promise.resolve(true);
    if (chunkInFlight.has(clean)) return chunkInFlight.get(clean);
    if (typeof document === 'undefined' || typeof document.createElement !== 'function') {
      return Promise.resolve(false);
    }
    const host = document.head || document.body;
    if (!host || typeof host.appendChild !== 'function') return Promise.resolve(false);
    const p = new Promise((resolve) => {
      const script = document.createElement('script');
      script.src = `/app-${clean}.js`;
      script.async = true;
      let done = false;
      const finish = (ok) => {
        if (done) return;
        done = true;
        chunkInFlight.delete(clean);
        if (ok) loadedChunks.add(clean);
        else safeTry(() => script.parentNode?.removeChild?.(script));
        resolve(Boolean(ok));
      };
      script.onload = () => finish(true);
      script.onerror = () => finish(false);
      try {
        host.appendChild(script);
      } catch (_) {
        finish(false);
      }
    });
    chunkInFlight.set(clean, p);
    return p;
  }
  N.chunks = { load: loadChunk, isLoaded: isChunkLoaded };

  // SharedWorker multiplexed SSE + singleflight 4 MiB GET cache bridge (falls back cleanly to BroadcastChannel/fetch).
  const readAuthToken = () => {
    const injected = typeof window.__ANTIGRAVITY_SIDECAR_CONFIG__ === 'object' && window.__ANTIGRAVITY_SIDECAR_CONFIG__ !== null
      ? window.__ANTIGRAVITY_SIDECAR_CONFIG__.token : '';
    return String(injected || urlParams.get('token') || '');
  };
  const swBridge = {
    worker: null,
    port: null,
    ready: false,
    failed: false,
    failCount: 0,
    retryAfter: 0,
    connecting: null,
    reqSeq: 0,
    pendingFetches: new Map(),
    streamHandlers: new Set(),
    lastStatus: 'polling',
    clientId: '',
  };
  function canUseSharedWorker() {
    if (typeof SharedWorker !== 'function') return false;
    const proto = String(window.location?.protocol || '');
    if (proto !== 'http:' && proto !== 'https:') return false;
    if (swBridge.failed) {
      if (swBridge.retryAfter > 0 && Date.now() < swBridge.retryAfter) return false;
      swBridge.failed = false;
    }
    return true;
  }
  function failSharedWorker() {
    if (swBridge.failed && swBridge.retryAfter > Date.now()) return;
    swBridge.failed = true;
    swBridge.ready = false;
    swBridge.failCount += 1;
    const backoffMs = Math.min(60000, 5000 * Math.pow(2, Math.min(4, swBridge.failCount - 1)));
    swBridge.retryAfter = Date.now() + backoffMs;
    const oldPort = swBridge.port;
    swBridge.port = null;
    swBridge.worker = null;
    safeTry(() => oldPort?.close?.());
    for (const [, p] of swBridge.pendingFetches.entries()) {
      p.resolve(null);
    }
    swBridge.pendingFetches.clear();
    for (const h of Array.from(swBridge.streamHandlers)) {
      safeTry(() => h.onWorkerUnavailable?.());
    }
  }
  function ensureSharedWorker() {
    if (!canUseSharedWorker()) return Promise.resolve(false);
    if (swBridge.ready && swBridge.port) return Promise.resolve(true);
    if (swBridge.connecting) return swBridge.connecting;
    swBridge.connecting = new Promise((resolve) => {
      let settled = false;
      const done = (ok) => {
        if (settled) return;
        settled = true;
        swBridge.connecting = null;
        if (!ok) failSharedWorker();
        resolve(ok);
      };
      try {
        const w = new SharedWorker('/shared-worker.js', { name: 'nectere-shared-v1' });
        const port = w.port;
        if (!port) return done(false);
        swBridge.worker = w;
        swBridge.port = port;
        if (!swBridge.clientId) swBridge.clientId = genTabId('swc');
        const timeout = setTimeout(() => done(false), 400);
        w.onerror = () => {
          clearTimeout(timeout);
          if (settled) failSharedWorker();
          else done(false);
        };
        port.onmessage = (ev) => {
          const msg = ev?.data;
          if (!msg || typeof msg !== 'object') return;
          if (msg.type === 'ping') {
            safeTry(() => port.postMessage({ type: 'pong', ts: msg.ts || Date.now() }));
            return;
          }
          if (msg.type === 'welcome') {
            clearTimeout(timeout);
            swBridge.ready = true;
            swBridge.failed = false;
            swBridge.failCount = 0;
            swBridge.retryAfter = 0;
            if (msg.status) swBridge.lastStatus = msg.status;
            done(true);
            return;
          }
          if (msg.type === 'fetch_result') {
            const pend = swBridge.pendingFetches.get(msg.reqId);
            if (pend) {
              swBridge.pendingFetches.delete(msg.reqId);
              pend.resolve(msg);
            }
            return;
          }
          if (msg.type === 'status') {
            swBridge.lastStatus = msg.mode || 'polling';
            for (const h of swBridge.streamHandlers) safeTry(() => h.onStatus?.(swBridge.lastStatus));
            return;
          }
          if (msg.type === 'event') {
            for (const h of swBridge.streamHandlers) safeTry(() => h.onEvent?.(msg.eventName, msg.payload || {}));
            return;
          }
          if (msg.type === 'auth_expired') {
            N.ui?.setAuthExpired?.(true);
          }
        };
        port.onmessageerror = () => {
          clearTimeout(timeout);
          if (settled) failSharedWorker();
          else done(false);
        };
        if (typeof port.start === 'function') port.start();
        port.postMessage({
          type: 'hello',
          clientId: swBridge.clientId,
          token: readAuthToken(),
          paused: isHostOccluded(),
          subscribe: false,
        });
      } catch (_) {
        done(false);
      }
    });
    return swBridge.connecting;
  }
  function workerFetchCached(url, clientEtag, headers, signal, timeoutMs) {
    if (!swBridge.ready || !swBridge.port) return Promise.resolve(null);
    const reqId = ++swBridge.reqSeq;
    return new Promise((resolve) => {
      let timer = null;
      const cleanup = () => {
        if (timer) clearTimeout(timer);
        timer = null;
        signal?.removeEventListener?.('abort', onAbort);
      };
      const finish = (val) => {
        swBridge.pendingFetches.delete(reqId);
        cleanup();
        resolve(val);
      };
      const onAbort = () => finish({ _aborted: true });
      if (signal?.aborted) return finish({ _aborted: true });
      signal?.addEventListener?.('abort', onAbort, { once: true });
      if (timeoutMs > 0) timer = setTimeout(() => finish(null), timeoutMs);
      swBridge.pendingFetches.set(reqId, { resolve: finish });
      try {
        swBridge.port.postMessage({
          type: 'fetch', reqId, url, clientEtag: clientEtag || '',
          token: readAuthToken(), etag: true, headers: headers || undefined,
        });
      } catch (_) {
        failSharedWorker();
        finish(null);
      }
    });
  }
  if (typeof window !== 'undefined' && typeof window.addEventListener === 'function') {
    const byeWorker = () => {
      if (swBridge.port) safeTry(() => swBridge.port.postMessage({ type: 'bye' }));
    };
    window.addEventListener('pagehide', byeWorker);
    window.addEventListener('beforeunload', byeWorker);
  }
  const etagCacheState = { map: etagCache, bytes: 0 };
  const detailCacheState = { map: detailCache, bytes: 0 };
  function byteLruDelete(state, key) {
    const prev = state.map.get(key);
    if (!prev) return false;
    state.bytes = Math.max(0, state.bytes - (prev.bytes || 0));
    return state.map.delete(key);
  }
  function byteLruClear(state) {
    state.map.clear();
    state.bytes = 0;
  }
  function byteLruSet(state, key, entry, maxEntries, maxBytes) {
    if (!key || !entry) return entry;
    byteLruDelete(state, key);
    const bytes = Number(entry.bytes || 0);
    if (bytes > maxBytes) return entry;
    state.map.set(key, entry);
    state.bytes += bytes;
    while (state.map.size > maxEntries || (state.bytes > maxBytes && state.map.size > 0)) {
      const oldestKey = state.map.keys().next().value;
      if (oldestKey === undefined) break;
      byteLruDelete(state, oldestKey);
    }
    return entry;
  }
  const etagCacheDelete = (key) => byteLruDelete(etagCacheState, key);
  const etagCacheSet = (key, entry) => byteLruSet(
    etagCacheState, key, entry, ETAG_CACHE_MAX,
    (swBridge.ready && !swBridge.failed) ? ETAG_CACHE_WORKER_MAX_BYTES : ETAG_CACHE_MAX_BYTES
  );
  const detailCacheDelete = (key) => byteLruDelete(detailCacheState, key);
  const detailCacheClear = () => byteLruClear(detailCacheState);
  const detailCacheSet = (key, entry) => byteLruSet(detailCacheState, key, entry, DETAIL_CACHE_MAX, DETAIL_CACHE_MAX_BYTES);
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
    for (const [k, entry] of Array.from(detailCache.entries())) {
      if (entry && entry.swarmId === sid && (newBoardSeq === undefined || entry.boardSeq < newBoardSeq)) {
        detailCacheDelete(k);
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

  function finalizeApiJson(urlKey, useEtag, ok, status, data, respEtag, estBytes) {
    if (!ok) {
      const msg = status === 401
        ? 'Sidecar session credentials expired.' : N.fmt.redactPaths(data?.error || `Request failed (${status})`);
      if (status === 401) N.ui?.setAuthExpired?.(true);
      throw Object.assign(new Error(msg), { status });
    }
    N.ui?.setAuthExpired?.(false);
    authOkEpoch += 1;
    setApproxBytes(data, estBytes);
    if (data?.swarm && typeof data.swarm === 'object') setApproxBytes(data.swarm, estBytes);
    if (useEtag) {
      if (respEtag) etagCacheSet(urlKey, { etag: respEtag, data, bytes: estBytes });
      else etagCacheDelete(urlKey);
    }
    if (data?.swarm?.swarm_id && data.swarm.board_seq !== undefined) {
      noteSwarmBoardSeq(data.swarm.swarm_id, data.swarm.board_seq);
    }
    return data;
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
        const hasExplicitInm = Boolean(forwardOpts.headers && readRespHeader(forwardOpts.headers, 'If-None-Match'));
        const hasHeadPrefetch = !cachedEntry && Boolean(window.sidecar?.hasPendingPrefetch?.(urlKey));
        if (useEtag && !hasExplicitInm && !hasHeadPrefetch && urlKey.startsWith('/') && canUseSharedWorker() && !forwardOpts.body) {
          const workerOk = swBridge.ready || await ensureSharedWorker();
          if (workerOk && swBridge.ready) {
            const wRes = await workerFetchCached(urlKey, cachedEntry?.etag || '', forwardOpts.headers, signal, timeoutMs);
            if (wRes?._aborted) throw abortErr();
            if (wRes && wRes.status > 0) {
              if (wRes.status === 304) {
                if (wRes.sameAsClient) {
                  N.ui?.setAuthExpired?.(false);
                  authOkEpoch += 1;
                  if (cachedEntry) {
                    if (wRes.etag && wRes.etag !== cachedEntry.etag) cachedEntry.etag = wRes.etag;
                    return { _notModified: true, data: cachedEntry.data };
                  }
                  return { _notModified: true, data: null };
                }
                if (wRes.data !== undefined && wRes.data !== null) {
                  const estBytes = Number(wRes.bytes || 0) || estimatePayloadBytes(wRes.data, null);
                  return finalizeApiJson(urlKey, useEtag, true, 200, wRes.data, wRes.etag, estBytes);
                }
                N.ui?.setAuthExpired?.(false);
                authOkEpoch += 1;
                return { _notModified: true, data: (wRes.etag && cachedEntry?.etag === wRes.etag) ? cachedEntry.data : null };
              }
              const data = (wRes.data && typeof wRes.data === 'object')
                ? wRes.data
                : (wRes.error ? { error: wRes.error } : {});
              if (wRes.error && !data.error) data.error = wRes.error;
              const estBytes = Number(wRes.bytes || 0) || estimatePayloadBytes(data, null);
              return finalizeApiJson(urlKey, useEtag, Boolean(wRes.ok), wRes.status, data, wRes.etag, estBytes);
            }
          }
        }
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
          authOkEpoch += 1;
          if (cachedEntry) {
            const respEtag = readRespHeader(resp.headers, 'ETag');
            if (respEtag && respEtag !== cachedEntry.etag) cachedEntry.etag = respEtag;
            return { _notModified: true, data: cachedEntry.data };
          }
          return { _notModified: true, data: null };
        }
        const data = await resp.json().catch(() => ({}));
        const estBytes = estimatePayloadBytes(data, resp.headers);
        return finalizeApiJson(urlKey, useEtag, resp.ok, resp.status, data, readRespHeader(resp.headers, 'ETag'), estBytes);
      } catch (err) {
        if (timedOut() && !callerSignal?.aborted) throw Object.assign(new Error('Request timed out'), { name: 'TimeoutError' });
        throw err;
      } finally { cleanup(); }
    };
    return isHigh ? exec() : scheduleBg(exec, callerSignal);
  }
  async function fetchBinary(path, opts = {}) {
    const method = String(opts.method || 'GET').toUpperCase();
    const isHigh = opts.priority === 'high' || method !== 'GET';
    const timeoutMs = opts.timeoutMs !== undefined ? Number(opts.timeoutMs) : 15000;
    const { priority: _p, timeoutMs: _t, signal: callerSignal, ...forwardOpts } = opts;
    const exec = async () => {
      const { signal, cleanup, timedOut } = createTimeoutSignal(callerSignal, timeoutMs);
      try {
        if (callerSignal?.aborted) throw abortErr();
        const sendOpts = signal
          ? { ...forwardOpts, signal }
          : (timeoutMs > 0 ? { ...forwardOpts, timeoutMs } : forwardOpts);
        const resp = await rawFetch(path, sendOpts);
        if (callerSignal?.aborted) throw abortErr();
        const ctRaw = readRespHeader(resp.headers, 'content-type');
        const contentType = String(ctRaw || '').split(';')[0].trim().toLowerCase();
        if (!resp.ok) {
          let errData = null;
          let errMsg = '';
          const clone = typeof resp.clone === 'function' ? resp.clone() : null;
          if (contentType.includes('json')) {
            errData = await resp.json().catch(() => null);
            errMsg = errData?.error || '';
          } else {
            const txtSrc = clone && typeof clone.text === 'function' ? clone : resp;
            if (typeof txtSrc.text === 'function') {
              const rawTxt = String(await txtSrc.text().catch(() => '') || '').trim();
              if (rawTxt.startsWith('{')) {
                try { errData = JSON.parse(rawTxt); } catch (_) {}
              }
              errMsg = errData?.error || rawTxt;
            } else if (typeof resp.json === 'function') {
              errData = await resp.json().catch(() => null);
              errMsg = errData?.error || '';
            }
          }
          const msg = resp.status === 401
            ? 'Sidecar session credentials expired.'
            : N.fmt.redactPaths(errMsg || `Request failed (${resp.status})`);
          if (resp.status === 401) N.ui?.setAuthExpired?.(true);
          throw Object.assign(new Error(msg), { status: resp.status, data: errData });
        }
        N.ui?.setAuthExpired?.(false);
        authOkEpoch += 1;
        if (contentType === 'application/octet-stream' || contentType.includes('octet-stream')) {
          let buffer = typeof resp.arrayBuffer === 'function' ? await resp.arrayBuffer() : null;
          if (callerSignal?.aborted) throw abortErr();
          if (buffer && ArrayBuffer.isView(buffer)) {
            buffer = buffer.buffer.slice(buffer.byteOffset, buffer.byteOffset + buffer.byteLength);
          }
          return { ok: true, contentType: contentType || 'application/octet-stream', buffer };
        }
        const data = resp.status === 204 ? null : await resp.json();
        if (callerSignal?.aborted) throw abortErr();
        return { ok: true, contentType: contentType || 'application/json', data };
      } catch (err) {
        if (callerSignal?.aborted) throw abortErr();
        if (timedOut()) throw Object.assign(new Error('Request timed out'), { name: 'TimeoutError' });
        if (err?.name === 'AbortError') throw abortErr();
        throw err;
      } finally {
        cleanup();
      }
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
    const seg = kind === 'task' ? 'tasks' : (kind === 'accord' ? 'accords' : 'members');
    const url = `/api/swarms/${encodeURIComponent(sid)}/${seg}/${encodeURIComponent(name)}`;
    const reqPromise = (async () => {
      try {
        const resp = await (N.api?.fetch || api)(url, {
          priority: 'high',
          ...(opts?.etag ? { etag: true } : {}),
          ...(opts?.signal ? { signal: opts.signal } : {}),
        });
        const payload = resp && resp._notModified ? resp.data : resp;
        const item = payload && typeof payload === 'object' ? (payload[kind] ?? null) : null;
        if (item && typeof item === 'object') {
          const curKnown = getKnownSwarmBoardSeq(sid);
          if (curKnown <= effectiveSeq) {
            const bytes = getApproxBytes(item) || estimateObjectBytes(item);
            setApproxBytes(item, bytes);
            detailCacheSet(cacheKey, { swarmId: sid, boardSeq: effectiveSeq, value: item, bytes });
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
  const getSwarmAccordDetail = (swarmId, gateId, opts = {}) => fetchSwarmDetailItem('accord', swarmId, gateId, opts);
  function getSwarmDetails(swarmId, opts = {}) {
    const sid = String(swarmId || '').trim();
    if (!sid) return Promise.resolve(null);
    return (N.api?.fetch || api)(`/api/swarms/${encodeURIComponent(sid)}/details`, {
      priority: 'high',
      etag: opts?.etag !== undefined ? Boolean(opts.etag) : true,
      ...(opts?.signal ? { signal: opts.signal } : {}),
    }).then((resp) => (resp && resp._notModified ? resp.data : resp));
  }
  async function getProofItemRaw(swarmId, idx, item, opts = {}) {
    const sid = String(swarmId || '').trim();
    if (!sid) return '';
    const body = {
      raw: true,
      item_index: Number(idx),
      item_key: String(item?.id || item?.task_name || item?.gate_id || item?.name || ''),
    };
    if (opts?.recursive) body.recursive = true;
    const resp = await (N.api?.fetch || api)(`/api/swarms/${encodeURIComponent(sid)}/verify`, {
      method: 'POST',
      priority: 'high',
      body: JSON.stringify(body),
      ...(opts?.signal ? { signal: opts.signal } : {}),
    });
    if (!resp || typeof resp !== 'object') return '';
    if (typeof resp.export_json === 'string' && resp.export_json) return resp.export_json;
    if (typeof resp.item?.export_json === 'string' && resp.item.export_json) return resp.item.export_json;
    if (Array.isArray(resp.items)) {
      const match = resp.items[Number(idx)] || resp.items.find((it) => it && typeof it.export_json === 'string' && it.export_json);
      if (match?.export_json) return match.export_json;
    }
    return '';
  }
  function trimCaches() {
    byteLruClear(etagCacheState);
    detailCacheClear();
    if (isHostOccluded()) closeUsageChannel();
    if (swBridge.ready && swBridge.port) safeTry(() => swBridge.port.postMessage({ type: 'clear_cache' }));
  }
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
    const limit = opts?.limit !== undefined && opts?.limit !== null && opts?.limit !== '' ? opts.limit : 200;
    const qsStr = buildQS([['limit', limit]]);
    return (N.api?.fetch || api)(`/api/transcripts/${encodeURIComponent(clean)}${qsStr}`, {
      priority: 'high',
      etag: opts?.etag !== undefined ? Boolean(opts.etag) : true,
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

  let closingTxDialog = false;
  function closeTranscriptViewer() {
    if (closingTxDialog) return;
    closingTxDialog = true;
    try {
      txState.reqSeq += 1;
      stopTranscriptPolling();
      txState.loading = false;
      txState.data = null;
      txState.error = '';
      const bodyEl = typeof document !== 'undefined' ? document.getElementById('tx-viewer-body') : null;
      if (bodyEl) bodyEl.innerHTML = '';
      const dlg = typeof document !== 'undefined' ? document.getElementById(TX_DIALOG_ID) : null;
      if (dlg) {
        if (dlg.open && typeof dlg.close === 'function') dlg.close();
        else if (typeof dlg.removeAttribute === 'function') dlg.removeAttribute('open');
      }
    } finally {
      closingTxDialog = false;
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
    const dlg = typeof document !== 'undefined' ? document.getElementById(TX_DIALOG_ID) : null;
    if (!isTranscriptDialogOpen(dlg)) return;
    if (!txState.data || txState.data.conversation_id !== clean || opts.manual) {
      txState.loading = true;
      txState.error = '';
      renderTranscriptViewer();
    }
    let unchanged304 = false;
    try {
      const [tr, drv] = await Promise.all([
        getTranscript(clean, { signal: ac?.signal }),
        txState.driver ? Promise.resolve(txState.driver) : getDriver({ signal: ac?.signal }).catch(() => null),
      ]);
      if (reqSeq !== txState.reqSeq || !isTranscriptDialogOpen(dlg)) return;
      const rawTr = tr && tr._notModified ? tr.data : tr;
      if (tr && tr._notModified && txState.data && rawTr === txState.data && !txState.error) {
        unchanged304 = true;
      } else {
        txState.data = rawTr || { conversation_id: clean, items: [] };
      }
      if (drv) txState.driver = drv;
      txState.error = '';
    } catch (err) {
      if (err?.name === 'AbortError' || reqSeq !== txState.reqSeq || !isTranscriptDialogOpen(dlg)) return;
      txState.error = err?.message || 'Failed to load conversation transcript.';
    } finally {
      if (reqSeq === txState.reqSeq) {
        txState.loading = false;
        if (txState.ac === ac) txState.ac = null;
        if (isTranscriptDialogOpen(dlg) && !unchanged304) renderTranscriptViewer();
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
    dlg.addEventListener('close', () => closeTranscriptViewer());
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
        isHostOccluded() ||
        N.visibility?.isPaused?.() ||
        (typeof document !== 'undefined' && document.documentElement?.getAttribute?.('data-ui-paused') === '1')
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
    const BC_MAX_KNOWN_SWARMS = 512;
    const normalizeFilter = (raw) => {
      if (!raw || raw.key === '*') return { query: '', key: '*', swarmIds: [], ws: '', runId: '', includeNew: true };
      const rawList = typeof raw === 'string'
        ? raw.split(',') : (Array.isArray(raw.swarmIds) ? raw.swarmIds : String(raw.swarmId || '').split(','));
      const ids = Array.from(new Set(rawList.map((v) => String(v || '').trim()).filter(Boolean))).sort();
      if (ids.length > 64) return { query: '', key: '*', swarmIds: [], ws: '', runId: '', includeNew: true };
      const rawWs = typeof raw === 'object' ? String(raw.ws ?? raw.rawWs ?? '').trim() : '';
      const ws = rawWs === '*' ? '*' : normalizeWorkspaceKey(rawWs);
      const runId = (raw && typeof raw === 'object' && raw.runId) ? String(raw.runId).trim() : '';
      if (!ids.length && !ws && !runId) return { query: '', key: '*', swarmIds: [], ws: '', runId: '', includeNew: true };
      const includeNew = Boolean(ids.length && typeof raw === 'object' && raw.includeNew);
      const query = [
        ids.length && `swarm_id=${ids.map(encodeURIComponent).join(',')}`,
        ws && `ws=${ws === '*' ? '*' : encodeURIComponent(ws)}`,
        runId && `run_id=${runId === '*' ? '*' : encodeURIComponent(runId)}`,
        includeNew && 'include_new=1',
      ].filter(Boolean).join('&');
      return { query, key: query || '*', swarmIds: ids, ws, runId, includeNew };
    };
    const readInitFilter = () => normalizeFilter(typeof getStreamFilter === 'function' ? getStreamFilter() : getSwarmId?.());
    const initF = readInitFilter();
    const st = {
      filter: initF, desired: initF, leaderQuery: initF.query, bc: null, ac: null, reader: null, stopped: true, paused: false,
      retryMs: 1500, leader: false, lid: '', lTs: 0, myTs: 0, lastSeen: 0, gap: false, status: 'polling',
      usingWorker: false, authBlocked: false, authBlockedToken: '', authBlockedEpoch: 0,
    };
    const followers = new Map();
    const bcKnownSwarms = new Set();
    const timers = { retry: null, disc: null, takeover: null, hb: null, wd: null, filter: null };
    const isLive = () => !st.stopped && !st.paused && !isHostOccluded();
    const isHigher = (tA, iA, tB, iB) => (tA !== tB ? tA < tB : String(iA) < String(iB));
    const serializeFilter = (f) => ({
      swarmIds: f.swarmIds, ws: f.ws, runId: f.runId || '', includeNew: f.includeNew, key: f.key,
    });
    const postMsg = (msg) => safeTry(() => st.bc?.postMessage({ ...msg, from: tabId }));
    const postClaim = (type) => postMsg({ type, claimTs: st.myTs, mode: st.status, filterKey: st.filter.key, ts: Date.now() });
    const safeCancel = (r) => safeTry(() => r?.cancel?.()?.catch?.(() => {}));
    const clearLid = () => Object.assign(st, { lid: '', lTs: 0 });
    const activeFollowerCount = () => {
      if (!followers.size) return 0;
      const cutoff = Date.now() - 15000;
      for (const [fid, rec] of followers.entries()) {
        const ts = typeof rec === 'number' ? rec : (rec?.ts || 0);
        if (ts < cutoff) followers.delete(fid);
      }
      return followers.size;
    };
    const recordFollower = (from, filter) => {
      if (!from) return;
      const prev = followers.get(from);
      const nextFilter = filter !== undefined ? filter : (prev && typeof prev === 'object' ? prev.filter : null);
      followers.set(from, { ts: Date.now(), filter: nextFilter || null });
    };
    const computeLeaderQuery = () => {
      const filters = [st.filter];
      activeFollowerCount();
      for (const rec of followers.values()) {
        if (rec && typeof rec === 'object' && rec.filter) filters.push(normalizeFilter(rec.filter));
      }
      if (filters.length === 1) return st.filter.query || '';
      const idSet = new Set();
      const wsSet = new Set();
      const runSet = new Set();
      let includeNew = false;
      for (let i = 0; i < filters.length; i += 1) {
        const f = filters[i];
        if (!f || f.key === '*' || (!f.swarmIds.length && !f.ws && !f.runId)) return '';
        for (let j = 0; j < f.swarmIds.length; j += 1) idSet.add(f.swarmIds[j]);
        if (idSet.size > 64) return '';
        if (f.ws) wsSet.add(f.ws);
        if (f.runId) {
          for (const r of String(f.runId).split(',')) {
            const clean = r.trim();
            if (clean) runSet.add(clean);
          }
          if (runSet.size > 64) return '';
        }
        if (f.includeNew) includeNew = true;
      }
      const ids = Array.from(idSet).sort();
      const runs = Array.from(runSet).sort();
      let ws = '';
      if (wsSet.has('*') || wsSet.size > 1) ws = '*';
      else if (wsSet.size === 1) ws = Array.from(wsSet)[0];
      if (!ids.length && !ws && !runs.length) return '';
      return [
        ids.length && `swarm_id=${ids.map(encodeURIComponent).join(',')}`,
        ws && `ws=${ws === '*' ? '*' : encodeURIComponent(ws)}`,
        runs.length && `run_id=${runs.includes('*') ? '*' : runs.map(encodeURIComponent).join(',')}`,
        ids.length && includeNew && 'include_new=1',
      ].filter(Boolean).join('&');
    };
    const bcMatchesEvent = (eventName, payload) => {
      if (eventName === 'prefs') return true;
      const f = st.filter;
      if (!f || f.key === '*') return true;
      if (eventName === 'run') {
        const rid = String(payload?.run_id || payload?.runId || '');
        if (!f.runId) return false;
        if (f.runId === '*') return true;
        return Boolean(rid && f.runId.split(',').includes(rid));
      }
      const sid = String(payload?.swarm_id || payload?.swarmId || '');
      if (eventName === 'blackboard') {
        return Boolean(sid && f.swarmIds.includes(sid));
      }
      if (!sid) return true;
      if (sid === '_workspace') return Boolean(f.ws || f.swarmIds.includes(sid));
      if (sid.startsWith('workspace:')) {
        if (f.ws === '*') return true;
        const targetWs = sid.slice(10);
        return Boolean((f.ws && targetWs === f.ws) || f.swarmIds.includes(sid));
      }
      if (f.swarmIds.includes(sid)) return true;
      if (f.includeNew) {
        if (bcKnownSwarms.has(sid)) return false;
        if (bcKnownSwarms.size >= BC_MAX_KNOWN_SWARMS) return false;
        bcKnownSwarms.add(sid);
        return true;
      }
      return Boolean(f.ws && f.ws === sid);
    };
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
      if (broadcast && st.leader && st.bc && activeFollowerCount() > 0) postMsg({ type: 'status', mode, ts: Date.now() });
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
      const hadFollowers = was && activeFollowerCount() > 0;
      st.leader = false;
      followers.clear();
      clearLid();
      ['disc', 'takeover', 'hb', 'wd'].forEach(clearT);
      abortConn();
      if (hadFollowers && st.bc) postMsg({ type: 'resign', ts: Date.now() });
    };
    const scheduleTakeover = (minMs, jitterMs) => {
      if (!timers.takeover) setLater('takeover', minMs + Math.floor(Math.random() * jitterMs), () => {
        if (isLive() && !st.leader && !st.lid) becomeLeader(Date.now());
      });
    };
    const scheduleReconnect = (overrideMs = null) => {
      if (st.stopped || st.paused || st.authBlocked || !st.leader || timers.retry) return;
      syncStatus('polling', true);
      const hasOverride = typeof overrideMs === 'number' && overrideMs >= 0;
      const delay = hasOverride ? overrideMs : st.retryMs;
      st.retryMs = hasOverride ? 1500 : Math.min(12000, Math.floor(st.retryMs * 1.6));
      setLater('retry', delay, () => { if (isLive() && st.leader && !st.authBlocked) connect(); });
    };
    const connect = async () => {
      if (!isLive() || !st.leader || st.ac) return;
      if (st.authBlocked) {
        if (readAuthToken() !== st.authBlockedToken || authOkEpoch !== st.authBlockedEpoch) {
          st.authBlocked = false;
        } else {
          return syncStatus('polling', true);
        }
      }
      if (typeof AbortController === 'undefined') return syncStatus('polling', true);
      const ac = st.ac = new AbortController();
      st.leaderQuery = computeLeaderQuery();
      let [localReader, customReconnectMs] = [null, null];
      try {
        const resp = await rawFetch(st.leaderQuery ? `/api/events?${st.leaderQuery}` : '/api/events', {
          method: 'GET', headers: { Accept: 'text/event-stream' }, signal: ac.signal,
        });
        if (!isLive() || !st.leader || st.ac !== ac) return;
        if (resp.status === 401) {
          st.authBlocked = true;
          st.authBlockedToken = readAuthToken();
          st.authBlockedEpoch = authOkEpoch;
          N.ui?.setAuthExpired?.(true);
          syncStatus('polling', true);
          return;
        }
        const ct = String(resp.headers.get('content-type') || '').toLowerCase();
        if (!resp.ok || !ct.includes('text/event-stream') || !resp.body?.getReader) return;
        st.authBlocked = false;
        st.retryMs = 1500;
        syncStatus('sse', true);
        flushGap();
        localReader = st.reader = resp.body.getReader();
        const decoder = typeof TextDecoder === 'function' ? new TextDecoder() : null;
        let decodeStream = true;
        const decodeChunk = (v) => {
          if (typeof v === 'string') return v;
          if (!decoder) return String(v || '');
          if (!decodeStream) return decoder.decode(v);
          try { return decoder.decode(v, { stream: true }); }
          catch (_) { decodeStream = false; return decoder.decode(v); }
        };
        let [buf, breakStream] = ['', false];
        while (isLive() && st.leader && st.ac === ac && !breakStream) {
          const { value, done } = await localReader.read();
          if (done) break;
          buf += decodeChunk(value);
          if (buf.length > SSE_BUF_MAX) {
            const lastSep = buf.lastIndexOf('\n\n');
            buf = lastSep >= 0 ? buf.slice(lastSep + 2) : buf.slice(-65536);
          }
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
            if (st.bc && st.leader && activeFollowerCount() > 0) {
              postMsg({ type: 'event', eventName, payload, filterKey: st.leaderQuery || '*' });
            }
            if (bcMatchesEvent(eventName, payload)) onEvent(eventName, payload);
          }
        }
      } catch (_) {
      } finally {
        const wasCurrent = st.ac === ac;
        if (st.reader === localReader) st.reader = null;
        safeCancel(localReader);
        if (wasCurrent) st.ac = null;
        if (wasCurrent && isLive() && st.leader && !st.authBlocked) scheduleReconnect(customReconnectMs);
      }
    };
    const becomeLeader = (claimTs) => {
      if (!isLive()) return;
      ['disc', 'takeover', 'wd'].forEach(clearT);
      Object.assign(st, { leader: true, lid: tabId, myTs: claimTs || Date.now(), lTs: claimTs || Date.now(), lastSeen: Date.now() });
      if (st.bc) {
        if (activeFollowerCount() > 0) postClaim('claim');
        timers.hb ||= setInterval(() => {
          if (isLive() && st.leader && st.bc && activeFollowerCount() > 0) postClaim('heartbeat');
        }, 4000);
      }
      connect();
    };
    const becomeFollower = (newLid, newTs, mode) => {
      ['disc', 'takeover', 'hb'].forEach(clearT);
      const wasLeader = st.leader;
      followers.clear();
      Object.assign(st, { leader: false, lid: newLid, lTs: newTs || 0, lastSeen: Date.now() });
      if (wasLeader) abortConn();
      if (mode) syncStatus(mode, false);
      if (st.bc && isLive()) postMsg({ type: 'follower_hb', filter: serializeFilter(st.filter), ts: Date.now() });
      if (!timers.wd && st.bc && !st.stopped && !st.paused) {
        timers.wd = setInterval(() => {
          if (!isLive() || st.leader || !st.bc) return;
          if ((Date.now() - st.lastSeen) <= 10500) {
            if (st.lid) postMsg({ type: 'follower_hb', filter: serializeFilter(st.filter), ts: Date.now() });
            return;
          }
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
      postMsg({ type: 'hello', filter: serializeFilter(st.filter), ts: Date.now() });
      setLater('disc', 30, () => { if (isLive() && !st.leader && !st.lid) becomeLeader(Date.now()); });
    };
    const reconcileLeaderFilter = () => {
      if (!isLive() || !st.leader || st.authBlocked) return;
      const nextQ = computeLeaderQuery();
      if (nextQ !== st.leaderQuery) {
        st.leaderQuery = nextQ;
        st.retryMs = 1500;
        abortConn();
        connect();
      }
    };
    const onMsg = {
      hello: (msg) => {
        if (st.leader && !st.paused && !isHostOccluded()) {
          recordFollower(msg?.from, msg?.filter);
          postClaim('heartbeat');
          reconcileLeaderFilter();
        }
      },
      follower_hb: (msg) => {
        if (st.leader && msg?.from) {
          recordFollower(msg.from, msg?.filter);
          reconcileLeaderFilter();
        }
      },
      bye: (msg) => {
        if (msg?.from) {
          followers.delete(msg.from);
          reconcileLeaderFilter();
        }
      },
      claim: (msg) => {
        if (st.paused || isHostOccluded()) return;
        const ts = Number(msg.claimTs || msg.ts || 0);
        if (!st.leader || isHigher(ts, msg.from, st.myTs, tabId)) becomeFollower(msg.from, ts, msg.mode);
        else {
          recordFollower(msg?.from, msg?.filter);
          postClaim('claim');
        }
      },
      event: (msg) => {
        if (st.leader || st.paused || isHostOccluded()) return;
        st.lastSeen = Date.now();
        if (!msg?.eventName) return;
        const payload = msg.payload || {};
        if (bcMatchesEvent(msg.eventName, payload)) onEvent(msg.eventName, payload);
      },
      status: (msg) => {
        if (st.leader || st.paused) return;
        st.lastSeen = Date.now();
        syncStatus(msg.mode || 'polling', false);
      },
      resign: (msg) => {
        if (st.leader || st.paused || isHostOccluded() || (st.lid && st.lid !== msg.from)) return;
        clearLid();
        scheduleTakeover(80, 180);
      },
      nudge: (msg) => {
        if (st.leader && msg?.from) recordFollower(msg.from, msg?.filter);
        if (!isLive() || !st.leader || st.ac) return;
        st.authBlocked = false;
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
        st.bc = new BroadcastChannel(`nectere-sse-v1:${window.location?.pathname || '/'}`);
        st.bc.onmessage = (ev) => { if (ev.data && ev.data.from !== tabId && !st.stopped) onMsg[ev.data.type]?.(ev.data); };
      });
      return st.bc;
    };
    const startBroadcastMode = () => {
      st.usingWorker = false;
      if (st.stopped) return;
      if (isHostOccluded() || st.paused) {
        st.paused = true;
        toggleChannel(false);
        return;
      }
      toggleChannel(true);
      if (st.leader) { if (!st.ac) connect(); }
      else beginDiscovery();
    };
    const workerHandler = {
      onStatus: (mode) => {
        if (!st.usingWorker || st.stopped || st.paused) return;
        syncStatus(mode || 'polling', false);
      },
      onEvent: (eventName, payload) => {
        if (!st.usingWorker || st.stopped || st.paused || isHostOccluded()) return;
        onEvent(eventName, payload || {});
      },
      onWorkerUnavailable: () => {
        if (!st.usingWorker) return;
        st.usingWorker = false;
        swBridge.streamHandlers.delete(workerHandler);
        if (!st.stopped && !st.paused && !isHostOccluded()) startBroadcastMode();
      },
    };
    const sendWorkerSubscribe = (immediate = false) => {
      if (!st.usingWorker || !swBridge.ready || !swBridge.port) return;
      safeTry(() => swBridge.port.postMessage({
        type: 'subscribe',
        token: readAuthToken(),
        filter: serializeFilter(st.filter),
        paused: st.paused || isHostOccluded(),
        immediate,
      }));
    };
    const applyFilterSwap = () => {
      if (st.stopped || st.desired.key === st.filter.key) return;
      Object.assign(st, { filter: st.desired, gap: true });
      bcKnownSwarms.clear();
      if (st.usingWorker) {
        if (!st.paused && !isHostOccluded()) sendWorkerSubscribe(true);
        return;
      }
      if (st.paused || isHostOccluded()) return;
      if (st.leader) {
        const nextQ = computeLeaderQuery();
        if (nextQ !== st.leaderQuery || !st.ac) {
          st.leaderQuery = nextQ;
          st.retryMs = 1500;
          abortConn();
          connect();
        }
        return;
      }
      if (st.bc) {
        postMsg({ type: 'follower_hb', filter: serializeFilter(st.filter), ts: Date.now() });
        return;
      }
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
        Object.assign(st, { stopped: false, paused: false, authBlocked: false, retryMs: 1500, filter: readInitFilter() });
        st.desired = st.filter;
        st.leaderQuery = st.filter.query;
        clearT('filter');
        if (isHostOccluded()) {
          st.paused = true;
          toggleChannel(false);
          if (st.usingWorker && swBridge.ready && swBridge.port) {
            safeTry(() => swBridge.port.postMessage({ type: 'pause', paused: true }));
          }
          return;
        }
        if (canUseSharedWorker()) {
          st.usingWorker = true;
          swBridge.streamHandlers.add(workerHandler);
          ensureSharedWorker().then((ok) => {
            if (st.stopped) return;
            if (ok && st.usingWorker) {
              sendWorkerSubscribe(true);
            } else if (st.usingWorker) {
              swBridge.streamHandlers.delete(workerHandler);
              startBroadcastMode();
            }
          });
          return;
        }
        startBroadcastMode();
      },
      pause() {
        st.paused = true;
        clearT('filter');
        if (st.usingWorker) {
          if (swBridge.ready && swBridge.port) safeTry(() => swBridge.port.postMessage({ type: 'pause', paused: true }));
          st.status = 'polling';
          onStatus('polling');
          return;
        }
        if (!st.leader && st.bc) postMsg({ type: 'bye', ts: Date.now() });
        resignLeader();
        toggleChannel(false);
        st.status = 'polling';
        onStatus('polling');
      },
      resume() {
        if (st.stopped) return this.start();
        if (isHostOccluded()) return;
        if (!st.usingWorker && swBridge.failed && !swBridge.port) {
          swBridge.failed = false;
          swBridge.retryAfter = 0;
        }
        if (!st.usingWorker && st.paused && !st.leader && !st.lid && canUseSharedWorker()) return this.start();
        if (st.usingWorker) {
          Object.assign(st, { paused: false, retryMs: 1500 });
          if (st.desired.key !== st.filter.key) Object.assign(st, { filter: st.desired, gap: true });
          if (swBridge.ready && swBridge.port) {
            safeTry(() => swBridge.port.postMessage({
              type: 'resume',
              token: readAuthToken(),
              subscribe: true,
              filter: serializeFilter(st.filter),
              paused: false,
            }));
          } else {
            this.start();
          }
          return;
        }
        if (!st.paused && (st.leader || st.lid)) return;
        Object.assign(st, { paused: false, retryMs: 1500 });
        if (st.desired.key !== st.filter.key) {
          Object.assign(st, { filter: st.desired, gap: true });
          st.leaderQuery = st.filter.query;
        }
        toggleChannel(true);
        beginDiscovery();
      },
      stop() {
        Object.assign(st, { stopped: true, paused: true, gap: false });
        clearT('filter');
        if (st.usingWorker) {
          st.usingWorker = false;
          swBridge.streamHandlers.delete(workerHandler);
          if (swBridge.ready && swBridge.port) safeTry(() => swBridge.port.postMessage({ type: 'pause', paused: true }));
        }
        if (!st.leader && st.bc) postMsg({ type: 'bye', ts: Date.now() });
        resignLeader();
        toggleChannel(false);
      },
      nudge() {
        if (!isLive()) return;
        if (st.usingWorker) {
          if (swBridge.ready && swBridge.port) safeTry(() => swBridge.port.postMessage({ type: 'nudge', token: readAuthToken() }));
          return;
        }
        st.authBlocked = false;
        if (st.leader) return onMsg.nudge();
        if (!st.bc) return becomeLeader(Date.now());
        if (st.lid) postMsg({ type: 'nudge', ts: Date.now() });
        else if (!timers.disc) beginDiscovery();
      },
      setFilter, setSwarmId: setFilter,
    };
  }

  async function fetchEtagUnwrapped(url, o = {}) {
    const reqOpts = { etag: o.etag !== false, signal: o.signal, priority: o.priority };
    const res = await api(url, reqOpts);
    if (res && res._notModified) {
      if (res.data !== undefined && res.data !== null) return res.data;
      return api(url, { ...reqOpts, etag: false });
    }
    return res;
  }

  function buildQS(entries) {
    const p = parseQueryParams('');
    for (const [k, v] of entries) if (v !== undefined && v !== null && v !== '' && v !== 0) p.set(k, String(v));
    const s = p.toString();
    return s ? `?${s}` : '';
  }

  const USAGE_MAX = N.store?.getState?.().usageBySwarm?.maxEntries || 16;
  const USAGE_INTERVAL_MS = 15_000;
  const usageTabId = genTabId('utab');
  const [usageInFlight, usageListeners] = [new Map(), new Set()];
  let [usageBc, usageBcAttempted, usageVisBound] = [null, false, false];
  function closeUsageChannel() {
    if (usageBc) safeTry(() => usageBc.close());
    usageBc = null;
    usageBcAttempted = false;
  }
  function bindUsageChannelVisibility() {
    if (usageVisBound) return;
    usageVisBound = true;
    const syncVis = () => {
      if (isHostOccluded()) closeUsageChannel();
      else if (usageListeners.size > 0) getUsageChannel();
    };
    if (typeof document !== 'undefined' && typeof document.addEventListener === 'function') {
      document.addEventListener('visibilitychange', syncVis);
    }
    if (typeof window !== 'undefined' && typeof window.addEventListener === 'function') {
      window.addEventListener('nectere:host-visibility', syncVis);
      window.addEventListener('pagehide', closeUsageChannel);
      window.addEventListener('beforeunload', closeUsageChannel);
    }
    root.sidecar?.onHostVisibilityChange?.(syncVis);
  }
  function getUsageChannel() {
    if (isHostOccluded()) {
      if (usageBc) closeUsageChannel();
      return null;
    }
    if (usageBc || usageBcAttempted || typeof BroadcastChannel === 'undefined') return usageBc;
    bindUsageChannelVisibility();
    usageBcAttempted = true;
    safeTry(() => {
      usageBc = new BroadcastChannel(`nectere-usage-v1:${window.location?.pathname || '/'}`);
      usageBc.onmessage = (ev) => {
        if (isHostOccluded()) return;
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
    urlParams, isAuxView, initialSwarmId, initialSubTab, initialTaskName, currentConvId, isSidecarHosted, isHostOccluded,
    estimatePayloadBytes, setApproxBytes, getApproxBytes, trimCaches,
    getCachedDriver: () => cachedDriver,
    fetch: api, fetchBinary, postJson, getDriver, getTranscript, openTranscriptViewer, closeTranscriptViewer,
    openConversation, openWorkspaceFile, resolveOwnedPathUri, handoffToChat, setTabTitle,
    requestCredentialRefresh, createEventStream, normalizeWorkspaceKey, createUsageSync,
    getSwarmTree: (id) => api(`/api/swarms/${encodeURIComponent(id)}/tree`),
    fetchSwarmTaskDetail,
    fetchSwarmMemberDetail,
    getSwarmAccordDetail,
    fetchSwarmAccordDetail: getSwarmAccordDetail,
    getSwarmDetails,
    getProofItemRaw,
    invalidateSwarmDetailCache: (swarmId, boardSeq) => invalidateDetailCacheForSwarm(String(swarmId || '').trim(), boardSeq),
    clearEtagCache: () => {
      byteLruClear(etagCacheState);
      if (swBridge.ready && swBridge.port) safeTry(() => swBridge.port.postMessage({ type: 'clear_cache' }));
    },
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
    getSwarmBlackboard: (id, o = {}) => {
      const limit = o?.limit !== undefined && o?.limit !== null && o?.limit !== '' ? o.limit : 200;
      return api(`/api/swarms/${encodeURIComponent(id)}/blackboard${buildQS([
        ['kind', o.kind], ['domain', o.domain], ['status', o.status], ['file', o.file], ['since_seq', o.sinceSeq],
        ['limit', limit], ['include_ancestors', typeof o.includeAncestors === 'boolean' ? String(o.includeAncestors) : ''],
      ])}`);
    },
    getSwarmUsage: (id, inc = true) => api(`/api/swarms/${encodeURIComponent(id)}/usage${inc ? '?include_children=true' : ''}`),
    getSwarmDecisionCards: (id, o = {}) => {
      const sid = String(id || '').trim();
      if (!sid) return Promise.resolve(null);
      const limit = o?.limit !== undefined && o?.limit !== null && o?.limit !== '' ? o.limit : 50;
      const url = `/api/swarms/${encodeURIComponent(sid)}/decision-cards${buildQS([['since_seq', o.sinceSeq], ['limit', limit]])}`;
      return fetchEtagUnwrapped(url, o);
    },
    getSwarmDecisionCardDetail: (id, decisionId, o = {}) => {
      const sid = String(id || '').trim();
      const did = String(decisionId || '').trim();
      if (!sid || !did) return Promise.resolve(null);
      return fetchEtagUnwrapped(`/api/swarms/${encodeURIComponent(sid)}/decision-cards/${encodeURIComponent(did)}`, o);
    },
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
