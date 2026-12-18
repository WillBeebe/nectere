// SharedWorker: multiplexed SSE (/api/events) + singleflight 4 MiB byte-capped GET cache.
'use strict';

(function (scope) {
  const CACHE_MAX_ENTRIES = 32;
  const CACHE_MAX_BYTES = 4 * 1024 * 1024;
  const SSE_BUF_MAX = 512 * 1024;
  const MAX_KNOWN_SWARMS = 512;
  const PORT_PING_INTERVAL_MS = 15000;
  const PORT_DEAD_TIMEOUT_MS = 35000;
  const CACHE_IDLE_GRACE_MS = 60000;

  const ports = new Map(); // MessagePort -> { id, token, filter, paused, subscribe, knownSwarms, lastSeenAt }
  const cache = new Map(); // url -> { etag, uncompressedBytes, bytes, data }
  const inFlight = new Map(); // url -> Promise<result>
  let cacheBytes = 0;

  let sseAc = null;
  let sseReader = null;
  let sseRetryTimer = null;
  let sseFilterTimer = null;
  let livenessTimer = null;
  let cacheIdleTimer = null;
  let sseRetryMs = 1500;
  let sseStatus = 'polling';
  let sseFilter = { query: '', key: '*' };
  let sseToken = '';
  let sseAuthBlocked = false;
  let sseAuthBlockedToken = '';

  const safeTry = (fn) => { try { fn(); } catch (_) {} };
  const safeCancel = (r) => safeTry(() => r?.cancel?.()?.catch?.(() => {}));

  function readHeader(headers, name) {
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

  function estimateObjectBytes(val) {
    if (val === null || val === undefined) return 8;
    if (typeof val === 'string') return val.length * 2 + 16;
    if (typeof val !== 'object') return 16;
    const budget = { left: 4096 };
    const visiting = new Set();
    function measure(node, depth) {
      if (node === null || node === undefined) return 8;
      if (typeof node === 'string') return node.length * 2 + 16;
      if (typeof node !== 'object') return 16;
      if (ArrayBuffer.isView(node) || node instanceof ArrayBuffer) return node.byteLength + 32;
      if (visiting.has(node)) return 16;
      if (depth >= 10) return Array.isArray(node) ? (32 + node.length * 64) : (48 + Object.keys(node).length * 64);
      budget.left -= 1;
      visiting.add(node);
      try {
        if (Array.isArray(node)) {
          const len = node.length;
          const overhead = 32 + len * 8;
          if (len === 0) return overhead;
          const k = Math.min(len, depth <= 3 ? 32 : 16);
          let sum = 0;
          let actual = 0;
          for (let i = 0; i < k; i += 1) {
            if (i > 0 && budget.left <= 0) break;
            const idx = len <= k ? i : (k === 1 ? 0 : Math.floor((i * (len - 1)) / (k - 1)));
            sum += measure(node[idx], depth + 1);
            actual += 1;
          }
          return overhead + (actual > 0 ? Math.round((sum / actual) * len) : 0);
        }
        const keys = Object.keys(node);
        const len = keys.length;
        const overhead = 48 + len * 24;
        if (len === 0) return overhead;
        const k = Math.min(len, depth === 0 ? 64 : (depth <= 3 ? 32 : 16));
        let sum = 0;
        let actual = 0;
        for (let i = 0; i < k; i += 1) {
          if (i > 0 && budget.left <= 0) break;
          const idx = len <= k ? i : (k === 1 ? 0 : Math.floor((i * (len - 1)) / (k - 1)));
          const key = keys[idx];
          sum += key.length * 2 + measure(node[key], depth + 1);
          actual += 1;
        }
        return overhead + (actual > 0 ? Math.round((sum / actual) * len) : 0);
      } finally {
        visiting.delete(node);
      }
    }
    return measure(val, 0);
  }

  function estimatePayloadBytes(val, headers) {
    const uncomp = headers ? Number(readHeader(headers, 'X-Uncompressed-Bytes')) : 0;
    if (Number.isFinite(uncomp) && uncomp > 0) return Math.round(uncomp * 3);
    if (headers) {
      const ce = String(readHeader(headers, 'Content-Encoding') || '').trim().toLowerCase();
      if (!ce || ce === 'identity') {
        const cl = Number(readHeader(headers, 'Content-Length'));
        if (Number.isFinite(cl) && cl > 0) return Math.round(cl * 3);
      }
    }
    return estimateObjectBytes(val);
  }

  function cacheDelete(url) {
    const prev = cache.get(url);
    if (!prev) return false;
    cacheBytes = Math.max(0, cacheBytes - (prev.bytes || 0));
    return cache.delete(url);
  }

  function clearCacheIdleTimer() {
    if (cacheIdleTimer) {
      clearTimeout(cacheIdleTimer);
      cacheIdleTimer = null;
    }
  }

  function scheduleCacheIdleWipe() {
    if (cacheIdleTimer || !cache.size) return;
    cacheIdleTimer = setTimeout(() => {
      cacheIdleTimer = null;
      if (!hasAnyLivePort()) cacheClear();
    }, CACHE_IDLE_GRACE_MS);
  }

  function cacheClear() {
    clearCacheIdleTimer();
    cache.clear();
    cacheBytes = 0;
  }

  function cacheTouch(url) {
    const entry = cache.get(url);
    if (!entry) return null;
    cache.delete(url);
    cache.set(url, entry);
    return entry;
  }

  function cachePut(url, entry) {
    if (!url || !entry) return;
    cacheDelete(url);
    const bytes = Number(entry.bytes || 0);
    if (bytes > CACHE_MAX_BYTES) return;
    cache.set(url, entry);
    cacheBytes += bytes;
    while (cache.size > CACHE_MAX_ENTRIES || (cacheBytes > CACHE_MAX_BYTES && cache.size > 1)) {
      const oldest = cache.keys().next().value;
      if (oldest === undefined) break;
      cacheDelete(oldest);
    }
  }

  function postToPort(port, msg) {
    try {
      port.postMessage(msg);
      return true;
    } catch (_) {
      removePort(port);
      return false;
    }
  }

  function normalizePortFilter(raw) {
    if (!raw || raw.key === '*') {
      return { swarmIds: [], swarmSet: null, ws: '', runIds: [], runIdSet: null, includeNew: true, key: '*' };
    }
    const rawIds = Array.isArray(raw.swarmIds) ? raw.swarmIds : [];
    const ids = Array.from(new Set(rawIds.map((v) => String(v || '').trim()).filter(Boolean))).sort();
    if (ids.length > 64) {
      return { swarmIds: [], swarmSet: null, ws: '', runIds: [], runIdSet: null, includeNew: true, key: '*' };
    }
    const ws = String(raw.ws || '').trim();
    const rawRun = raw.runIds !== undefined ? raw.runIds : (raw.runId !== undefined ? raw.runId : raw.run_id);
    const rawRunList = Array.isArray(rawRun) ? rawRun : String(rawRun || '').split(',');
    const runIds = Array.from(new Set(rawRunList.map((v) => String(v || '').trim()).filter(Boolean))).sort();
    if (runIds.length > 64) {
      return { swarmIds: [], swarmSet: null, ws: '', runIds: [], runIdSet: null, includeNew: true, key: '*' };
    }
    if (!ids.length && !ws && !runIds.length) {
      return { swarmIds: [], swarmSet: null, ws: '', runIds: [], runIdSet: null, includeNew: true, key: '*' };
    }
    const includeNew = Boolean(raw.includeNew);
    const parts = [];
    if (ids.length) parts.push(`swarm_id=${ids.map(encodeURIComponent).join(',')}`);
    if (ws) parts.push(`ws=${ws === '*' ? '*' : encodeURIComponent(ws)}`);
    if (runIds.length) {
      parts.push(`run_id=${runIds.includes('*') ? '*' : runIds.map(encodeURIComponent).join(',')}`);
    }
    if (ids.length && includeNew) parts.push('include_new=1');
    const query = parts.join('&');
    return {
      swarmIds: ids,
      swarmSet: new Set(ids),
      ws,
      runIds,
      runIdSet: new Set(runIds),
      includeNew,
      key: query || '*',
    };
  }

  function activeSubscriberPorts() {
    const out = [];
    for (const [port, info] of ports.entries()) {
      if (info && info.subscribe && !info.paused) out.push([port, info]);
    }
    return out;
  }

  function hasAnyLivePort() {
    for (const info of ports.values()) {
      if (info && !info.paused) return true;
    }
    return false;
  }

  function pickAuthToken() {
    for (const info of ports.values()) {
      if (info && !info.paused && info.token) return info.token;
    }
    for (const info of ports.values()) {
      if (info && info.token) return info.token;
    }
    return sseToken || '';
  }

  function computeUnionFilter(activeList) {
    if (!activeList.length) return { query: '', key: '*' };
    const idSet = new Set();
    const wsSet = new Set();
    const runSet = new Set();
    let includeNew = false;
    for (let i = 0; i < activeList.length; i += 1) {
      const f = activeList[i][1].filter;
      if (!f || f.key === '*' || (!f.swarmIds.length && !f.ws && !(f.runIds && f.runIds.length))) {
        return { query: '', key: '*' };
      }
      for (let j = 0; j < f.swarmIds.length; j += 1) idSet.add(f.swarmIds[j]);
      if (idSet.size > 64) return { query: '', key: '*' };
      if (f.ws) wsSet.add(f.ws);
      if (Array.isArray(f.runIds)) {
        for (let j = 0; j < f.runIds.length; j += 1) runSet.add(f.runIds[j]);
        if (runSet.size > 64) return { query: '', key: '*' };
      }
      if (f.includeNew) includeNew = true;
    }
    const ids = Array.from(idSet).sort();
    const runs = Array.from(runSet).sort();
    let ws = '';
    if (wsSet.has('*') || wsSet.size > 1) ws = '*';
    else if (wsSet.size === 1) ws = Array.from(wsSet)[0];
    if (!ids.length && !ws && !runs.length) return { query: '', key: '*' };
    const parts = [];
    if (ids.length) parts.push(`swarm_id=${ids.map(encodeURIComponent).join(',')}`);
    if (ws) parts.push(`ws=${ws === '*' ? '*' : encodeURIComponent(ws)}`);
    if (runs.length) parts.push(`run_id=${runs.includes('*') ? '*' : runs.map(encodeURIComponent).join(',')}`);
    if (ids.length && includeNew) parts.push('include_new=1');
    const query = parts.join('&');
    return { query, key: query || '*' };
  }

  function broadcastStatus(mode) {
    sseStatus = mode;
    for (const [port, info] of ports.entries()) {
      if (info && info.subscribe && !info.paused) {
        postToPort(port, { type: 'status', mode });
      }
    }
  }

  function portMatchesEvent(info, eventName, payload) {
    if (!info || !info.subscribe || info.paused) return false;
    if (eventName === 'prefs') return true;
    const f = info.filter;
    if (!f || f.key === '*') return true;
    if (eventName === 'run') {
      const rid = String(payload?.run_id || payload?.runId || '');
      if (!f.runIdSet || !f.runIdSet.size) return false;
      if (f.runIdSet.has('*')) return true;
      return Boolean(rid && f.runIdSet.has(rid));
    }
    const sid = String(payload?.swarm_id || payload?.swarmId || '');
    if (eventName === 'blackboard') {
      return Boolean(sid && f.swarmSet && f.swarmSet.has(sid));
    }
    if (!sid) return true;
    if (sid === '_workspace') {
      return Boolean(f.ws || f.swarmSet?.has(sid));
    }
    if (sid.startsWith('workspace:')) {
      if (f.ws === '*') return true;
      const targetWs = sid.slice(10);
      return Boolean((f.ws && targetWs === f.ws) || f.swarmSet?.has(sid));
    }
    if (f.swarmSet?.has(sid)) return true;
    if (f.includeNew) {
      if (!info.knownSwarms) info.knownSwarms = new Set();
      if (info.knownSwarms.has(sid)) return false;
      if (info.knownSwarms.size >= MAX_KNOWN_SWARMS) {
        f.includeNew = false;
        return false;
      }
      info.knownSwarms.add(sid);
      return true;
    }
    return Boolean(f.ws && f.ws === sid);
  }

  function broadcastEvent(eventName, payload) {
    for (const [port, info] of Array.from(ports.entries())) {
      if (portMatchesEvent(info, eventName, payload)) {
        postToPort(port, { type: 'event', eventName, payload });
      }
    }
  }

  function clearSseTimers() {
    if (sseRetryTimer) {
      clearTimeout(sseRetryTimer);
      sseRetryTimer = null;
    }
    if (sseFilterTimer) {
      clearTimeout(sseFilterTimer);
      sseFilterTimer = null;
    }
  }

  function abortSse() {
    if (sseRetryTimer) {
      clearTimeout(sseRetryTimer);
      sseRetryTimer = null;
    }
    safeCancel(sseReader);
    sseReader = null;
    const ac = sseAc;
    sseAc = null;
    if (ac) safeTry(() => ac.abort());
  }

  function scheduleSseReconnect(overrideMs = null) {
    if (sseRetryTimer || sseAuthBlocked || !activeSubscriberPorts().length) return;
    broadcastStatus('polling');
    const hasOverride = typeof overrideMs === 'number' && overrideMs >= 0;
    const delay = hasOverride ? overrideMs : sseRetryMs;
    sseRetryMs = hasOverride ? 1500 : Math.min(12000, Math.floor(sseRetryMs * 1.6));
    sseRetryTimer = setTimeout(() => {
      sseRetryTimer = null;
      if (!sseAuthBlocked && activeSubscriberPorts().length) connectSse();
    }, delay);
  }

  async function connectSse() {
    const active = activeSubscriberPorts();
    if (!active.length || sseAc || sseAuthBlocked) return;
    if (typeof AbortController === 'undefined' || typeof fetch !== 'function') {
      broadcastStatus('polling');
      return;
    }
    sseFilter = computeUnionFilter(active);
    sseToken = pickAuthToken();
    const ac = (sseAc = new AbortController());
    let localReader = null;
    let customReconnectMs = null;
    try {
      const headers = { Accept: 'text/event-stream' };
      if (sseToken) headers['X-Sidecar-Token'] = sseToken;
      const url = sseFilter.query ? `/api/events?${sseFilter.query}` : '/api/events';
      const resp = await fetch(url, { method: 'GET', headers, signal: ac.signal });
      if (sseAc !== ac || !activeSubscriberPorts().length) return;
      if (resp.status === 401) {
        sseAuthBlocked = true;
        sseAuthBlockedToken = sseToken;
        broadcastStatus('polling');
        for (const [port, info] of Array.from(ports.entries())) {
          if (info && !info.paused) postToPort(port, { type: 'auth_expired' });
        }
        return;
      }
      const ct = String(readHeader(resp.headers, 'content-type') || '').toLowerCase();
      if (!resp.ok || !ct.includes('text/event-stream') || !resp.body?.getReader) return;
      sseAuthBlocked = false;
      sseAuthBlockedToken = '';
      sseRetryMs = 1500;
      broadcastStatus('sse');
      localReader = sseReader = resp.body.getReader();
      const decoder = typeof TextDecoder === 'function' ? new TextDecoder() : null;
      let decodeStream = true;
      const decodeChunk = (v) => {
        if (typeof v === 'string') return v;
        if (!decoder) return String(v || '');
        if (!decodeStream) return decoder.decode(v);
        try { return decoder.decode(v, { stream: true }); }
        catch (_) { decodeStream = false; return decoder.decode(v); }
      };
      let buf = '';
      let breakStream = false;
      while (sseAc === ac && activeSubscriberPorts().length && !breakStream) {
        const { value, done } = await localReader.read();
        if (done) break;
        buf += decodeChunk(value);
        if (buf.length > SSE_BUF_MAX) {
          const lastSep = buf.lastIndexOf('\n\n');
          buf = lastSep >= 0 ? buf.slice(lastSep + 2) : buf.slice(-65536);
        }
        const frames = buf.split(/\r?\n\r?\n/);
        buf = frames.pop() || '';
        for (let i = 0; i < frames.length; i += 1) {
          const frame = frames[i];
          if (!frame) continue;
          let eventName = 'message';
          const dataLines = [];
          const lines = frame.split(/\r?\n/);
          for (let j = 0; j < lines.length; j += 1) {
            const line = lines[j];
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
              ? 15000 + Math.floor(Math.random() * 5000)
              : 300 + Math.floor(Math.random() * 400);
            breakStream = true;
            safeCancel(localReader);
            break;
          }
          broadcastEvent(eventName, payload);
        }
      }
    } catch (_) {
    } finally {
      const wasCurrent = sseAc === ac;
      if (sseReader === localReader) sseReader = null;
      safeCancel(localReader);
      if (wasCurrent) sseAc = null;
      if (wasCurrent && !sseAuthBlocked && activeSubscriberPorts().length) scheduleSseReconnect(customReconnectMs);
      else if (wasCurrent || !activeSubscriberPorts().length) sseStatus = 'polling';
    }
  }

  function reconcileSse(immediate = false) {
    if (!hasAnyLivePort()) {
      clearSseTimers();
      abortSse();
      sseStatus = 'polling';
      scheduleCacheIdleWipe();
      return;
    }
    clearCacheIdleTimer();
    const active = activeSubscriberPorts();
    if (!active.length) {
      clearSseTimers();
      abortSse();
      sseStatus = 'polling';
      return;
    }
    if (sseAuthBlocked) return;
    const nextFilter = computeUnionFilter(active);
    if (!sseAc && !sseRetryTimer) {
      sseFilter = nextFilter;
      sseRetryMs = 1500;
      void connectSse();
      return;
    }
    if (nextFilter.key !== sseFilter.key) {
      const swap = () => {
        sseFilterTimer = null;
        const curActive = activeSubscriberPorts();
        if (!curActive.length || sseAuthBlocked) return;
        const desired = computeUnionFilter(curActive);
        if (desired.key === sseFilter.key && sseAc) return;
        sseFilter = desired;
        sseRetryMs = 1500;
        abortSse();
        void connectSse();
      };
      if (immediate) {
        if (sseFilterTimer) { clearTimeout(sseFilterTimer); sseFilterTimer = null; }
        swap();
      } else if (!sseFilterTimer) {
        sseFilterTimer = setTimeout(swap, 200);
      }
    }
  }

  async function handleCachedFetch(port, msg) {
    const reqId = msg.reqId;
    const url = String(msg.url || '');
    const clientEtag = String(msg.clientEtag || '');
    const token = String(msg.token || pickAuthToken() || '');
    const useEtag = msg.etag !== false;

    const sendRes = (res) => {
      if (!ports.has(port)) return;
      if (res.ok && (res.status === 304 || res.status === 200) && clientEtag && res.etag && clientEtag === res.etag) {
        postToPort(port, {
          type: 'fetch_result', reqId, ok: true, status: 304,
          etag: res.etag, uncompressedBytes: res.uncompressedBytes, bytes: res.bytes,
          sameAsClient: true,
        });
        return;
      }
      postToPort(port, {
        type: 'fetch_result', reqId,
        ok: res.ok, status: res.status, etag: res.etag,
        uncompressedBytes: res.uncompressedBytes, bytes: res.bytes,
        data: res.data, error: res.error,
      });
    };

    try {
      let flight = useEtag ? inFlight.get(url) : null;
      if (!flight) {
        flight = (async () => {
          const cached = useEtag ? cacheTouch(url) : null;
          const headers = { ...(msg.headers || {}) };
          if (token && !headers['X-Sidecar-Token']) headers['X-Sidecar-Token'] = token;
          if (useEtag && cached?.etag && !headers['If-None-Match'] && !headers['if-none-match']) {
            headers['If-None-Match'] = cached.etag;
          }
          const resp = await fetch(url, { method: 'GET', headers });
          if (useEtag && resp.status === 304) {
            if (cached) {
              const respEtag = readHeader(resp.headers, 'ETag') || cached.etag;
              cachePut(url, { ...cached, etag: respEtag });
              return {
                ok: true, status: 304, etag: respEtag,
                uncompressedBytes: cached.uncompressedBytes, bytes: cached.bytes, data: cached.data,
              };
            }
            return {
              ok: true, status: 304, etag: readHeader(resp.headers, 'ETag'),
              uncompressedBytes: 0, bytes: 0, data: null,
            };
          }
          const clone = typeof resp.clone === 'function' ? resp.clone() : null;
          let data = {};
          let parseError = '';
          try {
            data = await resp.json();
          } catch (jsonErr) {
            let rawText = '';
            const textSrc = clone && typeof clone.text === 'function'
              ? clone
              : (!clone && typeof resp.text === 'function' ? resp : null);
            if (textSrc) {
              try { rawText = String(await textSrc.text() || '').trim().slice(0, 512); } catch (_) {}
            }
            parseError = rawText || String(jsonErr?.message || `Invalid JSON response (HTTP ${resp.status})`);
            data = { error: parseError };
          }
          const respEtag = readHeader(resp.headers, 'ETag');
          const uncompHdr = Number(readHeader(resp.headers, 'X-Uncompressed-Bytes')) || 0;
          const bytes = estimatePayloadBytes(data, resp.headers);
          const uncompressedBytes = uncompHdr > 0 ? uncompHdr : Math.round(bytes / 3);
          const effectiveOk = Boolean(resp.ok) && !parseError;
          if (effectiveOk) {
            sseAuthBlocked = false;
            sseAuthBlockedToken = '';
          }
          if (effectiveOk && useEtag) {
            if (respEtag && hasAnyLivePort()) {
              clearCacheIdleTimer();
              cachePut(url, { etag: respEtag, uncompressedBytes, bytes, data });
            } else if (!respEtag) {
              cacheDelete(url);
            }
          }
          return {
            ok: effectiveOk, status: resp.status, etag: respEtag,
            uncompressedBytes, bytes, data, ...(parseError ? { error: parseError } : {}),
          };
        })().finally(() => {
          if (inFlight.get(url) === flight) inFlight.delete(url);
        });
        if (useEtag) inFlight.set(url, flight);
      }
      const res = await flight;
      sendRes(res);
    } catch (err) {
      sendRes({
        ok: false, status: 0, etag: '', uncompressedBytes: 0, bytes: 0,
        data: null, error: String(err?.message || 'Worker fetch failed'),
      });
    }
  }

  function stopLivenessSweep() {
    if (livenessTimer) {
      clearInterval(livenessTimer);
      livenessTimer = null;
    }
  }

  function sweepDeadPorts(now = Date.now()) {
    if (!ports.size) {
      stopLivenessSweep();
      return 0;
    }
    let evicted = 0;
    for (const [port, info] of Array.from(ports.entries())) {
      const last = info ? Number(info.lastSeenAt || 0) : 0;
      if (last > 0 && (now - last) > PORT_DEAD_TIMEOUT_MS) {
        ports.delete(port);
        safeTry(() => port.close?.());
        evicted += 1;
      } else {
        postToPort(port, { type: 'ping', ts: now });
      }
    }
    if (evicted > 0) reconcileSse(true);
    if (!ports.size) stopLivenessSweep();
    return evicted;
  }

  function ensureLivenessSweep() {
    if (livenessTimer || !ports.size || typeof setInterval !== 'function') return;
    livenessTimer = setInterval(() => {
      sweepDeadPorts(Date.now());
    }, PORT_PING_INTERVAL_MS);
  }

  function removePort(port) {
    if (!ports.delete(port)) return;
    safeTry(() => port.close?.());
    if (!ports.size) stopLivenessSweep();
    reconcileSse(true);
  }

  function applyPortToken(info, rawToken) {
    if (!rawToken) return;
    const tok = String(rawToken);
    info.token = tok;
    sseToken = tok;
    if (sseAuthBlocked && tok !== sseAuthBlockedToken) {
      sseAuthBlocked = false;
      sseAuthBlockedToken = '';
    }
  }

  function handlePortMessage(port, msg) {
    if (!msg || typeof msg !== 'object') return;
    let info = ports.get(port);
    if (!info) {
      info = {
        id: '',
        token: '',
        filter: { swarmIds: [], swarmSet: null, ws: '', runIds: [], runIdSet: null, includeNew: true, key: '*' },
        paused: false,
        subscribe: false,
        knownSwarms: null,
        lastSeenAt: Date.now(),
      };
      ports.set(port, info);
      ensureLivenessSweep();
    } else {
      info.lastSeenAt = Date.now();
    }
    switch (msg.type) {
      case 'hello':
        if (msg.clientId) info.id = String(msg.clientId);
        applyPortToken(info, msg.token);
        if (msg.filter !== undefined) info.filter = normalizePortFilter(msg.filter);
        if (msg.paused !== undefined) info.paused = Boolean(msg.paused);
        if (msg.subscribe !== undefined) info.subscribe = Boolean(msg.subscribe);
        postToPort(port, { type: 'welcome', status: sseStatus });
        reconcileSse(false);
        break;
      case 'subscribe':
        applyPortToken(info, msg.token);
        info.subscribe = true;
        if (msg.filter !== undefined) info.filter = normalizePortFilter(msg.filter);
        if (msg.paused !== undefined) info.paused = Boolean(msg.paused);
        postToPort(port, { type: 'status', mode: sseStatus });
        reconcileSse(Boolean(msg.immediate));
        break;
      case 'pause':
        info.paused = true;
        postToPort(port, { type: 'status', mode: 'polling' });
        reconcileSse(true);
        break;
      case 'resume':
        applyPortToken(info, msg.token);
        info.paused = false;
        if (msg.filter !== undefined) info.filter = normalizePortFilter(msg.filter);
        if (msg.subscribe !== undefined) info.subscribe = Boolean(msg.subscribe);
        postToPort(port, { type: 'status', mode: sseStatus });
        reconcileSse(true);
        break;
      case 'nudge':
        applyPortToken(info, msg.token);
        sseAuthBlocked = false;
        sseAuthBlockedToken = '';
        if (activeSubscriberPorts().length && !sseAc) {
          sseRetryMs = 1500;
          if (sseRetryTimer) { clearTimeout(sseRetryTimer); sseRetryTimer = null; }
          void connectSse();
        }
        break;
      case 'fetch':
        if (!info.paused) clearCacheIdleTimer();
        void handleCachedFetch(port, msg);
        break;
      case 'clear_cache':
        cacheClear();
        break;
      case 'bye':
        removePort(port);
        break;
      case 'ping':
        postToPort(port, { type: 'pong', ts: msg.ts });
        break;
      case 'pong':
        break;
      default:
        break;
    }
  }

  function onConnect(ev) {
    const port = ev?.ports?.[0];
    if (!port || ports.has(port)) return;
    ports.set(port, {
      id: '',
      token: '',
      filter: { swarmIds: [], swarmSet: null, ws: '', runIds: [], runIdSet: null, includeNew: true, key: '*' },
      paused: false,
      subscribe: false,
      knownSwarms: null,
      lastSeenAt: Date.now(),
    });
    ensureLivenessSweep();
    port.onmessage = (e) => handlePortMessage(port, e?.data);
    port.onmessageerror = () => removePort(port);
    if (typeof port.start === 'function') port.start();
  }

  scope.onconnect = onConnect;

  // Test/diagnostic inspection handle (harmless in SharedWorkerGlobalScope).
  scope.__nectereSharedWorker = {
    onConnect,
    sweepDeadPorts,
    getStats: () => ({
      ports: ports.size,
      activeSubscribers: activeSubscriberPorts().length,
      cacheEntries: cache.size,
      cacheBytes,
      cacheMaxBytes: CACHE_MAX_BYTES,
      sseStatus,
      sseFilterKey: sseFilter.key,
      sseAuthBlocked,
      cacheIdlePending: Boolean(cacheIdleTimer),
    }),
    clearCache: cacheClear,
  };
})(typeof self !== 'undefined' ? self : globalThis);
