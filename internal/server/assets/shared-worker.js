// SharedWorker: multiplexed SSE (/api/events) + singleflight 4 MiB byte-capped GET cache.
'use strict';

(function (scope) {
  const CACHE_MAX_ENTRIES = 32;
  const CACHE_MAX_BYTES = 4 * 1024 * 1024;
  const SSE_BUF_MAX = 512 * 1024;

  const ports = new Map(); // MessagePort -> { id, token, filter, paused, subscribe }
  const cache = new Map(); // url -> { etag, uncompressedBytes, bytes, data }
  const inFlight = new Map(); // url -> Promise<result>
  let cacheBytes = 0;

  let sseAc = null;
  let sseReader = null;
  let sseRetryTimer = null;
  let sseFilterTimer = null;
  let sseRetryMs = 1500;
  let sseStatus = 'polling';
  let sseFilter = { query: '', key: '*' };
  let sseToken = '';

  const safeTry = (fn) => { try { fn(); } catch (_) {} };
  const safeCancel = (r) => safeTry(() => r?.cancel?.()?.catch?.(() => {}));

  function detachString(s) {
    if (!s) return '';
    if (s.length > 4096) return JSON.parse(JSON.stringify(s));
    return s.split('').join('');
  }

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

  function cacheClear() {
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
    if (!raw || raw.key === '*') return { swarmIds: [], ws: '', includeNew: true, key: '*' };
    const rawIds = Array.isArray(raw.swarmIds) ? raw.swarmIds : [];
    const ids = Array.from(new Set(rawIds.map((v) => String(v || '').trim()).filter(Boolean))).sort();
    if (ids.length > 64) return { swarmIds: [], ws: '', includeNew: true, key: '*' };
    const ws = String(raw.ws || '').trim();
    if (!ids.length && !ws) return { swarmIds: [], ws: '', includeNew: true, key: '*' };
    const includeNew = Boolean(raw.includeNew);
    const parts = [];
    if (ids.length) parts.push(`swarm_id=${ids.map(encodeURIComponent).join(',')}`);
    if (ws) parts.push(`ws=${ws === '*' ? '*' : encodeURIComponent(ws)}`);
    if (ids.length && includeNew) parts.push('include_new=1');
    const query = parts.join('&');
    return { swarmIds: ids, ws, includeNew, key: query || '*' };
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
    let includeNew = false;
    for (let i = 0; i < activeList.length; i += 1) {
      const f = activeList[i][1].filter;
      if (!f || f.key === '*' || (!f.swarmIds.length && !f.ws)) {
        return { query: '', key: '*' };
      }
      for (let j = 0; j < f.swarmIds.length; j += 1) idSet.add(f.swarmIds[j]);
      if (idSet.size > 64) return { query: '', key: '*' };
      if (f.ws) wsSet.add(f.ws);
      if (f.includeNew) includeNew = true;
    }
    const ids = Array.from(idSet).sort();
    let ws = '';
    if (wsSet.has('*') || wsSet.size > 1) ws = '*';
    else if (wsSet.size === 1) ws = Array.from(wsSet)[0];
    if (!ids.length && !ws) return { query: '', key: '*' };
    const parts = [];
    if (ids.length) parts.push(`swarm_id=${ids.map(encodeURIComponent).join(',')}`);
    if (ws) parts.push(`ws=${ws === '*' ? '*' : encodeURIComponent(ws)}`);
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
    if (!f || f.key === '*' || f.includeNew) return true;
    const sid = String(payload?.swarm_id || payload?.swarmId || '');
    if (!sid || sid === '_workspace' || sid.startsWith('workspace:')) return true;
    return f.swarmIds.includes(sid);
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
    if (sseRetryTimer || !activeSubscriberPorts().length) return;
    broadcastStatus('polling');
    const hasOverride = typeof overrideMs === 'number' && overrideMs >= 0;
    const delay = hasOverride ? overrideMs : sseRetryMs;
    sseRetryMs = hasOverride ? 1500 : Math.min(12000, Math.floor(sseRetryMs * 1.6));
    sseRetryTimer = setTimeout(() => {
      sseRetryTimer = null;
      if (activeSubscriberPorts().length) connectSse();
    }, delay);
  }

  async function connectSse() {
    const active = activeSubscriberPorts();
    if (!active.length || sseAc) return;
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
        for (const [port, info] of Array.from(ports.entries())) {
          if (info && !info.paused) postToPort(port, { type: 'auth_expired' });
        }
        return;
      }
      const ct = String(readHeader(resp.headers, 'content-type') || '').toLowerCase();
      if (!resp.ok || !ct.includes('text/event-stream') || !resp.body?.getReader) return;
      sseRetryMs = 1500;
      broadcastStatus('sse');
      localReader = sseReader = resp.body.getReader();
      const decoder = new TextDecoder();
      let decodeStream = true;
      const decodeChunk = (v) => {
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
          buf = detachString(lastSep >= 0 ? buf.slice(lastSep + 2) : buf.slice(-65536));
        }
        const frames = buf.split(/\r?\n\r?\n/);
        const tail = frames.pop() || '';
        buf = detachString(tail);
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
      if (sseReader === localReader) sseReader = null;
      safeCancel(localReader);
      if (sseAc === ac) sseAc = null;
      if (activeSubscriberPorts().length) scheduleSseReconnect(customReconnectMs);
      else sseStatus = 'polling';
    }
  }

  function reconcileSse(immediate = false) {
    if (!hasAnyLivePort()) {
      clearSseTimers();
      abortSse();
      sseStatus = 'polling';
      cacheClear();
      return;
    }
    const active = activeSubscriberPorts();
    if (!active.length) {
      clearSseTimers();
      abortSse();
      sseStatus = 'polling';
      return;
    }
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
        if (!curActive.length) return;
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
          const data = await resp.json().catch(() => ({}));
          const respEtag = readHeader(resp.headers, 'ETag');
          const uncompHdr = Number(readHeader(resp.headers, 'X-Uncompressed-Bytes')) || 0;
          const bytes = estimatePayloadBytes(data, resp.headers);
          const uncompressedBytes = uncompHdr > 0 ? uncompHdr : Math.round(bytes / 3);
          if (resp.ok && useEtag) {
            if (respEtag && hasAnyLivePort()) {
              cachePut(url, { etag: respEtag, uncompressedBytes, bytes, data });
            } else if (!respEtag) {
              cacheDelete(url);
            }
          }
          return {
            ok: Boolean(resp.ok), status: resp.status, etag: respEtag,
            uncompressedBytes, bytes, data,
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

  function removePort(port) {
    if (!ports.delete(port)) return;
    safeTry(() => port.close?.());
    reconcileSse(true);
  }

  function handlePortMessage(port, msg) {
    if (!msg || typeof msg !== 'object') return;
    let info = ports.get(port);
    if (!info) {
      info = { id: '', token: '', filter: { swarmIds: [], ws: '', includeNew: true, key: '*' }, paused: false, subscribe: false };
      ports.set(port, info);
    }
    switch (msg.type) {
      case 'hello':
        if (msg.clientId) info.id = String(msg.clientId);
        if (msg.token) {
          info.token = String(msg.token);
          sseToken = info.token;
        }
        if (msg.filter !== undefined) info.filter = normalizePortFilter(msg.filter);
        if (msg.paused !== undefined) info.paused = Boolean(msg.paused);
        if (msg.subscribe !== undefined) info.subscribe = Boolean(msg.subscribe);
        postToPort(port, { type: 'welcome', status: sseStatus });
        reconcileSse(false);
        break;
      case 'subscribe':
        if (msg.token) {
          info.token = String(msg.token);
          sseToken = info.token;
        }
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
        if (msg.token) {
          info.token = String(msg.token);
          sseToken = info.token;
        }
        info.paused = false;
        if (msg.filter !== undefined) info.filter = normalizePortFilter(msg.filter);
        if (msg.subscribe !== undefined) info.subscribe = Boolean(msg.subscribe);
        postToPort(port, { type: 'status', mode: sseStatus });
        reconcileSse(true);
        break;
      case 'nudge':
        if (activeSubscriberPorts().length && !sseAc) {
          sseRetryMs = 1500;
          if (sseRetryTimer) { clearTimeout(sseRetryTimer); sseRetryTimer = null; }
          void connectSse();
        }
        break;
      case 'fetch':
        void handleCachedFetch(port, msg);
        break;
      case 'clear_cache':
        cacheClear();
        break;
      case 'bye':
        removePort(port);
        break;
      case 'ping':
        postToPort(port, { type: 'pong' });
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
      filter: { swarmIds: [], ws: '', includeNew: true, key: '*' },
      paused: false,
      subscribe: false,
    });
    port.onmessage = (e) => handlePortMessage(port, e?.data);
    port.onmessageerror = () => removePort(port);
    if (typeof port.start === 'function') port.start();
  }

  scope.onconnect = onConnect;

  // Test/diagnostic inspection handle (harmless in SharedWorkerGlobalScope).
  scope.__nectereSharedWorker = {
    onConnect,
    getStats: () => ({
      ports: ports.size,
      activeSubscribers: activeSubscriberPorts().length,
      cacheEntries: cache.size,
      cacheBytes,
      cacheMaxBytes: CACHE_MAX_BYTES,
      sseStatus,
      sseFilterKey: sseFilter.key,
    }),
    clearCache: cacheClear,
  };
})(typeof self !== 'undefined' ? self : globalThis);
