(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const sr = (typeof window.__ANTIGRAVITY_SIDECAR_SEARCH__ === 'string' && window.__ANTIGRAVITY_SIDECAR_SEARCH__) || window.location.search || '';
  const urlParams = new URLSearchParams(sr && !sr.startsWith('?') ? `?${sr}` : sr);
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
  async function api(path, opts = {}) {
    const isHigh = opts.priority === 'high' || String(opts.method || 'GET').toUpperCase() !== 'GET';
    const timeoutMs = opts.timeoutMs !== undefined ? Number(opts.timeoutMs) : 15000;
    const { priority: _p, timeoutMs: _t, signal: callerSignal, ...forwardOpts } = opts;
    const exec = async () => {
      const { signal, cleanup, timedOut } = createTimeoutSignal(callerSignal, timeoutMs);
      try {
        const resp = await rawFetch(path, { ...forwardOpts, ...(signal ? { signal } : {}) });
        const data = await resp.json().catch(() => ({}));
        if (!resp.ok) {
          const msg = resp.status === 401
            ? 'Sidecar session credentials expired.' : N.fmt.redactPaths(data.error || `Request failed (${resp.status})`);
          if (resp.status === 401) N.ui?.setAuthExpired?.(true);
          throw Object.assign(new Error(msg), { status: resp.status });
        }
        N.ui?.setAuthExpired?.(false);
        return data;
      } catch (err) {
        if (timedOut() && !callerSignal?.aborted) throw Object.assign(new Error('Request timed out'), { name: 'TimeoutError' });
        throw err;
      } finally { cleanup(); }
    };
    return isHigh ? exec() : scheduleBg(exec, callerSignal);
  }
  const postJson = (path, body = {}) => (N.api?.fetch || api)(path, { method: 'POST', body: JSON.stringify(body) });
  function openConversation(convId) {
    if (!convId) return;
    if (window.sidecar?.ui?.toggleConversation) {
      return window.sidecar.ui.toggleConversation(convId, isAuxView ? { split: 'left' } : { split: 'right', replace: true });
    }
    N.ui?.showToast('Open Nectere inside Antigravity to open conversations directly.', { variant: 'warn' });
  }
  function openWorkspaceFile(pathOrUri) {
    if (!pathOrUri) return false;
    const uri = String(pathOrUri).startsWith('file://') ? String(pathOrUri) : `file://${pathOrUri}`;
    if (window.sidecar?.ui?.toggleAuxPane) {
      window.sidecar.ui.toggleAuxPane({ tabType: 'fileView', uri });
      return true;
    }
    N.ui?.showToast('Open Nectere inside Antigravity to inspect workspace files natively.', { variant: 'warn' });
    return false;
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
  async function handoffToChat({ prompt, targetConvId = '', title = 'Nectere follow-up' }) {
    const cleanPrompt = String(prompt || '').trim();
    if (!cleanPrompt) return;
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
      if (window.sidecar?.ui?.addArtifactComment) {
        window.sidecar.ui.addArtifactComment({
          uri: 'sidecar://nectere/dag_runner/', comment: cleanPrompt, pageTitle: title, fallbackConversationId: destConv || undefined,
        });
        return N.ui?.showToast('Staged prompt as a note in your chat composer.', { variant: 'info', durationMs: 4000 });
      }
      N.ui?.showToast(`Could not reach chat: ${N.fmt.redactPaths(err.message)}`, { variant: 'err' });
    }
  }
  let lastTabTitle = '';
  function setTabTitle(title) {
    const next = title || 'Nectere';
    if (next === lastTabTitle) return;
    lastTabTitle = next;
    window.sidecar?.ui?.setTabTitle?.(next);
  }
  function requestCredentialRefresh() {
    if (window.sidecar?.auth?.requestCredentialRefresh) {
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
    const p = new URLSearchParams();
    for (const [k, v] of entries) if (v !== undefined && v !== null && v !== '' && v !== 0) p.set(k, String(v));
    const s = p.toString();
    return s ? `?${s}` : '';
  }

  const USAGE_MAX = 48;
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
  function lruGetUsage(cacheMap, id) {
    if (!(cacheMap instanceof Map) || !id) return null;
    const entry = cacheMap.get(id);
    if (!entry) return null;
    cacheMap.delete(id);
    cacheMap.set(id, entry);
    return entry;
  }
  function lruSetUsage(cacheMap, id, entry, maxEntries = USAGE_MAX) {
    if (!(cacheMap instanceof Map) || !id) return entry;
    cacheMap.delete(id);
    cacheMap.set(id, entry);
    while (cacheMap.size > maxEntries) cacheMap.delete(cacheMap.keys().next().value);
    return entry;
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
    urlParams, isAuxView, initialSwarmId, initialSubTab, initialTaskName, currentConvId,
    fetch: api, postJson, openConversation, openWorkspaceFile, resolveOwnedPathUri, handoffToChat, setTabTitle,
    requestCredentialRefresh, createEventStream, normalizeWorkspaceKey, createUsageSync,
    getSwarmTree: (id) => api(`/api/swarms/${encodeURIComponent(id)}/tree`),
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
      return postJson('/api/prefs', p);
    },
  };
})(window);
