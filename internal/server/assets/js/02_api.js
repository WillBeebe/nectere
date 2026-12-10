(function (root) {
  const N = (root.__nectere = root.__nectere || {});

  // Read host-injected search string first so SafeContentFrame blob: iframes resolve ?view=aux accurately.
  function readSearchParams() {
    const raw = (typeof window.__ANTIGRAVITY_SIDECAR_SEARCH__ === 'string' && window.__ANTIGRAVITY_SIDECAR_SEARCH__)
      ? window.__ANTIGRAVITY_SIDECAR_SEARCH__
      : (window.location.search || '');
    const normalized = raw && !raw.startsWith('?') ? `?${raw}` : raw;
    return new URLSearchParams(normalized);
  }

  const urlParams = readSearchParams();
  const isAuxView = urlParams.get('view') === 'aux';

  function currentConvId() {
    return window.sidecar?.conversationId || urlParams.get('conversationId') || '';
  }

  async function rawFetch(path, opts = {}) {
    if (window.sidecar?.fetch) {
      return window.sidecar.fetch(path, opts);
    }
    const tok = urlParams.get('token');
    const headers = { ...(opts.headers || {}) };
    if (opts.body !== undefined && !headers['Content-Type']) {
      headers['Content-Type'] = 'application/json';
    }
    if (tok) headers['X-Sidecar-Token'] = tok;
    return fetch(path, { ...opts, headers });
  }

  const MAX_BG_CONCURRENT = 3;
  const DEFAULT_FETCH_TIMEOUT_MS = 15000;
  let bgInFlight = 0;
  const bgQueue = [];

  function makeAbortError() {
    if (typeof DOMException !== 'undefined') {
      return new DOMException('The operation was aborted.', 'AbortError');
    }
    const err = new Error('The operation was aborted.');
    err.name = 'AbortError';
    return err;
  }

  function drainBgQueue() {
    while (bgInFlight < MAX_BG_CONCURRENT && bgQueue.length) {
      const next = bgQueue.shift();
      if (next.cancelled) continue;
      next.start();
    }
  }

  function scheduleBg(fn, signal) {
    if (signal?.aborted) {
      return Promise.reject(makeAbortError());
    }
    return new Promise((resolve, reject) => {
      const entry = {
        cancelled: false,
        start: null,
      };
      const onAbort = () => {
        entry.cancelled = true;
        const idx = bgQueue.indexOf(entry);
        if (idx >= 0) bgQueue.splice(idx, 1);
        reject(makeAbortError());
      };
      const run = () => {
        if (signal) signal.removeEventListener('abort', onAbort);
        if (entry.cancelled || signal?.aborted) {
          reject(makeAbortError());
          drainBgQueue();
          return;
        }
        bgInFlight += 1;
        Promise.resolve()
          .then(fn)
          .then(resolve, reject)
          .finally(() => {
            bgInFlight = Math.max(0, bgInFlight - 1);
            drainBgQueue();
          });
      };
      entry.start = run;
      if (bgInFlight < MAX_BG_CONCURRENT) {
        run();
      } else {
        if (signal) signal.addEventListener('abort', onAbort, { once: true });
        bgQueue.push(entry);
      }
    });
  }

  function createTimeoutSignal(callerSignal, timeoutMs) {
    if (typeof AbortController === 'undefined') {
      return { signal: callerSignal, cleanup: () => {}, timedOut: () => false };
    }
    const ac = new AbortController();
    let didTimeout = false;
    let timer = null;
    const onCallerAbort = () => ac.abort();
    if (callerSignal) {
      if (callerSignal.aborted) {
        ac.abort();
        return { signal: ac.signal, cleanup: () => {}, timedOut: () => false };
      }
      callerSignal.addEventListener('abort', onCallerAbort, { once: true });
    }
    if (timeoutMs > 0) {
      timer = setTimeout(() => {
        didTimeout = true;
        ac.abort();
      }, timeoutMs);
    }
    return {
      signal: ac.signal,
      timedOut: () => didTimeout,
      cleanup: () => {
        if (timer) {
          clearTimeout(timer);
          timer = null;
        }
        if (callerSignal) {
          callerSignal.removeEventListener('abort', onCallerAbort);
        }
      },
    };
  }

  async function api(path, opts = {}) {
    const method = String(opts.method || 'GET').toUpperCase();
    const isHighPriority = opts.priority === 'high' || method !== 'GET';
    const timeoutMs = opts.timeoutMs !== undefined ? Number(opts.timeoutMs) : DEFAULT_FETCH_TIMEOUT_MS;
    const callerSignal = opts.signal;
    const { priority: _p, timeoutMs: _t, signal: _s, ...forwardOpts } = opts;

    const exec = async () => {
      const { signal, cleanup, timedOut } = createTimeoutSignal(callerSignal, timeoutMs);
      try {
        const resp = await rawFetch(path, { ...forwardOpts, ...(signal ? { signal } : {}) });
        const data = await resp.json().catch(() => ({}));
        if (!resp.ok) {
          const msg = resp.status === 401
            ? 'Sidecar session credentials expired.'
            : N.fmt.redactPaths(data.error || `Request failed (${resp.status})`);
          const err = new Error(msg);
          err.status = resp.status;
          if (resp.status === 401 && N.ui?.setAuthExpired) {
            N.ui.setAuthExpired(true);
          }
          throw err;
        }
        if (N.ui?.setAuthExpired) {
          N.ui.setAuthExpired(false);
        }
        return data;
      } catch (err) {
        if (timedOut() && !callerSignal?.aborted) {
          const tErr = new Error('Request timed out');
          tErr.name = 'TimeoutError';
          throw tErr;
        }
        throw err;
      } finally {
        cleanup();
      }
    };

    if (isHighPriority) {
      return exec();
    }
    return scheduleBg(exec, callerSignal);
  }

  function openConversation(convId) {
    if (!convId) return;
    if (window.sidecar?.ui?.toggleConversation) {
      const opts = isAuxView ? { split: 'left' } : { split: 'right', replace: true };
      window.sidecar.ui.toggleConversation(convId, opts);
      return;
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
    const base = (workspaceUris && workspaceUris[0]) || (N.state?.workspaceUris && N.state.workspaceUris[0]) || '';
    if (!base) return '';
    const trimmedBase = base.replace(/\/+$/, '');
    return `${trimmedBase.startsWith('file://') ? trimmedBase : `file://${trimmedBase}`}/${clean.replace(/^\.\/+/, '')}`;
  }

  async function handoffToChat({ prompt, targetConvId = '', title = 'Nectere follow-up' }) {
    const cleanPrompt = String(prompt || '').trim();
    if (!cleanPrompt) return;
    const destConv = targetConvId || currentConvId();
    try {
      if (destConv) {
        if (window.sidecar?.agent?.sendMessage) {
          await window.sidecar.agent.sendMessage(cleanPrompt, destConv);
        } else {
          await api('/_sidecar/send-message', {
            method: 'POST',
            body: JSON.stringify({ conversationId: destConv, message: cleanPrompt }),
          });
        }
        openConversation(destConv);
        N.ui?.showToast('Sent prompt to chat.', { variant: 'ok', durationMs: 2800 });
        return;
      }

      let created;
      if (window.sidecar?.agent?.startConversation) {
        created = await window.sidecar.agent.startConversation(cleanPrompt, title);
      } else {
        created = await api('/_sidecar/new-conversation', {
          method: 'POST',
          body: JSON.stringify({
            message: cleanPrompt,
            title,
            workspaceUris: N.state?.workspaceUris || [],
          }),
        });
      }
      const newId = created?.conversationId || created?.cascadeId || '';
      if (newId) openConversation(newId);
      N.ui?.showToast('Started conversation in chat.', { variant: 'ok', durationMs: 2800 });
    } catch (err) {
      if (window.sidecar?.ui?.addArtifactComment) {
        window.sidecar.ui.addArtifactComment({
          uri: 'sidecar://nectere/dag_runner/',
          comment: cleanPrompt,
          pageTitle: title,
          fallbackConversationId: destConv || undefined,
        });
        N.ui?.showToast('Staged prompt as a note in your chat composer.', { variant: 'info', durationMs: 4000 });
        return;
      }
      N.ui?.showToast(`Could not reach chat: ${N.fmt.redactPaths(err.message)}`, { variant: 'err' });
    }
  }

  let lastTabTitle = '';
  function setTabTitle(title) {
    const next = title || 'Nectere';
    if (next === lastTabTitle) return;
    lastTabTitle = next;
    if (window.sidecar?.ui?.setTabTitle) {
      window.sidecar.ui.setTabTitle(next);
    }
  }

  function requestCredentialRefresh() {
    if (window.sidecar?.auth?.requestCredentialRefresh) {
      window.sidecar.auth.requestCredentialRefresh();
      N.ui?.showToast('Requested credential refresh from Antigravity.', { variant: 'info', durationMs: 3500 });
    } else {
      N.ui?.showToast('Reload the Nectere panel to refresh session credentials.', { variant: 'warn' });
    }
  }

  // Authenticated SSE subscriber with BroadcastChannel single-leader sharing; falls back cleanly to direct SSE or polling.
  function createEventStream({ onEvent, onStatus }) {
    const tabId = (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function')
      ? crypto.randomUUID()
      : `tab-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
    const channelName = `nectere-sse-v1:${window.location?.pathname || '/'}`;

    let bc = null;
    let controller = null;
    let activeReader = null;
    let stopped = true;
    let paused = false;
    let retryMs = 1500;
    let retryTimer = null;
    let leaderMode = false;
    let leaderId = '';
    let leaderClaimTs = 0;
    let myClaimTs = 0;
    let lastLeaderSeenAt = 0;
    let discoveryTimer = null;
    let resignTakeoverTimer = null;
    let heartbeatTimer = null;
    let watchdogTimer = null;
    let currentStatus = 'polling';

    const isHigherPriority = (tsA, idA, tsB, idB) => {
      if (tsA !== tsB) return tsA < tsB;
      return String(idA) < String(idB);
    };

    const postMsg = (msg) => {
      if (!bc) return;
      try { bc.postMessage({ ...msg, from: tabId }); } catch (_) {}
    };

    const emitStatus = (mode) => {
      currentStatus = mode;
      onStatus(mode);
      if (leaderMode && bc) {
        postMsg({ type: 'status', mode, ts: Date.now() });
      }
    };

    const clearRetryTimer = () => {
      if (retryTimer) {
        clearTimeout(retryTimer);
        retryTimer = null;
      }
    };

    const clearElectionTimers = () => {
      if (discoveryTimer) {
        clearTimeout(discoveryTimer);
        discoveryTimer = null;
      }
      if (resignTakeoverTimer) {
        clearTimeout(resignTakeoverTimer);
        resignTakeoverTimer = null;
      }
      if (heartbeatTimer) {
        clearInterval(heartbeatTimer);
        heartbeatTimer = null;
      }
      if (watchdogTimer) {
        clearInterval(watchdogTimer);
        watchdogTimer = null;
      }
    };

    const abortConnection = () => {
      clearRetryTimer();
      if (activeReader) {
        const r = activeReader;
        activeReader = null;
        try { r.cancel().catch(() => {}); } catch (_) {}
      }
      if (controller) {
        const c = controller;
        controller = null;
        try { c.abort(); } catch (_) {}
      }
    };

    const scheduleReconnect = (overrideDelayMs = null) => {
      if (stopped || paused || !leaderMode || retryTimer) return;
      emitStatus('polling');
      let delay;
      if (typeof overrideDelayMs === 'number' && overrideDelayMs >= 0) {
        delay = overrideDelayMs;
        retryMs = 1500;
      } else {
        delay = retryMs;
        retryMs = Math.min(12000, Math.floor(retryMs * 1.6));
      }
      retryTimer = setTimeout(() => {
        retryTimer = null;
        if (!stopped && !paused && leaderMode && !document.hidden) connect();
      }, delay);
    };

    const connect = async () => {
      if (stopped || paused || !leaderMode || controller || document.hidden) return;
      if (typeof AbortController === 'undefined') {
        emitStatus('polling');
        return;
      }
      const ac = new AbortController();
      controller = ac;
      let localReader = null;
      let customReconnectMs = null;
      try {
        const resp = await rawFetch('/api/events', {
          method: 'GET',
          headers: { Accept: 'text/event-stream' },
          signal: ac.signal,
        });
        if (stopped || paused || !leaderMode || controller !== ac) return;
        if (resp.status === 401) {
          N.ui?.setAuthExpired(true);
          return;
        }
        const ct = String(resp.headers.get('content-type') || '').toLowerCase();
        if (!resp.ok || !ct.includes('text/event-stream') || !resp.body?.getReader) {
          return;
        }
        retryMs = 1500;
        emitStatus('sse');
        localReader = resp.body.getReader();
        activeReader = localReader;
        const decoder = new TextDecoder();
        let buf = '';
        let breakStream = false;
        while (!stopped && !paused && leaderMode && controller === ac && !breakStream) {
          const { value, done } = await localReader.read();
          if (done) break;
          buf += decoder.decode(value, { stream: true });
          const frames = buf.split('\n\n');
          buf = frames.pop() || '';
          for (const frame of frames) {
            if (!frame || frame.startsWith(':')) continue;
            let eventName = 'message';
            const dataLines = [];
            for (const line of frame.split('\n')) {
              if (line.startsWith('event:')) eventName = line.slice(6).trim();
              else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim());
            }
            if (!dataLines.length) continue;
            let payload = {};
            try { payload = JSON.parse(dataLines.join('\n')); } catch (_) {}
            if (eventName === 'evicted') {
              customReconnectMs = 15000 + Math.floor(Math.random() * 5000);
              breakStream = true;
              try { localReader.cancel().catch(() => {}); } catch (_) {}
              break;
            }
            if (eventName === 'recycle') {
              customReconnectMs = 300 + Math.floor(Math.random() * 400);
              breakStream = true;
              try { localReader.cancel().catch(() => {}); } catch (_) {}
              break;
            }
            if (bc && leaderMode) {
              postMsg({ type: 'event', eventName, payload });
            }
            onEvent(eventName, payload);
          }
        }
      } catch (_) {
        // Abort or transient disconnect — fall through to quiet reconnect while polling covers ticks.
      } finally {
        if (localReader) {
          if (activeReader === localReader) activeReader = null;
          try { localReader.cancel().catch(() => {}); } catch (_) {}
        }
        if (controller === ac) controller = null;
        if (!stopped && !paused && leaderMode && !document.hidden) {
          scheduleReconnect(customReconnectMs);
        }
      }
    };

    const becomeLeader = (claimTs) => {
      if (stopped || paused || document.hidden) return;
      if (discoveryTimer) {
        clearTimeout(discoveryTimer);
        discoveryTimer = null;
      }
      if (resignTakeoverTimer) {
        clearTimeout(resignTakeoverTimer);
        resignTakeoverTimer = null;
      }
      if (watchdogTimer) {
        clearInterval(watchdogTimer);
        watchdogTimer = null;
      }
      leaderMode = true;
      leaderId = tabId;
      myClaimTs = claimTs || Date.now();
      leaderClaimTs = myClaimTs;
      lastLeaderSeenAt = Date.now();
      if (bc) {
        postMsg({ type: 'claim', claimTs: myClaimTs, mode: currentStatus, ts: Date.now() });
        if (!heartbeatTimer) {
          heartbeatTimer = setInterval(() => {
            if (stopped || paused || !leaderMode || !bc) return;
            postMsg({ type: 'heartbeat', claimTs: myClaimTs, mode: currentStatus, ts: Date.now() });
          }, 4000);
        }
      }
      connect();
    };

    const becomeFollower = (newLeaderId, newClaimTs, mode) => {
      if (discoveryTimer) {
        clearTimeout(discoveryTimer);
        discoveryTimer = null;
      }
      if (resignTakeoverTimer) {
        clearTimeout(resignTakeoverTimer);
        resignTakeoverTimer = null;
      }
      if (heartbeatTimer) {
        clearInterval(heartbeatTimer);
        heartbeatTimer = null;
      }
      const wasLeader = leaderMode;
      leaderMode = false;
      leaderId = newLeaderId;
      leaderClaimTs = newClaimTs || 0;
      lastLeaderSeenAt = Date.now();
      if (wasLeader) {
        abortConnection();
      }
      if (mode) {
        currentStatus = mode;
        onStatus(mode);
      }
      if (!watchdogTimer && bc && !stopped && !paused) {
        watchdogTimer = setInterval(() => {
          if (stopped || paused || leaderMode || !bc || document.hidden) return;
          if ((Date.now() - lastLeaderSeenAt) > 10500) {
            leaderId = '';
            leaderClaimTs = 0;
            if (!resignTakeoverTimer) {
              resignTakeoverTimer = setTimeout(() => {
                resignTakeoverTimer = null;
                if (!stopped && !paused && !document.hidden && !leaderMode && !leaderId) {
                  becomeLeader(Date.now());
                }
              }, 150 + Math.floor(Math.random() * 250));
            }
          }
        }, 3500);
      }
    };

    const beginDiscovery = () => {
      if (stopped || paused || document.hidden) return;
      if (!bc) {
        becomeLeader(Date.now());
        return;
      }
      if (discoveryTimer) return;
      leaderId = '';
      leaderClaimTs = 0;
      lastLeaderSeenAt = Date.now();
      postMsg({ type: 'hello', ts: Date.now() });
      discoveryTimer = setTimeout(() => {
        discoveryTimer = null;
        if (!stopped && !paused && !document.hidden && !leaderMode && !leaderId) {
          becomeLeader(Date.now());
        }
      }, 180);
    };

    const handleChannelMsg = (msg) => {
      if (!msg || msg.from === tabId || stopped) return;
      switch (msg.type) {
        case 'hello':
          if (leaderMode && !paused && !document.hidden) {
            postMsg({ type: 'heartbeat', claimTs: myClaimTs, mode: currentStatus, ts: Date.now() });
          }
          break;
        case 'claim': {
          if (paused || document.hidden) return;
          const incomingTs = Number(msg.claimTs || msg.ts || 0);
          if (leaderMode) {
            if (isHigherPriority(incomingTs, msg.from, myClaimTs, tabId)) {
              becomeFollower(msg.from, incomingTs, msg.mode);
            } else {
              postMsg({ type: 'claim', claimTs: myClaimTs, mode: currentStatus, ts: Date.now() });
            }
          } else {
            becomeFollower(msg.from, incomingTs, msg.mode);
          }
          break;
        }
        case 'heartbeat': {
          if (paused || document.hidden) return;
          const incomingTs = Number(msg.claimTs || msg.ts || 0);
          if (leaderMode) {
            if (isHigherPriority(incomingTs, msg.from, myClaimTs, tabId)) {
              becomeFollower(msg.from, incomingTs, msg.mode);
            } else {
              postMsg({ type: 'claim', claimTs: myClaimTs, mode: currentStatus, ts: Date.now() });
            }
          } else {
            becomeFollower(msg.from, incomingTs, msg.mode);
          }
          break;
        }
        case 'event':
          if (!leaderMode && !paused && !document.hidden) {
            lastLeaderSeenAt = Date.now();
            onEvent(msg.eventName, msg.payload || {});
          }
          break;
        case 'status':
          if (!leaderMode && !paused) {
            lastLeaderSeenAt = Date.now();
            currentStatus = msg.mode || 'polling';
            onStatus(currentStatus);
          }
          break;
        case 'resign':
          if (!leaderMode && !paused && !document.hidden && (!leaderId || leaderId === msg.from)) {
            leaderId = '';
            leaderClaimTs = 0;
            if (!resignTakeoverTimer) {
              resignTakeoverTimer = setTimeout(() => {
                resignTakeoverTimer = null;
                if (!stopped && !paused && !document.hidden && !leaderMode && !leaderId) {
                  becomeLeader(Date.now());
                }
              }, 80 + Math.floor(Math.random() * 180));
            }
          }
          break;
        case 'nudge':
          if (leaderMode && !paused && !document.hidden && !controller) {
            retryMs = 1500;
            clearRetryTimer();
            connect();
          }
          break;
        default:
          break;
      }
    };

    const openChannel = () => {
      if (bc || typeof BroadcastChannel === 'undefined') return bc;
      try {
        bc = new BroadcastChannel(channelName);
        bc.onmessage = (ev) => handleChannelMsg(ev.data);
      } catch (_) {
        bc = null;
      }
      return bc;
    };

    const closeChannel = () => {
      if (!bc) return;
      try { bc.close(); } catch (_) {}
      bc = null;
    };

    return {
      start() {
        stopped = false;
        paused = false;
        retryMs = 1500;
        openChannel();
        if (document.hidden) {
          paused = true;
          return;
        }
        if (leaderMode) {
          if (!controller) connect();
        } else {
          beginDiscovery();
        }
      },
      pause() {
        paused = true;
        const wasLeader = leaderMode;
        leaderMode = false;
        leaderId = '';
        leaderClaimTs = 0;
        clearElectionTimers();
        abortConnection();
        if (wasLeader && bc) {
          postMsg({ type: 'resign', ts: Date.now() });
        }
        currentStatus = 'polling';
        onStatus('polling');
      },
      resume() {
        if (stopped) {
          this.start();
          return;
        }
        if (!paused && (leaderMode || leaderId)) return;
        paused = false;
        retryMs = 1500;
        openChannel();
        if (!document.hidden) {
          beginDiscovery();
        }
      },
      stop() {
        const wasLeader = leaderMode;
        stopped = true;
        paused = true;
        leaderMode = false;
        leaderId = '';
        leaderClaimTs = 0;
        clearElectionTimers();
        abortConnection();
        if (wasLeader && bc) {
          postMsg({ type: 'resign', ts: Date.now() });
        }
        closeChannel();
      },
      nudge() {
        if (stopped || paused || document.hidden) return;
        if (leaderMode) {
          if (!controller) {
            retryMs = 1500;
            clearRetryTimer();
            connect();
          }
        } else if (bc) {
          if (leaderId) {
            postMsg({ type: 'nudge', ts: Date.now() });
          } else if (!discoveryTimer) {
            beginDiscovery();
          }
        } else {
          becomeLeader(Date.now());
        }
      },
    };
  }

  function getSwarmTree(swarmId) {
    return api(`/api/swarms/${encodeURIComponent(swarmId)}/tree`, { method: 'GET' });
  }

  function pruneSwarm(swarmId, { reason = '', keepPartial = true } = {}) {
    return api(`/api/swarms/${encodeURIComponent(swarmId)}/prune`, {
      method: 'POST',
      body: JSON.stringify({ reason, keep_partial: keepPartial }),
    });
  }

  function verifySwarm(swarmId, { raw = false, recursive = false } = {}) {
    return api(`/api/swarms/${encodeURIComponent(swarmId)}/verify`, {
      method: 'POST',
      body: JSON.stringify({ raw, recursive }),
    });
  }

  function getSwarmBlackboard(swarmId, opts = {}) {
    const params = new URLSearchParams();
    if (opts.kind) params.set('kind', opts.kind);
    if (opts.domain) params.set('domain', opts.domain);
    if (opts.status) params.set('status', opts.status);
    if (opts.file) params.set('file', opts.file);
    if (opts.sinceSeq) params.set('since_seq', String(opts.sinceSeq));
    if (opts.limit) params.set('limit', String(opts.limit));
    if (typeof opts.includeAncestors === 'boolean') {
      params.set('include_ancestors', opts.includeAncestors ? 'true' : 'false');
    }
    const qs = params.toString();
    return api(`/api/swarms/${encodeURIComponent(swarmId)}/blackboard${qs ? `?${qs}` : ''}`, { method: 'GET' });
  }

  function getSwarmUsage(swarmId, includeChildren = true) {
    return api(`/api/swarms/${encodeURIComponent(swarmId)}/usage${includeChildren ? '?include_children=true' : ''}`, { method: 'GET' });
  }

  function listWorkspaces(ws = '') {
    const params = new URLSearchParams();
    if (ws) params.set('ws', String(ws));
    const qs = params.toString();
    return api(`/api/workspaces${qs ? `?${qs}` : ''}`, { method: 'GET' });
  }

  function getWorkspaceEvents(ws, sinceSeq = 0, limit = 50, opts = {}) {
    const params = new URLSearchParams();
    if (ws) params.set('ws', String(ws));
    if (sinceSeq) params.set('since_seq', String(sinceSeq));
    if (limit) params.set('limit', String(limit));
    if (opts.kind) params.set('kind', String(opts.kind));
    if (opts.path) params.set('path', String(opts.path));
    if (opts.from) params.set('from', String(opts.from));
    const qs = params.toString();
    return api(`/api/workspaces/events${qs ? `?${qs}` : ''}`, { method: 'GET' });
  }

  function sendWorkspaceMessage(payload = {}) {
    return api('/api/workspaces/message', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  function getPrefs() {
    return api('/api/prefs', { method: 'GET' });
  }

  function savePrefs(prefs = {}) {
    const payload = { ...(prefs || {}) };
    if (payload.model_icon_pack === undefined && payload.modelIconPack !== undefined) {
      payload.model_icon_pack = payload.modelIconPack;
      delete payload.modelIconPack;
    }
    return api('/api/prefs', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  N.api = {
    urlParams,
    isAuxView,
    currentConvId,
    fetch: api,
    openConversation,
    openWorkspaceFile,
    resolveOwnedPathUri,
    handoffToChat,
    setTabTitle,
    requestCredentialRefresh,
    createEventStream,
    getSwarmTree,
    pruneSwarm,
    verifySwarm,
    getSwarmBlackboard,
    getSwarmUsage,
    listWorkspaces,
    getWorkspaceEvents,
    sendWorkspaceMessage,
    getPrefs,
    savePrefs,
  };
})(window);
