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

  async function api(path, opts = {}) {
    const resp = await rawFetch(path, opts);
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

  // Authenticated SSE subscriber using fetch ReadableStream; falls back cleanly to polling on failure.
  function createEventStream({ onEvent, onStatus }) {
    let controller = null;
    let stopped = false;
    let retryMs = 1500;
    let retryTimer = null;

    const scheduleReconnect = () => {
      if (stopped || retryTimer) return;
      onStatus('polling');
      const delay = retryMs;
      retryMs = Math.min(12000, Math.floor(retryMs * 1.6));
      retryTimer = setTimeout(() => {
        retryTimer = null;
        if (!stopped && !document.hidden) connect();
      }, delay);
    };

    const connect = async () => {
      if (stopped || controller || document.hidden) return;
      if (typeof AbortController === 'undefined') {
        onStatus('polling');
        return;
      }
      const ac = new AbortController();
      controller = ac;
      try {
        const resp = await rawFetch('/api/events', {
          method: 'GET',
          headers: { Accept: 'text/event-stream' },
          signal: ac.signal,
        });
        if (resp.status === 401) {
          N.ui?.setAuthExpired(true);
          controller = null;
          scheduleReconnect();
          return;
        }
        const ct = String(resp.headers.get('content-type') || '').toLowerCase();
        if (!resp.ok || !ct.includes('text/event-stream') || !resp.body?.getReader) {
          controller = null;
          scheduleReconnect();
          return;
        }
        retryMs = 1500;
        onStatus('sse');
        const reader = resp.body.getReader();
        const decoder = new TextDecoder();
        let buf = '';
        while (!stopped) {
          const { value, done } = await reader.read();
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
            onEvent(eventName, payload);
          }
        }
      } catch (_) {
        // Abort or transient disconnect — fall through to quiet reconnect while polling covers ticks.
      } finally {
        if (controller === ac) controller = null;
        if (!stopped) scheduleReconnect();
      }
    };

    return {
      start() {
        stopped = false;
        connect();
      },
      pause() {
        if (retryTimer) {
          clearTimeout(retryTimer);
          retryTimer = null;
        }
        if (controller) {
          controller.abort();
          controller = null;
        }
      },
      nudge() {
        if (!stopped && !controller && !document.hidden) {
          retryMs = 1500;
          if (retryTimer) {
            clearTimeout(retryTimer);
            retryTimer = null;
          }
          connect();
        }
      },
    };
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
    listWorkspaces,
    getWorkspaceEvents,
    sendWorkspaceMessage,
  };
})(window);
