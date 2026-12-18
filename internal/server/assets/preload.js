/**
 * @fileoverview Frontend bridge (`window.sidecar`) for Antigravity sidecars.
 */
(function () {
  const injected = typeof window.__ANTIGRAVITY_SIDECAR_CONFIG__ === 'object' && window.__ANTIGRAVITY_SIDECAR_CONFIG__ !== null
    ? window.__ANTIGRAVITY_SIDECAR_CONFIG__ : null;
  const rawSearch = (typeof window.__ANTIGRAVITY_SIDECAR_SEARCH__ === 'string' && window.__ANTIGRAVITY_SIDECAR_SEARCH__) || window.location.search || '';
  const params = new URLSearchParams(rawSearch && !rawSearch.startsWith('?') ? `?${rawSearch}` : rawSearch);
  const strOr = (v) => (typeof v === 'string' ? v : null);
  const token = (injected && strOr(injected.token)) ?? params.get('token');
  const conversationId = (injected && strOr(injected.conversationId)) ?? params.get('conversationId');
  const isHosted = Boolean(window.parent && window.parent !== window) && Boolean(injected || params.get('conversationId'));

  // Resolve before first paint. Sidecars inherit their host palette by default.
  let theme = isHosted ? 'classic' : 'aurora';
  try {
    const saved = window.localStorage?.getItem('nectere.dashboard.theme');
    if (saved === 'classic' || saved === 'aurora') theme = saved;
  } catch (_) { /* Storage can be disabled in an embedded browser. */ }
  window.document?.documentElement?.setAttribute?.('data-theme', theme);

  let currentWorkspaceUris = [];
  let hasInitialWorkspace = false;
  let resolveInitialWorkspace;
  const initialWorkspacePromise = new Promise((r) => { resolveInitialWorkspace = r; });
  const workspaceListeners = new Set();
  const artifactCommentRemovedListeners = new Set();
  const hostVisibilityListeners = new Set();
  let hostOccluded = false;

  const postParent = (type, payload) =>
    window.parent.postMessage(payload !== undefined ? { type, payload } : { type }, '*');

  const notifySafe = (fn, arg, label) => {
    try { fn(arg); } catch (err) { console.error(`${label} listener failed:`, err); }
  };

  const applyHostVisibility = (occluded) => {
    const next = Boolean(occluded);
    if (next === hostOccluded) return;
    hostOccluded = next;
    const html = typeof document !== 'undefined' ? document.documentElement : null;
    if (html) {
      if (hostOccluded) html.setAttribute?.('data-host-occluded', '1');
      else html.removeAttribute?.('data-host-occluded');
    }
    const detail = { visible: !hostOccluded, hidden: hostOccluded, occluded: hostOccluded };
    for (const fn of [...hostVisibilityListeners]) notifySafe(fn, { ...detail }, 'host-visibility');
    if (typeof window.dispatchEvent === 'function') {
      try {
        const ev = typeof CustomEvent === 'function'
          ? new CustomEvent('nectere:host-visibility', { detail })
          : { type: 'nectere:host-visibility', detail };
        window.dispatchEvent(ev);
      } catch (_) {}
    }
  };

  window.addEventListener('message', (event) => {
    if (window.parent && window.parent !== window && event.source !== window.parent) return;
    const { type, payload } = event.data || {};
    if (type === 'theme-change') {
      const vars = payload?.cssVariables;
      if (vars && typeof vars === 'object') {
        for (const [k, v] of Object.entries(vars)) {
          document.documentElement.style.setProperty(k, v);
        }
      }
    } else if (type === 'workspace-change') {
      const next = Array.isArray(payload?.workspaceUris) ? [...payload.workspaceUris] : [];
      const changed = !hasInitialWorkspace || next.length !== currentWorkspaceUris.length || next.some((u, i) => u !== currentWorkspaceUris[i]);
      currentWorkspaceUris = next;
      hasInitialWorkspace = true;
      resolveInitialWorkspace();
      if (changed) {
        for (const fn of workspaceListeners) notifySafe(fn, [...currentWorkspaceUris], 'workspace-change');
      }
    } else if (type === 'artifact-comment-removed' && event.source === window.parent && typeof payload?.id === 'string') {
      for (const fn of [...artifactCommentRemovedListeners]) notifySafe(fn, payload.id, 'artifact-comment-removed');
    } else if ((type === 'aux-visibility' || type === 'sidecar-visibility')
      && window.parent && window.parent !== window && event.source === window.parent
      && payload && typeof payload === 'object'
      && ('hidden' in payload || 'occluded' in payload || 'visible' in payload || 'visibilityState' in payload)) {
      applyHostVisibility(payload.hidden || payload.occluded || payload.visible === false || payload.visibilityState === 'hidden');
    }
  });

  const applyBodyStyles = () => {
    if (!document.body) return;
    Object.assign(document.body.style, {
      margin: '0', padding: '0',
      background: 'var(--surface-bg)', color: 'var(--ink-fg)',
      fontFamily: '-apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif',
    });
  };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', applyBodyStyles);
  else applyBodyStyles();

  // Forward global shortcut chords to the host while keeping text editing and clipboard shortcuts local.
  const PURE_MODIFIERS = new Set(['Control', 'Meta', 'Alt', 'Shift', 'AltGraph']);
  const EDIT_NAV_KEYS = new Set(['arrowleft', 'arrowright', 'arrowup', 'arrowdown', 'home', 'end']);
  const NON_TEXT_INPUTS = new Set(['button', 'checkbox', 'color', 'file', 'hidden', 'image', 'radio', 'range', 'reset', 'submit']);

  function isContentEditableTarget(t) {
    if (!t || typeof t !== 'object') return false;
    if (t.isContentEditable) return true;
    const ce = typeof t.closest === 'function' ? t.closest('[contenteditable]') : null;
    return Boolean(ce && ce.getAttribute('contenteditable') !== 'false');
  }

  function isEditableTarget(t) {
    if (!t || typeof t !== 'object') return false;
    const tag = typeof t.tagName === 'string' ? t.tagName.toUpperCase() : '';
    if (tag === 'TEXTAREA' || tag === 'SELECT') return !t.disabled && !t.readOnly;
    if (tag === 'INPUT') {
      const typ = typeof t.type === 'string' ? t.type.toLowerCase() : 'text';
      return !NON_TEXT_INPUTS.has(typ) && !t.disabled && !t.readOnly;
    }
    if (isContentEditableTarget(t)) return true;
    const tb = typeof t.closest === 'function' ? t.closest('[role="textbox"]') : null;
    return Boolean(tb && tb.getAttribute('aria-disabled') !== 'true');
  }

  function shouldForwardKeyDown(e) {
    if (e.defaultPrevented || e.isComposing || e.keyCode === 229) return false;
    if (typeof e.key !== 'string' || PURE_MODIFIERS.has(e.key)) return false;
    if (!e.ctrlKey && !e.metaKey && !e.altKey) return false;
    if (typeof e.getModifierState === 'function' && e.getModifierState('AltGraph')) return false;
    const k = e.key.toLowerCase();
    const ctrlOrMeta = e.ctrlKey || e.metaKey;
    if (ctrlOrMeta && !e.altKey && ((!e.shiftKey && (k === 'c' || k === 'x')) || k === 'v')) return false;
    const target = (typeof e.composedPath === 'function' && e.composedPath()[0]) || e.target;
    if (isEditableTarget(target)) {
      const isEditChord =
        (!ctrlOrMeta && (!e.altKey || e.key.length <= 1)) ||
        EDIT_NAV_KEYS.has(k) ||
        (!e.shiftKey && (k === 'backspace' || k === 'delete')) ||
        (ctrlOrMeta && !e.altKey && ((!e.shiftKey && (k === 'a' || k === 'y')) || k === 'z'));
      if (isEditChord) return false;
    }
    if (isContentEditableTarget(target) && ctrlOrMeta && !e.altKey && !e.shiftKey && (k === 'b' || k === 'i' || k === 'u')) {
      return false;
    }
    return true;
  }

  if (window.parent && window.parent !== window) {
    const forwardedKeyIds = new Set();
    let syncedHostKeybindings = null;

    const matchesKeybinding = (e, kb) => {
      if (!kb || typeof kb !== 'object') return false;
      if (typeof kb.key === 'string' && kb.key) {
        if ((e.key === ' ' ? 'space' : e.key.toLowerCase()) !== kb.key) return false;
      } else if (!(typeof kb.code === 'string' && kb.code && e.code === kb.code)) {
        return false;
      }
      const mods = [['ctrlKey', 'ctrl'], ['shiftKey', 'shift'], ['altKey', 'alt'], ['metaKey', 'meta']];
      return kb.looseMatch
        ? mods.every(([ek, kk]) => !kb[kk] || Boolean(e[ek]))
        : mods.every(([ek, kk]) => Boolean(e[ek]) === Boolean(kb[kk]));
    };

    window.addEventListener('message', (event) => {
      if (event.source !== window.parent || event.data?.type !== 'host-keybindings-change') return;
      if (Array.isArray(event.data.payload?.keybindings)) syncedHostKeybindings = event.data.payload.keybindings;
    });

    const keyTrackId = (e) => e.code || (typeof e.key === 'string' ? e.key.toLowerCase() : '');
    const postKey = (e) => postParent('sidecar-key-event', {
      eventType: e.type, key: e.key, code: e.code || '',
      ctrlKey: Boolean(e.ctrlKey), metaKey: Boolean(e.metaKey),
      altKey: Boolean(e.altKey), shiftKey: Boolean(e.shiftKey), repeat: Boolean(e.repeat),
    });

    window.addEventListener('keydown', (e) => {
      if (!shouldForwardKeyDown(e)) return;
      if (Array.isArray(syncedHostKeybindings) && syncedHostKeybindings.some((kb) => matchesKeybinding(e, kb))) {
        e.preventDefault();
      }
      const id = keyTrackId(e);
      if (id) forwardedKeyIds.add(id);
      postKey(e);
    });

    window.addEventListener('keyup', (e) => {
      if (e.isComposing || e.keyCode === 229 || typeof e.key !== 'string') return;
      const id = keyTrackId(e);
      const wasForwarded = id && forwardedKeyIds.delete(id);
      if (wasForwarded || (forwardedKeyIds.size > 0 && e.key === 'Meta')) {
        if (e.key === 'Meta') forwardedKeyIds.clear();
        postKey(e);
      }
    });

    window.addEventListener('blur', () => forwardedKeyIds.clear());
  }

  const DEFAULT_SECURE_FETCH_TIMEOUT_MS = 15000;
  function secureFetch(url, options = {}) {
    const headers = new Headers(options.headers || {});
    const method = String(options.method || 'GET').toUpperCase();
    const hasBody = options.body !== undefined && options.body !== null;
    const isFormData = typeof FormData !== 'undefined' && options.body instanceof FormData;
    if (hasBody && method !== 'GET' && method !== 'HEAD' && !isFormData && !headers.has('Content-Type')) {
      headers.set('Content-Type', 'application/json');
    }
    if (token) headers.set('X-Sidecar-Token', token);
    const { timeoutMs, ...fetchOpts } = options;
    if (fetchOpts.signal || timeoutMs === 0 || typeof AbortController === 'undefined') {
      return fetch(url, { ...fetchOpts, headers });
    }
    const ac = new AbortController();
    const timer = setTimeout(() => ac.abort(), Number(timeoutMs) > 0 ? Number(timeoutMs) : DEFAULT_SECURE_FETCH_TIMEOUT_MS);
    return fetch(url, { ...fetchOpts, headers, signal: ac.signal }).finally(() => clearTimeout(timer));
  }

  async function postSidecarJSON(url, body) {
    const res = await secureFetch(url, { method: 'POST', body: JSON.stringify(body) });
    if (!res.ok) throw new Error(await res.text());
    return res.json();
  }

  const subscribeSet = (set, listener, onActive) => {
    if (typeof listener !== 'function') return () => {};
    set.add(listener);
    if (onActive) onActive(listener);
    return () => set.delete(listener);
  };

  window.sidecar = {
    isHosted,
    conversationId,
    fetch: secureFetch,
    isHostOccluded: () => hostOccluded,
    isHostVisible: () => !hostOccluded,
    onHostVisibilityChange: (listener) => subscribeSet(hostVisibilityListeners, listener),
    async getWorkspaceUris() {
      if (!isHosted && !hasInitialWorkspace) return [];
      if (!hasInitialWorkspace) {
        await Promise.race([
          initialWorkspacePromise,
          new Promise((resolve) => {
            const t = setTimeout(resolve, 1500);
            initialWorkspacePromise.then(() => clearTimeout(t));
          }),
        ]);
      }
      return [...currentWorkspaceUris];
    },
    onWorkspaceChange(listener) {
      return subscribeSet(workspaceListeners, listener, () => {
        if (!hasInitialWorkspace) return;
        queueMicrotask(() => {
          if (workspaceListeners.has(listener)) notifySafe(listener, [...currentWorkspaceUris], 'workspace-change');
        });
      });
    },
    agent: {
      sendMessage: (message, convId) => postSidecarJSON('/_sidecar/send-message', { conversationId: convId || conversationId, message }),
      startConversation: (message, title) => postSidecarJSON('/_sidecar/new-conversation', { message, title }),
      getConversationMetadata: (convId) => postSidecarJSON('/_sidecar/get-conversation-metadata', { conversationId: convId }),
    },
    ui: window.parent === window && !injected ? undefined : {
      toggleAuxPane: (request) => postParent('toggle-aux-pane', request),
      toggleConversation: (convId, options) => postParent('toggle-conversation',
        options && typeof options === 'object' ? { conversationId: convId, ...options } : { conversationId: convId }),
      closeConversation: () => postParent('close-conversation'),
      addArtifactComment: ({ id, uri, comment, selection, pageTitle, sidecarViewLink, fallbackConversationId } = {}) =>
        postParent('add-artifact-comment', {
          ...(id !== undefined ? { id } : {}),
          uri, comment, selection, pageTitle,
          ...(sidecarViewLink !== undefined ? { sidecarViewLink } : {}),
          ...(fallbackConversationId !== undefined ? { fallbackConversationId } : {}),
        }),
      replaceArtifactComment: ({ id, uri, comment, selection, pageTitle, sidecarViewLink } = {}) =>
        postParent('replace-artifact-comment', {
          id, uri, comment, selection, pageTitle,
          ...(sidecarViewLink !== undefined ? { sidecarViewLink } : {}),
        }),
      onArtifactCommentRemoved: (listener) => subscribeSet(artifactCommentRemovedListeners, listener),
      setTabTitle: (title) => postParent('set-tab-title', { title: typeof title === 'string' ? title : null }),
    },
    auth: window.parent === window && !injected ? undefined : {
      requestCredentialRefresh: () => postParent('request-credential-refresh'),
    },
  };
})();
