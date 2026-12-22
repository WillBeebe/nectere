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
  const swarmId = ((injected && (strOr(injected.swarmId) ?? strOr(injected.swarm))) ?? params.get('swarm') ?? params.get('swarm_id') ?? '').trim();
  const isHosted = Boolean(window.parent && window.parent !== window) && Boolean(injected || params.get('conversationId'));

  // Non-blocking <head> prefetch of initial swarm data while /app-core.js loads.
  const PREFETCH_TIMEOUT_MS = 15000;
  const headPrefetches = new Map();
  const bouncedPrefetchUrls = new Set();
  const hasInmInHeaders = (hdrs) => {
    if (!hdrs) return false;
    if (typeof hdrs.has === 'function') return Boolean(hdrs.has('If-None-Match') || hdrs.has('if-none-match'));
    if (typeof hdrs === 'object') {
      for (const k of Object.keys(hdrs)) {
        if (String(k).toLowerCase() === 'if-none-match' && hdrs[k]) return true;
      }
    }
    return false;
  };
  const shouldHeadPrefetch = () => {
    if (typeof fetch !== 'function' || window.__NECTERE_DISABLE_HEAD_PREFETCH__) return false;
    if (window.__NECTERE_ENABLE_HEAD_PREFETCH__) return true;
    const doc = window.document;
    if (!doc) return false;
    if (doc.readyState === 'loading') return true;
    return typeof doc.querySelector === 'function' && Boolean(doc.querySelector('link[rel="preload"][href="/app-core.js"]'));
  };
  function startHeadPrefetch(url) {
    const key = String(url || '');
    if (!key || headPrefetches.has(key)) return;
    const headers = typeof Headers === 'function' ? new Headers() : {};
    if (token) {
      if (typeof headers.set === 'function') headers.set('X-Sidecar-Token', token);
      else headers['X-Sidecar-Token'] = token;
    }
    const ac = typeof AbortController === 'function' ? new AbortController() : null;
    const entry = { controller: ac, promise: null, settled: false };
    let timer = null;
    if (ac) {
      timer = setTimeout(() => {
        headPrefetches.delete(key);
        bouncedPrefetchUrls.delete(key);
        try { ac.abort(); } catch (_) {}
      }, PREFETCH_TIMEOUT_MS);
    }
    let rawPromise;
    try {
      rawPromise = Promise.resolve(fetch(key, ac ? { headers, signal: ac.signal } : { headers }));
    } catch (err) {
      rawPromise = Promise.reject(err);
    }
    entry.promise = rawPromise.then((resp) => {
      entry.settled = true;
      if (timer) clearTimeout(timer);
      const st = Number(resp?.status || 0);
      // Preserve 2xx/3xx/4xx (including normal 404 before swarm init) so callers do not
      // trigger duplicate retries; only discard & fall back on network error/abort or 5xx.
      if (!resp || st <= 0 || st >= 500) {
        headPrefetches.delete(key);
        bouncedPrefetchUrls.delete(key);
        return null;
      }
      return resp;
    }, () => {
      entry.settled = true;
      if (timer) clearTimeout(timer);
      headPrefetches.delete(key);
      bouncedPrefetchUrls.delete(key);
      return null;
    });
    headPrefetches.set(key, entry);
  }
  function installSharedWorkerPrefetchBridge() {
    if (typeof window.SharedWorker !== 'function' || headPrefetches.size === 0) return;
    const NativeSharedWorker = window.SharedWorker;
    if (NativeSharedWorker.__necterePrefetchWrapped) return;
    function WrappedSharedWorker(scriptURL, options) {
      const worker = new NativeSharedWorker(scriptURL, options);
      const port = worker && worker.port;
      if (port && typeof port.postMessage === 'function') {
        const origPost = port.postMessage.bind(port);
        const wrappedPost = function (msg, transfer) {
          if (
            headPrefetches.size > 0 &&
            msg && msg.type === 'fetch' &&
            !msg.clientEtag &&
            typeof msg.url === 'string' &&
            headPrefetches.has(msg.url) &&
            !bouncedPrefetchUrls.has(msg.url) &&
            !hasInmInHeaders(msg.headers) &&
            typeof port.onmessage === 'function'
          ) {
            // Bounce once with status=0 so 02_api.js skips a duplicate worker GET and
            // falls through directly to rawFetch -> secureFetch to consume the head prefetch.
            bouncedPrefetchUrls.add(msg.url);
            const reqId = msg.reqId;
            const bouncedUrl = msg.url;
            Promise.resolve().then(() => {
              if (typeof port.onmessage === 'function') {
                port.onmessage({ data: { type: 'fetch_result', reqId, status: 0 } });
              }
              Promise.resolve().then(() => bouncedPrefetchUrls.delete(bouncedUrl));
            });
            return;
          }
          return transfer !== undefined ? origPost(msg, transfer) : origPost(msg);
        };
        try {
          port.postMessage = wrappedPost;
        } catch (_) {
          try {
            Object.defineProperty(port, 'postMessage', { value: wrappedPost, configurable: true, writable: true });
          } catch (__) {}
        }
      }
      return worker;
    }
    WrappedSharedWorker.prototype = NativeSharedWorker.prototype;
    WrappedSharedWorker.__necterePrefetchWrapped = true;
    try { window.SharedWorker = WrappedSharedWorker; } catch (_) {}
  }
  if (shouldHeadPrefetch()) {
    const primaryUrl = swarmId
      ? `/api/swarms/${encodeURIComponent(swarmId)}?view=ui`
      : (conversationId ? `/api/conversations/${encodeURIComponent(conversationId)}/swarm?view=ui` : '');
    if (primaryUrl) startHeadPrefetch(primaryUrl);
    startHeadPrefetch('/api/swarms');
    installSharedWorkerPrefetchBridge();
  }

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
  const makeAbortError = () => (typeof DOMException !== 'undefined'
    ? new DOMException('The operation was aborted.', 'AbortError')
    : Object.assign(new Error('The operation was aborted.'), { name: 'AbortError' }));

  function awaitPrefetchOrFallback(entry, signal, timeoutMs, fallbackFn) {
    if (signal?.aborted) return Promise.reject(makeAbortError());
    return new Promise((resolve, reject) => {
      let done = false;
      let timer = null;
      const cleanup = () => {
        if (timer) { clearTimeout(timer); timer = null; }
        if (signal && typeof signal.removeEventListener === 'function') {
          signal.removeEventListener('abort', onAbort);
        }
      };
      const onAbort = () => {
        if (done) return;
        done = true;
        cleanup();
        try { entry.controller?.abort?.(); } catch (_) {}
        reject(makeAbortError());
      };
      if (signal && typeof signal.addEventListener === 'function') {
        signal.addEventListener('abort', onAbort, { once: true });
      }
      if (!signal && timeoutMs !== 0 && Number(timeoutMs) > 0) {
        timer = setTimeout(() => {
          if (done) return;
          done = true;
          cleanup();
          try { entry.controller?.abort?.(); } catch (_) {}
          reject(makeAbortError());
        }, Number(timeoutMs));
      }
      entry.promise.then((resp) => {
        if (done) return;
        done = true;
        cleanup();
        if (signal?.aborted) {
          reject(makeAbortError());
          return;
        }
        if (resp) {
          resolve(resp);
          return;
        }
        Promise.resolve().then(fallbackFn).then(resolve, reject);
      }, () => {
        if (done) return;
        done = true;
        cleanup();
        if (signal?.aborted) {
          reject(makeAbortError());
          return;
        }
        Promise.resolve().then(fallbackFn).then(resolve, reject);
      });
    });
  }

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
    const doLiveFetch = () => {
      if (fetchOpts.signal || timeoutMs === 0 || typeof AbortController === 'undefined') {
        return fetch(url, { ...fetchOpts, headers });
      }
      const ac = new AbortController();
      const timer = setTimeout(() => ac.abort(), Number(timeoutMs) > 0 ? Number(timeoutMs) : DEFAULT_SECURE_FETCH_TIMEOUT_MS);
      return fetch(url, { ...fetchOpts, headers, signal: ac.signal }).finally(() => clearTimeout(timer));
    };
    const key = String(url || '');
    const hasInm = hasInmInHeaders(headers);
    if (method === 'GET' && !hasBody && !hasInm && !fetchOpts.signal?.aborted && headPrefetches.has(key)) {
      const entry = headPrefetches.get(key);
      headPrefetches.delete(key);
      bouncedPrefetchUrls.delete(key);
      if (entry) return awaitPrefetchOrFallback(entry, fetchOpts.signal, timeoutMs, doLiveFetch);
    }
    return doLiveFetch();
  }

  // Delegated lazy loader & standalone loopback boot hydration for split /app-audio.js and /app-playback.js chunks.
  const lazyScriptInFlight = new Map();
  let lazyEnsurePromise = null;
  let playbackBoundByLazy = false;
  let lazyReplayActive = false;
  const SOUND_STYLES = ['classic', 'symphony', 'spoken'];
  const isStandaloneLoopback = () => {
    try {
      return window.top === window && !isHosted &&
        ['127.0.0.1', 'localhost', '[::1]'].includes(String(window.location?.hostname || ''));
    } catch (_) {
      return false;
    }
  };
  const arePlaybackChunksLoaded = () => {
    const N = window.__nectere;
    return Boolean(
      N?.handoffs && N?.listenAudio && N?.soundPicker && N?.narration && N?.symphony &&
      N?.runPlayback && typeof N.runPlayback.bind === 'function' && N?.playbackTimeline
    );
  };
  const isPlaybackAlreadyBound = () => {
    if (playbackBoundByLazy) return true;
    const N = window.__nectere;
    if (N?.runPlayback?._bound) return true;
    const doc = window.document;
    if (!doc || typeof doc.getElementById !== 'function') return false;
    const openBtn = doc.getElementById('replay-open');
    const listenBtn = doc.getElementById('listen-live');
    return typeof openBtn?.onclick === 'function' || typeof listenBtn?.onclick === 'function';
  };
  function syncPlaybackViewIfReady() {
    const N = window.__nectere;
    if (typeof N?.runPlayback?.sync !== 'function') return;
    try {
      let v = null;
      if (N.store && N.selectors) {
        const st = N.store.getState();
        const board = N.selectors.selectActiveBoard?.(st);
        const selectedSwarmId = N.selectors.selectActiveSwarmId?.(st);
        v = {
          selectedSwarmId,
          activeSwarm: N.selectors.selectActiveSwarm?.(st),
          boardSwarmId: board?.loaded ? selectedSwarmId : '',
          boardEntries: board?.entries || [],
        };
      } else if (N.state) {
        v = N.state;
      }
      if (v && v.activeSwarm) N.runPlayback.sync(v);
    } catch (_) {}
  }
  function loadLazyChunkScript(src) {
    if (lazyScriptInFlight.has(src)) return lazyScriptInFlight.get(src);
    const doc = window.document;
    const host = doc && (doc.head || doc.body);
    if (!doc || typeof doc.createElement !== 'function' || !host || typeof host.appendChild !== 'function') {
      return Promise.resolve(false);
    }
    const p = new Promise((resolve) => {
      const script = doc.createElement('script');
      script.src = src;
      script.async = true;
      let done = false;
      const finish = (ok) => {
        if (done) return;
        done = true;
        lazyScriptInFlight.delete(src);
        if (!ok) {
          try { script.parentNode?.removeChild?.(script); } catch (_) {}
        }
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
    lazyScriptInFlight.set(src, p);
    return p;
  }
  function ensureLazyPlaybackAndAudio() {
    if (arePlaybackChunksLoaded() && isPlaybackAlreadyBound()) {
      playbackBoundByLazy = true;
      return Promise.resolve(true);
    }
    if (lazyEnsurePromise) return lazyEnsurePromise;
    if (typeof window.__nectere?.ensurePlayback === 'function') {
      lazyEnsurePromise = Promise.resolve(window.__nectere.ensurePlayback()).then((ok) => {
        if (ok) playbackBoundByLazy = true;
        return Boolean(ok);
      }, () => false).finally(() => {
        lazyEnsurePromise = null;
      });
      return lazyEnsurePromise;
    }
    lazyEnsurePromise = (async () => {
      try {
        const N = (window.__nectere = window.__nectere || {});
        if (!N.handoffs || !N.listenAudio || !N.soundPicker || !N.narration || !N.symphony) {
          if (!await loadLazyChunkScript('/app-audio.js')) return false;
        }
        if (!N.runPlayback || typeof N.runPlayback.bind !== 'function' || !N.playbackTimeline) {
          if (!await loadLazyChunkScript('/app-playback.js')) return false;
        }
        if (!isPlaybackAlreadyBound() && typeof N.runPlayback?.bind === 'function') {
          playbackBoundByLazy = true;
          try {
            N.runPlayback.bind();
            N.runPlayback._bound = true;
          } catch (_) {
            playbackBoundByLazy = false;
            return false;
          }
          syncPlaybackViewIfReady();
        } else {
          playbackBoundByLazy = true;
        }
        return true;
      } finally {
        lazyEnsurePromise = null;
      }
    })();
    return lazyEnsurePromise;
  }
  function hydratePlaybackControlsOnReady() {
    const doc = window.document;
    if (!doc) return;
    // Restore saved sound style immediately so preferences reflect persisted state before lazy load.
    if (!isPlaybackAlreadyBound() && typeof doc.getElementById === 'function') {
      let savedStyle = 'classic';
      try {
        const saved = window.localStorage?.getItem('nectere.soundStyle');
        if (SOUND_STYLES.includes(saved)) savedStyle = saved;
      } catch (_) {}
      for (const id of ['pref-sound-style', 'replay-sound-style']) {
        const ctrl = doc.getElementById(id);
        if (ctrl && ctrl.value !== savedStyle) ctrl.value = savedStyle;
      }
      const readLabel = doc.getElementById('tape-read-label');
      const readChk = doc.getElementById('tape-read-text');
      if (readLabel) readLabel.hidden = savedStyle !== 'spoken';
      if (readChk) readChk.checked = false;
    }
    if (!isStandaloneLoopback()) return;
    // Unhide #listen-ada on standalone loopback so it is clickable before lazy chunk load.
    if (typeof doc.getElementById === 'function') {
      const ada = doc.getElementById('listen-ada');
      if (ada) ada.hidden = false;
    }
    if (window.location?.hash === '#ada-agents') {
      void ensureLazyPlaybackAndAudio();
      return;
    }
    // Idle post-boot preload on standalone loopback only (never in hosted AuxPane) so
    // active recording indicators (#record-live / #listen-ada[data-active]) surface cleanly.
    if (!isPlaybackAlreadyBound()) {
      const runIdlePreload = () => {
        if (hostOccluded || doc.hidden || isPlaybackAlreadyBound()) return;
        void ensureLazyPlaybackAndAudio();
      };
      const scheduleIdle = () => {
        if (typeof window.requestIdleCallback === 'function') {
          window.requestIdleCallback(runIdlePreload, { timeout: 2500 });
        } else if (typeof setTimeout === 'function') {
          setTimeout(runIdlePreload, 1200);
        }
      };
      if (doc.readyState === 'complete') scheduleIdle();
      else if (typeof window.addEventListener === 'function') window.addEventListener('load', scheduleIdle, { once: true });
    }
  }
  const LAZY_CLICK_SELECTOR = '#replay-open, #listen-live, #listen-ada, #record-live';
  const LAZY_CHANGE_SELECTOR = '#pref-sound-style, #replay-sound-style';
  function matchLazyControl(ev, selector) {
    const t = ev?.target;
    if (!t || typeof t.closest !== 'function') return null;
    return t.closest(selector);
  }
  async function handleLazyPlaybackTrigger(ev) {
    if (lazyReplayActive) return;
    const isChange = ev?.type === 'change';
    const target = matchLazyControl(ev, isChange ? LAZY_CHANGE_SELECTOR : LAZY_CLICK_SELECTOR);
    if (!target) return;
    const hasNativeHandler = isChange
      ? typeof target.onchange === 'function'
      : typeof target.onclick === 'function';
    if (arePlaybackChunksLoaded() && (isPlaybackAlreadyBound() || hasNativeHandler)) return;
    if (target.dataset?.nectereLazyWired === '1') return;
    const pendingVal = isChange ? target.value : undefined;
    if (typeof ev.preventDefault === 'function') ev.preventDefault();
    if (typeof ev.stopImmediatePropagation === 'function') ev.stopImmediatePropagation();
    const ok = await ensureLazyPlaybackAndAudio();
    if (!ok) return;
    if (target.dataset) target.dataset.nectereLazyWired = '1';
    lazyReplayActive = true;
    try {
      if (isChange) {
        if (pendingVal !== undefined) target.value = pendingVal;
        if (typeof target.onchange === 'function') target.onchange(ev);
      } else if (typeof target.onclick === 'function') {
        target.onclick(ev);
      } else if (typeof target.click === 'function') {
        target.click();
      }
    } finally {
      lazyReplayActive = false;
    }
  }
  if (typeof window.document?.addEventListener === 'function') {
    window.document.addEventListener('click', handleLazyPlaybackTrigger, true);
    window.document.addEventListener('change', handleLazyPlaybackTrigger, true);
    if (window.document.readyState === 'loading') {
      window.document.addEventListener('DOMContentLoaded', hydratePlaybackControlsOnReady, { once: true });
    } else {
      hydratePlaybackControlsOnReady();
    }
  }
  if (typeof window.addEventListener === 'function') {
    window.addEventListener('hashchange', () => {
      if (!isStandaloneLoopback() || window.location?.hash !== '#ada-agents') return;
      if (!isPlaybackAlreadyBound()) {
        void ensureLazyPlaybackAndAudio();
      } else if (window.__nectere?.recording?.available?.()) {
        window.document?.getElementById?.('listen-ada')?.onclick?.();
      }
    });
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
    hasPendingPrefetch: (url) => headPrefetches.has(String(url || '')),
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
