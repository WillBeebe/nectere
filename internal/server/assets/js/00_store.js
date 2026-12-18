(function (root) {
  'use strict';

  const N = (root.__nectere = root.__nectere || {});

  const USAGE_CACHE_MAX = 16;
  const USAGE_CACHE_MAX_BYTES = 1 * 1024 * 1024;
  const ACTIVE_CACHE_MAX = 16;
  const ACTIVE_CACHE_MAX_BYTES = 4 * 1024 * 1024;
  const CHILD_CACHE_MAX = 16;
  const CHILD_CACHE_MAX_BYTES = 4 * 1024 * 1024;
  const BOARD_SWARM_MAX = 8;
  const BOARD_MAX_BYTES = 4 * 1024 * 1024;
  const BLACKBOARD_SWARM_MAX = 8;
  const BLACKBOARD_MAX_BYTES = 2 * 1024 * 1024;
  const PROOFS_SWARM_MAX = 4;
  const PROOFS_MAX_BYTES = 2 * 1024 * 1024;
  const TREE_ROOT_MAX = 8;
  const TREE_ROOT_MAX_BYTES = 1 * 1024 * 1024;
  const BOARD_MAX_ENTRIES = 600;
  const BOARD_MAX_ENTRIES_HARD = 1200;
  const BLACKBOARD_MAX_ENTRIES = 300;
  const WS_EVENTS_MAX = 200;
  const MAX_REENTRANT_PASSES = 64;

  const VALID_SUBTABS = new Set(['overview', 'board', 'members', 'proofs', 'blackboard']);
  const VALID_MODEL_ICON_PACKS = new Set(['elements', 'physics', 'text']);
  const VALID_MESH_PLACEMENT_POLICIES = new Set(['auto_resource', 'prefer_mesh', 'local_only', 'mesh_only']);
  const VALID_PROGRESS_STYLES = new Set(['studio', 'breakout', 'pulse', 'equalizer', 'hatch', 'charge']);
  const VALID_UI_SCALES = new Set(['auto', '100', '125', '150']);
  const GRAPH_BG_THEME_ALIASES = Object.freeze({
    kr: 'krypton', krypton: 'krypton',
    h: 'hydrogen', hydrogen: 'hydrogen',
    he: 'helium', helium: 'helium',
    ne: 'neon', neon: 'neon',
    ti: 'titanium', titanium: 'titanium',
    ar: 'argon', argon: 'argon',
    off: 'off', static: 'off', none: 'off',
  });
  const GRAPH_BG_TEXTURE_STORAGE_KEY = 'nectere.graphBgTexture';
  const GRAPH_BG_TEXTURE_ALIASES = Object.freeze({
    strokes: 'strokes', default: 'strokes', flow: 'strokes',
    ascii: 'ascii',
    braille: 'braille',
    hex: 'hex', binary: 'hex',
    katakana: 'katakana', matrix: 'katakana',
    circuit: 'circuit',
    halftone: 'halftone', dots: 'halftone',
    blocks: 'blocks',
    runes: 'runes',
    topo: 'topo', contour: 'topo', contours: 'topo',
  });
  const MIN_PLASMA_BRIGHTNESS = 20;
  const MAX_PLASMA_BRIGHTNESS = 200;
  const DEFAULT_PLASMA_BRIGHTNESS = 100;
  const VALID_BOARD_KINDS = new Set(['all', 'commitment', 'chat']);
  const VALID_BB_KINDS = new Set(['', 'contract', 'hazard', 'finding', 'interface_reservation']);
  const VALID_SWITCHER_FILTERS = new Set(['all', 'local', 'issues', 'done', 'archived']);
  const VALID_GRAPH_SCOPES = new Set(['swarm', 'workspace']);
  const VALID_WS_GRAPH_LAYOUTS = new Set(['portals', 'metro']);
  const WS_GRAPH_LAYOUT_STORAGE_KEY = 'nectere.wsGraphLayout';

  const EMPTY_ARR = Object.freeze([]);
  const EMPTY_OBJ = Object.freeze({});
  const EMPTY_BOARD = Object.freeze({
    entries: EMPTY_ARR,
    headSeq: 0,
    loaded: false,
    loading: false,
    error: '',
    kind: 'all',
    channel: '',
    thread: '',
    filterText: '',
    showAll: false,
    autoScroll: true,
  });
  const EMPTY_BLACKBOARD = Object.freeze({
    entries: EMPTY_ARR,
    count: null,
    loaded: false,
    loading: false,
    fetchKey: '',
    fetchAt: 0,
    kind: '',
    includeAncestors: null,
    filterText: '',
    expandedIds: EMPTY_ARR,
  });
  const EMPTY_PROOFS = Object.freeze({
    report: null,
    hasRaw: false,
    loading: false,
    error: '',
    expandedIndices: EMPTY_ARR,
  });
  const ZERO_SUBTAB_COUNTS = Object.freeze({ board: 0, members: 0, proofs: 0, blackboard: 0 });

  function hasOwn(obj, key) {
    return Boolean(obj) && Object.prototype.hasOwnProperty.call(obj, key);
  }

  function safeStorageGet(key) {
    try {
      return root.localStorage?.getItem(key) ?? null;
    } catch (_) {
      return null;
    }
  }

  function safeStorageSet(key, val) {
    try {
      if (root.localStorage && typeof root.localStorage.setItem === 'function') {
        root.localStorage.setItem(key, String(val));
      }
    } catch (_) {
      // Ignore storage quota or sandbox errors cleanly.
    }
  }

  function normalizeGraphScope(scope) {
    const clean = String(scope || '').trim().toLowerCase();
    return VALID_GRAPH_SCOPES.has(clean) ? clean : 'swarm';
  }

  function normalizeWsGraphLayout(layout) {
    const clean = String(layout || '').trim().toLowerCase();
    return VALID_WS_GRAPH_LAYOUTS.has(clean) ? clean : 'portals';
  }

  function readBootParams() {
    try {
      const sr = (typeof root.__ANTIGRAVITY_SIDECAR_SEARCH__ === 'string' && root.__ANTIGRAVITY_SIDECAR_SEARCH__)
        || root.location?.search || '';
      if (!sr || typeof URLSearchParams !== 'function') {
        return { swarmId: '', subTab: 'overview', taskName: '' };
      }
      const p = new URLSearchParams(sr.startsWith('?') ? sr : `?${sr}`);
      const swarmId = String(p.get('swarm') || p.get('swarm_id') || '').trim();
      const rawSub = String(p.get('subtab') || p.get('tab') || '').trim().toLowerCase();
      const subTab = VALID_SUBTABS.has(rawSub) ? rawSub : 'overview';
      const taskName = String(p.get('task') || '').trim();
      return { swarmId, subTab, taskName };
    } catch (_) {
      return { swarmId: '', subTab: 'overview', taskName: '' };
    }
  }

  function normalizeModelIconPack(pack) {
    const clean = String(pack || '').trim().toLowerCase();
    return VALID_MODEL_ICON_PACKS.has(clean) ? clean : 'elements';
  }

  function normalizeMeshPlacementPolicy(policy) {
    const clean = String(policy ?? '').trim().toLowerCase();
    return VALID_MESH_PLACEMENT_POLICIES.has(clean) ? clean : '';
  }

  function normalizeGraphOrientation(orient) {
    return String(orient || '').trim().toUpperCase() === 'LR' ? 'LR' : 'TD';
  }

  function normalizeProgressStyle(style) {
    const clean = String(style || '').trim().toLowerCase();
    return VALID_PROGRESS_STYLES.has(clean) ? clean : 'breakout';
  }

  function normalizeGraphBgTheme(theme) {
    const clean = String(theme || '').trim().toLowerCase();
    return GRAPH_BG_THEME_ALIASES[clean] || 'krypton';
  }

  function normalizeGraphBgTexture(texture) {
    const clean = String(texture || '').trim().toLowerCase();
    return hasOwn(GRAPH_BG_TEXTURE_ALIASES, clean) ? GRAPH_BG_TEXTURE_ALIASES[clean] : 'strokes';
  }

  function normalizePlasmaBrightness(val) {
    if (val === null || val === undefined || val === '') return DEFAULT_PLASMA_BRIGHTNESS;
    const raw = typeof val === 'string' ? val.trim().replace(/%$/, '') : val;
    const n = Number(raw);
    if (!Number.isFinite(n) || n <= 0) return DEFAULT_PLASMA_BRIGHTNESS;
    return Math.max(MIN_PLASMA_BRIGHTNESS, Math.min(MAX_PLASMA_BRIGHTNESS, Math.round(n)));
  }

  function normalizeUIScale(val) {
    if (val === null || val === undefined || val === '') return 'auto';
    const clean = String(val).trim().toLowerCase().replace(/%$/, '').trim();
    return VALID_UI_SCALES.has(clean) ? clean : 'auto';
  }

  function shallowEqual(a, b) {
    if (Object.is(a, b)) return true;
    if (typeof a !== 'object' || a === null || typeof b !== 'object' || b === null) return false;
    if (Array.isArray(a) || Array.isArray(b)) {
      if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false;
      for (let i = 0; i < a.length; i += 1) {
        if (!Object.is(a[i], b[i])) return false;
      }
      return true;
    }
    if (a instanceof Set || b instanceof Set) {
      if (!(a instanceof Set) || !(b instanceof Set) || a.size !== b.size) return false;
      for (const v of a) if (!b.has(v)) return false;
      return true;
    }
    if (a instanceof Map || b instanceof Map) {
      if (!(a instanceof Map) || !(b instanceof Map) || a.size !== b.size) return false;
      for (const [k, v] of a) {
        if (!b.has(k) || !Object.is(v, b.get(k))) return false;
      }
      return true;
    }
    const keysA = Object.keys(a);
    const keysB = Object.keys(b);
    if (keysA.length !== keysB.length) return false;
    for (let i = 0; i < keysA.length; i += 1) {
      const k = keysA[i];
      if (!hasOwn(b, k) || !Object.is(a[k], b[k])) return false;
    }
    return true;
  }

  function createSelector(inputSelectors, resultFn) {
    const deps = Array.isArray(inputSelectors) ? inputSelectors : [inputSelectors];
    let hasCached = false;
    let lastArgs = null;
    let lastResult = undefined;
    return function memoizedSelector(state, arg) {
      const nextArgs = new Array(deps.length);
      let changed = !hasCached;
      for (let i = 0; i < deps.length; i += 1) {
        const val = deps[i](state, arg);
        nextArgs[i] = val;
        if (!changed && !Object.is(val, lastArgs[i])) changed = true;
      }
      if (!changed) return lastResult;
      lastArgs = nextArgs;
      lastResult = resultFn(...nextArgs);
      hasCached = true;
      return lastResult;
    };
  }

  // --- Action Types & Action Creators ---
  const TYPES = Object.freeze({
    SWARMS_LOADED: 'SWARMS_LOADED',
    SWARM_SUMMARY_PATCHED: 'SWARM_SUMMARY_PATCHED',
    CHILD_SWARM_CACHED: 'CHILD_SWARM_CACHED',
    CHILD_SWARM_CACHE_CLEARED: 'CHILD_SWARM_CACHE_CLEARED',

    SWARM_SELECTED: 'SWARM_SELECTED',
    CHAT_SWARM_RESOLVED: 'CHAT_SWARM_RESOLVED',
    AUTO_FOLLOW_CONV_SET: 'AUTO_FOLLOW_CONV_SET',
    ITEM_SELECTED: 'ITEM_SELECTED',
    DEEP_LINK_TASK_SET: 'DEEP_LINK_TASK_SET',
    DEEP_LINK_TASK_CONSUMED: 'DEEP_LINK_TASK_CONSUMED',

    SWARM_DETAIL_LOADED: 'SWARM_DETAIL_LOADED',
    SWARM_DELTA_APPLIED: 'SWARM_DELTA_APPLIED',
    ACTIVE_SWARM_CLEARED: 'ACTIVE_SWARM_CLEARED',
    COLD_CACHES_PRUNED: 'COLD_CACHES_PRUNED',

    BOARD_LOADED: 'BOARD_LOADED',
    BOARD_DELTA_APPENDED: 'BOARD_DELTA_APPENDED',
    BOARD_FILTER_CHANGED: 'BOARD_FILTER_CHANGED',
    BOARD_CLEARED: 'BOARD_CLEARED',

    BLACKBOARD_LOADING_SET: 'BLACKBOARD_LOADING_SET',
    BLACKBOARD_LOADED: 'BLACKBOARD_LOADED',
    BLACKBOARD_SSE_EVENT: 'BLACKBOARD_SSE_EVENT',
    BLACKBOARD_FILTER_CHANGED: 'BLACKBOARD_FILTER_CHANGED',
    BLACKBOARD_ENTRY_TOGGLED: 'BLACKBOARD_ENTRY_TOGGLED',
    BLACKBOARD_EXPANDED_SET: 'BLACKBOARD_EXPANDED_SET',

    USAGE_LOADED: 'USAGE_LOADED',
    USAGE_CACHE_SET: 'USAGE_CACHE_SET',
    USAGE_CACHE_TOUCH: 'USAGE_CACHE_TOUCH',
    USAGE_CACHE_DELETE: 'USAGE_CACHE_DELETE',
    USAGE_CACHE_CLEAR: 'USAGE_CACHE_CLEAR',
    USAGE_UNSCOPED_SET: 'USAGE_UNSCOPED_SET',

    PROOFS_LOADING_SET: 'PROOFS_LOADING_SET',
    PROOFS_LOADED: 'PROOFS_LOADED',
    PROOFS_CLEARED: 'PROOFS_CLEARED',
    PROOF_EXPANDED_TOGGLED: 'PROOF_EXPANDED_TOGGLED',
    PROOF_EXPANDED_SET: 'PROOF_EXPANDED_SET',

    TREE_LOADED: 'TREE_LOADED',
    TREE_CLEARED: 'TREE_CLEARED',

    WORKSPACE_URIS_SET: 'WORKSPACE_URIS_SET',
    WORKSPACES_LOADED: 'WORKSPACES_LOADED',
    WORKSPACE_ACTIVE_REPORT_SET: 'WORKSPACE_ACTIVE_REPORT_SET',
    WORKSPACE_PEERS_OPEN_SET: 'WORKSPACE_PEERS_OPEN_SET',
    WORKSPACE_EVENTS_LOADED: 'WORKSPACE_EVENTS_LOADED',
    WORKSPACE_GRAPH_LOADING: 'WORKSPACE_GRAPH_LOADING',
    WORKSPACE_GRAPH_LOADED: 'WORKSPACE_GRAPH_LOADED',
    WORKSPACE_GRAPH_FAILED: 'WORKSPACE_GRAPH_FAILED',

    MESH_LOADED: 'MESH_LOADED',
    MESH_ERROR: 'MESH_ERROR',

    HEALTH_LOADED: 'HEALTH_LOADED',
    MODELS_LOADED: 'MODELS_LOADED',
    STREAM_MODE_SET: 'STREAM_MODE_SET',
    SYNC_SUCCEEDED: 'SYNC_SUCCEEDED',
    SYNC_FAILED: 'SYNC_FAILED',
    AUTH_EXPIRED_SET: 'AUTH_EXPIRED_SET',
    OUTAGE_SET: 'OUTAGE_SET',

    PREFS_LOADED: 'PREFS_LOADED',
    PREFS_UPDATED: 'PREFS_UPDATED',
    PREFS_SSE_EVENT: 'PREFS_SSE_EVENT',

    UI_SUBTAB_SET: 'UI_SUBTAB_SET',
    UI_UPDATED: 'UI_UPDATED',
    GRAPH_SCOPE_SET: 'GRAPH_SCOPE_SET',
    WS_GRAPH_LAYOUT_SET: 'WS_GRAPH_LAYOUT_SET',
    WS_GRAPH_FOCUS_SET: 'WS_GRAPH_FOCUS_SET',
    ATTENTION_DRAFT_SET: 'ATTENTION_DRAFT_SET',
    ATTENTION_DRAFT_DELETED: 'ATTENTION_DRAFT_DELETED',
    ATTENTION_DRAFTS_SET: 'ATTENTION_DRAFTS_SET',
    ATTENTION_DRAFTS_PRUNED: 'ATTENTION_DRAFTS_PRUNED',
    MEMBER_EXPANDED_TOGGLED: 'MEMBER_EXPANDED_TOGGLED',
    MEMBER_EXPANDED_SET: 'MEMBER_EXPANDED_SET',
    TREE_NODE_COLLAPSED_TOGGLED: 'TREE_NODE_COLLAPSED_TOGGLED',
    TREE_NODE_COLLAPSED_SET: 'TREE_NODE_COLLAPSED_SET',
    SUBSWARM_EXPANDED_SET: 'SUBSWARM_EXPANDED_SET',
    SUBSWARM_EXPANDED_CLEARED: 'SUBSWARM_EXPANDED_CLEARED',
    LAST_BRANCH_EXPANDED_SET: 'LAST_BRANCH_EXPANDED_SET',
    LAST_BRANCH_EXPANDED_CLEARED: 'LAST_BRANCH_EXPANDED_CLEARED',
    FOLDED_DONE_TOGGLED: 'FOLDED_DONE_TOGGLED',
    FOLDED_DONE_SET: 'FOLDED_DONE_SET',

    HYDRATE_LEGACY_STATE: 'HYDRATE_LEGACY_STATE',
  });

  const actions = {
    types: TYPES,
    ...TYPES,

    swarmsLoaded: (swarms, opts = {}) => ({ type: TYPES.SWARMS_LOADED, swarms, ...opts }),
    swarmSummaryPatched: (swarmId, patch) => ({ type: TYPES.SWARM_SUMMARY_PATCHED, swarmId, patch }),
    childSwarmCached: (childId, entry) => ({ type: TYPES.CHILD_SWARM_CACHED, childId, entry }),
    childSwarmCacheCleared: () => ({ type: TYPES.CHILD_SWARM_CACHE_CLEARED }),

    swarmSelected: (swarmId, opts = {}) => ({ type: TYPES.SWARM_SELECTED, swarmId, ...opts }),
    chatSwarmResolved: (chatSwarmId, opts = {}) => ({ type: TYPES.CHAT_SWARM_RESOLVED, chatSwarmId, ...opts }),
    autoFollowConvSet: (autoFollowConv) => ({ type: TYPES.AUTO_FOLLOW_CONV_SET, autoFollowConv: Boolean(autoFollowConv) }),
    itemSelected: (selectedItem) => ({ type: TYPES.ITEM_SELECTED, selectedItem: selectedItem || null }),
    deepLinkTaskSet: (taskName) => ({ type: TYPES.DEEP_LINK_TASK_SET, taskName: String(taskName || '') }),
    deepLinkTaskConsumed: () => ({ type: TYPES.DEEP_LINK_TASK_CONSUMED }),

    swarmDetailLoaded: (swarm, readyTasks = [], opts = {}) => ({
      type: TYPES.SWARM_DETAIL_LOADED, swarm: swarm || null, readyTasks: Array.isArray(readyTasks) ? readyTasks : [], ...opts,
    }),
    swarmDeltaApplied: (swarmId, delta, meta = {}) => {
      if (swarmId && typeof swarmId === 'object' && !Array.isArray(swarmId)) {
        const d = swarmId;
        const m = (delta && typeof delta === 'object') ? delta : {};
        return { type: TYPES.SWARM_DELTA_APPLIED, swarmId: String(d.swarm_id || m.swarmId || m.swarm_id || ''), delta: d, ...m };
      }
      return { type: TYPES.SWARM_DELTA_APPLIED, swarmId: String(swarmId || delta?.swarm_id || ''), delta: delta || null, ...(meta || {}) };
    },
    activeSwarmCleared: () => ({ type: TYPES.ACTIVE_SWARM_CLEARED }),
    coldCachesPruned: (opts = {}) => ({ type: TYPES.COLD_CACHES_PRUNED, ...(opts || {}) }),

    boardLoaded: (swarmId, entries, headSeq, opts = {}) => ({ type: TYPES.BOARD_LOADED, swarmId, entries, headSeq, ...opts }),
    boardDeltaAppended: (swarmId, entries, headSeq, opts = {}) => ({ type: TYPES.BOARD_DELTA_APPENDED, swarmId, entries, headSeq, ...opts }),
    boardFilterChanged: (swarmId, patch = {}) => ({ type: TYPES.BOARD_FILTER_CHANGED, swarmId, ...patch }),
    boardCleared: (swarmId) => ({ type: TYPES.BOARD_CLEARED, swarmId }),

    blackboardLoadingSet: (swarmId, loading) => ({ type: TYPES.BLACKBOARD_LOADING_SET, swarmId, loading: Boolean(loading) }),
    blackboardLoaded: (swarmId, entries, opts = {}) => ({ type: TYPES.BLACKBOARD_LOADED, swarmId, entries, ...opts }),
    blackboardSseEvent: (payload = {}) => ({ type: TYPES.BLACKBOARD_SSE_EVENT, ...(payload || {}) }),
    blackboardFilterChanged: (swarmId, patch = {}) => ({ type: TYPES.BLACKBOARD_FILTER_CHANGED, swarmId, ...patch }),
    blackboardEntryToggled: (swarmId, key, open) => ({ type: TYPES.BLACKBOARD_ENTRY_TOGGLED, swarmId, key, open }),
    blackboardExpandedSet: (swarmId, expandedIds) => ({ type: TYPES.BLACKBOARD_EXPANDED_SET, swarmId, expandedIds }),

    usageLoaded: (swarmId, data, opts = {}) => ({ type: TYPES.USAGE_LOADED, swarmId, data, ...opts }),
    usageCacheSet: (swarmId, entry) => ({ type: TYPES.USAGE_CACHE_SET, swarmId, entry }),
    usageCacheTouch: (swarmId) => ({ type: TYPES.USAGE_CACHE_TOUCH, swarmId }),
    usageCacheDelete: (swarmId) => ({ type: TYPES.USAGE_CACHE_DELETE, swarmId }),
    usageCacheClear: () => ({ type: TYPES.USAGE_CACHE_CLEAR }),
    usageUnscopedSet: (data) => ({ type: TYPES.USAGE_UNSCOPED_SET, data: data || null }),

    proofsLoadingSet: (swarmId, loading) => ({ type: TYPES.PROOFS_LOADING_SET, swarmId, loading: Boolean(loading) }),
    proofsLoaded: (swarmId, report, opts = {}) => ({ type: TYPES.PROOFS_LOADED, swarmId, report: report || null, ...opts }),
    proofsCleared: (swarmId) => ({ type: TYPES.PROOFS_CLEARED, swarmId }),
    proofExpandedToggled: (swarmId, idx, open) => ({ type: TYPES.PROOF_EXPANDED_TOGGLED, swarmId, idx: Number(idx), open }),
    proofExpandedSet: (swarmId, expandedIndices) => ({ type: TYPES.PROOF_EXPANDED_SET, swarmId, expandedIndices }),

    treeLoaded: (rootId, tree, opts = {}) => ({ type: TYPES.TREE_LOADED, rootId, tree: tree || null, ...opts }),
    treeCleared: (rootId = '') => ({ type: TYPES.TREE_CLEARED, rootId }),

    workspaceUrisSet: (uris) => ({ type: TYPES.WORKSPACE_URIS_SET, uris: Array.isArray(uris) ? uris : [] }),
    workspacesLoaded: (workspaces, opts = {}) => ({
      type: TYPES.WORKSPACES_LOADED, workspaces: Array.isArray(workspaces) ? workspaces : [], ...opts,
    }),
    workspaceActiveReportSet: (activeReport) => ({ type: TYPES.WORKSPACE_ACTIVE_REPORT_SET, activeReport: activeReport || null }),
    workspacePeersOpenSet: (open) => ({ type: TYPES.WORKSPACE_PEERS_OPEN_SET, open: Boolean(open) }),
    workspaceEventsLoaded: (wsKey, events, headSeq, opts = {}) => ({
      type: TYPES.WORKSPACE_EVENTS_LOADED, wsKey, events: Array.isArray(events) ? events : [], headSeq, ...opts,
    }),
    workspaceGraphLoading: (wsKey = '', loading = true) => {
      if (typeof wsKey === 'boolean') {
        return { type: TYPES.WORKSPACE_GRAPH_LOADING, wsKey: '', loading: wsKey };
      }
      return { type: TYPES.WORKSPACE_GRAPH_LOADING, wsKey: String(wsKey || ''), loading: Boolean(loading) };
    },
    workspaceGraphLoaded: (wsKeyOrGraph, maybeGraph, opts = {}) => {
      if (wsKeyOrGraph && typeof wsKeyOrGraph === 'object') {
        const graph = wsKeyOrGraph;
        const opt = (maybeGraph && typeof maybeGraph === 'object') ? maybeGraph : {};
        return {
          type: TYPES.WORKSPACE_GRAPH_LOADED,
          wsKey: String(opt.wsKey || graph.ws_key || ''),
          graph,
          ...opt,
        };
      }
      return {
        type: TYPES.WORKSPACE_GRAPH_LOADED,
        wsKey: String(wsKeyOrGraph || maybeGraph?.ws_key || ''),
        graph: (maybeGraph && typeof maybeGraph === 'object') ? maybeGraph : null,
        ...(opts || {}),
      };
    },
    workspaceGraphFailed: (errOrWsKey, maybeErrOrOpts = {}, maybeOpts = {}) => {
      const isErrObj = (v) => Boolean(v && typeof v === 'object' && ('message' in v || v instanceof Error));
      if (typeof maybeErrOrOpts === 'string' || isErrObj(maybeErrOrOpts)) {
        const errText = isErrObj(maybeErrOrOpts) ? maybeErrOrOpts.message : maybeErrOrOpts;
        return {
          type: TYPES.WORKSPACE_GRAPH_FAILED,
          wsKey: String(errOrWsKey || ''),
          error: String(errText || 'Failed to load workspace graph'),
          ...(maybeOpts && typeof maybeOpts === 'object' ? maybeOpts : {}),
        };
      }
      const opts = (maybeErrOrOpts && typeof maybeErrOrOpts === 'object') ? maybeErrOrOpts : {};
      const errMsg = isErrObj(errOrWsKey) ? errOrWsKey.message : errOrWsKey;
      return {
        type: TYPES.WORKSPACE_GRAPH_FAILED,
        error: String(errMsg || opts.error || 'Failed to load workspace graph'),
        ...opts,
      };
    },

    meshLoaded: (snap, error = '', updatedAt = Date.now()) => ({ type: TYPES.MESH_LOADED, snap: snap || null, error, updatedAt }),
    meshError: (error, opts = {}) => ({ type: TYPES.MESH_ERROR, error: String(error || ''), ...opts }),

    healthLoaded: (data) => ({ type: TYPES.HEALTH_LOADED, data: data || null }),
    modelsLoaded: (models) => ({ type: TYPES.MODELS_LOADED, models: Array.isArray(models) ? models : [] }),
    streamModeSet: (streamMode) => ({ type: TYPES.STREAM_MODE_SET, streamMode: String(streamMode || 'polling') }),
    syncSucceeded: (lastSyncAt = Date.now()) => ({ type: TYPES.SYNC_SUCCEEDED, lastSyncAt }),
    syncFailed: (errorMsg = '') => ({ type: TYPES.SYNC_FAILED, errorMsg: String(errorMsg || '') }),
    authExpiredSet: (authExpired) => ({ type: TYPES.AUTH_EXPIRED_SET, authExpired: Boolean(authExpired) }),
    outageSet: (outageMessage) => ({ type: TYPES.OUTAGE_SET, outageMessage: String(outageMessage || '') }),

    prefsLoaded: (prefs = {}, opts = {}) => ({ type: TYPES.PREFS_LOADED, ...(prefs || {}), fromServer: true, ...opts }),
    prefsUpdated: (prefs = {}, opts = {}) => ({ type: TYPES.PREFS_UPDATED, ...(prefs || {}), ...opts }),
    prefsSseEvent: (payload = {}) => ({ type: TYPES.PREFS_SSE_EVENT, ...(payload || {}), fromServer: true }),

    uiSubtabSet: (subtab) => ({ type: TYPES.UI_SUBTAB_SET, subtab }),
    uiUpdated: (patch = {}) => ({ type: TYPES.UI_UPDATED, patch }),
    graphScopeSet: (scope) => ({ type: TYPES.GRAPH_SCOPE_SET, scope: normalizeGraphScope(scope) }),
    wsGraphLayoutSet: (layout, opts = {}) => {
      const normalized = normalizeWsGraphLayout(layout);
      if (opts?.persist !== false) safeStorageSet(WS_GRAPH_LAYOUT_STORAGE_KEY, normalized);
      return { type: TYPES.WS_GRAPH_LAYOUT_SET, layout: normalized };
    },
    wsGraphFocusSet: (focus) => ({ type: TYPES.WS_GRAPH_FOCUS_SET, focus: String(focus || '').trim() }),
    attentionDraftSet: (eventId, draft) => ({ type: TYPES.ATTENTION_DRAFT_SET, eventId, draft }),
    attentionDraftDeleted: (eventId) => ({ type: TYPES.ATTENTION_DRAFT_DELETED, eventId }),
    attentionDraftsSet: (drafts) => ({ type: TYPES.ATTENTION_DRAFTS_SET, drafts: drafts || {} }),
    attentionDraftsPruned: (activeIds) => ({ type: TYPES.ATTENTION_DRAFTS_PRUNED, activeIds }),
    memberExpandedToggled: (name, open) => ({ type: TYPES.MEMBER_EXPANDED_TOGGLED, name, open }),
    memberExpandedSet: (expandedMembers) => ({ type: TYPES.MEMBER_EXPANDED_SET, expandedMembers }),
    treeNodeCollapsedToggled: (swarmId, collapsed) => ({ type: TYPES.TREE_NODE_COLLAPSED_TOGGLED, swarmId, collapsed }),
    treeNodeCollapsedSet: (collapsedTreeNodes) => ({ type: TYPES.TREE_NODE_COLLAPSED_SET, collapsedTreeNodes }),
    subSwarmExpandedSet: (childId, expanded) => ({ type: TYPES.SUBSWARM_EXPANDED_SET, childId, expanded }),
    subSwarmExpandedCleared: () => ({ type: TYPES.SUBSWARM_EXPANDED_CLEARED }),
    lastBranchExpandedSet: (childId, expanded) => ({ type: TYPES.LAST_BRANCH_EXPANDED_SET, childId, expanded }),
    lastBranchExpandedCleared: () => ({ type: TYPES.LAST_BRANCH_EXPANDED_CLEARED }),
    foldedDoneToggled: (key, expanded) => ({ type: TYPES.FOLDED_DONE_TOGGLED, key, expanded }),
    foldedDoneSet: (foldedDoneExpanded) => ({ type: TYPES.FOLDED_DONE_SET, foldedDoneExpanded }),
  };

  function createInitialState(overrides = {}) {
    const boot = readBootParams();
    const base = {
      swarms: {
        loaded: false,
        ids: [],
        summaryById: {},
        list: [],
        childById: {},
        updatedAt: 0,
      },
      selection: {
        selectedSwarmId: boot.swarmId || null,
        chatSwarmId: null,
        autoFollowConv: !boot.swarmId,
        pendingDeepLinkTask: boot.taskName || '',
        selectedItem: null,
      },
      active: {
        swarm: null,
        readyTasks: [],
        effectiveStats: null,
        orphanHints: [],
        byId: {},
        readyById: {},
        order: [],
      },
      boardBySwarm: {},
      blackboardBySwarm: {},
      usageBySwarm: {
        byId: {},
        order: [],
        maxEntries: USAGE_CACHE_MAX,
        unscoped: null,
      },
      proofsBySwarm: {},
      treeByRoot: {},
      workspace: {
        uris: [],
        workspaces: [],
        activeReport: null,
        peersOpen: false,
        peersAt: 0,
        events: [],
        eventsWsKey: '',
        eventsHeadSeq: 0,
        eventsLoaded: false,
        graph: null,
        graphWsKey: '',
        graphAt: 0,
        graphLoading: false,
        graphError: '',
      },
      mesh: {
        snap: null,
        error: '',
        updatedAt: 0,
      },
      health: {
        data: null,
        models: [],
        streamMode: 'polling',
        lastSyncAt: 0,
        consecutiveErrors: 0,
        authExpired: false,
        outageMessage: '',
      },
      prefs: {
        modelIconPack: normalizeModelIconPack(safeStorageGet('nectere.modelIconPack')),
        meshPlacementPolicy: normalizeMeshPlacementPolicy(safeStorageGet('nectere.meshPlacementPolicy')),
        graphOrientation: normalizeGraphOrientation(safeStorageGet('nectere.graphOrientation')),
        progressStyle: normalizeProgressStyle(safeStorageGet('nectere.progressStyle')),
        graphBgTheme: normalizeGraphBgTheme(safeStorageGet('nectere.graphBgTheme')),
        graphBgTexture: normalizeGraphBgTexture(safeStorageGet(GRAPH_BG_TEXTURE_STORAGE_KEY)),
        plasmaBrightness: normalizePlasmaBrightness(safeStorageGet('nectere.plasmaBrightness')),
        uiScale: normalizeUIScale(safeStorageGet('nectere.uiScale')),
        epoch: 0,
        meshEpoch: 0,
        brightnessEpoch: 0,
        bgEpoch: 0,
        loaded: false,
      },
      ui: {
        activeSubTab: boot.subTab || 'overview',
        swarmDetailsOpen: false,
        goalExpanded: false,
        overviewMode: 'graph',
        overviewScope: 'all',
        memberStateFilter: 'all',
        memberFilterText: '',
        switcherFilter: 'all',
        boardKind: 'all',
        boardFilterText: '',
        attentionDrafts: {},
        expandedMembers: [],
        collapsedTreeNodes: [],
        subSwarmExpanded: {},
        lastBranchExpanded: {},
        foldedDoneExpanded: [],
        boardTargetSwarmId: null,
        bbTargetSwarmId: null,
        proofTargetSwarmId: null,
        graphScope: 'swarm',
        wsGraphLayout: normalizeWsGraphLayout(safeStorageGet(WS_GRAPH_LAYOUT_STORAGE_KEY)),
        wsGraphFocus: '',
      },
    };
    if (!overrides || typeof overrides !== 'object') return base;
    const out = { ...base };
    for (const k of Object.keys(base)) {
      if (hasOwn(overrides, k) && overrides[k] && typeof overrides[k] === 'object' && !Array.isArray(overrides[k])) {
        out[k] = { ...base[k], ...overrides[k] };
      }
    }
    return out;
  }

  // --- Pure Helpers for Reducers ---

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

  N.setApproxBytes = setApproxBytes;
  N.getApproxBytes = getApproxBytes;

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
      if (ArrayBuffer.isView(node)) return node.byteLength + 32;
      if (node instanceof ArrayBuffer) return node.byteLength + 32;
      if (depth > 0) {
        const cached = getApproxBytes(node);
        if (cached > 0) return cached;
      }
      if (visiting.has(node)) return 16;
      if (depth >= 10) {
        if (Array.isArray(node)) return 32 + node.length * 64;
        return 48 + Object.keys(node).length * 64;
      }
      budget.left -= 1;
      visiting.add(node);
      try {
        if (Array.isArray(node)) {
          const len = node.length;
          const overhead = 32 + len * 8;
          if (len === 0) return overhead;
          const sampleCap = depth <= 3 ? 32 : 16;
          const k = Math.min(len, sampleCap);
          let sampledBytes = 0;
          let actual = 0;
          for (let i = 0; i < k; i += 1) {
            if (i > 0 && budget.left <= 0) break;
            const idx = len <= k ? i : (k === 1 ? 0 : Math.floor((i * (len - 1)) / (k - 1)));
            sampledBytes += measure(node[idx], depth + 1);
            actual += 1;
          }
          const extrapolated = actual > 0 ? Math.round((sampledBytes / actual) * len) : 0;
          const total = overhead + extrapolated;
          if (depth > 0 && budget.left > 0) setApproxBytes(node, total);
          return total;
        }
        const keys = Object.keys(node);
        const len = keys.length;
        const overhead = 48 + len * 24;
        if (len === 0) return overhead;
        const sampleCap = depth === 0 ? 64 : (depth <= 3 ? 32 : 16);
        const k = Math.min(len, sampleCap);
        let sampledBytes = 0;
        let actual = 0;
        for (let i = 0; i < k; i += 1) {
          if (i > 0 && budget.left <= 0) break;
          const idx = len <= k ? i : (k === 1 ? 0 : Math.floor((i * (len - 1)) / (k - 1)));
          const key = keys[idx];
          sampledBytes += key.length * 2 + measure(node[key], depth + 1);
          actual += 1;
        }
        const extrapolated = actual > 0 ? Math.round((sampledBytes / actual) * len) : 0;
        const total = overhead + extrapolated;
        if (depth > 0 && budget.left > 0) setApproxBytes(node, total);
        return total;
      } finally {
        visiting.delete(node);
      }
    }

    return measure(val, 0);
  }
  N._estimateObjectBytes = estimateObjectBytes;

  function estimateCachedBytes(obj) {
    if (!obj || typeof obj !== 'object') return 0;
    const cached = (N.api?.getApproxBytes ? N.api.getApproxBytes(obj) : 0) || getApproxBytes(obj);
    if (cached > 0) return cached;
    const est = estimateObjectBytes(obj);
    setApproxBytes(obj, est);
    return est;
  }

  function estimateSwarmBytes(sw) {
    if (!sw || typeof sw !== 'object') return 0;
    return estimateCachedBytes(sw);
  }

  function estimateChildEntryBytes(entry) {
    if (!entry || typeof entry !== 'object') return 0;
    if (entry.swarm && typeof entry.swarm === 'object') return estimateSwarmBytes(entry.swarm) + 256;
    return estimateCachedBytes(entry);
  }

  function estimateBoardEntryBytes(entry) {
    if (!entry || typeof entry !== 'object') return 0;
    const arrBytes = Array.isArray(entry.entries) && entry.entries.length ? estimateCachedBytes(entry.entries) : 0;
    return arrBytes + 256;
  }

  function estimateBlackboardEntryBytes(entry) {
    if (!entry || typeof entry !== 'object') return 0;
    const arrBytes = Array.isArray(entry.entries) && entry.entries.length ? estimateCachedBytes(entry.entries) : 0;
    return arrBytes + 256;
  }

  function estimateProofEntryBytes(entry) {
    if (!entry || typeof entry !== 'object') return 0;
    const repBytes = entry.report && typeof entry.report === 'object' ? estimateCachedBytes(entry.report) : 0;
    return repBytes + 256;
  }

  function estimateUsageEntryBytes(entry) {
    if (!entry || typeof entry !== 'object') return 0;
    const dataBytes = entry.data && typeof entry.data === 'object' ? estimateCachedBytes(entry.data) : 0;
    return dataBytes + 256;
  }

  function estimateTreeEntryBytes(entry) {
    if (!entry || typeof entry !== 'object') return 0;
    const treeBytes = entry.tree && typeof entry.tree === 'object' ? estimateCachedBytes(entry.tree) : 0;
    return treeBytes + 256;
  }

  function lruPutRecord(byId, order, id, value, maxEntries, maxBytes = 0, sizeFn = null, minEntries = 0) {
    if (!id) return { byId, order };
    const useBytes = maxBytes > 0 && typeof sizeFn === 'function';
    const valBytes = useBytes ? Number(sizeFn(value) || 0) : 0;
    if (useBytes && minEntries === 0 && valBytes > maxBytes) {
      if (!hasOwn(byId, id)) return { byId, order };
      const nextById = { ...byId };
      delete nextById[id];
      return { byId: nextById, order: order.filter((k) => k !== id) };
    }
    const nextOrder = order.filter((k) => k !== id);
    nextOrder.push(id);
    const nextById = { ...byId, [id]: value };
    let totalBytes = 0;
    if (useBytes) {
      for (let i = 0; i < nextOrder.length; i += 1) totalBytes += Number(sizeFn(nextById[nextOrder[i]]) || 0);
    }
    while (nextOrder.length > maxEntries || (useBytes && totalBytes > maxBytes && nextOrder.length > minEntries)) {
      const evicted = nextOrder.shift();
      if (evicted !== undefined) {
        if (useBytes) totalBytes -= Number(sizeFn(nextById[evicted]) || 0);
        delete nextById[evicted];
      }
    }
    return { byId: nextById, order: nextOrder };
  }

  function lruPutObjectMap(slice, key, value, maxEntries, maxBytes = 0, sizeFn = null, minEntries = 0) {
    if (!key) return slice;
    const useBytes = maxBytes > 0 && typeof sizeFn === 'function';
    const valBytes = useBytes ? Number(sizeFn(value) || 0) : 0;
    if (useBytes && minEntries === 0 && valBytes > maxBytes) {
      if (!hasOwn(slice, key)) return slice;
      const next = { ...slice };
      delete next[key];
      return next;
    }
    const next = { ...slice };
    if (hasOwn(next, key)) delete next[key];
    next[key] = value;
    const keys = Object.keys(next);
    let remaining = keys.length;
    let totalBytes = 0;
    if (useBytes) {
      for (let i = 0; i < keys.length; i += 1) totalBytes += Number(sizeFn(next[keys[i]]) || 0);
    }
    for (let i = 0; i < keys.length && (remaining > maxEntries || (useBytes && totalBytes > maxBytes && remaining > minEntries)); i += 1) {
      const k = keys[i];
      if (k !== key) {
        if (useBytes) totalBytes -= Number(sizeFn(next[k]) || 0);
        delete next[k];
        remaining -= 1;
      }
    }
    return next;
  }

  function hashKeyStr(str) {
    let h1 = 0x811c9dc5;
    let h2 = 0x9e3779b9;
    for (let i = 0; i < str.length; i += 1) {
      const c = str.charCodeAt(i);
      h1 = Math.imul(h1 ^ c, 0x01000193);
      h2 = Math.imul(h2 ^ (c + i), 0x85ebca6b);
    }
    return `~${str.length}:${(h1 >>> 0).toString(36)}:${(h2 >>> 0).toString(36)}`;
  }

  function compactKeyPart(val, maxLen = 48) {
    if (val === null || val === undefined || val === '') return '';
    const s = String(val);
    return s.length <= maxLen ? s : hashKeyStr(s);
  }

  function attentionVersionSig(sw) {
    const attn = sw?.attention;
    if (!Array.isArray(attn) || !attn.length) return '';
    const parts = new Array(attn.length);
    for (let i = 0; i < attn.length; i += 1) {
      const a = attn[i];
      parts[i] = a
        ? `${a.id || ''}:${a.revision || ''}:${a.pending ? 1 : 0}:${a.decision_state || ''}:${a.member_name || ''}:${a.kind || ''}`
        : '';
    }
    return compactKeyPart(parts.join(','), 64);
  }

  function swarmVersionKey(sw) {
    if (!sw || typeof sw !== 'object') return '';
    const seq = sw.board_seq || 0;
    const upd = sw.updated_at || '';
    const vt = sw.outcome?.view_token || '';
    const height = sw.height || 0;
    const planHead = sw.nexum_plan_head || '';
    const stateRoot = sw.state_root || '';
    const routingId = sw.routing?.decisions?.[0]?.id || '';
    const routingLen = sw.routing?.decisions?.length || 0;
    const attnSig = attentionVersionSig(sw);
    if (!seq && !upd && !vt && !height && !planHead && !stateRoot && !routingId && !attnSig) return '';
    const lin = sw.lineage;
    return [
      sw.swarm_id || '', seq, upd, compactKeyPart(vt), sw.status || '', height,
      sw.is_remote ? 1 : 0, sw.origin_host || '', sw.synced_at || '',
      sw.steering_epoch || 0, sw.epoch_height || 0, compactKeyPart(planHead), compactKeyPart(sw.nexum_goal_id),
      compactKeyPart(stateRoot), compactKeyPart(sw.title), compactKeyPart(sw.goal_purpose), compactKeyPart(sw.constraints),
      sw.archived ? 1 : 0, sw.paused ? 1 : 0,
      sw.coordinator_conversation_id || '', sw.goal_store_mode || '', sw.consensus_mode || '',
      sw.protocol_version || 0, sw.permission_policy || '', sw.default_witness_strategy || '',
      sw.default_witness_count || 0, compactKeyPart(sw.workspace_uris?.[0]), sw.attention_total || 0,
      Array.isArray(sw.task_order) ? sw.task_order.length : 0,
      Array.isArray(sw.accord_order) ? sw.accord_order.length : 0,
      routingLen, routingId,
      lin?.parent_swarm_id || '', lin?.root_swarm_id || '', lin?.depth || 0,
      compactKeyPart((lin?.child_swarm_ids || []).join(','), 64),
      attnSig,
    ].join('|');
  }

  function diffFieldBytes(prevVal, nextVal) {
    if (Object.is(prevVal, nextVal)) return 0;
    const prevB = prevVal !== undefined && prevVal !== null
      ? (typeof prevVal === 'object' ? estimateCachedBytes(prevVal) : (typeof prevVal === 'string' ? prevVal.length * 2 + 16 : 16))
      : 0;
    const nextB = nextVal !== undefined && nextVal !== null
      ? (typeof nextVal === 'object' ? estimateCachedBytes(nextVal) : (typeof nextVal === 'string' ? nextVal.length * 2 + 16 : 16))
      : 0;
    return nextB - prevB;
  }

  function diffMapDeltaBytes(prevMap, delArr, upMap) {
    let diff = 0;
    const pMap = prevMap && typeof prevMap === 'object' ? prevMap : null;
    const removed = new Set();
    if (Array.isArray(delArr)) {
      for (let i = 0; i < delArr.length; i += 1) {
        const k = delArr[i];
        if (pMap && hasOwn(pMap, k) && !removed.has(k)) {
          removed.add(k);
          diff -= estimateCachedBytes(pMap[k]) + 24;
        }
      }
    }
    if (upMap && typeof upMap === 'object') {
      for (const k in upMap) {
        if (!hasOwn(upMap, k)) continue;
        if (pMap && hasOwn(pMap, k) && !removed.has(k)) {
          diff -= estimateCachedBytes(pMap[k]);
        } else if (!pMap || !hasOwn(pMap, k) || removed.has(k)) {
          diff += 24;
        }
        diff += estimateCachedBytes(upMap[k]);
      }
    }
    return diff;
  }

  function applySwarmDelta(prevSw, delta) {
    if (!prevSw || typeof prevSw !== 'object' || !delta || typeof delta !== 'object') return null;
    if (delta.swarm_id && prevSw.swarm_id && String(delta.swarm_id) !== String(prevSw.swarm_id)) return null;
    if (delta.from_seq !== undefined && delta.from_seq !== null && Number.isFinite(Number(delta.from_seq))) {
      if (Number(prevSw.board_seq || 0) !== Number(delta.from_seq)) return null;
    }
    const nextSw = { ...prevSw };
    const patch = (delta.patch && typeof delta.patch === 'object') ? delta.patch : null;
    if (patch) Object.assign(nextSw, patch);
    if (delta.board_seq !== undefined && delta.board_seq !== null && Number.isFinite(Number(delta.board_seq))) {
      nextSw.board_seq = Number(delta.board_seq);
    }
    if (delta.updated_at !== undefined && delta.updated_at !== '') nextSw.updated_at = delta.updated_at;
    if (delta.outcome !== undefined) nextSw.outcome = delta.outcome;
    if (delta.routing !== undefined) nextSw.routing = delta.routing;
    if (delta.effective_stats !== undefined) nextSw.effective_stats = delta.effective_stats;
    if (delta.orphan_hints !== undefined) nextSw.orphan_hints = Array.isArray(delta.orphan_hints) ? delta.orphan_hints : EMPTY_ARR;
    if (delta.ready_tasks !== undefined) nextSw.ready_tasks = Array.isArray(delta.ready_tasks) ? delta.ready_tasks : EMPTY_ARR;
    if (delta.blackboard_count !== undefined && delta.blackboard_count !== null && Number.isFinite(Number(delta.blackboard_count))) {
      nextSw.blackboard_count = Math.max(0, Number(delta.blackboard_count));
    }

    const tUp = delta.tasks_upsert && typeof delta.tasks_upsert === 'object' ? delta.tasks_upsert : null;
    const tDel = Array.isArray(delta.tasks_delete) ? delta.tasks_delete : null;
    if ((tUp && Object.keys(tUp).length) || (tDel && tDel.length)) {
      const nextTasks = { ...(prevSw.tasks || {}) };
      const delSet = tDel && tDel.length ? new Set(tDel) : null;
      if (delSet) for (const k of delSet) delete nextTasks[k];
      if (tUp) {
        for (const k of Object.keys(tUp)) nextTasks[k] = tUp[k];
      }
      nextSw.tasks = nextTasks;
      if (!patch || !hasOwn(patch, 'task_order')) {
        const baseOrder = Array.isArray(prevSw.task_order) ? prevSw.task_order : Object.keys(prevSw.tasks || {});
        const nextOrder = delSet ? baseOrder.filter((k) => !delSet.has(k)) : baseOrder.slice();
        if (tUp) {
          const seen = new Set(nextOrder);
          for (const k of Object.keys(tUp)) {
            if (!seen.has(k)) {
              seen.add(k);
              nextOrder.push(k);
            }
          }
        }
        nextSw.task_order = nextOrder;
      }
    }

    const mUp = delta.members_upsert && typeof delta.members_upsert === 'object' ? delta.members_upsert : null;
    const mDel = Array.isArray(delta.members_delete) ? delta.members_delete : null;
    if ((mUp && Object.keys(mUp).length) || (mDel && mDel.length)) {
      const nextMembers = { ...(prevSw.members || {}) };
      if (mDel) for (const k of mDel) delete nextMembers[k];
      if (mUp) {
        for (const k of Object.keys(mUp)) nextMembers[k] = mUp[k];
      }
      nextSw.members = nextMembers;
    }

    const aUp = delta.accords_upsert && typeof delta.accords_upsert === 'object' ? delta.accords_upsert : null;
    const aDel = Array.isArray(delta.accords_delete) ? delta.accords_delete : null;
    if ((aUp && Object.keys(aUp).length) || (aDel && aDel.length)) {
      const nextAccords = { ...(prevSw.accords || {}) };
      const delSet = aDel && aDel.length ? new Set(aDel) : null;
      if (delSet) for (const k of delSet) delete nextAccords[k];
      if (aUp) {
        for (const k of Object.keys(aUp)) nextAccords[k] = aUp[k];
      }
      nextSw.accords = nextAccords;
      if (!patch || !hasOwn(patch, 'accord_order')) {
        const baseOrder = Array.isArray(prevSw.accord_order) ? prevSw.accord_order : Object.keys(prevSw.accords || {});
        const nextOrder = delSet ? baseOrder.filter((k) => !delSet.has(k)) : baseOrder.slice();
        if (aUp) {
          const seen = new Set(nextOrder);
          for (const k of Object.keys(aUp)) {
            if (!seen.has(k)) {
              seen.add(k);
              nextOrder.push(k);
            }
          }
        }
        nextSw.accord_order = nextOrder;
      }
    }

    const prevBytes = getApproxBytes(prevSw);
    if (prevBytes > 0) {
      let bytesDelta = 0;
      if (patch) {
        for (const k in patch) {
          if (hasOwn(patch, k)) bytesDelta += diffFieldBytes(prevSw[k], patch[k]);
        }
      }
      if (delta.outcome !== undefined) bytesDelta += diffFieldBytes(prevSw.outcome, delta.outcome);
      if (delta.routing !== undefined) bytesDelta += diffFieldBytes(prevSw.routing, delta.routing);
      if (delta.effective_stats !== undefined) bytesDelta += diffFieldBytes(prevSw.effective_stats, delta.effective_stats);
      if (delta.orphan_hints !== undefined) bytesDelta += diffFieldBytes(prevSw.orphan_hints, nextSw.orphan_hints);
      if (delta.ready_tasks !== undefined) bytesDelta += diffFieldBytes(prevSw.ready_tasks, nextSw.ready_tasks);
      if (tUp || tDel) bytesDelta += diffMapDeltaBytes(prevSw.tasks, tDel, tUp);
      if (mUp || mDel) bytesDelta += diffMapDeltaBytes(prevSw.members, mDel, mUp);
      if (aUp || aDel) bytesDelta += diffMapDeltaBytes(prevSw.accords, aDel, aUp);
      setApproxBytes(nextSw, Math.max(256, Math.round(prevBytes + bytesDelta)));
    }

    return nextSw;
  }

  function isSortedUniqueEntries(arr) {
    let prevSeq = -Infinity;
    for (let i = 0; i < arr.length; i += 1) {
      const e = arr[i];
      if (!e || typeof e !== 'object') return false;
      const s = Number(e.seq || 0);
      if (s <= prevSeq) return false;
      prevSeq = s;
    }
    return true;
  }

  function mergeBoardEntries(existing, incoming, maxEntries = BOARD_MAX_ENTRIES) {
    const cap = Number.isFinite(maxEntries) && maxEntries > 0
      ? Math.min(Math.floor(maxEntries), BOARD_MAX_ENTRIES_HARD)
      : BOARD_MAX_ENTRIES;
    const ex = Array.isArray(existing) ? existing : [];
    const inc = Array.isArray(incoming) ? incoming : [];
    if (!inc.length) {
      return ex.length > cap ? ex.slice(-cap) : ex;
    }
    if (!ex.length && isSortedUniqueEntries(inc)) {
      return inc.length > cap ? inc.slice(-cap) : inc.slice();
    }
    if (ex.length && isSortedUniqueEntries(ex) && isSortedUniqueEntries(inc)) {
      const lastExSeq = Number(ex[ex.length - 1].seq || 0);
      const firstIncSeq = Number(inc[0].seq || 0);
      if (firstIncSeq > lastExSeq) {
        const total = ex.length + inc.length;
        if (total <= cap) return ex.concat(inc);
        if (inc.length >= cap) return inc.slice(-cap);
        return ex.slice(-(cap - inc.length)).concat(inc);
      }
    }
    const bySeq = new Map();
    for (let i = 0; i < ex.length; i += 1) {
      const e = ex[i];
      if (e && typeof e === 'object') bySeq.set(Number(e.seq || 0), e);
    }
    for (let i = 0; i < inc.length; i += 1) {
      const e = inc[i];
      if (e && typeof e === 'object') bySeq.set(Number(e.seq || 0), e);
    }
    const merged = Array.from(bySeq.values()).sort((a, b) => Number(a.seq || 0) - Number(b.seq || 0));
    return merged.length > cap ? merged.slice(-cap) : merged;
  }

  function capBlackboardEntries(entries, maxEntries = BLACKBOARD_MAX_ENTRIES) {
    const list = Array.isArray(entries) ? entries.slice() : [];
    if (list.length <= maxEntries) return list;
    const indexed = list.map((e, i) => ({ e, i, seq: Number(e?.seq || 0) }));
    indexed.sort((a, b) => (a.seq !== b.seq ? a.seq - b.seq : a.i - b.i));
    return indexed.slice(-maxEntries).map((x) => x.e);
  }

  function upsertBlackboardEntries(existing, entry) {
    if (!entry || typeof entry !== 'object') return capBlackboardEntries(existing || [], BLACKBOARD_MAX_ENTRIES);
    const list = Array.isArray(existing) ? existing.slice() : [];
    const idx = list.findIndex((e) => e && ((entry.id && e.id === entry.id && (!entry.swarm_id || e.swarm_id === entry.swarm_id))
      || (entry.seq && e.seq === entry.seq && e.swarm_id === entry.swarm_id)));
    if (idx >= 0) list[idx] = entry;
    else list.push(entry);
    return capBlackboardEntries(list, BLACKBOARD_MAX_ENTRIES);
  }

  function toggleArrayItem(arr, item, explicitOpen) {
    const list = Array.isArray(arr) ? arr : [];
    const exists = list.includes(item);
    const want = explicitOpen !== undefined ? Boolean(explicitOpen) : !exists;
    if (want === exists) return list;
    return want ? [...list, item] : list.filter((x) => x !== item);
  }

  function setSwarmBoardEntry(slice, sid, patch) {
    if (!sid) return slice;
    const prev = slice[sid] || EMPTY_BOARD;
    const next = { ...prev, ...patch };
    if (shallowEqual(prev, next)) return slice;
    return lruPutObjectMap(slice, sid, next, BOARD_SWARM_MAX, BOARD_MAX_BYTES, estimateBoardEntryBytes);
  }

  function setSwarmBlackboardEntry(slice, sid, patch) {
    if (!sid) return slice;
    const prev = slice[sid] || EMPTY_BLACKBOARD;
    const next = { ...prev, ...patch };
    if (shallowEqual(prev, next)) return slice;
    return lruPutObjectMap(slice, sid, next, BLACKBOARD_SWARM_MAX, BLACKBOARD_MAX_BYTES, estimateBlackboardEntryBytes);
  }

  function setSwarmProofEntry(slice, sid, patch) {
    if (!sid) return slice;
    const prev = slice[sid] || EMPTY_PROOFS;
    const next = { ...prev, ...patch };
    if (shallowEqual(prev, next)) return slice;
    return lruPutObjectMap(slice, sid, next, PROOFS_SWARM_MAX, PROOFS_MAX_BYTES, estimateProofEntryBytes);
  }

  function extractSwarmId(payload) {
    return String(payload?.swarmId || payload?.swarm_id || '').trim();
  }

  function currentActiveIdFromState(state) {
    return state?.selection?.selectedSwarmId || state?.active?.swarm?.swarm_id || null;
  }

  function hydrateTargetSwarmId(raw, explicitKey, rootState) {
    if (raw[explicitKey]) return String(raw[explicitKey]);
    if (hasOwn(raw, 'selectedSwarmId')) return raw.selectedSwarmId ? String(raw.selectedSwarmId) : (raw.activeSwarm?.swarm_id || null);
    return raw.activeSwarm?.swarm_id || currentActiveIdFromState(rootState);
  }


  N._storeInternals = {
    USAGE_CACHE_MAX, USAGE_CACHE_MAX_BYTES, ACTIVE_CACHE_MAX, ACTIVE_CACHE_MAX_BYTES,
    CHILD_CACHE_MAX, CHILD_CACHE_MAX_BYTES,
    BOARD_SWARM_MAX, BOARD_MAX_BYTES,
    BLACKBOARD_SWARM_MAX, BLACKBOARD_MAX_BYTES,
    PROOFS_SWARM_MAX, PROOFS_MAX_BYTES,
    TREE_ROOT_MAX, TREE_ROOT_MAX_BYTES,
    BOARD_MAX_ENTRIES, BOARD_MAX_ENTRIES_HARD, BLACKBOARD_MAX_ENTRIES,
    WS_EVENTS_MAX, MAX_REENTRANT_PASSES,
    VALID_SUBTABS, VALID_BOARD_KINDS, VALID_BB_KINDS, VALID_SWITCHER_FILTERS,
    GRAPH_BG_TEXTURE_STORAGE_KEY,
    EMPTY_ARR, EMPTY_BOARD, EMPTY_BLACKBOARD, EMPTY_PROOFS, ZERO_SUBTAB_COUNTS,
    hasOwn, safeStorageSet, normalizeGraphScope, normalizeWsGraphLayout,
    normalizeModelIconPack, normalizeMeshPlacementPolicy, normalizeGraphOrientation,
    normalizeProgressStyle, normalizeGraphBgTheme, normalizeGraphBgTexture,
    normalizePlasmaBrightness, normalizeUIScale,
    shallowEqual, createSelector, swarmVersionKey, TYPES, actions, createInitialState,
    setApproxBytes, getApproxBytes, estimateObjectBytes, estimateCachedBytes,
    estimateSwarmBytes, estimateChildEntryBytes, estimateBoardEntryBytes,
    estimateBlackboardEntryBytes, estimateProofEntryBytes,
    estimateUsageEntryBytes, estimateTreeEntryBytes,
    applySwarmDelta, lruPutRecord, lruPutObjectMap,
    mergeBoardEntries, capBlackboardEntries, upsertBlackboardEntries, toggleArrayItem,
    setSwarmBoardEntry, setSwarmBlackboardEntry, setSwarmProofEntry,
    extractSwarmId, currentActiveIdFromState, hydrateTargetSwarmId,
  };
})(typeof window !== 'undefined' ? window : globalThis);
