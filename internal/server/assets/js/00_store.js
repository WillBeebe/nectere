(function (root) {
  'use strict';

  const N = (root.__nectere = root.__nectere || {});

  const USAGE_CACHE_MAX = 64;
  const ACTIVE_CACHE_MAX = 64;
  const BOARD_MAX_ENTRIES = 2000;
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
  const VALID_SWITCHER_FILTERS = new Set(['all', 'issues', 'done', 'archived']);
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

    SWARM_SELECTED: 'SWARM_SELECTED',
    CHAT_SWARM_RESOLVED: 'CHAT_SWARM_RESOLVED',
    AUTO_FOLLOW_CONV_SET: 'AUTO_FOLLOW_CONV_SET',
    ITEM_SELECTED: 'ITEM_SELECTED',
    DEEP_LINK_TASK_SET: 'DEEP_LINK_TASK_SET',
    DEEP_LINK_TASK_CONSUMED: 'DEEP_LINK_TASK_CONSUMED',

    SWARM_DETAIL_LOADED: 'SWARM_DETAIL_LOADED',
    ACTIVE_SWARM_CLEARED: 'ACTIVE_SWARM_CLEARED',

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
    LAST_BRANCH_EXPANDED_SET: 'LAST_BRANCH_EXPANDED_SET',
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

    swarmSelected: (swarmId, opts = {}) => ({ type: TYPES.SWARM_SELECTED, swarmId, ...opts }),
    chatSwarmResolved: (chatSwarmId, opts = {}) => ({ type: TYPES.CHAT_SWARM_RESOLVED, chatSwarmId, ...opts }),
    autoFollowConvSet: (autoFollowConv) => ({ type: TYPES.AUTO_FOLLOW_CONV_SET, autoFollowConv: Boolean(autoFollowConv) }),
    itemSelected: (selectedItem) => ({ type: TYPES.ITEM_SELECTED, selectedItem: selectedItem || null }),
    deepLinkTaskSet: (taskName) => ({ type: TYPES.DEEP_LINK_TASK_SET, taskName: String(taskName || '') }),
    deepLinkTaskConsumed: () => ({ type: TYPES.DEEP_LINK_TASK_CONSUMED }),

    swarmDetailLoaded: (swarm, readyTasks = [], opts = {}) => ({
      type: TYPES.SWARM_DETAIL_LOADED, swarm: swarm || null, readyTasks: Array.isArray(readyTasks) ? readyTasks : [], ...opts,
    }),
    activeSwarmCleared: () => ({ type: TYPES.ACTIVE_SWARM_CLEARED }),

    boardLoaded: (swarmId, entries, headSeq) => ({ type: TYPES.BOARD_LOADED, swarmId, entries, headSeq }),
    boardDeltaAppended: (swarmId, entries, headSeq) => ({ type: TYPES.BOARD_DELTA_APPENDED, swarmId, entries, headSeq }),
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
    lastBranchExpandedSet: (childId, expanded) => ({ type: TYPES.LAST_BRANCH_EXPANDED_SET, childId, expanded }),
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

  function lruPutRecord(byId, order, id, value, maxEntries) {
    if (!id) return { byId, order };
    const nextOrder = order.filter((k) => k !== id);
    nextOrder.push(id);
    const nextById = { ...byId, [id]: value };
    while (nextOrder.length > maxEntries) {
      const evicted = nextOrder.shift();
      if (evicted !== undefined) delete nextById[evicted];
    }
    return { byId: nextById, order: nextOrder };
  }

  function mergeBoardEntries(existing, incoming) {
    const bySeq = new Map();
    for (const e of (existing || [])) {
      if (e && typeof e === 'object') bySeq.set(Number(e.seq || 0), e);
    }
    for (const e of (incoming || [])) {
      if (e && typeof e === 'object') bySeq.set(Number(e.seq || 0), e);
    }
    const merged = Array.from(bySeq.values()).sort((a, b) => Number(a.seq || 0) - Number(b.seq || 0));
    return merged.length > BOARD_MAX_ENTRIES ? merged.slice(-BOARD_MAX_ENTRIES) : merged;
  }

  function upsertBlackboardEntries(existing, entry) {
    if (!entry || typeof entry !== 'object') return existing || [];
    const list = Array.isArray(existing) ? existing.slice() : [];
    const idx = list.findIndex((e) => e && ((entry.id && e.id === entry.id && (!entry.swarm_id || e.swarm_id === entry.swarm_id))
      || (entry.seq && e.seq === entry.seq && e.swarm_id === entry.swarm_id)));
    if (idx >= 0) list[idx] = entry;
    else list.push(entry);
    return list;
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
    return { ...slice, [sid]: next };
  }

  function setSwarmBlackboardEntry(slice, sid, patch) {
    if (!sid) return slice;
    const prev = slice[sid] || EMPTY_BLACKBOARD;
    const next = { ...prev, ...patch };
    if (shallowEqual(prev, next)) return slice;
    return { ...slice, [sid]: next };
  }

  function setSwarmProofEntry(slice, sid, patch) {
    if (!sid) return slice;
    const prev = slice[sid] || EMPTY_PROOFS;
    const next = { ...prev, ...patch };
    if (shallowEqual(prev, next)) return slice;
    return { ...slice, [sid]: next };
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

  // --- Slice Reducers ---

  function swarmsReducer(state, action) {
    switch (action.type) {
      case TYPES.SWARMS_LOADED: {
        const rawList = Array.isArray(action.swarms) ? action.swarms : [];
        const ids = [];
        const summaryById = {};
        const list = [];
        for (const item of rawList) {
          if (!item || !item.swarm_id) continue;
          const sid = String(item.swarm_id);
          const prevSum = state.summaryById[sid];
          const preserveTerminalCount = Boolean(
            prevSum && prevSum.blackboard_count > 0 &&
            (item.blackboard_count === undefined || ((item.status !== 'active' || item.archived) && item.blackboard_count === 0))
          );
          const merged = preserveTerminalCount
            ? { ...item, blackboard_count: prevSum.blackboard_count }
            : item;
          ids.push(sid);
          summaryById[sid] = merged;
          list.push(merged);
        }
        return {
          ...state,
          loaded: true,
          ids,
          summaryById,
          list,
          updatedAt: action.loadedAt || Date.now(),
        };
      }
      case TYPES.SWARM_SUMMARY_PATCHED: {
        const sid = extractSwarmId(action);
        if (!sid || !action.patch || typeof action.patch !== 'object') return state;
        const prevSum = state.summaryById[sid];
        if (!prevSum) return state;
        const nextSum = { ...prevSum, ...action.patch };
        if (shallowEqual(prevSum, nextSum)) return state;
        const summaryById = { ...state.summaryById, [sid]: nextSum };
        const list = state.list.map((s) => (s.swarm_id === sid ? nextSum : s));
        return { ...state, summaryById, list };
      }
      case TYPES.CHAT_SWARM_RESOLVED:
      case TYPES.SWARM_DETAIL_LOADED: {
        const sw = action.swarm;
        if (!sw || !sw.swarm_id) return state;
        const sid = sw.swarm_id;
        const prevSum = state.summaryById[sid];
        if (!prevSum) return state;
        const rawBbCount = action.blackboardCount ?? action.blackboard_count ?? sw.blackboard_count;
        const hasBbCount = rawBbCount !== undefined && rawBbCount !== null && Number.isFinite(Number(rawBbCount));
        const membersArr = (sw.members && typeof sw.members === 'object') ? Object.values(sw.members).filter(Boolean) : null;
        const nextSum = {
          ...prevSum,
          title: sw.title ?? prevSum.title,
          status: sw.status ?? prevSum.status,
          board_seq: sw.board_seq ?? prevSum.board_seq,
          member_count: membersArr ? membersArr.length : prevSum.member_count,
          ...(membersArr ? {
            active_members: membersArr.filter((m) => m.state !== 'killed').length,
            working_members: membersArr.filter((m) => m.state === 'working').length,
          } : {}),
          ...(hasBbCount ? { blackboard_count: Math.max(0, Number(rawBbCount)) } : {}),
        };
        if (shallowEqual(prevSum, nextSum)) return state;
        const summaryById = { ...state.summaryById, [sid]: nextSum };
        const list = state.list.map((s) => (s.swarm_id === sid ? nextSum : s));
        return { ...state, summaryById, list };
      }
      case TYPES.BLACKBOARD_SSE_EVENT: {
        const sid = extractSwarmId(action);
        const rawCount = action.blackboard_count ?? action.count ?? action.blackboardCount ?? action.total;
        if (!sid || rawCount === undefined || rawCount === null) return state;
        const count = Number(rawCount);
        if (!Number.isFinite(count)) return state;
        const prevSum = state.summaryById[sid];
        if (!prevSum || prevSum.blackboard_count === count) return state;
        const nextSum = { ...prevSum, blackboard_count: Math.max(0, count) };
        return {
          ...state,
          summaryById: { ...state.summaryById, [sid]: nextSum },
          list: state.list.map((s) => (s.swarm_id === sid ? nextSum : s)),
        };
      }
      case TYPES.CHILD_SWARM_CACHED: {
        const cid = String(action.childId || '').trim();
        if (!cid) return state;
        if (!action.entry) {
          if (!hasOwn(state.childById, cid)) return state;
          const nextChildById = { ...state.childById };
          delete nextChildById[cid];
          return { ...state, childById: nextChildById };
        }
        return { ...state, childById: { ...state.childById, [cid]: action.entry } };
      }
      case TYPES.HYDRATE_LEGACY_STATE: {
        const raw = action.raw || {};
        if (!Array.isArray(raw.swarms) && raw.swarmsLoaded === undefined && !(raw.childSwarmCache instanceof Map)) {
          return state;
        }
        const next = { ...state };
        if (raw.swarmsLoaded !== undefined) next.loaded = Boolean(raw.swarmsLoaded);
        if (Array.isArray(raw.swarms)) {
          const ids = [];
          const summaryById = {};
          const list = [];
          for (const item of raw.swarms) {
            if (!item || !item.swarm_id) continue;
            ids.push(item.swarm_id);
            summaryById[item.swarm_id] = item;
            list.push(item);
          }
          next.ids = ids;
          next.summaryById = summaryById;
          next.list = list;
        }
        if (raw.childSwarmCache instanceof Map) {
          next.childById = Object.fromEntries(raw.childSwarmCache.entries());
        }
        return next;
      }
      default:
        return state;
    }
  }

  function selectionReducer(state, action) {
    switch (action.type) {
      case TYPES.SWARM_SELECTED: {
        const nextId = action.swarmId === undefined ? state.selectedSwarmId : (action.swarmId ? String(action.swarmId) : null);
        const nextAuto = action.autoFollowConv !== undefined
          ? Boolean(action.autoFollowConv)
          : (action.preserveAutoFollow ? state.autoFollowConv : false);
        const nextTask = action.pendingDeepLinkTask !== undefined
          ? String(action.pendingDeepLinkTask)
          : (nextId !== state.selectedSwarmId ? '' : state.pendingDeepLinkTask);
        const nextItem = action.selectedItem !== undefined
          ? action.selectedItem
          : (action.preserveSelectedItem ? state.selectedItem : null);
        if (
          state.selectedSwarmId === nextId &&
          state.autoFollowConv === nextAuto &&
          state.pendingDeepLinkTask === nextTask &&
          shallowEqual(state.selectedItem, nextItem)
        ) {
          return state;
        }
        return {
          ...state,
          selectedSwarmId: nextId,
          autoFollowConv: nextAuto,
          pendingDeepLinkTask: nextTask,
          selectedItem: nextItem,
        };
      }
      case TYPES.CHAT_SWARM_RESOLVED: {
        const nextChatId = action.chatSwarmId ? String(action.chatSwarmId) : null;
        const shouldFollow = Boolean((action.follow || state.autoFollowConv) && nextChatId);
        const nextSelectedId = shouldFollow ? nextChatId : state.selectedSwarmId;
        if (state.chatSwarmId === nextChatId && state.selectedSwarmId === nextSelectedId) return state;
        return {
          ...state,
          chatSwarmId: nextChatId,
          selectedSwarmId: nextSelectedId,
        };
      }
      case TYPES.AUTO_FOLLOW_CONV_SET: {
        const val = Boolean(action.autoFollowConv);
        return state.autoFollowConv === val ? state : { ...state, autoFollowConv: val };
      }
      case TYPES.ITEM_SELECTED: {
        const item = action.selectedItem || null;
        return shallowEqual(state.selectedItem, item) ? state : { ...state, selectedItem: item };
      }
      case TYPES.DEEP_LINK_TASK_SET: {
        const taskName = String(action.taskName || '');
        return state.pendingDeepLinkTask === taskName ? state : { ...state, pendingDeepLinkTask: taskName };
      }
      case TYPES.DEEP_LINK_TASK_CONSUMED:
        return state.pendingDeepLinkTask === '' ? state : { ...state, pendingDeepLinkTask: '' };
      case TYPES.HYDRATE_LEGACY_STATE: {
        const raw = action.raw || {};
        const next = { ...state };
        if (hasOwn(raw, 'selectedSwarmId')) next.selectedSwarmId = raw.selectedSwarmId || null;
        if (hasOwn(raw, 'chatSwarmId')) next.chatSwarmId = raw.chatSwarmId || null;
        if (hasOwn(raw, 'autoFollowConv')) next.autoFollowConv = Boolean(raw.autoFollowConv);
        if (hasOwn(raw, 'pendingDeepLinkTask')) next.pendingDeepLinkTask = String(raw.pendingDeepLinkTask || '');
        if (hasOwn(raw, 'selectedSwarmItem')) next.selectedItem = raw.selectedSwarmItem || null;
        return shallowEqual(state, next) ? state : next;
      }
      default:
        return state;
    }
  }

  function activeReducer(state, action, rootState) {
    switch (action.type) {
      case TYPES.SWARM_SELECTED: {
        const sid = action.swarmId ? String(action.swarmId) : null;
        if (!sid) {
          if (!state.swarm && state.readyTasks.length === 0 && !state.effectiveStats && state.orphanHints.length === 0) return state;
          return { ...state, swarm: null, readyTasks: EMPTY_ARR, effectiveStats: null, orphanHints: EMPTY_ARR };
        }
        const cachedSwarm = state.byId[sid] || null;
        const cachedReady = state.readyById[sid] || EMPTY_ARR;
        const readySame = state.readyTasks === cachedReady || (state.readyTasks.length === 0 && cachedReady.length === 0);
        if (state.swarm === cachedSwarm && readySame) return state;
        return {
          ...state,
          swarm: cachedSwarm,
          readyTasks: cachedReady,
          effectiveStats: null,
          orphanHints: EMPTY_ARR,
        };
      }
      case TYPES.CHAT_SWARM_RESOLVED: {
        if (!action.swarm || !action.swarm.swarm_id) return state;
        const sid = action.swarm.swarm_id;
        const ready = Array.isArray(action.readyTasks) ? action.readyTasks : [];
        const { byId, order } = lruPutRecord(state.byId, state.order, sid, action.swarm, ACTIVE_CACHE_MAX);
        const readyById = { ...state.readyById, [sid]: ready };
        const shouldActivate = Boolean(action.follow || rootState?.selection?.autoFollowConv || !rootState?.selection?.selectedSwarmId || rootState?.selection?.selectedSwarmId === sid);
        return {
          ...state,
          byId,
          order,
          readyById,
          ...(shouldActivate ? { swarm: action.swarm, readyTasks: ready } : {}),
        };
      }
      case TYPES.SWARM_DETAIL_LOADED: {
        const sw = action.swarm || null;
        const ready = Array.isArray(action.readyTasks) ? action.readyTasks : [];
        if (!sw || !sw.swarm_id) {
          if (!state.swarm && !state.readyTasks.length) return state;
          return { ...state, swarm: null, readyTasks: [], effectiveStats: null, orphanHints: [] };
        }
        const sid = sw.swarm_id;
        const { byId, order } = lruPutRecord(state.byId, state.order, sid, sw, ACTIVE_CACHE_MAX);
        const readyById = { ...state.readyById, [sid]: ready };
        const selectedId = rootState?.selection?.selectedSwarmId;
        const shouldActivate = Boolean(action.activate || !selectedId || selectedId === sid);
        return {
          ...state,
          byId,
          order,
          readyById,
          ...(shouldActivate ? {
            swarm: sw,
            readyTasks: ready,
            effectiveStats: action.effectiveStats !== undefined ? action.effectiveStats : state.effectiveStats,
            orphanHints: Array.isArray(action.orphanHints) ? action.orphanHints : state.orphanHints,
          } : {}),
        };
      }
      case TYPES.ACTIVE_SWARM_CLEARED:
        return { ...state, swarm: null, readyTasks: [], effectiveStats: null, orphanHints: [] };
      case TYPES.HYDRATE_LEGACY_STATE: {
        const raw = action.raw || {};
        if (!hasOwn(raw, 'activeSwarm') && !hasOwn(raw, 'activeSwarmReady')) return state;
        const sw = hasOwn(raw, 'activeSwarm') ? (raw.activeSwarm || null) : state.swarm;
        const ready = hasOwn(raw, 'activeSwarmReady') && Array.isArray(raw.activeSwarmReady) ? raw.activeSwarmReady : state.readyTasks;
        let byId = state.byId;
        let order = state.order;
        let readyById = state.readyById;
        if (sw && sw.swarm_id) {
          ({ byId, order } = lruPutRecord(byId, order, sw.swarm_id, sw, ACTIVE_CACHE_MAX));
          readyById = { ...readyById, [sw.swarm_id]: ready };
        }
        return { ...state, swarm: sw, readyTasks: ready, byId, order, readyById };
      }
      default:
        return state;
    }
  }

  function boardBySwarmReducer(state, action, rootState) {
    switch (action.type) {
      case TYPES.BOARD_LOADED: {
        const sid = extractSwarmId(action) || currentActiveIdFromState(rootState);
        if (!sid) return state;
        const entries = mergeBoardEntries([], action.entries || []);
        const maxEntrySeq = entries.length ? Number(entries[entries.length - 1].seq || 0) : 0;
        const headSeq = Math.max(Number(action.headSeq || 0), maxEntrySeq);
        return setSwarmBoardEntry(state, sid, {
          entries,
          headSeq,
          loaded: true,
          loading: false,
          error: '',
        });
      }
      case TYPES.BOARD_DELTA_APPENDED: {
        const sid = extractSwarmId(action) || currentActiveIdFromState(rootState);
        if (!sid) return state;
        const prev = state[sid] || EMPTY_BOARD;
        const entries = mergeBoardEntries(prev.entries, action.entries || []);
        const maxEntrySeq = entries.length ? Number(entries[entries.length - 1].seq || 0) : 0;
        const headSeq = Math.max(Number(prev.headSeq || 0), Number(action.headSeq || 0), maxEntrySeq);
        return setSwarmBoardEntry(state, sid, {
          entries,
          headSeq,
          loaded: true,
          loading: false,
        });
      }
      case TYPES.BOARD_FILTER_CHANGED: {
        const sid = extractSwarmId(action) || currentActiveIdFromState(rootState);
        if (!sid) return state;
        const patch = {};
        if (action.kind !== undefined && VALID_BOARD_KINDS.has(action.kind)) patch.kind = action.kind;
        if (action.channel !== undefined) patch.channel = String(action.channel || '');
        if (action.thread !== undefined) patch.thread = String(action.thread || '');
        if (action.filterText !== undefined) patch.filterText = String(action.filterText || '');
        if (action.showAll !== undefined) patch.showAll = Boolean(action.showAll);
        if (action.autoScroll !== undefined) patch.autoScroll = Boolean(action.autoScroll);
        if (action.headSeq !== undefined) patch.headSeq = Math.max(0, Number(action.headSeq || 0));
        return setSwarmBoardEntry(state, sid, patch);
      }
      case TYPES.BOARD_CLEARED: {
        const sid = extractSwarmId(action);
        if (!sid || !hasOwn(state, sid)) return state;
        const next = { ...state };
        delete next[sid];
        return next;
      }
      case TYPES.HYDRATE_LEGACY_STATE: {
        const raw = action.raw || {};
        const sid = hydrateTargetSwarmId(raw, 'boardSwarmId', rootState);
        if (!sid) return state;
        const hasBoardData = hasOwn(raw, 'boardEntries') || hasOwn(raw, 'boardHeadSeq') || hasOwn(raw, 'boardChannel')
          || hasOwn(raw, 'boardThread') || hasOwn(raw, 'boardShowAll') || hasOwn(raw, 'boardAutoScroll');
        if (!hasBoardData) return state;
        const patch = {};
        if (Array.isArray(raw.boardEntries)) patch.entries = mergeBoardEntries([], raw.boardEntries);
        if (hasOwn(raw, 'boardHeadSeq')) patch.headSeq = Number(raw.boardHeadSeq || 0);
        if (hasOwn(raw, 'boardChannel')) patch.channel = String(raw.boardChannel || '');
        if (hasOwn(raw, 'boardThread')) patch.thread = String(raw.boardThread || '');
        if (hasOwn(raw, 'boardShowAll')) patch.showAll = Boolean(raw.boardShowAll);
        if (hasOwn(raw, 'boardAutoScroll')) patch.autoScroll = Boolean(raw.boardAutoScroll);
        if (hasOwn(raw, 'boardKind') && VALID_BOARD_KINDS.has(raw.boardKind)) patch.kind = raw.boardKind;
        if (raw.boardSwarmId) patch.loaded = true;
        return setSwarmBoardEntry(state, sid, patch);
      }
      default:
        return state;
    }
  }

  function blackboardBySwarmReducer(state, action, rootState) {
    switch (action.type) {
      case TYPES.CHAT_SWARM_RESOLVED:
      case TYPES.SWARM_DETAIL_LOADED: {
        const sid = action.swarm?.swarm_id || extractSwarmId(action);
        const rawCount = action.blackboardCount ?? action.blackboard_count ?? action.swarm?.blackboard_count;
        if (!sid || rawCount === undefined || rawCount === null || !Number.isFinite(Number(rawCount))) return state;
        const prev = state[sid] || EMPTY_BLACKBOARD;
        const count = Math.max(0, Number(rawCount));
        if (prev.count === count) return state;
        return setSwarmBlackboardEntry(state, sid, { count });
      }
      case TYPES.BLACKBOARD_LOADING_SET: {
        const sid = extractSwarmId(action) || currentActiveIdFromState(rootState);
        if (!sid) return state;
        return setSwarmBlackboardEntry(state, sid, { loading: Boolean(action.loading) });
      }
      case TYPES.BLACKBOARD_LOADED: {
        const sid = extractSwarmId(action) || currentActiveIdFromState(rootState);
        if (!sid) return state;
        const entries = Array.isArray(action.entries) ? action.entries.slice() : [];
        const prev = state[sid] || EMPTY_BLACKBOARD;
        const isFiltered = Boolean(action.filtered);
        const rawCount = action.count !== undefined && action.count !== null ? Number(action.count) : null;
        const nextCount = rawCount !== null && Number.isFinite(rawCount)
          ? Math.max(0, rawCount)
          : (!isFiltered ? entries.length : prev.count);
        return setSwarmBlackboardEntry(state, sid, {
          entries,
          count: nextCount,
          loaded: true,
          loading: false,
          fetchKey: action.fetchKey !== undefined ? String(action.fetchKey || '') : prev.fetchKey,
          fetchAt: action.fetchAt !== undefined ? Number(action.fetchAt || 0) : Date.now(),
        });
      }
      case TYPES.BLACKBOARD_SSE_EVENT: {
        const sid = extractSwarmId(action) || currentActiveIdFromState(rootState);
        if (!sid) return state;
        const prev = state[sid] || EMPTY_BLACKBOARD;
        const rawCount = action.blackboard_count ?? action.count ?? action.blackboardCount ?? action.total;
        const patch = {};
        if (rawCount !== undefined && rawCount !== null && Number.isFinite(Number(rawCount))) {
          patch.count = Math.max(0, Number(rawCount));
        }
        if (prev.loaded && action.entry && typeof action.entry === 'object') {
          const nextEntries = upsertBlackboardEntries(prev.entries, action.entry);
          patch.entries = nextEntries;
          patch.loaded = true;
          if (patch.count === undefined) patch.count = nextEntries.length;
        }
        if (!Object.keys(patch).length) return state;
        return setSwarmBlackboardEntry(state, sid, patch);
      }
      case TYPES.BLACKBOARD_FILTER_CHANGED: {
        const sid = extractSwarmId(action) || currentActiveIdFromState(rootState);
        if (!sid) return state;
        const patch = {};
        if (action.kind !== undefined) {
          const k = String(action.kind || '');
          patch.kind = VALID_BB_KINDS.has(k) ? k : '';
        }
        if (action.includeAncestors !== undefined) {
          patch.includeAncestors = action.includeAncestors === null ? null : Boolean(action.includeAncestors);
        }
        if (action.filterText !== undefined) patch.filterText = String(action.filterText || '');
        if (action.fetchKey !== undefined) patch.fetchKey = String(action.fetchKey || '');
        if (action.fetchAt !== undefined) patch.fetchAt = Number(action.fetchAt || 0);
        return setSwarmBlackboardEntry(state, sid, patch);
      }
      case TYPES.BLACKBOARD_ENTRY_TOGGLED: {
        const sid = extractSwarmId(action) || currentActiveIdFromState(rootState);
        const key = String(action.key || '');
        if (!sid || !key) return state;
        const prev = state[sid] || EMPTY_BLACKBOARD;
        const expandedIds = toggleArrayItem(prev.expandedIds, key, action.open);
        if (expandedIds === prev.expandedIds) return state;
        return setSwarmBlackboardEntry(state, sid, { expandedIds });
      }
      case TYPES.BLACKBOARD_EXPANDED_SET: {
        const sid = extractSwarmId(action) || currentActiveIdFromState(rootState);
        if (!sid) return state;
        const expandedIds = Array.isArray(action.expandedIds) ? Array.from(new Set(action.expandedIds.map(String))) : [];
        return setSwarmBlackboardEntry(state, sid, { expandedIds });
      }
      case TYPES.HYDRATE_LEGACY_STATE: {
        const raw = action.raw || {};
        const sid = hydrateTargetSwarmId(raw, 'bbSwarmId', rootState);
        if (!sid) return state;
        const hasBb = hasOwn(raw, 'bbEntries') || hasOwn(raw, 'bbKind') || hasOwn(raw, 'bbIncludeAncestors')
          || hasOwn(raw, 'bbLoading') || hasOwn(raw, 'bbFetchKey') || hasOwn(raw, 'bbFetchAt')
          || raw.expandedBlackboard instanceof Set;
        if (!hasBb) return state;
        const patch = {};
        if (Array.isArray(raw.bbEntries)) {
          patch.entries = raw.bbEntries.slice();
          patch.count = raw.bbEntries.length;
          if (raw.bbSwarmId) patch.loaded = true;
        }
        if (hasOwn(raw, 'bbKind')) patch.kind = String(raw.bbKind || '');
        if (hasOwn(raw, 'bbIncludeAncestors')) patch.includeAncestors = raw.bbIncludeAncestors;
        if (hasOwn(raw, 'bbLoading')) patch.loading = Boolean(raw.bbLoading);
        if (hasOwn(raw, 'bbFetchKey')) patch.fetchKey = String(raw.bbFetchKey || '');
        if (hasOwn(raw, 'bbFetchAt')) patch.fetchAt = Number(raw.bbFetchAt || 0);
        if (raw.expandedBlackboard instanceof Set) patch.expandedIds = Array.from(raw.expandedBlackboard);
        return setSwarmBlackboardEntry(state, sid, patch);
      }
      default:
        return state;
    }
  }

  function usageBySwarmReducer(state, action, rootState) {
    const maxEntries = state.maxEntries || USAGE_CACHE_MAX;
    switch (action.type) {
      case TYPES.USAGE_LOADED: {
        const sid = extractSwarmId(action) || currentActiveIdFromState(rootState);
        if (!sid || !action.data) return state;
        const entry = {
          key: String(action.key || `${sid}:active:tree`),
          watermark: String(action.watermark || ''),
          data: action.data,
          at: Number(action.at || Date.now()),
        };
        const { byId, order } = lruPutRecord(state.byId, state.order, sid, entry, maxEntries);
        return { ...state, byId, order };
      }
      case TYPES.USAGE_CACHE_SET: {
        const sid = extractSwarmId(action);
        if (!sid || !action.entry) return state;
        const raw = action.entry;
        const entry = (raw && typeof raw === 'object' && hasOwn(raw, 'data'))
          ? raw
          : { key: `${sid}:active:tree`, watermark: '', data: raw, at: Date.now() };
        const prev = state.byId[sid];
        if (prev && state.order[state.order.length - 1] === sid && shallowEqual(prev, entry)) return state;
        const { byId, order } = lruPutRecord(state.byId, state.order, sid, entry, maxEntries);
        return { ...state, byId, order };
      }
      case TYPES.USAGE_CACHE_TOUCH: {
        const sid = extractSwarmId(action);
        if (!sid || !hasOwn(state.byId, sid)) return state;
        if (state.order[state.order.length - 1] === sid) return state;
        const nextOrder = state.order.filter((k) => k !== sid);
        nextOrder.push(sid);
        return { ...state, order: nextOrder };
      }
      case TYPES.USAGE_CACHE_DELETE: {
        const sid = extractSwarmId(action);
        if (!sid || !hasOwn(state.byId, sid)) return state;
        const nextById = { ...state.byId };
        delete nextById[sid];
        return { ...state, byId: nextById, order: state.order.filter((k) => k !== sid) };
      }
      case TYPES.USAGE_CACHE_CLEAR: {
        if (!state.order.length && !Object.keys(state.byId).length) return state;
        return { ...state, byId: {}, order: [] };
      }
      case TYPES.USAGE_UNSCOPED_SET:
        return Object.is(state.unscoped, action.data) ? state : { ...state, unscoped: action.data || null };
      case TYPES.HYDRATE_LEGACY_STATE: {
        const raw = action.raw || {};
        let byId = state.byId;
        let order = state.order;
        let unscoped = state.unscoped;
        let changed = false;
        if (raw.swarmUsageCache instanceof Map) {
          byId = {};
          order = [];
          for (const [k, v] of raw.swarmUsageCache.entries()) {
            ({ byId, order } = lruPutRecord(byId, order, String(k), v, maxEntries));
          }
          changed = true;
        }
        if (hasOwn(raw, 'swarmUsage')) {
          const sid = hydrateTargetSwarmId(raw, 'swarmUsageSwarmId', rootState);
          if (sid && raw.swarmUsage) {
            ({ byId, order } = lruPutRecord(byId, order, String(sid), {
              key: `${sid}:active:tree`, watermark: '', data: raw.swarmUsage, at: Date.now(),
            }, maxEntries));
          } else {
            unscoped = raw.swarmUsage || null;
          }
          changed = true;
        }
        return changed ? { ...state, byId, order, unscoped } : state;
      }
      default:
        return state;
    }
  }

  function proofsBySwarmReducer(state, action, rootState) {
    switch (action.type) {
      case TYPES.PROOFS_LOADING_SET: {
        const sid = extractSwarmId(action) || currentActiveIdFromState(rootState);
        if (!sid) return state;
        return setSwarmProofEntry(state, sid, { loading: Boolean(action.loading) });
      }
      case TYPES.PROOFS_LOADED: {
        const sid = extractSwarmId(action) || currentActiveIdFromState(rootState);
        if (!sid) return state;
        const prev = state[sid] || EMPTY_PROOFS;
        return setSwarmProofEntry(state, sid, {
          report: action.report !== undefined ? action.report : prev.report,
          hasRaw: action.hasRaw !== undefined ? Boolean(action.hasRaw) : prev.hasRaw,
          loading: false,
          error: action.error !== undefined ? String(action.error || '') : '',
        });
      }
      case TYPES.PROOFS_CLEARED: {
        const sid = extractSwarmId(action);
        if (!sid || !hasOwn(state, sid)) return state;
        const next = { ...state };
        delete next[sid];
        return next;
      }
      case TYPES.PROOF_EXPANDED_TOGGLED: {
        const sid = extractSwarmId(action) || currentActiveIdFromState(rootState);
        if (!sid || !Number.isFinite(action.idx)) return state;
        const prev = state[sid] || EMPTY_PROOFS;
        const expandedIndices = toggleArrayItem(prev.expandedIndices, action.idx, action.open);
        if (expandedIndices === prev.expandedIndices) return state;
        return setSwarmProofEntry(state, sid, { expandedIndices });
      }
      case TYPES.PROOF_EXPANDED_SET: {
        const sid = extractSwarmId(action) || currentActiveIdFromState(rootState);
        if (!sid) return state;
        const expandedIndices = Array.isArray(action.expandedIndices)
          ? Array.from(new Set(action.expandedIndices.map(Number).filter(Number.isFinite)))
          : [];
        return setSwarmProofEntry(state, sid, { expandedIndices });
      }
      case TYPES.HYDRATE_LEGACY_STATE: {
        const raw = action.raw || {};
        const sid = hydrateTargetSwarmId(raw, 'proofSwarmId', rootState);
        if (!sid) return state;
        const hasProof = hasOwn(raw, 'proofReport') || hasOwn(raw, 'proofHasRaw') || hasOwn(raw, 'proofLoading')
          || raw.expandedProofs instanceof Set;
        if (!hasProof) return state;
        const patch = {};
        if (hasOwn(raw, 'proofReport')) patch.report = raw.proofReport || null;
        if (hasOwn(raw, 'proofHasRaw')) patch.hasRaw = Boolean(raw.proofHasRaw);
        if (hasOwn(raw, 'proofLoading')) patch.loading = Boolean(raw.proofLoading);
        if (raw.expandedProofs instanceof Set) patch.expandedIndices = Array.from(raw.expandedProofs);
        return setSwarmProofEntry(state, sid, patch);
      }
      default:
        return state;
    }
  }

  function treeByRootReducer(state, action) {
    switch (action.type) {
      case TYPES.TREE_LOADED: {
        const rootId = String(action.rootId || action.tree?.summary?.swarm_id || '').trim();
        if (!rootId) return state;
        const nextEntry = {
          tree: action.tree || null,
          key: String(action.key || ''),
          fetchedAt: Number(action.fetchedAt || Date.now()),
        };
        if (shallowEqual(state[rootId], nextEntry)) return state;
        return { ...state, [rootId]: nextEntry };
      }
      case TYPES.TREE_CLEARED: {
        const rootId = String(action.rootId || '').trim();
        if (!rootId) return Object.keys(state).length ? {} : state;
        if (!hasOwn(state, rootId)) return state;
        const next = { ...state };
        delete next[rootId];
        return next;
      }
      case TYPES.HYDRATE_LEGACY_STATE: {
        const raw = action.raw || {};
        if (!raw.swarmTree) return state;
        const rootId = String(raw.swarmTree.summary?.swarm_id || raw.activeSwarm?.lineage?.root_swarm_id || raw.activeSwarm?.swarm_id || '').trim();
        if (!rootId) return state;
        return {
          ...state,
          [rootId]: {
            tree: raw.swarmTree,
            key: String(raw.swarmTreeKey || ''),
            fetchedAt: Number(raw.swarmTreeAt || 0),
          },
        };
      }
      default:
        return state;
    }
  }

  function workspaceReducer(state, action) {
    switch (action.type) {
      case TYPES.SWARM_SELECTED: {
        if (!state.peersOpen && state.peersAt === 0 && !state.activeReport) return state;
        return { ...state, peersOpen: false, peersAt: 0, activeReport: null };
      }
      case TYPES.WORKSPACE_URIS_SET: {
        const uris = Array.isArray(action.uris) ? action.uris.slice() : [];
        return shallowEqual(state.uris, uris) ? state : { ...state, uris };
      }
      case TYPES.WORKSPACES_LOADED: {
        const workspaces = Array.isArray(action.workspaces) ? action.workspaces.slice() : [];
        return {
          ...state,
          workspaces,
          peersAt: Number(action.peersAt || Date.now()),
          ...(action.activeReport !== undefined ? { activeReport: action.activeReport || null } : {}),
        };
      }
      case TYPES.WORKSPACE_ACTIVE_REPORT_SET:
        return Object.is(state.activeReport, action.activeReport) ? state : { ...state, activeReport: action.activeReport || null };
      case TYPES.WORKSPACE_PEERS_OPEN_SET: {
        const open = Boolean(action.open);
        return state.peersOpen === open ? state : { ...state, peersOpen: open };
      }
      case TYPES.WORKSPACE_EVENTS_LOADED: {
        const wsKey = String(action.wsKey || '');
        if (!wsKey) return state;
        const replace = Boolean(action.replace || state.eventsWsKey !== wsKey);
        const baseEvents = replace ? [] : state.events;
        const seen = new Set(baseEvents.map((e) => e?.seq));
        const nextEvents = baseEvents.slice();
        for (const ev of (action.events || [])) {
          if (ev && !seen.has(ev.seq)) {
            seen.add(ev.seq);
            nextEvents.push(ev);
          }
        }
        const capped = nextEvents.length > WS_EVENTS_MAX ? nextEvents.slice(-WS_EVENTS_MAX) : nextEvents;
        const headSeq = Math.max(replace ? 0 : state.eventsHeadSeq, Number(action.headSeq || 0));
        return {
          ...state,
          eventsWsKey: wsKey,
          events: capped,
          eventsHeadSeq: headSeq,
          eventsLoaded: true,
        };
      }
      case TYPES.WORKSPACE_GRAPH_LOADING: {
        const loading = action.loading === undefined ? true : Boolean(action.loading);
        const wsKey = hasOwn(action, 'wsKey') && action.wsKey ? String(action.wsKey) : state.graphWsKey;
        const nextError = loading ? '' : state.graphError;
        if (state.graphLoading === loading && state.graphWsKey === wsKey && state.graphError === nextError) return state;
        return { ...state, graphLoading: loading, graphWsKey: wsKey, graphError: nextError };
      }
      case TYPES.WORKSPACE_GRAPH_LOADED: {
        const graph = (action.graph && typeof action.graph === 'object') ? action.graph : null;
        const wsKey = String(action.wsKey || graph?.ws_key || state.graphWsKey || '');
        const graphAt = Number(action.graphAt || action.at || Date.now());
        return {
          ...state,
          graph,
          graphWsKey: wsKey,
          graphAt,
          graphLoading: false,
          graphError: '',
        };
      }
      case TYPES.WORKSPACE_GRAPH_FAILED: {
        const wsKey = hasOwn(action, 'wsKey') && action.wsKey !== undefined ? String(action.wsKey || '') : state.graphWsKey;
        const err = String(action.error || 'Failed to load workspace graph');
        return {
          ...state,
          graphWsKey: wsKey,
          graphLoading: false,
          graphError: err,
        };
      }
      case TYPES.HYDRATE_LEGACY_STATE: {
        const raw = action.raw || {};
        const next = { ...state };
        if (Array.isArray(raw.workspaceUris)) next.uris = raw.workspaceUris.slice();
        if (Array.isArray(raw.wsWorkspaces)) next.workspaces = raw.wsWorkspaces.slice();
        if (hasOwn(raw, 'wsActiveReport')) next.activeReport = raw.wsActiveReport || null;
        if (hasOwn(raw, 'wsPeersOpen')) next.peersOpen = Boolean(raw.wsPeersOpen);
        if (hasOwn(raw, 'wsPeersAt')) next.peersAt = Number(raw.wsPeersAt || 0);
        if (Array.isArray(raw.wsEvents)) next.events = raw.wsEvents.slice();
        if (hasOwn(raw, 'wsEventsWsKey')) next.eventsWsKey = String(raw.wsEventsWsKey || '');
        if (hasOwn(raw, 'wsEventsHeadSeq')) next.eventsHeadSeq = Number(raw.wsEventsHeadSeq || 0);
        if (hasOwn(raw, 'wsEventsLoaded')) next.eventsLoaded = Boolean(raw.wsEventsLoaded);
        if (hasOwn(raw, 'wsGraph')) next.graph = (raw.wsGraph && typeof raw.wsGraph === 'object') ? raw.wsGraph : null;
        if (hasOwn(raw, 'wsGraphWsKey')) next.graphWsKey = String(raw.wsGraphWsKey || '');
        if (hasOwn(raw, 'wsGraphAt')) next.graphAt = Number(raw.wsGraphAt || 0);
        if (hasOwn(raw, 'wsGraphLoading')) next.graphLoading = Boolean(raw.wsGraphLoading);
        if (hasOwn(raw, 'wsGraphError')) next.graphError = String(raw.wsGraphError || '');
        return shallowEqual(state, next) ? state : next;
      }
      default:
        return state;
    }
  }

  function meshReducer(state, action) {
    switch (action.type) {
      case TYPES.MESH_LOADED: {
        const next = {
          snap: action.snap || null,
          error: String(action.error || ''),
          updatedAt: Number(action.updatedAt || Date.now()),
        };
        return shallowEqual(state, next) ? state : next;
      }
      case TYPES.MESH_ERROR: {
        const next = {
          snap: action.snap !== undefined ? (action.snap || null) : state.snap,
          error: String(action.error || ''),
          updatedAt: action.updatedAt !== undefined ? Number(action.updatedAt) : Date.now(),
        };
        return shallowEqual(state, next) ? state : next;
      }
      case TYPES.HYDRATE_LEGACY_STATE: {
        const raw = action.raw || {};
        const next = { ...state };
        if (hasOwn(raw, 'federationMesh')) next.snap = raw.federationMesh || null;
        if (hasOwn(raw, 'federationError')) next.error = String(raw.federationError || '');
        if (hasOwn(raw, 'federationUpdatedAt')) next.updatedAt = Number(raw.federationUpdatedAt || 0);
        return shallowEqual(state, next) ? state : next;
      }
      default:
        return state;
    }
  }

  function healthReducer(state, action) {
    switch (action.type) {
      case TYPES.HEALTH_LOADED:
        return Object.is(state.data, action.data) ? state : { ...state, data: action.data || null };
      case TYPES.MODELS_LOADED: {
        const models = Array.isArray(action.models) ? action.models.slice() : [];
        return shallowEqual(state.models, models) ? state : { ...state, models };
      }
      case TYPES.STREAM_MODE_SET: {
        const mode = String(action.streamMode || 'polling');
        return state.streamMode === mode ? state : { ...state, streamMode: mode };
      }
      case TYPES.SYNC_SUCCEEDED: {
        const ts = Number(action.lastSyncAt || Date.now());
        if (state.lastSyncAt === ts && state.consecutiveErrors === 0 && state.outageMessage === '') return state;
        return { ...state, lastSyncAt: ts, consecutiveErrors: 0, outageMessage: '' };
      }
      case TYPES.SYNC_FAILED: {
        const nextErrs = state.consecutiveErrors + 1;
        const msg = action.errorMsg ? String(action.errorMsg) : state.outageMessage;
        return { ...state, consecutiveErrors: nextErrs, outageMessage: msg };
      }
      case TYPES.AUTH_EXPIRED_SET: {
        const expired = Boolean(action.authExpired);
        return state.authExpired === expired ? state : { ...state, authExpired: expired };
      }
      case TYPES.OUTAGE_SET: {
        const msg = String(action.outageMessage || '');
        return state.outageMessage === msg ? state : { ...state, outageMessage: msg };
      }
      case TYPES.HYDRATE_LEGACY_STATE: {
        const raw = action.raw || {};
        const next = { ...state };
        if (hasOwn(raw, 'health')) next.data = raw.health || null;
        if (Array.isArray(raw.models)) next.models = raw.models.slice();
        if (hasOwn(raw, 'streamMode')) next.streamMode = String(raw.streamMode || 'polling');
        if (hasOwn(raw, 'lastSyncAt')) next.lastSyncAt = Number(raw.lastSyncAt || 0);
        if (hasOwn(raw, 'consecutiveErrors')) next.consecutiveErrors = Number(raw.consecutiveErrors || 0);
        return shallowEqual(state, next) ? state : next;
      }
      default:
        return state;
    }
  }

  function applyPrefsPatch(state, payload, fromServer) {
    if (!payload || typeof payload !== 'object') return state;
    if (fromServer && payload.expectedEpoch !== undefined && Number(payload.expectedEpoch) !== state.epoch) {
      return state;
    }
    const rawPack = payload.modelIconPack ?? payload.model_icon_pack;
    const rawPolicy = payload.meshPlacementPolicy ?? payload.mesh_placement_policy;
    const rawOrient = payload.graphOrientation ?? payload.graph_orientation;
    const rawProg = payload.progressStyle ?? payload.progress_style;
    const rawBg = payload.graphBgTheme ?? payload.graph_bg_theme;
    const rawTexture = payload.graphBgTexture ?? payload.graph_bg_texture;
    const rawBrightness = payload.plasmaBrightness ?? payload.plasma_brightness;
    const rawUiScale = payload.uiScale ?? payload.ui_scale;

    const nextPack = rawPack !== undefined ? normalizeModelIconPack(rawPack) : state.modelIconPack;
    let nextPolicy = state.meshPlacementPolicy;
    if (rawPolicy !== undefined) {
      const cleanRaw = String(rawPolicy ?? '').trim().toLowerCase();
      if (cleanRaw === '') nextPolicy = '';
      else {
        const norm = normalizeMeshPlacementPolicy(cleanRaw);
        if (norm) nextPolicy = norm;
      }
    }
    const nextOrient = rawOrient !== undefined ? normalizeGraphOrientation(rawOrient) : state.graphOrientation;
    const nextProg = rawProg !== undefined ? normalizeProgressStyle(rawProg) : state.progressStyle;
    const nextBg = rawBg !== undefined ? normalizeGraphBgTheme(rawBg) : state.graphBgTheme;
    const nextTexture = rawTexture !== undefined ? normalizeGraphBgTexture(rawTexture) : state.graphBgTexture;
    const nextBrightness = rawBrightness !== undefined ? normalizePlasmaBrightness(rawBrightness) : state.plasmaBrightness;
    const nextUiScale = rawUiScale !== undefined ? normalizeUIScale(rawUiScale) : state.uiScale;

    const isSeed = Boolean(payload.fromCache);
    if (rawTexture !== undefined && !isSeed && payload.persist !== false && (nextTexture !== state.graphBgTexture || !fromServer)) {
      safeStorageSet(GRAPH_BG_TEXTURE_STORAGE_KEY, nextTexture);
    }
    const nextEpoch = (!fromServer && !isSeed) ? state.epoch + 1 : state.epoch;
    const nextMeshEpoch = (!fromServer && !isSeed && rawPolicy !== undefined) ? state.meshEpoch + 1 : state.meshEpoch;
    const nextBrightnessEpoch = (!fromServer && !isSeed && rawBrightness !== undefined) ? state.brightnessEpoch + 1 : state.brightnessEpoch;
    const nextBgEpoch = (!fromServer && !isSeed && (rawBg !== undefined || rawTexture !== undefined)) ? state.bgEpoch + 1 : state.bgEpoch;
    const nextLoaded = fromServer ? true : state.loaded;

    if (
      nextPack === state.modelIconPack &&
      nextPolicy === state.meshPlacementPolicy &&
      nextOrient === state.graphOrientation &&
      nextProg === state.progressStyle &&
      nextBg === state.graphBgTheme &&
      nextTexture === state.graphBgTexture &&
      nextBrightness === state.plasmaBrightness &&
      nextUiScale === state.uiScale &&
      nextEpoch === state.epoch &&
      nextMeshEpoch === state.meshEpoch &&
      nextBrightnessEpoch === state.brightnessEpoch &&
      nextBgEpoch === state.bgEpoch &&
      nextLoaded === state.loaded
    ) {
      return state;
    }
    return {
      modelIconPack: nextPack,
      meshPlacementPolicy: nextPolicy,
      graphOrientation: nextOrient,
      progressStyle: nextProg,
      graphBgTheme: nextBg,
      graphBgTexture: nextTexture,
      plasmaBrightness: nextBrightness,
      uiScale: nextUiScale,
      epoch: nextEpoch,
      meshEpoch: nextMeshEpoch,
      brightnessEpoch: nextBrightnessEpoch,
      bgEpoch: nextBgEpoch,
      loaded: nextLoaded,
    };
  }

  function prefsReducer(state, action) {
    switch (action.type) {
      case TYPES.PREFS_LOADED:
      case TYPES.PREFS_SSE_EVENT:
        return applyPrefsPatch(state, action, true);
      case TYPES.PREFS_UPDATED:
        return applyPrefsPatch(state, action, Boolean(action.fromServer));
      case TYPES.HYDRATE_LEGACY_STATE: {
        const raw = action.raw || {};
        if (!raw.uiPrefs || typeof raw.uiPrefs !== 'object') return state;
        return applyPrefsPatch(state, raw.uiPrefs, true);
      }
      default:
        return state;
    }
  }

  function uiReducer(state, action) {
    switch (action.type) {
      case TYPES.SWARM_SELECTED: {
        if (action.swarmId === undefined) return state;
        const nextBoardTarget = action.swarmId ? String(action.swarmId) : null;
        if (
          state.swarmDetailsOpen === false &&
          state.goalExpanded === false &&
          Object.keys(state.subSwarmExpanded).length === 0 &&
          Object.keys(state.lastBranchExpanded).length === 0 &&
          state.foldedDoneExpanded.length === 0 &&
          state.boardTargetSwarmId === nextBoardTarget &&
          state.bbTargetSwarmId === null &&
          state.proofTargetSwarmId === null
        ) {
          return state;
        }
        return {
          ...state,
          swarmDetailsOpen: false,
          goalExpanded: false,
          subSwarmExpanded: {},
          lastBranchExpanded: {},
          foldedDoneExpanded: [],
          boardTargetSwarmId: nextBoardTarget,
          bbTargetSwarmId: null,
          proofTargetSwarmId: null,
        };
      }
      case TYPES.UI_SUBTAB_SET: {
        const sub = String(action.subtab || '').trim().toLowerCase();
        if (!VALID_SUBTABS.has(sub) || state.activeSubTab === sub) return state;
        return { ...state, activeSubTab: sub };
      }
      case TYPES.UI_UPDATED: {
        const p = action.patch || {};
        const next = { ...state };
        if (hasOwn(p, 'swarmDetailsOpen')) next.swarmDetailsOpen = Boolean(p.swarmDetailsOpen);
        if (hasOwn(p, 'goalExpanded')) next.goalExpanded = Boolean(p.goalExpanded);
        if (hasOwn(p, 'overviewMode')) next.overviewMode = p.overviewMode === 'list' ? 'list' : 'graph';
        if (hasOwn(p, 'overviewScope')) next.overviewScope = String(p.overviewScope || 'all');
        if (hasOwn(p, 'memberStateFilter')) next.memberStateFilter = p.memberStateFilter === 'working' ? 'working' : 'all';
        if (hasOwn(p, 'memberFilterText')) next.memberFilterText = String(p.memberFilterText || '');
        if (hasOwn(p, 'switcherFilter') && VALID_SWITCHER_FILTERS.has(p.switcherFilter)) next.switcherFilter = p.switcherFilter;
        if (hasOwn(p, 'boardKind') && VALID_BOARD_KINDS.has(p.boardKind)) next.boardKind = p.boardKind;
        if (hasOwn(p, 'boardFilterText')) next.boardFilterText = String(p.boardFilterText || '');
        if (hasOwn(p, 'boardTargetSwarmId')) next.boardTargetSwarmId = p.boardTargetSwarmId || null;
        if (hasOwn(p, 'bbTargetSwarmId')) next.bbTargetSwarmId = p.bbTargetSwarmId || null;
        if (hasOwn(p, 'proofTargetSwarmId')) next.proofTargetSwarmId = p.proofTargetSwarmId || null;
        if (hasOwn(p, 'graphScope')) next.graphScope = normalizeGraphScope(p.graphScope);
        if (hasOwn(p, 'wsGraphLayout')) next.wsGraphLayout = normalizeWsGraphLayout(p.wsGraphLayout);
        if (hasOwn(p, 'wsGraphFocus')) next.wsGraphFocus = String(p.wsGraphFocus || '').trim();
        return shallowEqual(state, next) ? state : next;
      }
      case TYPES.GRAPH_SCOPE_SET: {
        const scope = normalizeGraphScope(action.scope);
        return state.graphScope === scope ? state : { ...state, graphScope: scope };
      }
      case TYPES.WS_GRAPH_LAYOUT_SET: {
        const layout = normalizeWsGraphLayout(action.layout);
        return state.wsGraphLayout === layout ? state : { ...state, wsGraphLayout: layout };
      }
      case TYPES.WS_GRAPH_FOCUS_SET: {
        const focus = String(action.focus || '').trim();
        return state.wsGraphFocus === focus ? state : { ...state, wsGraphFocus: focus };
      }
      case TYPES.BOARD_FILTER_CHANGED: {
        if (action.kind === undefined || !VALID_BOARD_KINDS.has(action.kind) || state.boardKind === action.kind) {
          return state;
        }
        return { ...state, boardKind: action.kind };
      }
      case TYPES.ATTENTION_DRAFT_SET: {
        const id = String(action.eventId || '');
        if (!id) return state;
        if (Object.is(state.attentionDrafts[id], action.draft)) return state;
        return { ...state, attentionDrafts: { ...state.attentionDrafts, [id]: action.draft } };
      }
      case TYPES.ATTENTION_DRAFT_DELETED: {
        const id = String(action.eventId || '');
        if (!id || !hasOwn(state.attentionDrafts, id)) return state;
        const nextDrafts = { ...state.attentionDrafts };
        delete nextDrafts[id];
        return { ...state, attentionDrafts: nextDrafts };
      }
      case TYPES.ATTENTION_DRAFTS_SET:
        return { ...state, attentionDrafts: { ...(action.drafts || {}) } };
      case TYPES.ATTENTION_DRAFTS_PRUNED: {
        const activeIds = new Set(action.activeIds || []);
        const keys = Object.keys(state.attentionDrafts);
        if (!keys.some((k) => !activeIds.has(k))) return state;
        const nextDrafts = {};
        for (const k of keys) if (activeIds.has(k)) nextDrafts[k] = state.attentionDrafts[k];
        return { ...state, attentionDrafts: nextDrafts };
      }
      case TYPES.MEMBER_EXPANDED_TOGGLED: {
        const name = String(action.name || '');
        if (!name) return state;
        const next = toggleArrayItem(state.expandedMembers, name, action.open);
        return next === state.expandedMembers ? state : { ...state, expandedMembers: next };
      }
      case TYPES.MEMBER_EXPANDED_SET: {
        const next = Array.isArray(action.expandedMembers) ? Array.from(new Set(action.expandedMembers.map(String))) : [];
        return shallowEqual(state.expandedMembers, next) ? state : { ...state, expandedMembers: next };
      }
      case TYPES.TREE_NODE_COLLAPSED_TOGGLED: {
        const sid = String(action.swarmId || '');
        if (!sid) return state;
        const next = toggleArrayItem(state.collapsedTreeNodes, sid, action.collapsed);
        return next === state.collapsedTreeNodes ? state : { ...state, collapsedTreeNodes: next };
      }
      case TYPES.TREE_NODE_COLLAPSED_SET: {
        const next = Array.isArray(action.collapsedTreeNodes) ? Array.from(new Set(action.collapsedTreeNodes.map(String))) : [];
        return shallowEqual(state.collapsedTreeNodes, next) ? state : { ...state, collapsedTreeNodes: next };
      }
      case TYPES.SUBSWARM_EXPANDED_SET: {
        const cid = String(action.childId || '');
        if (!cid) return state;
        if (action.expanded === null || action.expanded === undefined) {
          if (!hasOwn(state.subSwarmExpanded, cid)) return state;
          const nextMap = { ...state.subSwarmExpanded };
          delete nextMap[cid];
          return { ...state, subSwarmExpanded: nextMap };
        }
        const val = Boolean(action.expanded);
        if (state.subSwarmExpanded[cid] === val) return state;
        return { ...state, subSwarmExpanded: { ...state.subSwarmExpanded, [cid]: val } };
      }
      case TYPES.LAST_BRANCH_EXPANDED_SET: {
        const cid = String(action.childId || '');
        if (!cid) return state;
        if (action.expanded === null || action.expanded === undefined) {
          if (!hasOwn(state.lastBranchExpanded, cid)) return state;
          const nextMap = { ...state.lastBranchExpanded };
          delete nextMap[cid];
          return { ...state, lastBranchExpanded: nextMap };
        }
        const val = Boolean(action.expanded);
        if (state.lastBranchExpanded[cid] === val) return state;
        return { ...state, lastBranchExpanded: { ...state.lastBranchExpanded, [cid]: val } };
      }
      case TYPES.FOLDED_DONE_TOGGLED: {
        const key = String(action.key || '');
        if (!key) return state;
        const next = toggleArrayItem(state.foldedDoneExpanded, key, action.expanded);
        return next === state.foldedDoneExpanded ? state : { ...state, foldedDoneExpanded: next };
      }
      case TYPES.FOLDED_DONE_SET: {
        const next = Array.isArray(action.foldedDoneExpanded) ? Array.from(new Set(action.foldedDoneExpanded.map(String))) : [];
        return shallowEqual(state.foldedDoneExpanded, next) ? state : { ...state, foldedDoneExpanded: next };
      }
      case TYPES.HYDRATE_LEGACY_STATE: {
        const raw = action.raw || {};
        const next = { ...state };
        if (hasOwn(raw, 'swarmDetailsOpen')) next.swarmDetailsOpen = Boolean(raw.swarmDetailsOpen);
        if (hasOwn(raw, 'goalExpanded')) next.goalExpanded = Boolean(raw.goalExpanded);
        if (hasOwn(raw, 'overviewMode')) next.overviewMode = raw.overviewMode === 'list' ? 'list' : 'graph';
        if (hasOwn(raw, 'overviewScope')) next.overviewScope = String(raw.overviewScope || 'all');
        if (hasOwn(raw, 'memberStateFilter')) next.memberStateFilter = raw.memberStateFilter === 'working' ? 'working' : 'all';
        if (hasOwn(raw, 'switcherFilter') && VALID_SWITCHER_FILTERS.has(raw.switcherFilter)) next.switcherFilter = raw.switcherFilter;
        if (hasOwn(raw, 'boardKind') && VALID_BOARD_KINDS.has(raw.boardKind)) next.boardKind = raw.boardKind;
        if (raw.attentionDrafts && typeof raw.attentionDrafts === 'object') next.attentionDrafts = { ...raw.attentionDrafts };
        if (raw.expandedMembers instanceof Set) next.expandedMembers = Array.from(raw.expandedMembers);
        if (raw.collapsedTreeNodes instanceof Set) next.collapsedTreeNodes = Array.from(raw.collapsedTreeNodes);
        if (raw.subSwarmExpanded instanceof Map) next.subSwarmExpanded = Object.fromEntries(raw.subSwarmExpanded.entries());
        if (raw.lastBranchExpanded instanceof Map) next.lastBranchExpanded = Object.fromEntries(raw.lastBranchExpanded.entries());
        if (raw.foldedDoneExpanded instanceof Set) next.foldedDoneExpanded = Array.from(raw.foldedDoneExpanded);
        if (hasOwn(raw, 'boardSwarmId')) next.boardTargetSwarmId = raw.boardSwarmId || null;
        if (hasOwn(raw, 'bbSwarmId')) next.bbTargetSwarmId = raw.bbSwarmId || null;
        if (hasOwn(raw, 'proofSwarmId')) next.proofTargetSwarmId = raw.proofSwarmId || null;
        if (hasOwn(raw, 'graphScope')) next.graphScope = normalizeGraphScope(raw.graphScope);
        if (hasOwn(raw, 'wsGraphLayout')) next.wsGraphLayout = normalizeWsGraphLayout(raw.wsGraphLayout);
        if (hasOwn(raw, 'wsGraphFocus')) next.wsGraphFocus = String(raw.wsGraphFocus || '').trim();
        return shallowEqual(state, next) ? state : next;
      }
      default:
        return state;
    }
  }

  function rootReducer(state, action) {
    if (!action || typeof action.type !== 'string') return state;
    const nextSwarms = swarmsReducer(state.swarms, action, state);
    const nextSelection = selectionReducer(state.selection, action, state);
    const nextActive = activeReducer(state.active, action, state);
    const nextBoardBySwarm = boardBySwarmReducer(state.boardBySwarm, action, state);
    const nextBlackboardBySwarm = blackboardBySwarmReducer(state.blackboardBySwarm, action, state);
    const nextUsageBySwarm = usageBySwarmReducer(state.usageBySwarm, action, state);
    const nextProofsBySwarm = proofsBySwarmReducer(state.proofsBySwarm, action, state);
    const nextTreeByRoot = treeByRootReducer(state.treeByRoot, action, state);
    const nextWorkspace = workspaceReducer(state.workspace, action, state);
    const nextMesh = meshReducer(state.mesh, action, state);
    const nextHealth = healthReducer(state.health, action, state);
    const nextPrefs = prefsReducer(state.prefs, action, state);
    const nextUi = uiReducer(state.ui, action, state);

    if (
      nextSwarms === state.swarms &&
      nextSelection === state.selection &&
      nextActive === state.active &&
      nextBoardBySwarm === state.boardBySwarm &&
      nextBlackboardBySwarm === state.blackboardBySwarm &&
      nextUsageBySwarm === state.usageBySwarm &&
      nextProofsBySwarm === state.proofsBySwarm &&
      nextTreeByRoot === state.treeByRoot &&
      nextWorkspace === state.workspace &&
      nextMesh === state.mesh &&
      nextHealth === state.health &&
      nextPrefs === state.prefs &&
      nextUi === state.ui
    ) {
      return state;
    }

    return {
      swarms: nextSwarms,
      selection: nextSelection,
      active: nextActive,
      boardBySwarm: nextBoardBySwarm,
      blackboardBySwarm: nextBlackboardBySwarm,
      usageBySwarm: nextUsageBySwarm,
      proofsBySwarm: nextProofsBySwarm,
      treeByRoot: nextTreeByRoot,
      workspace: nextWorkspace,
      mesh: nextMesh,
      health: nextHealth,
      prefs: nextPrefs,
      ui: nextUi,
    };
  }

  // --- Store Factory ---

  function createStore(initialStateOrOverrides, customReducer = rootReducer) {
    let currentState = (initialStateOrOverrides && typeof initialStateOrOverrides === 'object'
      && hasOwn(initialStateOrOverrides, 'swarms') && hasOwn(initialStateOrOverrides, 'selection'))
      ? initialStateOrOverrides
      : createInitialState(initialStateOrOverrides);
    const reducer = typeof customReducer === 'function' ? customReducer : rootReducer;
    const subscribers = new Set();
    let isReducing = false;
    let isNotifying = false;
    let needsNotify = false;

    function getState() {
      return currentState;
    }

    function flushNotifications() {
      if (isNotifying) {
        needsNotify = true;
        return;
      }
      isNotifying = true;
      try {
        let pass = 0;
        while (needsNotify) {
          needsNotify = false;
          pass += 1;
          if (pass > MAX_REENTRANT_PASSES) {
            throw new Error(`Infinite re-entrant dispatch loop detected (>${MAX_REENTRANT_PASSES} passes)`);
          }
          const snapState = currentState;
          const snapshot = Array.from(subscribers);
          for (let i = 0; i < snapshot.length; i += 1) {
            const sub = snapshot[i];
            if (!sub.active) continue;
            const nextVal = sub.selector(snapState);
            if (!sub.eq(sub.lastVal, nextVal)) {
              const prevVal = sub.lastVal;
              const prevSubState = sub.lastState;
              sub.lastVal = nextVal;
              sub.lastState = snapState;
              sub.listener(nextVal, prevVal, snapState, prevSubState);
            }
          }
        }
      } finally {
        needsNotify = false;
        isNotifying = false;
      }
    }

    function dispatch(action) {
      if (!action || typeof action.type !== 'string') {
        throw new TypeError('Store action must be an object with a string type');
      }
      if (isReducing) {
        throw new Error('Reducers may not dispatch actions');
      }
      let nextState;
      isReducing = true;
      try {
        nextState = reducer(currentState, action);
      } finally {
        isReducing = false;
      }
      if (nextState !== currentState) {
        currentState = nextState;
        needsNotify = true;
        flushNotifications();
      }
      return action;
    }

    function subscribe(selector, listener, eq) {
      let selFn = selector;
      let listFn = listener;
      let eqFn = eq;
      if (listFn === undefined && typeof selector === 'function') {
        selFn = (s) => s;
        listFn = selector;
        eqFn = Object.is;
      } else {
        if (typeof selFn !== 'function') throw new TypeError('subscribe selector must be a function');
        if (typeof listFn !== 'function') throw new TypeError('subscribe listener must be a function');
        eqFn = typeof eqFn === 'function' ? eqFn : shallowEqual;
      }
      const entry = {
        selector: selFn,
        listener: listFn,
        eq: eqFn,
        lastState: currentState,
        lastVal: selFn(currentState),
        active: true,
      };
      subscribers.add(entry);
      return function unsubscribe() {
        if (!entry.active) return;
        entry.active = false;
        subscribers.delete(entry);
      };
    }

    return { getState, dispatch, subscribe };
  }

  // --- Selectors ---

  const selectSwarmsSlice = (state) => state.swarms;
  const selectSwarmsList = (state) => state.swarms.list;
  const selectSwarmsLoaded = (state) => state.swarms.loaded;
  const selectSummaryById = (state) => state.swarms.summaryById;
  const selectSwarmSummary = (state, swarmId) => (swarmId ? (state.swarms.summaryById?.[swarmId] || null) : null);

  const selectSelection = (state) => state.selection;
  const selectSelectedSwarmId = (state) => state.selection.selectedSwarmId;
  const selectChatSwarmId = (state) => state.selection.chatSwarmId;
  const selectAutoFollowConv = (state) => state.selection.autoFollowConv;
  const selectSelectedItem = (state) => state.selection.selectedItem;
  const selectActiveSwarmId = (state) => state.selection.selectedSwarmId || state.active.swarm?.swarm_id || null;
  const selectIsDetached = (state) => Boolean(
    state.selection.chatSwarmId && state.selection.selectedSwarmId && state.selection.selectedSwarmId !== state.selection.chatSwarmId
  );

  const selectActiveSlice = (state) => state.active;
  const selectActiveSwarm = (state) => state.active.swarm;
  const selectActiveSwarmReady = (state) => state.active.readyTasks;

  const selectBoardForSwarm = (state, swarmId) => (swarmId && state.boardBySwarm?.[swarmId]) || EMPTY_BOARD;
  const selectActiveBoard = createSelector(
    [selectActiveSwarmId, (state) => state.boardBySwarm],
    (sid, boardBySwarm) => (sid && boardBySwarm?.[sid]) || EMPTY_BOARD
  );

  const selectBlackboardForSwarm = (state, swarmId) => (swarmId && state.blackboardBySwarm?.[swarmId]) || EMPTY_BLACKBOARD;
  const selectActiveBlackboard = createSelector(
    [selectActiveSwarmId, (state) => state.blackboardBySwarm],
    (sid, blackboardBySwarm) => (sid && blackboardBySwarm?.[sid]) || EMPTY_BLACKBOARD
  );

  const selectUsageEntry = (state, swarmId) => (swarmId && state.usageBySwarm?.byId?.[swarmId]) || null;
  const selectUsageForSwarm = (state, swarmId) => (swarmId && state.usageBySwarm?.byId?.[swarmId]?.data) || null;
  const selectActiveUsage = (state) => {
    const sid = selectActiveSwarmId(state);
    if (sid) return state.usageBySwarm?.byId?.[sid]?.data || null;
    return state.usageBySwarm?.unscoped || null;
  };

  const selectProofsForSwarm = (state, swarmId) => (swarmId && state.proofsBySwarm?.[swarmId]) || EMPTY_PROOFS;
  const selectActiveProofs = createSelector(
    [selectActiveSwarmId, (state) => state.proofsBySwarm],
    (sid, proofsBySwarm) => (sid && proofsBySwarm?.[sid]) || EMPTY_PROOFS
  );

  const selectRootSwarmId = (state, swarmId) => {
    const sid = swarmId || selectActiveSwarmId(state);
    if (!sid) return '';
    const act = state.active?.swarm;
    if (act && act.swarm_id === sid) {
      return act.lineage?.root_swarm_id || sid;
    }
    const cached = state.active?.byId?.[sid];
    if (cached) return cached.lineage?.root_swarm_id || sid;
    const summaryById = state.swarms?.summaryById || {};
    const seen = new Set();
    let cur = sid;
    while (cur && !seen.has(cur)) {
      seen.add(cur);
      const sum = summaryById[cur];
      if (!sum || !sum.parent_swarm_id) return cur;
      cur = sum.parent_swarm_id;
    }
    return sid;
  };

  const selectTreeForRoot = (state, rootId) => (rootId && state.treeByRoot?.[rootId]) || null;
  const selectActiveTree = (state) => {
    const rootId = selectRootSwarmId(state);
    return (rootId && state.treeByRoot?.[rootId]?.tree) || null;
  };

  const OMITTED_PROOF_TASK_STATUSES = new Set(['skipped', 'cancelled', 'superseded', 'bypassed']);

  function computeProofsCount(sw, summary, proofState) {
    const rep = proofState?.report;
    if (rep && typeof rep === 'object') {
      return Math.max(
        0,
        Number(rep.total_checked || 0),
        Array.isArray(rep.items) ? rep.items.length : 0
      );
    }
    if (sw && typeof sw === 'object') {
      let count = 0;
      const tasksMap = sw.tasks && typeof sw.tasks === 'object' ? sw.tasks : {};
      const taskKeys = Array.isArray(sw.task_order) && sw.task_order.length ? sw.task_order : Object.keys(tasksMap);
      for (const tn of taskKeys) {
        const t = tasksMap[tn];
        if (!t || typeof t !== 'object') continue;
        if (t.result != null) count += 1;
        const st = String(t.status || '').toLowerCase();
        if (t.lifecycle_receipt != null || OMITTED_PROOF_TASK_STATUSES.has(st)) count += 1;
        if (t.streaming_root_digest || t.artifacts?.streaming_report?.digest) count += 1;
      }
      const accordsMap = sw.accords && typeof sw.accords === 'object' ? sw.accords : {};
      const accordKeys = Array.isArray(sw.accord_order) && sw.accord_order.length ? sw.accord_order : Object.keys(accordsMap);
      for (const gid of accordKeys) {
        const ac = accordsMap[gid];
        if (ac && typeof ac === 'object' && ac.phase && String(ac.phase).toLowerCase() !== 'open') count += 1;
      }
      if (sw.nexum_goal_id && sw.nexum_plan_head) count += 1;
      return count;
    }
    if (summary && summary.proof_count !== null && summary.proof_count !== undefined && Number.isFinite(Number(summary.proof_count))) {
      return Math.max(0, Number(summary.proof_count));
    }
    return Math.max(0, Number(summary?.accepted_tasks || 0));
  }

  function computeSubtabCounts(sid, sw, summary, boardState, bbState, proofState) {
    if (!sid) return ZERO_SUBTAB_COUNTS;
    const board = Math.max(
      Number(sw?.board_seq || 0),
      Number(boardState?.headSeq || 0),
      Array.isArray(boardState?.entries) ? boardState.entries.length : 0,
      Number(summary?.board_seq || 0)
    );
    const members = (sw?.members && typeof sw.members === 'object')
      ? Object.keys(sw.members).length
      : Math.max(0, Number(summary?.member_count || 0));
    const proofs = computeProofsCount(sw, summary, proofState);

    let blackboard = 0;
    if (bbState && (bbState.loaded === true || (Array.isArray(bbState.entries) && bbState.entries.length > 0))) {
      blackboard = bbState.entries.length;
    } else if (bbState && bbState.count !== null && bbState.count !== undefined && Number.isFinite(Number(bbState.count))) {
      blackboard = Math.max(0, Number(bbState.count));
    } else if (summary && summary.blackboard_count !== null && summary.blackboard_count !== undefined && Number.isFinite(Number(summary.blackboard_count))) {
      blackboard = Math.max(0, Number(summary.blackboard_count));
    }
    return { board, members, proofs, blackboard };
  }

  const selectSubtabCountsMemo = createSelector(
    [
      selectActiveSwarmId,
      selectActiveSwarm,
      (state) => state.active?.byId,
      selectSummaryById,
      (state) => state.boardBySwarm,
      (state) => state.blackboardBySwarm,
      (state) => state.proofsBySwarm,
    ],
    (sid, activeSwarm, activeById, summaryById, boardBySwarm, blackboardBySwarm, proofsBySwarm) => {
      if (!sid) return ZERO_SUBTAB_COUNTS;
      const sw = (activeSwarm?.swarm_id === sid ? activeSwarm : activeById?.[sid]) || null;
      return computeSubtabCounts(
        sid,
        sw,
        summaryById?.[sid] || null,
        boardBySwarm?.[sid] || null,
        blackboardBySwarm?.[sid] || null,
        proofsBySwarm?.[sid] || null
      );
    }
  );

  function selectSubtabCounts(state, swarmId) {
    if (swarmId === undefined) return selectSubtabCountsMemo(state);
    const sid = swarmId ? String(swarmId) : null;
    if (!sid) return ZERO_SUBTAB_COUNTS;
    const sw = (state.active?.swarm?.swarm_id === sid ? state.active.swarm : state.active?.byId?.[sid]) || null;
    return computeSubtabCounts(
      sid,
      sw,
      state.swarms?.summaryById?.[sid] || null,
      state.boardBySwarm?.[sid] || null,
      state.blackboardBySwarm?.[sid] || null,
      state.proofsBySwarm?.[sid] || null
    );
  }

  const selectWorkspace = (state) => state.workspace;
  const selectWorkspaceUris = (state) => state.workspace.uris;
  const selectWorkspaceGraph = (state) => state.workspace.graph;
  const selectMesh = (state) => state.mesh;
  const selectHealth = (state) => state.health;
  const selectModels = (state) => state.health.models;
  const selectPrefs = (state) => state.prefs;
  const selectEffectiveMeshPlacementPolicy = (state) => state.prefs.meshPlacementPolicy || 'auto_resource';
  const selectGraphBgTexture = (state) => normalizeGraphBgTexture(state?.prefs?.graphBgTexture);
  const selectUI = (state) => state.ui;
  const selectGraphScope = (state) => state.ui.graphScope || 'swarm';
  const selectWsGraphLayout = (state) => state.ui.wsGraphLayout || 'portals';
  const selectWsGraphFocus = (state) => state.ui.wsGraphFocus || '';

  const selectPendingAttention = createSelector(
    [selectActiveSwarm],
    (sw) => (sw?.attention || []).filter((a) => Boolean(a && a.pending))
  );

  function collectTreeSwarmIds(node, out) {
    if (!node || typeof node !== 'object') return;
    if (node.summary?.swarm_id) out.add(String(node.summary.swarm_id));
    for (const ch of (node.children || [])) collectTreeSwarmIds(ch, out);
  }

  const selectSseStreamFilterParams = createSelector(
    [selectSelectedSwarmId, selectChatSwarmId, selectActiveSwarm, selectActiveTree, selectWorkspaceUris],
    (selectedSwarmId, chatSwarmId, sw, tree, workspaceUris) => {
      const idSet = new Set();
      [
        selectedSwarmId, chatSwarmId, sw?.swarm_id, sw?.lineage?.root_swarm_id, sw?.lineage?.parent_swarm_id,
        ...(sw?.lineage?.child_swarm_ids || []),
      ].forEach((v) => {
        const s = String(v || '').trim();
        if (s) idSet.add(s);
      });
      const rootId = sw?.lineage?.root_swarm_id || sw?.swarm_id || '';
      if (tree && (!rootId || tree.summary?.swarm_id === rootId)) collectTreeSwarmIds(tree, idSet);
      const swarmIds = Array.from(idSet).sort();
      const rawWs = sw?.workspace_uris?.[0] || workspaceUris?.[0] || '';
      return { swarmIds, rawWs, includeNew: true };
    }
  );

  const selectors = {
    createSelector,
    selectSwarmsSlice,
    selectSwarmsList,
    selectSwarmsLoaded,
    selectSummaryById,
    selectSwarmSummary,
    selectSelection,
    selectSelectedSwarmId,
    selectChatSwarmId,
    selectAutoFollowConv,
    selectSelectedItem,
    selectActiveSwarmId,
    selectIsDetached,
    selectActiveSlice,
    selectActiveSwarm,
    selectActiveSwarmReady,
    selectBoardForSwarm,
    selectActiveBoard,
    selectBlackboardForSwarm,
    selectActiveBlackboard,
    selectUsageEntry,
    selectUsageForSwarm,
    selectActiveUsage,
    selectProofsForSwarm,
    selectActiveProofs,
    selectRootSwarmId,
    selectTreeForRoot,
    selectActiveTree,
    selectSubtabCounts,
    selectWorkspace,
    selectWorkspaceUris,
    selectWorkspaceGraph,
    selectMesh,
    selectHealth,
    selectModels,
    selectPrefs,
    selectEffectiveMeshPlacementPolicy,
    selectGraphBgTexture,
    selectUI,
    selectGraphScope,
    selectWsGraphLayout,
    selectWsGraphFocus,
    selectPendingAttention,
    selectSseStreamFilterParams,
  };

  // --- Legacy N.state Facade ---

  class StoreBackedMap extends Map {
    constructor(ops) {
      super();
      this._ops = ops;
    }
    get size() {
      return Object.keys(this._ops.readObj() || {}).length;
    }
    has(k) {
      const obj = this._ops.readObj();
      return Boolean(obj && hasOwn(obj, String(k)));
    }
    get(k) {
      const obj = this._ops.readObj();
      const key = String(k);
      return obj && hasOwn(obj, key) ? obj[key] : undefined;
    }
    set(k, v) {
      this._ops.set(String(k), v);
      return this;
    }
    delete(k) {
      const key = String(k);
      if (!this.has(key)) return false;
      this._ops.del(key);
      return true;
    }
    clear() {
      this._ops.clear();
    }
    *keys() {
      const order = this._ops.readOrder ? this._ops.readOrder() : null;
      const obj = this._ops.readObj() || {};
      if (Array.isArray(order)) {
        for (const k of order) if (hasOwn(obj, k)) yield k;
      } else {
        for (const k of Object.keys(obj)) yield k;
      }
    }
    *values() {
      const obj = this._ops.readObj() || {};
      for (const k of this.keys()) yield obj[k];
    }
    *entries() {
      const obj = this._ops.readObj() || {};
      for (const k of this.keys()) yield [k, obj[k]];
    }
    [Symbol.iterator]() {
      return this.entries();
    }
    forEach(cb, thisArg) {
      for (const [k, v] of this.entries()) cb.call(thisArg, v, k, this);
    }
  }

  class StoreBackedSet extends Set {
    constructor(ops) {
      super();
      this._ops = ops;
    }
    get size() {
      return (this._ops.readArr() || []).length;
    }
    has(v) {
      return (this._ops.readArr() || []).includes(v);
    }
    add(v) {
      const cur = this._ops.readArr() || [];
      if (!cur.includes(v)) this._ops.writeArr([...cur, v]);
      return this;
    }
    delete(v) {
      const cur = this._ops.readArr() || [];
      const idx = cur.indexOf(v);
      if (idx < 0) return false;
      const next = cur.slice();
      next.splice(idx, 1);
      this._ops.writeArr(next);
      return true;
    }
    clear() {
      if ((this._ops.readArr() || []).length > 0) this._ops.writeArr([]);
    }
    *values() {
      for (const v of (this._ops.readArr() || [])) yield v;
    }
    keys() {
      return this.values();
    }
    *entries() {
      for (const v of (this._ops.readArr() || [])) yield [v, v];
    }
    [Symbol.iterator]() {
      return this.values();
    }
    forEach(cb, thisArg) {
      for (const v of (this._ops.readArr() || [])) cb.call(thisArg, v, v, this);
    }
  }

  function isStoreLike(x) {
    return Boolean(x && typeof x === 'object' && typeof x.getState === 'function' && typeof x.dispatch === 'function');
  }

  function createLegacyFacadeObject(storeInstance) {
    const facade = {
      lastSwarmRenderSig: '',
      lastMembersRenderSig: '',
      lastBoardRenderSig: '',
      lastBoardChanSig: '',
      lastBoardThreadSig: '',
      lastBlackboardRenderSig: '',
      lastProofsRenderSig: '',
      lastBlockerSig: '',
      boardRenderedKey: '',
      boardRenderedSeq: 0,
      boardDatalistSig: '',
      wsPeersRenderSig: '',
      wsPeersTargetSig: '',
    };

    const st = () => storeInstance.getState();
    const activeSid = () => selectActiveSwarmId(st());
    const boardSid = () => st().ui.boardTargetSwarmId || activeSid();
    const bbSid = () => st().ui.bbTargetSwarmId || activeSid();
    const proofSid = () => st().ui.proofTargetSwarmId || activeSid();

    const usageCacheProxy = new StoreBackedMap({
      readObj: () => st().usageBySwarm.byId,
      readOrder: () => st().usageBySwarm.order,
      set: (k, v) => storeInstance.dispatch(actions.usageCacheSet(k, v)),
      del: (k) => storeInstance.dispatch(actions.usageCacheDelete(k)),
      clear: () => storeInstance.dispatch(actions.usageCacheClear()),
    });
    const childSwarmCacheProxy = new StoreBackedMap({
      readObj: () => st().swarms.childById,
      set: (k, v) => storeInstance.dispatch(actions.childSwarmCached(k, v)),
      del: (k) => storeInstance.dispatch(actions.childSwarmCached(k, null)),
      clear: () => {
        for (const k of Object.keys(st().swarms.childById)) {
          storeInstance.dispatch(actions.childSwarmCached(k, null));
        }
      },
    });
    const subSwarmExpandedProxy = new StoreBackedMap({
      readObj: () => st().ui.subSwarmExpanded,
      set: (k, v) => storeInstance.dispatch(actions.subSwarmExpandedSet(k, Boolean(v))),
      del: (k) => storeInstance.dispatch(actions.subSwarmExpandedSet(k, null)),
      clear: () => {
        for (const k of Object.keys(st().ui.subSwarmExpanded)) {
          storeInstance.dispatch(actions.subSwarmExpandedSet(k, null));
        }
      },
    });
    const lastBranchExpandedProxy = new StoreBackedMap({
      readObj: () => st().ui.lastBranchExpanded,
      set: (k, v) => storeInstance.dispatch(actions.lastBranchExpandedSet(k, Boolean(v))),
      del: (k) => storeInstance.dispatch(actions.lastBranchExpandedSet(k, null)),
      clear: () => {
        for (const k of Object.keys(st().ui.lastBranchExpanded)) {
          storeInstance.dispatch(actions.lastBranchExpandedSet(k, null));
        }
      },
    });

    const expandedMembersProxy = new StoreBackedSet({
      readArr: () => st().ui.expandedMembers,
      writeArr: (arr) => storeInstance.dispatch(actions.memberExpandedSet(arr)),
    });
    const collapsedTreeNodesProxy = new StoreBackedSet({
      readArr: () => st().ui.collapsedTreeNodes,
      writeArr: (arr) => storeInstance.dispatch(actions.treeNodeCollapsedSet(arr)),
    });
    const foldedDoneExpandedProxy = new StoreBackedSet({
      readArr: () => st().ui.foldedDoneExpanded,
      writeArr: (arr) => storeInstance.dispatch(actions.foldedDoneSet(arr)),
    });
    const expandedProofsProxy = new StoreBackedSet({
      readArr: () => {
        const sid = proofSid();
        return sid ? (st().proofsBySwarm[sid]?.expandedIndices || EMPTY_ARR) : EMPTY_ARR;
      },
      writeArr: (arr) => {
        const sid = proofSid();
        if (sid) storeInstance.dispatch(actions.proofExpandedSet(sid, arr));
      },
    });
    const expandedBlackboardProxy = new StoreBackedSet({
      readArr: () => {
        const sid = bbSid();
        return sid ? (st().blackboardBySwarm[sid]?.expandedIds || EMPTY_ARR) : EMPTY_ARR;
      },
      writeArr: (arr) => {
        const sid = bbSid();
        if (sid) storeInstance.dispatch(actions.blackboardExpandedSet(sid, arr));
      },
    });

    const PREF_KEYS = ['modelIconPack', 'meshPlacementPolicy', 'graphOrientation', 'progressStyle', 'graphBgTheme', 'graphBgTexture', 'plasmaBrightness', 'uiScale'];
    const uiPrefsProxy = new Proxy({}, {
      get(_, prop) {
        if (typeof prop === 'symbol') return undefined;
        return st().prefs[prop];
      },
      set(_, prop, val) {
        if (typeof prop === 'string') {
          storeInstance.dispatch(actions.prefsUpdated({ [prop]: val }, { fromServer: true }));
        }
        return true;
      },
      has(_, prop) {
        return PREF_KEYS.includes(prop) || hasOwn(st().prefs, prop);
      },
      ownKeys() {
        return PREF_KEYS.slice();
      },
      getOwnPropertyDescriptor(_, prop) {
        if (!PREF_KEYS.includes(prop)) return undefined;
        return { enumerable: true, configurable: true, value: st().prefs[prop] };
      },
    });

    const attentionDraftsProxy = new Proxy({}, {
      get(_, prop) {
        if (typeof prop === 'symbol') return undefined;
        return st().ui.attentionDrafts[prop];
      },
      set(_, prop, val) {
        if (typeof prop === 'string') {
          storeInstance.dispatch(actions.attentionDraftSet(prop, val));
        }
        return true;
      },
      deleteProperty(_, prop) {
        if (typeof prop === 'string') {
          storeInstance.dispatch(actions.attentionDraftDeleted(prop));
        }
        return true;
      },
      has(_, prop) {
        return hasOwn(st().ui.attentionDrafts, prop);
      },
      ownKeys() {
        return Object.keys(st().ui.attentionDrafts);
      },
      getOwnPropertyDescriptor(_, prop) {
        const drafts = st().ui.attentionDrafts;
        if (!hasOwn(drafts, prop)) return undefined;
        return { enumerable: true, configurable: true, value: drafts[prop] };
      },
    });

    const def = (name, get, set) => Object.defineProperty(facade, name, {
      enumerable: true, configurable: true, get, ...(set ? { set } : {}),
    });

    // health
    def('health', () => st().health.data, (v) => storeInstance.dispatch(actions.healthLoaded(v)));
    def('models', () => st().health.models, (v) => storeInstance.dispatch(actions.modelsLoaded(v)));
    def('streamMode', () => st().health.streamMode, (v) => storeInstance.dispatch(actions.streamModeSet(v)));
    def('lastSyncAt', () => st().health.lastSyncAt, (v) => {
      if (v) storeInstance.dispatch(actions.syncSucceeded(v));
      else storeInstance.dispatch(actions.outageSet(''));
    });
    def('consecutiveErrors', () => st().health.consecutiveErrors, (v) => {
      const n = Number(v || 0);
      if (n === 0) storeInstance.dispatch(actions.syncSucceeded(st().health.lastSyncAt || 0));
      else {
        while (st().health.consecutiveErrors < n) storeInstance.dispatch(actions.syncFailed(''));
      }
    });

    // mesh
    def('federationMesh', () => st().mesh.snap, (v) => storeInstance.dispatch(actions.meshLoaded(v, st().mesh.error, st().mesh.updatedAt || Date.now())));
    def('federationError', () => st().mesh.error, (v) => storeInstance.dispatch(actions.meshError(v, { updatedAt: st().mesh.updatedAt || Date.now() })));
    def('federationUpdatedAt', () => st().mesh.updatedAt, (v) => storeInstance.dispatch(actions.meshLoaded(st().mesh.snap, st().mesh.error, Number(v || 0))));

    // swarms & selection & active
    def('swarmsLoaded', () => st().swarms.loaded, (v) => {
      if (v && !st().swarms.loaded) storeInstance.dispatch(actions.swarmsLoaded(st().swarms.list));
    });
    def('swarms', () => st().swarms.list, (v) => storeInstance.dispatch(actions.swarmsLoaded(v)));
    def('selectedSwarmId', () => st().selection.selectedSwarmId, (v) => storeInstance.dispatch(actions.swarmSelected(v || null, {
      preserveAutoFollow: true, preserveSelectedItem: true,
    })));
    def('chatSwarmId', () => st().selection.chatSwarmId, (v) => storeInstance.dispatch(actions.chatSwarmResolved(v || null, { follow: false })));
    def('autoFollowConv', () => st().selection.autoFollowConv, (v) => storeInstance.dispatch(actions.autoFollowConvSet(v)));
    def('pendingDeepLinkTask', () => st().selection.pendingDeepLinkTask, (v) => storeInstance.dispatch(actions.deepLinkTaskSet(v)));
    def('selectedSwarmItem', () => st().selection.selectedItem, (v) => storeInstance.dispatch(actions.itemSelected(v)));
    def('activeSwarm', () => st().active.swarm, (v) => storeInstance.dispatch(actions.swarmDetailLoaded(v, st().active.readyTasks, { activate: true })));
    def('activeSwarmReady', () => st().active.readyTasks, (v) => {
      if (st().active.swarm) storeInstance.dispatch(actions.swarmDetailLoaded(st().active.swarm, v, { activate: true }));
    });

    // boardBySwarm
    def('boardEntries',
      () => { const s = boardSid(); return s ? (st().boardBySwarm[s]?.entries || EMPTY_ARR) : EMPTY_ARR; },
      (v) => { const s = boardSid(); if (s) storeInstance.dispatch(actions.boardLoaded(s, Array.isArray(v) ? v : [], st().boardBySwarm[s]?.headSeq || 0)); }
    );
    def('boardHeadSeq',
      () => { const s = boardSid(); return s ? (st().boardBySwarm[s]?.headSeq || 0) : 0; },
      (v) => { const s = boardSid(); if (s) storeInstance.dispatch(actions.boardFilterChanged(s, { headSeq: Number(v || 0) })); }
    );
    def('boardSwarmId',
      () => {
        if (st().ui.boardTargetSwarmId) return st().ui.boardTargetSwarmId;
        const s = activeSid();
        return (s && st().boardBySwarm[s]?.loaded) ? s : null;
      },
      (v) => {
        const next = v ? String(v) : null;
        storeInstance.dispatch(actions.uiUpdated({ boardTargetSwarmId: next }));
      }
    );
    def('boardChannel',
      () => { const s = boardSid(); return s ? (st().boardBySwarm[s]?.channel || '') : ''; },
      (v) => { const s = boardSid(); if (s) storeInstance.dispatch(actions.boardFilterChanged(s, { channel: String(v || '') })); }
    );
    def('boardThread',
      () => { const s = boardSid(); return s ? (st().boardBySwarm[s]?.thread || '') : ''; },
      (v) => { const s = boardSid(); if (s) storeInstance.dispatch(actions.boardFilterChanged(s, { thread: String(v || '') })); }
    );
    def('boardShowAll',
      () => { const s = boardSid(); return s ? Boolean(st().boardBySwarm[s]?.showAll) : false; },
      (v) => { const s = boardSid(); if (s) storeInstance.dispatch(actions.boardFilterChanged(s, { showAll: Boolean(v) })); }
    );
    def('boardAutoScroll',
      () => { const s = boardSid(); return s ? (st().boardBySwarm[s]?.autoScroll ?? true) : true; },
      (v) => { const s = boardSid(); if (s) storeInstance.dispatch(actions.boardFilterChanged(s, { autoScroll: Boolean(v) })); }
    );
    def('boardKind',
      () => st().ui.boardKind,
      (v) => {
        const s = boardSid();
        if (s) storeInstance.dispatch(actions.boardFilterChanged(s, { kind: String(v || 'all') }));
        else storeInstance.dispatch(actions.uiUpdated({ boardKind: String(v || 'all') }));
      }
    );

    // blackboardBySwarm
    def('bbEntries',
      () => { const s = bbSid(); return s ? (st().blackboardBySwarm[s]?.entries || EMPTY_ARR) : EMPTY_ARR; },
      (v) => { const s = bbSid(); if (s) storeInstance.dispatch(actions.blackboardLoaded(s, Array.isArray(v) ? v : [])); }
    );
    def('bbSwarmId',
      () => {
        if (st().ui.bbTargetSwarmId) return st().ui.bbTargetSwarmId;
        const s = activeSid();
        return (s && st().blackboardBySwarm[s]?.loaded) ? s : null;
      },
      (v) => storeInstance.dispatch(actions.uiUpdated({ bbTargetSwarmId: v ? String(v) : null }))
    );
    def('bbLoading',
      () => { const s = bbSid(); return s ? Boolean(st().blackboardBySwarm[s]?.loading) : false; },
      (v) => { const s = bbSid(); if (s) storeInstance.dispatch(actions.blackboardLoadingSet(s, Boolean(v))); }
    );
    def('bbLoadingSwarmId',
      () => {
        const s = bbSid();
        return (s && st().blackboardBySwarm[s]?.loading) ? s : '';
      },
      (v) => {
        if (v) storeInstance.dispatch(actions.blackboardLoadingSet(String(v), true));
        else { const s = bbSid(); if (s) storeInstance.dispatch(actions.blackboardLoadingSet(s, false)); }
      }
    );
    def('bbFetchKey',
      () => { const s = bbSid(); return s ? (st().blackboardBySwarm[s]?.fetchKey || '') : ''; },
      (v) => { const s = bbSid(); if (s) storeInstance.dispatch(actions.blackboardFilterChanged(s, { fetchKey: String(v || '') })); }
    );
    def('bbFetchAt',
      () => { const s = bbSid(); return s ? (st().blackboardBySwarm[s]?.fetchAt || 0) : 0; },
      (v) => { const s = bbSid(); if (s) storeInstance.dispatch(actions.blackboardFilterChanged(s, { fetchAt: Number(v || 0) })); }
    );
    def('bbKind',
      () => { const s = bbSid(); return s ? (st().blackboardBySwarm[s]?.kind || '') : ''; },
      (v) => { const s = bbSid(); if (s) storeInstance.dispatch(actions.blackboardFilterChanged(s, { kind: String(v || '') })); }
    );
    def('bbIncludeAncestors',
      () => { const s = bbSid(); return s ? (st().blackboardBySwarm[s]?.includeAncestors ?? null) : null; },
      (v) => { const s = bbSid(); if (s) storeInstance.dispatch(actions.blackboardFilterChanged(s, { includeAncestors: v })); }
    );
    def('expandedBlackboard', () => expandedBlackboardProxy, () => {});

    // usageBySwarm
    def('swarmUsage',
      () => selectActiveUsage(st()),
      (v) => {
        const s = activeSid();
        if (s && v) storeInstance.dispatch(actions.usageLoaded(s, v));
        else storeInstance.dispatch(actions.usageUnscopedSet(v || null));
      }
    );
    def('swarmUsageSwarmId',
      () => { const s = activeSid(); return (s && st().usageBySwarm.byId[s]?.data) ? s : ''; },
      () => {}
    );
    def('swarmUsageCache', () => usageCacheProxy, (v) => {
      if (v instanceof Map) {
        storeInstance.dispatch(actions.usageCacheClear());
        for (const [k, entry] of v.entries()) storeInstance.dispatch(actions.usageCacheSet(k, entry));
      }
    });

    // proofsBySwarm
    def('proofReport',
      () => { const s = proofSid(); return s ? (st().proofsBySwarm[s]?.report || null) : null; },
      (v) => { const s = proofSid(); if (s) storeInstance.dispatch(actions.proofsLoaded(s, v)); }
    );
    def('proofSwarmId',
      () => {
        if (st().ui.proofTargetSwarmId) return st().ui.proofTargetSwarmId;
        const s = activeSid();
        return (s && st().proofsBySwarm[s]?.report) ? s : null;
      },
      (v) => storeInstance.dispatch(actions.uiUpdated({ proofTargetSwarmId: v ? String(v) : null }))
    );
    def('proofHasRaw',
      () => { const s = proofSid(); return s ? Boolean(st().proofsBySwarm[s]?.hasRaw) : false; },
      (v) => { const s = proofSid(); if (s) storeInstance.dispatch(actions.proofsLoaded(s, st().proofsBySwarm[s]?.report ?? null, { hasRaw: Boolean(v) })); }
    );
    def('proofLoading',
      () => { const s = proofSid(); return s ? Boolean(st().proofsBySwarm[s]?.loading) : false; },
      (v) => { const s = proofSid(); if (s) storeInstance.dispatch(actions.proofsLoadingSet(s, Boolean(v))); }
    );
    def('expandedProofs', () => expandedProofsProxy, () => {});

    // treeByRoot
    def('swarmTree',
      () => selectActiveTree(st()),
      (v) => {
        const rootId = v?.summary?.swarm_id || selectRootSwarmId(st());
        if (v && rootId) storeInstance.dispatch(actions.treeLoaded(rootId, v));
        else if (!v && rootId) storeInstance.dispatch(actions.treeCleared(rootId));
      }
    );
    def('swarmTreeKey',
      () => { const r = selectRootSwarmId(st()); return (r && st().treeByRoot[r]?.key) || ''; },
      (v) => {
        const r = selectRootSwarmId(st());
        if (r) storeInstance.dispatch(actions.treeLoaded(r, st().treeByRoot[r]?.tree || null, { key: String(v || ''), fetchedAt: st().treeByRoot[r]?.fetchedAt || 0 }));
      }
    );
    def('swarmTreeAt',
      () => { const r = selectRootSwarmId(st()); return (r && st().treeByRoot[r]?.fetchedAt) || 0; },
      (v) => {
        const r = selectRootSwarmId(st());
        if (r) storeInstance.dispatch(actions.treeLoaded(r, st().treeByRoot[r]?.tree || null, { key: st().treeByRoot[r]?.key || '', fetchedAt: Number(v || 0) }));
      }
    );
    def('collapsedTreeNodes', () => collapsedTreeNodesProxy, () => {});
    def('subSwarmExpanded', () => subSwarmExpandedProxy, () => {});
    def('lastBranchExpanded', () => lastBranchExpandedProxy, () => {});
    def('childSwarmCache', () => childSwarmCacheProxy, () => {});
    def('foldedDoneExpanded', () => foldedDoneExpandedProxy, () => {});

    // workspace
    def('workspaceUris', () => st().workspace.uris, (v) => storeInstance.dispatch(actions.workspaceUrisSet(v)));
    def('wsWorkspaces', () => st().workspace.workspaces, (v) => storeInstance.dispatch(actions.workspacesLoaded(v)));
    def('wsActiveReport', () => st().workspace.activeReport, (v) => storeInstance.dispatch(actions.workspaceActiveReportSet(v)));
    def('wsPeersOpen', () => st().workspace.peersOpen, (v) => storeInstance.dispatch(actions.workspacePeersOpenSet(v)));
    def('wsPeersAt', () => st().workspace.peersAt, (v) => storeInstance.dispatch(actions.workspacesLoaded(st().workspace.workspaces, { peersAt: Number(v || 0) })));
    def('wsEvents', () => st().workspace.events, (v) => {
      const wsKey = st().workspace.eventsWsKey;
      if (wsKey) storeInstance.dispatch(actions.workspaceEventsLoaded(wsKey, Array.isArray(v) ? v : [], st().workspace.eventsHeadSeq, { replace: true }));
    });
    def('wsEventsWsKey', () => st().workspace.eventsWsKey, (v) => storeInstance.dispatch(actions.workspaceEventsLoaded(String(v || ''), [], 0, { replace: true })));
    def('wsEventsHeadSeq', () => st().workspace.eventsHeadSeq, (v) => {
      const wsKey = st().workspace.eventsWsKey;
      if (wsKey) storeInstance.dispatch(actions.workspaceEventsLoaded(wsKey, [], Number(v || 0)));
    });
    def('wsEventsLoaded', () => st().workspace.eventsLoaded, () => {});
    def('wsGraph', () => st().workspace.graph, (v) => storeInstance.dispatch(actions.workspaceGraphLoaded(st().workspace.graphWsKey || v?.ws_key || '', v || null)));
    def('wsGraphWsKey', () => st().workspace.graphWsKey, (v) => storeInstance.dispatch(actions.workspaceGraphLoaded(String(v || ''), st().workspace.graph, { graphAt: st().workspace.graphAt })));
    def('wsGraphAt', () => st().workspace.graphAt, (v) => storeInstance.dispatch(actions.workspaceGraphLoaded(st().workspace.graphWsKey, st().workspace.graph, { graphAt: Number(v || 0) })));
    def('wsGraphLoading', () => st().workspace.graphLoading, (v) => storeInstance.dispatch(actions.workspaceGraphLoading(st().workspace.graphWsKey, Boolean(v))));
    def('wsGraphError', () => st().workspace.graphError, (v) => {
      const msg = String(v || '');
      if (msg) storeInstance.dispatch(actions.workspaceGraphFailed(msg));
      else storeInstance.dispatch(actions.workspaceGraphLoading(st().workspace.graphWsKey, false));
    });

    // prefs & ui
    def('uiPrefs', () => uiPrefsProxy, (v) => storeInstance.dispatch(actions.prefsUpdated(v || {}, { fromServer: true })));
    def('swarmDetailsOpen', () => st().ui.swarmDetailsOpen, (v) => storeInstance.dispatch(actions.uiUpdated({ swarmDetailsOpen: Boolean(v) })));
    def('goalExpanded', () => st().ui.goalExpanded, (v) => storeInstance.dispatch(actions.uiUpdated({ goalExpanded: Boolean(v) })));
    def('overviewMode', () => st().ui.overviewMode, (v) => storeInstance.dispatch(actions.uiUpdated({ overviewMode: v })));
    def('overviewScope', () => st().ui.overviewScope, (v) => storeInstance.dispatch(actions.uiUpdated({ overviewScope: v })));
    def('memberStateFilter', () => st().ui.memberStateFilter, (v) => storeInstance.dispatch(actions.uiUpdated({ memberStateFilter: v })));
    def('switcherFilter', () => st().ui.switcherFilter, (v) => storeInstance.dispatch(actions.uiUpdated({ switcherFilter: v })));
    def('graphScope', () => st().ui.graphScope, (v) => storeInstance.dispatch(actions.graphScopeSet(v)));
    def('wsGraphLayout', () => st().ui.wsGraphLayout, (v) => storeInstance.dispatch(actions.wsGraphLayoutSet(v)));
    def('wsGraphFocus', () => st().ui.wsGraphFocus, (v) => storeInstance.dispatch(actions.wsGraphFocusSet(v)));
    def('attentionDrafts', () => attentionDraftsProxy, (v) => storeInstance.dispatch(actions.attentionDraftsSet(v)));
    def('expandedMembers', () => expandedMembersProxy, () => {});

    return facade;
  }

  function bindLegacyStateFacade(arg0, arg1) {
    let storeInstance = store;
    let target = N;
    if (isStoreLike(arg0)) {
      storeInstance = arg0;
      target = (arg1 && typeof arg1 === 'object') ? arg1 : null;
    } else if (arg0 && typeof arg0 === 'object') {
      target = arg0;
      if (isStoreLike(arg1)) storeInstance = arg1;
    }

    const facade = createLegacyFacadeObject(storeInstance);

    if (!target) {
      return facade;
    }
    Object.defineProperty(target, 'state', {
      configurable: true,
      enumerable: true,
      get() {
        return facade;
      },
      set(raw) {
        if (raw && typeof raw === 'object' && raw !== facade) {
          storeInstance.dispatch({ type: TYPES.HYDRATE_LEGACY_STATE, raw });
        }
      },
    });
    return facade;
  }

  // --- Singleton Boot & Export ---

  const store = createStore();
  bindLegacyStateFacade(N, store);

  Object.assign(N, {
    store,
    actions,
    selectors,
    createStore,
    shallowEqual,
    bindLegacyStateFacade,
  });
})(typeof window !== 'undefined' ? window : globalThis);
