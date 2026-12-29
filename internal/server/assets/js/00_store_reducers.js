(function (root) {
  'use strict';

  const N = (root.__nectere = root.__nectere || {});
  const {
    USAGE_CACHE_MAX, USAGE_CACHE_MAX_BYTES, ACTIVE_CACHE_MAX, ACTIVE_CACHE_MAX_BYTES,
    CHILD_CACHE_MAX, CHILD_CACHE_MAX_BYTES, TREE_ROOT_MAX, TREE_ROOT_MAX_BYTES,
    BOARD_MAX_ENTRIES, BOARD_MAX_ENTRIES_HARD, BLACKBOARD_MAX_ENTRIES,
    WS_EVENTS_MAX, MAX_REENTRANT_PASSES,
    VALID_SUBTABS, VALID_BOARD_KINDS, VALID_BB_KINDS, VALID_SWITCHER_FILTERS,
    GRAPH_BG_TEXTURE_STORAGE_KEY, GRAPH_STATE_POOLS_STORAGE_KEY,
    EMPTY_ARR, EMPTY_BOARD, EMPTY_BLACKBOARD, EMPTY_PROOFS,
    hasOwn, safeStorageSet, normalizeGraphScope, normalizeWsGraphLayout,
    normalizeModelIconPack, normalizeMeshPlacementPolicy, normalizeGraphOrientation,
    normalizeProgressStyle, normalizeGraphBgTheme, normalizeGraphBgTexture,
    normalizeGraphStatePools, normalizePlasmaBrightness, normalizeUIScale,
    shallowEqual, TYPES, actions, createInitialState,
    estimateSwarmBytes, estimateChildEntryBytes,
    estimateUsageEntryBytes, estimateTreeEntryBytes,
    applySwarmDelta,
    lruPutRecord, lruPutObjectMap, mergeBoardEntries, capBlackboardEntries, upsertBlackboardEntries, toggleArrayItem,
    setSwarmBoardEntry, setSwarmBlackboardEntry, setSwarmProofEntry,
    extractSwarmId, currentActiveIdFromState, hydrateTargetSwarmId,
  } = N._storeInternals;

  const memberCountsCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;

  function countMembersStats(baseMembers, mUp = null, mDel = null) {
    const hasUp = Boolean(mUp && typeof mUp === 'object' && Object.keys(mUp).length);
    const delArr = Array.isArray(mDel) && mDel.length ? mDel : null;
    if (!hasUp && !delArr) {
      if (!baseMembers || typeof baseMembers !== 'object') return null;
      if (memberCountsCache && memberCountsCache.has(baseMembers)) return memberCountsCache.get(baseMembers);
    }
    const delSet = delArr ? new Set(delArr) : null;
    let memberCount = 0;
    let activeMembers = 0;
    let workingMembers = 0;
    const tally = (m) => {
      if (!m) return;
      memberCount += 1;
      if (m.state !== 'killed') activeMembers += 1;
      if (m.state === 'working') workingMembers += 1;
    };
    if (baseMembers && typeof baseMembers === 'object') {
      for (const k in baseMembers) {
        if (!hasOwn(baseMembers, k) || delSet?.has(k) || (hasUp && hasOwn(mUp, k))) continue;
        tally(baseMembers[k]);
      }
    }
    if (hasUp) {
      for (const k in mUp) {
        if (hasOwn(mUp, k)) tally(mUp[k]);
      }
    }
    const res = { memberCount, activeMembers, workingMembers };
    if (!hasUp && !delArr && memberCountsCache && baseMembers && typeof baseMembers === 'object') {
      memberCountsCache.set(baseMembers, res);
    }
    return res;
  }

  // --- Slice Reducers ---

  function syncSwarmSummaryFromDetail(state, sid, sw, rawBbCount, fallbackPatch = null, precomputedCounts = null) {
    const prevSum = state.summaryById[sid];
    if (!prevSum) return state;
    const hasBbCount = rawBbCount !== undefined && rawBbCount !== null && Number.isFinite(Number(rawBbCount));
    const counts = precomputedCounts || countMembersStats(sw?.members);
    const hasMembers = Boolean(counts);
    const nextSum = {
      ...prevSum,
      title: sw?.title ?? fallbackPatch?.title ?? prevSum.title,
      status: sw?.status ?? fallbackPatch?.status ?? prevSum.status,
      ...(sw?.archived !== undefined ? { archived: Boolean(sw.archived) } : (fallbackPatch?.archived !== undefined ? { archived: Boolean(fallbackPatch.archived) } : {})),
      board_seq: fallbackPatch?.board_seq ?? sw?.board_seq ?? prevSum.board_seq,
      member_count: hasMembers ? counts.memberCount : prevSum.member_count,
      ...(hasMembers ? { active_members: counts.activeMembers, working_members: counts.workingMembers } : {}),
      ...(hasBbCount ? { blackboard_count: Math.max(0, Number(rawBbCount)) } : {}),
      ...(sw?.origin_host && !prevSum.origin_host ? { origin_host: sw.origin_host } : {}),
      ...(sw?.is_remote !== undefined && prevSum.is_remote === undefined ? { is_remote: Boolean(sw.is_remote) } : {}),
    };
    if (shallowEqual(prevSum, nextSum)) return state;
    return {
      ...state,
      summaryById: { ...state.summaryById, [sid]: nextSum },
      list: state.list.map((s) => (s.swarm_id === sid ? nextSum : s)),
    };
  }

  function syncReadyById(prevReadyById, byId, order, sid, nextReady) {
    if (prevReadyById[sid] === nextReady && order.length < ACTIVE_CACHE_MAX && Object.keys(prevReadyById).length <= order.length) {
      return prevReadyById;
    }
    const readyById = { ...prevReadyById, [sid]: nextReady };
    for (const k in readyById) {
      if (hasOwn(readyById, k) && !hasOwn(byId, k)) delete readyById[k];
    }
    return readyById;
  }

  function setExpandedFlagMap(map, cid, expanded) {
    if (!cid) return map;
    if (expanded === null || expanded === undefined) {
      if (!hasOwn(map, cid)) return map;
      const nextMap = { ...map };
      delete nextMap[cid];
      return nextMap;
    }
    const val = Boolean(expanded);
    return map[cid] === val ? map : { ...map, [cid]: val };
  }

  function swarmsReducer(state, action, rootState) {
    switch (action.type) {
      case TYPES.SWARMS_LOADED: {
        const rawList = Array.isArray(action.swarms) ? action.swarms : [];
        const ids = [];
        const summaryById = {};
        const list = [];
        let allSame = state.loaded && rawList.length === state.list.length;
        for (let i = 0; i < rawList.length; i += 1) {
          const item = rawList[i];
          if (!item || !item.swarm_id) {
            allSame = false;
            continue;
          }
          const sid = String(item.swarm_id);
          const prevSum = state.summaryById[sid];
          const preserveTerminalCount = Boolean(
            prevSum && prevSum.blackboard_count > 0 &&
            (item.blackboard_count === undefined || ((item.status !== 'active' || item.archived) && item.blackboard_count === 0))
          );
          const candidate = preserveTerminalCount
            ? { ...item, blackboard_count: prevSum.blackboard_count }
            : item;
          const merged = (prevSum && shallowEqual(prevSum, candidate)) ? prevSum : candidate;
          if (allSame && (state.ids[ids.length] !== sid || merged !== state.list[ids.length])) {
            allSame = false;
          }
          ids.push(sid);
          summaryById[sid] = merged;
          list.push(merged);
        }
        if (allSame && ids.length === state.list.length && action.loadedAt === undefined) {
          return state;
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
        const rawBbCount = action.blackboardCount ?? action.blackboard_count ?? sw.blackboard_count;
        return syncSwarmSummaryFromDetail(state, sw.swarm_id, sw, rawBbCount);
      }
      case TYPES.SWARM_DELTA_APPLIED: {
        const delta = action.delta;
        const sid = extractSwarmId(action) || String(delta?.swarm_id || '').trim();
        if (!sid || !delta || typeof delta !== 'object' || !state.summaryById[sid]) return state;
        const prevActive = (rootState?.active?.swarm?.swarm_id === sid ? rootState.active.swarm : null)
          || rootState?.active?.byId?.[sid] || null;
        if (prevActive) {
          if (delta.swarm_id && prevActive.swarm_id && String(delta.swarm_id) !== String(prevActive.swarm_id)) return state;
          if (delta.from_seq !== undefined && delta.from_seq !== null && Number.isFinite(Number(delta.from_seq))) {
            if (Number(prevActive.board_seq || 0) !== Number(delta.from_seq)) return state;
          }
        }
        const rawBbCount = action.blackboardCount ?? action.blackboard_count ?? delta.blackboard_count;
        const patch = (delta.patch && typeof delta.patch === 'object') ? delta.patch : {};
        const baseMembers = (patch.members && typeof patch.members === 'object') ? patch.members : prevActive?.members;
        const counts = prevActive ? countMembersStats(baseMembers, delta.members_upsert, delta.members_delete) : null;
        return syncSwarmSummaryFromDetail(state, sid, null, rawBbCount, {
          title: patch.title ?? prevActive?.title,
          status: patch.status ?? prevActive?.status,
          archived: patch.archived ?? prevActive?.archived,
          board_seq: delta.board_seq ?? patch.board_seq ?? prevActive?.board_seq,
        }, counts);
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
        return {
          ...state,
          childById: lruPutObjectMap(state.childById, cid, action.entry, CHILD_CACHE_MAX, CHILD_CACHE_MAX_BYTES, estimateChildEntryBytes),
        };
      }
      case TYPES.CHILD_SWARM_CACHE_CLEARED:
      case TYPES.COLD_CACHES_PRUNED: {
        if (!Object.keys(state.childById).length) return state;
        return { ...state, childById: {} };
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
          let nextChild = {};
          for (const [ck, cv] of raw.childSwarmCache.entries()) {
            nextChild = lruPutObjectMap(nextChild, String(ck), cv, CHILD_CACHE_MAX, CHILD_CACHE_MAX_BYTES, estimateChildEntryBytes);
          }
          next.childById = nextChild;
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
        const shouldActivate = Boolean(action.follow || rootState?.selection?.autoFollowConv || !rootState?.selection?.selectedSwarmId || rootState?.selection?.selectedSwarmId === sid);
        const { byId, order } = lruPutRecord(state.byId, state.order, sid, action.swarm, ACTIVE_CACHE_MAX, ACTIVE_CACHE_MAX_BYTES, estimateSwarmBytes, shouldActivate ? 1 : 0);
        const readyById = syncReadyById(state.readyById, byId, order, sid, ready);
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
        const selectedId = rootState?.selection?.selectedSwarmId;
        const shouldActivate = Boolean(action.activate || !selectedId || selectedId === sid);
        const sameReady = state.readyTasks === ready || shallowEqual(state.readyTasks, ready);
        if (
          shouldActivate &&
          state.swarm === sw &&
          state.byId[sid] === sw &&
          sameReady &&
          (action.effectiveStats === undefined || Object.is(state.effectiveStats, action.effectiveStats)) &&
          (!Array.isArray(action.orphanHints) || shallowEqual(state.orphanHints, action.orphanHints))
        ) {
          return state;
        }
        const { byId, order } = lruPutRecord(state.byId, state.order, sid, sw, ACTIVE_CACHE_MAX, ACTIVE_CACHE_MAX_BYTES, estimateSwarmBytes, shouldActivate ? 1 : 0);
        const prevReadyForSid = state.readyById[sid];
        const nextReadyForSid = (prevReadyForSid && shallowEqual(prevReadyForSid, ready)) ? prevReadyForSid : ready;
        const readyById = syncReadyById(state.readyById, byId, order, sid, nextReadyForSid);
        return {
          ...state,
          byId,
          order,
          readyById,
          ...(shouldActivate ? {
            swarm: sw,
            readyTasks: nextReadyForSid,
            effectiveStats: action.effectiveStats !== undefined ? action.effectiveStats : state.effectiveStats,
            orphanHints: Array.isArray(action.orphanHints) ? action.orphanHints : state.orphanHints,
          } : {}),
        };
      }
      case TYPES.SWARM_DELTA_APPLIED: {
        const delta = action.delta;
        const sid = extractSwarmId(action) || String(delta?.swarm_id || '').trim();
        if (!sid || !delta || typeof delta !== 'object') return state;
        const prevSw = (state.swarm?.swarm_id === sid ? state.swarm : null) || state.byId[sid] || null;
        if (!prevSw) return state;
        const mergedSw = applySwarmDelta(prevSw, delta);
        if (!mergedSw) return state;
        const ready = delta.ready_tasks !== undefined
          ? (Array.isArray(delta.ready_tasks) ? delta.ready_tasks : EMPTY_ARR)
          : (Array.isArray(action.readyTasks) ? action.readyTasks : (state.readyById[sid] || (state.swarm?.swarm_id === sid ? state.readyTasks : EMPTY_ARR)));
        const selectedId = rootState?.selection?.selectedSwarmId;
        const shouldActivate = Boolean(action.activate || !selectedId || selectedId === sid);
        const { byId, order } = lruPutRecord(state.byId, state.order, sid, mergedSw, ACTIVE_CACHE_MAX, ACTIVE_CACHE_MAX_BYTES, estimateSwarmBytes, shouldActivate ? 1 : 0);
        const prevReadyForSid = state.readyById[sid];
        const nextReadyForSid = (prevReadyForSid && shallowEqual(prevReadyForSid, ready)) ? prevReadyForSid : ready;
        const readyById = syncReadyById(state.readyById, byId, order, sid, nextReadyForSid);
        const effStats = delta.effective_stats !== undefined
          ? delta.effective_stats
          : (action.effectiveStats !== undefined
            ? action.effectiveStats
            : (state.swarm?.swarm_id === sid ? state.effectiveStats : (mergedSw.effective_stats ?? null)));
        const orphans = delta.orphan_hints !== undefined
          ? (Array.isArray(delta.orphan_hints) ? delta.orphan_hints : EMPTY_ARR)
          : (Array.isArray(action.orphanHints)
            ? action.orphanHints
            : (state.swarm?.swarm_id === sid ? state.orphanHints : (mergedSw.orphan_hints ?? EMPTY_ARR)));
        return {
          ...state,
          byId,
          order,
          readyById,
          ...(shouldActivate ? {
            swarm: mergedSw,
            readyTasks: nextReadyForSid,
            effectiveStats: effStats,
            orphanHints: orphans,
          } : {}),
        };
      }
      case TYPES.COLD_CACHES_PRUNED: {
        const keepId = rootState?.selection?.selectedSwarmId || state.swarm?.swarm_id || null;
        const hasKeep = Boolean(keepId && hasOwn(state.byId, keepId));
        const curKeys = Object.keys(state.byId);
        const curReadyKeys = Object.keys(state.readyById);
        const alreadyClean = hasKeep
          ? (curKeys.length === 1 && curKeys[0] === keepId && state.order.length === 1 && state.order[0] === keepId
            && curReadyKeys.every((k) => k === keepId))
          : (curKeys.length === 0 && state.order.length === 0 && curReadyKeys.length === 0);
        if (alreadyClean) return state;
        if (hasKeep) {
          return {
            ...state,
            byId: { [keepId]: state.byId[keepId] },
            order: [keepId],
            readyById: hasOwn(state.readyById, keepId) ? { [keepId]: state.readyById[keepId] } : {},
          };
        }
        return { ...state, byId: {}, order: [], readyById: {} };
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
          ({ byId, order } = lruPutRecord(byId, order, sw.swarm_id, sw, ACTIVE_CACHE_MAX, ACTIVE_CACHE_MAX_BYTES, estimateSwarmBytes, 1));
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
      case TYPES.SWARM_SELECTED: {
        if (action.swarmId === undefined) return state;
        let changed = false;
        const next = { ...state };
        for (const k of Object.keys(next)) {
          const rec = next[k];
          if (!rec) continue;
          const overCap = Array.isArray(rec.entries) && rec.entries.length > BOARD_MAX_ENTRIES;
          if (rec.showAll || overCap) {
            next[k] = {
              ...rec,
              showAll: false,
              ...(overCap ? { entries: rec.entries.slice(-BOARD_MAX_ENTRIES) } : {}),
            };
            changed = true;
          }
        }
        return changed ? next : state;
      }
      case TYPES.BOARD_LOADED: {
        const sid = extractSwarmId(action) || currentActiveIdFromState(rootState);
        if (!sid) return state;
        const maxCap = action.keepOlder ? BOARD_MAX_ENTRIES_HARD : BOARD_MAX_ENTRIES;
        const entries = mergeBoardEntries([], action.entries || [], maxCap);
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
        const incoming = Array.isArray(action.entries) ? action.entries : [];
        const incomingHead = Number(action.headSeq || 0);
        if (!incoming.length && prev.loaded && incomingHead <= Number(prev.headSeq || 0)) {
          return state;
        }
        const maxCap = action.keepOlder ? BOARD_MAX_ENTRIES_HARD : BOARD_MAX_ENTRIES;
        const entries = mergeBoardEntries(prev.entries, incoming, maxCap);
        const maxEntrySeq = entries.length ? Number(entries[entries.length - 1].seq || 0) : 0;
        const headSeq = Math.max(Number(prev.headSeq || 0), incomingHead, maxEntrySeq);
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
        if (action.showAll !== undefined) {
          patch.showAll = Boolean(action.showAll);
          if (!patch.showAll) {
            const prev = state[sid];
            if (prev && Array.isArray(prev.entries) && prev.entries.length > BOARD_MAX_ENTRIES) {
              patch.entries = prev.entries.slice(-BOARD_MAX_ENTRIES);
            }
          }
        }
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
      case TYPES.COLD_CACHES_PRUNED:
        return Object.keys(state).length ? {} : state;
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
      case TYPES.SWARM_DETAIL_LOADED:
      case TYPES.SWARM_DELTA_APPLIED: {
        const sid = action.swarm?.swarm_id || action.delta?.swarm_id || extractSwarmId(action);
        const rawCount = action.blackboardCount ?? action.blackboard_count ?? action.swarm?.blackboard_count ?? action.delta?.blackboard_count;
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
        const rawEntries = Array.isArray(action.entries) ? action.entries : [];
        const entries = capBlackboardEntries(rawEntries, BLACKBOARD_MAX_ENTRIES);
        const prev = state[sid] || EMPTY_BLACKBOARD;
        const isFiltered = Boolean(action.filtered);
        const rawCount = action.count !== undefined && action.count !== null ? Number(action.count) : null;
        const nextCount = rawCount !== null && Number.isFinite(rawCount)
          ? Math.max(0, rawCount)
          : (!isFiltered ? rawEntries.length : prev.count);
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
      case TYPES.COLD_CACHES_PRUNED:
        return Object.keys(state).length ? {} : state;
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
          patch.entries = capBlackboardEntries(raw.bbEntries, BLACKBOARD_MAX_ENTRIES);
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
        const { byId, order } = lruPutRecord(state.byId, state.order, sid, entry, maxEntries, USAGE_CACHE_MAX_BYTES, estimateUsageEntryBytes);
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
        const { byId, order } = lruPutRecord(state.byId, state.order, sid, entry, maxEntries, USAGE_CACHE_MAX_BYTES, estimateUsageEntryBytes);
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
      case TYPES.COLD_CACHES_PRUNED: {
        if (!state.order.length && !Object.keys(state.byId).length && state.unscoped === null) return state;
        return { ...state, byId: {}, order: [], unscoped: null };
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
            ({ byId, order } = lruPutRecord(byId, order, String(k), v, maxEntries, USAGE_CACHE_MAX_BYTES, estimateUsageEntryBytes));
          }
          changed = true;
        }
        if (hasOwn(raw, 'swarmUsage')) {
          const sid = hydrateTargetSwarmId(raw, 'swarmUsageSwarmId', rootState);
          if (sid && raw.swarmUsage) {
            ({ byId, order } = lruPutRecord(byId, order, String(sid), {
              key: `${sid}:active:tree`, watermark: '', data: raw.swarmUsage, at: Date.now(),
            }, maxEntries, USAGE_CACHE_MAX_BYTES, estimateUsageEntryBytes));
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
      case TYPES.COLD_CACHES_PRUNED:
        return Object.keys(state).length ? {} : state;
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
        return lruPutObjectMap(state, rootId, nextEntry, TREE_ROOT_MAX, TREE_ROOT_MAX_BYTES, estimateTreeEntryBytes);
      }
      case TYPES.TREE_CLEARED: {
        const rootId = String(action.rootId || '').trim();
        if (!rootId) return Object.keys(state).length ? {} : state;
        if (!hasOwn(state, rootId)) return state;
        const next = { ...state };
        delete next[rootId];
        return next;
      }
      case TYPES.COLD_CACHES_PRUNED:
        return Object.keys(state).length ? {} : state;
      case TYPES.HYDRATE_LEGACY_STATE: {
        const raw = action.raw || {};
        if (!raw.swarmTree) return state;
        const rootId = String(raw.swarmTree.summary?.swarm_id || raw.activeSwarm?.lineage?.root_swarm_id || raw.activeSwarm?.swarm_id || '').trim();
        if (!rootId) return state;
        return lruPutObjectMap(state, rootId, {
          tree: raw.swarmTree,
          key: String(raw.swarmTreeKey || ''),
          fetchedAt: Number(raw.swarmTreeAt || 0),
        }, TREE_ROOT_MAX, TREE_ROOT_MAX_BYTES, estimateTreeEntryBytes);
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
      case TYPES.COLD_CACHES_PRUNED: {
        if (
          state.graph === null &&
          state.graphWsKey === '' &&
          state.graphAt === 0 &&
          state.graphLoading === false &&
          state.graphError === '' &&
          state.events.length === 0 &&
          state.eventsWsKey === '' &&
          state.eventsHeadSeq === 0 &&
          state.eventsLoaded === false
        ) {
          return state;
        }
        return {
          ...state,
          graph: null,
          graphWsKey: '',
          graphAt: 0,
          graphLoading: false,
          graphError: '',
          events: EMPTY_ARR,
          eventsWsKey: '',
          eventsHeadSeq: 0,
          eventsLoaded: false,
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
    const rawPools = payload.graphStatePools ?? payload.graph_state_pools;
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
    const nextPools = rawPools !== undefined ? normalizeGraphStatePools(rawPools) : state.graphStatePools;
    const nextBrightness = rawBrightness !== undefined ? normalizePlasmaBrightness(rawBrightness) : state.plasmaBrightness;
    const nextUiScale = rawUiScale !== undefined ? normalizeUIScale(rawUiScale) : state.uiScale;

    const isSeed = Boolean(payload.fromCache);
    if (rawTexture !== undefined && !isSeed && payload.persist !== false && (nextTexture !== state.graphBgTexture || !fromServer)) {
      safeStorageSet(GRAPH_BG_TEXTURE_STORAGE_KEY, nextTexture);
    }
    if (rawPools !== undefined && !isSeed && payload.persist !== false && (nextPools !== state.graphStatePools || !fromServer)) {
      safeStorageSet(GRAPH_STATE_POOLS_STORAGE_KEY, nextPools ? 'true' : 'false');
    }
    const nextEpoch = (!fromServer && !isSeed) ? state.epoch + 1 : state.epoch;
    const nextMeshEpoch = (!fromServer && !isSeed && rawPolicy !== undefined) ? state.meshEpoch + 1 : state.meshEpoch;
    const nextBrightnessEpoch = (!fromServer && !isSeed && rawBrightness !== undefined) ? state.brightnessEpoch + 1 : state.brightnessEpoch;
    const nextBgEpoch = (!fromServer && !isSeed && (rawBg !== undefined || rawTexture !== undefined || rawPools !== undefined)) ? state.bgEpoch + 1 : state.bgEpoch;
    const nextLoaded = fromServer ? true : state.loaded;

    if (
      nextPack === state.modelIconPack &&
      nextPolicy === state.meshPlacementPolicy &&
      nextOrient === state.graphOrientation &&
      nextProg === state.progressStyle &&
      nextBg === state.graphBgTheme &&
      nextTexture === state.graphBgTexture &&
      nextPools === state.graphStatePools &&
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
      graphStatePools: nextPools,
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

  function draftSwarmId(key) {
    if (!key) return '';
    if (key.charCodeAt(0) === 91) { // '['
      try {
        const arr = JSON.parse(key);
        if (Array.isArray(arr) && arr.length) return String(arr[0] || '');
      } catch (_) {}
    }
    const idx = key.indexOf(':');
    return idx > 0 ? key.slice(0, idx) : '';
  }

  function pruneUiBySwarmIds(state, keepIdSet, dropChildFolded = false, keepSid = null) {
    let nextDrafts = state.attentionDrafts;
    const draftKeys = Object.keys(state.attentionDrafts || {});
    if (draftKeys.length) {
      const dropDrafts = [];
      for (let i = 0; i < draftKeys.length; i += 1) {
        const dk = draftKeys[i];
        const sid = draftSwarmId(dk);
        if (!sid || !keepIdSet.has(sid)) dropDrafts.push(dk);
      }
      if (dropDrafts.length) {
        if (dropDrafts.length === draftKeys.length) nextDrafts = {};
        else {
          nextDrafts = { ...state.attentionDrafts };
          for (let i = 0; i < dropDrafts.length; i += 1) delete nextDrafts[dropDrafts[i]];
        }
      }
    }

    let nextCollapsed = state.collapsedTreeNodes;
    if (Array.isArray(state.collapsedTreeNodes) && state.collapsedTreeNodes.length) {
      const filtered = state.collapsedTreeNodes.filter((id) => keepIdSet.has(id));
      if (filtered.length !== state.collapsedTreeNodes.length) nextCollapsed = filtered;
    }

    let nextFolded = state.foldedDoneExpanded;
    if (Array.isArray(state.foldedDoneExpanded) && state.foldedDoneExpanded.length) {
      if (dropChildFolded && !keepSid) {
        nextFolded = EMPTY_ARR;
      } else {
        const filtered = state.foldedDoneExpanded.filter((key) => {
          const idx = String(key).indexOf(':');
          if (idx <= 0) return true;
          const prefix = String(key).slice(0, idx);
          if (dropChildFolded) return prefix === keepSid;
          return keepIdSet.has(prefix);
        });
        if (filtered.length !== state.foldedDoneExpanded.length) nextFolded = filtered;
      }
    }

    if (
      nextDrafts === state.attentionDrafts &&
      nextCollapsed === state.collapsedTreeNodes &&
      nextFolded === state.foldedDoneExpanded
    ) {
      return state;
    }
    return {
      ...state,
      attentionDrafts: nextDrafts,
      collapsedTreeNodes: nextCollapsed,
      foldedDoneExpanded: nextFolded,
    };
  }

  function uiReducer(state, action, rootState) {
    switch (action.type) {
      case TYPES.SWARMS_LOADED: {
        const rawList = Array.isArray(action.swarms) ? action.swarms : [];
        const liveIds = new Set();
        for (let i = 0; i < rawList.length; i += 1) {
          const sid = rawList[i]?.swarm_id;
          if (sid) liveIds.add(String(sid));
        }
        const selId = rootState?.selection?.selectedSwarmId;
        const actId = rootState?.active?.swarm?.swarm_id;
        if (selId) liveIds.add(String(selId));
        if (actId) liveIds.add(String(actId));
        return pruneUiBySwarmIds(state, liveIds, false, null);
      }
      case TYPES.COLD_CACHES_PRUNED: {
        const keepId = rootState?.selection?.selectedSwarmId || rootState?.active?.swarm?.swarm_id || null;
        const keepSet = keepId ? new Set([String(keepId)]) : new Set();
        return pruneUiBySwarmIds(state, keepSet, true, keepId ? String(keepId) : null);
      }
      case TYPES.SWARM_SELECTED: {
        if (action.swarmId === undefined) return state;
        const nextBoardTarget = action.swarmId ? String(action.swarmId) : null;
        if (
          state.swarmDetailsOpen === false &&
          state.goalExpanded === false &&
          state.expandedMembers.length === 0 &&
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
          expandedMembers: [],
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
        const nextMap = setExpandedFlagMap(state.subSwarmExpanded, String(action.childId || ''), action.expanded);
        return nextMap === state.subSwarmExpanded ? state : { ...state, subSwarmExpanded: nextMap };
      }
      case TYPES.SUBSWARM_EXPANDED_CLEARED:
        return Object.keys(state.subSwarmExpanded).length ? { ...state, subSwarmExpanded: {} } : state;
      case TYPES.LAST_BRANCH_EXPANDED_SET: {
        const nextMap = setExpandedFlagMap(state.lastBranchExpanded, String(action.childId || ''), action.expanded);
        return nextMap === state.lastBranchExpanded ? state : { ...state, lastBranchExpanded: nextMap };
      }
      case TYPES.LAST_BRANCH_EXPANDED_CLEARED:
        return Object.keys(state.lastBranchExpanded).length ? { ...state, lastBranchExpanded: {} } : state;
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
              sub.lastVal = nextVal;
              sub.listener(nextVal, prevVal, snapState, undefined);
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
        lastState: null,
        lastVal: selFn(currentState),
        active: true,
      };
      subscribers.add(entry);
      return function unsubscribe() {
        if (!entry.active) return;
        entry.active = false;
        entry.lastState = null;
        entry.lastVal = null;
        entry.selector = null;
        entry.listener = null;
        subscribers.delete(entry);
      };
    }

    return { getState, dispatch, subscribe };
  }


  N._storeInternals.createStore = createStore;
})(typeof window !== 'undefined' ? window : globalThis);
