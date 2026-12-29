(function (root) {
  'use strict';

  const N = (root.__nectere = root.__nectere || {});
  // Only actionable attention (not autonomous notices) counts as a blocker.
  const isActionableAttnSel = (a) => (N.fmt?.isActionableAttention ? N.fmt.isActionableAttention(a) : Boolean(a && a.pending));
  const {
    EMPTY_ARR, EMPTY_BOARD, EMPTY_BLACKBOARD, EMPTY_PROOFS, ZERO_SUBTAB_COUNTS,
    hasOwn, normalizeGraphBgTexture, normalizeGraphStatePools, shallowEqual, createSelector, swarmVersionKey, TYPES, actions, createStore,
  } = N._storeInternals;

  function createSwarmMemo(computeFn, maxEntries = 4, extraKeyFn = null) {
    const byRef = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
    const byKey = new Map();
    return function memoizedForSwarm(sw) {
      if (!sw || typeof sw !== 'object') return computeFn(sw);
      if (byRef && byRef.has(sw)) return byRef.get(sw);
      const extra = extraKeyFn ? extraKeyFn(sw) : '';
      const vKey = swarmVersionKey(sw);
      const fullKey = vKey ? (extra ? `${vKey}|${extra}` : vKey) : '';
      if (fullKey) {
        const hit = byKey.get(fullKey);
        if (hit !== undefined) {
          byKey.delete(fullKey);
          byKey.set(fullKey, hit);
          if (byRef) byRef.set(sw, hit);
          return hit;
        }
      }
      const val = computeFn(sw);
      if (fullKey) {
        byKey.delete(fullKey);
        byKey.set(fullKey, val);
        while (byKey.size > maxEntries) byKey.delete(byKey.keys().next().value);
      }
      if (byRef) byRef.set(sw, val);
      return val;
    };
  }

  const memberMetaWeakCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const tasksMetaWeakCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  const accordsProofWeakCache = typeof WeakMap !== 'undefined' ? new WeakMap() : null;

  function getMembersMeta(membersMap) {
    if (!membersMap || typeof membersMap !== 'object') {
      return { sorted: EMPTY_ARR, key: '', count: 0, chromeSig: '', overviewSig: '', detailPrefixes: EMPTY_ARR, detailNoPendingSig: '' };
    }
    if (memberMetaWeakCache && memberMetaWeakCache.has(membersMap)) {
      return memberMetaWeakCache.get(membersMap);
    }
    const sorted = Object.keys(membersMap).sort();
    const res = {
      sorted, key: sorted.join(','), count: sorted.length,
      chromeSig: null, overviewSig: null, detailPrefixes: null, detailNoPendingSig: null,
    };
    if (memberMetaWeakCache) memberMetaWeakCache.set(membersMap, res);
    return res;
  }

  function getMembersChromeSig(membersMap) {
    const meta = getMembersMeta(membersMap);
    if (meta.chromeSig !== null) return meta.chromeSig;
    const names = meta.sorted;
    const memParts = new Array(names.length);
    for (let i = 0; i < names.length; i += 1) {
      const m = membersMap[names[i]];
      memParts[i] = m ? `${m.name}:${m.state}` : names[i];
    }
    meta.chromeSig = memParts.join(',');
    return meta.chromeSig;
  }

  function getMembersOverviewSig(membersMap) {
    const meta = getMembersMeta(membersMap);
    if (meta.overviewSig !== null) return meta.overviewSig;
    const names = meta.sorted;
    const memParts = new Array(names.length);
    for (let i = 0; i < names.length; i += 1) {
      const m = membersMap[names[i]];
      memParts[i] = m ? `${m.name}:${m.state}:${m.model_enum || ''}:${m.model_label || ''}:${m.bucket_id || ''}:${m.provider_family || ''}:${m.last_step_summary || ''}` : names[i];
    }
    meta.overviewSig = memParts.join(',');
    return meta.overviewSig;
  }

  function getMembersDetailMeta(membersMap) {
    const meta = getMembersMeta(membersMap);
    if (meta.detailNoPendingSig !== null) return meta;
    const names = meta.sorted;
    const prefixes = new Array(names.length);
    const zeroParts = new Array(names.length);
    for (let i = 0; i < names.length; i += 1) {
      const m = membersMap[names[i]];
      if (!m) {
        prefixes[i] = null;
        zeroParts[i] = names[i];
      } else {
        const prefix = `${m.name}:${m.state}:${m.model_enum || ''}:${m.model_label || ''}:${m.bucket_id || ''}:${m.fallback_from_3p ? 1 : 0}:${m.original_model || ''}:${m.horizontal_switches || 0}:`;
        prefixes[i] = prefix;
        zeroParts[i] = prefix + '0';
      }
    }
    meta.detailPrefixes = prefixes;
    meta.detailNoPendingSig = zeroParts.join(',');
    return meta;
  }

  function getTasksMeta(tasksMap) {
    if (!tasksMap || typeof tasksMap !== 'object') {
      return { sortedKeys: EMPTY_ARR, taskAssignSig: '', proofTaskCount: 0 };
    }
    if (tasksMetaWeakCache && tasksMetaWeakCache.has(tasksMap)) {
      return tasksMetaWeakCache.get(tasksMap);
    }
    const sortedKeys = Object.keys(tasksMap).sort();
    const taskParts = new Array(sortedKeys.length);
    let proofTaskCount = 0;
    for (let i = 0; i < sortedKeys.length; i += 1) {
      const t = tasksMap[sortedKeys[i]];
      if (!t || typeof t !== 'object') { taskParts[i] = ''; continue; }
      if (t.result != null || Boolean(t.result_hash)) proofTaskCount += 1;
      const st = String(t.status || '').toLowerCase();
      if (t.lifecycle_receipt != null || OMITTED_PROOF_TASK_STATUSES.has(st)) proofTaskCount += 1;
      if (t.streaming_root_digest || t.artifacts?.streaming_report?.digest) proofTaskCount += 1;
      const revs = t.reviews || [];
      let revStr = '';
      if (revs.length) {
        const w = new Array(revs.length);
        for (let j = 0; j < revs.length; j += 1) w[j] = revs[j]?.witness || '';
        revStr = w.join('+');
      }
      taskParts[i] = `${t.name}:${t.status || ''}:${t.assignee || ''}:${revStr}`;
    }
    const res = { sortedKeys, taskAssignSig: taskParts.join(','), proofTaskCount };
    if (tasksMetaWeakCache) tasksMetaWeakCache.set(tasksMap, res);
    return res;
  }

  function getAccordsProofCount(accordsMap) {
    if (!accordsMap || typeof accordsMap !== 'object') return 0;
    if (accordsProofWeakCache && accordsProofWeakCache.has(accordsMap)) {
      return accordsProofWeakCache.get(accordsMap);
    }
    let count = 0;
    for (const id in accordsMap) {
      if (!hasOwn(accordsMap, id)) continue;
      const ac = accordsMap[id];
      if (ac && typeof ac === 'object' && ac.phase && String(ac.phase).toLowerCase() !== 'open') count += 1;
    }
    if (accordsProofWeakCache) accordsProofWeakCache.set(accordsMap, count);
    return count;
  }

  const memoMemberMeta = createSwarmMemo((sw) => getMembersMeta(sw?.members));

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
  const selectActiveSwarmId = createSelector(
    [selectSelectedSwarmId, (state) => state.active.swarm?.swarm_id || null],
    (selId, actId) => selId || actId || null
  );
  const selectIsDetached = createSelector(
    [selectChatSwarmId, selectSelectedSwarmId],
    (chatId, selId) => Boolean(chatId && selId && selId !== chatId)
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
  const selectActiveUsage = createSelector(
    [selectActiveSwarmId, (state) => state.usageBySwarm?.byId, (state) => state.usageBySwarm?.unscoped],
    (sid, byId, unscoped) => (sid ? (byId?.[sid]?.data || null) : (unscoped || null))
  );

  const selectProofsForSwarm = (state, swarmId) => (swarmId && state.proofsBySwarm?.[swarmId]) || EMPTY_PROOFS;
  const selectActiveProofs = createSelector(
    [selectActiveSwarmId, (state) => state.proofsBySwarm],
    (sid, proofsBySwarm) => (sid && proofsBySwarm?.[sid]) || EMPTY_PROOFS
  );

  function resolveRootSwarmId(sid, activeSwarm, activeById, summaryById) {
    if (!sid) return '';
    if (activeSwarm && activeSwarm.swarm_id === sid) {
      return activeSwarm.lineage?.root_swarm_id || sid;
    }
    const cached = activeById?.[sid];
    if (cached) return cached.lineage?.root_swarm_id || sid;
    const sums = summaryById || {};
    const seen = new Set();
    let cur = sid;
    while (cur && !seen.has(cur)) {
      seen.add(cur);
      const sum = sums[cur];
      if (!sum || !sum.parent_swarm_id) return cur;
      cur = sum.parent_swarm_id;
    }
    return sid;
  }

  const selectRootSwarmIdMemo = createSelector(
    [selectActiveSwarmId, selectActiveSwarm, (state) => state.active?.byId, selectSummaryById],
    resolveRootSwarmId
  );

  const selectRootSwarmId = (state, swarmId) => {
    if (swarmId === undefined) return selectRootSwarmIdMemo(state);
    const sid = swarmId || selectActiveSwarmId(state);
    return resolveRootSwarmId(sid, state.active?.swarm, state.active?.byId, state.swarms?.summaryById);
  };

  const selectTreeForRoot = (state, rootId) => (rootId && state.treeByRoot?.[rootId]) || null;
  const selectActiveTree = createSelector(
    [selectRootSwarmIdMemo, (state) => state.treeByRoot],
    (rootId, treeByRoot) => (rootId && treeByRoot?.[rootId]?.tree) || null
  );

  const OMITTED_PROOF_TASK_STATUSES = new Set(['skipped', 'cancelled', 'superseded', 'bypassed']);

  const memoProofsCount = createSwarmMemo((sw) => {
    if (!sw || typeof sw !== 'object') return 0;
    let count = getTasksMeta(sw.tasks).proofTaskCount + getAccordsProofCount(sw.accords);
    if (sw.nexum_goal_id && sw.nexum_plan_head) count += 1;
    return count;
  });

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
      return memoProofsCount(sw);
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
      ? memoMemberMeta(sw).count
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

  const selectSubtabCountsMemo = (() => {
    let lastInputs = null;
    let lastCounts = ZERO_SUBTAB_COUNTS;
    return function memoSubtabCounts(state) {
      const sid = selectActiveSwarmId(state);
      if (!sid) {
        lastInputs = null;
        lastCounts = ZERO_SUBTAB_COUNTS;
        return ZERO_SUBTAB_COUNTS;
      }
      const activeSw = state.active?.swarm;
      const sw = (activeSw?.swarm_id === sid ? activeSw : state.active?.byId?.[sid]) || null;
      const summary = state.swarms?.summaryById?.[sid] || null;
      const boardState = state.boardBySwarm?.[sid] || null;
      const bbState = state.blackboardBySwarm?.[sid] || null;
      const proofState = state.proofsBySwarm?.[sid] || null;
      if (
        lastInputs &&
        lastInputs[0] === sid &&
        lastInputs[1] === sw &&
        lastInputs[2] === summary &&
        lastInputs[3] === boardState &&
        lastInputs[4] === bbState &&
        lastInputs[5] === proofState
      ) {
        return lastCounts;
      }
      lastInputs = [sid, sw, summary, boardState, bbState, proofState];
      const next = computeSubtabCounts(sid, sw, summary, boardState, bbState, proofState);
      if (shallowEqual(lastCounts, next)) return lastCounts;
      lastCounts = next;
      return next;
    };
  })();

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
  const selectGraphStatePools = (state) => normalizeGraphStatePools(state?.prefs?.graphStatePools);
  const selectUI = (state) => state.ui;
  const selectGraphScope = (state) => state.ui.graphScope || 'swarm';
  const selectWsGraphLayout = (state) => state.ui.wsGraphLayout || 'portals';
  const selectWsGraphFocus = (state) => state.ui.wsGraphFocus || '';

  const memoPendingAttention = createSwarmMemo(
    (sw) => (sw?.attention || []).filter(isActionableAttnSel),
    4,
    (sw) => (sw?.attention || []).map((a) => `${a?.id || ''}:${a?.revision || ''}:${a?.pending ? 1 : 0}`).join(',')
  );

  const selectPendingAttention = createSelector(
    [selectActiveSwarm],
    (sw) => memoPendingAttention(sw)
  );

  function collectTreeSwarmIds(node, out) {
    if (!node || typeof node !== 'object') return;
    if (node.summary?.swarm_id) out.add(String(node.summary.swarm_id));
    for (const ch of (node.children || [])) collectTreeSwarmIds(ch, out);
  }

  const memoLineageOnly = createSwarmMemo(
    (sw) => {
      if (!sw) return { idsKey: '', ids: EMPTY_ARR, ws: '' };
      const idSet = new Set();
      [
        sw.swarm_id, sw.lineage?.root_swarm_id, sw.lineage?.parent_swarm_id,
        ...(sw.lineage?.child_swarm_ids || []),
      ].forEach((v) => {
        const s = String(v || '').trim();
        if (s) idSet.add(s);
      });
      const ids = Array.from(idSet).sort();
      return { idsKey: ids.join(','), ids, ws: sw.workspace_uris?.[0] || '' };
    },
    4,
    (sw) => `${sw.swarm_id || ''}|${sw.lineage?.root_swarm_id || ''}|${sw.lineage?.parent_swarm_id || ''}|${(sw.lineage?.child_swarm_ids || []).join(',')}|${sw.workspace_uris?.[0] || ''}`
  );

  const selectSseStreamFilterParams = (() => {
    let lastArgs = null;
    let lastKey = '';
    let lastOut = null;
    return function memoSseParams(state) {
      const selectedSwarmId = selectSelectedSwarmId(state);
      const chatSwarmId = selectChatSwarmId(state);
      const activeSw = selectActiveSwarm(state);
      const swLin = memoLineageOnly(activeSw);
      const rootId = activeSw?.lineage?.root_swarm_id || activeSw?.swarm_id || '';
      const tree = selectActiveTree(state);
      const wsUri0 = state.workspace.uris?.[0] || '';
      if (
        lastArgs &&
        lastArgs[0] === selectedSwarmId &&
        lastArgs[1] === chatSwarmId &&
        lastArgs[2] === swLin.idsKey &&
        lastArgs[3] === swLin.ws &&
        lastArgs[4] === rootId &&
        lastArgs[5] === tree &&
        lastArgs[6] === wsUri0
      ) {
        return lastOut;
      }
      lastArgs = [selectedSwarmId, chatSwarmId, swLin.idsKey, swLin.ws, rootId, tree, wsUri0];
      const idSet = new Set();
      if (selectedSwarmId) idSet.add(String(selectedSwarmId).trim());
      if (chatSwarmId) idSet.add(String(chatSwarmId).trim());
      for (const s of swLin.ids) idSet.add(s);
      if (tree && (!rootId || tree.summary?.swarm_id === rootId)) collectTreeSwarmIds(tree, idSet);
      const swarmIds = Array.from(idSet).filter(Boolean).sort();
      const rawWs = swLin.ws || wsUri0 || '';
      const nextKey = `${swarmIds.join(',')}|${rawWs}`;
      if (lastOut && nextKey === lastKey) return lastOut;
      lastKey = nextKey;
      lastOut = { swarmIds, rawWs, includeNew: true };
      return lastOut;
    };
  })();

  // --- Scale-Memoized Selectors (1k-member / 800-task swarms) ---

  const selectSwarmVersionKey = createSelector([selectActiveSwarm], (sw) => swarmVersionKey(sw));

  const selectSortedMemberNames = createSelector([selectActiveSwarm], (sw) => memoMemberMeta(sw).sorted);
  const selectSortedMemberNamesKey = createSelector([selectActiveSwarm], (sw) => memoMemberMeta(sw).key);
  const selectSwarmMemberCount = createSelector([selectActiveSwarm], (sw) => memoMemberMeta(sw).count);

  const memoSwarmChromeSig = createSwarmMemo((sw) => {
    if (!sw) return 'none';
    const memSig = getMembersChromeSig(sw.members);
    const taskOrder = sw.task_order || [];
    const taskParts = new Array(taskOrder.length);
    for (let i = 0; i < taskOrder.length; i += 1) {
      const n = taskOrder[i];
      const t = sw.tasks?.[n];
      taskParts[i] = `${n}:${t?.status || ''}:${t?.assignee || ''}:${t?.superseded_from || ''}:${t?.superseded_by?.length || 0}:${t?.bypassed_by_task || ''}:${t?.bypassed_by_gate || ''}`;
    }
    const accordOrder = sw.accord_order || [];
    const accParts = new Array(accordOrder.length);
    for (let i = 0; i < accordOrder.length; i += 1) {
      const id = accordOrder[i];
      const a = sw.accords?.[id];
      const win = a?.outcome?.winning_option_id || a?.gate_resolution?.winning_option_id || '';
      accParts[i] = `${id}:${a?.phase || ''}:${win}`;
    }
    const attnParts = [];
    for (const a of (sw.attention || [])) {
      if (isActionableAttnSel(a)) attnParts.push(`${a.id}:${a.revision}:${a.decision_state}:${a.member_name || ''}:${a.task_name || ''}:${a.kind || ''}`);
    }
    return [
      sw.swarm_id, sw.status || '', sw.archived ? 1 : 0, sw.title || '', sw.created_at || '', sw.board_seq || 0, sw.outcome?.view_token || '',
      sw.is_remote ? 1 : 0, sw.origin_host || '', sw.origin_host_kind || '', sw.history_source || '', sw.synced_at || '',
      sw.coordinator_conversation_id || '', sw.goal_store_mode || '', sw.consensus_mode || '', sw.epoch_height || 0,
      sw.protocol_version || 0, sw.state_root || '', sw.permission_policy || '', sw.default_witness_strategy || '',
      sw.default_witness_count || 0, sw.nexum_goal_id || '', sw.nexum_plan_head || '',
      sw.lineage?.parent_swarm_id || '', sw.lineage?.root_swarm_id || '', sw.lineage?.depth || 0,
      (sw.lineage?.child_swarm_ids || []).join(','),
      memSig, taskParts.join(','), accParts.join(','), attnParts.join(','),
    ].join('|');
  });

  const selectSwarmChromeSig = createSelector([selectActiveSwarm], (sw) => memoSwarmChromeSig(sw));

  const memoSwarmOverviewSig = createSwarmMemo((sw) => {
    if (!sw) return 'none';
    const taskOrder = sw.task_order || [];
    const taskParts = new Array(taskOrder.length);
    for (let i = 0; i < taskOrder.length; i += 1) {
      const n = taskOrder[i];
      const t = sw.tasks?.[n];
      if (!t) { taskParts[i] = n; continue; }
      const revs = t.reviews || [];
      let dissent = 0;
      for (let j = 0; j < revs.length; j += 1) {
        const r = revs[j];
        if (r && (typeof r.dissent === 'boolean' ? r.dissent : String(r.verdict || '').toLowerCase() === 'dissent')) {
          dissent = 1;
          break;
        }
      }
      taskParts[i] = `${n}:${t.status}:${t.assignee || ''}:${t.generation || 1}:${revs.length}:${dissent}:${(t.child_swarm_ids || []).join('+')}:${t.delegated_child_swarm_id || ''}`;
    }
    const accordOrder = sw.accord_order || [];
    const accParts = new Array(accordOrder.length);
    for (let i = 0; i < accordOrder.length; i += 1) {
      const id = accordOrder[i];
      const a = sw.accords?.[id];
      if (!a) { accParts[i] = id; continue; }
      const win = a.outcome?.winning_option_id || a.gate_resolution?.winning_option_id || '';
      const ballots = a.ballots || [];
      let vCount = 0;
      if (ballots.length) {
        const voters = new Set();
        for (let j = 0; j < ballots.length; j += 1) if (ballots[j]?.voter) voters.add(ballots[j].voter);
        vCount = voters.size;
      }
      accParts[i] = `${id}:${a.phase}:${win}:${vCount}`;
    }
    const memSig = getMembersOverviewSig(sw.members);
    const attnParts = [];
    for (const a of (sw.attention || [])) {
      if (isActionableAttnSel(a)) attnParts.push(`${a.id}:${a.member_name || ''}`);
    }
    return [
      sw.swarm_id, sw.status || '', sw.is_remote ? 1 : 0, sw.origin_host || '', sw.goal_purpose || '', sw.constraints || '',
      sw.outcome?.view_token || '', sw.routing?.decisions?.[0]?.id || '',
      taskParts.join(','), accParts.join(','), memSig, attnParts.join(','),
    ].join(';');
  }, 4, (sw) => getMembersOverviewSig(sw?.members));

  const selectSwarmOverviewSig = createSelector([selectActiveSwarm], (sw) => memoSwarmOverviewSig(sw));

  const memoSwarmMembersSig = createSwarmMemo((sw) => {
    if (!sw) return { taskAssignSig: '', memSig: '' };
    const { taskAssignSig } = getTasksMeta(sw.tasks);
    const pendingSet = new Set();
    for (const a of (sw.attention || [])) {
      if (a && a.pending && a.member_name && (a.kind === 'pending_permission' || a.kind === 'pending_question')) {
        pendingSet.add(a.member_name);
      }
    }
    const detailMeta = getMembersDetailMeta(sw.members);
    let memSig = detailMeta.detailNoPendingSig;
    if (pendingSet.size) {
      const memberNames = detailMeta.sorted;
      const prefixes = detailMeta.detailPrefixes;
      const memParts = new Array(memberNames.length);
      for (let i = 0; i < memberNames.length; i += 1) {
        const prefix = prefixes[i];
        memParts[i] = prefix !== null ? `${prefix}${pendingSet.has(memberNames[i]) ? 1 : 0}` : memberNames[i];
      }
      memSig = memParts.join(',');
    }
    return { taskAssignSig, memSig };
  });

  const selectSwarmMembersSig = createSelector([selectActiveSwarm], (sw) => memoSwarmMembersSig(sw));

  const selectSwarmListChromeSig = createSelector(
    [selectSwarmsList],
    (list) => (list || []).map((s) => `${s.swarm_id}:${s.title || ''}:${s.is_remote ? 1 : 0}:${s.origin_host || ''}`).join(',')
  );

  const selectSwarmActiveCount = createSelector(
    [selectSwarmsList],
    (list) => {
      let n = 0;
      for (let i = 0; i < (list || []).length; i += 1) {
        const s = list[i];
        if (s && s.status === 'active' && !s.archived) n += 1;
      }
      return n;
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
    selectGraphStatePools,
    selectUI,
    selectGraphScope,
    selectWsGraphLayout,
    selectWsGraphFocus,
    selectPendingAttention,
    selectSseStreamFilterParams,
    selectSwarmVersionKey,
    selectSortedMemberNames,
    selectSortedMemberNamesKey,
    selectSwarmMemberCount,
    selectSwarmChromeSig,
    selectSwarmOverviewSig,
    selectSwarmMembersSig,
    selectSwarmListChromeSig,
    selectSwarmActiveCount,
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
    touch(k) {
      const key = String(k);
      if (!this.has(key)) return false;
      if (this._ops.readOrder) {
        const order = this._ops.readOrder();
        if (Array.isArray(order) && order[order.length - 1] === key) return true;
      }
      if (typeof this._ops.touch === 'function') {
        this._ops.touch(key);
        return true;
      }
      return false;
    }
    delete(k) {
      const key = String(k);
      if (!this.has(key)) return false;
      this._ops.del(key);
      return true;
    }
    clear() {
      if (this.size > 0) this._ops.clear();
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
      if ((this._ops.readArr() || []).length > 0) {
        if (typeof this._ops.clear === 'function') this._ops.clear();
        else this._ops.writeArr([]);
      }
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
      touch: (k) => storeInstance.dispatch(actions.usageCacheTouch(k)),
      del: (k) => storeInstance.dispatch(actions.usageCacheDelete(k)),
      clear: () => storeInstance.dispatch(actions.usageCacheClear()),
    });
    const childSwarmCacheProxy = new StoreBackedMap({
      readObj: () => st().swarms.childById,
      set: (k, v) => storeInstance.dispatch(actions.childSwarmCached(k, v)),
      del: (k) => storeInstance.dispatch(actions.childSwarmCached(k, null)),
      clear: () => storeInstance.dispatch(actions.childSwarmCacheCleared()),
    });
    const subSwarmExpandedProxy = new StoreBackedMap({
      readObj: () => st().ui.subSwarmExpanded,
      set: (k, v) => storeInstance.dispatch(actions.subSwarmExpandedSet(k, Boolean(v))),
      del: (k) => storeInstance.dispatch(actions.subSwarmExpandedSet(k, null)),
      clear: () => storeInstance.dispatch(actions.subSwarmExpandedCleared()),
    });
    const lastBranchExpandedProxy = new StoreBackedMap({
      readObj: () => st().ui.lastBranchExpanded,
      set: (k, v) => storeInstance.dispatch(actions.lastBranchExpandedSet(k, Boolean(v))),
      del: (k) => storeInstance.dispatch(actions.lastBranchExpandedSet(k, null)),
      clear: () => storeInstance.dispatch(actions.lastBranchExpandedCleared()),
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

    const PREF_KEYS = ['modelIconPack', 'meshPlacementPolicy', 'graphOrientation', 'progressStyle', 'graphBgTheme', 'graphBgTexture', 'graphStatePools', 'plasmaBrightness', 'uiScale'];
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

  delete N._storeInternals;
})(typeof window !== 'undefined' ? window : globalThis);
