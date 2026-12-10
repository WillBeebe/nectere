(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const SVG_NS = 'http://www.w3.org/2000/svg';
  const { trim, glyphIdForBucket, sentenceCase } = N.fmt;

  const RECOVERY_STATUS_RANK = {
    accepted: 4,
    reviewed: 3,
    reported: 2,
    active: 1,
  };

  function extractTaskDeps(task, taskById) {
    const out = [];
    const byName = new Map();
    const record = (rawName, rawOutcome) => {
      const name = String(rawName || '').trim();
      if (!name) return;
      const outcome = String(rawOutcome || '').trim().toLowerCase();
      if (byName.has(name)) {
        const existing = byName.get(name);
        if (!existing.outcome && outcome) existing.outcome = outcome;
        return;
      }
      const entry = { name, outcome };
      byName.set(name, entry);
      out.push(entry);
    };

    for (const d of (task?.pending_deps || [])) {
      if (!d) continue;
      record(d.task_name || d.name || d.input, d.outcome);
    }
    for (const d of (task?.depends_on || [])) {
      if (!d) continue;
      if (typeof d === 'string') {
        record(d, '');
      } else {
        record(d.task_name || d.name || d.input, d.outcome);
      }
    }
    for (const d of (task?.pinned_deps || [])) {
      if (!d) continue;
      const idMatch = (d.TaskID && taskById?.get(d.TaskID)) || (d.task_id && taskById?.get(d.task_id)) || '';
      record(idMatch || d.task_name || d.Input || d.input, d.Outcome || d.outcome);
    }
    return out;
  }

  function normalizeTaskList(input) {
    if (!input) return [];
    if (Array.isArray(input)) {
      return input.filter((t) => t && typeof t === 'object' && t.name);
    }
    const taskMap = (input.tasks && typeof input.tasks === 'object' && !Array.isArray(input.tasks))
      ? input.tasks
      : input;
    if (!taskMap || typeof taskMap !== 'object') return [];

    const out = [];
    const seen = new Set();
    const push = (name, raw) => {
      if (!raw || typeof raw !== 'object') return;
      const key = String(raw.name || name || '').trim();
      if (!key || seen.has(key)) return;
      seen.add(key);
      out.push(raw.name ? raw : { ...raw, name: key });
    };
    if (Array.isArray(input.task_order)) {
      for (const name of input.task_order) push(name, taskMap[name]);
    }
    for (const [name, raw] of Object.entries(taskMap)) {
      push(name, raw);
    }
    return out;
  }

  // Computes immutable-ledger-preserving recovery lineage across swarm tasks:
  // - supersededBy: Map<incompleteTaskName, recoveryTask> for incomplete tasks that have a
  //   downstream recovery task (outcome === 'incomplete') in active/reported/reviewed/accepted
  //   status (preferring accepted > reviewed > reported > active), including chained recoveries.
  // - bypassedBy: Map<waitingDepsTaskName, { supersededTask, recoveryTask, viaTask }> for
  //   waiting_deps tasks transitively blocked solely by superseded incomplete task(s) (never
  //   masking tasks also blocked by an unrecovered incomplete or rejected dependency).
  function computeTaskRecoveryLineage(input) {
    const tasks = normalizeTaskList(input);
    const supersededBy = new Map();
    const bypassedBy = new Map();
    if (!tasks.length) return { supersededBy, bypassedBy };

    const byName = new Map();
    const byId = new Map();
    for (const t of tasks) {
      byName.set(t.name, t);
      if (t.task_id) byId.set(t.task_id, t.name);
    }

    const depsByTask = new Map();
    for (const t of tasks) {
      depsByTask.set(t.name, extractTaskDeps(t, byId));
    }

    const recoveryRank = (t) => RECOVERY_STATUS_RANK[String(t?.status || '').toLowerCase()] || 0;
    const considerRecovery = (parentName, candidate) => {
      const rank = recoveryRank(candidate);
      if (rank <= 0) return false;
      const prev = supersededBy.get(parentName);
      if (!prev || rank > recoveryRank(prev)) {
        supersededBy.set(parentName, candidate);
        return true;
      }
      return false;
    };

    // Pass 1a: Direct recovery children (outcome === 'incomplete', status active/reported/reviewed/accepted).
    for (const t of tasks) {
      if (recoveryRank(t) <= 0) continue;
      for (const dep of (depsByTask.get(t.name) || [])) {
        if (dep.outcome !== 'incomplete' || dep.name === t.name) continue;
        const parent = byName.get(dep.name);
        if (!parent || String(parent.status || '').toLowerCase() !== 'incomplete') continue;
        considerRecovery(parent.name, t);
      }
    }

    // Pass 1b: Chained recovery (e.g. t1 incomplete -> t1b incomplete -> t1c active/accepted).
    for (let iter = 0; iter < tasks.length; iter++) {
      let changed = false;
      for (const t of tasks) {
        if (String(t.status || '').toLowerCase() !== 'incomplete') continue;
        const terminal = supersededBy.get(t.name);
        if (!terminal) continue;
        for (const dep of (depsByTask.get(t.name) || [])) {
          if (dep.outcome !== 'incomplete' || dep.name === t.name) continue;
          const parent = byName.get(dep.name);
          if (!parent || parent.name === terminal.name || String(parent.status || '').toLowerCase() !== 'incomplete') continue;
          if (considerRecovery(parent.name, terminal)) changed = true;
        }
      }
      if (!changed) break;
    }

    // Pass 2a: Identify waiting_deps tasks transitively blocked by an unrecovered incomplete or rejected task.
    const isAcceptedDep = (dep) => !dep.outcome || dep.outcome === 'accepted';
    const unrecoveredBlocked = new Set();
    for (let iter = 0; iter < tasks.length; iter++) {
      let changed = false;
      for (const t of tasks) {
        if (unrecoveredBlocked.has(t.name)) continue;
        if (String(t.status || '').toLowerCase() !== 'waiting_deps') continue;
        const deps = (depsByTask.get(t.name) || []).filter(isAcceptedDep);
        const hitsUnrecovered = deps.some((dep) => {
          if (unrecoveredBlocked.has(dep.name)) return true;
          const up = byName.get(dep.name);
          if (!up) return false;
          const st = String(up.status || '').toLowerCase();
          return st === 'rejected' || (st === 'incomplete' && !supersededBy.has(up.name));
        });
        if (hitsUnrecovered) {
          unrecoveredBlocked.add(t.name);
          changed = true;
        }
      }
      if (!changed) break;
    }

    // Pass 2b: Transitively mark waiting_deps tasks blocked solely by superseded incomplete task(s).
    for (let iter = 0; iter < tasks.length; iter++) {
      let changed = false;
      for (const t of tasks) {
        if (bypassedBy.has(t.name) || unrecoveredBlocked.has(t.name)) continue;
        if (String(t.status || '').toLowerCase() !== 'waiting_deps') continue;
        const deps = (depsByTask.get(t.name) || []).filter(isAcceptedDep);
        if (!deps.length) continue;

        let best = null;
        for (const dep of deps) {
          let cand = null;
          if (supersededBy.has(dep.name)) {
            const supTask = byName.get(dep.name);
            const recTask = supersededBy.get(dep.name);
            if (supTask && recTask) {
              cand = { supersededTask: supTask, recoveryTask: recTask, viaTask: supTask };
            }
          } else if (bypassedBy.has(dep.name)) {
            const prev = bypassedBy.get(dep.name);
            const viaTask = byName.get(dep.name) || prev.viaTask;
            cand = { supersededTask: prev.supersededTask, recoveryTask: prev.recoveryTask, viaTask };
          }
          if (cand && (!best || recoveryRank(cand.recoveryTask) > recoveryRank(best.recoveryTask))) {
            best = cand;
          }
        }
        if (best) {
          bypassedBy.set(t.name, best);
          changed = true;
        }
      }
      if (!changed) break;
    }

    return { supersededBy, bypassedBy };
  }

  function glyphIdForNode(bucket, opts = {}) {
    if (bucket === 'superseded') return 'g-superseded';
    if (bucket === 'bypassed') return 'g-skipped';
    return glyphIdForBucket(bucket, opts);
  }

  function svgEl(tag, attrs = {}) {
    const el = document.createElementNS(SVG_NS, tag);
    for (const [k, v] of Object.entries(attrs)) {
      if (v !== undefined && v !== null) el.setAttribute(k, String(v));
    }
    return el;
  }

  function deriveGroupLabel(nodes) {
    const names = nodes.map((n) => String(n.title || n.id || ''));
    if (!names.length) return 'Group';
    let prefix = names[0];
    for (let i = 1; i < names.length; i++) {
      while (prefix && !names[i].startsWith(prefix)) {
        prefix = prefix.slice(0, -1);
      }
    }
    prefix = prefix.replace(/^t\d*[_-]/i, '').replace(/[_-\d\s]+$/, '').trim();
    if (prefix.length >= 3) return sentenceCase(prefix);
    return 'Parallel tasks';
  }

  function computeDepths(nodes, edges) {
    const byKey = new Map(nodes.map((n) => [n.key, n]));
    const parents = new Map(nodes.map((n) => [n.key, []]));
    for (const e of edges) {
      if (byKey.has(e.from) && byKey.has(e.to) && e.from !== e.to) {
        const list = parents.get(e.to);
        if (!list.includes(e.from)) list.push(e.from);
      }
    }
    const memo = new Map();
    const visit = (key, seen) => {
      if (memo.has(key)) return memo.get(key);
      if (seen.has(key)) return 0;
      seen.add(key);
      let d = 0;
      for (const p of (parents.get(key) || [])) {
        d = Math.max(d, visit(p, seen) + 1);
      }
      seen.delete(key);
      memo.set(key, d);
      return d;
    };
    for (const n of nodes) visit(n.key, new Set());
    return memo;
  }

  function isHotBucket(bucket) {
    return bucket === 'running' || bucket === 'blocked' || bucket === 'failed';
  }

  function rewriteClusteredEdges(edges, remap, keptKeys) {
    const out = [];
    const seen = new Map();
    for (const e of edges) {
      const from = remap.get(e.from) || e.from;
      const to = remap.get(e.to) || e.to;
      if (from === to || !keptKeys.has(from) || !keptKeys.has(to)) continue;
      const key = `${from}->${to}:${e.kind}`;
      const prev = seen.get(key);
      if (prev) {
        if (e.isBranchCondition && !prev.isBranchCondition) {
          prev.isBranchCondition = true;
          prev.label = e.label;
        }
        continue;
      }
      const copy = { ...e, key, from, to };
      seen.set(key, copy);
      out.push(copy);
    }
    return out;
  }

  function clusterGraph(raw, expandedClusters) {
    if (!raw.nodes.length || raw.nodes.length <= 10) {
      return { nodes: raw.nodes.slice(), edges: raw.edges.slice(), hasCollapsed: false };
    }

    let nodes = raw.nodes.slice();
    let edges = raw.edges.slice();
    let hasCollapsed = false;

    // Pass 1: Collapse homogeneous sibling fan-outs (>= 4 rect nodes sharing depth + upstream/downstream sets).
    const depths = computeDepths(nodes, edges);
    const inMap = new Map(nodes.map((n) => [n.key, []]));
    const outMap = new Map(nodes.map((n) => [n.key, []]));
    for (const e of edges) {
      if (inMap.has(e.to) && outMap.has(e.from) && e.from !== e.to) {
        if (!inMap.get(e.to).includes(e.from)) inMap.get(e.to).push(e.from);
        if (!outMap.get(e.from).includes(e.to)) outMap.get(e.from).push(e.to);
      }
    }

    const groups = new Map();
    for (const n of nodes) {
      if (n.shape !== 'rect' || n.dock) continue;
      const sig = `${depths.get(n.key) || 0}|${n.kind}|${inMap.get(n.key).slice().sort().join(',')}|${outMap.get(n.key).slice().sort().join(',')}`;
      if (!groups.has(sig)) groups.set(sig, []);
      groups.get(sig).push(n);
    }

    const remap = new Map();
    const nextNodes = [];
    const consumed = new Set();
    for (const n of nodes) {
      if (consumed.has(n.key)) continue;
      if (n.shape === 'rect' && !n.dock) {
        const sig = `${depths.get(n.key) || 0}|${n.kind}|${inMap.get(n.key).slice().sort().join(',')}|${outMap.get(n.key).slice().sort().join(',')}`;
        const grp = groups.get(sig);
        if (grp && grp.length >= 4) {
          const clusterKey = `cluster:fan:${grp[0].key}`;
          const hot = grp.some((m) => isHotBucket(m.bucket));
          if (!hot && !expandedClusters.has(clusterKey)) {
            hasCollapsed = true;
            const okCount = grp.filter((m) => m.bucket === 'ok').length;
            const waitCount = grp.filter((m) => m.bucket === 'waiting').length;
            const label = deriveGroupLabel(grp);
            const bucket = okCount === grp.length ? 'ok' : waitCount > 0 ? 'waiting' : 'pending';
            const sub = okCount === grp.length
              ? `${okCount}/${grp.length} done`
              : waitCount > 0
                ? `${okCount}/${grp.length} done · ${waitCount} review`
                : `${okCount}/${grp.length} done`;
            nextNodes.push({
              key: clusterKey,
              kind: 'cluster',
              id: clusterKey,
              shape: 'cluster',
              title: `${label} · ${grp.length}`,
              subtitle: sub,
              tooltip: `${label}: ${grp.length} grouped items (${sub}). Click to expand.`,
              bucket,
              children: grp.map((m) => m.key),
            });
            for (const m of grp) {
              consumed.add(m.key);
              remap.set(m.key, clusterKey);
            }
            continue;
          }
        }
      }
      consumed.add(n.key);
      nextNodes.push(n);
    }

    if (remap.size) {
      const kept = new Set(nextNodes.map((n) => n.key));
      nodes = nextNodes;
      edges = rewriteClusteredEdges(edges, remap, kept);
    }

    // Pass 2: Collapse settled linear chains (>= 3 consecutive accepted/completed rect nodes).
    const byKey = new Map(nodes.map((n) => [n.key, n]));
    const cIn = new Map(nodes.map((n) => [n.key, []]));
    const cOut = new Map(nodes.map((n) => [n.key, []]));
    for (const e of edges) {
      if (byKey.has(e.from) && byKey.has(e.to) && e.from !== e.to) {
        if (!cOut.get(e.from).includes(e.to)) cOut.get(e.from).push(e.to);
        if (!cIn.get(e.to).includes(e.from)) cIn.get(e.to).push(e.from);
      }
    }
    const isSettled = (n) => n && n.shape === 'rect' && n.bucket === 'ok' && !n.dock;
    const chainRemap = new Map();
    const chainNodes = [];
    const visited = new Set();

    for (const n of nodes) {
      if (visited.has(n.key)) continue;
      const preds = cIn.get(n.key) || [];
      const succs = cOut.get(n.key) || [];
      const startsChain = isSettled(n) && succs.length === 1 &&
        !(preds.length === 1 && isSettled(byKey.get(preds[0])) && (cOut.get(preds[0]) || []).length === 1);
      if (startsChain) {
        const chain = [n];
        let cur = byKey.get(succs[0]);
        while (cur && !visited.has(cur.key) && isSettled(cur) && (cIn.get(cur.key) || []).length === 1) {
          chain.push(cur);
          const nextSucc = cOut.get(cur.key) || [];
          if (nextSucc.length !== 1) break;
          cur = byKey.get(nextSucc[0]);
        }
        if (chain.length >= 3) {
          const clusterKey = `cluster:chain:${chain[0].key}`;
          if (!expandedClusters.has(clusterKey)) {
            hasCollapsed = true;
            chainNodes.push({
              key: clusterKey,
              kind: 'cluster',
              id: clusterKey,
              shape: 'cluster',
              title: `${chain.length} settled steps`,
              subtitle: `${trim(chain[0].title, 10)} → ${trim(chain[chain.length - 1].title, 10)}`,
              tooltip: `${chain.map((x) => x.title).join(' → ')}. Click to expand.`,
              bucket: 'ok',
              children: chain.map((x) => x.key),
            });
            for (const m of chain) {
              visited.add(m.key);
              chainRemap.set(m.key, clusterKey);
            }
            continue;
          }
        }
      }
      visited.add(n.key);
      chainNodes.push(n);
    }

    if (chainRemap.size) {
      const kept = new Set(chainNodes.map((n) => n.key));
      nodes = chainNodes;
      edges = rewriteClusteredEdges(edges, chainRemap, kept);
    }

    return { nodes, edges, hasCollapsed };
  }

  function buildOrderedLayers(nodes, edges) {
    const depths = computeDepths(nodes, edges);
    const origIdx = new Map(nodes.map((n, i) => [n.key, i]));
    const layers = [];
    for (const n of nodes) {
      const d = depths.get(n.key) || 0;
      if (!layers[d]) layers[d] = [];
      layers[d].push(n);
    }
    const dense = layers.filter((l) => l && l.length);
    const parents = new Map(nodes.map((n) => [n.key, []]));
    const children = new Map(nodes.map((n) => [n.key, []]));
    for (const e of edges) {
      if (parents.has(e.to) && children.has(e.from) && e.from !== e.to) {
        parents.get(e.to).push(e.from);
        children.get(e.from).push(e.to);
      }
    }

    const orderPos = () => {
      const m = new Map();
      for (const layer of dense) {
        layer.forEach((n, idx) => m.set(n.key, idx));
      }
      return m;
    };

    const sortByNeighbors = (layer, neighborMap, posMap) => {
      layer.sort((a, b) => {
        const na = (neighborMap.get(a.key) || []).map((k) => posMap.get(k)).filter((v) => v !== undefined);
        const nb = (neighborMap.get(b.key) || []).map((k) => posMap.get(k)).filter((v) => v !== undefined);
        const ba = na.length ? na.reduce((s, v) => s + v, 0) / na.length : posMap.get(a.key);
        const bb = nb.length ? nb.reduce((s, v) => s + v, 0) / nb.length : posMap.get(b.key);
        if (Math.abs(ba - bb) > 0.01) return ba - bb;
        return (origIdx.get(a.key) || 0) - (origIdx.get(b.key) || 0);
      });
    };

    // Two-pass barycenter crossing reduction.
    for (let pass = 0; pass < 2; pass++) {
      for (let i = 1; i < dense.length; i++) sortByNeighbors(dense[i], parents, orderPos());
      for (let i = dense.length - 2; i >= 0; i--) sortByNeighbors(dense[i], children, orderPos());
    }
    return dense;
  }

  const DOCK_STEM_H = 16;
  const DOCK_GAP = 10;
  const DOCK_STACK_PAD = 8;
  const DOCK_SINGLE_W = 228;
  const DOCK_SINGLE_H = 56;
  const DOCK_TASK_W = 186;
  const DOCK_TASK_H = 64;
  const DOCK_TASK_GAP_X = 20;
  const DOCK_TASK_GAP_Y = 10;
  const DOCK_DRAWER_PAD = 10;
  const DOCK_DRAWER_HDR = 28;
  const DOCK_FOLDED_HDR = 32;
  const DOCK_FOLDED_ROW_H = 28;
  const DOCK_FOLDED_ROW_GAP = 5;

  function measureExpandedBranch(br) {
    const minW = 300;
    if (br.loading && !(br.tasks && br.tasks.length)) {
      return { w: minW, h: DOCK_DRAWER_PAD * 2 + DOCK_DRAWER_HDR + 24, rows: [] };
    }
    const tasks = br.tasks || [];
    if (!tasks.length) {
      const fallback = br.orphanDock ? measureDock(br.orphanDock) : null;
      const bodyW = fallback ? fallback.w : 220;
      const bodyH = fallback ? fallback.h : 22;
      return {
        w: Math.max(minW, bodyW + DOCK_DRAWER_PAD * 2),
        h: DOCK_DRAWER_PAD * 2 + DOCK_DRAWER_HDR + bodyH,
        rows: [],
        orphanMetrics: fallback,
      };
    }
    // Wrap inline tasks into tidy horizontal rows (max 4 per row or <= 740px).
    const rows = [];
    let curRow = [];
    let curW = 0;
    for (const t of tasks) {
      const subM = t.dock ? measureDock(t.dock) : null;
      const fw = Math.max(DOCK_TASK_W, subM ? subM.w : 0);
      const fh = DOCK_TASK_H + (subM ? DOCK_STEM_H + subM.h : 0);
      const nextW = curRow.length ? curW + DOCK_TASK_GAP_X + fw : fw;
      if (curRow.length && (curRow.length >= 4 || nextW > 740)) {
        rows.push(curRow);
        curRow = [];
        curW = 0;
      }
      curRow.push({ task: t, subM, fw, fh });
      curW = curRow.length === 1 ? fw : curW + DOCK_TASK_GAP_X + fw;
    }
    if (curRow.length) rows.push(curRow);

    let maxRowW = 0;
    let bodyH = 0;
    rows.forEach((row, rIdx) => {
      const rw = row.reduce((s, it, i) => s + it.fw + (i > 0 ? DOCK_TASK_GAP_X : 0), 0);
      const rh = Math.max(...row.map((it) => it.fh), DOCK_TASK_H);
      row._w = rw;
      row._h = rh;
      maxRowW = Math.max(maxRowW, rw);
      bodyH += rh + (rIdx > 0 ? DOCK_TASK_GAP_Y : 0);
    });

    const orphanMetrics = br.orphanDock ? measureDock(br.orphanDock) : null;
    if (orphanMetrics) {
      maxRowW = Math.max(maxRowW, orphanMetrics.w);
      bodyH += DOCK_GAP + orphanMetrics.h;
    }

    return {
      w: Math.max(minW, maxRowW + DOCK_DRAWER_PAD * 2),
      h: DOCK_DRAWER_PAD * 2 + DOCK_DRAWER_HDR + bodyH,
      rows,
      orphanMetrics,
    };
  }

  function measureDock(dock) {
    if (!dock) return null;
    const sections = [];
    let maxW = 0;
    let totalH = 0;

    for (const br of (dock.branches || [])) {
      let m;
      if (br.expanded) {
        m = { kind: 'drawer', branch: br, ...measureExpandedBranch(br) };
      } else {
        const layers = br.descendantCount > 1 ? DOCK_STACK_PAD : 4;
        m = { kind: 'single', branch: br, w: DOCK_SINGLE_W, h: DOCK_SINGLE_H + layers, cardH: DOCK_SINGLE_H, stackLayers: br.descendantCount > 1 ? 2 : 1 };
      }
      maxW = Math.max(maxW, m.w);
      totalH += m.h + (sections.length ? DOCK_GAP : 0);
      sections.push(m);
    }

    const folded = dock.foldedDone || [];
    if (folded.length) {
      const open = Boolean(dock.foldedExpanded);
      const rowsH = open
        ? 6 + folded.length * DOCK_FOLDED_ROW_H + Math.max(0, folded.length - 1) * DOCK_FOLDED_ROW_GAP
        : DOCK_STACK_PAD;
      const fw = Math.max(264, maxW);
      const fh = DOCK_FOLDED_HDR + rowsH;
      maxW = Math.max(maxW, fw);
      totalH += fh + (sections.length ? DOCK_GAP : 0);
      sections.push({ kind: 'folded', items: folded, open, w: fw, h: fh });
    }

    if (!sections.length) return null;
    return { w: maxW, h: totalH, sections };
  }

  function computeLayout(nodes, edges, containerW, orientation) {
    const layers = buildOrderedLayers(nodes, edges);
    const pos = new Map();
    const padX = 16;
    const padY = 16;

    if (!layers.length) {
      return { layers, pos, contentW: containerW, contentH: 140 };
    }

    const dockMetrics = new Map();
    for (const n of nodes) {
      if (n.dock) {
        const m = measureDock(n.dock);
        if (m) dockMetrics.set(n.key, m);
      }
    }

    const nodeHeight = (n) => (n.shape === 'cluster' ? 46 : (n.shape === 'rect' && n.dense ? 74 : 54));

    if (orientation === 'LR') {
      const hasBranchLabels = edges.some((e) => e.isBranchCondition && e.label);
      const gapX = hasBranchLabels ? 82 : 44;
      const gapY = 16;
      const cols = Math.max(1, layers.length);
      const availPerCol = Math.floor((containerW - padX * 2 - gapX * (cols - 1)) / cols);
      const baseNodeW = Math.min(212, Math.max(172, availPerCol));
      const denseNodeW = Math.min(224, Math.max(192, availPerCol));
      const nodeWidth = (n) => (n.shape === 'rect' && n.dense ? denseNodeW : baseNodeW);

      const colWidths = layers.map((layer) =>
        Math.max(baseNodeW, ...layer.map((n) => {
          const nw = nodeWidth(n);
          const dm = dockMetrics.get(n.key);
          return dm ? Math.max(nw, dm.w) : nw;
        }))
      );
      const itemHeight = (n) => {
        const bh = nodeHeight(n);
        const dm = dockMetrics.get(n.key);
        return dm ? bh + DOCK_STEM_H + dm.h : bh;
      };
      const colHeights = layers.map((layer) =>
        layer.reduce((sum, n, i) => sum + itemHeight(n) + (i > 0 ? gapY : 0), 0)
      );
      const maxColH = Math.max(...colHeights, 54);
      const totalH = maxColH + padY * 2;
      let curX = padX;
      layers.forEach((layer, cIdx) => {
        const cw = colWidths[cIdx];
        let curY = padY + Math.floor((maxColH - colHeights[cIdx]) / 2);
        layer.forEach((n) => {
          const nw = nodeWidth(n);
          const h = nodeHeight(n);
          const dm = dockMetrics.get(n.key) || null;
          const fh = dm ? h + DOCK_STEM_H + dm.h : h;
          const tx = curX + Math.floor((cw - nw) / 2);
          pos.set(n.key, {
            x: tx,
            y: curY,
            w: nw,
            h,
            fx: curX,
            fy: curY,
            fw: cw,
            fh,
            dockM: dm,
            layer: cIdx,
          });
          curY += fh + gapY;
        });
        curX += cw + gapX;
      });
      const usedW = curX - gapX + padX;
      return { layers, pos, contentW: Math.max(164, usedW), contentH: Math.max(164, totalH + 46) };
    }

    // Top-down (TD): maintain legible card widths (>= 166px non-dense / >= 186px dense so 12px text never cramps).
    const W = Math.max(280, Math.floor(containerW));
    const hasDense = nodes.some((n) => n.shape === 'rect' && n.dense);
    const gapX = 14;
    const gapY = 34;
    const subRowGap = 14;
    const twoUpMin = hasDense ? 418 : 368;
    const maxPerRow = W < twoUpMin ? 1 : W < 590 ? 2 : W < 860 ? 3 : Math.max(4, Math.floor((W - padX * 2 + gapX) / (196 + gapX)));
    let curY = padY;
    let maxRowW = 0;

    layers.forEach((layer, lIdx) => {
      const rows = [];
      for (let i = 0; i < layer.length; i += maxPerRow) {
        rows.push(layer.slice(i, i + maxPerRow));
      }
      rows.forEach((row, rIdx) => {
        const m = row.length;
        const avail = W - padX * 2 - gapX * (m - 1);
        const capW = m === 1 ? Math.min(296, W - padX * 2) : 220;
        const baseW = Math.min(capW, Math.max(166, Math.floor(avail / m)));
        const denseW = Math.min(Math.max(186, capW), Math.max(186, Math.floor(avail / m)));
        const nodeWidth = (n) => (n.shape === 'rect' && n.dense ? denseW : baseW);
        const slotWidths = row.map((n) => {
          const nw = nodeWidth(n);
          const dm = dockMetrics.get(n.key);
          return dm ? Math.max(nw, dm.w) : nw;
        });
        const rowW = slotWidths.reduce((s, sw) => s + sw, 0) + (m - 1) * gapX;
        maxRowW = Math.max(maxRowW, rowW + padX * 2);
        let curX = Math.max(padX, Math.floor((W - rowW) / 2));
        let rowMaxH = 0;
        row.forEach((n, idx) => {
          const sw = slotWidths[idx];
          const nw = nodeWidth(n);
          const h = nodeHeight(n);
          const dm = dockMetrics.get(n.key) || null;
          const fh = dm ? h + DOCK_STEM_H + dm.h : h;
          rowMaxH = Math.max(rowMaxH, fh);
          const tx = curX + Math.floor((sw - nw) / 2);
          pos.set(n.key, {
            x: tx,
            y: curY,
            w: nw,
            h,
            fx: curX,
            fy: curY,
            fw: sw,
            fh,
            dockM: dm,
            layer: lIdx,
          });
          curX += sw + gapX;
        });
        curY += rowMaxH + (rIdx < rows.length - 1 ? subRowGap : 0);
      });
      if (lIdx < layers.length - 1) curY += gapY;
    });

    let minX = Infinity;
    let maxX = 0;
    for (const p of pos.values()) {
      const left = p.fx !== undefined ? p.fx : p.x;
      const right = p.fx !== undefined ? p.fx + p.fw : p.x + p.w;
      if (left < minX) minX = left;
      if (right > maxX) maxX = right;
    }
    if (Number.isFinite(minX) && minX > padX) {
      const shift = minX - padX;
      for (const p of pos.values()) {
        p.x -= shift;
        if (p.fx !== undefined) p.fx -= shift;
      }
      maxX -= shift;
    }

    return {
      layers,
      pos,
      contentW: Math.max(164, maxX + padX),
      contentH: Math.max(164, curY + padY + 46),
    };
  }

  function edgeGeometry(src, dst, orientation) {
    if (orientation === 'LR') {
      const x1 = src.x + src.w;
      const y1 = src.y + src.h / 2;
      const x2 = dst.x - 1;
      const y2 = dst.y + dst.h / 2;
      const dx = Math.max(20, (x2 - x1) * 0.5);
      return {
        d: `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2} ${y2}`,
        lx: (x1 + x2) / 2,
        ly: (y1 + y2) / 2 - 8,
      };
    }
    const x1 = src.x + src.w / 2;
    const y1 = src.y + (src.fh || src.h);
    const x2 = dst.x + dst.w / 2;
    const y2 = dst.y - 1;
    const dy = Math.max(14, Math.abs(y2 - y1) * 0.48);
    return {
      d: `M ${x1} ${y1} C ${x1} ${y1 + dy}, ${x2} ${y2 - dy}, ${x2} ${y2}`,
      lx: (x1 + x2) / 2,
      ly: (y1 + y2) / 2,
    };
  }

  function populateGlyphHost(host, glyphId) {
    while (host.firstChild) host.removeChild(host.firstChild);
    if (glyphId === 'g-running') {
      host.appendChild(svgEl('circle', {
        cx: 6, cy: 6, r: 4.1, fill: 'none', stroke: 'currentColor', 'stroke-width': 1.35, opacity: 0.24,
      }));
      host.appendChild(svgEl('path', {
        class: 'glyph-spinner-arc',
        d: 'M6 1.9A4.1 4.1 0 1 1 2.2 7.5',
        fill: 'none', stroke: 'currentColor', 'stroke-width': 1.6, 'stroke-linecap': 'round',
      }));
      host.appendChild(svgEl('circle', {
        class: 'glyph-spinner-static', cx: 6, cy: 6, r: 1.8, fill: 'currentColor',
      }));
      return;
    }
    if (glyphId === 'g-superseded') {
      host.appendChild(svgEl('path', {
        d: 'M2.5 3.2V6.6C2.5 7.4 3.1 8 3.9 8H9.2',
        fill: 'none', stroke: 'currentColor', 'stroke-width': 1.45, 'stroke-linecap': 'round', 'stroke-linejoin': 'round',
      }));
      host.appendChild(svgEl('path', {
        d: 'M7.1 5.8L9.5 8L7.1 10.2',
        fill: 'none', stroke: 'currentColor', 'stroke-width': 1.45, 'stroke-linecap': 'round', 'stroke-linejoin': 'round',
      }));
      return;
    }
    const use = svgEl('use', { width: 12, height: 12 });
    use.setAttribute('href', `#${glyphId}`);
    host.appendChild(use);
  }

  const NUM_GLYPHS_3X5 = {
    0: [7, 5, 5, 5, 7],
    1: [2, 6, 2, 2, 7],
    2: [7, 1, 7, 4, 7],
    3: [7, 1, 7, 1, 7],
    4: [5, 5, 7, 1, 1],
    5: [7, 4, 7, 1, 7],
    6: [7, 4, 7, 5, 7],
    7: [7, 1, 1, 1, 1],
    8: [7, 5, 7, 5, 7],
    9: [7, 5, 7, 1, 7],
  };

  function bitmapNumPath(numStr, startX, startY, s = 0.8) {
    const str = String(numStr == null ? '' : numStr).trim();
    if (!str) return '';
    let d = '';
    let cx = startX;
    for (let i = 0; i < str.length; i++) {
      const rows = NUM_GLYPHS_3X5[str[i]];
      if (!rows) continue;
      for (let r = 0; r < 5; r++) {
        const bits = rows[r];
        for (let c = 0; c < 3; c++) {
          if (bits & (1 << (2 - c))) {
            const px = (cx + c * s).toFixed(2);
            const py = (startY + r * s).toFixed(2);
            d += `M${px},${py}h${s}v${s}h-${s}z`;
          }
        }
      }
      cx += 4 * s;
    }
    return d;
  }

  function novaPath(cx, cy, r, pinch = 0.27) {
    const d = r * pinch * Math.SQRT1_2;
    return [
      'M', cx, cy - r,
      'L', (cx + d).toFixed(2), (cy - d).toFixed(2),
      'L', cx + r, cy,
      'L', (cx + d).toFixed(2), (cy + d).toFixed(2),
      'L', cx, cy + r,
      'L', (cx - d).toFixed(2), (cy + d).toFixed(2),
      'L', cx - r, cy,
      'L', (cx - d).toFixed(2), (cy - d).toFixed(2), 'Z',
    ].join(' ');
  }

  function boltPath(x, y, w, h) {
    const p = (fx, fy) => `${(x + fx * w).toFixed(2)},${(y + fy * h).toFixed(2)}`;
    return `M${p(0.58, 0)} L${p(0, 0.56)} L${p(0.45, 0.56)} L${p(0.36, 1)} L${p(1, 0.42)} L${p(0.54, 0.42)}Z`;
  }

  // Vector stroke glyphs (box 0..w x 0..8.4) used whenever a badge is scaled below 1:1
  // (e.g. <=18px dock cards) so zero <text> nodes ever render below 12px effective size.
  const VECTOR_SYMBOL_GLYPHS = {
    A: { w: 5.8, d: 'M0.4,8.2 L2.9,0.2 L5.4,8.2 M1.2,5.6 H4.6' },
    B: { w: 5.4, d: 'M0.5,0.2 V8.2 H3.4 C4.7,8.2 5.1,7.3 5.1,6.2 C5.1,5.0 4.5,4.1 3.2,4.1 H0.5 M0.5,0.2 H3.2 C4.4,0.2 4.9,1.0 4.9,2.1 C4.9,3.2 4.3,4.1 3.2,4.1' },
    C: { w: 5.4, d: 'M5.0,1.4 C4.5,0.5 3.6,0.2 2.7,0.2 C1.1,0.2 0.3,1.8 0.3,4.2 C0.3,6.6 1.1,8.2 2.7,8.2 C3.7,8.2 4.6,7.8 5.0,6.9' },
    E: { w: 5.0, d: 'M4.6,0.2 H0.5 V8.2 H4.7 M0.5,4.1 H4.0' },
    G: { w: 5.8, d: 'M5.1,1.4 C4.6,0.5 3.7,0.2 2.8,0.2 C1.1,0.2 0.3,1.8 0.3,4.2 C0.3,6.6 1.1,8.2 2.9,8.2 C4.2,8.2 5.2,7.3 5.2,5.8 V4.5 H3.1' },
    H: { w: 5.4, d: 'M0.5,0.2 V8.2 M4.9,0.2 V8.2 M0.5,4.1 H4.9' },
    K: { w: 5.4, d: 'M0.5,0.2 V8.2 M4.9,0.3 L0.7,4.3 L5.0,8.2' },
    L: { w: 4.6, d: 'M0.5,0.2 V8.2 H4.4' },
    N: { w: 5.6, d: 'M0.5,8.2 V0.2 L5.1,8.2 V0.2' },
    S: { w: 5.2, d: 'M4.7,1.4 C4.3,0.5 3.5,0.2 2.5,0.2 C1.2,0.2 0.4,1.0 0.4,2.1 C0.4,3.3 1.4,3.8 2.7,4.2 C4.1,4.6 4.9,5.2 4.9,6.3 C4.9,7.5 3.9,8.2 2.5,8.2 C1.4,8.2 0.6,7.7 0.3,6.8' },
    T: { w: 5.4, d: 'M0.3,0.2 H5.1 M2.7,0.2 V8.2' },
    X: { w: 5.4, d: 'M0.4,0.2 L5.0,8.2 M5.0,0.2 L0.4,8.2' },
    a: { w: 4.6, d: 'M0.8,3.4 C1.4,2.7 2.4,2.5 3.2,2.8 C3.9,3.1 4.2,3.8 4.2,4.8 V8.2 M4.2,5.2 C2.9,5.0 0.4,5.2 0.4,6.7 C0.4,7.8 1.3,8.3 2.3,8.2 C3.2,8.1 3.8,7.6 4.2,6.9' },
    e: { w: 4.8, d: 'M0.4,5.4 H4.5 C4.5,3.7 3.6,2.6 2.4,2.6 C1.1,2.6 0.3,3.8 0.3,5.4 C0.3,7.2 1.2,8.2 2.6,8.2 C3.5,8.2 4.1,7.8 4.5,7.2' },
    g: { w: 4.8, d: 'M4.3,2.7 V7.9 C4.3,9.5 3.4,10.2 2.1,10.2 C1.3,10.2 0.7,9.8 0.4,9.2 M4.3,5.2 C4.3,3.7 3.4,2.6 2.2,2.6 C1.0,2.6 0.3,3.7 0.3,5.3 C0.3,6.9 1.0,7.9 2.2,7.9 C3.2,7.9 3.9,7.2 4.3,6.1' },
    i: { w: 2.0, d: 'M1.0,2.8 V8.2 M1.0,0.4 V0.7' },
    r: { w: 3.4, d: 'M0.6,2.7 V8.2 M0.6,4.5 C1.1,3.2 2.0,2.6 3.1,2.7' },
  };

  function vectorSymbolPaths(text, cx, baselineY) {
    const str = String(text || '').trim();
    const specs = [];
    for (let i = 0; i < str.length; i++) {
      const g = VECTOR_SYMBOL_GLYPHS[str[i]];
      if (g) specs.push(g);
    }
    if (!specs.length) specs.push(VECTOR_SYMBOL_GLYPHS.E);
    const gap = 1.6;
    const totalW = specs.reduce((s, g, idx) => s + g.w + (idx > 0 ? gap : 0), 0);
    let x = cx - totalW / 2;
    const y = baselineY - 8.4;
    const out = [];
    for (let i = 0; i < specs.length; i++) {
      out.push({ d: specs[i].d, x, y });
      x += specs[i].w + gap;
    }
    return out;
  }

  function populateModelBadge(host, badge, opts = {}) {
    if (!host) return { w: 0, h: 0 };
    while (host.firstChild) host.removeChild(host.firstChild);
    if (!badge || (!badge.fullLabel && !badge.text)) {
      host.removeAttribute('data-model-tone');
      host.style.display = 'none';
      return { w: 0, h: 0 };
    }

    const isDock = opts.variant === 'dock';
    const clsPfx = isDock ? 'dock-task-model-' : 'node-model-';
    const tone = badge.tone || '3p';
    const maxH = opts.maxHeight > 0 ? opts.maxHeight : 0;
    const useVectorText = Boolean(isDock || (maxH && maxH < 24));
    host.setAttribute('data-model-tone', tone);
    host.style.display = '';

    const tip = svgEl('title');
    tip.textContent = badge.fullLabel ? `Model: ${badge.fullLabel}` : String(badge.text || '');
    host.appendChild(tip);

    const elems = [];
    const add = (tag, attrs, txt) => {
      const el = svgEl(tag, attrs);
      if (txt !== undefined) el.textContent = txt;
      elems.push(el);
      return el;
    };
    const appendVectorSymbol = (text, cx, baselineY) => {
      for (const item of vectorSymbolPaths(text, cx, baselineY)) {
        add('path', {
          class: `${clsPfx}orbit`,
          d: item.d,
          transform: `translate(${item.x.toFixed(2)},${item.y.toFixed(2)})`,
          fill: 'none',
          'stroke-width': 1.65,
          'stroke-linecap': 'round',
          'stroke-linejoin': 'round',
          style: 'stroke:var(--model-ink,currentColor)',
        });
      }
    };
    const orbit = (r, sw, op) => add('circle', {
      class: `${clsPfx}orbit`,
      cx: 12,
      cy: 12,
      r,
      'stroke-width': sw,
      opacity: op,
    });
    const dot = (cx, cy, r) => add('circle', {
      class: `${clsPfx}glyph`,
      cx,
      cy,
      r,
    });
    const particleSym = (ex, ey, gx) => {
      if (useVectorText) appendVectorSymbol('g', gx, 15.8);
      else add('text', { class: `${clsPfx}symbol`, x: gx, y: 15.8, 'text-anchor': 'middle' }, 'g');
    };

    let rawW;
    let rawH;
    const kind = (opts.pillMode || badge.kind === 'pill') ? 'pill' : badge.kind;
    if (kind === 'pill') {
      const txt = badge.text || N.fmt?.compactModelTag?.(badge.fullLabel, N.state?.models) || 'model';
      rawW = isDock
        ? Math.max(30, Math.min(58, Math.round(txt.length * 7.2 + 10)))
        : Math.max(32, Math.min(62, Math.round(txt.length * 7.2 + 12)));
      rawH = isDock ? 17 : 18;
      add('rect', { class: `${clsPfx}bg`, width: rawW, height: rawH, rx: isDock ? 4 : 5 });
      add('text', {
        class: `${clsPfx}text`,
        x: rawW / 2,
        y: isDock ? 12.5 : 13,
        'text-anchor': 'middle',
      }, txt);
    } else if (badge.pack === 'physics') {
      if (kind === 'pro') {
        rawW = 24;
        rawH = 24;
        add('polygon', { class: `${clsPfx}bg`, points: '7,1.1 17,1.1 22.9,7 22.9,17 17,22.9 7,22.9 1.1,17 1.1,7' });
        add('ellipse', { class: `${clsPfx}orbit`, cx: 12, cy: 12, rx: 8.4, ry: 3.6, 'stroke-width': 0.9, opacity: 0.72, transform: 'rotate(-35 12 12)' });
        add('ellipse', { class: `${clsPfx}orbit`, cx: 12, cy: 12, rx: 8.4, ry: 3.6, 'stroke-width': 0.9, opacity: 0.72, transform: 'rotate(35 12 12)' });
        add('path', { class: `${clsPfx}glyph`, d: novaPath(12, 12, 4.4, 0.27) });
      } else if (kind === 'flash-next') {
        rawW = 28;
        rawH = 22;
        add('polygon', { class: `${clsPfx}bg`, points: '5.5,1.1 26.9,1.1 22.5,20.9 1.1,20.9' });
        add('circle', { class: `${clsPfx}orbit`, cx: 14, cy: 11, r: 7.2, 'stroke-width': 0.85, 'stroke-dasharray': '2.4 2', opacity: 0.68 });
        add('path', { class: `${clsPfx}glyph`, d: boltPath(9.6, 4.0, 9.0, 14.0) });
      } else if (kind === 'particle') {
        rawW = 24;
        rawH = 24;
        add('circle', { class: `${clsPfx}bg`, cx: 12, cy: 12, r: 10.8 });
        add('ellipse', { class: `${clsPfx}orbit`, cx: 12, cy: 12, rx: 9.5, ry: 4.0, 'stroke-width': 0.9, opacity: 0.72, transform: 'rotate(-28 12 12)' });
        particleSym(10.4, 16.2, 12);
      } else {
        rawW = 24;
        rawH = 24;
        add('rect', { class: `${clsPfx}bg`, x: 0.6, y: 0.6, width: 22.8, height: 22.8, rx: 5 });
        if (badge.key === 'h') {
          orbit(7.2, 1.0, 0.75);
          dot(12, 12, 2.6);
          dot(17.1, 6.9, 1.9);
        } else if (badge.key === 'ne' || badge.key === 'c') {
          const r2 = badge.key === 'ne' ? 8.2 : 8.1;
          orbit(4.8, 0.9, 0.65);
          orbit(r2, 0.9, 0.78);
          dot(12, 12, badge.key === 'ne' ? 2.1 : 2.2);
          [[12, 12 - r2], [12 + r2, 12], [12, 12 + r2], [12 - r2, 12]].forEach(([dx, dy]) => dot(dx, dy, 1.35));
        } else {
          orbit(4.1, 0.85, 0.6);
          orbit(6.5, 0.85, 0.7);
          orbit(9.0, 0.85, 0.8);
          dot(12, 12, 1.8);
        }
      }
    } else if (kind === 'pro') {
      rawW = 24;
      rawH = 24;
      add('polygon', { class: `${clsPfx}bg`, points: '7,1.1 17,1.1 22.9,7 22.9,17 17,22.9 7,22.9 1.1,17 1.1,7' });
      add('polygon', { class: `${clsPfx}sheen`, points: '8.1,3.2 15.9,3.2 20.8,8.1 20.8,15.9 15.9,20.8 8.1,20.8 3.2,15.9 3.2,8.1', 'stroke-width': 0.75, opacity: 0.42 });
      add('path', { class: `${clsPfx}glyph`, d: novaPath(12, 12, 6.0, 0.27) });
    } else if (kind === 'flash-next') {
      rawW = 29;
      rawH = 22;
      add('polygon', { class: `${clsPfx}bg`, points: '5.8,1.1 27.9,1.1 23.2,20.9 1.1,20.9' });
      add('line', { class: `${clsPfx}orbit`, x1: 5.0, y1: 8.0, x2: 9.4, y2: 8.0, 'stroke-width': 1.35, 'stroke-linecap': 'round', opacity: 0.62 });
      add('line', { class: `${clsPfx}orbit`, x1: 3.8, y1: 12.5, x2: 8.4, y2: 12.5, 'stroke-width': 1.35, 'stroke-linecap': 'round', opacity: 0.45 });
      add('path', { class: `${clsPfx}glyph`, d: boltPath(10.6, 3.6, 10.2, 14.8) });
    } else if (kind === 'particle') {
      rawW = 24;
      rawH = 24;
      add('circle', { class: `${clsPfx}bg`, cx: 12, cy: 12, r: 10.8 });
      add('circle', { class: `${clsPfx}sheen`, cx: 12, cy: 12, r: 9.0, opacity: 0.24 });
      particleSym(10.2, 16.4, 12);
    } else {
      rawW = 26;
      rawH = 24;
      add('rect', { class: `${clsPfx}bg`, x: 0.6, y: 0.6, width: 24.8, height: 22.8, rx: 5 });
      add('rect', { class: `${clsPfx}sheen`, x: 2.2, y: 2.2, width: 21.6, height: 19.6, rx: 3.5, opacity: 0.24 });
      const numPath = bitmapNumPath(badge.atomicNum, 3.3, 3.1, 0.8);
      if (numPath) add('path', { class: `${clsPfx}num`, d: numPath });
      if (useVectorText) {
        appendVectorSymbol(badge.symbol || 'E', 13.6, 17.8);
      } else {
        add('text', { class: `${clsPfx}symbol`, x: 13.6, y: 17.8, 'text-anchor': 'middle' }, badge.symbol || 'E');
      }
    }

    if (maxH && rawH > maxH) {
      const scale = maxH / rawH;
      const art = svgEl('g', { transform: `scale(${scale.toFixed(4)})` });
      for (const el of elems) art.appendChild(el);
      host.appendChild(art);
      return { w: Number((rawW * scale).toFixed(2)), h: maxH, rawW, rawH, scale };
    }
    for (const el of elems) host.appendChild(el);
    return { w: rawW, h: rawH, rawW, rawH, scale: 1 };
  }

  function hexPoints(w, h, inset = 0) {
    const c = 11;
    const x0 = inset;
    const y0 = inset;
    const x1 = w - inset;
    const y1 = h - inset;
    const ym = h / 2;
    return `${x0 + c},${y0} ${x1 - c},${y0} ${x1},${ym} ${x1 - c},${y1} ${x0 + c},${y1} ${x0},${ym}`;
  }

  function populateWitnessPips(host, pips, rightX, cy) {
    while (host.firstChild) host.removeChild(host.firstChild);
    const list = Array.isArray(pips) ? pips : [];
    if (!list.length) {
      host.style.display = 'none';
      return 0;
    }
    const pitch = 11;
    const totalW = list.length * pitch;
    const startX = rightX - (list.length - 1) * pitch - 3.5;
    host.setAttribute('transform', `translate(${startX},${cy})`);
    host.style.display = '';
    list.forEach((p, idx) => {
      const state = p?.state || 'pending';
      const c = svgEl('circle', {
        class: 'node-wit-pip',
        cx: idx * pitch,
        cy: 0,
        r: 3.5,
        'data-verdict': state,
      });
      const tip = svgEl('title');
      tip.textContent = `@${p?.name || 'witness'}: ${state}`;
      c.appendChild(tip);
      host.appendChild(c);
    });
    return totalW + 4;
  }

  function populateMetaLine(el, durationLabel, genLabel, isRetry, genClass) {
    while (el.firstChild) el.removeChild(el.firstChild);
    const dur = durationLabel || '';
    const gen = genLabel || '';
    if (dur && gen) {
      el.appendChild(document.createTextNode(`${dur} · `));
      const ts = svgEl('tspan', { class: `${genClass}${isRetry ? ' is-retry' : ''}` });
      ts.textContent = gen;
      el.appendChild(ts);
    } else if (dur) {
      el.textContent = dur;
    } else if (gen) {
      const ts = svgEl('tspan', { class: `${genClass}${isRetry ? ' is-retry' : ''}` });
      ts.textContent = gen;
      el.appendChild(ts);
    }
  }

  function createNodeElement(node, box, markerPrefix) {
    const isDense = node.shape === 'rect' && Boolean(node.dense);
    const g = svgEl('g', {
      class: isDense ? 'g-node is-dense' : 'g-node',
      role: 'button',
      tabindex: '-1',
      'data-node-key': node.key,
      'data-kind': node.kind,
      'data-id': node.id,
      transform: `translate(${box.x},${box.y})`,
    });
    const tip = svgEl('title');
    g.appendChild(tip);

    if (node.shape === 'cluster') {
      g.appendChild(svgEl('rect', {
        class: 'node-stack', x: 4, y: 4, width: box.w - 8, height: box.h, rx: 10,
      }));
      g.appendChild(svgEl('rect', {
        class: 'node-bg', width: box.w, height: box.h, rx: 10,
      }));
      g.appendChild(svgEl('rect', {
        class: 'node-echo', x: -2, y: -2, width: box.w + 4, height: box.h + 4, rx: 12,
      }));
    } else if (node.shape === 'hex') {
      g.appendChild(svgEl('polygon', {
        class: 'node-bg', points: hexPoints(box.w, box.h, 0),
      }));
      g.appendChild(svgEl('polygon', {
        class: 'node-echo', points: hexPoints(box.w, box.h, -2),
      }));
    } else {
      const clipId = `${markerPrefix}-clip-${node.key.replace(/[^a-zA-Z0-9_-]/g, '_')}`;
      const cp = svgEl('clipPath', { id: clipId });
      cp.appendChild(svgEl('rect', { width: box.w, height: box.h, rx: 7 }));
      g.appendChild(cp);
      g.appendChild(svgEl('rect', {
        class: 'node-bg', width: box.w, height: box.h, rx: 7,
      }));
      g.appendChild(svgEl('rect', {
        class: 'node-accent', x: 0, y: 0, width: 3, height: box.h, 'clip-path': `url(#${clipId})`,
      }));
      g.appendChild(svgEl('rect', {
        class: 'node-echo', x: -2, y: -2, width: box.w + 4, height: box.h + 4, rx: 9,
      }));
    }

    const leftPad = node.shape === 'hex' ? 17 : 12;
    const glyphHost = svgEl('g', {
      class: 'node-glyph',
      transform: `translate(${leftPad}, ${node.shape === 'cluster' ? 11 : (isDense ? 10 : 13)})`,
    });
    g.appendChild(glyphHost);

    const textX = leftPad + 18;
    const titleEl = svgEl('text', {
      class: 'node-title',
      x: textX,
      y: node.shape === 'cluster' ? 21 : (isDense ? 20 : 23),
    });
    const subEl = svgEl('text', {
      class: 'node-sub',
      x: textX,
      y: node.shape === 'cluster' ? 37 : (isDense ? 38 : 41),
    });
    g.appendChild(titleEl);
    g.appendChild(subEl);

    let hopEl = null;
    let tokenEl = null;
    let modelPillEl = null;
    let witPipsEl = null;
    let footerTokEl = null;
    let hostPillEl = null;
    let hostBg = null;
    let hostTxt = null;
    let hostTip = null;
    let footerMetaEl = null;
    let subBadgeEl = null;
    let subBadgeBg = null;
    let subBadgeTxt = null;
    if (node.shape === 'rect') {
      modelPillEl = svgEl('g', {
        class: 'node-model-pill',
        style: 'display:none',
      });
      g.appendChild(modelPillEl);

      if (isDense) {
        witPipsEl = svgEl('g', { class: 'node-wit-pips', style: 'display:none' });
        g.appendChild(witPipsEl);

        g.appendChild(svgEl('line', {
          class: 'node-footer-line',
          x1: 10,
          y1: 49,
          x2: box.w - 10,
          y2: 49,
        }));
        footerTokEl = svgEl('text', {
          class: 'node-footer-tok',
          x: 12,
          y: 64,
        });
        hostPillEl = svgEl('g', {
          class: 'node-host-pill',
          style: 'display:none',
        });
        hostTip = svgEl('title');
        hostBg = svgEl('rect', { class: 'node-host-bg', width: 48, height: 17, rx: 4 });
        hostTxt = svgEl('text', { class: 'node-host-text', x: 6, y: 12.5 });
        hostPillEl.appendChild(hostTip);
        hostPillEl.appendChild(hostBg);
        hostPillEl.appendChild(hostTxt);
        footerMetaEl = svgEl('text', {
          class: 'node-footer-meta',
          x: box.w - 10,
          y: 64,
          'text-anchor': 'end',
        });
        g.appendChild(footerTokEl);
        g.appendChild(hostPillEl);
        g.appendChild(footerMetaEl);
      } else {
        tokenEl = svgEl('text', {
          class: 'node-token',
          x: box.w - 10,
          y: 23,
          'text-anchor': 'end',
          style: 'display:none',
        });
        g.appendChild(tokenEl);
      }

      hopEl = svgEl('g', {
        class: 'node-hop',
        role: 'button',
        tabindex: '-1',
        'data-hop-conv': '',
        transform: `translate(${box.w - 29},5)`,
        style: 'display:none',
      });
      const hopTip = svgEl('title');
      hopTip.textContent = 'Open chat';
      hopEl.appendChild(hopTip);
      hopEl.appendChild(svgEl('rect', { class: 'node-hop-bg', width: 24, height: 24, rx: 5 }));
      hopEl.appendChild(svgEl('path', { class: 'node-hop-arrow', d: 'M8.5 15.5L15.5 8.5M10 8.5H15.5V14' }));
      g.appendChild(hopEl);

      subBadgeEl = svgEl('g', {
        class: 'node-subswarm-badge',
        role: 'button',
        tabindex: '-1',
        'data-subswarm-id': '',
        style: 'display:none',
      });
      const subTip = svgEl('title');
      subTip.textContent = 'Open child swarm';
      subBadgeBg = svgEl('rect', { class: 'subswarm-badge-bg', width: 48, height: 18, rx: 9 });
      subBadgeTxt = svgEl('text', { class: 'subswarm-badge-text', x: 7, y: 13 });
      subBadgeEl.appendChild(subTip);
      subBadgeEl.appendChild(subBadgeBg);
      subBadgeEl.appendChild(subBadgeTxt);
      g.appendChild(subBadgeEl);
    }

    g._refs = {
      isDense,
      tip,
      glyphHost,
      titleEl,
      subEl,
      hopEl,
      tokenEl,
      modelPillEl,
      witPipsEl,
      footerTokEl,
      hostPillEl,
      hostBg,
      hostTxt,
      hostTip,
      footerMetaEl,
      subBadgeEl,
      subBadgeBg,
      subBadgeTxt,
      boxW: box.w,
      textW: box.w - textX - (node.shape === 'hex' ? 14 : 10),
      glyphId: '',
      modelBadgeSig: '',
      modelBadgeW: 0,
      modelBadgeH: 0,
    };
    return g;
  }

  function createEdgeElement(edge, geom, markerId) {
    const g = svgEl('g', {
      class: 'g-edge',
      'data-edge-key': edge.key,
      'data-edge-kind': edge.kind,
    });
    const path = svgEl('path', {
      d: geom.d,
      'marker-end': `url(#${markerId})`,
    });
    g.appendChild(path);

    let lblGroup = null;
    if (edge.label) {
      lblGroup = svgEl('g', {
        class: `edge-label-group${edge.isBranchCondition ? ' is-branch' : ''}`,
        'data-edge-label-key': edge.key,
      });
      const txt = trim(edge.label, 18);
      const pillW = Math.max(36, txt.length * 6.8 + 14);
      const bg = svgEl('rect', {
        class: 'edge-label-bg',
        x: geom.lx - pillW / 2,
        y: geom.ly - 10,
        width: pillW,
        height: 20,
        rx: 10,
      });
      const text = svgEl('text', {
        class: 'edge-label-text',
        x: geom.lx,
        y: geom.ly + 4,
        'text-anchor': 'middle',
      });
      text.textContent = txt;
      lblGroup.appendChild(bg);
      lblGroup.appendChild(text);
    }
    g._refs = { path, lblGroup };
    return g;
  }

  function makeDockHopButton(x, y, swarmId, titleText) {
    const hop = svgEl('g', {
      class: 'dock-hop',
      role: 'button',
      tabindex: '-1',
      'data-subswarm-id': swarmId,
      transform: `translate(${x},${y})`,
      'aria-label': `Open child swarm ${titleText || swarmId}`,
    });
    const tip = svgEl('title');
    tip.textContent = `Open ${titleText || swarmId}`;
    hop.appendChild(tip);
    hop.appendChild(svgEl('rect', { class: 'dock-hop-bg', width: 20, height: 20, rx: 4 }));
    hop.appendChild(svgEl('path', { class: 'dock-hop-arrow', d: 'M6.5 13.5L13.5 6.5M8 6.5H13.5V12' }));
    return hop;
  }

  function appendDockStem(parent, cx, y0, h, bucket) {
    const g = svgEl('g', { class: 'dock-stem', 'data-bucket': bucket || 'ok' });
    g.appendChild(svgEl('path', {
      d: `M ${cx} ${y0} V ${y0 + h - 4}`,
      'stroke-dasharray': '3 2.5',
    }));
    g.appendChild(svgEl('path', {
      class: 'dock-stem-head',
      d: `M ${cx - 3.8} ${y0 + h - 6.5} L ${cx} ${y0 + h - 1.5} L ${cx + 3.8} ${y0 + h - 6.5}`,
    }));
    parent.appendChild(g);
  }

  function makeDockChevron(x, y, isOpen) {
    const g = svgEl('g', { transform: `translate(${x},${y})` });
    g.appendChild(svgEl('path', {
      class: isOpen ? 'dock-chevron is-open' : 'dock-chevron',
      d: 'M 4 2.5 L 8.5 6 L 4 9.5',
    }));
    return g;
  }

  function makeDockDepthPill(x, y, depthTxt) {
    const txt = String(depthTxt || '');
    const pillW = Math.max(30, Math.round(txt.length * 6.8 + 12));
    const g = svgEl('g', {
      class: 'dock-depth-pill',
      transform: `translate(${x},${y})`,
    });
    g.appendChild(svgEl('rect', { class: 'dock-depth-bg', width: pillW, height: 18, rx: 9 }));
    const t = svgEl('text', { class: 'dock-depth-text', x: pillW / 2, y: 13, 'text-anchor': 'middle' });
    t.textContent = txt;
    g.appendChild(t);
    return { el: g, w: pillW };
  }

  function dockGlyphColor(bucket) {
    if (bucket === 'running' || bucket === 'waiting') return 'var(--info-fg)';
    if (bucket === 'ok') return 'var(--ok-fg)';
    if (bucket === 'blocked') return 'var(--warn-fg)';
    if (bucket === 'failed') return 'var(--err-fg)';
    if (bucket === 'superseded') return 'var(--superseded-fg, var(--ink-muted))';
    return 'var(--ink-muted)';
  }

  function renderDockInto(container, dock, metrics, ox, oy, parentBucket) {
    if (!dock || !metrics) return;
    let curY = oy;
    const centerX = ox + metrics.w / 2;

    for (const sec of metrics.sections) {
      const sx = Math.round(centerX - sec.w / 2);
      if (sec.kind === 'single') {
        const br = sec.branch;
        const g = svgEl('g', {
          class: 'dock-single',
          role: 'button',
          tabindex: '-1',
          'data-bucket': br.bucket || parentBucket || 'ok',
          'data-dock-toggle': br.swarmId,
          transform: `translate(${sx},${curY})`,
          'aria-label': `Expand child swarm ${br.title} (${br.depthLabel}, ${br.statLabel})`,
        });
        const tip = svgEl('title');
        tip.textContent = `${br.title} (${br.depthLabel}) — ${br.statLabel}${br.tokenLabel ? ` · ${br.tokenLabel} tok` : ''}${br.durationLabel ? ` · ${br.durationLabel}` : ''}${br.witnessSummary ? ` · ${br.witnessSummary}` : ''}\nClick to expand inline; click ↗ to focus swarm.`;
        g.appendChild(tip);

        if (sec.stackLayers >= 2) {
          g.appendChild(svgEl('rect', { class: 'dock-stack-layer is-deep', x: 6, y: 8, width: sec.w - 12, height: sec.cardH, rx: 7 }));
        }
        g.appendChild(svgEl('rect', { class: 'dock-stack-layer', x: 3, y: 4, width: sec.w - 6, height: sec.cardH, rx: 7 }));
        g.appendChild(svgEl('rect', { class: 'dock-card-bg', width: sec.w, height: sec.cardH, rx: 7 }));

        g.appendChild(makeDockChevron(8, 9, false));

        const depthTxt = br.depthLabel || '';
        const dp = depthTxt ? makeDockDepthPill(0, 6, depthTxt) : null;
        const depthReserve = dp ? dp.w + 8 : 4;
        const maxTitle = Math.max(8, Math.floor((sec.w - 24 - 29 - depthReserve) / 7.1));
        const tEl = svgEl('text', { class: 'dock-title', x: 24, y: 19 });
        tEl.textContent = trim(br.title || br.swarmId, maxTitle);
        g.appendChild(tEl);

        if (dp) {
          dp.el.setAttribute('transform', `translate(${sec.w - 29 - dp.w},6)`);
          g.appendChild(dp.el);
        }

        const subParts = [];
        if (br.tokenLabel) subParts.push(br.tokenLabel);
        if (br.durationLabel) subParts.push(br.durationLabel);
        if (br.descendantCount > 1) subParts.push(`${br.descendantCount}x`);
        const leftSub = subParts.length
          ? subParts.join(' · ')
          : (br.descendantCount > 1 ? `${br.descendantCount} nested swarms` : `${br.taskCount || 0} task${br.taskCount === 1 ? '' : 's'}`);
        const statStr = br.statLabel || '';
        const statW = statStr ? statStr.length * 7.0 + 10 : 0;
        const sEl = svgEl('text', { class: 'dock-sub', x: 10, y: 42 });
        sEl.textContent = trim(leftSub, Math.max(10, Math.floor((sec.w - 20 - statW) / 6.7)));
        g.appendChild(sEl);

        const stEl = svgEl('text', { class: 'dock-stat', x: sec.w - 10, y: 42, 'text-anchor': 'end' });
        stEl.textContent = statStr;
        g.appendChild(stEl);

        g.appendChild(makeDockHopButton(sec.w - 25, 5, br.swarmId, br.title));
        container.appendChild(g);
      } else if (sec.kind === 'drawer') {
        const br = sec.branch;
        const g = svgEl('g', {
          class: 'dock-drawer',
          'data-bucket': br.bucket || 'ok',
          transform: `translate(${sx},${curY})`,
        });
        g.appendChild(svgEl('rect', { class: 'dock-drawer-bg', width: sec.w, height: sec.h, rx: 8 }));

        const hdr = svgEl('g', {
          class: 'dock-drawer-hdr',
          role: 'button',
          tabindex: '-1',
          'data-dock-toggle': br.swarmId,
          'aria-label': `Collapse child swarm ${br.title}`,
        });
        const hdrTip = svgEl('title');
        hdrTip.textContent = `${br.title} (${br.depthLabel}) — ${br.statLabel}${br.tokenLabel ? ` · ${br.tokenLabel} tok` : ''}${br.durationLabel ? ` · ${br.durationLabel}` : ''}${br.witnessSummary ? ` · ${br.witnessSummary}` : ''}\nClick to collapse.`;
        hdr.appendChild(hdrTip);
        hdr.appendChild(svgEl('rect', { class: 'dock-hit', x: 2, y: 2, width: Math.max(40, sec.w - 32), height: DOCK_DRAWER_HDR + 4, rx: 6 }));
        hdr.appendChild(makeDockChevron(10, 10, true));

        let rightX = sec.w - 32;
        if (br.statLabel) {
          const stEl = svgEl('text', { class: 'dock-stat', x: rightX, y: 20, 'text-anchor': 'end' });
          stEl.textContent = br.statLabel;
          hdr.appendChild(stEl);
          rightX -= Math.round(br.statLabel.length * 6.9 + 10);
        }
        if (br.durationLabel) {
          const dEl = svgEl('text', { class: 'dock-hdr-dur', x: rightX, y: 20, 'text-anchor': 'end' });
          dEl.textContent = br.durationLabel;
          hdr.appendChild(dEl);
          rightX -= Math.round(br.durationLabel.length * 6.8 + 10);
        }
        if (br.tokenLabel) {
          const tkEl = svgEl('text', { class: 'dock-hdr-tok', x: rightX, y: 20, 'text-anchor': 'end' });
          tkEl.textContent = br.tokenLabel;
          hdr.appendChild(tkEl);
          rightX -= Math.round(br.tokenLabel.length * 7.0 + 10);
        }

        const dp = br.depthLabel ? makeDockDepthPill(0, 7, br.depthLabel) : null;
        const dpReserve = dp ? dp.w + 10 : 4;
        const titleMax = Math.max(6, Math.floor((rightX - 26 - dpReserve) / 7.2));
        const titleStr = trim(br.title || br.swarmId, titleMax);
        const hTitle = svgEl('text', { class: 'dock-drawer-title', x: 26, y: 20 });
        hTitle.textContent = titleStr;
        hdr.appendChild(hTitle);

        if (dp) {
          const dpX = Math.min(rightX - dp.w - 2, 26 + Math.round(titleStr.length * 7.1) + 7);
          dp.el.setAttribute('transform', `translate(${Math.max(26, dpX)},7)`);
          hdr.appendChild(dp.el);
        }

        g.appendChild(hdr);
        g.appendChild(makeDockHopButton(sec.w - 26, 6, br.swarmId, br.title));

        let bodyY = DOCK_DRAWER_PAD + DOCK_DRAWER_HDR;
        if (br.loading && !(br.tasks && br.tasks.length)) {
          const loadTxt = svgEl('text', { class: 'dock-sub', x: DOCK_DRAWER_PAD, y: bodyY + 15 });
          loadTxt.textContent = 'Loading child swarm…';
          g.appendChild(loadTxt);
        } else if (sec.rows && sec.rows.length) {
          sec.rows.forEach((row) => {
            let rx = Math.round((sec.w - row._w) / 2);
            row.forEach((it, idx) => {
              const t = it.task;
              const tx = rx + Math.floor((it.fw - DOCK_TASK_W) / 2);
              const tg = svgEl('g', {
                class: 'dock-task is-dense',
                role: 'button',
                tabindex: '-1',
                'data-bucket': t.bucket || 'ok',
                'data-subswarm-id': br.swarmId,
                transform: `translate(${tx},${bodyY})`,
              });
              const tTip = svgEl('title');
              const dockModelFull = t.modelBadge?.fullLabel || t.modelTag || '';
              const tMeta = [
                t.hostTag ? `Host: ${t.hostFull || t.hostTag} (Comlink)` : '',
                dockModelFull ? `Model: ${dockModelFull}` : '',
                t.durationLabel ? `Duration: ${t.durationLabel}` : '',
                t.genLabel ? `Gen: ${t.genLabel} (${t.isRetry ? 'retry ' : ''}attempt ${t.genLabel.slice(1)})` : '',
                t.tokenLabel ? `Tokens: ${t.tokenLabel}` : '',
              ].filter(Boolean).join(' · ');
              const tWit = (t.witnessPips && t.witnessPips.length)
                ? `\nWitnesses: ${t.witnessPips.map((p) => `@${p.name} (${p.state})`).join(', ')}`
                : '';
              tTip.textContent = `${t.title} — ${t.subtitle}${tMeta ? `\n${tMeta}` : ''}${tWit}\nClick to open ${br.title}`;
              tg.appendChild(tTip);
              tg.appendChild(svgEl('rect', { class: 'dock-task-bg', width: DOCK_TASK_W, height: DOCK_TASK_H, rx: 6 }));
              tg.appendChild(svgEl('rect', { class: 'dock-task-accent', x: 0, y: 4, width: 2.5, height: DOCK_TASK_H - 8, rx: 1.25 }));

              const tgGlyph = svgEl('g', {
                class: 'dock-task-glyph',
                transform: 'translate(8,8)',
                style: `color:${dockGlyphColor(t.bucket)}`,
              });
              populateGlyphHost(tgGlyph, glyphIdForNode(t.bucket));
              tg.appendChild(tgGlyph);

              let mPillReserve = 8;
              const dockBadge = t.modelBadge || (t.modelTag ? N.fmt?.resolveModelBadge?.(t.modelTag, N.state?.models) : null);
              if (dockBadge && (dockBadge.fullLabel || dockBadge.text)) {
                const mp = svgEl('g', { class: 'dock-task-model-badge' });
                const dims = populateModelBadge(mp, dockBadge, { variant: 'dock', maxHeight: 18 });
                const bw = dims.w || 18;
                const bh = dims.h || 18;
                const mx = DOCK_TASK_W - bw - 7;
                const my = dockBadge.kind === 'pill' ? 5 : Math.round(5 + Math.max(0, 18 - bh) / 2);
                mp.setAttribute('transform', `translate(${mx},${my})`);
                tg.appendChild(mp);
                mPillReserve = Math.ceil(bw) + 12;
              }

              const tt = svgEl('text', { class: 'dock-task-title', x: 24, y: 18 });
              tt.textContent = trim(t.title, Math.max(7, Math.floor((DOCK_TASK_W - 24 - mPillReserve) / 7.0)));
              tg.appendChild(tt);

              const pipHost = svgEl('g', { class: 'node-wit-pips', style: 'display:none' });
              tg.appendChild(pipHost);
              const pipsReserve = populateWitnessPips(pipHost, t.witnessPips || [], DOCK_TASK_W - 8, 30);

              const ts = svgEl('text', { class: 'dock-sub', x: 9, y: 34 });
              ts.textContent = trim(t.subtitle || '', Math.max(8, Math.floor((DOCK_TASK_W - 17 - pipsReserve) / 6.7)));
              tg.appendChild(ts);

              tg.appendChild(svgEl('line', {
                class: 'dock-task-line',
                x1: 8,
                y1: 43,
                x2: DOCK_TASK_W - 8,
                y2: 43,
              }));

              const tk = svgEl('text', { class: t.hostTag && !t.tokenLabel ? 'dock-task-tok is-host' : 'dock-task-tok', x: 9, y: 56 });
              const dMetaLen = ((t.durationLabel ? t.durationLabel.length + 3 : 0) + (t.genLabel ? t.genLabel.length : 0));
              const dLeftChars = Math.max(5, Math.floor((DOCK_TASK_W - 22 - dMetaLen * 6.5) / 7.0));
              tk.textContent = t.tokenLabel
                ? (t.hostTag && (t.tokenLabel.length + 3 + t.hostTag.length <= dLeftChars) ? `${t.tokenLabel} · ${t.hostTag}` : t.tokenLabel)
                : (t.hostTag ? trim(t.hostTag, dLeftChars) : '—');
              tg.appendChild(tk);

              if (t.durationLabel || t.genLabel) {
                const tm = svgEl('text', { class: 'dock-task-meta', x: DOCK_TASK_W - 8, y: 56, 'text-anchor': 'end' });
                populateMetaLine(tm, t.durationLabel || '', t.genLabel || '', Boolean(t.isRetry), 'dock-task-gen');
                tg.appendChild(tm);
              }
              g.appendChild(tg);

              if (idx < row.length - 1) {
                const nextIt = row[idx + 1];
                const ax1 = tx + DOCK_TASK_W + 2;
                const ax2 = rx + it.fw + DOCK_TASK_GAP_X + Math.floor((nextIt.fw - DOCK_TASK_W) / 2) - 2;
                const ay = bodyY + DOCK_TASK_H / 2;
                if (ax2 > ax1 + 4) {
                  g.appendChild(svgEl('path', {
                    class: 'dock-mini-arrow',
                    d: `M ${ax1} ${ay} H ${ax2 - 2} M ${ax2 - 5.5} ${ay - 3.2} L ${ax2 - 1} ${ay} L ${ax2 - 5.5} ${ay + 3.2}`,
                  }));
                }
              }

              if (t.dock && it.subM) {
                appendDockStem(g, tx + DOCK_TASK_W / 2, bodyY + DOCK_TASK_H, DOCK_STEM_H, t.dock.bucket || t.bucket);
                const subOx = rx + Math.floor((it.fw - it.subM.w) / 2);
                renderDockInto(g, t.dock, it.subM, subOx, bodyY + DOCK_TASK_H + DOCK_STEM_H, t.bucket);
              }
              rx += it.fw + DOCK_TASK_GAP_X;
            });
            bodyY += row._h + DOCK_TASK_GAP_Y;
          });
          if (br.orphanDock && sec.orphanMetrics) {
            const subOx = Math.round((sec.w - sec.orphanMetrics.w) / 2);
            renderDockInto(g, br.orphanDock, sec.orphanMetrics, subOx, bodyY, br.bucket);
          }
        } else if (br.orphanDock && sec.orphanMetrics) {
          const subOx = Math.round((sec.w - sec.orphanMetrics.w) / 2);
          renderDockInto(g, br.orphanDock, sec.orphanMetrics, subOx, bodyY, br.bucket);
        } else {
          const emptyTxt = svgEl('text', { class: 'dock-sub', x: DOCK_DRAWER_PAD, y: bodyY + 14 });
          emptyTxt.textContent = 'No tasks declared yet.';
          g.appendChild(emptyTxt);
        }

        container.appendChild(g);
      } else if (sec.kind === 'folded') {
        const g = svgEl('g', {
          class: 'dock-folded',
          'data-bucket': 'ok',
          transform: `translate(${sx},${curY})`,
        });
        const hdr = svgEl('g', {
          class: 'dock-folded-hdr',
          role: 'button',
          tabindex: '-1',
          'data-folded-toggle': dock.taskName,
          'aria-expanded': String(sec.open),
          'aria-label': `${sec.open ? 'Collapse' : 'Expand'} ${sec.items.length} completed child swarms`,
        });
        const fTip = svgEl('title');
        fTip.textContent = `${sec.items.length} completed child swarm${sec.items.length === 1 ? '' : 's'} folded (${dock.foldedStatLabel}). Click to ${sec.open ? 'collapse' : 'expand'}.`;
        hdr.appendChild(fTip);

        if (!sec.open) {
          hdr.appendChild(svgEl('rect', { class: 'dock-stack-layer is-ok is-deep', x: 6, y: 8, width: sec.w - 12, height: DOCK_FOLDED_HDR, rx: 7 }));
          hdr.appendChild(svgEl('rect', { class: 'dock-stack-layer is-ok', x: 3, y: 4, width: sec.w - 6, height: DOCK_FOLDED_HDR, rx: 7 }));
        }
        hdr.appendChild(svgEl('rect', { class: 'dock-card-bg is-ok', width: sec.w, height: DOCK_FOLDED_HDR, rx: 7 }));

        hdr.appendChild(makeDockChevron(10, 10, sec.open));

        const rightTxt = [dock.foldedTokenLabel ? `${dock.foldedTokenLabel} tok` : '', dock.foldedStatLabel || ''].filter(Boolean).join(' · ');
        const lblMax = Math.max(10, Math.floor((sec.w - rightTxt.length * 6.8 - 40) / 6.9));
        const fLbl = svgEl('text', { class: 'dock-folded-label', x: 25, y: 20 });
        fLbl.textContent = trim(`${sec.items.length} completed folded`, lblMax);
        hdr.appendChild(fLbl);

        if (rightTxt) {
          const fStat = svgEl('text', { class: 'dock-stat is-ok', x: sec.w - 10, y: 20, 'text-anchor': 'end' });
          fStat.textContent = rightTxt;
          hdr.appendChild(fStat);
        }
        g.appendChild(hdr);

        if (sec.open) {
          const rowsTop = DOCK_FOLDED_HDR + 6;
          const rowsTotalH = sec.items.length * DOCK_FOLDED_ROW_H + Math.max(0, sec.items.length - 1) * DOCK_FOLDED_ROW_GAP;
          g.appendChild(svgEl('rect', { class: 'dock-folded-bar', x: 8, y: rowsTop, width: 2, height: rowsTotalH, rx: 1 }));
          sec.items.forEach((br, idx) => {
            const ry = rowsTop + idx * (DOCK_FOLDED_ROW_H + DOCK_FOLDED_ROW_GAP);
            const rw = sec.w - 16;
            const rg = svgEl('g', {
              class: 'dock-folded-row',
              role: 'button',
              tabindex: '-1',
              'data-bucket': br.bucket || 'ok',
              'data-dock-toggle': br.swarmId,
              transform: `translate(16,${ry})`,
            });
            const rTip = svgEl('title');
            rTip.textContent = `${br.title || br.swarmId} (${br.depthLabel || ''}) — ${br.statLabel || ''}${br.tokenLabel ? ` · ${br.tokenLabel} tok` : ''}${br.durationLabel ? ` · ${br.durationLabel}` : ''}${br.witnessSummary ? ` · ${br.witnessSummary}` : ''}`;
            rg.appendChild(rTip);
            rg.appendChild(svgEl('rect', { class: 'dock-task-bg', width: rw, height: DOCK_FOLDED_ROW_H, rx: 6 }));
            rg.appendChild(makeDockChevron(8, 8, false));
            const rm = [br.tokenLabel || '', br.durationLabel || '', br.statLabel || ''].filter(Boolean).join(' · ');
            const depthRes = br.depthLabel ? br.depthLabel.length * 7.0 + 8 : 0;
            const rMax = Math.max(8, Math.floor((rw - rm.length * 6.8 - depthRes - 58) / 7.0));
            const rt = svgEl('text', { class: 'dock-title', x: 23, y: 18 });
            rt.textContent = `${trim(br.title || br.swarmId, rMax)} ${br.depthLabel || ''}`.trimEnd();
            rg.appendChild(rt);
            if (rm) {
              const rs = svgEl('text', { class: 'dock-stat', x: rw - 28, y: 18, 'text-anchor': 'end' });
              rs.textContent = rm;
              rg.appendChild(rs);
            }
            rg.appendChild(makeDockHopButton(rw - 24, 4, br.swarmId, br.title));
            g.appendChild(rg);
          });
        }
        container.appendChild(g);
      }
      curY += sec.h + DOCK_GAP;
    }
  }

  function createDockElement(node, box) {
    if (!node.dock || !box.dockM) return null;
    const g = svgEl('g', {
      class: 'g-dock',
      'data-dock-for': node.key,
    });
    const cx = box.x + box.w / 2;
    const stemTop = box.y + box.h;
    appendDockStem(g, cx, stemTop, DOCK_STEM_H, node.dock.bucket || node.bucket);
    const ox = Math.round(cx - box.dockM.w / 2);
    renderDockInto(g, node.dock, box.dockM, ox, stemTop + DOCK_STEM_H, node.bucket);
    return g;
  }

  function createGraphController({ svg, viewport, emptyEl, controlsEl, legendEl, prefix, onSelect, onOpenChat, onOpenSubSwarm, onToggleSubSwarm, onToggleFoldedDone }) {
    const markerId = `${prefix}-arrow`;
    const expandedClusters = new Set();
    const nodeEls = new Map();
    const dockEls = new Map();
    const edgeEls = new Map();
    const prevBuckets = new Map();
    const echoTimers = new Map();

    let rawModel = null;
    let viewModel = { nodes: [], edges: [] };
    let layout = { layers: [], pos: new Map(), contentW: 320, contentH: 156 };
    let currentGraphId = '';
    let topoSig = '';
    let orientation = 'TD';
    let manualOrientation = null;
    let selectedKey = null;
    let hoveredKey = null;
    let focusedKey = null;
    let viewH = 240;
    let containerW = 360;
    let vp = { tx: 0, ty: 0, k: 1, userControlled: false, followActive: false };
    let syncingScroll = false;
    let coalesceTimer = null;
    let pendingRaw = null;
    let legendItems = [];

    // Retained SVG root structure.
    svg.innerHTML = '';
    const defs = svgEl('defs');
    const marker = svgEl('marker', {
      id: markerId,
      viewBox: '0 0 8 8',
      refX: 7,
      refY: 4,
      markerWidth: 5.5,
      markerHeight: 5.5,
      orient: 'auto',
      markerUnits: 'userSpaceOnUse',
    });
    marker.appendChild(svgEl('path', {
      d: 'M 0.5 1 L 7.2 4 L 0.5 7 z',
      fill: 'color-mix(in srgb, var(--ink-muted, #9aa0a6) 62%, var(--line, #2a303d))',
    }));
    defs.appendChild(marker);
    svg.appendChild(defs);

    const vpGroup = svgEl('g', { class: 'g-viewport' });
    const edgesLayer = svgEl('g', { class: 'g-edges' });
    const docksLayer = svgEl('g', { class: 'g-docks' });
    const nodesLayer = svgEl('g', { class: 'g-nodes' });
    const labelsLayer = svgEl('g', { class: 'g-edge-labels' });
    vpGroup.appendChild(edgesLayer);
    vpGroup.appendChild(docksLayer);
    vpGroup.appendChild(nodesLayer);
    vpGroup.appendChild(labelsLayer);
    svg.appendChild(vpGroup);

    function setScroll(left, top) {
      syncingScroll = true;
      viewport.scrollLeft = Math.max(0, Math.round(left));
      viewport.scrollTop = Math.max(0, Math.round(top));
      requestAnimationFrame(() => { syncingScroll = false; });
    }

    function surfaceSize() {
      const host = viewport.parentElement || viewport;
      const r = host.getBoundingClientRect();
      return {
        w: Math.floor(r.width || host.clientWidth || 0),
        h: Math.floor(r.height || host.clientHeight || 0),
      };
    }

    function measureViewport() {
      const s = surfaceSize();
      if (s.w > 10) containerW = s.w;
      if (s.h > 10) viewH = s.h;
    }

    function syncPannable() {
      const svgW = Math.max(1, Math.ceil(layout.contentW * vp.k));
      const svgH = Math.max(1, Math.ceil(layout.contentH * vp.k));
      const overflows = svgW > containerW + 2 || svgH > viewH + 2;
      viewport.classList.toggle('is-pannable', overflows || vp.k !== 1);
    }

    // Size the SVG strictly from scaled content (never from viewport clientWidth/clientHeight)
    // so scrollbars and subpixel split-pane sizes can never form a ResizeObserver feedback loop.
    function applyTransform() {
      const svgW = Math.max(1, Math.ceil(layout.contentW * vp.k));
      const svgH = Math.max(1, Math.ceil(layout.contentH * vp.k));
      vp.tx = 0;
      vp.ty = 0;
      if (svg.getAttribute('width') !== String(svgW)) svg.setAttribute('width', String(svgW));
      if (svg.getAttribute('height') !== String(svgH)) svg.setAttribute('height', String(svgH));
      const vb = `0 0 ${svgW} ${svgH}`;
      if (svg.getAttribute('viewBox') !== vb) svg.setAttribute('viewBox', vb);
      const nextXform = `scale(${vp.k.toFixed(3)})`;
      if (vpGroup.getAttribute('transform') !== nextXform) vpGroup.setAttribute('transform', nextXform);
      syncPannable();
    }

    function resetViewport() {
      vp.k = 1;
      vp.userControlled = false;
      applyTransform();
      setScroll(0, 0);
      renderControls();
    }

    function svgOffsetLeft() {
      return Math.max(0, Math.round(svg.getBoundingClientRect().left - viewport.getBoundingClientRect().left + viewport.scrollLeft));
    }

    function centerOnBox(box) {
      if (!box) return;
      const targetLeft = svgOffsetLeft() + (box.x + box.w / 2) * vp.k - containerW / 2;
      const targetTop = (box.y + box.h / 2) * vp.k - viewH / 2;
      setScroll(targetLeft, targetTop);
    }

    function centerOnRunning() {
      const running = viewModel.nodes.find((n) => n.bucket === 'running');
      if (!running) return;
      centerOnBox(layout.pos.get(running.key));
    }

    function pickOrientation(nodes, edges, width) {
      if (manualOrientation && width >= 760) return manualOrientation;
      if (width < 760) return 'TD';
      const depths = computeDepths(nodes, edges);
      const maxDepth = Math.max(0, ...depths.values());
      return maxDepth >= 2 ? 'LR' : 'TD';
    }

    function collectChain(anchorKey) {
      const activeNodes = new Set([anchorKey]);
      const activeEdges = new Set();
      const up = new Map();
      const down = new Map();
      for (const e of viewModel.edges) {
        if (!up.has(e.to)) up.set(e.to, []);
        if (!down.has(e.from)) down.set(e.from, []);
        up.get(e.to).push(e);
        down.get(e.from).push(e);
      }
      const walk = (map, endField) => {
        const q = [anchorKey];
        const seen = new Set([anchorKey]);
        while (q.length) {
          const cur = q.shift();
          for (const e of (map.get(cur) || [])) {
            activeEdges.add(e.key);
            const nxt = e[endField];
            activeNodes.add(nxt);
            if (!seen.has(nxt)) {
              seen.add(nxt);
              q.push(nxt);
            }
          }
        }
      };
      walk(up, 'from');
      walk(down, 'to');
      return { activeNodes, activeEdges };
    }

    function applyHighlights() {
      const anchor = hoveredKey && nodeEls.has(hoveredKey)
        ? hoveredKey
        : (selectedKey && nodeEls.has(selectedKey) ? selectedKey : null);
      const chain = anchor ? collectChain(anchor) : null;

      for (const [key, el] of nodeEls.entries()) {
        const isSel = key === selectedKey;
        el.classList.toggle('is-selected', isSel);
        el.setAttribute('aria-pressed', String(isSel));
        el.classList.toggle('is-dimmed', Boolean(chain && !chain.activeNodes.has(key)));
      }
      for (const [key, el] of dockEls.entries()) {
        el.classList.toggle('is-dimmed', Boolean(chain && !chain.activeNodes.has(key)));
      }
      for (const [key, el] of edgeEls.entries()) {
        const hi = Boolean(chain && chain.activeEdges.has(key));
        const dim = Boolean(chain && !chain.activeEdges.has(key));
        el.classList.toggle('is-highlighted', hi);
        el.classList.toggle('is-dimmed', dim);
        const lbl = el._refs?.lblGroup;
        if (lbl) {
          lbl.classList.toggle('is-highlighted', hi);
          lbl.classList.toggle('is-dimmed', dim);
        }
      }
    }

    function syncRovingTabindex() {
      if (!viewModel.nodes.length) return;
      if (!focusedKey || !nodeEls.has(focusedKey)) {
        focusedKey = (selectedKey && nodeEls.has(selectedKey)) ? selectedKey : viewModel.nodes[0].key;
      }
      for (const [key, el] of nodeEls.entries()) {
        el.setAttribute('tabindex', key === focusedKey ? '0' : '-1');
      }
    }

    function patchStates(allowEcho) {
      const nodeByKey = new Map(viewModel.nodes.map((n) => [n.key, n]));
      for (const node of viewModel.nodes) {
        const el = nodeEls.get(node.key);
        if (!el) continue;
        const prev = prevBuckets.get(node.key);
        el.setAttribute('data-bucket', node.bucket);
        if (node.accordType) el.setAttribute('data-accord', node.accordType);
        else el.removeAttribute('data-accord');

        const ariaLabel = node.shape === 'cluster'
          ? `${node.title}, ${node.subtitle}. Press Enter to expand group.`
          : `${node.title}, ${node.subtitle}`;
        el.setAttribute('aria-label', ariaLabel);

        const refs = el._refs;
        refs.tip.textContent = node.tooltip || `${node.title} — ${node.subtitle}`;
        let reservedRight = 0;
        let subBadgeReserve = 0;
        if (refs.subBadgeEl) {
          const subId = node.subSwarmId || '';
          const subLbl = node.subSwarmBadge || '';
          if (subId && subLbl) {
            const pillW = Math.min(Math.max(42, Math.round(subLbl.length * 7.2 + 14)), Math.max(44, refs.boxW - 44));
            const rightPad = node.convId ? 33 : 7;
            const bx = Math.max(24, refs.boxW - pillW - rightPad);
            refs.subBadgeEl.setAttribute('data-subswarm-id', subId);
            refs.subBadgeEl.setAttribute('aria-label', `Open child swarm ${subLbl}`);
            refs.subBadgeEl.setAttribute('transform', `translate(${bx},5)`);
            refs.subBadgeEl.style.display = '';
            refs.subBadgeBg.setAttribute('width', String(pillW));
            refs.subBadgeTxt.textContent = trim(subLbl, Math.max(4, Math.floor((pillW - 10) / 7)));
            subBadgeReserve = pillW + (node.convId ? 28 : 4);
            reservedRight = subBadgeReserve;
          } else {
            refs.subBadgeEl.setAttribute('data-subswarm-id', '');
            refs.subBadgeEl.style.display = 'none';
          }
        }
        let modelRightReserve = 0;
        if (refs.modelPillEl) {
          const badge = node.modelBadge || (node.modelTag ? N.fmt?.resolveModelBadge?.(node.modelTag, N.state?.models) : null);
          if (badge && (badge.fullLabel || badge.text)) {
            const badgeSig = `${badge.sig}:${badge.kind}:${badge.pack}`;
            if (refs.modelBadgeSig !== badgeSig) {
              const dims = populateModelBadge(refs.modelPillEl, badge, { variant: 'node' });
              refs.modelBadgeSig = badgeSig;
              refs.modelBadgeW = dims.w;
              refs.modelBadgeH = dims.h;
            }
            const bw = refs.modelBadgeW || 32;
            const bh = refs.modelBadgeH || 18;
            const rightOffset = subBadgeReserve ? (subBadgeReserve + 10) : (badge.kind === 'pill' ? 8 : 5);
            const mx = Math.max(24, refs.boxW - bw - rightOffset);
            const my = bh >= 24 ? 5 : (bh >= 20 ? 6 : 7);
            refs.modelPillEl.setAttribute('transform', `translate(${mx},${my})`);
            refs.modelPillEl.style.display = '';
            modelRightReserve = bw + rightOffset;
            reservedRight = Math.max(reservedRight, modelRightReserve - 2, node.convId ? 28 : 0);
          } else {
            if (refs.modelBadgeSig !== '') {
              while (refs.modelPillEl.firstChild) refs.modelPillEl.removeChild(refs.modelPillEl.firstChild);
              refs.modelPillEl.removeAttribute('data-model-tone');
              refs.modelBadgeSig = '';
              refs.modelBadgeW = 0;
              refs.modelBadgeH = 0;
            }
            refs.modelPillEl.style.display = 'none';
            if (node.convId) reservedRight = Math.max(reservedRight, 28);
          }
        }
        if (refs.tokenEl) {
          const tok = (!node.subSwarmBadge && node.tokenLabel) ? node.tokenLabel : '';
          if (tok) {
            const tokX = modelRightReserve > 0 ? Math.max(40, refs.boxW - modelRightReserve - 6) : (refs.boxW - 10);
            refs.tokenEl.setAttribute('x', String(tokX));
            refs.tokenEl.textContent = tok;
            refs.tokenEl.style.display = '';
            const tokW = Math.round(tok.length * 6.9 + 8);
            reservedRight = Math.max(reservedRight, (refs.boxW - tokX) + tokW);
          } else {
            refs.tokenEl.textContent = '';
            refs.tokenEl.style.display = 'none';
          }
        }
        let pipsReserved = 0;
        if (refs.witPipsEl) {
          pipsReserved = populateWitnessPips(refs.witPipsEl, node.witnessPips || [], refs.boxW - 10, 34);
        }
        if (refs.footerTokEl) {
          const tokTxt = node.tokenLabel || (node.hostTag ? '' : '—');
          if (refs.footerTokEl.textContent !== tokTxt) refs.footerTokEl.textContent = tokTxt;
        }
        if (refs.hostPillEl) {
          const hostLbl = node.hostTag || '';
          if (hostLbl) {
            const durTxt = node.durationLabel || '';
            const genTxt = node.genLabel || '';
            const metaChars = (durTxt && genTxt) ? (durTxt.length + 3 + genTxt.length) : (durTxt.length || genTxt.length);
            const metaReserve = metaChars > 0 ? Math.round(metaChars * 6.5 + 10) : 0;
            const tokShown = node.tokenLabel || '';
            const hx = tokShown ? Math.round(12 + tokShown.length * 6.9 + 6) : 10;
            const availW = refs.boxW - 10 - metaReserve - hx - 4;
            if (availW >= 36) {
              const maxChars = Math.max(4, Math.floor((availW - 10) / 7.1));
              const shownHost = trim(hostLbl, maxChars);
              const pillW = Math.min(availW, Math.max(34, Math.round(shownHost.length * 7.1 + 10)));
              refs.hostPillEl.setAttribute('transform', `translate(${hx},51)`);
              refs.hostBg.setAttribute('width', String(pillW));
              if (refs.hostTxt.textContent !== shownHost) refs.hostTxt.textContent = shownHost;
              if (refs.hostTip) refs.hostTip.textContent = `Remote peer host: ${node.hostFull || hostLbl} (Comlink)`;
              refs.hostPillEl.style.display = '';
            } else {
              refs.hostPillEl.style.display = 'none';
            }
          } else {
            refs.hostPillEl.style.display = 'none';
          }
        }
        if (refs.footerMetaEl) {
          populateMetaLine(refs.footerMetaEl, node.durationLabel || '', node.genLabel || '', Boolean(node.isRetry), 'node-footer-gen');
        }
        const availTitleW = Math.max(36, refs.textW - reservedRight);
        const maxTitleChars = Math.max(8, Math.floor(availTitleW / 7.2));
        const maxSubChars = Math.max(10, Math.floor((refs.textW - pipsReserved) / 6.7));
        const nextTitle = trim(node.title, maxTitleChars);
        const nextSub = trim(node.subtitle, maxSubChars);
        if (refs.titleEl.textContent !== nextTitle) refs.titleEl.textContent = nextTitle;
        if (refs.subEl.textContent !== nextSub) refs.subEl.textContent = nextSub;

        const nextGlyph = glyphIdForNode(node.bucket, {
          cluster: node.shape === 'cluster',
          sealed: node.accordType === 'sealed',
        });
        if (refs.glyphId !== nextGlyph) {
          refs.glyphId = nextGlyph;
          populateGlyphHost(refs.glyphHost, nextGlyph);
        }

        if (refs.hopEl) {
          const convId = node.convId || '';
          const hasHop = Boolean(convId);
          el.setAttribute('data-has-hop', hasHop ? 'true' : 'false');
          refs.hopEl.setAttribute('data-hop-conv', convId);
          refs.hopEl.setAttribute('aria-label', hasHop ? `Open chat for ${node.title}` : '');
          refs.hopEl.style.display = hasHop ? '' : 'none';
        }

        if (allowEcho && prev && prev !== node.bucket && node.shape !== 'cluster') {
          el.classList.remove('state-echo');
          // Restart one-shot border highlight transition without altering topology.
          void el.getBoundingClientRect();
          el.classList.add('state-echo');
          if (echoTimers.has(node.key)) clearTimeout(echoTimers.get(node.key));
          echoTimers.set(node.key, setTimeout(() => {
            el.classList.remove('state-echo');
            echoTimers.delete(node.key);
          }, 860));
        }
        prevBuckets.set(node.key, node.bucket);
      }

      for (const edge of viewModel.edges) {
        const el = edgeEls.get(edge.key);
        if (!el) continue;
        const src = nodeByKey.get(edge.from);
        const dst = nodeByKey.get(edge.to);
        const feeding = Boolean(dst?.bucket === 'running' && src && ['ok', 'waiting', 'running'].includes(src.bucket));
        const issue = Boolean(dst?.bucket === 'failed');
        const blocked = Boolean(dst?.bucket === 'blocked');
        const recovery = Boolean(src?.bucket === 'superseded' && edge.isBranchCondition && edge.label === 'incomplete');
        const bypassed = Boolean(dst?.bucket === 'bypassed' || src?.bucket === 'bypassed');
        el.classList.toggle('is-feeding', feeding);
        el.classList.toggle('is-issue', !feeding && issue);
        el.classList.toggle('is-blocked', !feeding && !issue && blocked);
        el.classList.toggle('is-recovery', !feeding && !issue && !blocked && recovery);
        el.classList.toggle('is-bypassed', !feeding && !issue && !blocked && !recovery && bypassed);
      }

      applyHighlights();
      syncRovingTabindex();
    }

    function renderLegendPopover() {
      if (!legendEl) return;
      legendEl.innerHTML = legendItems.map((it) => `
        <div class="leg-item">${it.swatch}<span>${N.fmt.esc(it.label)}</span></div>
      `).join('');
    }

    function renderControls() {
      if (!controlsEl) return;
      if (!viewModel.nodes.length) {
        controlsEl.innerHTML = '';
        return;
      }
      const overflows = Math.ceil(layout.contentW * vp.k) > containerW + 2 || Math.ceil(layout.contentH * vp.k) > viewH + 2;
      const hasRunning = viewModel.nodes.some((n) => n.bucket === 'running');
      const parts = [];

      if (hasRunning && (overflows || vp.userControlled)) {
        parts.push(`<button type="button" class="gc-btn${vp.followActive ? ' active' : ''}" data-gc="follow" aria-pressed="${vp.followActive}" title="Follow active node">Follow active</button>`);
      }
      if (vp.userControlled) {
        parts.push(`<button type="button" class="gc-btn" data-gc="reset" title="Reset viewport">Recenter</button>`);
      }
      if (expandedClusters.size > 0) {
        parts.push(`<button type="button" class="gc-btn" data-gc="collapse" title="Collapse expanded groups">Collapse</button>`);
      }
      if (containerW >= 760 && layout.layers.length >= 2) {
        const nextDir = orientation === 'LR' ? 'TD' : 'LR';
        parts.push(`<button type="button" class="gc-btn" data-gc="orient" title="Switch layout to ${nextDir === 'LR' ? 'left-to-right' : 'top-down'}">${orientation === 'LR' ? '↓ TD' : '→ LR'}</button>`);
      }
      if (legendItems.length > 1) {
        parts.push(`<button type="button" class="gc-btn" data-gc="legend" aria-label="Toggle edge legend" title="Edge legend">?</button>`);
      }
      if (overflows || vp.k !== 1 || viewModel.nodes.length >= 4) {
        if (parts.length) parts.push('<span class="gc-sep" aria-hidden="true"></span>');
        parts.push(`<button type="button" class="gc-btn" data-gc="out" aria-label="Zoom out" title="Zoom out">−</button>`);
        parts.push(`<button type="button" class="gc-btn" data-gc="in" aria-label="Zoom in" title="Zoom in">+</button>`);
        parts.push(`<button type="button" class="gc-btn" data-gc="reset-icon" aria-label="Reset zoom" title="Reset to 100%">⊡</button>`);
      }
      controlsEl.innerHTML = parts.join('');
    }

    function commit(model) {
      rawModel = model;
      legendItems = model.legend || [];
      if (model.graphId !== currentGraphId) {
        currentGraphId = model.graphId;
        expandedClusters.clear();
        prevBuckets.clear();
        hoveredKey = null;
        focusedKey = null;
        manualOrientation = null;
        topoSig = '';
        vp = { tx: 0, ty: 0, k: 1, userControlled: false, followActive: false };
      }
      selectedKey = model.selectedKey || null;

      if (!model.nodes.length) {
        topoSig = 'empty';
        viewModel = { nodes: [], edges: [] };
        nodeEls.clear();
        dockEls.clear();
        edgeEls.clear();
        edgesLayer.innerHTML = '';
        docksLayer.innerHTML = '';
        nodesLayer.innerHTML = '';
        labelsLayer.innerHTML = '';
        svg.setAttribute('width', '0');
        svg.setAttribute('height', '0');
        svg.classList.add('hidden');
        if (emptyEl) {
          emptyEl.textContent = model.emptyText || 'Nothing to display.';
          emptyEl.classList.remove('hidden');
        }
        renderControls();
        return;
      }

      svg.classList.remove('hidden');
      emptyEl?.classList.add('hidden');

      measureViewport();

      const clustered = clusterGraph(model, expandedClusters);
      const layoutW = containerW >= 500 ? containerW - 20 : containerW;
      orientation = pickOrientation(clustered.nodes, clustered.edges, layoutW);
      const nextLayout = computeLayout(clustered.nodes, clustered.edges, layoutW, orientation);

      const nextTopoSig = [
        currentGraphId,
        orientation,
        Math.round(containerW / 16) * 16,
        clustered.nodes.map((n) => {
          const b = nextLayout.pos.get(n.key);
          return `${n.key}:${n.shape}:${n.dense ? 1 : 0}:${b?.x},${b?.y},${b?.w},${b?.h}:${n.dock?.sig || ''}`;
        }).join(';'),
        clustered.edges.map((e) => `${e.key}:${e.isBranchCondition ? 1 : 0}:${e.label || ''}`).join(';'),
      ].join('|');

      viewModel = clustered;
      layout = nextLayout;

      const hadPrev = topoSig !== '' && topoSig !== 'empty';
      if (nextTopoSig !== topoSig) {
        const prevActive = document.activeElement?.closest?.('[data-node-key]')?.getAttribute('data-node-key') || null;
        topoSig = nextTopoSig;
        nodeEls.clear();
        dockEls.clear();
        edgeEls.clear();
        edgesLayer.innerHTML = '';
        docksLayer.innerHTML = '';
        nodesLayer.innerHTML = '';
        labelsLayer.innerHTML = '';

        for (const edge of viewModel.edges) {
          const src = layout.pos.get(edge.from);
          const dst = layout.pos.get(edge.to);
          if (!src || !dst) continue;
          const el = createEdgeElement(edge, edgeGeometry(src, dst, orientation), markerId);
          edgeEls.set(edge.key, el);
          edgesLayer.appendChild(el);
          if (el._refs?.lblGroup) labelsLayer.appendChild(el._refs.lblGroup);
        }
        for (const node of viewModel.nodes) {
          const box = layout.pos.get(node.key);
          if (!box) continue;
          const el = createNodeElement(node, box, markerId);
          nodeEls.set(node.key, el);
          nodesLayer.appendChild(el);
          const dockEl = createDockElement(node, box);
          if (dockEl) {
            dockEls.set(node.key, dockEl);
            docksLayer.appendChild(dockEl);
          }
        }
        patchStates(false);
        applyTransform();
        if (!vp.userControlled) setScroll(0, 0);
        if (prevActive && nodeEls.has(prevActive)) {
          nodeEls.get(prevActive).focus({ preventScroll: true });
        }
      } else {
        patchStates(hadPrev);
        applyTransform();
        if (vp.followActive && !vp.userControlled) centerOnRunning();
      }
      renderLegendPopover();
      renderControls();
    }

    function hasCriticalTransition(model) {
      if (!rawModel || model.graphId !== currentGraphId) return true;
      for (const n of model.nodes) {
        const prev = prevBuckets.get(n.key);
        if (prev && prev !== n.bucket && (n.bucket === 'failed' || n.bucket === 'blocked')) {
          return true;
        }
      }
      return false;
    }

    function update(model, opts = {}) {
      if (opts.immediate || hasCriticalTransition(model)) {
        if (coalesceTimer) {
          clearTimeout(coalesceTimer);
          coalesceTimer = null;
        }
        pendingRaw = null;
        commit(model);
        return;
      }
      pendingRaw = model;
      if (coalesceTimer) return;
      coalesceTimer = setTimeout(() => {
        coalesceTimer = null;
        if (pendingRaw) {
          const next = pendingRaw;
          pendingRaw = null;
          commit(next);
        }
      }, 180);
    }

    function setSelectedKey(key) {
      selectedKey = key || null;
      if (rawModel) rawModel.selectedKey = selectedKey;
      applyHighlights();
      syncRovingTabindex();
    }

    function resize() {
      if (!rawModel) return;
      const { w: nextW, h: nextH } = surfaceSize();
      if (nextW <= 10 || nextH <= 10) return;
      const wChanged = Math.abs(nextW - containerW) >= 4;
      const hChanged = Math.abs(nextH - viewH) >= 4;
      if (!wChanged && !hChanged) return;
      if (!wChanged) {
        viewH = nextH;
        syncPannable();
        renderControls();
        return;
      }
      commit(rawModel);
    }

    viewport.addEventListener('scroll', () => {
      if (syncingScroll || (drag && drag.moved)) return;
      const scrolled = viewport.scrollLeft > 2 || viewport.scrollTop > 2;
      if (scrolled && !vp.userControlled) {
        vp.userControlled = true;
        vp.followActive = false;
        renderControls();
      } else if (!scrolled && vp.userControlled && Math.abs(vp.k - 1) <= 0.01) {
        vp.userControlled = false;
        renderControls();
      }
    }, { passive: true });

    // Delegated pointer drag-panning over the native scrollable viewport.
    let drag = null;
    let suppressClick = false;
    viewport.addEventListener('pointerdown', (e) => {
      if (e.button !== 0) return;
      const rect = viewport.getBoundingClientRect();
      if (e.clientX - rect.left > viewport.clientWidth || e.clientY - rect.top > viewport.clientHeight) return;
      const overflows = viewport.scrollWidth > viewport.clientWidth + 2 || viewport.scrollHeight > viewport.clientHeight + 2;
      if (!overflows && vp.k === 1) return;
      drag = { id: e.pointerId, sx: e.clientX, sy: e.clientY, sl: viewport.scrollLeft, st: viewport.scrollTop, moved: false };
    });
    viewport.addEventListener('pointermove', (e) => {
      if (!drag || e.pointerId !== drag.id) return;
      const dx = e.clientX - drag.sx;
      const dy = e.clientY - drag.sy;
      if (!drag.moved && Math.hypot(dx, dy) > 5) {
        drag.moved = true;
        viewport.classList.add('is-dragging');
        try { viewport.setPointerCapture(e.pointerId); } catch (_) {}
      }
      if (drag.moved) {
        setScroll(drag.sl - dx, drag.st - dy);
        vp.userControlled = true;
        vp.followActive = false;
      }
    });
    const endDrag = (e) => {
      if (!drag || e.pointerId !== drag.id) return;
      if (drag.moved) {
        suppressClick = true;
        setTimeout(() => { suppressClick = false; }, 40);
        renderControls();
      }
      viewport.classList.remove('is-dragging');
      drag = null;
    };
    viewport.addEventListener('pointerup', endDrag);
    viewport.addEventListener('pointercancel', endDrag);

    function zoomAt(nextK, cx, cy) {
      if (nextK === vp.k) return;
      const prevOffset = svgOffsetLeft();
      const worldX = (viewport.scrollLeft + cx - prevOffset) / vp.k;
      const worldY = (viewport.scrollTop + cy) / vp.k;
      vp.k = nextK;
      applyTransform();
      setScroll(worldX * vp.k + svgOffsetLeft() - cx, worldY * vp.k - cy);
      vp.userControlled = Math.abs(vp.k - 1) > 0.01 || viewport.scrollLeft > 2 || viewport.scrollTop > 2;
      vp.followActive = false;
      renderControls();
    }

    // Pinch / Ctrl+wheel zoom centered on cursor (unmodified wheel scrolls natively).
    viewport.addEventListener('wheel', (e) => {
      if (!e.ctrlKey && !e.metaKey) return;
      if (!viewModel.nodes.length) return;
      e.preventDefault();
      const rect = viewport.getBoundingClientRect();
      const factor = e.deltaY < 0 ? 1.12 : 0.89;
      zoomAt(Math.min(1.8, Math.max(0.65, vp.k * factor)), e.clientX - rect.left, e.clientY - rect.top);
    }, { passive: false });

    const zoomBy = (factor) => {
      zoomAt(Math.min(1.8, Math.max(0.65, vp.k * factor)), containerW / 2, viewH / 2);
    };

    controlsEl?.addEventListener('click', (e) => {
      const btn = e.target.closest('[data-gc]');
      if (!btn) return;
      e.stopPropagation();
      const action = btn.dataset.gc;
      if (action === 'in') zoomBy(1.18);
      else if (action === 'out') zoomBy(0.84);
      else if (action === 'reset' || action === 'reset-icon') resetViewport();
      else if (action === 'follow') {
        vp.followActive = !vp.followActive;
        if (vp.followActive) {
          vp.userControlled = false;
          centerOnRunning();
        }
        renderControls();
      } else if (action === 'collapse') {
        expandedClusters.clear();
        if (rawModel) commit(rawModel);
      } else if (action === 'orient') {
        manualOrientation = orientation === 'LR' ? 'TD' : 'LR';
        vp.userControlled = false;
        if (rawModel) commit(rawModel);
      } else if (action === 'legend' && legendEl) {
        const willOpen = legendEl.classList.contains('hidden');
        N.ui.closeAllPopovers(willOpen ? legendEl.id : null);
        legendEl.classList.toggle('hidden', !willOpen);
      }
    });

    function findNode(key) {
      return viewModel.nodes.find((n) => n.key === key) || null;
    }

    function activateNode(node, openChatShortcut) {
      if (!node) return;
      if (node.shape === 'cluster') {
        expandedClusters.add(node.key);
        if (rawModel) commit(rawModel);
        return;
      }
      if (openChatShortcut && node.convId && typeof onOpenChat === 'function') {
        onOpenChat(node.convId);
        return;
      }
      if (typeof onSelect === 'function') onSelect(node);
    }

    svg.addEventListener('click', (e) => {
      if (suppressClick) return;
      const subBadge = e.target.closest('[data-subswarm-id]');
      const subId = subBadge?.getAttribute('data-subswarm-id');
      if (subId) {
        e.stopPropagation();
        onOpenSubSwarm?.(subId);
        return;
      }
      const dockToggle = e.target.closest('[data-dock-toggle]');
      const toggleSwarmId = dockToggle?.getAttribute('data-dock-toggle');
      if (toggleSwarmId) {
        e.stopPropagation();
        onToggleSubSwarm?.(toggleSwarmId);
        return;
      }
      const foldedToggle = e.target.closest('[data-folded-toggle]');
      const foldedTask = foldedToggle?.getAttribute('data-folded-toggle');
      if (foldedTask) {
        e.stopPropagation();
        onToggleFoldedDone?.(foldedTask);
        return;
      }
      const hop = e.target.closest('[data-hop-conv]');
      const hopConv = hop?.getAttribute('data-hop-conv');
      if (hopConv) {
        e.stopPropagation();
        onOpenChat?.(hopConv);
        return;
      }
      const g = e.target.closest('[data-node-key]');
      if (!g) return;
      const key = g.getAttribute('data-node-key');
      focusedKey = key;
      syncRovingTabindex();
      activateNode(findNode(key), e.shiftKey);
    });

    svg.addEventListener('dblclick', (e) => {
      if (e.target.closest('[data-hop-conv]') || e.target.closest('[data-subswarm-id]') || e.target.closest('[data-dock-toggle]') || e.target.closest('[data-folded-toggle]')) return;
      const g = e.target.closest('[data-node-key]');
      if (!g) {
        if (vp.userControlled) resetViewport();
        return;
      }
      const node = findNode(g.getAttribute('data-node-key'));
      if (node && node.shape !== 'cluster' && node.convId) {
        onOpenChat?.(node.convId);
      }
    });

    svg.addEventListener('mouseover', (e) => {
      const g = e.target.closest('[data-node-key]');
      const dockG = !g ? e.target.closest('[data-dock-for]') : null;
      const next = g ? g.getAttribute('data-node-key') : (dockG ? dockG.getAttribute('data-dock-for') : null);
      if (next !== hoveredKey) {
        hoveredKey = next;
        applyHighlights();
      }
    });
    svg.addEventListener('mouseleave', () => {
      if (hoveredKey !== null) {
        hoveredKey = null;
        applyHighlights();
      }
    });

    svg.addEventListener('keydown', (e) => {
      if (e.ctrlKey || e.metaKey || e.altKey) return;
      const g = e.target.closest('[data-node-key]');
      if (!g || !layout.layers.length) return;
      const key = g.getAttribute('data-node-key');
      if (e.key === 'Enter' || e.key === ' ') {
        e.preventDefault();
        activateNode(findNode(key), e.shiftKey);
        return;
      }
      let li = -1;
      let si = -1;
      layout.layers.forEach((layer, i) => {
        const idx = layer.findIndex((n) => n.key === key);
        if (idx >= 0) { li = i; si = idx; }
      });
      if (li < 0) return;

      const isLR = orientation === 'LR';
      let nextNode = null;
      if ((isLR && e.key === 'ArrowRight') || (!isLR && e.key === 'ArrowDown')) {
        const nl = layout.layers[Math.min(layout.layers.length - 1, li + 1)];
        nextNode = nl[Math.min(nl.length - 1, si)];
      } else if ((isLR && e.key === 'ArrowLeft') || (!isLR && e.key === 'ArrowUp')) {
        const pl = layout.layers[Math.max(0, li - 1)];
        nextNode = pl[Math.min(pl.length - 1, si)];
      } else if ((isLR && e.key === 'ArrowDown') || (!isLR && e.key === 'ArrowRight')) {
        const cl = layout.layers[li];
        nextNode = cl[Math.min(cl.length - 1, si + 1)];
      } else if ((isLR && e.key === 'ArrowUp') || (!isLR && e.key === 'ArrowLeft')) {
        const cl = layout.layers[li];
        nextNode = cl[Math.max(0, si - 1)];
      } else if (e.key === 'Home') {
        nextNode = layout.layers[0][0];
      } else if (e.key === 'End') {
        const last = layout.layers[layout.layers.length - 1];
        nextNode = last[last.length - 1];
      }
      if (nextNode && nodeEls.has(nextNode.key)) {
        e.preventDefault();
        focusedKey = nextNode.key;
        syncRovingTabindex();
        nodeEls.get(nextNode.key).focus();
      }
    });

    return {
      update,
      setSelectedKey,
      resize,
      resetViewport,
      focusNode(key) {
        const node = findNode(key);
        if (!node && rawModel) {
          // If target node sits inside a collapsed cluster, expand it first.
          const holder = viewModel.nodes.find((c) => c.shape === 'cluster' && (c.children || []).includes(key));
          if (holder) {
            expandedClusters.add(holder.key);
            commit(rawModel);
          }
        }
        const box = layout.pos.get(key);
        if (box) {
          centerOnBox(box);
          renderControls();
        }
      },
    };
  }

  N.graph = {
    createGraphController,
    extractTaskDeps,
    computeTaskRecoveryLineage,
    populateModelBadge,
  };
})(window);
