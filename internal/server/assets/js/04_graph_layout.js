(function (root) {
  const N = (root.__nectere = root.__nectere || {});
  const { trim, sentenceCase } = N.fmt;
  const G = N._graphInternals;
  const { RECOVERY_STATUS_RANK, isGhostBucket, isHotBucket } = G;

  function extractTaskDeps(task, taskById) {
    const out = [];
    const byName = new Map();
    const record = (rawName, rawOutcome, rawOnSkip) => {
      const name = String(rawName || '').trim();
      const outcome = String(rawOutcome || '').trim().toLowerCase();
      const onSkip = String(rawOnSkip || '').trim().toLowerCase();
      if (!name) return;
      const ex = byName.get(name);
      if (ex) {
        if (!ex.outcome && outcome) ex.outcome = outcome;
        if (!ex.onSkip && onSkip) ex.onSkip = onSkip;
        return;
      }
      const entry = { name, outcome, onSkip };
      byName.set(name, entry);
      out.push(entry);
    };
    for (const d of (task?.pending_deps || [])) if (d) record(d.task_name || d.name || d.input, d.outcome, d.on_skip || d.onSkip || d.OnSkip);
    for (const d of (task?.depends_on || [])) {
      if (d) typeof d === 'string' ? record(d, '', '') : record(d.task_name || d.name || d.input, d.outcome, d.on_skip || d.onSkip || d.OnSkip);
    }
    for (const d of (task?.pinned_deps || [])) {
      if (!d) continue;
      const ref = (d.TaskID && taskById?.get(d.TaskID)) || (d.task_id && taskById?.get(d.task_id));
      record(ref || d.task_name || d.Input || d.input, d.Outcome || d.outcome, '');
    }
    return out;
  }

  function normalizeTaskList(input) {
    if (!input) return [];
    if (Array.isArray(input)) return input.filter((t) => t && typeof t === 'object' && t.name);
    const taskMap = (input.tasks && typeof input.tasks === 'object' && !Array.isArray(input.tasks)) ? input.tasks : input;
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
    if (Array.isArray(input.task_order)) for (const name of input.task_order) push(name, taskMap[name]);
    for (const [name, raw] of Object.entries(taskMap)) push(name, raw);
    return out;
  }

  function computeTaskRecoveryLineage(input) {
    const tasks = normalizeTaskList(input);
    const [supersededBy, bypassedBy, supersededByAll] = [new Map(), new Map(), new Map()];
    const explicitSup = new Set();
    if (!tasks.length) return { supersededBy, bypassedBy, supersededByAll, explicitSuperseded: explicitSup };
    const [byName, byId, depsByTask] = [new Map(), new Map(), new Map()];
    for (const t of tasks) {
      byName.set(t.name, t);
      if (t.task_id) byId.set(t.task_id, t.name);
    }
    for (const t of tasks) depsByTask.set(t.name, extractTaskDeps(t, byId));
    const statusOf = (t) => String(t?.status || '').trim().toLowerCase();
    const rankOf = (t) => RECOVERY_STATUS_RANK[statusOf(t)] || 0;
    const isInc = (t) => statusOf(t) === 'incomplete';
    const cleanName = (raw) => String(raw || '').trim();
    const getSupList = (t) => {
      const raw = t?.superseded_by ?? t?.lifecycle_receipt?.superseded_by;
      if (Array.isArray(raw)) return raw;
      return typeof raw === 'string' && raw.trim() ? [raw] : [];
    };
    // Pass 0: explicit DAG surgery links (superseded_by, superseded_from, explicit bypassed).
    for (const t of tasks) {
      const rawList = getSupList(t);
      if (rawList.length) {
        let [best, bestRank] = [null, -1];
        const allResolved = [];
        const seenCand = new Set();
        for (const rawCand of rawList) {
          const candName = cleanName(rawCand);
          if (!candName || candName === t.name || seenCand.has(candName)) continue;
          seenCand.add(candName);
          const candTask = byName.get(candName) || { name: candName, status: '' };
          allResolved.push(candTask);
          const r = byName.has(candName) ? rankOf(candTask) : -1;
          if (!best || r > bestRank) {
            best = candTask;
            bestRank = r;
          }
        }
        if (best) {
          supersededBy.set(t.name, best);
          supersededByAll.set(t.name, allResolved);
          explicitSup.add(t.name);
        }
      }
      if (statusOf(t) === 'bypassed') {
        const bypTaskName = cleanName(t.bypassed_by_task || t.lifecycle_receipt?.bypassed_by_task);
        const bypGate = cleanName(t.bypassed_by_gate || t.lifecycle_receipt?.bypassed_by_gate);
        const upTask = bypTaskName ? (byName.get(bypTaskName) || { name: bypTaskName, status: '' }) : null;
        bypassedBy.set(t.name, {
          supersededTask: upTask,
          recoveryTask: null,
          viaTask: upTask,
          bypassedByTask: bypTaskName,
          bypassedByGate: bypGate,
          explicit: true,
        });
      }
    }
    for (const t of tasks) {
      const src = cleanName(t.superseded_from);
      if (src && src !== t.name && !supersededBy.has(src) && byName.has(src)) {
        supersededBy.set(src, t);
        supersededByAll.set(src, [t]);
        explicitSup.add(src);
      }
    }
    const consider = (pName, cand) => {
      const [r, prev] = [rankOf(cand), supersededBy.get(pName)];
      if (r <= 0 || (prev && r <= rankOf(prev))) return false;
      supersededBy.set(pName, cand);
      return true;
    };
    const fixpoint = (step) => { for (let i = 0; i < tasks.length; i++) if (!step()) break; };
    for (const t of tasks) {
      if (rankOf(t) > 0) for (const d of depsByTask.get(t.name)) {
        if (d.outcome === 'incomplete' && d.name !== t.name && isInc(byName.get(d.name))) consider(d.name, t);
      }
    }
    fixpoint(() => {
      let ch = false;
      for (const t of tasks) {
        const st = statusOf(t);
        const term = (st === 'incomplete' || st === 'superseded' || explicitSup.has(t.name)) ? supersededBy.get(t.name) : null;
        if (!term) continue;
        const deeper = supersededBy.get(term.name);
        if (deeper && deeper.name !== t.name && deeper.name !== term.name && rankOf(deeper) > rankOf(term)) {
          supersededBy.set(t.name, deeper);
          ch = true;
          continue;
        }
        if (st === 'incomplete') for (const d of depsByTask.get(t.name)) {
          if (d.outcome === 'incomplete' && d.name !== t.name && d.name !== term.name && isInc(byName.get(d.name)) && consider(d.name, term)) ch = true;
        }
      }
      return ch;
    });
    for (const info of bypassedBy.values()) {
      if (info.explicit && info.bypassedByTask && !info.recoveryTask) {
        const rec = supersededBy.get(info.bypassedByTask);
        if (rec) info.recoveryTask = rec;
      }
    }
    const isHardAcc = (d) => (!d.outcome || d.outcome === 'accepted') && d.onSkip !== 'continue';
    const unrec = new Set();
    fixpoint(() => {
      let ch = false;
      for (const t of tasks) {
        if (unrec.has(t.name) || statusOf(t) !== 'waiting_deps') continue;
        const dead = depsByTask.get(t.name).filter(isHardAcc).some((d) => {
          if (unrec.has(d.name)) return true;
          const up = byName.get(d.name);
          if (!up) return false;
          const st = statusOf(up);
          const upHasSup = supersededBy.has(up.name);
          return st === 'rejected'
            || (st === 'incomplete' && !upHasSup)
            || st === 'skipped'
            || st === 'cancelled'
            || (st === 'superseded' && (!upHasSup || explicitSup.has(up.name)))
            || st === 'bypassed';
        });
        if (!dead) continue;
        unrec.add(t.name);
        ch = true;
      }
      return ch;
    });
    fixpoint(() => {
      let ch = false;
      for (const t of tasks) {
        if (bypassedBy.has(t.name) || unrec.has(t.name) || statusOf(t) !== 'waiting_deps') continue;
        let best = null;
        for (const d of depsByTask.get(t.name).filter(isHardAcc)) {
          const prev = bypassedBy.get(d.name);
          const supTask = byName.get(d.name);
          const recTask = supersededBy.get(d.name);
          const cand = (supTask && recTask) ? { supersededTask: supTask, recoveryTask: recTask, viaTask: supTask }
            : (prev && prev.recoveryTask) ? { supersededTask: prev.supersededTask, recoveryTask: prev.recoveryTask, viaTask: supTask || prev.viaTask } : null;
          if (cand && (!best || rankOf(cand.recoveryTask) > rankOf(best.recoveryTask))) best = cand;
        }
        if (!best) continue;
        bypassedBy.set(t.name, best);
        ch = true;
      }
      return ch;
    });
    return { supersededBy, bypassedBy, supersededByAll, explicitSuperseded: explicitSup };
  }

  function buildAdj(nodes, edges) {
    const byKey = new Map(nodes.map((n) => [n.key, n]));
    const inM = new Map(nodes.map((n) => [n.key, []]));
    const outM = new Map(nodes.map((n) => [n.key, []]));
    for (const e of edges) {
      if (!byKey.has(e.from) || !byKey.has(e.to) || e.from === e.to) continue;
      if (!inM.get(e.to).includes(e.from)) inM.get(e.to).push(e.from);
      if (!outM.get(e.from).includes(e.to)) outM.get(e.from).push(e.to);
    }
    return { byKey, inM, outM };
  }
  function deriveGroupLabel(nodes) {
    const names = nodes.map((n) => String(n.title || n.id || ''));
    if (!names.length) return 'Group';
    let prefix = names[0];
    for (let i = 1; i < names.length; i++) while (prefix && !names[i].startsWith(prefix)) prefix = prefix.slice(0, -1);
    prefix = prefix.replace(/^t\d*[_-]/i, '').replace(/[_-\d\s]+$/, '').trim();
    return prefix.length >= 3 ? sentenceCase(prefix) : 'Parallel tasks';
  }
  function computeDepths(nodes, edges) {
    const { inM } = buildAdj(nodes, edges);
    const memo = new Map();
    const visit = (k, seen) => {
      if (memo.has(k)) return memo.get(k);
      if (seen.has(k)) return 0;
      seen.add(k);
      let d = 0;
      for (const p of (inM.get(k) || [])) d = Math.max(d, visit(p, seen) + 1);
      seen.delete(k);
      memo.set(k, d);
      return d;
    };
    for (const n of nodes) visit(n.key, new Set());
    return memo;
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
    if (!raw.nodes.length || raw.nodes.length <= 10) return { nodes: raw.nodes.slice(), edges: raw.edges.slice(), hasCollapsed: false };
    let nodes = raw.nodes.slice();
    let edges = raw.edges.slice();
    let hasCollapsed = false;
    const applyPass = (buildCluster) => {
      const remap = new Map();
      const kept = [];
      const seen = new Set();
      for (const n of nodes) {
        if (seen.has(n.key)) continue;
        const spec = buildCluster(n, seen);
        if (spec) {
          hasCollapsed = true;
          kept.push(spec.node);
          for (const m of spec.members) {
            seen.add(m.key);
            remap.set(m.key, spec.node.key);
          }
          continue;
        }
        seen.add(n.key);
        kept.push(n);
      }
      if (remap.size) {
        nodes = kept;
        edges = rewriteClusteredEdges(edges, remap, new Set(nodes.map((x) => x.key)));
      }
    };
    const depths = computeDepths(nodes, edges);
    const { inM, outM } = buildAdj(nodes, edges);
    const groups = new Map();
    const sigOf = (n) => `${depths.get(n.key) || 0}|${n.kind}|`
      + `${inM.get(n.key).slice().sort().join(',')}|${outM.get(n.key).slice().sort().join(',')}`;
    for (const n of nodes) {
      if (n.shape !== 'rect' || n.dock || isGhostBucket(n.bucket) || n.bucket === 'waiting_hold') continue;
      const s = sigOf(n);
      (groups.get(s) || groups.set(s, []).get(s)).push(n);
    }
    const usedGroupSigs = new Set();
    applyPass((n) => {
      const s = (n.shape === 'rect' && !n.dock && !isGhostBucket(n.bucket) && n.bucket !== 'waiting_hold') ? sigOf(n) : '';
      const grp = (s && !usedGroupSigs.has(s)) ? groups.get(s) : null;
      if (!grp || grp.length < 4 || grp.some((m) => isHotBucket(m.bucket))) return null;
      usedGroupSigs.add(s);
      const ck = `cluster:fan:${grp[0].key}`;
      if (expandedClusters.has(ck)) return null;
      const ok = grp.filter((m) => m.bucket === 'ok').length;
      const wt = grp.filter((m) => m.bucket === 'waiting').length;
      const lbl = deriveGroupLabel(grp);
      const sub = `${ok}/${grp.length} done${ok < grp.length && wt > 0 ? ` · ${wt} review` : ''}`;
      return {
        members: grp,
        node: {
          key: ck, kind: 'cluster', id: ck, shape: 'cluster', title: `${lbl} · ${grp.length}`, subtitle: sub,
          tooltip: `${lbl}: ${grp.length} grouped items (${sub}). Click to expand.`,
          bucket: ok === grp.length ? 'ok' : wt > 0 ? 'waiting' : 'pending', children: grp.map((m) => m.key),
        },
      };
    });
    const { byKey, inM: cIn, outM: cOut } = buildAdj(nodes, edges);
    const isSettled = (n) => n && n.shape === 'rect' && n.bucket === 'ok' && !n.dock;
    applyPass((n, visited) => {
      const preds = cIn.get(n.key) || [];
      const succs = cOut.get(n.key) || [];
      const starts = isSettled(n) && succs.length === 1
        && !(preds.length === 1 && isSettled(byKey.get(preds[0])) && (cOut.get(preds[0]) || []).length === 1);
      if (!starts) return null;
      const chain = [n];
      let cur = byKey.get(succs[0]);
      while (cur && !visited.has(cur.key) && isSettled(cur) && (cIn.get(cur.key) || []).length === 1) {
        chain.push(cur);
        const ns = cOut.get(cur.key) || [];
        if (ns.length !== 1) break;
        cur = byKey.get(ns[0]);
      }
      const ck = `cluster:chain:${chain[0].key}`;
      if (chain.length < 3 || expandedClusters.has(ck)) return null;
      return {
        members: chain,
        node: {
          key: ck, kind: 'cluster', id: ck, shape: 'cluster', title: `${chain.length} settled steps`,
          subtitle: `${trim(chain[0].title, 10)} → ${trim(chain[chain.length - 1].title, 10)}`,
          tooltip: `${chain.map((x) => x.title).join(' → ')}. Click to expand.`, bucket: 'ok', children: chain.map((x) => x.key),
        },
      };
    });
    return { nodes, edges, hasCollapsed };
  }
  function buildOrderedLayers(nodes, edges) {
    const depths = computeDepths(nodes, edges);
    const origIdx = new Map(nodes.map((n, i) => [n.key, i]));
    const layers = [];
    for (const n of nodes) (layers[depths.get(n.key) || 0] ||= []).push(n);
    const dense = layers.filter((l) => l && l.length);
    const { inM: parents, outM: children } = buildAdj(nodes, edges);
    const orderPos = () => new Map(dense.flatMap((l) => l.map((n, idx) => [n.key, idx])));
    const sortBy = (layer, nbMap, posMap) => layer.sort((a, b) => {
      const avg = (n) => {
        const vs = (nbMap.get(n.key) || []).map((k) => posMap.get(k)).filter((v) => v !== undefined);
        return vs.length ? vs.reduce((s, v) => s + v, 0) / vs.length : posMap.get(n.key);
      };
      const [ba, bb] = [avg(a), avg(b)];
      return Math.abs(ba - bb) > 0.01 ? ba - bb : (origIdx.get(a.key) || 0) - (origIdx.get(b.key) || 0);
    });
    for (let pass = 0; pass < 2; pass++) {
      for (let i = 1; i < dense.length; i++) sortBy(dense[i], parents, orderPos());
      for (let i = dense.length - 2; i >= 0; i--) sortBy(dense[i], children, orderPos());
    }
    return dense;
  }

  const DOCK = {
    STEM_H: 16, GAP: 10, STACK_PAD: 8, SINGLE_W: 228, SINGLE_H: 56, TASK_W: 186, TASK_H: 64,
    TASK_GAP_X: 20, TASK_GAP_Y: 10, DRAWER_PAD: 10, DRAWER_HDR: 28, DRAWER_PROG_H: 10,
    FOLDED_HDR: 32, FOLDED_ROW_H: 28, FOLDED_ROW_GAP: 5,
  };
  const DOCK_ACRONYMS = new Set([
    'ui', 'sse', 'mcp', 'api', 'db', 'wal', 'sql', 'sha', 'json', 'html', 'css', 'js',
    'id', 'url', 'uri', 'bft', 'sod', 'wtu', 'rtt', 'ls', 'dag', 'v2', 'v3',
    'pr', 'cl', 'vfs', 'rpc', 'cpu', 'gpu', 'io', 'e2e', 'qa', 'cli',
  ]);
  function humanizeTaskTitle(raw) {
    const s = String(raw || '').trim();
    if (!s) return '';
    const stripped = /^(?:v[23])[_\-\s]+/i.test(s) ? s : s.replace(/^[a-z]\d+[a-z]?[_\-\s]+/i, '');
    const base = stripped.length >= 2 ? stripped : s;
    return base.split(/[_\-\s]+/).filter(Boolean).map((w) => {
      const lo = w.toLowerCase();
      if (lo === 'sqlite') return 'SQLite';
      if (lo === 'lsclient') return 'LSClient';
      if (DOCK_ACRONYMS.has(lo)) return lo.toUpperCase();
      return w.charAt(0).toUpperCase() + w.slice(1);
    }).join(' ');
  }
  const VALID_PROGRESS_SKINS = new Set(['breakout', 'studio', 'pulse', 'equalizer', 'hatch', 'charge']);
  const DOCK_PROG_COLORS = {
    ok: 'var(--ok-fg, #22c55e)',
    running: 'var(--accent-primary, #4f8cff)',
    blocked: 'var(--warn-fg, #f59e0b)',
    failed: 'var(--err-fg, #ef4444)',
    pending: 'color-mix(in srgb, var(--ink-muted, #9aa0a6) 24%, transparent)',
  };
  function getDockProgressStyle() {
    const raw = String(N.ui?.getProgressStyle?.() || 'breakout').trim().toLowerCase();
    return VALID_PROGRESS_SKINS.has(raw) ? raw : 'breakout';
  }
  function normalizeDockProgBucket(raw) {
    const b = String(raw || '').toLowerCase();
    if (b === 'ok') return 'ok';
    if (b === 'running' || b === 'waiting') return 'running';
    if (b === 'blocked') return 'blocked';
    if (b === 'failed') return 'failed';
    return 'pending';
  }
  function dockProgressSegments(br) {
    const tasks = br?.tasks || [];
    if (tasks.length) {
      return tasks.map((t) => ({
        bucket: normalizeDockProgBucket(t.bucket),
        label: `${t.title || humanizeTaskTitle(t.name) || 'Task'} · ${t.subtitle || t.bucket || 'pending'}`,
      }));
    }
    const total = Number(br?.taskCount || br?.subtreeTaskCount || 0);
    if (total <= 0) return [];
    const cap = Math.min(total, 16);
    const acc = Math.min(cap, Math.round((Number(br?.acceptedTasks || br?.subtreeAcceptedTasks || 0) / total) * cap));
    const remBucket = normalizeDockProgBucket(br?.bucket);
    const out = [];
    for (let i = 0; i < cap; i++) {
      const b = i < acc ? 'ok' : (i === acc && remBucket !== 'ok' ? remBucket : 'pending');
      out.push({ bucket: b, label: `${br.title || br.swarmId || 'Sub-swarm'} · ${br.statLabel || b}` });
    }
    return out;
  }
  function measureExpandedBranch(br) {
    const minW = 300;
    const tasks = br.tasks || [];
    const progH = dockProgressSegments(br).length ? DOCK.DRAWER_PROG_H : 0;
    if (br.loading && !tasks.length) {
      return { w: minW, h: DOCK.DRAWER_PAD * 2 + DOCK.DRAWER_HDR + progH + 24, rows: [], progH };
    }
    if (!tasks.length) {
      const fb = br.orphanDock ? measureDock(br.orphanDock) : null;
      return {
        w: Math.max(minW, (fb ? fb.w : 220) + DOCK.DRAWER_PAD * 2),
        h: DOCK.DRAWER_PAD * 2 + DOCK.DRAWER_HDR + progH + (fb ? fb.h : 22), rows: [], orphanMetrics: fb, progH,
      };
    }
    const rows = [];
    let curRow = [];
    let curW = 0;
    for (const t of tasks) {
      const subM = t.dock ? measureDock(t.dock) : null;
      const fw = Math.max(DOCK.TASK_W, subM ? subM.w : 0);
      const fh = DOCK.TASK_H + (subM ? DOCK.STEM_H + subM.h : 0);
      if (curRow.length && (curRow.length >= 4 || curW + DOCK.TASK_GAP_X + fw > 740)) {
        rows.push(curRow);
        curRow = [];
        curW = 0;
      }
      curRow.push({ task: t, subM, fw, fh });
      curW = curRow.length === 1 ? fw : curW + DOCK.TASK_GAP_X + fw;
    }
    if (curRow.length) rows.push(curRow);
    let maxRowW = 0;
    let bodyH = 0;
    rows.forEach((row, rIdx) => {
      row._w = row.reduce((s, it, i) => s + it.fw + (i > 0 ? DOCK.TASK_GAP_X : 0), 0);
      row._h = Math.max(...row.map((it) => it.fh), DOCK.TASK_H);
      maxRowW = Math.max(maxRowW, row._w);
      bodyH += row._h + (rIdx > 0 ? DOCK.TASK_GAP_Y : 0);
    });
    const orphanMetrics = br.orphanDock ? measureDock(br.orphanDock) : null;
    if (orphanMetrics) {
      maxRowW = Math.max(maxRowW, orphanMetrics.w);
      bodyH += DOCK.GAP + orphanMetrics.h;
    }
    return { w: Math.max(minW, maxRowW + DOCK.DRAWER_PAD * 2), h: DOCK.DRAWER_PAD * 2 + DOCK.DRAWER_HDR + progH + bodyH, rows, orphanMetrics, progH };
  }
  function measureDock(dock) {
    if (!dock) return null;
    const sections = [];
    let maxW = 0;
    let totalH = 0;
    for (const br of (dock.branches || [])) {
      const m = br.expanded
        ? { kind: 'drawer', branch: br, ...measureExpandedBranch(br) }
        : {
            kind: 'single', branch: br, w: DOCK.SINGLE_W, cardH: DOCK.SINGLE_H,
            h: DOCK.SINGLE_H + (br.descendantCount > 1 ? DOCK.STACK_PAD : 4), stackLayers: br.descendantCount > 1 ? 2 : 1,
          };
      maxW = Math.max(maxW, m.w);
      totalH += m.h + (sections.length ? DOCK.GAP : 0);
      sections.push(m);
    }
    const folded = dock.foldedDone || [];
    if (folded.length) {
      const open = Boolean(dock.foldedExpanded);
      const fw = Math.max(264, maxW);
      const fh = DOCK.FOLDED_HDR
        + (open ? 6 + folded.length * DOCK.FOLDED_ROW_H + Math.max(0, folded.length - 1) * DOCK.FOLDED_ROW_GAP : DOCK.STACK_PAD);
      maxW = Math.max(maxW, fw);
      totalH += fh + (sections.length ? DOCK.GAP : 0);
      sections.push({ kind: 'folded', items: folded, open, w: fw, h: fh });
    }
    return sections.length ? { w: maxW, h: totalH, sections } : null;
  }
  const clampNum = (lo, v, hi) => Math.max(lo, Math.min(hi, v));
  const lerpNum = (a, b, f) => a + (b - a) * f;
  function normalizeUIScale(raw) {
    const clean = String(raw ?? '').trim().toLowerCase().replace(/%$/, '').trim();
    return (clean === '100' || clean === '125' || clean === '150') ? clean : 'auto';
  }
  function readUIScalePref() {
    const raw = N.ui?.getUIScale?.() || N.store?.getState?.()?.prefs?.uiScale || N.state?.uiPrefs?.uiScale || 'auto';
    return normalizeUIScale(raw);
  }
  function optionCScaleMetrics(containerW, viewH, uiScaleArg) {
    const w = Math.max(0, Number(containerW) || 0);
    const h = Math.max(0, Number(viewH) || 0);
    const uiScale = (uiScaleArg !== undefined && uiScaleArg !== null && uiScaleArg !== '')
      ? normalizeUIScale(uiScaleArg)
      : readUIScalePref();
    if (w <= 520 && uiScale === 'auto') {
      return {
        uiScale, containerW: w, viewH: h, t: 0,
        cardWMin: 212, cardWMax: 256, cardH: 84,
        baseWMin: 166, baseWMax: 220, singleCapW: 296,
        denseLrMin: 216, baseLrMin: 172, baseLrMax: 212,
        gapX: 14, gapY: 34, subRowGap: 14, lrGapX: 44, lrGapXBranch: 82, lrGapY: 16,
        wideInfo: false, maxAutoK: 1.0,
      };
    }
    const baseT = clampNum(0, (w - 1100) / 1700, 1);
    let t = baseT;
    let maxAutoK = 1.0;
    if (uiScale === '100') {
      t = 0;
      maxAutoK = 1.0;
    } else if (uiScale === '125') {
      t = Math.max(baseT, 0.55);
      maxAutoK = 1.35;
    } else if (uiScale === '150') {
      t = 1;
      maxAutoK = 1.58;
    } else {
      t = baseT;
      maxAutoK = Number(Math.min(1.50, 1.0 + t * 0.50).toFixed(3));
    }
    return {
      uiScale, containerW: w, viewH: h,
      t: Number(t.toFixed(4)),
      cardWMin: Math.round(lerpNum(212, 256, t)),
      cardWMax: Math.round(lerpNum(256, 320, t)),
      cardH: Math.round(lerpNum(84, 102, t)),
      baseWMin: Math.round(lerpNum(166, 190, t)),
      baseWMax: Math.round(lerpNum(220, 252, t)),
      singleCapW: Math.round(lerpNum(296, 320, t)),
      denseLrMin: Math.round(lerpNum(216, 256, t)),
      baseLrMin: Math.round(lerpNum(172, 196, t)),
      baseLrMax: Math.round(lerpNum(212, 244, t)),
      gapX: Math.round(lerpNum(14, 20, t)),
      gapY: Math.round(lerpNum(34, 42, t)),
      subRowGap: Math.round(lerpNum(14, 18, t)),
      lrGapX: Math.round(lerpNum(44, 56, t)),
      lrGapXBranch: Math.round(lerpNum(82, 96, t)),
      lrGapY: Math.round(lerpNum(16, 20, t)),
      wideInfo: t >= 0.25,
      maxAutoK,
    };
  }
  function computeMaxPerRow(W, hasDense, pad, metrics) {
    const gap = metrics.gapX;
    const usable = Math.max(0, W - pad * 2);
    if (hasDense) {
      const targetW = Math.round(lerpNum(236, 300, metrics.t));
      const minW = metrics.cardWMin;
      if (W < (metrics.t === 0 ? 452 : minW * 2 + gap + pad * 2)) return 1;
      if (W < (metrics.t === 0 ? 690 : minW * 3 + gap * 2 + pad * 2)) return 2;
      if (W < (metrics.t === 0 ? 940 : targetW * 4 + gap * 3 + pad * 2)) return 3;
      return Math.min(5, Math.max(4, Math.floor((usable + gap) / (targetW + gap))));
    }
    const targetW = Math.round(lerpNum(196, 232, metrics.t));
    if (W < 368) return 1;
    if (W < 590) return 2;
    if (W < 860) return 3;
    return Math.min(5, Math.max(4, Math.floor((usable + gap) / (targetW + gap))));
  }
  function computeLayout(nodes, edges, containerW, orientation, viewH = 0, uiScaleArg, metricWArg) {
    const metrics = optionCScaleMetrics(metricWArg || containerW, viewH, uiScaleArg);
    const layers = buildOrderedLayers(nodes, edges);
    const [pos, pad] = [new Map(), 16];
    if (!layers.length) return { layers, pos, contentW: containerW, contentH: 140, scaleMetrics: metrics };
    const dockMetrics = new Map();
    for (const n of nodes) {
      const m = n.dock ? measureDock(n.dock) : null;
      if (m) dockMetrics.set(n.key, m);
    }
    const isDense = (n) => n.shape === 'rect' && Boolean(n.dense);
    const isCluster = (n) => n.shape === 'cluster';
    const clusterH = Math.round(lerpNum(56, 62, metrics.t));
    const nodeH = (n) => (isCluster(n) ? clusterH : (isDense(n) ? metrics.cardH : 54));
    const placeBox = (n, x, y, nw, fx, fy, fw, layer) => {
      const [h, dm] = [nodeH(n), dockMetrics.get(n.key) || null];
      const fh = dm ? h + DOCK.STEM_H + dm.h : h;
      pos.set(n.key, {
        x, y, w: nw, h, fx, fy, fw, fh, dockM: dm, layer,
        wideInfo: metrics.wideInfo, scaleT: metrics.t,
      });
      return fh;
    };
    const isFlatParallelLR = orientation === 'LR' && layers.length === 1 && layers[0].length > 1;
    if (orientation === 'LR' && !isFlatParallelLR) {
      const [gapX, gapY, cols] = [
        edges.some((e) => e.isBranchCondition && e.label) ? metrics.lrGapXBranch : metrics.lrGapX,
        metrics.lrGapY,
        Math.max(1, layers.length),
      ];
      const avail = Math.floor((containerW - pad * 2 - gapX * (cols - 1)) / cols);
      const baseW = Math.min(metrics.baseLrMax, Math.max(metrics.baseLrMin, avail));
      const denseW = Math.min(metrics.cardWMax, Math.max(metrics.denseLrMin, avail));
      const clusterW = Math.max(baseW, Math.min(metrics.cardWMax, Math.round(lerpNum(212, 248, metrics.t))));
      const nwOf = (n) => (isDense(n) ? denseW : (isCluster(n) ? clusterW : baseW));
      const colWidths = layers.map((l) => Math.max(baseW, ...l.map((n) => Math.max(nwOf(n), dockMetrics.get(n.key)?.w || 0))));
      const colHeights = layers.map((l) => l.reduce((s, n, i) => {
        const dm = dockMetrics.get(n.key);
        return s + nodeH(n) + (dm ? DOCK.STEM_H + dm.h : 0) + (i > 0 ? gapY : 0);
      }, 0));
      const maxColH = Math.max(...colHeights, 54);
      let curX = pad;
      layers.forEach((layer, cIdx) => {
        const cw = colWidths[cIdx];
        let curY = pad + Math.floor((maxColH - colHeights[cIdx]) / 2);
        for (const n of layer) {
          const nw = nwOf(n);
          curY += placeBox(n, curX + Math.floor((cw - nw) / 2), curY, nw, curX, curY, cw, cIdx) + gapY;
        }
        curX += cw + gapX;
      });
      return {
        layers, pos,
        contentW: Math.max(164, curX - gapX + pad),
        contentH: Math.max(164, maxColH + pad * 2 + 46),
        scaleMetrics: metrics,
      };
    }
    const W = Math.max(280, Math.floor(containerW));
    const [gapX, gapY, subRowGap] = [metrics.gapX, metrics.gapY, isFlatParallelLR ? metrics.lrGapY : metrics.subRowGap];
    const hasDense = nodes.some(isDense);
    const maxPerRow = computeMaxPerRow(W, hasDense, pad, metrics);
    let curY = pad;
    layers.forEach((layer, lIdx) => {
      const rows = [];
      for (let i = 0; i < layer.length; i += maxPerRow) rows.push(layer.slice(i, i + maxPerRow));
      rows.forEach((row, rIdx) => {
        const m = row.length;
        const avail = W - pad * 2 - gapX * (m - 1);
        const rawSlot = Math.floor(avail / m);
        const capW = m === 1 ? Math.min(metrics.singleCapW, W - pad * 2) : (hasDense ? metrics.cardWMax : metrics.baseWMax);
        const baseW = Math.min(capW, Math.max(metrics.baseWMin, rawSlot));
        const denseMin = Math.min(metrics.cardWMin, Math.max(212, W - pad * 2));
        const denseCap = m === 1 ? Math.min(metrics.singleCapW, W - pad * 2) : metrics.cardWMax;
        const denseW = Math.min(Math.max(denseMin, denseCap), Math.max(denseMin, rawSlot));
        const clusterMin = Math.min(metrics.cardWMax, Math.max(212, W - pad * 2));
        const clusterCap = m === 1 ? Math.min(metrics.singleCapW, W - pad * 2) : metrics.cardWMax;
        const clusterW = Math.max(baseW, Math.min(Math.max(clusterMin, clusterCap), Math.max(clusterMin, rawSlot)));
        const nwOf = (n) => (isDense(n) ? denseW : (isCluster(n) ? clusterW : baseW));
        const slotW = row.map((n) => Math.max(nwOf(n), dockMetrics.get(n.key)?.w || 0));
        let curX = Math.max(pad, Math.floor((W - (slotW.reduce((s, sw) => s + sw, 0) + (m - 1) * gapX)) / 2));
        let rowMaxH = 0;
        row.forEach((n, idx) => {
          const [sw, nw] = [slotW[idx], nwOf(n)];
          rowMaxH = Math.max(rowMaxH, placeBox(n, curX + Math.floor((sw - nw) / 2), curY, nw, curX, curY, sw, lIdx));
          // A narrow screen wraps siblings, but it must not imply a dependency
          // between them. Reserve side routes around the intervening cards.
          if (rows.length > 1 && maxPerRow === 1) {
            const box = pos.get(n.key);
            box.aboveSibling = rIdx > 0;
            box.belowSibling = rIdx < rows.length - 1;
          }
          curX += sw + gapX;
        });
        curY += rowMaxH + (rIdx < rows.length - 1 ? subRowGap : 0);
      });
      if (lIdx < layers.length - 1) curY += gapY;
    });
    let [minX, maxX] = [Infinity, 0];
    for (const p of pos.values()) {
      minX = Math.min(minX, p.fx ?? p.x);
      maxX = Math.max(maxX, p.fx !== undefined ? p.fx + p.fw : p.x + p.w);
    }
    if (Number.isFinite(minX) && minX > pad) {
      const sh = minX - pad;
      for (const p of pos.values()) {
        p.x -= sh;
        if (p.fx !== undefined) p.fx -= sh;
      }
      maxX -= sh;
    }
    return { layers, pos, contentW: Math.max(164, maxX + pad), contentH: Math.max(164, curY + pad + 46), scaleMetrics: metrics };
  }
  function edgeGeometry(src, dst, orientation) {
    if (orientation === 'LR') {
      const [x1, y1, x2, y2] = [src.x + src.w, src.y + src.h / 2, dst.x - 1, dst.y + dst.h / 2];
      const dx = Math.max(20, (x2 - x1) * 0.5);
      return { d: `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2} ${y2}`, lx: (x1 + x2) / 2, ly: (y1 + y2) / 2 - 8 };
    }
    const [x1, y1, x2, y2] = [src.x + src.w / 2, src.y + (src.fh || src.h), dst.x + dst.w / 2, dst.y - 1];
    if (dst.aboveSibling || src.belowSibling) {
      // Enter later siblings on the right, exit earlier siblings on the left.
      const right = dst.aboveSibling;
      const lane = right ? Math.max(src.x + src.w, dst.x + dst.w) + 10 : Math.min(src.x, dst.x) - 10;
      const sx = src.belowSibling ? (right ? src.x + src.w : src.x) : x1;
      const sy = src.belowSibling ? src.y + src.h * 0.65 : y1;
      const tx = dst.aboveSibling ? dst.x + dst.w + 1 : x2;
      const ty = dst.aboveSibling ? dst.y + dst.h * 0.35 : y2;
      const start = src.belowSibling ? `M ${sx} ${sy} Q ${lane} ${sy} ${lane} ${sy + 10}`
        : `M ${sx} ${sy} C ${sx} ${sy + 26}, ${lane} ${sy + 6}, ${lane} ${sy + 30}`;
      const end = dst.aboveSibling ? `V ${ty - 10} Q ${lane} ${ty} ${tx} ${ty}`
        : `V ${ty - 30} C ${lane} ${ty - 6}, ${tx} ${ty - 26}, ${tx} ${ty}`;
      return { d: start + ' ' + end, lx: lane, ly: (sy + ty) / 2 };
    }
    const dy = Math.max(14, Math.abs(y2 - y1) * 0.48);
    return { d: `M ${x1} ${y1} C ${x1} ${y1 + dy}, ${x2} ${y2 - dy}, ${x2} ${y2}`, lx: (x1 + x2) / 2, ly: (y1 + y2) / 2 };
  }

  Object.assign(G, {
    extractTaskDeps, computeTaskRecoveryLineage, clusterGraph, DOCK, DOCK_PROG_COLORS,
    humanizeTaskTitle, getDockProgressStyle, dockProgressSegments, clampNum, lerpNum,
    readUIScalePref, optionCScaleMetrics, computeLayout, edgeGeometry,
  });
})(window);
